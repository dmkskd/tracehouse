#!/usr/bin/env python3
"""Turn npm audit / cargo audit JSON into a "What to do" list for `just security-scan`.

Each finding is grouped by the action that clears it, and marked with where it
lives: npm runtime dependency vs devDependency, Rust crate in the shipped
binary vs lockfile-only.
"""

import argparse
import json
import subprocess
from collections import defaultdict
from pathlib import Path

SEVERITY_ORDER = {"critical": 0, "high": 1, "moderate": 2, "low": 3, "info": 4}


def load(path):
    if not path or not Path(path).is_file() or Path(path).stat().st_size == 0:
        return None
    return json.loads(Path(path).read_text())


def planned_fixes(plan):
    """Package names `npm audit fix` would install, from its --dry-run --json plan."""
    names = set()
    for item in (plan or {}).get("add", []):
        names.add(item.get("name"))
    for item in (plan or {}).get("change", []):
        names.add((item.get("to") or {}).get("name"))
    names.discard(None)
    return names


def npm_section(full, prod, plan, overrides):
    print("npm")
    if full is None:
        print("  npm audit JSON missing; summary skipped.")
        return
    vulns = full.get("vulnerabilities", {})
    runtime = set((prod or {}).get("vulnerabilities", {}))
    # Packages that carry an advisory themselves. The rest of npm's list are
    # parents flagged only because they depend on one of these.
    roots = {name: v for name, v in vulns.items() if any(isinstance(x, dict) for x in v["via"])}
    if not roots:
        print("  No findings.")
        return

    def label(name):
        v = roots[name]
        where = "runtime" if name in runtime else "dev only"
        return f"{name} ({v['severity']}, {where})"

    def ordered(names):
        return sorted(names, key=lambda n: (SEVERITY_ORDER.get(roots[n]["severity"], 9), n))

    def direct_parents(name, seen=None):
        """Direct dependencies of this repo that pull `name` in."""
        seen = seen if seen is not None else set()
        if name in seen:
            return set()
        seen.add(name)
        v = vulns.get(name)
        if v is None:
            return set()
        found = {name} if v["isDirect"] else set()
        for parent in v["effects"]:
            found |= direct_parents(parent, seen)
        return found

    safe, breaking, none = [], defaultdict(list), []
    for name, v in roots.items():
        fix = v["fixAvailable"]
        if fix is True or (isinstance(fix, dict) and not fix.get("isSemVerMajor")):
            safe.append(name)
        elif isinstance(fix, dict):
            breaking[f"{fix['name']}@{fix['version']}"].append(name)
        else:
            none.append(name)

    # npm reports a fix as available even when an override or a parent's
    # version range stops `npm audit fix` from applying it. The dry-run plan
    # says what it would really install.
    planned = planned_fixes(plan)
    if plan is None:
        print("  `npm audit fix --dry-run` plan missing; cannot tell what `npm audit fix` really clears.")
    auto = [n for n in safe if n in planned]
    pinned = [n for n in safe if n not in auto and n in overrides]
    held = [n for n in safe if n not in auto and n not in overrides]

    gating = ordered(n for n in roots if roots[n]["severity"] == "critical")
    if gating:
        print(f"  Fails the scan (critical): {', '.join(gating)}")
    step = 1
    if auto:
        print(f"  {step}. Run `npm audit fix` (no breaking changes). Clears:")
        for name in ordered(auto):
            print(f"       - {label(name)}")
        step += 1
    if pinned:
        print(f"  {step}. Pinned by \"overrides\" in the root package.json; raise the pin to a fixed version, then `npm install`:")
        for name in ordered(pinned):
            print(f"       - {label(name)}: override is {overrides[name]}, vulnerable range {roots[name]['range']}")
        step += 1
    if held:
        print(f"  {step}. Fix exists but `npm audit fix` will not install it (an older copy is locked in a workspace or under a parent).")
        print("     `npm ls <name>` shows the old copies. Raise the floor in the package.json that declares it")
        print("     (e.g. \"^4.1.2\" -> the fixed version), or add a root \"overrides\" entry, then `npm install`:")
        for name in ordered(held):
            print(f"       - {label(name)}, vulnerable range {roots[name]['range']}")
        step += 1
    for target, names in sorted(breaking.items()):
        print(f"  {step}. Needs a major upgrade to {target} (major version, breaking). Clears:")
        for name in ordered(names):
            print(f"       - {label(name)}")
        step += 1
    if none:
        print(f"  {step}. No upstream fix yet. Wait for a release or replace the parent:")
        for name in ordered(none):
            parents = sorted(direct_parents(name) - {name})
            via = f" via {', '.join(parents)}" if parents else ""
            print(f"       - {label(name)}{via}")
    print("  'runtime' = reachable from dependencies; 'dev only' = devDependencies (tests, build, lint).")


def in_binary(crate, version, cargo_dir):
    """True if the crate is compiled into the shipped binary (normal dependency edges)."""
    result = subprocess.run(
        ["cargo", "tree", "-i", f"{crate}@{version}", "-e", "normal", "--quiet"],
        cwd=cargo_dir, capture_output=True, text=True,
    )
    if result.returncode != 0:
        return None, result.stderr.strip().splitlines()[0] if result.stderr.strip() else f"exit {result.returncode}"
    return bool(result.stdout.strip()), None


def precise_version(current, patched):
    """Lowest patched version that is semver-compatible with `current`, or None."""
    def parse(v):
        return tuple(int(x) for x in v.split("-")[0].split("."))
    cur = parse(current)
    candidates = []
    for req in patched:
        for part in req.split(","):
            part = part.strip()
            if part.startswith(">="):
                version = part[2:].strip()
                v = parse(version)
                same_line = v[0] == cur[0] and (cur[0] > 0 or v[1] == cur[1])
                if same_line and v > cur:
                    candidates.append((v, version))
    return min(candidates)[1] if candidates else None


def cargo_section(report, cargo_dir):
    print("cargo (infra/binary)")
    if report is None:
        print("  cargo audit JSON missing (cargo-audit not installed?); summary skipped.")
        return
    items = []
    for v in report.get("vulnerabilities", {}).get("list", []):
        pkg = v["package"]
        patched = " or ".join(v["versions"]["patched"]) or "no patched version"
        items.append((pkg["name"], pkg["version"], f"{v['advisory']['id']}: {v['advisory']['title']} (fixed in {patched})",
                      v["versions"]["patched"]))
    for kind, warnings in report.get("warnings", {}).items():
        for w in warnings:
            pkg = w["package"]
            items.append((pkg["name"], pkg["version"], f"{kind} version", []))
    if not items:
        print("  No findings.")
        return

    by_crate = defaultdict(list)
    patched_by_crate = defaultdict(list)
    for name, version, text, patched in items:
        by_crate[(name, version)].append(text)
        patched_by_crate[(name, version)].extend(patched)
    print("  Run in infra/binary (semver-compatible update, Cargo.lock only):")
    for (name, version), texts in sorted(by_crate.items()):
        shipped, error = in_binary(name, version, cargo_dir)
        where = ("in the shipped binary" if shipped else "lockfile only, not compiled in") if error is None \
            else f"build graph unknown: {error}"
        # --precise also moves the crate's own dependencies when the fixed
        # version needs newer ones; plain -p leaves the lockfile unchanged then.
        target = precise_version(version, patched_by_crate[(name, version)])
        precise = f" --precise {target}" if target else ""
        print(f"    cargo update -p {name}@{version}{precise}    # {where}")
        for text in texts:
            print(f"        {text}")
    print("  If an update does not reach the fixed version, a direct dependency pins it: check `cargo tree -i <crate>`.")


def semgrep_section():
    print("semgrep")
    print("  Gating ERROR rules: a finding there is a real SQL injection defect; fix the code at the reported line.")
    print("  Advisory counts are review aids with known false positives. List them with:")
    print("    semgrep scan --config .semgrep/ --severity WARNING packages/core/src frontend/src")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--npm-json")
    parser.add_argument("--npm-prod-json")
    parser.add_argument("--npm-fix-plan-json", help="npm audit fix --dry-run --json output")
    parser.add_argument("--package-json", default="package.json")
    parser.add_argument("--cargo-json")
    parser.add_argument("--cargo-dir", default="infra/binary")
    args = parser.parse_args()

    print("=== What to do ===")
    overrides = (load(args.package_json) or {}).get("overrides", {})
    npm_section(load(args.npm_json), load(args.npm_prod_json), load(args.npm_fix_plan_json), overrides)
    print("")
    cargo_section(load(args.cargo_json), args.cargo_dir)
    print("")
    semgrep_section()


if __name__ == "__main__":
    main()
