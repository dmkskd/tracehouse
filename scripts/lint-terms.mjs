#!/usr/bin/env node
// Flags imprecise, non-ClickHouse wording in user-visible text (AGENTS.md, "Precise terms").
// Usage: node scripts/lint-terms.mjs [file ...]
// Without files: every tracked or new file under frontend/src, packages/core/src and docs (docs/proposals excluded).
// In .ts/.tsx/.js only string literals and JSX text are checked, so identifiers and comments never match.
// Exit code 1 when a term is found.
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';

/** Term, what to write in its place, and whether only UI text in code is checked (the word is fine as a verb in prose). */
const TERMS = [
  [/\bbusiest\b/i, 'name the measure: max active parts per partition, max CPU per minute'],
  [/\bheaviest\b|\bheavy hitters?\b/i, 'name the column: largest memory_usage, most read_bytes'],
  [/\bhottest\b/i, 'name the column the ranking uses'],
  [/\bkeep(?:s|ing)? up\b|\bkept up\b/i, 'name the ClickHouse evidence: DelayedInserts, RejectedInserts, active parts against parts_to_delay_insert'],
  [/\bpil(?:e|es|ing) up\b/i, 'name the count: active parts, parts_to_delay_insert'],
  [/\bun-?mergeable\b/i, 'name the cause: the merge error, or the mutation version'],
  [/\bin-?flow\b|\bout-?flow\b/i, 'NewPart, MergeParts, part_log event types'],
  [/\bdrain(?:s|ed|ing)?\b/i, 'name the system table state: no rows in system.replication_queue'],
  [/\bcounted\b|\bone each\b/i, 'name the hosts or the scope, or remove the label', true],
];

const CODE = /\.(tsx?|jsx?|mjs)$/;
const TEXT = /\.(md|html)$/;

/** User-visible text of a code line: string literal and JSX text contents. */
function codeText(line) {
  if (/^\s*(\/\/|\*|\/\*)/.test(line)) return '';
  const parts = [];
  for (const m of line.matchAll(/'((?:[^'\\]|\\.)*)'|"((?:[^"\\]|\\.)*)"|`((?:[^`\\]|\\.)*)`|>([^<>{}]+)</g)) {
    parts.push((m[1] ?? m[2] ?? m[3] ?? m[4] ?? '').replace(/\$\{[^}]*\}/g, ' '));
  }
  return parts.join(' | ');
}

function defaultFiles() {
  const out = execFileSync('git', ['ls-files', '-co', '--exclude-standard', '--', 'frontend/src', 'packages/core/src', 'docs'], { encoding: 'utf8' });
  return out.split('\n').filter(f => f && !f.startsWith('docs/proposals/') && (CODE.test(f) || TEXT.test(f)));
}

const files = process.argv.length > 2 ? process.argv.slice(2) : defaultFiles();
let hits = 0;
for (const file of files) {
  if (!existsSync(file) || !(CODE.test(file) || TEXT.test(file))) continue;
  readFileSync(file, 'utf8').split('\n').forEach((line, i) => {
    // `_` separates words: column aliases (heaviest_query) become UI headers (Heaviest Query).
    const text = (CODE.test(file) ? codeText(line) : line).replace(/_/g, ' ');
    for (const [pattern, instead, codeOnly] of TERMS) {
      if (codeOnly && !CODE.test(file)) continue;
      const m = pattern.exec(text);
      if (m) { hits++; console.log(`${file}:${i + 1}: "${m[0]}" -> ${instead}`); }
    }
  });
}
if (hits) {
  console.log(`\n${hits} imprecise term(s). Use ClickHouse's own names (AGENTS.md, "Precise terms").`);
  process.exit(1);
}
