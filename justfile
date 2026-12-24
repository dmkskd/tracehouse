# TraceHouse - Development Commands

# Repository-managed commands use the canonical ClickHouse images from here.
# Explicit environment variables take precedence over values in the file.
set dotenv-path := "infra/clickhouse.env"

# Default: show available commands
default:
    @just --list --unsorted

# ─────────────────────────────────────────────────────────────────
# STATUS
# ─────────────────────────────────────────────────────────────────

# Show status of all services (Docker, K8s, Local, frontend)
[group('status')]
status:
    #!/usr/bin/env bash
    G='\033[0;32m'; R='\033[0;31m'; Y='\033[1;33m'; D='\033[0;90m'; N='\033[0m'
    up() { echo -e "  ${G}UP${N}  $1 ${D}$2${N}"; }
    down() { echo -e "  ${R}--${N}  $1 ${D}$2${N}"; }
    echo ""
    echo "=== Local Binary ==="
    if [ -f "infra/local/clickhouse.pid" ] && kill -0 $(cat infra/local/clickhouse.pid 2>/dev/null) 2>/dev/null; then
        up "ClickHouse" "localhost:9000 / :8123"
    else
        down "ClickHouse"
    fi
    echo ""
    echo "=== Docker Compose ==="
    if docker compose -f infra/docker/docker-compose.yml ps --status running 2>/dev/null | grep -q "tracehouse-dev"; then
        up "ClickHouse" "localhost:9000 / :8123"
    else
        down "ClickHouse"
    fi
    if docker compose -f infra/docker/docker-compose.yml ps --status running 2>/dev/null | grep -q "tracehouse-prometheus"; then
        up "Prometheus" "localhost:9090"
    else
        down "Prometheus"
    fi
    if docker compose -f infra/docker/docker-compose.yml ps --status running 2>/dev/null | grep -q "tracehouse-grafana"; then
        up "Grafana" "localhost:3001"
    else
        down "Grafana"
    fi
    echo ""
    echo "=== Kubernetes (Kind) ==="
    if kind get clusters 2>/dev/null | grep -q "tracehouse-dev"; then
        up "Kind cluster" "tracehouse-dev"
        CH_READY=$(kubectl get pods -n clickhouse -l app=dev-cluster-clickhouse -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{" "}{end}' 2>/dev/null)
        CH_COUNT=$(echo "$CH_READY" | wc -w | tr -d ' ')
        CH_UP=$(echo "$CH_READY" | grep -o "True" | wc -l | tr -d ' ')
        if [ "$CH_COUNT" -gt 0 ] 2>/dev/null; then
            if [ "$CH_UP" -eq "$CH_COUNT" ]; then
                up "ClickHouse" "${CH_UP}/${CH_COUNT} replicas ready"
            else
                echo -e "  ${Y}!!${N}  ClickHouse ${D}${CH_UP}/${CH_COUNT} replicas ready${N}"
            fi
        else
            down "ClickHouse" "no pods"
        fi
        if kubectl get deployment prometheus -n clickhouse &>/dev/null; then
            PROM_READY=$(kubectl get deployment prometheus -n clickhouse -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
            if [ "${PROM_READY:-0}" -gt 0 ]; then up "Prometheus" "localhost:9090"; else down "Prometheus"; fi
        else
            down "Prometheus"
        fi
        if kubectl get deployment grafana -n clickhouse &>/dev/null; then
            GRAF_READY=$(kubectl get deployment grafana -n clickhouse -o jsonpath='{.status.readyReplicas}' 2>/dev/null)
            if [ "${GRAF_READY:-0}" -gt 0 ]; then up "Grafana" "localhost:3001"; else down "Grafana"; fi
        else
            down "Grafana"
        fi
    else
        down "Kind cluster" "not created"
    fi
    echo ""
    echo "=== App Services ==="
    if pgrep -f "vite" >/dev/null 2>&1; then
        up "Frontend" "localhost:5173"
    else
        down "Frontend"
    fi
    echo ""

# ─────────────────────────────────────────────────────────────────
# SERVICES
# ─────────────────────────────────────────────────────────────────

# Start everything: infra (Docker Compose with all profiles) + frontend
[group('services')]
start: (docker-start-full-bg) (frontend-start-bg)
    @echo ""
    @echo "All services started"
    @echo "  ClickHouse: localhost:9000 / :8123"
    @echo "  Prometheus: localhost:9090"
    @echo "  Grafana:    localhost:3001"
    @echo "  Frontend:   localhost:5173"
    @echo ""
    @echo "Open browser on http://localhost:5173 to access the app"
    @echo ""
    @echo "Status: just status"
    @echo "Stop:   just stop"

# Stop all services + infra
[group('services')]
stop: (frontend-stop) (docker-stop)
    @echo "All services stopped"

# Restart all
[group('services')]
restart: stop start

# Start frontend (foreground - see logs directly)
[group('services')]
frontend-start *args="": install proxy-start
    cd frontend && npm run dev -- {{args}}

# Start frontend (background)
[group('services')]
frontend-start-bg: install
    @mkdir -p logs
    @echo "Starting CORS proxy on :8990..."
    @npx tracehouse-proxy 2>&1 | while IFS= read -r line; do echo "$(date '+%Y-%m-%d %H:%M:%S') $line"; done >> logs/proxy.log &
    @echo "Starting frontend..."
    @cd frontend && npm run dev >> ../logs/frontend.log 2>&1 &

# Stop frontend only
[group('services')]
frontend-stop:
    @echo "Stopping frontend..."
    @-pkill -f "vite" 2>/dev/null || true
    @echo "Stopping CORS proxy..."
    @-pkill -f "tracehouse-proxy" 2>/dev/null || true

# Restart frontend only
[group('services')]
frontend-restart *args="": frontend-stop (frontend-start args)

# Used by frontend-start so the proxy does not block Vite from starting.
# Stop it with `just proxy-stop`; use `just proxy-run` for foreground operation.
# Start the CORS proxy in the background; returns immediately and writes logs/proxy.log.
[group('services')]
proxy-start:
    @mkdir -p logs
    @echo "Starting CORS proxy on :8990..."
    @npx tracehouse-proxy 2>&1 | while IFS= read -r line; do echo "$(date '+%Y-%m-%d %H:%M:%S') $line"; done >> logs/proxy.log &

# Unlike proxy-start, this intentionally occupies the terminal.
# Run the CORS proxy in the foreground; shows logs and stops when you press Ctrl-C.
[group('services')]
proxy-run:
    @echo "Running CORS proxy on :8990 (press Ctrl-C to stop)..."
    npx tracehouse-proxy

# Safe to run when the proxy is not running.
# Stop a background CORS proxy started by `just proxy-start`.
[group('services')]
proxy-stop:
    @echo "Stopping CORS proxy..."
    @-pkill -f "tracehouse-proxy" 2>/dev/null || true

# ─────────────────────────────────────────────────────────────────
# INFRASTRUCTURE (Local Binary - No Containers)
# ─────────────────────────────────────────────────────────────────

# Start ClickHouse locally (no Docker/K8s)
[group('local')]
local-start:
    @./infra/local/setup.sh

# Stop local ClickHouse
[group('local')]
local-stop:
    @./infra/local/stop.sh

# Restart local ClickHouse
[group('local')]
local-restart: local-stop local-start


# ─────────────────────────────────────────────────────────────────
# INFRASTRUCTURE (Docker)
# ─────────────────────────────────────────────────────────────────

# Start ClickHouse + MinIO (fast, no npm builds)
[group('docker')]
docker-start:
    docker compose -f infra/docker/docker-compose.yml up

# Start ClickHouse + MinIO in background (fast, no npm builds)
[group('docker')]
docker-start-bg:
    @docker compose -f infra/docker/docker-compose.yml up -d
    @echo "Waiting for ClickHouse..."
    @sleep 3

# Start everything: ClickHouse + MinIO + Prometheus + Grafana + Tempo (builds Grafana plugin first)
[group('docker')]
docker-start-full grafana_version="13.1.13": grafana-plugin-build
    GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full up

# Start everything in background (builds Grafana plugin first)
[group('docker')]
docker-start-full-bg grafana_version="13.1.13": grafana-plugin-build
    @GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full up -d
    @echo "Waiting for ClickHouse..."
    @sleep 3

# Start everything without installing or mounting the TraceHouse Grafana plugin
[group('docker')]
docker-start-full-no-plugin grafana_version="13.1.13":
    GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml --profile full up

# Start everything with an already-packaged Grafana plugin ZIP instead of local dist
[group('docker')]
docker-start-full-plugin-zip plugin_zip grafana_version="13.1.13":
    #!/usr/bin/env bash
    set -euo pipefail
    PLUGIN_ZIP="{{plugin_zip}}"
    if [[ ! -f "$PLUGIN_ZIP" ]]; then
      echo "Plugin ZIP not found: $PLUGIN_ZIP" >&2
      exit 1
    fi
    PLUGIN_ZIP="$(cd "$(dirname "$PLUGIN_ZIP")" && pwd)/$(basename "$PLUGIN_ZIP")"
    STAGE="/private/tmp/tracehouse-grafana-plugin-release"
    rm -rf "$STAGE"
    mkdir -p "$STAGE"
    unzip -q "$PLUGIN_ZIP" -d "$STAGE"
    if [[ -d "$STAGE/dmkskd-tracehouse-app" ]]; then
      PLUGIN_DIR="$STAGE/dmkskd-tracehouse-app"
    elif [[ -f "$STAGE/plugin.json" ]]; then
      PLUGIN_DIR="$STAGE"
    else
      echo "Plugin ZIP must contain dmkskd-tracehouse-app/ or plugin.json at its root: $PLUGIN_ZIP" >&2
      exit 1
    fi
    echo "Using packaged Grafana plugin: $PLUGIN_ZIP"
    echo "Extracted plugin mount: $PLUGIN_DIR"
    GRAFANA_VERSION="{{grafana_version}}" GRAFANA_PLUGIN_DIR="$PLUGIN_DIR" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full stop grafana >/dev/null 2>&1 || true
    GRAFANA_VERSION="{{grafana_version}}" GRAFANA_PLUGIN_DIR="$PLUGIN_DIR" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full rm -f grafana >/dev/null 2>&1 || true
    GRAFANA_VERSION="{{grafana_version}}" GRAFANA_PLUGIN_DIR="$PLUGIN_DIR" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full up

# Download the Grafana plugin ZIP from a GitHub release and run that exact packaged artifact
[group('docker')]
docker-start-full-release tag grafana_version="13.1.13":
    #!/usr/bin/env bash
    set -euo pipefail
    DOWNLOAD_DIR="/private/tmp/tracehouse-grafana-plugin-release-download"
    rm -rf "$DOWNLOAD_DIR"
    mkdir -p "$DOWNLOAD_DIR"
    gh release download "{{tag}}" --pattern "dmkskd-tracehouse-app-[0-9]*.zip" --dir "$DOWNLOAD_DIR" --clobber
    ZIP_COUNT="$(find "$DOWNLOAD_DIR" -maxdepth 1 -name "dmkskd-tracehouse-app-[0-9]*.zip" -type f | wc -l | tr -d ' ')"
    if [[ "$ZIP_COUNT" != "1" ]]; then
      echo "Expected one plugin ZIP in release {{tag}}, found $ZIP_COUNT" >&2
      find "$DOWNLOAD_DIR" -maxdepth 1 -name "dmkskd-tracehouse-app-*.zip" -type f | sort >&2
      exit 1
    fi
    PLUGIN_ZIP="$(find "$DOWNLOAD_DIR" -maxdepth 1 -name "dmkskd-tracehouse-app-[0-9]*.zip" -type f | sort | sed -n '1p')"
    just docker-start-full-plugin-zip "$PLUGIN_ZIP" "{{grafana_version}}"

# Rebuild plugin, recreate Grafana, and remove Grafana's persisted dashboards/cache
[group('docker')]
docker-refresh-grafana-plugin grafana_version="13.1.13": grafana-plugin-build
    @GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full stop grafana
    @GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full rm -f grafana
    @docker volume rm tracehouse_tracehouse-grafana-data 2>/dev/null || true
    @GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full up -d grafana
    @echo "Grafana plugin refreshed at http://localhost:3001"

# Fast plugin iteration: rebuild mounted plugin dist and restart Grafana without reinstalling deps or clearing data
[group('docker')]
docker-refresh-grafana-plugin-fast grafana_version="13.1.13": grafana-plugin-build-fast
    @GRAFANA_VERSION="{{grafana_version}}" docker compose -f infra/docker/docker-compose.yml -f infra/docker/docker-compose.plugin.yml --profile full restart grafana
    @echo "Grafana plugin fast-refreshed at http://localhost:3001"

# Stop Docker containers in all profiles, preserving containers and data
[group('docker')]
docker-stop:
    @docker compose -f infra/docker/docker-compose.yml --profile '*' stop --timeout 60

# Resume existing Docker containers without rebuilding or recreating services
[group('docker')]
docker-resume:
    @docker compose -f infra/docker/docker-compose.yml --profile '*' start

# Delete Docker containers, networks, and persistent volumes in all profiles
[group('docker')]
docker-destroy:
    @docker compose -f infra/docker/docker-compose.yml --profile '*' down --volumes --remove-orphans

# Restart docker infrastructure
[group('docker')]
docker-restart: docker-stop docker-start

# ─────────────────────────────────────────────────────────────────
# INFRASTRUCTURE (Kubernetes / Kind)
# ─────────────────────────────────────────────────────────────────

# Create Kind cluster with ClickHouse Cloud operator (default)
[group('k8s')]
k8s-start:
    @./infra/k8s/setup.sh

# Create Kind cluster with Altinity operator
[group('k8s')]
k8s-start-altinity:
    @./infra/k8s/setup.sh --operator altinity

# Build and deploy the local TraceHouse app into the existing Kind Grafana instance
[group('k8s')]
k8s-grafana: grafana-plugin-build
    @bash infra/k8s/deploy-grafana.sh

# Stop Kind nodes, preserving cluster resources and local data
[group('k8s')]
k8s-stop:
    @bash infra/k8s/cluster-lifecycle.sh stop

# Resume the existing Kind cluster without reapplying manifests
[group('k8s')]
k8s-resume:
    @bash infra/k8s/cluster-lifecycle.sh resume

# Delete the Kind cluster and its local data permanently
[group('k8s')]
k8s-destroy:
    @bash infra/k8s/teardown.sh

# Show cluster status
[group('k8s')]
k8s-status:
    @echo "=== Cluster ===" 
    @kubectl cluster-info --context kind-tracehouse-dev 2>/dev/null || echo "Cluster not running"
    @echo ""
    @echo "=== Pods ==="
    @kubectl get pods -n clickhouse 2>/dev/null || true
    @echo ""
    @echo "=== Services ==="
    @kubectl get svc -n clickhouse 2>/dev/null || true

# Connect to ClickHouse via kubectl exec
[group('k8s')]
k8s-connect:
    @kubectl exec -it -n clickhouse $(kubectl get pod -n clickhouse -l app=dev-cluster-clickhouse -o jsonpath='{.items[0].metadata.name}') -- clickhouse client

# View ClickHouse logs
[group('k8s')]
k8s-logs:
    @kubectl logs -n clickhouse -l app=dev-cluster-clickhouse -f

# View operator logs
[group('k8s')]
k8s-operator-logs:
    @kubectl logs -n clickhouse-operator-system -l control-plane=controller-manager -f

# Restart ClickHouse pods
[group('k8s')]
k8s-restart:
    @kubectl rollout restart statefulset -n clickhouse

# Create Kind cluster with Altinity operator — large (4 shards × 2 replicas, 8 workers)
[group('k8s')]
k8s-start-altinity-large:
    @./infra/k8s/altinity-large/setup.sh

# ─────────────────────────────────────────────────────────────────
# LOGS
# ─────────────────────────────────────────────────────────────────

# View frontend logs
[group('logs')]
logs-frontend:
    @mkdir -p logs
    @touch logs/frontend.log
    @tail -f logs/frontend.log

# View all logs
[group('logs')]
logs:
    @mkdir -p logs
    @touch logs/frontend.log logs/proxy.log
    @tail -f logs/frontend.log logs/proxy.log

# ─────────────────────────────────────────────────────────────────
# TEST DATA
# ─────────────────────────────────────────────────────────────────

# Generate test data (positional args): just generate-data <rows> <partitions> <batch>
# Works with both Docker and K8s (connects via localhost:9000)
# Launch TUI to orchestrate all data tools from a single dashboard
[group('data')]
data-tools-tui *args="":
    uv run --project tools/data-utils tracehouse-data-tools-tui {{args}}

# Persistent users, roles, policies, views and a two-stage materialized-view cascade
[group('data')]
object-demo *args="setup":
    uv run --project tools/data-utils tracehouse-objects {{args}}

# When args are omitted, the script reads defaults from .env (CH_GEN_*)
[group('data')]
generate-data table="all" *args="":
    #!/usr/bin/env bash
    TABLE_FLAG=""
    case "{{table}}" in
        taxi) TABLE_FLAG="--taxi-only" ;;
        synthetic) TABLE_FLAG="--synthetic-only" ;;
        uk) TABLE_FLAG="--uk-only" ;;
        web) TABLE_FLAG="--web-only" ;;
    esac
    uv run --project tools/data-utils tracehouse-generate $TABLE_FLAG {{args}}

# Generate test data (quick - 1M rows, small batches for many parts)
[group('data')]
generate-data-quick:
    uv run --project tools/data-utils tracehouse-generate --rows 1000000 --partitions 1 --batch-size 10000

# Generate test data (heavy - many small batches to trigger lots of merges)
[group('data')]
generate-data-heavy:
    uv run --project tools/data-utils tracehouse-generate --rows 10000000 --partitions 1 --batch-size 10000

# Run queries to generate activity for monitoring
# When args are omitted, the script reads defaults from .env (CH_QUERY_*)
# Example for heavy load: just run-queries --slow-workers 10 --s3-workers 6 --slow-interval 0.3
[group('data')]
run-queries *args="":
    uv run --project tools/data-utils tracehouse-queries {{args}}

# Generate safe operational events for the Time Travel event timeline
# Defaults also include a disposable failed background mutation for Merge Tracker and Events
[group('data')]
run-events *args="":
    uv run --project tools/data-utils tracehouse-events {{args}}

# Run mutations (UPDATE/DELETE) to test mutation monitoring
# When args are omitted, the script reads defaults from .env (CH_MUTATION_*)
[group('data')]
run-mutations *args="":
    uv run --project tools/data-utils tracehouse-mutations {{args}}

# Run heavy mutations only
[group('data')]
run-mutations-heavy *args="":
    uv run --project tools/data-utils tracehouse-mutations --heavy-only {{args}}

# Run lightweight mutations only
[group('data')]
run-mutations-light *args="":
    uv run --project tools/data-utils tracehouse-mutations --lightweight-only {{args}}

# Reset and regenerate test data
[group('data')]
regenerate-data *args="":
    uv run --project tools/data-utils tracehouse-generate --drop {{args}}

# Drop test tables (works with both Docker and K8s via localhost)
[group('data')]
drop-data confirm="":
    uv run --project tools/data-utils tracehouse-drop {{confirm}}

# ─────────────────────────────────────────────────────────────────
# TESTING & QUALITY
# ─────────────────────────────────────────────────────────────────

# Run all tests (frontend + Grafana + core unit + core integration + scripts)
[group('test')]
test: test-frontend test-grafana test-core test-core-integration test-data-utils

[group('test')]
test-timezone:
    CH_TEST_URL="${CH_TEST_URL:-http://localhost:8123}" npm run test:integration --workspace packages/core -- src/__tests__/integration/timeline-timezone.integration.test.ts

# All migrated service SQL contracts. Isolated containers unless CH_TEST_URL is set.
# Override their server timezone with CLICKHOUSE_TEST_TIMEZONE=UTC (or Europe/Copenhagen).
[group('test')]
test-timezone-integration *args="":
    npm run test:integration --workspace packages/core -- src/__tests__/integration/timeline-timezone.integration.test.ts src/__tests__/integration/events-timezone.integration.test.ts src/__tests__/integration/query-timezone.integration.test.ts src/__tests__/integration/merge-timezone.integration.test.ts src/__tests__/integration/part-timezone.integration.test.ts src/__tests__/integration/analytics-timezone.integration.test.ts src/__tests__/integration/engine-overview-timezone.integration.test.ts {{args}}

# Shared parser contract under three Node host timezones; no running services needed.
[group('test')]
test-timezone-parser:
    #!/usr/bin/env bash
    set -euo pipefail
    for parser_timezone in UTC Europe/Copenhagen America/New_York; do
      TZ="$parser_timezone" npm test --workspace packages/core -- src/utils/__tests__/absolute-timestamp.test.ts src/utils/__tests__/absolute-microseconds.test.ts src/mappers/__tests__/utc-timestamp.test.ts src/queries/__tests__/utc-boundaries.test.ts src/__tests__/comparison-scan-start.test.ts
    done

# Install engines for the isolated parser browser matrix.
[group('test')]
test-timezone-browser-setup:
    cd packages/e2e && bash ./playwright.sh install chromium webkit firefox

# Browser parser contract only; does not start or change ClickHouse/Grafana.
[group('test')]
test-timezone-browser *args="":
    npm run build --workspace packages/core
    npm run test:timezone --workspace packages/e2e -- {{args}}

# Read-only parity checks using running dev frontend (:5173), CH (:8123), GF (:3001).
[group('test')]
test-timezone-transports *args="":
    npm run build --workspace packages/core
    npm run test:timezone-transports --workspace packages/e2e -- {{args}}

# Run frontend tests
[group('test')]
test-frontend:
    cd frontend && npm test

# Run Grafana plugin component tests and swapped-module type checks
[group('test')]
test-grafana:
    npm test --workspace=dmkskd-tracehouse-app

# Run core unit tests
[group('test')]
test-core:
    cd packages/core && npx vitest run

# Run core integration tests (requires Docker)
[group('test')]
test-core-integration *args="":
    cd packages/core && npx vitest run --config vitest.integration.config.ts {{args}}

# Run proxy integration tests (requires Docker)
[group('test')]
test-proxy-integration:
    cd packages/proxy && npx vitest run --config vitest.integration.config.ts

# Run all ClickHouse-backed integration suites with the shared image.
# Override without changing files:
#   CLICKHOUSE_IMAGE=clickhouse/clickhouse-server:23.8.16.40-alpine just test-clickhouse
[group('test')]
test-clickhouse: test-core-integration test-proxy-integration test-data-utils

# Show the effective server and Keeper images loaded by just.
[group('test')]
clickhouse-images:
    @printf 'CLICKHOUSE_IMAGE=%s\nCLICKHOUSE_KEEPER_IMAGE=%s\n' "$CLICKHOUSE_IMAGE" "$CLICKHOUSE_KEEPER_IMAGE"

# Run only tests matching a domain tag (e.g. just test-tag security)
[group('test')]
test-tag tag:
    cd packages/core && npx vitest run --tags-filter="{{tag}}"
    cd frontend && npx vitest run --tags-filter="{{tag}}"

# List all available test tags
[group('test')]
test-list-tags:
    cd packages/core && npx vitest --list-tags
    cd frontend && npx vitest --list-tags

# Print test results grouped by tag (run tests first)
[group('test')]
test-summary:
    #!/usr/bin/env node
    const fs = require('fs');
    const paths = [
      'packages/core/test-reports/results.json',
      'frontend/test-reports/results.json',
    ];
    const byTag = {};
    let total = 0, passed = 0, failed = 0;
    for (const p of paths) {
      if (!fs.existsSync(p)) continue;
      const data = JSON.parse(fs.readFileSync(p, 'utf8'));
      for (const suite of data.testResults || []) {
        for (const t of suite.assertionResults || []) {
          total++;
          if (t.status === 'passed') passed++;
          if (t.status === 'failed') failed++;
          const tags = t.tags?.length ? t.tags : ['untagged'];
          for (const tag of tags) {
            byTag[tag] = byTag[tag] || { passed: 0, failed: 0, skipped: 0 };
            byTag[tag][t.status === 'passed' ? 'passed' : t.status === 'failed' ? 'failed' : 'skipped']++;
          }
        }
      }
    }
    console.log(`\n  Total: ${passed} passed, ${failed} failed, ${total} tests\n`);
    console.log('  Tag                Passed  Failed  Total');
    console.log('  ' + '─'.repeat(45));
    for (const [tag, s] of Object.entries(byTag).sort((a, b) => b[1].passed - a[1].passed)) {
      const t = s.passed + s.failed + s.skipped;
      console.log(`  ${tag.padEnd(19)} ${String(s.passed).padStart(6)}  ${String(s.failed).padStart(6)}  ${String(t).padStart(5)}`);
    }
    console.log('');

# Open HTML test report in browser (run tests first)
[group('test')]
test-report:
    cd packages/core && npx vite preview --outDir test-reports/html --open

# Install the workspace Playwright version's Chromium binaries (reuses the local cache)
[group('test')]
e2e-setup:
    npm run test:setup --workspace packages/e2e

# Run Playwright e2e tests (installs Chromium, starts ClickHouse + Vite dev server)
[group('test')]
e2e *args="":
    npm test --workspace packages/e2e -- {{args}}

# Run e2e tests with interactive UI
[group('test')]
e2e-ui: e2e-setup
    npm run test:ui --workspace packages/e2e

# Run e2e tests with visible browser (slow=ms, default 500)
[group('test')]
e2e-headed slow="500": e2e-setup
    cd packages/e2e && SLOWMO={{slow}} bash ./playwright.sh test --headed --workers=1

# Build the real Grafana plugin and smoke-test it in provisioned Grafana + ClickHouse.
[group('test')]
e2e-grafana grafana_version="13.1.0" port="3003": e2e-setup
    GRAFANA_VERSION="{{grafana_version}}" GRAFANA_E2E_PORT="{{port}}" npm run test:grafana --workspace packages/e2e

# Run Python data-utils tests (requires Docker)
[group('test')]
test-data-utils:
    cd tools/data-utils && uv run --group test python -m pytest tests/ -v

# Format code
[group('test')]
fmt:
    cd frontend && npm run lint -- --fix

# Run security scan (npm audit + cargo audit + local semgrep rules). Registry rules: security-scan-deep
# Prints a "What to do" summary at the end; the full output is also saved to test-reports/security-scan.txt
[group('test')]
security-scan:
    #!/usr/bin/env bash
    REPORT=test-reports/security-scan.txt
    mkdir -p test-reports
    WORK=$(mktemp -d)
    trap 'rm -rf "$WORK"' EXIT
    {
    EXIT=0
    echo "=== npm audit ==="
    # Gates on critical only. The full report still prints at every severity —
    # --audit-level changes the exit code, not the output. Most of the 30-odd
    # high/moderate findings are transitive through @grafana/ui and cannot be
    # cleared without a breaking Grafana bump, so gating lower means a red
    # build that never goes green and stops being read.
    npm audit --audit-level=critical || EXIT=$?
    echo ""
    echo "=== cargo audit ==="
    {{just_executable()}} security-scan-cargo || EXIT=$?
    echo ""
    echo "=== semgrep ==="
    if ! command -v semgrep &>/dev/null; then
        echo "semgrep is not installed."
        echo "Install it with: ./scripts/setup.sh --security"
        EXIT=1
    else
        echo "--- local ClickHouse SQL injection rules ---"
        {{just_executable()}} security-scan-sql || EXIT=$?
        echo ""
        # Advisory pass: pinned registry rulesets, never gating. The registry
        # serves these, so the rule set can change upstream without a commit
        # here — not something to fail a build on. The local rules above are
        # the deterministic, offline, gating ones.
        #
        # Pinned rather than --config auto: auto selects by language, so it
        # pulled the whole Express server-side set onto browser React code
        # (express is only in packages/proxy) and spent the scan budget on
        # rules that cannot fire.
        #
        # --timeout 30: taint-mode rules cost superlinear time in scope size
        # and the 5s default aborts them on our 1500-2800 line components.
        # --timeout-threshold 0: without it semgrep drops the whole FILE from
        # every remaining rule after 3 timeouts, losing coverage silently on
        # exactly the largest files.
        echo ""
        echo "Registry rules are not run here — they take ~3 min and never gate."
        echo "Run them with: just security-scan-deep"
    fi

    # Same audits as JSON for the summary. Non-zero exits here mean "findings",
    # already counted by the gating runs above.
    echo ""
    npm audit --json > "$WORK/npm.json"
    npm audit --omit=dev --json > "$WORK/npm-prod.json"
    npm audit fix --dry-run --json > "$WORK/npm-fix-plan.json"
    if command -v cargo-audit &>/dev/null; then
        (cd infra/binary && cargo audit --json --no-fetch) > "$WORK/cargo.json"
    fi
    python3 scripts/security-scan-summary.py \
        --npm-json "$WORK/npm.json" --npm-prod-json "$WORK/npm-prod.json" \
        --npm-fix-plan-json "$WORK/npm-fix-plan.json" \
        --cargo-json "$WORK/cargo.json" --cargo-dir infra/binary
    exit $EXIT
    } 2>&1 | tee "$REPORT"
    STATUS=${PIPESTATUS[0]}
    echo ""
    echo "Report saved to $REPORT"
    exit $STATUS

# Split out of security-scan so the everyday command stays fast; run in CI or before a release.
# Registry semgrep pass (~3 min, advisory only, never gates)
[group('test')]
security-scan-deep:
    #!/usr/bin/env bash
    if ! command -v semgrep &>/dev/null; then
        echo "semgrep is not installed."
        echo "Install it with: ./scripts/setup.sh --security"
        exit 1
    fi
    # Never gating: the registry serves these rules, so the set can change
    # upstream without a commit here. The local .semgrep/ rules in
    # security-scan-sql are the deterministic, offline, gating ones.
    #
    # Pinned rather than --config auto: auto selects by language, so it pulled
    # the whole Express server-side set onto browser React code (express is
    # only in packages/proxy) and spent the scan budget on rules that cannot
    # fire. Pinning cut it to 74 rules; p/typescript still bundles a few
    # javascript.express.* rules, so the noise is reduced, not gone.
    #
    # --timeout 15: taint-mode rules cost superlinear time in scope size, and
    # the 5s default aborts them on our 1500-2800 line components. 15s is a
    # compromise — most of the wall clock is a serial tail of two or three
    # huge files, so every extra second here costs real time.
    # --timeout-threshold 0: without it semgrep drops the whole FILE from
    # every remaining rule after 3 timeouts, losing coverage silently on
    # exactly the largest files.
    semgrep scan --config p/typescript --config p/react --config p/xss \
        --timeout 15 --timeout-threshold 0 \
        --metrics=off --disable-version-check \
        packages/ frontend/src/

# Run only the local ClickHouse SQL injection rules (offline, no registry)
[group('test')]
security-scan-sql:
    #!/usr/bin/env bash
    # Self-test the rules against .semgrep/clickhouse-sql-injection.ts first, so
    # a broken rule fails loudly instead of silently matching nothing.
    EXIT=0
    semgrep --test \
        --config .semgrep/clickhouse-sql-injection.yaml \
        .semgrep/clickhouse-sql-injection.ts \
        --metrics=off --disable-version-check || EXIT=$?

    # Advisory pass: WARNING-level audit rules. Counts only — these are review
    # aids with known false positives, and never affect the exit code.
    # (Semgrep labels every local finding "Blocking" regardless of severity;
    # that is a cloud-policy artifact and means nothing here, hence counts only.)
    echo ""
    echo "--- advisory (not gating, review only) ---"
    semgrep scan --config .semgrep/ --severity WARNING \
        --timeout 15 --timeout-threshold 0 \
        --metrics=off --disable-version-check --json \
        packages/core/src frontend/src 2>/dev/null \
      | python3 -c 'import json,sys,collections; d=json.load(sys.stdin); c=collections.Counter(r["check_id"].split(".")[-1] for r in d["results"]); [print(f"  {v:4d}  {k}") for k,v in c.most_common()] or print("  none")' || true

    # Gating pass: ERROR-level rules only. These are false-positive free, so any
    # finding is a real defect and fails the build. --error sets a non-zero exit.
    echo ""
    echo "--- gating (ERROR only) ---"
    # --timeout 15 (default 5): the quote-escaping rule's four unconstrained
    # $V patterns abort on our 1500-2800 line components. --timeout-threshold 0
    # keeps a timeout from dropping the whole file from the remaining rules.
    semgrep scan --config .semgrep/ --severity ERROR --error \
        --timeout 15 --timeout-threshold 0 \
        --metrics=off --disable-version-check \
        packages/core/src frontend/src || EXIT=$?
    exit $EXIT

# Audit Rust dependencies (infra/binary) against the RustSec advisory DB
[group('test')]
security-scan-cargo:
    #!/usr/bin/env bash
    if ! command -v cargo-audit &>/dev/null; then
        echo "cargo-audit is not installed."
        echo "Install it with: ./scripts/setup.sh --security"
        exit 1
    fi
    # Cargo.lock records every optional dependency of every crate, including
    # ones no enabled feature pulls in (reqwest's quinn/http3 stack, for one),
    # so cargo-audit reports crates that are never compiled into the binary.
    # Cross-check a finding before acting on it:
    #     cd infra/binary && cargo tree -i <crate>
    # No output means the crate is lockfile-only and not in the build graph.
    cd infra/binary && cargo audit

# ─────────────────────────────────────────────────────────────────
# GRAFANA APP PLUGIN
# ─────────────────────────────────────────────────────────────────

# Build the Grafana app plugin (full TraceHouse)
[group('grafana-app')]
grafana-plugin-build: install grafana-plugin-install
    @echo "Building Grafana app plugin..."
    npm run build --workspace=packages/core
    npm run build --workspace=packages/ui-shared
    cd grafana-app-plugin && npm run build
    @echo "Grafana app plugin built → grafana-app-plugin/dist/"

# Fast Grafana app plugin rebuild for local iteration; assumes npm deps are already installed
[group('grafana-app')]
grafana-plugin-build-fast:
    @echo "Fast-building Grafana app plugin..."
    npm run build --workspace=packages/core
    npm run build --workspace=packages/ui-shared
    cd grafana-app-plugin && npm run build
    @echo "Grafana app plugin fast-built → grafana-app-plugin/dist/"

# Build and package the Grafana plugin using the same ZIP layout as the GitHub release workflow
[group('grafana-app')]
grafana-plugin-package-local: grafana-plugin-build
    #!/usr/bin/env bash
    set -euo pipefail
    bash grafana-app-plugin/scripts/package-plugin.sh release

# Dev build with watch mode
[group('grafana-app')]
grafana-plugin-dev: install grafana-plugin-install
    cd grafana-app-plugin && npm run dev

# Dev build with watch mode; assumes npm deps are already installed
[group('grafana-app')]
grafana-plugin-dev-fast:
    npm run build --workspace=packages/core
    npm run build --workspace=packages/ui-shared
    cd grafana-app-plugin && npm run dev

# Install Grafana plugin dependencies
[group('grafana-app')]
grafana-plugin-install:
    npm run deps:install

# Run Grafana plugin validator (requires Docker). Pass analyzer name to run a single check.
[group('grafana-app')]
grafana-plugin-validate *analyzer="":
    ./grafana-app-plugin/scripts/validate.sh {{analyzer}}

# Show examples for the minimal Grafana plugin test stack
[group('grafana-app')]
grafana-plugin-test-help:
    @echo "Release ZIP test:"
    @echo "  just grafana-plugin-test-release v0.16.13"
    @echo "  just grafana-plugin-test-release v0.16.13 13.1.0"
    @echo "  just grafana-plugin-test-release v0.16.13 13.1.0 3005"
    @echo ""
    @echo "Local dist test:"
    @echo "  just grafana-plugin-test-local"
    @echo "  just grafana-plugin-test-local 13.1.0"
    @echo "  just grafana-plugin-test-local 13.1.0 3005"
    @echo ""
    @echo "Local packaged ZIP test:"
    @echo "  just grafana-plugin-test-local-zip"
    @echo "  just grafana-plugin-test-local-zip 13.1.0"
    @echo "  just grafana-plugin-test-local-zip 13.1.0 3005"
    @echo "  just grafana-plugin-package-local && just grafana-plugin-test-local-zip-fast 13.1.0 3003"
    @echo "  just grafana-plugin-test-react19"
    @echo ""
    @echo "Open:"
    @echo "  http://localhost:3003/a/dmkskd-tracehouse-app"
    @echo ""
    @echo "Stop:"
    @echo "  just grafana-plugin-test-stop"

# Test a GitHub release plugin ZIP in minimal Grafana + ClickHouse; tag is required
[group('grafana-app')]
grafana-plugin-test-release tag grafana_version="13.1.0" port="3003":
    #!/usr/bin/env bash
    set -euo pipefail
    TAG="{{tag}}"
    VERSION="${TAG#v}"
    PROJECT="tracehouse-grafana-plugin-test-{{port}}"
    PLUGIN_URL="https://github.com/dmkskd/tracehouse/releases/download/${TAG}/dmkskd-tracehouse-app-${VERSION}.zip"
    PLUGIN_DIST="/private/tmp/${PROJECT}/plugin-dist"
    rm -rf "$PLUGIN_DIST"
    mkdir -p "$PLUGIN_DIST"
    docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml down --remove-orphans >/dev/null 2>&1 || true
    echo "Grafana: {{grafana_version}}"
    echo "Plugin:  ${PLUGIN_URL}"
    echo "URL:     http://localhost:{{port}}/a/dmkskd-tracehouse-app"
    GRAFANA_VERSION="{{grafana_version}}" \
    GRAFANA_TEST_PORT="{{port}}" \
    CLICKHOUSE_TEST_HTTP_PORT="$(({{port}} + 5121))" \
    GRAFANA_PLUGIN_TEST_DIST="$PLUGIN_DIST" \
    GRAFANA_INSTALL_PLUGINS="${PLUGIN_URL};dmkskd-tracehouse-app,grafana-clickhouse-datasource" \
      docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml up --pull always

# Test the locally built plugin dist in minimal Grafana + ClickHouse
[group('grafana-app')]
grafana-plugin-test-local grafana_version="13.1.0" port="3003": grafana-plugin-build
    #!/usr/bin/env bash
    set -euo pipefail
    PROJECT="tracehouse-grafana-plugin-test-{{port}}"
    PLUGIN_DIST="/private/tmp/${PROJECT}/plugin-dist"
    docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml down --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$PLUGIN_DIST"
    mkdir -p "$PLUGIN_DIST/dmkskd-tracehouse-app"
    cp -R grafana-app-plugin/dist/. "$PLUGIN_DIST/dmkskd-tracehouse-app/"
    echo "Grafana: {{grafana_version}}"
    echo "Plugin:  local grafana-app-plugin/dist"
    echo "URL:     http://localhost:{{port}}/a/dmkskd-tracehouse-app"
    GRAFANA_VERSION="{{grafana_version}}" \
    GRAFANA_TEST_PORT="{{port}}" \
    CLICKHOUSE_TEST_HTTP_PORT="$(({{port}} + 5121))" \
    GRAFANA_PLUGIN_TEST_DIST="$PLUGIN_DIST" \
      docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml up --pull always

# Test the locally packaged plugin ZIP in minimal Grafana + ClickHouse
[group('grafana-app')]
grafana-plugin-test-local-zip grafana_version="13.1.0" port="3003": grafana-plugin-package-local
    just grafana-plugin-test-local-zip-fast "{{grafana_version}}" "{{port}}"

# Test the existing locally packaged plugin ZIP without rebuilding it
[group('grafana-app')]
grafana-plugin-test-local-zip-fast grafana_version="13.1.0" port="3003":
    #!/usr/bin/env bash
    set -euo pipefail
    PROJECT="tracehouse-grafana-plugin-test-{{port}}"
    PLUGIN_ID="$(node -p "require('./grafana-app-plugin/dist/plugin.json').id")"
    PLUGIN_VERSION="$(node -p "require('./grafana-app-plugin/dist/plugin.json').info.version")"
    PLUGIN_ZIP="release/${PLUGIN_ID}-${PLUGIN_VERSION}.zip"
    STAGE="/private/tmp/${PROJECT}/zip-stage"
    PLUGIN_DIST="/private/tmp/${PROJECT}/plugin-dist"

    if [[ ! -f "$PLUGIN_ZIP" ]]; then
      echo "Packaged plugin ZIP not found: $PLUGIN_ZIP" >&2
      echo "Run: just grafana-plugin-package-local" >&2
      exit 1
    fi

    rm -rf "$STAGE"
    mkdir -p "$STAGE"
    unzip -q "$PLUGIN_ZIP" -d "$STAGE"

    docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml down --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$PLUGIN_DIST"
    mkdir -p "$PLUGIN_DIST"
    cp -R "$STAGE/${PLUGIN_ID}" "$PLUGIN_DIST/"

    echo "Grafana: {{grafana_version}}"
    echo "Plugin:  local packaged ZIP ${PLUGIN_ZIP}"
    echo "URL:     http://localhost:{{port}}/a/dmkskd-tracehouse-app"
    GRAFANA_VERSION="{{grafana_version}}" \
    GRAFANA_TEST_PORT="{{port}}" \
    CLICKHOUSE_TEST_HTTP_PORT="$(({{port}} + 5121))" \
    GRAFANA_PLUGIN_TEST_DIST="$PLUGIN_DIST" \
      docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml up --pull always

# Test the locally packaged plugin ZIP in Grafana's React 19 preview image
[group('grafana-app')]
grafana-plugin-test-react19 port="3003": grafana-plugin-package-local
    #!/usr/bin/env bash
    set -euo pipefail
    PROJECT="tracehouse-grafana-plugin-test-{{port}}"
    PLUGIN_ID="$(node -p "require('./grafana-app-plugin/dist/plugin.json').id")"
    PLUGIN_VERSION="$(node -p "require('./grafana-app-plugin/dist/plugin.json').info.version")"
    PLUGIN_ZIP="release/${PLUGIN_ID}-${PLUGIN_VERSION}.zip"
    STAGE="/private/tmp/${PROJECT}/zip-stage"
    PLUGIN_DIST="/private/tmp/${PROJECT}/plugin-dist"

    rm -rf "$STAGE"
    mkdir -p "$STAGE"
    unzip -q "$PLUGIN_ZIP" -d "$STAGE"

    docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml down --remove-orphans >/dev/null 2>&1 || true
    rm -rf "$PLUGIN_DIST"
    mkdir -p "$PLUGIN_DIST"
    cp -R "$STAGE/${PLUGIN_ID}" "$PLUGIN_DIST/"

    echo "Grafana: React 19 preview"
    echo "Image:   grafana/grafana:dev-preview-react19"
    echo "Plugin:  local packaged ZIP ${PLUGIN_ZIP}"
    echo "URL:     http://localhost:{{port}}/a/dmkskd-tracehouse-app"
    GRAFANA_IMAGE="grafana/grafana" \
    GRAFANA_VERSION="dev-preview-react19" \
    GRAFANA_TEST_PORT="{{port}}" \
    CLICKHOUSE_TEST_HTTP_PORT="$(({{port}} + 5121))" \
    GRAFANA_PLUGIN_TEST_DIST="$PLUGIN_DIST" \
      docker compose -p "$PROJECT" -f grafana-app-plugin/testing/docker-compose.yml up --pull always

# Stop the minimal Grafana plugin test stack
[group('grafana-app')]
grafana-plugin-test-stop port="":
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ -n "{{port}}" ]]; then
      docker compose -p "tracehouse-grafana-plugin-test-{{port}}" -f grafana-app-plugin/testing/docker-compose.yml down
      exit 0
    fi

    docker compose -p tracehouse-grafana-plugin-test -f grafana-app-plugin/testing/docker-compose.yml down >/dev/null 2>&1 || true
    docker compose ls --format json \
      | grep -o 'tracehouse-grafana-plugin-test-[0-9]*' \
      | sort -u \
      | while IFS= read -r project; do
          docker compose -p "$project" -f grafana-app-plugin/testing/docker-compose.yml down
        done

# ─────────────────────────────────────────────────────────────────
# SINGLE FILE BUILD
# ─────────────────────────────────────────────────────────────────

# Build the entire app as a single self-contained HTML file (works from file://)
[group('dist')]
build-single:
    cd frontend && npm run build:single

# ─────────────────────────────────────────────────────────────────
# BUILD
# ─────────────────────────────────────────────────────────────────

# Build all workspaces in dependency order (core → ui-shared → frontend)
[group('build')]
build:
    npm run build --workspace=packages/core
    npm run build --workspace=packages/ui-shared
    npm run build --workspace=frontend

# ─────────────────────────────────────────────────────────────────
# DISTRIBUTION (Docker)
# ─────────────────────────────────────────────────────────────────

# Build frontend static files to frontend/dist/
[group('dist')]
dist-frontend:
    cd frontend && npm run build

# Build distributable Docker image (frontend + proxy bundled)
[group('dist')]
dist-docker-build tag="tracehouse:latest":
    docker build -f infra/docker/Dockerfile -t "{{tag}}" .

# Run distributable Docker image
[group('dist')]
dist-docker-run tag="tracehouse:latest" port="8990":
    docker run --rm -p "{{port}}:8990" "{{tag}}"

# Build + run distributable Docker image
[group('dist')]
dist-docker tag="tracehouse:latest" port="8990": (dist-docker-build tag)
    @echo "App available at http://localhost:{{port}}"
    docker run --rm -p "{{port}}:8990" "{{tag}}"

# ─────────────────────────────────────────────────────────────────
# DISTRIBUTION (Binary)
# ─────────────────────────────────────────────────────────────────

# Build the standalone binary (frontend embedded + CORS proxy)
[group('dist')]
dist-binary: dist-binary-frontend
    cd infra/binary && cargo build --release
    @echo ""
    @ls -lh infra/binary/target/release/tracehouse
    @echo ""
    @echo "Binary ready: infra/binary/target/release/tracehouse"

# Build only the frontend for binary embedding
[group('dist')]
dist-binary-frontend: build
    cd frontend && TH_BUNDLED_PROXY=true npx vite build --config vite.singlefile.config.ts

# Run the standalone binary
[group('dist')]
dist-binary-run port="8990": dist-binary
    @echo "App available at http://localhost:{{port}}"
    ./infra/binary/target/release/tracehouse --port {{port}}

# Build all release artifacts (binary + single HTML) into release/
[group('dist')]
dist-release:
    ./scripts/build-release.sh

# ─────────────────────────────────────────────────────────────────
# DOCUMENTATION
# ─────────────────────────────────────────────────────────────────

# Build the documentation site (static output in docs/site/build)
[group('docs')]
docs-build: docs-install
    cd docs/site && npm run build

# Start documentation dev server
[group('docs')]
docs-dev: docs-install
    cd docs/site && npm start

# Install documentation dependencies
[group('docs')]
docs-install:
    cd docs/site && npm install

# Serve the built documentation site locally
[group('docs')]
docs-serve: docs-install
    cd docs/site && npm run serve

# ─────────────────────────────────────────────────────────────────
# RELEASE
# ─────────────────────────────────────────────────────────────────

# Bump version in root/plugin package.json + plugin.json (e.g. `just bump 0.10.0` or `just bump 0.10.0-rc.1`)
[group('release')]
bump VERSION:
    npm pkg set version={{VERSION}}
    npm pkg set version={{VERSION}} --workspace=dmkskd-tracehouse-app
    node -e "const f='grafana-app-plugin/src/plugin.json';const fs=require('fs');const j=JSON.parse(fs.readFileSync(f));j.info.version='{{VERSION}}';fs.writeFileSync(f,JSON.stringify(j,null,2)+'\n')"
    @echo "Bumped to {{VERSION}}. Review, commit, then: git tag v{{VERSION}} && git push --tags"

# Bump main to next minor -dev (run right after tagging — e.g. after v0.9.0 → 0.10.0-dev)
[group('release')]
bump-dev:
    #!/usr/bin/env bash
    set -euo pipefail
    CURRENT=$(node -p "require('./package.json').version")
    BASE=${CURRENT%%-*}
    IFS=. read -r major minor _patch <<< "$BASE"
    NEXT="$major.$((minor+1)).0-dev"
    just bump "$NEXT"

# Verify root/plugin package.json + plugin.json all agree (use in CI / pre-commit)
[group('release')]
version-check:
    #!/usr/bin/env bash
    set -euo pipefail
    ROOT=$(node -p "require('./package.json').version")
    PLUG_PKG=$(node -p "require('./grafana-app-plugin/package.json').version")
    PLUG_JSON=$(node -p "require('./grafana-app-plugin/src/plugin.json').info.version")
    if [[ "$ROOT" != "$PLUG_PKG" || "$ROOT" != "$PLUG_JSON" ]]; then
      echo "Version mismatch: root=$ROOT plugin-pkg=$PLUG_PKG plugin.json=$PLUG_JSON" >&2
      exit 1
    fi
    echo "All versions match: $ROOT"

# ─────────────────────────────────────────────────────────────────
# SETUP
# ─────────────────────────────────────────────────────────────────

# Remove all generated files (node_modules, dist, build output, logs, test reports)
[group('setup')]
clean:
    rm -rf node_modules frontend/node_modules grafana-app-plugin/node_modules
    rm -rf frontend/dist packages/core/dist packages/ui-shared/dist packages/proxy/dist grafana-app-plugin/dist
    rm -rf infra/binary/target
    rm -rf release
    rm -rf logs
    rm -rf frontend/test-reports packages/core/test-reports
    rm -rf packages/e2e/test-results packages/e2e/playwright-report

# Install dependencies
[group('setup')]
install:
    npm run deps:install
    npm run build --workspace=packages/core
    npm run build --workspace=packages/ui-shared
