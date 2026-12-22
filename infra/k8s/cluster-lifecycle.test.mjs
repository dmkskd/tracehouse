import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const root = fileURLToPath(new URL('../../', import.meta.url));

function run(command, args, overrides = {}) {
  const bin = mkdtempSync(join(tmpdir(), 'tracehouse-lifecycle-'));
  const log = join(bin, 'calls');
  try {
    writeFileSync(log, '');
    for (const tool of ['docker', 'kubectl', 'kind', 'sleep']) {
      writeFileSync(join(bin, tool), `#!/bin/bash
printf -v args ' <%s>' "$@"
printf '%s%s\\n' '${tool}' "$args" >> "$CALL_LOG"
if [[ '${tool}' == docker && "$1" == ps ]]; then
  [[ "$MOCK_DOCKER_FAIL" != 1 ]] || exit 1
  printf '%s' "$MOCK_NODES"
fi
if [[ '${tool}' == kubectl && "$MOCK_API_FAIL" == 1 ]]; then exit 1; fi
if [[ '${tool}' == docker && "$1" == stop && "$4" == "$MOCK_STOP_FAIL" ]]; then exit 1; fi
`, { mode: 0o755 });
    }
    const result = spawnSync(command, args, {
      cwd: root,
      encoding: 'utf8',
      env: {
        ...process.env, PATH: `${bin}:${process.env.PATH}`, CALL_LOG: log,
        MOCK_NODES: 'node1\nnode2\n', ...overrides,
      },
    });
    return { ...result, calls: readFileSync(log, 'utf8') };
  } finally {
    rmSync(bin, { recursive: true, force: true });
  }
}

const lifecycle = (action, env) => run('bash', ['infra/k8s/cluster-lifecycle.sh', action], env);

test('Kind stop targets only this cluster and retains containers and storage', () => {
  const result = lifecycle('stop');
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(result.calls.trim().split('\n').sort(), [
    'docker <ps> <-a> <--filter> <label=io.x-k8s.kind.cluster=tracehouse-dev> <--format> <{{.Names}}>',
    'docker <stop> <--timeout> <10> <node1>',
    'docker <stop> <--timeout> <10> <node2>',
  ].sort());
  assert.match(result.stdout, /Discovering Kind nodes/);
  assert.match(result.stdout, /Stopping 2 nodes in parallel/);
  for (const node of ['node1', 'node2']) {
    assert.match(result.stdout, new RegExp(`Stopping ${node}`));
    assert.match(result.stdout, new RegExp(`Stopped ${node}`));
  }
});

test('Kind resume starts existing nodes and waits using the explicit cluster context', () => {
  const result = lifecycle('resume');
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.calls, /docker <start> <node1> <node2>/);
  assert.match(result.calls, /kubectl <--context> <kind-tracehouse-dev> <get> <--raw=\/readyz>/);
  assert.match(result.calls, /kubectl <--context> <kind-tracehouse-dev> <wait> <--for=condition=Ready> <nodes> <--all>/);
  assert.doesNotMatch(result.calls, /<create>|<apply>|<delete>|<rm>/);
});

test('absent cluster stop is harmless; resume fails without creating a replacement', () => {
  assert.equal(lifecycle('stop', { MOCK_NODES: '' }).status, 0);
  const result = lifecycle('resume', { MOCK_NODES: '' });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /does not exist/);
  assert.equal(result.calls.split('\n').filter(Boolean).length, 1);
});

test('Docker discovery errors and API recovery failures are reported', () => {
  assert.equal(lifecycle('stop', { MOCK_DOCKER_FAIL: '1' }).status, 1);
  const result = lifecycle('resume', { MOCK_API_FAIL: '1' });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /API did not become ready/);
  assert.doesNotMatch(result.calls, /<wait>/);
});

test('Docker recipes preserve on stop/resume and remove volumes only on destroy', () => {
  for (const [recipe, suffix] of [
    ['docker-stop', '<stop> <--timeout> <60>'],
    ['docker-resume', '<start>'],
    ['docker-destroy', '<down> <--volumes> <--remove-orphans>'],
  ]) {
    const result = run('just', [recipe]);
    assert.equal(result.status, 0, result.stderr);
    assert.equal(result.calls, `docker <compose> <-f> <infra/docker/docker-compose.yml> <--profile> <*> ${suffix}\n`);
  }
});

test('Kind destroy uses the named cluster without requiring a running API', () => {
  const result = run('just', ['k8s-destroy']);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.calls, 'kind <delete> <cluster> <--name> <tracehouse-dev>\n');
});

test('Kind shutdown timeout can be extended and invalid values cannot stop nodes', () => {
  const result = lifecycle('stop', { K8S_STOP_TIMEOUT: '60' });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.calls, /<stop> <--timeout> <60>/);
  const invalid = lifecycle('stop', { K8S_STOP_TIMEOUT: '-1' });
  assert.equal(invalid.status, 1);
  assert.doesNotMatch(invalid.calls, /<stop>/);
});

test('a failed node stop is reported while other node stops complete', () => {
  const result = lifecycle('stop', { MOCK_STOP_FAIL: 'node2' });
  assert.equal(result.status, 1);
  assert.match(result.stdout, /Stopped node1/);
  assert.match(result.stderr, /Failed to stop node2/);
  assert.match(result.stderr, /Some nodes failed to stop/);
  assert.doesNotMatch(result.stdout, /cluster 'tracehouse-dev' stopped/);
});
