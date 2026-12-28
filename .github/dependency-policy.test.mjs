import { expect, test } from 'bun:test';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { audit, requirements, sparsePath } from './dependency-policy.mjs';

const cutoff = Date.parse('2026-12-19T00:00:00Z');
const old = '2026-12-01T00:00:00Z';
const index = [
  { vers: '1.1.0', pubtime: old, yanked: false },
  { vers: '1.10.0', pubtime: '2026-12-19T00:00:00Z', yanked: false, rust_version: '1.999' },
  { vers: '1.9.9', pubtime: old, yanked: false },
  { vers: '2.0.0', pubtime: '2026-12-19T00:00:01Z', yanked: false },
  { vers: '3.0.0-beta.1', pubtime: old, yanked: false },
  { vers: '4.0.0', pubtime: old, yanked: true },
];

test('transitive locks are checked even without manifest changes', () => {
  const errors = audit('demo', new Set(['1.10.0', '2.0.0', '5.0.0']), [], index, cutoff);
  expect(errors).toHaveLength(2);
  expect(errors.join(' ')).toContain('2.0.0');
  expect(errors.join(' ')).toContain('5.0.0');
});

test('rollout exempts only the exact lock, not a new requirement', () => {
  const pubtime = '2026-12-20T19:49:08Z';
  const releases = ['1.55.0', '1.55.1'].map(vers => ({ vers, pubtime, yanked: false }));
  const changed = [['Cargo.toml', '1.55.0']];
  expect(audit('tokio', new Set(['1.55.0']), [], releases, cutoff)).toEqual([]);
  expect(audit('tokio', new Set(['1.55.1']), [], releases, cutoff)).toHaveLength(1);
  expect(audit('other', new Set(['1.55.0']), [], releases, cutoff)).toHaveLength(1);
  expect(audit('tokio', new Set(), changed, releases, cutoff)).toHaveLength(1);
  expect(audit('tokio', new Set(), changed, [releases[0]], Date.parse(pubtime))).toEqual([]);
});

test('Durare interoperability exceptions permit only eligible exact minima', () => {
  for (const [name, version] of [['rusqlite', '0.32.1'], ['sqlx', '0.8.6']]) {
    const pinned = { vers: version, pubtime: old, yanked: false };
    const index = [pinned, { ...pinned, vers: '1.0.0' }];
    const changed = [['Cargo.toml', version]];
    expect(audit(name, new Set([version]), changed, index, cutoff)).toEqual([]);
    expect(audit('other', new Set(), changed, index, cutoff)).toHaveLength(1);
    expect(audit(name, new Set(), [['Cargo.toml', `=${version}`]], index, cutoff)).toHaveLength(1);
    expect(audit(name, new Set(), changed, [{ ...pinned, yanked: true }, index[1]], cutoff)).toHaveLength(1);
    expect(audit(name, new Set([version]), changed, [
      { ...pinned, pubtime: '2026-12-20T00:00:00Z' }, index[1],
    ], cutoff)).toHaveLength(2);
  }
});

test('latest stable ignores MSRV but respects age, yanks and prereleases', () => {
  for (const version of ['1', '1.10', '=1.10.0', '1.9.9', '2.0.0', undefined]) {
    expect(audit('demo', new Set(), [['Cargo.toml', version]], index, cutoff)[0]).toContain('1.10.0');
  }
  expect(audit('demo', new Set(), [['Cargo.toml', '1.10.0']], index, cutoff)).toEqual([]);
});

test('no eligible stable release or an unusable timestamp fails closed', () => {
  expect(audit('demo', new Set(), [['Cargo.toml', '2.0.0']], index.slice(3), cutoff)).toHaveLength(1);
  for (const release of [{ vers: '1.0.0' }, { vers: '1.0.0', pubtime: 'invalid' }]) {
    expect(() => audit('demo', new Set(['1.0.0']), [], [release], cutoff)).toThrow();
  }
});

test('workspace aliases, target builds and dev dependencies exclude unchanged minima', () => {
  const root = 'spike/Cargo.toml';
  const member = 'spike/member/Cargo.toml';
  const shared = Bun.TOML.parse('[workspace.dependencies]\nalias = { package = "demo", version = "1" }');
  const before = '[dependencies]\nlegacy = "1"\nlocal = { path = "../local" }';
  const after = Bun.TOML.parse(`${before}
    alias.workspace = true
    [target.'cfg(unix)'.build-dependencies]
    build = "2.0.0"
    [dev-dependencies]
    test = { version = "3" }
  `);
  const previous = new Map([[root, shared], [member, Bun.TOML.parse(before)]]);
  const current = new Map([[root, shared], [member, after]]);
  expect(Object.fromEntries(requirements(current, previous))).toEqual({
    demo: [[member, '1']], build: [[member, '2.0.0']], test: [[member, '3']],
  });
  expect(requirements(new Map([[root, shared]]), new Map())).toEqual(new Map([['demo', [[root, '1']]]]));
});

test('only crates.io names reach the public index, including inherited aliases', () => {
  const root = Bun.TOML.parse(`
    [workspace.dependencies]
    private = { package = "internal", registry = "company", version = "1" }
    [dependencies]
    private.workspace = true
    local = { registry = "company", version = "2" }
    public = { registry = "crates-io", version = "3" }
  `);
  expect(Object.fromEntries(requirements(new Map([['Cargo.toml', root]]), new Map())))
    .toEqual({ public: [['Cargo.toml', '3']] });
});

test('moving a workspace preserves direct and inherited minima but checks additions', () => {
  const root = 'new/Cargo.toml';
  const member = 'new/member/Cargo.toml';
  const shared = { workspace: { dependencies: { dep: '1' } } };
  const before = { dependencies: { legacy: '1', dep: { workspace: true } } };
  const after = { dependencies: { legacy: '1', dep: { workspace: true }, added: '2' } };
  const previous = new Map([['old/Cargo.toml', shared], ['old/member/Cargo.toml', before]]);
  const current = new Map([[root, shared], [member, after]]);
  const renames = new Map([[root, 'old/Cargo.toml'], [member, 'old/member/Cargo.toml']]);
  expect(requirements(current, previous, renames)).toEqual(new Map([['added', [[member, '2']]]]));
});

test('switching to a non-ancestor workspace checks the new inherited version', () => {
  const member = 'members/demo/Cargo.toml';
  const root = 'other/Cargo.toml';
  const previous = new Map([
    ['Cargo.toml', { workspace: { dependencies: { dep: '1' } } }],
    [root, { workspace: { dependencies: { dep: '2' } } }],
    [member, { dependencies: { dep: { workspace: true } } }],
  ]);
  const current = new Map(previous);
  current.set(member, { ...previous.get(member), package: { workspace: '../../other' } });
  expect(requirements(current, previous)).toEqual(new Map([['dep', [[member, '2']]]]));
  current.delete(root);
  expect(() => requirements(current, previous)).toThrow('cannot locate workspace for dep');
});

test('sparse index paths normalize case and reject traversal', () => {
  expect(sparsePath('a')).toBe('1/a');
  expect(sparsePath('ab')).toBe('2/ab');
  expect(sparsePath('Syn')).toBe('3/s/syn');
  expect(sparsePath('serde')).toBe('se/rd/serde');
  expect(() => sparsePath('../bad')).toThrow();
});

test('CLI checks tracked roots, renames, minima and sparse index failures offline', () => {
  const cwd = mkdtempSync(join(tmpdir(), 'cargo-policy-'));
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();
  const write = (path, text) => writeFileSync(join(cwd, path), text);
  const run = (status, ...args) => {
    const result = spawnSync(process.execPath, ['--preload', './index.mjs',
      join(import.meta.dir, 'dependency-policy.mjs'), ...args], { cwd, encoding: 'utf8' });
    expect(result.status, result.stderr).toBe(status);
    return result;
  };
  const lock = (name, version) => `[[package]]
name = "${name}"
version = "${version}"
source = "registry+https://github.com/rust-lang/crates.io-index"
`;
  try {
    git('init', '-q');
    for (const dir of ['.cargo', 'old', 'standalone', 'standalone/src']) mkdirSync(join(cwd, dir));
    write('.cargo/config.toml', '[registry]\nglobal-min-publish-age = "7 days"');
    write('Cargo.toml', '[workspace]\nmembers = []\nexclude = ["standalone"]');
    write('Cargo.lock', lock('demo', '1.0.0'));
    write('standalone/Cargo.toml', '[package]\nname = "standalone"\nversion = "1.0.0"');
    write('standalone/src/lib.rs', '');
    write('old/Cargo.toml', '[workspace]\n[workspace.dependencies]\nlegacy = "1"');
    write('old/Cargo.lock', lock('tokio', '1.55.0'));
    write('index.mjs', `
      const attempts = new Map();
      globalThis.fetch = async url => {
        const name = url.split('/').pop();
        const n = (attempts.get(name) ?? 0) + 1;
        attempts.set(name, n);
        console.log(name, n);
        if (name === 'invalid') return new Response('bad json');
        if (name === 'absent') return new Response('', { status: 404 });
        if (name === 'busy') return new Response('', { status: 429 });
        if (name === 'broken') throw new Error('connection lost');
        if (name === 'timeout') throw new DOMException('request timed out', 'TimeoutError');
        if (name === 'body') return { ok: true, text: async () => { throw new Error('read failed'); } };
        if (name === 'flaky' && n === 1) return new Response('', { status: 503 });
        const recent = name === 'young' || name === 'tokio';
        return Response.json({ vers: name === 'tokio' ? '1.55.0' : '1.0.0',
          pubtime: recent ? new Date().toISOString() : '2000-01-01T00:00:00Z',
          yanked: name === 'demo' || name === 'tokio' });
      };
    `);
    git('add', '-f', '.');
    const base = git('write-tree');
    expect(run(1, '').stderr).toContain('empty base');
    write('standalone/Cargo.lock', lock('flaky', '1.0.0'));
    expect(run(1).stderr).toContain('standalone/Cargo.toml');
    git('add', '-f', 'standalone/Cargo.lock');
    renameSync(join(cwd, 'old'), join(cwd, 'new'));
    git('add', '-Af', '.');
    const ok = run(0, base);
    expect(ok.stdout).toContain('new/Cargo.lock');
    expect(ok.stdout).toContain('flaky 2');
    expect(ok.stderr).toContain('demo 1.0.0: yanked');
    expect(ok.stderr).toContain('tokio 1.55.0: yanked');
    write('Cargo.toml', '[workspace]\nexclude = ["standalone"]\n[workspace.dependencies]\nchanged = "0.9.0"');
    write('new/Cargo.lock', ['young', 'absent', 'busy', 'invalid', 'broken', 'timeout', 'body']
      .map(n => lock(n, '1.0.0')).join(''));
    const failed = run(1, base);
    for (const message of ['changed 0.9.0: expected 1.0.0', 'young 1.0.0: locked release too recent',
      'absent: crates.io index HTTP 404', 'busy: crates.io index HTTP 429', 'invalid:', 'broken: connection lost',
      'timeout: request timed out', 'body: read failed']) {
      expect(failed.stderr).toContain(message);
    }
    expect(failed.stdout).not.toContain('absent 2');
    for (const name of ['busy', 'broken', 'timeout', 'body']) {
      expect(failed.stdout).toContain(`${name} 2`);
      expect(failed.stdout).not.toContain(`${name} 3`);
    }
  } finally {
    rmSync(cwd, { recursive: true, force: true });
  }
});
