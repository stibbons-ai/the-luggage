import { expect, test } from 'bun:test';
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
