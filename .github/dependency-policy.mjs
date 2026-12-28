// Audit tracked Cargo.lock files before builds. Pass a base SHA to check changed minima too.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { isDeepStrictEqual } from "node:util";

const cratesIO = "registry+https://github.com/rust-lang/crates.io-index";
// Already locked on main at rollout. Remove after 2026-12-30 12:19 UTC.
const rollout = new Set([
  "libc@0.2.192", "rmcp@3.17.0", "rustix@1.1.7", "thiserror@2.0.24",
  "thiserror-impl@2.0.24", "tokio@1.55.0", "uuid@1.30.0", "qdrant-client@1.21.0",
]);

// Durare 0.5.0 requires SQLx 0.8 and matching libsqlite3-sys on both clients.
// Remove both exceptions when Durare allows a fixed SQLite release.
const durareMinima = new Set(["rusqlite@0.32.1", "sqlx@0.8.6"]);

export function sparsePath(name) {
  if (!/^[a-zA-Z0-9_-]+$/.test(name)) throw new Error(`Invalid crate name: ${name}`);
  const id = name.toLowerCase();
  if (id.length < 3) return `${id.length}/${id}`;
  if (id.length === 3) return `3/${id[0]}/${id}`;
  return `${id.slice(0, 2)}/${id.slice(2, 4)}/${id}`;
}

export function audit(name, locked, changed, releases, cutoff) {
  const missing = new Set(locked);
  const eligibleExceptions = new Set();
  let latest;
  for (const { vers, pubtime, yanked } of releases) {
    const published = Date.parse(pubtime);
    if (!Number.isFinite(published)) throw new Error(`${name} ${vers}: invalid pubtime`);
    if (yanked && missing.has(vers)) console.warn(`${name} ${vers}: yanked locked release`);
    if (published > cutoff) {
      if (rollout.has(`${name}@${vers}`)) missing.delete(vers);
      continue;
    }
    missing.delete(vers);
    if (!changed.length || yanked) continue;
    if (durareMinima.has(`${name}@${vers}`)) eligibleExceptions.add(vers);
    const core = vers.split("+", 1)[0];
    if (!core.includes("-") && (!latest || Bun.semver.order(core, latest) > 0)) latest = core;
  }
  const errors = [...missing].map(v => `${name} ${v}: locked release too recent or missing from crates.io`);
  for (const [path, version] of changed) {
    if ((!latest || version !== latest) && !eligibleExceptions.has(version)) {
      const reason = latest ? `expected ${latest}` : "no eligible stable release";
      errors.push(`${path}: ${name} ${version}: ${reason}`);
    }
  }
  return errors;
}

function workspace(path, manifest, manifests) {
  let dir = dirname(path);
  if (manifest.package?.workspace) return join(dir, manifest.package.workspace, "Cargo.toml");
  for (;;) {
    const root = join(dir, "Cargo.toml");
    if (manifests.get(root)?.workspace) return root;
    if (dir === ".") return;
    dir = dirname(dir);
  }
}

function* tables(manifest) {
  for (const [target, section] of [[null, manifest], ...Object.entries(manifest.target ?? {})]) {
    for (const kind of ["dependencies", "dev-dependencies", "build-dependencies"]) {
      if (section[kind]) yield [target, kind, section[kind]];
    }
  }
  if (manifest.workspace?.dependencies) yield [null, "workspace", manifest.workspace.dependencies];
}

export function requirements(current, previous, renames = new Map()) {
  const changed = new Map();
  for (const [path, manifest] of current) {
    const original = renames.get(path) ?? path;
    const before = previous.get(original) ?? {};
    for (const [target, kind, deps] of tables(manifest)) {
      const prior = target === null ? before : before.target?.[target];
      const old = kind === "workspace" ? before.workspace?.dependencies : prior?.[kind];
      for (const [alias, spec] of Object.entries(deps)) {
        const root = spec.workspace && workspace(path, manifest, current);
        if (isDeepStrictEqual(old?.[alias], spec) &&
            (!spec.workspace || (renames.get(root) ?? root) === workspace(original, before, previous))) continue;
        const dep = spec.workspace ? current.get(root)?.workspace?.dependencies?.[alias] : spec;
        if (!dep) throw new Error(`${path}: cannot locate workspace for ${alias}`);
        if (dep.path || dep.git || (dep.registry && dep.registry !== "crates-io")) continue;
        const name = dep.package ?? alias;
        if (!changed.has(name)) changed.set(name, []);
        changed.get(name).push([path, typeof dep === "string" ? dep : dep.version]);
      }
    }
  }
  return changed;
}

const git = (...args) => execFileSync("git", args, { encoding: "utf8" });
const paths = (...args) => git(...args).split("\0").slice(0, -1);
const tracked = file => paths("ls-files", "-z", "--", file, `**/${file}`);
const toml = path => Bun.TOML.parse(readFileSync(path, "utf8"));

function changedRequirements(base, current) {
  const previous = new Map();
  for (const path of paths("ls-tree", "-rz", "--name-only", base)) {
    if (/(^|\/)Cargo\.toml$/.test(path)) previous.set(path, Bun.TOML.parse(git("show", `${base}:${path}`)));
  }
  const moves = paths("diff", "-M", "--diff-filter=R", "--name-status", "-z", base,
    "--", "Cargo.toml", "**/Cargo.toml");
  const renames = new Map();
  for (let i = 0; i < moves.length; i += 3) renames.set(moves[i + 2], moves[i + 1]);
  return requirements(current, previous, renames);
}

function checkLocks(manifests, locks) {
  for (const [path, manifest] of manifests) {
    // Let Cargo resolve exclusions, implicit members and explicit workspace paths.
    const root = manifest.workspace ? path : relative(".", execFileSync("cargo",
      ["locate-project", "--workspace", "--frozen", "--message-format", "plain", "--manifest-path", path],
      { encoding: "utf8" }).trimEnd());
    const lock = join(dirname(root), "Cargo.lock");
    if (!locks.has(lock)) throw new Error(`${path}: missing tracked ${lock}`);
  }
}

async function fetchReleases(name) {
  const url = `https://index.crates.io/${sparsePath(name)}`;
  for (let attempt = 0; ; attempt++) {
    let response, body;
    try {
      response = await fetch(url, { signal: AbortSignal.timeout(20_000) });
      if (response.ok) body = await response.text();
      else {
        await response.body?.cancel();
        throw new Error(`crates.io index HTTP ${response.status}`);
      }
    } catch (cause) {
      if (attempt || (response && !response.ok && response.status !== 429 && response.status < 500)) throw cause;
      await Bun.sleep(500);
      continue;
    }
    return body.trim().split("\n").map(line => JSON.parse(line));
  }
}

async function main(base) {
  if (base === "") throw new Error("Cannot check changed dependencies with an empty base");
  const age = toml(".cargo/config.toml").registry["global-min-publish-age"];
  const days = /^([1-9]\d*) days$/.exec(age)?.[1];
  if (!days) throw new Error(`Invalid Cargo cooldown: ${age}`);
  const cutoff = Date.now() - Number(days) * 86_400_000;
  const locked = new Map();
  const manifests = new Map(tracked("Cargo.toml").map(p => [p, toml(p)]));
  const locks = new Set(tracked("Cargo.lock"));
  checkLocks(manifests, locks);
  for (const path of locks) {
    console.log(`Auditing ${path}`);
    for (const { name, version, source } of toml(path).package) {
      if (source !== cratesIO) continue;
      if (!locked.has(name)) locked.set(name, new Set());
      locked.get(name).add(version);
    }
  }
  const changed = base ? changedRequirements(base, manifests) : new Map();
  const names = new Set([...locked.keys(), ...changed.keys()]);
  console.log(`Checking ${names.size} crates; published by ${new Date(cutoff).toISOString()}`);
  const queue = names.values();
  async function worker() {
    for (const name of queue) {
      try {
        const releases = await fetchReleases(name);
        for (const error of audit(name, locked.get(name), changed.get(name) ?? [], releases, cutoff)) {
          console.error(error);
          process.exitCode = 1;
        }
      } catch (cause) {
        console.error(new Error(`${name}: ${cause.message}`, { cause }));
        process.exitCode = 1;
      }
    }
  }
  await Promise.all(Array.from({ length: 8 }, worker));
}

if (import.meta.main) await main(process.argv[2]);
