// Offline coverage for the gate decision, CLI and workflow boundaries.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { test } from "node:test";
import { decide } from "./gate.mjs";

const REPO = "stibbons-ai/the-luggage";
const MAIN = "refs/heads/main";
const HEAD = "a".repeat(40);
const MAIN_SHA = "b".repeat(40);
const repo = { id: 1, full_name: REPO };
const fork = { id: 2, full_name: "mallory/the-luggage" };
const admin = { login: "admin", id: 6, type: "User" };
const reader = { login: "reader", id: 7, type: "User" };
const writer = { login: "writer", id: 8, type: "User" };
const igor = { login: "stibbons-igor-agent[bot]", id: 350647306, type: "Bot" };
const dorfl = { login: "stibbons-dorfl-agent[bot]", id: 350647359, type: "Bot" };
const otherBot = { login: "dependabot[bot]", id: 49699333, type: "Bot" };
const people = [admin, reader, writer, igor, dorfl, otherBot];
const permissions = { admin: "admin", reader: "read", writer: "write" };

const pr = (over = {}) => ({
  number: 5,
  state: "open",
  user: admin,
  base: { ref: "main", repo },
  head: { ref: "feature", sha: HEAD, repo },
  ...over,
});
const baseEnv = (name, actor, triggering, env) => ({
  GITHUB_REPOSITORY: REPO,
  GITHUB_EVENT_NAME: name,
  GITHUB_REF: MAIN,
  GITHUB_SHA: MAIN_SHA,
  GITHUB_ACTOR: actor.login,
  GITHUB_ACTOR_ID: String(actor.id),
  GITHUB_TRIGGERING_ACTOR: triggering.login,
  SELF_HOSTED_MACOS_ENABLED: "true",
  ...env,
});
const prEvent = ({ action = "synchronize", pull = pr(), sender = pull.user, actor = sender, triggering = actor, env } = {}) => ({
  env: baseEnv("pull_request_target", actor, triggering, env),
  event: { action, pull_request: pull, sender, repository: repo },
});
const pushEvent = ({ actor = admin, triggering = actor, event, env } = {}) => ({
  env: baseEnv("push", actor, triggering, env),
  event: { ref: MAIN, after: MAIN_SHA, deleted: false, sender: actor, repository: repo, ...event },
});

// Passed unchanged to the subprocess fetch stub; no network on either seam.
function reply(path, current, users, grants) {
  if (path === "/repos/stibbons-ai/the-luggage/pulls/5") return current;
  const match = path.match(/^\/(users\/|repos\/stibbons-ai\/the-luggage\/collaborators\/)([^/]+)(\/permission)?$/);
  const user = match && users.find((person) => person.login === decodeURIComponent(match[2]));
  if (!user) throw new Error(`unexpected API path ${path}`);
  return match[1] === "users/" ? user : { user, permission: grants[user.login] ?? "none" };
}

function run(input, { current = input.event.pull_request, api = (path) => reply(path, current, people, permissions) } = {}) {
  return decide({ ...input, api });
}

const refused = async (input, options) => assert.equal((await run(input, options)).run, false);

test("trusted PRs approve the head and trusted pushes approve the pushed SHA", async () => {
  for (const action of ["opened", "synchronize", "reopened"]) {
    assert.deepEqual(await run(prEvent({ action })), { run: true, sha: HEAD });
  }
  for (const author of [writer, igor, dorfl]) {
    assert.deepEqual(await run(prEvent({ pull: pr({ user: author }), triggering: admin })), { run: true, sha: HEAD });
    assert.deepEqual(await run(pushEvent({ actor: author })), { run: true, sha: MAIN_SHA });
  }
});

test("only the macOS switch enables approval, matching Actions' case comparison", async () => {
  for (const SELF_HOSTED_MACOS_ENABLED of ["false", "1", " true ", "", undefined]) {
    const env = { SELF_HOSTED_MACOS_ENABLED };
    await refused(prEvent({ env }));
    await refused(pushEvent({ env }));
  }
  for (const SELF_HOSTED_MACOS_ENABLED of ["true", "True", "TRUE"]) {
    const env = { SELF_HOSTED_MACOS_ENABLED };
    assert.equal((await run(prEvent({ env }))).run, true);
    assert.equal((await run(pushEvent({ env }))).run, true);
  }
});

test("uncovered events, deleted pushes and malformed PR identities cannot reach approval", async () => {
  const noApi = { api: () => assert.fail("must reject before an API read") };
  for (const input of [
    pushEvent({ env: { GITHUB_REPOSITORY: fork.full_name } }),
    pushEvent({ event: { repository: fork } }),
    pushEvent({ event: { deleted: true } }),
    pushEvent({ event: { ref: "refs/tags/main" } }),
    pushEvent({ event: { after: HEAD } }),
    pushEvent({ env: { GITHUB_REF: "refs/heads/release" } }),
    prEvent({ env: { GITHUB_EVENT_NAME: "pull_request" } }),
    prEvent({ env: { GITHUB_EVENT_NAME: "workflow_dispatch" } }),
    prEvent({ action: "edited" }),
    prEvent({ pull: pr({ number: "5?per_page=1" }) }),
    prEvent({ pull: pr({ base: { ref: "release", repo } }) }),
    prEvent({ pull: pr({ state: "closed" }) }),
    ...[fork, null, { ...repo, id: 2 }, { full_name: REPO }]
      .map((headRepo) => prEvent({ pull: pr({ head: { ...pr().head, repo: headRepo } }) })),
  ]) await refused(input, noApi);
});

test("the fresh API read must match PR number, open state, head, base and author", async () => {
  for (const current of [
    pr({ number: 6 }), pr({ state: "closed" }), pr({ user: reader }),
    pr({ user: { ...admin, login: writer.login } }), pr({ user: { ...admin, type: "Bot" } }),
    pr({ head: { ...pr().head, sha: MAIN_SHA } }), pr({ head: { ...pr().head, ref: "other" } }),
    pr({ head: { ...pr().head, repo: fork } }), pr({ base: { ref: "release", repo } }),
    pr({ base: { ref: "main", repo: { ...repo, id: 2 } }, head: { ...pr().head, repo: { ...repo, id: 2 } } }),
  ]) await refused(prEvent(), { current });
});

test("author, sender, actor and retry initiator must each be trusted", async () => {
  for (const input of [
    prEvent({ pull: pr({ user: reader }), sender: admin }),
    prEvent({ sender: reader, actor: admin }),
    prEvent({ sender: admin, actor: reader, triggering: admin }),
    prEvent({ triggering: reader }), prEvent({ pull: pr({ user: otherBot }) }),
    prEvent({ pull: pr({ user: { ...admin, type: undefined } }), sender: admin }),
    prEvent({ sender: { ...admin, id: undefined }, actor: admin }),
    pushEvent({ actor: reader, triggering: admin, event: { sender: admin } }),
    pushEvent({ triggering: otherBot }),
  ]) await refused(input);
});

test("bot IDs, exact logins and account types are not interchangeable", async () => {
  for (const user of [
    { ...igor, id: dorfl.id }, { ...igor, login: "Stibbons-Igor-Agent[bot]" },
    { ...igor, type: "User" }, { ...admin, type: "Organization" },
  ]) await refused(prEvent({ pull: pr({ user }), sender: admin }));
});

test("identity and collaborator lookup must confirm the same account", async () => {
  await refused(prEvent({ env: { GITHUB_ACTOR_ID: "42" } }));
  for (const user of [{ ...admin, id: 1 }, { ...admin, login: reader.login }]) {
    await refused(pushEvent(), { api: (path) => path.startsWith("/users/") ? admin : { permission: "admin", user } });
  }
  for (const login of ["../admin", "a b", "", "x".repeat(40), "admin%2F"]) {
    await refused(pushEvent({ triggering: { login } }), {
      api: (path) => {
        assert.notEqual(path, `/users/${encodeURIComponent(login)}`);
        return reply(path, null, people, permissions);
      },
    });
  }
});

test("malformed SHAs and API errors fail closed", async () => {
  for (const sha of ["main", `${HEAD}\n`, [HEAD], "0".repeat(40)]) {
    await assert.rejects(run(pushEvent({ env: { GITHUB_SHA: sha }, event: { after: sha } })), /full SHA/);
  }
  const pull = pr({ head: { ...pr().head, sha: "HEAD" } });
  await assert.rejects(run(prEvent({ pull })), /full SHA/);
  for (const suffix of ["/pulls/5", "/permission", "/users/admin"]) {
    await assert.rejects(run(prEvent(), { api: (path) => {
      if (path.endsWith(suffix)) throw new Error("GitHub API 500");
      return reply(path, pr(), people, permissions);
    } }), /GitHub API 500/);
  }
});

test("CLI publishes only current-attempt approvals and fails refusals that displace hosted", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "self-hosted-gate-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const GITHUB_EVENT_PATH = join(dir, "event.json");
  const GITHUB_OUTPUT = join(dir, "output");
  function cli({ env, event }, status, log, output = "", response = event.pull_request, script = "gate.mjs") {
    writeFileSync(GITHUB_EVENT_PATH, JSON.stringify(event));
    writeFileSync(GITHUB_OUTPUT, "");
    const stub = `globalThis.fetch = async (url) => new URL(url).pathname === '/repos/${REPO}/pulls/5' && ${response === null}
      ? new Response(null, {status: 500})
      : Response.json((${reply})(new URL(url).pathname, ${JSON.stringify(response)}, ${JSON.stringify(people)}, ${JSON.stringify(permissions)}));`;
    const result = spawnSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(stub)}`, script], {
      cwd: new URL(".", import.meta.url),
      env: { ...env, GITHUB_EVENT_PATH, GITHUB_OUTPUT },
      encoding: "utf8",
    });
    assert.equal(result.status, status, result.stderr);
    assert.match(result.stdout + result.stderr, log);
    assert.equal(readFileSync(GITHUB_OUTPUT, "utf8"), output);
  }
  const env = { GITHUB_RUN_ATTEMPT: "2" };
  cli(pushEvent({ env }), 0, /approved/, `run=true\nsha=${MAIN_SHA}\nattempt=2\n`);
  const linkedGate = join(dir, "linked-gate.mjs");
  symlinkSync(new URL("./gate.mjs", import.meta.url), linkedGate);
  cli(pushEvent({ env }), 0, /approved/, `run=true\nsha=${MAIN_SHA}\nattempt=2\n`, undefined, linkedGate);
  cli(prEvent({ env }), 0, /approved/, `run=true\nsha=${HEAD}\nattempt=2\n`);
  for (const GITHUB_RUN_ATTEMPT of [undefined, "", "0", "2\nrun=true"]) {
    cli(pushEvent({ env: { GITHUB_RUN_ATTEMPT } }), 1, /::error::.*attempt/);
  }
  cli(pushEvent({ actor: otherBot }), 1, /::error::.*not trusted/);
  cli(prEvent({ pull: pr({ user: reader }) }), 1, /::error::.*not trusted/);
  cli(prEvent(), 1, /GitHub API 500/, "", null);
  cli(prEvent({ pull: pr({ head: { ...pr().head, repo: fork } }) }), 0, /::notice::/);
  cli(prEvent({ pull: pr({ base: { ref: "release", repo } }) }), 0, /::notice::/);
  cli(pushEvent({ env: { SELF_HOSTED_MACOS_ENABLED: "false" } }), 0, /::notice::/);
});

const workflow = (name) => readFileSync(new URL(`../workflows/${name}.yml`, import.meta.url), "utf8")
  .replace(/^[ \t]*#.*(?:\n|$)/gm, "").replace(/[ \t]+#.*$/gm, "");
const selfHosted = workflow("self-hosted");
const ci = workflow("ci");
const job = (source, name) => {
  const body = source.match(new RegExp(`^  ${name}: *$\\n((?: {4}[^\\n]*\\n|\\n)*)`, "m"))?.[1];
  assert.ok(body, `missing job ${name}`);
  return body;
};
const triggers = (source) => source.match(/^on:\s*\n([\s\S]+?)^permissions:/m)?.[1].trim().replace(/\s+/g, " ");
const steps = (body) => body.split("\n    steps:\n")[1]?.trimEnd();
const step = (body, id) => {
  const match = body.match(new RegExp(`^      - id: ${id}\\n((?: {8}[^\\n]*\\n|\\n)*)`, "m"));
  assert.ok(match, `missing step ${id}`);
  return match[1];
};
// Compare the whole job condition, not a substring that can be weakened with `|| ...`.
const condition = (body) => body.match(/^    if: *(?:>-? *\n((?:^      .*\n)+)|([^\n]*))/m)
  ?.slice(1).find((part) => part !== undefined).trim().replace(/\s+/g, " ");

test("self-hosted has only the main push and trusted PR target triggers", () => {
  assert.equal(triggers(selfHosted),
    "push: branches: [main] pull_request_target: branches: [main] types: [opened, synchronize, reopened]");
  assert.deepEqual([...selfHosted.split("\njobs:\n")[1].matchAll(/^  (\w+): *$/gm)].map((m) => m[1]), ["gate", "macos", "stale"]);
  assert.doesNotMatch(selfHosted, /^["']?env["']? *:/m);
});

test("hosted CI has only unrestricted pull requests and main pushes as triggers", () => {
  assert.equal(triggers(ci), "pull_request: push: branches: [main]");
});

test("gate uses a trusted SHA and only read scopes on a hosted runner", () => {
  const gate = job(selfHosted, "gate");
  assert.match(gate, /^    runs-on: ubuntu-latest$/m);
  assert.equal(gate.match(/^    permissions:\n((?:^      .*\n)+)/m)?.[1].trim().replace(/\s+/g, " "), "contents: read pull-requests: read");
  assert.equal(condition(gate), "vars.SELF_HOSTED_MACOS_ENABLED == 'true' && github.repository == 'stibbons-ai/the-luggage'");
  assert.doesNotMatch(gate, /^    ["']?continue-on-error["']? *:/m);
  assert.equal(steps(gate), `      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
        with:
          ref: \${{ github.sha }}
          persist-credentials: false
          sparse-checkout: .github/self-hosted
      - name: Verify trusted gate commit
        run: |
          head=$(git rev-parse HEAD)
          echo "Gate HEAD $head; expected $GITHUB_SHA"
          test "$head" = "$GITHUB_SHA"
      - id: decide
        env:
          GITHUB_TOKEN: \${{ github.token }}
          SELF_HOSTED_MACOS_ENABLED: \${{ vars.SELF_HOSTED_MACOS_ENABLED }}
        run: node .github/self-hosted/gate.mjs`);
  for (const key of ["run", "sha", "attempt"]) assert.ok(gate.includes(`${key}: \${{ steps.decide.outputs.${key} }}`));
});

test("macOS requires current approval, verified anonymous checkout and no runner grants", (t) => {
  const macos = job(selfHosted, "macos");
  assert.match(macos, /^    needs: gate$/m);
  assert.equal(condition(macos), "vars.SELF_HOSTED_MACOS_ENABLED == 'true' && needs.gate.outputs.run == 'true' && needs.gate.outputs.attempt != '' && needs.gate.outputs.attempt == github.run_attempt");
  assert.match(macos, /^    runs-on: \[self-hosted, macos, arm64, stibbons-macos\]$/m);
  assert.match(macos, /^    permissions: \{\}$/m);
  assert.doesNotMatch(macos.split("\n    steps:\n")[0], /(?:\bcontinue-on-error["']? *:|\bsecrets\b|\bgithub\.token\b|\bGITHUB_TOKEN\b)/);
  assert.match(macos, /^ +SHA: \$\{\{ needs\.gate\.outputs\.sha \}\}$/m);
  assert.equal(macos.match(/^    concurrency:\n(?:^      .*\n)+/m)?.[0].trimEnd(), `    concurrency:
      group: self-hosted-macos-\${{ github.event_name }}-\${{ github.event.pull_request.number || github.run_id }}
      cancel-in-progress: \${{ github.event_name == 'pull_request_target' }}`);
  assert.equal(steps(macos), `      - name: Fetch the approved commit without credentials
        run: |
          [[ "$SHA" =~ ^[0-9a-f]{40}$ ]] || exit 1
          mkdir the-luggage
          cd the-luggage
          git init -q --template=
          HOME="$PWD" GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0 \\
            git fetch -q --no-tags --depth=1 https://github.com/stibbons-ai/the-luggage.git "$SHA"
          git checkout -q --detach FETCH_HEAD
          test "$(git rev-parse HEAD)" = "$SHA"

      - name: Ensure the pinned Rust toolchain is installed
        working-directory: the-luggage
        run: |
          echo "$HOME/.cargo/bin" >> "$GITHUB_PATH"
          export PATH="$HOME/.cargo/bin:$PATH"
          rustup show active-toolchain || rustup toolchain install --no-self-update

      - name: Check workspace
        working-directory: the-luggage
        run: .github/check.sh`);
  const fetch = macos.match(/^      - name: Fetch the approved commit without credentials\n        run: \|\n((?:^ {10}.*\n)+)/m)[1];
  const dir = mkdtempSync(join(tmpdir(), "self-hosted-checkout-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const result = spawnSync("/bin/bash", ["--noprofile", "--norc", "-eo", "pipefail", "-c", `git() { return 1; }\n${fetch}`], {
    cwd: dir,
    env: { ...process.env, SHA: "main" },
    encoding: "utf8",
  });
  assert.equal(result.status, 1, result.stderr);
  assert.equal(existsSync(join(dir, "the-luggage")), false, "malformed SHA must stop before checkout");
});

test("stale approval fails even though the macOS job was skipped", () => {
  const stale = job(selfHosted, "stale");
  assert.match(stale, /^    needs: \[gate, macos\]$/m);
  assert.equal(condition(stale), "always() && needs.gate.outputs.run == 'true' && needs.gate.outputs.attempt != github.run_attempt");
  assert.match(stale, /^ +exit 1$/m);
  assert.doesNotMatch(stale, /\bcontinue-on-error:/);
});

test("hosted macOS skips only for covered events with the switch on", async (t) => {
  const check = job(ci, "check");
  assert.match(check, /^    runs-on: macos-26$/m);
  assert.doesNotMatch(check, /^ +(?:- )?["']?continue-on-error["']? *:/m);
  assert.doesNotMatch(steps(check), /^ +(?:- )?["']?if["']? *:/m);
  const route = job(ci, "self-hosted-gate");
  assert.match(route, /^    timeout-minutes: 5$/m);
  const routeStep = step(route, "route");
  const shell = routeStep.match(/^        run: \|\n((?:^ {10}.*\n)+)/m)?.[1];
  assert.ok(shell, "missing case-sensitive routing step");
  const dir = mkdtempSync(join(tmpdir(), "self-hosted-route-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const GITHUB_OUTPUT = join(dir, "output");
  const renamed = "stibbons-ai/the-luggage-renamed";
  for (const [GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_BASE_REF, HEAD_REPO, expected, GITHUB_REPOSITORY = REPO] of [
    ["push", MAIN, "", "", true],
    ["push", "refs/heads/MAIN", "", "", false],
    ["pull_request", "", "main", REPO, true],
    ["pull_request", "", "MAIN", REPO, false],
    ["pull_request", "", "release", REPO, false],
    ["pull_request", "", "main", fork.full_name, false],
    ["pull_request", "", "main", "", false],
    ["pull_request_target", "", "main", REPO, false],
    ["push", MAIN, "", "", false, renamed],
    ["pull_request", "", "main", renamed, false, renamed],
  ]) {
    await t.test(`${GITHUB_EVENT_NAME} ${GITHUB_REF || GITHUB_BASE_REF} in ${GITHUB_REPOSITORY} from ${HEAD_REPO || "-"}`, () => {
      writeFileSync(GITHUB_OUTPUT, "");
      const result = spawnSync("bash", ["-e", "-c", shell], {
        env: { ...process.env, GITHUB_OUTPUT, GITHUB_REPOSITORY, GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_BASE_REF, HEAD_REPO },
        encoding: "utf8",
      });
      assert.equal(result.status, 0, result.stderr);
      assert.equal(readFileSync(GITHUB_OUTPUT, "utf8"), expected ? "covered=true\n" : "");
    });
  }
  assert.match(route, /^    outputs:\n      covered: \$\{\{ steps\.route\.outputs\.covered \}\}$/m);
  assert.match(routeStep, /^ +HEAD_REPO: \$\{\{ github\.event\.pull_request\.head\.repo\.full_name \}\}$/m);
  assert.match(check, /^    needs: self-hosted-gate$/m);
  assert.equal(condition(check), "!cancelled() && (vars.SELF_HOSTED_MACOS_ENABLED != 'true' || needs.self-hosted-gate.outputs.covered != 'true')");
});

test("hosted macOS runs only the shared check script after checkout", () => {
  const check = steps(job(ci, "check"));
  assert.match(check, /^      - uses: actions\/checkout@\S+\n        with:\n          persist-credentials: false\n      - run: \.github\/check\.sh$/);
});

test("shared check script runs checks in order and stops at the first failure", async (t) => {
  const commands = [
    ["fmt", "--all", "--", "--check"],
    ["clippy", "--workspace", "--all-targets", "--all-features", "--locked", "--", "-D", "warnings"],
    ["test", "--workspace", "--all-features", "--locked"],
  ];
  const dir = mkdtempSync(join(tmpdir(), "workspace-check-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const log = join(dir, "calls");
  writeFileSync(join(dir, "cargo"), `#!/usr/bin/env bash
{
  printf '%s' "$CARGO_BUILD_WARNINGS"
  printf '\\t%s' "$@"
  printf '\\n'
} >> "$CARGO_LOG"
if [[ "$1" == "$FAIL_COMMAND" ]]; then exit 7; fi
`, { mode: 0o755 });
  for (const failed of [-1, 0, 1, 2]) {
    const failCommand = commands[failed]?.[0] ?? "";
    await t.test(failCommand ? `${failCommand} fails` : "all checks pass", () => {
      writeFileSync(log, "");
      const result = spawnSync(".github/check.sh", [], {
        cwd: new URL("../../", import.meta.url),
        env: {
          ...process.env,
          PATH: `${dir}${delimiter}${process.env.PATH}`,
          CARGO_BUILD_WARNINGS: "warn",
          CARGO_LOG: log,
          FAIL_COMMAND: failCommand,
        },
        encoding: "utf8",
      });
      assert.ifError(result.error);
      assert.equal(result.status, failed < 0 ? 0 : 7, result.stderr);
      const ran = failed < 0 ? commands : commands.slice(0, failed + 1);
      assert.deepEqual(readFileSync(log, "utf8").trimEnd().split("\n").map((line) => line.split("\t")),
        ran.map((command) => ["deny", ...command]));
    });
  }
});

test("dependency audit and gate tests always run on hosted Ubuntu", () => {
  for (const [name, command] of [["cargo-deny", "cargo deny --locked check"], ["self-hosted-gate", "node --test .github/self-hosted/gate.test.mjs"]]) {
    const body = job(ci, name);
    assert.match(body, /^    runs-on: ubuntu-latest$/m);
    assert.doesNotMatch(body, /^ +(?:- )?(?:if|needs|continue-on-error|name):/m);
    assert.ok(body.split("\n").some((line) => line.trim() === `- run: ${command}`));
  }
});
