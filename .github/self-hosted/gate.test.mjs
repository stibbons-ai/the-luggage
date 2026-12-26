// Offline coverage for the gate decision, CLI and workflow boundaries.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { test } from "node:test";
import { decide, replacesHosted } from "./gate.mjs";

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
const renovate = { login: "renovate[bot]", id: 29139614, type: "Bot" };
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
  if (path === `/repos/stibbons-ai/the-luggage/compare/${"b".repeat(40)}...${"a".repeat(40)}`) {
    return { status: "ahead" };
  }
  const match = path.match(/^\/(users\/|repos\/stibbons-ai\/the-luggage\/collaborators\/)([^/]+)(\/permission)?$/);
  const user = match && users.find((person) => person.login === decodeURIComponent(match[2]));
  if (!user) throw new Error(`unexpected API path ${path}`);
  return match[1] === "users/" ? user : { user, permission: grants[user.login] ?? "none" };
}

function run(input, { current = input.event.pull_request, api = (path) => reply(path, current, people, permissions) } = {}) {
  return decide({ ...input, api });
}

const refused = async (input, reason, options) =>
  assert.deepEqual(await run(input, options), { run: false, reason });

test("trusted PRs approve the head and trusted pushes approve the pushed SHA", async () => {
  for (const action of ["opened", "synchronize", "reopened"]) {
    assert.deepEqual(await run(prEvent({ action })), { run: true, sha: HEAD });
  }
  for (const author of [writer, igor, dorfl]) {
    assert.deepEqual(await run(prEvent({ pull: pr({ user: author }), triggering: admin })), { run: true, sha: HEAD });
    assert.deepEqual(await run(pushEvent({ actor: author })), { run: true, sha: MAIN_SHA });
  }
});

test("self-hosted PRs must include the gate commit before running their own checks", async () => {
  for (const status of ["identical", "ahead", "behind", "diverged", undefined]) {
    const input = prEvent();
    const api = (path) => path === `/repos/${REPO}/compare/${MAIN_SHA}...${HEAD}`
      ? { status } : reply(path, input.event.pull_request, people, permissions);
    assert.equal((await run(input, { api })).run, ["ahead", "identical"].includes(status));
  }
});

test("only the macOS switch enables approval, matching Actions' case comparison", async () => {
  for (const SELF_HOSTED_MACOS_ENABLED of ["false", "1", " true ", "", undefined]) {
    const env = { SELF_HOSTED_MACOS_ENABLED };
    await refused(prEvent({ env }), "SELF_HOSTED_MACOS_ENABLED is not 'true'");
    await refused(pushEvent({ env }), "SELF_HOSTED_MACOS_ENABLED is not 'true'");
  }
  for (const SELF_HOSTED_MACOS_ENABLED of ["true", "True", "TRUE"]) {
    const env = { SELF_HOSTED_MACOS_ENABLED };
    assert.equal((await run(prEvent({ env }))).run, true);
    assert.equal((await run(pushEvent({ env }))).run, true);
  }
});

test("uncovered events, deleted pushes and malformed PR identities cannot reach approval", async () => {
  const noApi = { api: () => assert.fail("must reject before an API read") };
  const invalidPr = "pull request is not an open same-repository branch into main";
  for (const [input, reason] of [
    [pushEvent({ env: { GITHUB_REPOSITORY: fork.full_name } }), "not stibbons-ai/the-luggage"],
    [pushEvent({ event: { repository: fork } }), "not stibbons-ai/the-luggage"],
    [pushEvent({ event: { deleted: true } }), "push is not a commit on main"],
    [pushEvent({ event: { ref: "refs/tags/main" } }), "push is not a commit on main"],
    [pushEvent({ event: { after: HEAD } }), "push is not a commit on main"],
    [pushEvent({ env: { GITHUB_REF: "refs/heads/release" } }), "ref is not main"],
    [prEvent({ env: { GITHUB_EVENT_NAME: "pull_request" } }), "event not handled"],
    [prEvent({ env: { GITHUB_EVENT_NAME: "workflow_dispatch" } }), "event not handled"],
    [prEvent({ action: "edited" }), "pull request action not handled"],
    [prEvent({ pull: pr({ number: "5?per_page=1" }) }), invalidPr],
    [prEvent({ pull: pr({ base: { ref: "release", repo } }) }), invalidPr],
    [prEvent({ pull: pr({ state: "closed" }) }), invalidPr],
    ...[fork, null, { ...repo, id: 2 }, { full_name: REPO }]
      .map((headRepo) => [prEvent({ pull: pr({ head: { ...pr().head, repo: headRepo } }) }), invalidPr]),
  ]) await refused(input, reason, noApi);
});

test("the fresh API read must match PR number, open state, head, base and author", async () => {
  for (const current of [
    pr({ number: 6 }), pr({ state: "closed" }), pr({ user: reader }),
    pr({ user: { ...admin, login: writer.login } }), pr({ user: { ...admin, type: "Bot" } }),
    pr({ head: { ...pr().head, sha: MAIN_SHA } }), pr({ head: { ...pr().head, ref: "other" } }),
    pr({ head: { ...pr().head, repo: fork } }), pr({ base: { ref: "release", repo } }),
    pr({ base: { ref: "main", repo: { ...repo, id: 2 } }, head: { ...pr().head, repo: { ...repo, id: 2 } } }),
  ]) await refused(prEvent(), "pull request changed since the event", { current });
});

test("author, sender, actor and retry initiator must each be trusted", async () => {
  for (const [input, reason] of [
    [prEvent({ pull: pr({ user: reader }), sender: admin }), "pull request author not trusted"],
    [prEvent({ sender: reader, actor: admin }), "sender not trusted"],
    [prEvent({ sender: admin, actor: reader, triggering: admin }), "actor not trusted"],
    [prEvent({ triggering: reader }), "triggering actor not trusted"],
    [prEvent({ pull: pr({ user: otherBot }) }), "sender not trusted"],
    [prEvent({ pull: pr({ user: { ...admin, type: undefined } }), sender: admin }), "pull request author not trusted"],
    [prEvent({ sender: { ...admin, id: undefined }, actor: admin }), "sender not trusted"],
    [pushEvent({ actor: reader, triggering: admin, event: { sender: admin } }), "actor not trusted"],
    [pushEvent({ triggering: otherBot }), "triggering actor not trusted"],
  ]) await refused(input, reason);
});

test("bot IDs, exact logins and account types are not interchangeable", async () => {
  for (const user of [
    { ...igor, id: dorfl.id }, { ...igor, login: "Stibbons-Igor-Agent[bot]" },
    { ...igor, type: "User" }, { ...admin, type: "Organization" },
  ]) await refused(prEvent({ pull: pr({ user }), sender: admin }), "pull request author not trusted");
});

test("identity and collaborator lookup must confirm the same account", async () => {
  for (const GITHUB_ACTOR_ID of ["42", "06", "", undefined]) {
    await refused(prEvent({ env: { GITHUB_ACTOR_ID } }), "actor ID mismatch");
  }
  for (const user of [null, writer]) {
    await refused(pushEvent(), "actor not trusted", {
      api: (path) => path === "/users/admin" ? user : assert.fail(`unexpected API call ${path}`),
    });
  }
  for (const user of [{ ...admin, id: 1 }, { ...admin, login: reader.login }]) {
    await refused(pushEvent(), "sender not trusted", {
      api: (path) => path.startsWith("/users/") ? admin : { permission: "admin", user },
    });
  }
  await refused(pushEvent(), "sender not trusted", {
    api: (path) => path === `/repos/${REPO}/collaborators/admin/permission` ? null : reply(path, null, people, permissions),
  });
  for (const login of ["../admin", "a b", "", "x".repeat(40), "admin%2F"]) {
    await refused(pushEvent({ triggering: { login } }), "triggering actor not trusted", {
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

const GITHUB_TOKEN = "synthetic-gate-test-token";

function cliRunner(t, dir) {
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const GITHUB_EVENT_PATH = join(dir, "event.json");
  const GITHUB_OUTPUT = join(dir, "output");
  return ({ env, event }, status, log, { output = "", failure, script = "gate.mjs", stderr } = {}) => {
    writeFileSync(GITHUB_EVENT_PATH, JSON.stringify(event));
    writeFileSync(GITHUB_OUTPUT, "");
    const stub = `const failure = ${JSON.stringify(failure)};
      if (failure?.delayedStdout) {
        const stdout = process.stdout;
        const write = stdout._write;
        stdout._write = (chunk, encoding, callback) =>
          setTimeout(() => write.call(stdout, chunk, encoding, callback), 20);
      }
      if (failure?.stalledBody && failure.status === 200) {
        const timeout = AbortSignal.timeout;
        AbortSignal.timeout = () => timeout(20);
      }
      globalThis.fetch = async (url, options) => {
        const {origin, pathname} = new URL(url);
        if (origin !== "https://api.github.com" ||
            new Headers(options.headers).get("authorization") !== ${JSON.stringify(`Bearer ${GITHUB_TOKEN}`)}) {
          throw new Error("unexpected API origin or authorization");
        }
        if (pathname === failure?.path) {
          if (failure.error) throw new DOMException(failure.body, failure.error);
          const body = failure.stalledBody ? new ReadableStream({
            start(controller) {
              // AbortSignal.timeout alone does not keep the process alive.
              const keepAlive = setInterval(() => {}, 1_000);
              options.signal?.addEventListener("abort", () => {
                clearInterval(keepAlive);
                controller.error(options.signal.reason);
              }, {once: true});
            },
          }) : failure.body;
          return new Response(body, {status: failure.status, headers: failure.headers});
        }
        return Response.json((${reply})(pathname, ${JSON.stringify(event.pull_request)}, ${JSON.stringify(people)}, ${JSON.stringify(permissions)}));
      };`;
    const result = spawnSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(stub)}`, script], {
      cwd: new URL(".", import.meta.url),
      env: { ...env, GITHUB_EVENT_PATH, GITHUB_OUTPUT, GITHUB_TOKEN },
      encoding: "utf8",
      timeout: 5_000,
    });
    assert.ifError(result.error);
    assert.equal(result.status, status, result.stderr || result.stdout);
    if (stderr) assert.match(result.stderr, stderr);
    else assert.equal(result.stderr, "");
    assert.equal(result.stdout, log ? `${log}\n` : "");
    assert.equal(readFileSync(GITHUB_OUTPUT, "utf8"), output);
  };
}

test("CLI publishes only current-attempt approvals and fails refusals that displace hosted", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "self-hosted-gate-"));
  const cli = cliRunner(t, dir);
  const env = { GITHUB_RUN_ATTEMPT: "2" };
  const pushApproval = `self-hosted CI run approved for ${MAIN_SHA}`;
  const pushOutput = `run=true\nsha=${MAIN_SHA}\nattempt=2\n`;
  cli(pushEvent({ env }), 0, pushApproval, { output: pushOutput });
  const linkedGate = join(dir, "linked-gate.mjs");
  symlinkSync(new URL("./gate.mjs", import.meta.url), linkedGate);
  cli(pushEvent({ env }), 0, pushApproval, { output: pushOutput, script: linkedGate });
  cli(prEvent({ env }), 0, `self-hosted CI run approved for ${HEAD}`, { output: `run=true\nsha=${HEAD}\nattempt=2\n` });
  for (const GITHUB_RUN_ATTEMPT of [undefined, "", "0", "2\nrun=true"]) {
    cli(pushEvent({ env: { GITHUB_RUN_ATTEMPT } }), 1, "::error::self-hosted CI skipped: invalid run attempt");
  }
  cli(pushEvent({ actor: otherBot }), 1, "::error::self-hosted CI skipped: sender not trusted");
  cli(prEvent({ pull: pr({ user: reader }), sender: admin }), 1,
    "::error::self-hosted CI skipped: pull request author not trusted");
  for (const sender of [renovate, admin]) {
    cli(prEvent({ pull: pr({ user: renovate }), sender }), 0,
      "::notice::self-hosted CI skipped: Renovate pull requests run hosted");
  }
  cli(prEvent({ pull: pr({ head: { ...pr().head, repo: fork } }) }), 0,
    "::notice::self-hosted CI skipped: pull request is not an open same-repository branch into main");
  cli(prEvent({ pull: pr({ head: { ...pr().head, repo: null } }) }), 0,
    "::notice::self-hosted CI skipped: pull request is not an open same-repository branch into main");
  cli(prEvent({ pull: pr({ base: { ref: "release", repo } }) }), 0,
    "::notice::self-hosted CI skipped: pull request is not an open same-repository branch into main");
  cli(pushEvent({ env: { SELF_HOSTED_MACOS_ENABLED: "false" } }), 0,
    "::notice::self-hosted CI skipped: SELF_HOSTED_MACOS_ENABLED is not 'true'");
});

test("CLI fails closed on a malformed commit SHA", (t) => {
  const cli = cliRunner(t, mkdtempSync(join(tmpdir(), "self-hosted-gate-")));
  cli(pushEvent({ env: { GITHUB_SHA: "HEAD" }, event: { after: "HEAD" } }), 1, "",
    { stderr: /commit is not a full SHA/ });
});

test("CLI API failures emit one safe error and publish nothing", async (t) => {
  const cli = cliRunner(t, mkdtempSync(join(tmpdir(), "self-hosted-gate-api-")));
  const path = `/repos/${REPO}/collaborators/admin/permission`;
  const requestId = "AC5B:C723E:29B989:485015:6B2EF950";
  const jsonBody = JSON.stringify({ message: `private-body-with-${GITHUB_TOKEN}` });
  for (const [name, failure, log] of [
    ["primary rate limit", { status: 403, headers: { "x-ratelimit-remaining": "0", "x-github-request-id": requestId } },
      `403 for collaborator permission (x-ratelimit-remaining=0, x-github-request-id=${requestId})`],
    ["secondary rate limit", { status: 403, headers: { "x-ratelimit-remaining": "12", "retry-after": "3600" } },
      "403 for collaborator permission (x-ratelimit-remaining=12, retry-after=3600)"],
    ["permission denied", { status: 403, headers: { "x-ratelimit-remaining": "4999" } },
      "403 for collaborator permission (x-ratelimit-remaining=4999)"],
    ["not found with JSON", { status: 404, body: jsonBody }, "404 for collaborator permission"],
    ["too many requests with JSON", { status: 429, body: jsonBody }, "429 for collaborator permission"],
    ["absent headers", { path: `/repos/${REPO}/pulls/5`, status: 500 }, "500 for pull request"],
    ["malformed headers", { status: 403, headers: {
      "x-ratelimit-remaining": "0::error::x", "retry-after": "1.5", "x-github-request-id": "bad id::error::x",
    } }, "403 for collaborator permission"],
    ["overlong rate-limit headers", { status: 403, headers: {
      "x-ratelimit-remaining": "1".repeat(11), "retry-after": "1".repeat(11),
    } }, "403 for collaborator permission"],
    ...[
      ["token", GITHUB_TOKEN],
      ["workflow command", "::error::x"],
      ["login", "deadbeef"],
      ["non-hex letters", "xyz:abc"],
      ["bad tail", "abc:def:xyz"],
      ["overlong ID", `${"A".repeat(63)}:B`],
    ].map(([name, value]) => [`request ID rejects ${name}`,
      { status: 403, headers: { "x-github-request-id": value } }, "403 for collaborator permission"]),
    ["invalid JSON", { path: "/users/admin", status: 200, headers: { "x-github-request-id": requestId } },
      `200 for user: could not read JSON (x-github-request-id=${requestId})`],
    ["network error", { path: "/users/admin", error: "NetworkError" }, "request failed for user"],
    ["stalled response body", { status: 200, stalledBody: true }, "200 for collaborator permission: could not read JSON"],
    ["stalled error response body", { status: 403, stalledBody: true }, "403 for collaborator permission"],
    ["stalled error response body with delayed stdout", { status: 403, stalledBody: true, delayedStdout: true },
      "403 for collaborator permission"],
  ]) {
    await t.test(name, () => {
      cli(prEvent(), 1, `::error::GitHub API ${log}`, {
        failure: { path, body: `private-body-with-${GITHUB_TOKEN}`, ...failure },
      });
    });
  }
});

const workflow = (name) => readFileSync(new URL(`../workflows/${name}.yml`, import.meta.url), "utf8");
const selfHosted = workflow("self-hosted");
const ci = workflow("ci");
// End at the next job or workflow key, not at an intervening comment.
const jobPattern = (name) =>
  new RegExp(`^  ${name}: *\\n([\\s\\S]*?)(?=^(?:[^ \\t\\n#]| {2}[^ \\t\\n#])|$(?![\\s\\S]))`, "m");
const job = (source, name) => {
  const body = source.match(jobPattern(name))?.[1];
  assert.ok(body, `missing job ${name}`);
  return body;
};
const triggers = (source) => source.match(/^on:\s*\n([\s\S]+?)^permissions:/m)?.[1].trim().replace(/\s+/g, " ");
const steps = (body) => body.split("\n    steps:\n")[1]?.trimEnd();
const step = (body, id) => {
  const match = body.match(new RegExp(`^      - id: ${id}\\n((?: {8}[^\\n]*\\n| *\\n)*)`, "m"));
  assert.ok(match, `missing step ${id}`);
  return match[1];
};
// Compare the whole job condition, not a substring that can be weakened with `|| ...`.
const condition = (body) => body.match(/^    if: *(?:>-? *\n((?:^      .*\n)+)|([^\n]*))/m)
  ?.slice(1).find((part) => part !== undefined).trim().replace(/\s+/g, " ");

test("hosted CI has only unrestricted pull requests and main pushes as triggers", () => {
  assert.equal(triggers(ci), "pull_request: push: branches: [main]");
});

function assertPinnedWorkflow(source) {
  // Pin the entire workflow, including shell literals.
  assert.equal(source, `# The runner group admits only this file on main. Never add pull_request, workflow_dispatch,
# workflow_call, inputs, secrets, caches or a PR checkout to the trusted gate.
name: Self-hosted

on:
  push:
    branches: [main]
  pull_request_target:
    branches: [main]
    types: [opened, synchronize, reopened]

permissions: {}

jobs:
  gate:
    if: >-
      vars.SELF_HOSTED_MACOS_ENABLED == 'true' && github.repository == 'stibbons-ai/the-luggage'
    runs-on: ubuntu-latest
    timeout-minutes: 5
    permissions:
      contents: read
      pull-requests: read
    outputs:
      run: \${{ steps.decide.outputs.run }}
      sha: \${{ steps.decide.outputs.sha }}
      attempt: \${{ steps.decide.outputs.attempt }}
    steps:
      # github.sha is the trusted base commit (PR target) or the pushed main commit.
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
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
        run: node .github/self-hosted/gate.mjs

  macos:
    needs: gate
    if: >-
      vars.SELF_HOSTED_MACOS_ENABLED == 'true' && needs.gate.outputs.run == 'true' &&
      needs.gate.outputs.attempt != '' && needs.gate.outputs.attempt == github.run_attempt
    concurrency:
      group: self-hosted-macos-\${{ github.event_name }}-\${{ github.event.pull_request.number || github.run_id }}
      cancel-in-progress: \${{ github.event_name == 'pull_request_target' }}
    runs-on: [self-hosted, macos, arm64, stibbons-macos]
    timeout-minutes: 60
    permissions: {}
    defaults:
      run:
        shell: bash
    env:
      SHA: \${{ needs.gate.outputs.sha }}
    steps:
      - name: Fetch the approved commit without credentials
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
        run: .github/check.sh

  stale:
    needs: [gate, macos]
    if: always() && needs.gate.outputs.run == 'true' && needs.gate.outputs.attempt != github.run_attempt
    runs-on: ubuntu-latest
    timeout-minutes: 1
    permissions: {}
    steps:
      - run: |
          echo "::error::stale self-hosted approval, use Re-run all jobs"
          exit 1
`);
}

test("self-hosted pins the entire workflow", () => {
  assertPinnedWorkflow(selfHosted);
});

test("self-hosted rejects changes to the pinned trust boundary", async (t) => {
  for (const [name, before, after] of [
    ["macOS shell without errexit", "        shell: bash", "        shell: bash {0}"],
    ["gate job secret", "    timeout-minutes: 5", "    timeout-minutes: 5\n    env:\n      TOKEN: ${{ secrets.EXTRA }}"],
    ["macOS container", "    timeout-minutes: 60", "    timeout-minutes: 60\n  # build environment\n    container: alpine"],
    ["macOS BASH_ENV", "      SHA:", "      BASH_ENV: /tmp/startup\n      SHA:"],
    ["stale job on self-hosted runner", "    runs-on: ubuntu-latest\n    timeout-minutes: 1",
      "    runs-on: [self-hosted, macos, arm64, stibbons-macos]\n    timeout-minutes: 1"],
    ["workflow defaults", "\njobs:", "\ndefaults:\n  run:\n    shell: bash {0}\n\njobs:"],
    ["quoted shell text after #", 'echo "Gate HEAD $head;', 'echo "Gate HEAD $head; #'],
  ]) {
    await t.test(name, () => {
      const changed = selfHosted.replace(before, after);
      assert.notEqual(changed, selfHosted);
      assert.throws(() => assertPinnedWorkflow(changed), { code: "ERR_ASSERTION" });
    });
  }
});

test("macOS stops before checkout on a malformed approved SHA", (t) => {
  const macos = job(selfHosted, "macos");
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

const routeShell = (routeStep) => {
  const match = routeStep.match(/^        run: \|\n((?:^ {10}[^\n]*\n|^ *\n)+)/m);
  assert.ok(match, "missing case-sensitive routing step");
  return match[1];
};

test("route extraction includes script lines after a blank line", async (t) => {
  for (const width of [0, 4, 9]) {
    await t.test(`${width} spaces`, () => {
      const blank = " ".repeat(width);
      const edited = ci.replace("\n          fi\n", `\n          fi\n${blank}\n          echo covered=true >> "$GITHUB_OUTPUT"\n`);
      const shell = routeShell(step(job(edited, "self-hosted-gate"), "route"));
      assert.match(shell, /\n *\n {10}echo covered=true >> "\$GITHUB_OUTPUT"\n$/);
    });
  }
});

test("hosted macOS skips only for covered events with the switch on", async (t) => {
  const check = job(ci, "check");
  assert.match(check, /^    runs-on: macos-26$/m);
  assert.doesNotMatch(check, /^ +(?:- )?["']?continue-on-error["']? *:/m);
  assert.doesNotMatch(steps(check), /^ +(?:- )?["']?if["']? *:/m);
  const route = job(ci, "self-hosted-gate");
  assert.match(route, /^    timeout-minutes: 5$/m);
  const routeStep = step(route, "route");
  const shell = routeShell(routeStep);
  assert.equal(shell, `          if [[ "$GITHUB_REPOSITORY" == stibbons-ai/the-luggage &&
                ( ( "$GITHUB_EVENT_NAME" == push && "$GITHUB_REF" == refs/heads/main ) ||
                  ( "$GITHUB_EVENT_NAME" == pull_request && "$GITHUB_BASE_REF" == main &&
                    "$HEAD_REPO" == "$GITHUB_REPOSITORY" && "$PR_AUTHOR" != 'renovate[bot]' ) ) ]]; then
            echo "covered=true" >> "$GITHUB_OUTPUT"
          fi
`);
  const dir = mkdtempSync(join(tmpdir(), "self-hosted-route-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const GITHUB_OUTPUT = join(dir, "output");
  const renamed = "stibbons-ai/the-luggage-renamed";
  const mergeRef = "refs/pull/5/merge";
  for (const [GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_BASE_REF, HEAD_REPO, expected, GITHUB_REPOSITORY = REPO, PR_AUTHOR = admin.login] of [
    ["push", MAIN, "", "", true],
    ["push", "refs/heads/release", "", "", false],
    ["push", "refs/heads/main-next", "", "", false],
    ["push", "refs/heads/feature/main", "", "", false],
    ["push", "refs/heads/Main", "", "", false],
    ["push", "refs/heads/MAIN", "", "", false],
    ["push", "refs/tags/main", "", "", false],
    ["pull_request", mergeRef, "main", REPO, true],
    ["pull_request", mergeRef, "main", REPO, false, REPO, renovate.login],
    ["pull_request", mergeRef, "main", REPO, true, REPO, otherBot.login],
    ["pull_request", mergeRef, "feature/main", REPO, false],
    ["pull_request", mergeRef, "Main", REPO, false],
    ["pull_request", mergeRef, "MAIN", REPO, false],
    ["pull_request", mergeRef, "release", REPO, false],
    ["pull_request", mergeRef, "main-next", REPO, false],
    ["pull_request", mergeRef, "main", fork.full_name, false],
    ["pull_request", mergeRef, "main", "stibbons-ai/The-Luggage", false],
    ["pull_request", mergeRef, "main", "", false],
    ["pull_request_target", MAIN, "main", REPO, false],
    ["push", MAIN, "", "", false, renamed],
    ["pull_request", mergeRef, "main", renamed, false, renamed],
  ]) {
    await t.test(`${GITHUB_EVENT_NAME} ${GITHUB_BASE_REF || GITHUB_REF} in ${GITHUB_REPOSITORY} from ${HEAD_REPO || "-"} by ${PR_AUTHOR}`, () => {
      writeFileSync(GITHUB_OUTPUT, "");
      const result = spawnSync("bash", ["-e", "-c", shell], {
        env: { ...process.env, GITHUB_OUTPUT, GITHUB_REPOSITORY, GITHUB_EVENT_NAME, GITHUB_REF, GITHUB_BASE_REF, HEAD_REPO, PR_AUTHOR },
        encoding: "utf8",
      });
      assert.equal(result.status, 0, result.stderr);
      const output = readFileSync(GITHUB_OUTPUT, "utf8");
      // A raw PR target is not a CI event. Renamed repositories never start the gate job.
      if (GITHUB_EVENT_NAME !== "pull_request_target" && GITHUB_REPOSITORY === REPO) {
        const name = GITHUB_EVENT_NAME === "pull_request" ? "pull_request_target" : GITHUB_EVENT_NAME;
        const event = name === "pull_request_target" ? {
          pull_request: { user: { login: PR_AUTHOR }, base: { ref: GITHUB_BASE_REF }, head: { repo: { full_name: HEAD_REPO } } },
        } : {};
        for (const [switchValue, enabled] of [["true", true], ["TrUe", true], ["false", false]]) {
          const env = {
            GITHUB_EVENT_NAME: name,
            GITHUB_REF: name === "pull_request_target" ? MAIN : GITHUB_REF,
            GITHUB_REPOSITORY,
            SELF_HOSTED_MACOS_ENABLED: switchValue,
          };
          assert.equal(replacesHosted({ env, event }), enabled && output === "covered=true\n",
            `gate and route disagree with switch ${switchValue}`);
        }
      }
      assert.equal(output, expected ? "covered=true\n" : "");
    });
  }
  assert.match(route, /^    outputs:\n      covered: \$\{\{ steps\.route\.outputs\.covered \}\}$/m);
  assert.match(routeStep, /^ +HEAD_REPO: \$\{\{ github\.event\.pull_request\.head\.repo\.full_name \}\}$/m);
  assert.match(routeStep, /^ +PR_AUTHOR: \$\{\{ github\.event\.pull_request\.user\.login \}\}$/m);
  assert.match(check, /^    needs: self-hosted-gate$/m);
  assert.equal(condition(check), "!cancelled() && (vars.SELF_HOSTED_MACOS_ENABLED != 'true' || needs.self-hosted-gate.outputs.covered != 'true')");
});

test("hosted macOS runs only the shared check script after checkout", () => {
  const check = steps(job(ci, "check"));
  assert.match(check, /^      - uses: actions\/checkout@\S+(?: #.*)?\n        with:\n          persist-credentials: false\n      - run: \.github\/check\.sh$/);
});

test("Bun bootstrap verifies before extracting and always cleans up", (t) => {
  const dir = mkdtempSync(join(tmpdir(), "bootstrap-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const tool of ["bash", "rm", "mkdir", "ln"]) symlinkSync(`/bin/${tool}`, join(dir, tool));
  // macOS mktemp can ignore TMPDIR in a system shell.
  writeFileSync(join(dir, "mktemp"), `#!/bin/bash
mkdir "$TMPDIR/download" && echo "$TMPDIR/download"
`, { mode: 0o755 });
  const log = join(dir, "calls");
  writeFileSync(join(dir, "stub"), `#!/bin/bash
tool=\${0##*/}
echo "$tool" >> "$LOG"
if [[ $tool == shasum ]]; then
  read -r hash file
  [[ $hash =~ ^[0-9a-f]{64}$ && $file == "$TMPDIR/"*/bun.zip ]] || exit 8
fi
if [[ $tool == "$FAIL" ]]; then exit 7; fi
if [[ $tool == unzip ]]; then
  mkdir "$4/bun-darwin-aarch64"
  ln -s "$TMPDIR/stub" "$4/bun-darwin-aarch64/bun"
fi
`, { mode: 0o755 });
  for (const tool of ["curl", "shasum", "unzip", "cargo"]) symlinkSync("stub", join(dir, tool));
  const order = ["curl", "shasum", "unzip", "bun", "cargo", "cargo", "cargo"];
  for (const fail of ["curl", "shasum", ""]) {
    writeFileSync(log, "");
    const result = spawnSync(".github/check.sh", [], {
      cwd: new URL("../../", import.meta.url),
      env: { PATH: dir, TMPDIR: dir, LOG: log, FAIL: fail }, encoding: "utf8",
    });
    assert.equal(result.status, fail ? 7 : 0, result.stderr);
    assert.deepEqual(readFileSync(log, "utf8").trim().split("\n"),
      fail ? order.slice(0, order.indexOf(fail) + 1) : order);
    assert.deepEqual(readdirSync(dir, { withFileTypes: true }).filter(entry => entry.isDirectory()), []);
  }
});

test("shared check script runs checks in order and stops at the first failure", async (t) => {
  const commands = [
    ["bun", ".github/dependency-policy.mjs"],
    ["cargo", "fmt", "--all", "--", "--check"],
    ["cargo", "clippy", "--workspace", "--all-targets", "--all-features", "--locked", "--", "-D", "warnings"],
    ["cargo", "test", "--workspace", "--all-features", "--locked"],
  ];
  const dir = mkdtempSync(join(tmpdir(), "workspace-check-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const log = join(dir, "calls");
  writeFileSync(join(dir, "cargo"), `#!/usr/bin/env bash
{
  printf '%s' "$CARGO_BUILD_WARNINGS"
  printf '\\t%s' "\${0##*/}" "$@"
  printf '\\n'
} >> "$CARGO_LOG"
if [[ "$1" == "$FAIL_COMMAND" ]]; then exit 7; fi
`, { mode: 0o755 });
  symlinkSync("cargo", join(dir, "bun"));
  for (const failed of [-1, ...commands.keys()]) {
    const failCommand = commands[failed]?.[1] ?? "";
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
  const audit = steps(job(ci, "cargo-deny"));
  assert.match(audit, /^          fetch-depth: 0$/m);
  assert.match(audit, /^      - run: bun test \.\/\.github\/dependency-policy\.test\.mjs\n      - run: bun \.github\/dependency-policy\.mjs "\$BASE"\n        env:\n          BASE: \$\{\{ github\.event\.pull_request\.base\.sha \|\| github\.event\.before \}\}$/m);
  for (const [name, command] of [["cargo-deny", "cargo deny --locked check"], ["self-hosted-gate", "node --test .github/self-hosted/gate.test.mjs"]]) {
    const body = job(ci, name);
    assert.match(body, /^    runs-on: ubuntu-latest$/m);
    assert.doesNotMatch(body, /^ +(?:- )?(?:if|needs|continue-on-error|name):/m);
    assert.ok(body.split("\n").some((line) => line.trim() === `- run: ${command}`));
  }
});
