// Runs from the trusted base or pushed main commit on a GitHub-hosted runner.
import { appendFileSync, readFileSync, realpathSync } from "node:fs";
import { pathToFileURL } from "node:url";

const REPO = "stibbons-ai/the-luggage";
const MAIN = "refs/heads/main";
const PR_ACTIONS = new Set(["opened", "synchronize", "reopened"]);
// GitHub App bot users, by numeric id. The collaborator API reports bots as "none".
const BOTS = new Map([
  [350647306, "stibbons-igor-agent[bot]"],
  [350647359, "stibbons-dorfl-agent[bot]"],
]);
const WRITERS = new Set(["admin", "write"]); // legacy `permission`: maintain maps to write
const SHA = /^(?!0{40}$)[0-9a-f]{40}$/;
const LOGIN = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})(?:\[bot\])?$/;

const reject = (reason) => ({ run: false, reason });
const enabled = (env) => env.SELF_HOSTED_MACOS_ENABLED?.toLowerCase() === "true";
const validId = (id) => Number.isSafeInteger(id) && id > 0;

// ci.yml skips hosted macOS for exactly these events while the switch is on.
function replacesHosted({ env, event }) {
  const pr = event.pull_request;
  return enabled(env) && (
    (env.GITHUB_EVENT_NAME === "push" && env.GITHUB_REF === MAIN) ||
    (env.GITHUB_EVENT_NAME === "pull_request_target" && pr?.base?.ref === "main" &&
      pr.head?.repo?.full_name === env.GITHUB_REPOSITORY)
  );
}

// `api(path)` resolves to parsed JSON for a 2xx response and throws otherwise.
export async function decide({ env, event, api }) {
  const repo = event.repository;
  if (env.GITHUB_REPOSITORY !== REPO || repo?.full_name !== REPO || !validId(repo.id)) {
    return reject("not stibbons-ai/the-luggage");
  }
  if (!enabled(env)) return reject("SELF_HOSTED_MACOS_ENABLED is not 'true'");
  if (env.GITHUB_REF !== MAIN) return reject("ref is not main");

  let sha;
  const people = [event.sender];
  if (env.GITHUB_EVENT_NAME === "push") {
    if (event.ref !== MAIN || event.deleted !== false || event.after !== env.GITHUB_SHA) {
      return reject("push is not a commit on main");
    }
    sha = event.after;
  } else if (env.GITHUB_EVENT_NAME === "pull_request_target") {
    const pr = event.pull_request;
    if (!PR_ACTIONS.has(event.action)) return reject("pull request action not handled");
    if (!openOnMain(pr, repo.id)) return reject("pull request is not an open same-repository branch into main");
    // The event may be stale (re-run, later push, retarget, close).
    const now = await api(`/repos/${REPO}/pulls/${pr.number}`);
    if (!openOnMain(now, repo.id) || now.number !== pr.number || now.head.sha !== pr.head.sha ||
        now.head.ref !== pr.head.ref || now.user?.id !== pr.user?.id ||
        now.user?.login !== pr.user?.login || now.user?.type !== pr.user?.type) {
      return reject("pull request changed since the event");
    }
    sha = pr.head.sha;
    people.push(pr.user);
  } else {
    return reject("event not handled");
  }
  if (typeof sha !== "string" || !SHA.test(sha)) throw new Error("commit is not a full SHA");

  const actor = await lookupUser(env.GITHUB_ACTOR, api);
  if (!/^[1-9][0-9]*$/.test(env.GITHUB_ACTOR_ID ?? "") || actor?.id !== Number(env.GITHUB_ACTOR_ID)) {
    return reject("an actor, sender or author is not trusted");
  }
  people.push(actor, await lookupUser(env.GITHUB_TRIGGERING_ACTOR, api));
  for (const person of people) {
    if (!(await trusted(person, api))) return reject("an actor, sender or author is not trusted");
  }
  return { run: true, sha };
}

function openOnMain(pr, repoId) {
  return (
    pr?.state === "open" &&
    validId(pr.number) &&
    pr.base?.ref === "main" &&
    pr.base.repo?.full_name === REPO &&
    pr.base.repo.id === repoId &&
    typeof pr.head?.ref === "string" && pr.head.ref !== "" &&
    pr.head.repo?.full_name === REPO &&
    pr.head.repo.id === repoId
  );
}

async function lookupUser(login, api) {
  if (typeof login !== "string" || !LOGIN.test(login)) return;
  const user = await api(`/users/${encodeURIComponent(login)}`);
  if (user?.login === login) return user;
}

async function trusted(person, api) {
  const { login, id, type } = person ?? {};
  if (typeof login !== "string" || !LOGIN.test(login) || !validId(id)) return false;
  if (type === "Bot") return BOTS.get(id) === login;
  if (type !== "User") return false;
  const grant = await api(`/repos/${REPO}/collaborators/${encodeURIComponent(login)}/permission`);
  return grant.user?.id === id && grant.user.login === login && WRITERS.has(grant.permission);
}

function githubApi(token) {
  return async (path) => {
    const res = await fetch(`https://api.github.com${path}`, {
      headers: {
        accept: "application/vnd.github+json",
        authorization: `Bearer ${token}`,
        "x-github-api-version": "2022-11-28",
      },
      signal: AbortSignal.timeout(30_000),
    });
    if (!res.ok) throw new Error(`GitHub API ${res.status} for ${path}`);
    return res.json();
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  const env = process.env;
  const event = JSON.parse(readFileSync(env.GITHUB_EVENT_PATH, "utf8"));
  const decision = await decide({ env, event, api: githubApi(env.GITHUB_TOKEN) });
  if (decision.run) {
    const attempt = env.GITHUB_RUN_ATTEMPT;
    if (!/^[1-9][0-9]*$/.test(attempt ?? "")) {
      console.log("::error::self-hosted CI skipped: invalid run attempt");
      process.exit(1);
    }
    appendFileSync(env.GITHUB_OUTPUT, `run=true\nsha=${decision.sha}\nattempt=${attempt}\n`);
    console.log(`self-hosted CI run approved for ${decision.sha}`);
  } else {
    // Fixed strings only: no payload text reaches a workflow command.
    const failed = replacesHosted({ env, event });
    console.log(`::${failed ? "error" : "notice"}::self-hosted CI skipped: ${decision.reason}`);
    if (failed) process.exitCode = 1;
  }
}
