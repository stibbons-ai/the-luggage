# Self-hosted macOS CI

[`self-hosted.yml`](../workflows/self-hosted.yml) uses one disposable arm64 macOS VM per `macos`
job, with labels `self-hosted, macos, arm64, stibbons-macos`. When the repository variable
`SELF_HOSTED_MACOS_ENABLED` is `true` (case-insensitive), it replaces the hosted `check` in
[`ci.yml`](../workflows/ci.yml) for pushes to `main` and same-repository PRs into `main` except
those authored by `renovate[bot]`. Renovate PRs, fork PRs and PRs into other branches stay
hosted. `cargo-deny` and `self-hosted-gate` always run on
hosted Ubuntu. Routing uses a case-sensitive branch match in `self-hosted-gate` so a branch
like `MAIN` still runs hosted. `deny.toml` does not filter the dependency graph by target OS.

## Trust rule

`gate` runs on a GitHub-hosted runner with only `contents: read` and `pull-requests: read`.
It checks out and verifies the event's trusted commit (the base for `pull_request_target`,
the pushed commit for `push`), never PR code. It approves one exact commit and records the
run attempt only when:

- The switch is on in `stibbons-ai/the-luggage`, for a non-deletion push to `main` or an
  `opened`, `synchronize` or `reopened` PR into `main` from the same repository. The PR must
  still be open and its head, base branch and author must match a fresh API read.
  The PR head must include the event's `main` commit: update older branches before running
  self-hosted CI so the VM does not run a pre-policy check script.
- The PR author (if any), sender, `github.actor` and `github.triggering_actor` (re-runs) are
  all trusted. This means a user with collaborator permission `admin` or `write` (maintain
  maps to write), or GitHub App bot `stibbons-igor-agent[bot]` (id 350647306) or
  `stibbons-dorfl-agent[bot]` (id 350647359), matched by `Bot` type, numeric ID and exact login.
  Author association and login suffixes grant nothing.

API errors fail the gate. A 403 without `retry-after` and with quota left
(`x-ratelimit-remaining` above 0) can be a secondary rate limit or a missing permission.
Refusing a covered event fails `gate` because the hosted macOS check was skipped; there is no
automatic hosted fallback. Fork and Renovate PR refusals are notices. `macos` checks the switch
and requires approval from the current attempt. If a partial re-run would reuse prior
approval, `macos` skips and `stale` fails. Use **Re-run all jobs**.

`macos` has `permissions: {}` and uses no secrets, caches or actions. It fetches the approved
SHA anonymously from the public repository, checks it out detached and verifies `HEAD`
before running [`.github/check.sh`](../check.sh), the same script as hosted `check`. The VM
needs Bash, Git, curl, shasum and unzip (the check downloads and verifies Bun 1.4.5
in a temporary directory if Bun is absent),
the macOS Command Line Tools and rustup 1.24.0 or later (except 1.28.0) in
`~/.cargo/bin`, with no toolchain overrides. Rustup 1.28.0 can report the pinned toolchain as
active without installing missing components such as Clippy. Rustup reads the checked out
`rust-toolchain.toml` for the pinned channel, profile and components; the job uses
[`show active-toolchain` with an `install` fallback](https://github.com/rust-lang/rustup/blob/1.28.0/CHANGELOG.md)
to support the change in rustup 1.28. Installation does not self-update rustup and relies on
TLS and rustup manifest hashes.

## Operator rollout

1. Merge with `SELF_HOSTED_MACOS_ENABLED` unset. `gate` and `macos` are skipped; all hosted
   checks run.
2. In the runner group, add this public repository and
   `stibbons-ai/the-luggage/.github/workflows/self-hosted.yml@refs/heads/main`, its only allowed
   workflow. Keep the existing entries of other repositories. Both runner controllers must expect
   the same repositories and workflows; they reject any difference. Verify disposable VM policy
   and runner group restrictions.
3. After merge, add macOS demand targets for the `macos` job on `push` and
   `pull_request_target`. Include this repository in the runner GitHub App installation.
4. Allow `pull_request_target` for this repository. Until allowed, PR runs of the workflow
   fail at startup (`startup_failure`) without running any jobs.
5. Require `gate`, `macos`, `stale`, `check`, `cargo-deny` and `self-hosted-gate` on `main`
   **before** enabling the switch. Skipped jobs report success; without the self-hosted
   checks required, a run that never starts can leave every required check green. Require
   branches to be up to date before merging: self-hosted builds the PR head, not a merge commit.
6. With no trusted runs in flight (PRs or pushes to `main`), set the switch to `true`. Test a
   trusted PR, a push to `main` and a fork PR. Verify the trusted PR and push skip hosted
   `check` and run `macos` at the approved SHA. The fork has a gate notice, no VM and every
   hosted check. An otherwise eligible PR missing the event's `main` commit fails `gate`;
   `macos` skips without starting a VM. Update the branch from `main` and retry.
   Check the gate checkout log for the main SHA and the
   job setup logs for read-only gate grants and no build grants (implicit metadata read may
   appear). Use **Re-run failed jobs** on a failed macOS build to verify `stale` fails and
   no VM starts.

## Disable and limits

Delete the switch or set it to `false` to send new runs back to hosted macOS. Cancel queued
self-hosted jobs and re-run hosted CI for open PRs whose `check` skipped. Stopping a runner
controller alone leaves jobs queued. The workflows read the switch separately: toggle only
with no trusted runs in flight and re-run both workflows for affected PRs.

- A trusted writer can run arbitrary code on the VM. The VM can reach the host and LAN;
  runner group and VM isolation are operator responsibilities. The gate checks PR freshness
  at decision time, not continuously.
- `pull_request_target` has [read-only access to `main`'s Actions cache by default](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching#cache-access-for-low-trust-workflow-triggers)
  unless the workflow or job opts out; `push` can still write. Do not add cache consumers
  (including implicit setup-action caches) without isolating this scope. Unsetting the
  switch does not remove existing cache entries. Avoid re-running old cache-enabled refs.
- With the switch on, an otherwise covered same-repository PR can skip hosted `check`
  without a self-hosted run. When `GITHUB_TOKEN` opens or updates the PR, GitHub
  [requires approval for the `pull_request` run and suppresses `pull_request_target`](https://docs.github.com/en/actions/concepts/security/github_token#when-github_token-triggers-workflow-runs);
  after approval, CI routing still skips hosted `check`. GitHub also documents that
  [SHA-like head branch names may not trigger `pull_request_target`](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#pull_request_target).
  In both cases, the missing run is visible as missing required checks (`gate`, `macos`
  and `stale`), not as a failure from the self-hosted workflow.
- A new approved PR job can cancel an older one for that PR. Approval order may differ
  from event order. Separate pushes to `main` do not cancel each other.
- PRs retargeted to `main` do not trigger this workflow on `edited`; push or close and
  reopen the PR. Script changes in a trusted PR run self-hosted in that PR when enabled;
  workflow and gate changes only take effect there after merge.

Offline tests: `node --test .github/self-hosted/gate.test.mjs` (Node built-ins only).
