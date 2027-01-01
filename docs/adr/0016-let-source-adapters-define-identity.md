# Let source adapters define identity

Status: Amended by [ADR 0039](0039-ingest-approved-server-paths.md).

Each source adapter produces a typed `SourceKey`. The ingestion core need not know how to identify a Git file or a harness session. Repository identity describes origin, independently of project membership.

For Git files, combine a stable repository identifier with the repository-relative path. Default to the normalized remote identity so equivalent SSH and HTTPS clones agree. Allow an explicit identifier for local repositories and moves. A rename starts a new source in V1; do not infer continuity from similarity.

Ingest project files from the default branch by default so parallel worktrees cannot displace its active revisions. Keep feature-worktree sessions eligible. Capture actual working-tree bytes, including uncommitted changes, and record their uncommitted status. Branch, commit and originating device are provenance, not source identity. A commit changing only other files does not create a new content revision.

Source: Daniel, design interview, 2026-12-23, round 12, accepted Q81–Q86 and their rationale: “alles ja”.
