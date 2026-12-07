# Agent-owned local candidate commits

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Candidate source must be stable before verification. Automatic commits blur source ownership; uncommitted source makes evidence hard to bind.

## Decision

Writing agents create local candidate commits using repository conventions/hooks. Trowel observes exact committed source before gates and admits it only through approved workflow. A no-change submission may be accepted as unchanged only with explanation and applicable checks/approvals. Trowel owns push/publication/integration effects.

## Rationale and trade-offs

Agent commits yield stable candidate identity; Trowel retains publication authority. A commit is not correctness evidence.

## Consequences and limitations

No hook bypass or automatic host commit. Commit/push/clean worktree/agent readiness does not prove acceptance. Workflow records are not candidate commits.

## Historical relationships

- **Extend —** [Gh-free sandbox; host owns all GitHub side effects; file-IPC verdict channel](./2026-05-11-gh-free-sandbox-host-owns-side-effects.md): Preserves host-owned GitHub effects/push/integration while clarifying writers may create local commits.
- **Extend —** [File backend does not auto-commit `prdsDir` contents](./2026-05-13-file-backend-no-auto-commits.md): Preserves no auto-commit for user-authored Change/Slice documents; adds source-candidate commits without transferring documentation ownership.

## Related decisions

[Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md), [Candidate-bound host verification evidence](./2026-11-24-candidate-bound-host-verification-evidence.md)
