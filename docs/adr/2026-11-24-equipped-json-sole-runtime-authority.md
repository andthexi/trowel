# Equipped JSON as sole workflow runtime authority

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Prior file/provider records can compete and complicate approvals, operations, logs and Lane/Grill state. Workflow needs one selected project store and released persistence library.

## Decision

Released Equipped JSON Repo is sole authority for selected project workflow runtime data: Changes, Slices, Lanes, Grill/resume, revisions, operations, approvals, receipts, logs and evidence. Validate persisted records through shared schemas and transitions in short Repo sessions. Git/providers are external facts reconciled through receipts. Initialization explicit; ordinary reads do not create records. No legacy file/issue migration/fallback.

## Rationale and trade-offs

One Repo centralizes validation/logical transitions and readback; visible JSON/reopen tests trade off against rewrite cost and bounded durability.

## Consequences and limitations

No power-loss/fsync guarantee, external atomicity, multi-device coordination or cross-store discovery/fencing. Assume one user runs one effect-driving invocation at a time and stops/reconciles before changing store; same-store safeguards do not protect another path. Migration/store relocation/cross-device coordination deferred (#44/#43). Workflow data only; jobs parked, issue #48, not a workflow acceptance gate.

## Historical relationships

- **Partial Supersession —** [File storage: deterministic, project-wide shared-pool integer ids; lock-guarded compute-on-demand allocation](./2026-05-17-file-storage-deterministic-shared-ids.md): Replaces file directories/store.json as workflow runtime authority/layout, not logical uniqueness; workflow IDs remain shared decimal strings in Repo.
- **Extend —** [Storage / behavior separation; PR-flow as utility functions; capability primitives](./2026-05-13-storage-behavior-separation.md): Retains persistence/behavior split and adds Equipped Repo; does not supersede unrelated PR-flow policy.
- **Extend —** [Interactive Lanes use local Trowel worktrees](./2026-07-02-interactive-lanes-use-local-worktrees.md): Keeps local worktree-backed Lanes while moving metadata/history to Repo; Git remains external effect.

## Related decisions

[Project-only schema-owned configuration](./2026-11-24-project-only-schema-owned-configuration.md), [Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md), [Same-operation harness-switch preservation](./2026-11-24-same-operation-harness-switch-preservation.md)
