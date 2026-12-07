# Independent merge, native approval and audit policies

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

PR transport, repository review requirements, native approval and implementation audit answer different questions. Conflating them obscures which gate authorized an effect.

## Decision

Keep six policy axes independent: Change and Slice PR transport, Change and Slice native approval, and Change and Slice audit. GitHub reviews/checks/branch protection are provider facts, not native approval. Do not bypass repository requirements or silently change paths. Preserve normal hooks.

## Rationale and trade-offs

Independent axes allow one control without implying another. Cost: visible configuration and precise hold explanations.

## Consequences and limitations

This record does not authorize flags/defaults beyond the approved project schema. Disabled broad audit does not waive targeted verification, provider requirements or native approval.

## Historical relationships

- **Extend —** [Decouple PR-flow from Storage; retire `Capability`; software preconditions move to `trowel doctor`](./2026-05-14-decouple-pr-flow-from-storage.md): Preserves storage-independent PR flow and storage/behavior split; separates Change/Slice transport, native approval and audit without reviving retired Capability.
- **Extend —** [Ship merges only GitHub-mergeable PRs](./2026-06-09-ship-merges-only-github-mergeable-prs.md): Preserves mergeable-PR prerequisite; separates provider mergeability from native approval/audit.
- **Extend —** [Agent review is opt-in; `work.review` defaults to false; independent of `work.usePrs`](./2026-05-12-agent-review-opt-in.md): Preserves review opt-in, subject to later non-draft amendment; review is not native approval.

## Related decisions

[Read-only assessment and implementation-owned corrections](./2026-11-24-read-only-assessment-and-implementation-corrections.md), [Pre-merge refresh and residual feedback race](./2026-11-24-pre-merge-refresh-residual-feedback-race.md)
