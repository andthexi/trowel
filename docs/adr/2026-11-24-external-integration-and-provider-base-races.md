# External integration and provider base races

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Provider integration may differ from candidate; another actor may merge externally. Provider APIs do not atomically fence expected base/tree. Repeating uncertain merge or inventing approval is unsafe.

## Decision

Reconcile exact refs, PR identity and landed commit around owned integration. External merge is a fact: do not duplicate or fabricate native approval. If owned merge lands on changed/unprovable base, record it, invalidate stale evidence/approval, preserve work/intent and require labelled post-merge verification plus human disposition. Never auto-patch/revert Target. Residual feedback race is separate and does not waive known holds/base mismatch.

## Rationale and trade-offs

Readback distinguishes external facts from owned actions; conservative base-race handling prevents false acceptance. Cost: human hold after landed integrations.

## Consequences and limitations

Provider APIs cannot atomically enforce every expected base/tree fact. Preflight is not a lock. External merge is not retroactive approval. Target remediation needs separate authorization; protections remain.

## Historical relationships

- **Extend —** [Ship merges only GitHub-mergeable PRs](./2026-06-09-ship-merges-only-github-mergeable-prs.md): Preserves mergeable-PR prerequisite; adds external reconciliation/base-race handling, not non-mergeable merge permission.
- **Extend —** [Computed states and cleanup-owned housekeeping](./2026-06-04-computed-states-and-cleanup-owned-housekeeping.md): Preserves computed state/cleanup ownership; adds landed-but-held without making reads finalize/clean.

## Related decisions

[Verified integration and repair candidates](./2026-11-24-verified-integration-and-repair-candidates.md), [Pre-merge refresh and residual feedback race](./2026-11-24-pre-merge-refresh-residual-feedback-race.md), [Independent merge, native approval and audit policies](./2026-11-24-independent-merge-approval-and-audit-policies.md)
