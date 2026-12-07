# Dedicated lazily allocated Slice branches

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Slice work needs isolated source ownership and a current base after blockers are accepted. Eager branch creation makes dormant bases stale; shared branches blur ownership.

## Decision

For a newly managed Change, allocate each dedicated Slice branch only when accepted blockers permit implementation. Bind it to the accepted current Change branch and preserve the resulting real branch identity. Do not use shared-Change-branch mode or stacked Slice execution. Existing Changes are excluded.

## Rationale and trade-offs

Lazy creation avoids stale dormant branches; dedicated ownership supports independent work and integration evidence. Costs include more branches and coordinated integration/repair.

## Consequences and limitations

Does not alter existing Changes, authorize reset/deletion, or prevent provider base races. Cleanup remains ownership/eligibility-bound. Stacked Slice execution remains out of scope (#46).

## Historical relationships

- **Partial supersession —** [Create Slice branches lazily during prepareImplement](./0002-create-slice-branches-lazily-during-prepareimplement.md): Retains null-until-needed allocation, real stored branch identity and the lazy-allocation rationale. For newly managed Changes, supersedes only the predecessor’s `work.perSliceBranches: false` shared-Change-branch behavior and config-switch clause: each Slice uses its own branch after accepted blockers. Existing Changes are excluded; no historical branch is rewritten.

## Related decisions

[Verified integration and repair candidates](./2026-11-24-verified-integration-and-repair-candidates.md)
