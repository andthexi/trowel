# Verified integration and repair candidates

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Integration differs by method, base movement and conflict resolution. Repairs must preserve accepted source/contract; no-diff must not manufacture PR/merge.

## Decision

Bind integration to source H, base B, method/recipe and assembled tree T. For provider merge/squash compare current provider test merge and expected parents/tree; for rebase verify replay and method-consistent landed evidence. Host publication uses explicit old-base lease plus B-ancestor-of-C. Unsupported topology/mismatch holds and preserves conflict work. Repairs use new candidate under same contract, one/multi-Slice, without stacked execution (#46). No-diff records integration unnecessary after required checks, no empty PR/merge.

## Rationale and trade-offs

Method-specific evidence is needed because commit IDs can differ. Parent/tree checks and host lease address distinct risks; costs are provider readback/conservative holds. New candidates preserve provenance.

## Consequences and limitations

Equal trees do not prove history-dependent gates; verify actual landed commit. Mocks do not prove live protections. Preserve conflict/dirty/unknown work; no force reset/automatic repair.

## Historical relationships

- **Extend —** [Host-owned local merges use worktrees](./2026-06-04-merge-based-ship-uses-worktree.md): Preserves isolated host merge worktrees/failure preservation; adds source/base/method/tree evidence and fencing.
- **Extend —** [Store branch identity as durable metadata](./2026-06-04-store-branch-identity-as-metadata.md): Preserves stored branch identity; adds attempt-level source/base binding without changing entity metadata.

## Related decisions

[Dedicated lazily allocated Slice branches](./2026-11-24-dedicated-lazy-slice-branches.md), [Candidate-bound host verification evidence](./2026-11-24-candidate-bound-host-verification-evidence.md), [External integration and provider base races](./2026-11-24-external-integration-and-provider-base-races.md)
