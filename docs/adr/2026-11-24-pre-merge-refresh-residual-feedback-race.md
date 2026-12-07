# Pre-merge refresh and residual feedback race

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Feedback, CI, reviews and refs can change while waiting. Final refresh and merge are not atomic; native approval differs from GitHub mergeability.

## Decision

Immediately before owned merge refresh exact head/base, feedback, CI and required reviews, then enforce separate native approval/all known holds. Use expected-head protection where supported. Accept only residual non-atomic possibility of feedback arriving after refresh. This does not waive known holds, stale/unknown facts, native approval or separate base-race policy.

## Rationale and trade-offs

Refresh minimizes stale decisions; explicit residual boundary avoids pretending provider atomicity. New feedback may be observed only post-merge.

## Consequences and limitations

Not race-free; no waiver of stale head/base, failed CI, required reviews/findings. Changed/unprovable base follows external-integration ADR and may be held.

## Historical relationships

- **Related —** [External integration and provider base races](./2026-11-24-external-integration-and-provider-base-races.md): Separates post-refresh feedback arrival from changed/unprovable base; race allowance does not weaken base hold.
- **Related —** [Durable feedback processing and draft readiness](./2026-11-24-durable-feedback-and-draft-readiness.md): Final refresh consumes durable state; blocking feedback remains a hold.
- **Related —** [Independent merge, native approval and audit policies](./2026-11-24-independent-merge-approval-and-audit-policies.md): Native approval remains distinct from provider review/CI.

## Related decisions

[External integration and provider base races](./2026-11-24-external-integration-and-provider-base-races.md), [Durable feedback processing and draft readiness](./2026-11-24-durable-feedback-and-draft-readiness.md), [Independent merge, native approval and audit policies](./2026-11-24-independent-merge-approval-and-audit-policies.md)
