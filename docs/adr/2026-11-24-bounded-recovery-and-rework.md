# Bounded recovery and rework

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Mechanical failures, interruptions, failed gates and findings differ. Fresh retries can refund allowance or repeat uncertain external effects; unbounded repair loops lack evidence.

## Decision

Persist distinct bounded recovery/rework episodes, default allowance one. Consume before launch; no replenishment on interruption, config edit, restart or new SHA. Same-attempt continuation after acknowledged stop retains consumption/history. Retry proven mechanical/protocol failures only within budget. Gate failures require read-only classification and bounded supported repair/resource retry or human hold. Corrections remain in same episode and need fresh evidence; disputes/exhaustion/inconclusive alternatives go human.

## Rationale and trade-offs

Durable accounting bounds retries and preserves continuation; requires state and can require human action.

## Consequences and limitations

No new timeout/deadline/descendant policy or automatic permission/tool changes; #45 remains deferred. Unknown effects need readback, never blind replay. Allowance alone does not prove safe launch.

## Historical relationships

- **No historical predecessor is listed** for this approved candidate; it formalizes a decision without claiming any prior ADR is superseded.

## Related decisions

[Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md), [Read-only assessment and implementation-owned corrections](./2026-11-24-read-only-assessment-and-implementation-corrections.md), [Durable explicit shipping intent](./2026-11-24-durable-explicit-shipping-intent.md)
