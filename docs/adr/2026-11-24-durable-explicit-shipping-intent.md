# Durable explicit shipping intent

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Work and user-directed shipping differ. Ready does not mean requested; waits/restarts should not erase accepted request. Revision may invalidate authorization.

## Decision

Work drains authorized operations then stops ready-to-ship. User Ship creates durable scope-bound intent, continuing through waits/restarts/in-contract repairs. Material revision suspends it pending explicit reauthorization. Cancellation withdraws intent and requests safe stop; not Abort. Abort remains manual abandon. Reads do not advance lifecycle; terminal outcomes/cleanup require evidence and ownership eligibility.

## Rationale and trade-offs

Durable intent survives interruption without making Work shipping authority. Separating cancel/Abort avoids implying abandonment; requires persistent controls and stop coordination.

## Consequences and limitations

Controls do not spawn runners. Existing owner acknowledges stop; unknown writers/resources stay held. No deadlines/descendant guarantees. Work never ships; reads/provider merge alone do not finalize.

## Historical relationships

- **Extend —** [Explicit ship owns Close-out](./2026-06-04-explicit-ship-owns-close-out.md): Preserves Ship as explicit Close-out boundary; adds durable request/resume/cancel and revision reauthorization, not Work-initiated Close-out.
- **Extend —** [Project work drains actionable Changes without shipping](./2026-06-09-project-work-drains-actionable-changes-without-shipping.md): Preserves Work drain without Ship, merge prompts, cleanup or finalization.
- **Extend —** [Read commands do not finalize or lock](./2026-06-04-read-commands-do-not-finalize.md): Preserves read-only non-finalization/no entity-read lock; controls do not make reads advance lifecycle.

## Related decisions

[Human-approved immutable breakdown revisions](./2026-11-24-human-approved-immutable-breakdown-revisions.md), [Bounded recovery and rework](./2026-11-24-bounded-recovery-and-rework.md)
