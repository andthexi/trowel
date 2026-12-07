# Candidate-bound host verification evidence

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Passing commands matter only for exact candidate, base, inputs and policy examined. Mutable gates, later edits or ambiguous empty lists make stale evidence appear current.

## Decision

Run ordered host gates from owning-project config, snapshotted immediately before execution. Bind receipts to exact source/candidate, relevant base, assembled inputs and policy. Preserve outputs and exit/signal per command. Changes invalidate affected evidence; retries rerun full sequence. Empty list means no commands, not CI pass.

## Rationale and trade-offs

Source-bound receipts make reuse explicit and prevent stale claims. Snapshot/rerun costs time/storage.

## Consequences and limitations

Gates establish only what ran, not semantic correctness/provider behavior. Verification commands must not mutate source/index/refs; mutation invalidates receipt and holds. No automatic install/repair/provisioning.

## Historical relationships

- **No historical predecessor is listed** for this approved candidate; it formalizes a decision without claiming any prior ADR is superseded.

## Related decisions

[Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md), [Read-only assessment and implementation-owned corrections](./2026-11-24-read-only-assessment-and-implementation-corrections.md), [Verified integration and repair candidates](./2026-11-24-verified-integration-and-repair-candidates.md)
