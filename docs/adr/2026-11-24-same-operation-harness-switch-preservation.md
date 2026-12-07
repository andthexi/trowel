# Same-operation harness-switch preservation

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Harness can change while operation owns worktree, commits, edits, history or consumed allowance. A clean restart could lose work or duplicate effort.

## Decision

Harness switch does not create a new operation or discard worktree, commits, unfinished source, receipts, history or consumed allowance. Stop active writer via existing owner; require acknowledged stop before replacement. Preserve logical operation and use new harness only for a fresh session/next authorized launch. Do not refund allowances/rewrite records.

## Rationale and trade-offs

Preserving identity/source avoids destructive restart and keeps history truthful; requires safe stop/readback.

## Consequences and limitations

Unknown stopped state means preserve/hold; no competing writer/reset/cleanup. No cross-store recovery, timeout extension or descendant guarantee.

## Historical relationships

- **Related —** [Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md): Shares operation/worktree history boundary; no previous-store discovery/cross-store reconciliation.
- **Related —** [Bounded recovery and rework](./2026-11-24-bounded-recovery-and-rework.md): Uses consumed allowance/continuation rules; does not create retry allowance.

## Related decisions

[Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md), [Bounded recovery and rework](./2026-11-24-bounded-recovery-and-rework.md), [Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md)
