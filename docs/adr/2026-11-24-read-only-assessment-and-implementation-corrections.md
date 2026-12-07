# Read-only assessment and implementation-owned corrections

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Assessment, feedback triage and classification find defects. If these roles mutate source, evidence is invalid and correction ownership unclear.

## Decision

Auditors assess source read-only; Reviewers triage feedback/dispositions and targeted verification; classifiers inspect failed evidence read-only and propose supported recovery. Implementers/authorized writing roles change source. Changes invalidate reports/checkpoints and return through gates/reassessment. Persistent disputes or unsupported alternatives go to a human.

## Rationale and trade-offs

Separating observation from writing preserves report credibility and explicit correction authority, at cost of fresh checks after edits.

## Consequences and limitations

Not a sandbox or guarantee against transient mutate/restore. Read-only role or verification source/index/ref mutation invalidates its report/receipt and holds; no silent rollback.

## Historical relationships

- **Extend —** [Reviewer runs only for Fresh PR feedback](./2026-06-09-reviewer-runs-only-for-fresh-pr-feedback.md): Retains fresh-feedback scheduling and adds read-only triage/targeted verification; does not make stale feedback fresh.
- **Extend —** [Agent review is opt-in; `work.review` defaults to false; independent of `work.usePrs`](./2026-05-12-agent-review-opt-in.md): Keeps review opt-in and distinguishes assessment from implementation; no Reviewer requirement when disabled.

## Related decisions

[Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md), [Candidate-bound host verification evidence](./2026-11-24-candidate-bound-host-verification-evidence.md), [Durable feedback processing and draft readiness](./2026-11-24-durable-feedback-and-draft-readiness.md)
