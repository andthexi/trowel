# Code-authoritative workflow

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Workflow execution has external effects. Agents can propose work and change candidate source, while integration, approvals, delivery and terminal outcomes require host-observed evidence and explicit authority. Earlier sandbox rules kept GitHub effects on the host but did not specify the full current workflow boundary.

## Decision

Agents provide implementation candidates, assessments, review dispositions and bounded proposals. Trowel owns scheduling/admission, repository and provider effects, evidence binding, and terminal outcome admission. Agent output is input, not authority to choose IDs, source/base bindings, lifecycle states or delivery.

## Rationale and trade-offs

Central admission/effects keep identity, approval and evidence checks at one boundary. Host orchestration and explicit receipts cost more, but self-reported readiness is not proof.

## Consequences and limitations

No sandboxing, hostile-agent containment, semantic proof, cross-device coordination or power-loss durability is claimed. Existing Changes/artifacts are not migrated. Provider facts and native approvals remain distinct.

## Historical relationships

- **Extend —** [Gh-free sandbox; host owns all GitHub side effects; file-IPC verdict channel](./2026-05-11-gh-free-sandbox-host-owns-side-effects.md): Preserves host ownership of GitHub effects and no agent credentials/effects; extends ownership to workflow admission/terminal acceptance, not sandbox mechanics.
- **Extend —** [Worker-pool AFK loop and retired sliceStepCap](./2026-06-03-worker-pool-loop-and-retire-slice-step-cap.md): Retains refetch-before-claim scheduling within current Trowel admission boundary; does not reinstate retired sliceStepCap.

## Related decisions

[Agent-owned local candidate commits](./2026-11-24-agent-owned-local-candidate-commits.md), [Candidate-bound host verification evidence](./2026-11-24-candidate-bound-host-verification-evidence.md), [Independent merge, native approval and audit policies](./2026-11-24-independent-merge-approval-and-audit-policies.md)
