# Workflow architecture decisions

This index covers the 16 approved workflow ADRs for workflow-only S10. Each records an accepted decision dated 2026-11-24; acceptance does not establish implementation, integration, runtime behavior or verification. These records document architecture, not runtime authority. The two external predecessor drafts (same-operation harness switch and pre-merge feedback race) were unavailable as source files; those records reconcile only the approved decision text preserved in the plan/packet and do not reconstruct draft wording.

Jobs and JE are parked on `deferred/jobs` with tracking [issue #48](https://github.com/andthexi/trowel/issues/48), not a workflow-acceptance prerequisite. Four service-job ADRs and jobs runtime are outside this 16-record scope. CLI guidance belongs in native help and concise actionable outcomes; no guide namespace or `trowel guide` command is introduced.

## [Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md)

Agents propose candidates/assessments; Trowel owns scheduling, admission, effects and terminal acceptance.

Historical decisions: [Gh-free sandbox; host owns all GitHub side effects; file-IPC verdict channel](./2026-05-11-gh-free-sandbox-host-owns-side-effects.md), [Worker-pool AFK loop and retired sliceStepCap](./2026-06-03-worker-pool-loop-and-retire-slice-step-cap.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Human-approved immutable breakdown revisions](./2026-11-24-human-approved-immutable-breakdown-revisions.md)

Exact human-approved diff/disposition creates immutable revisions; affected writers stop and stale outputs are fenced.

Historical decisions: [Backend-native blocker storage; no body trailers](./2026-05-11-backend-native-blocker-storage.md), [Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Dedicated lazily allocated Slice branches](./2026-11-24-dedicated-lazy-slice-branches.md)

Newly managed Changes get dedicated lazy Slice branches after blockers; existing Changes are excluded.

Historical decisions: [Create Slice branches lazily during prepareImplement](./0002-create-slice-branches-lazily-during-prepareimplement.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Agent-owned local candidate commits](./2026-11-24-agent-owned-local-candidate-commits.md)

Writers commit candidates; Trowel owns publication and integration effects.

Historical decisions: [Gh-free sandbox; host owns all GitHub side effects; file-IPC verdict channel](./2026-05-11-gh-free-sandbox-host-owns-side-effects.md), [File backend does not auto-commit `prdsDir` contents](./2026-05-13-file-backend-no-auto-commits.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Independent merge, native approval and audit policies](./2026-11-24-independent-merge-approval-and-audit-policies.md)

Change/Slice PR transport, native approval and audit are six independent axes.

Historical decisions: [Decouple PR-flow from Storage; retire `Capability`; software preconditions move to `trowel doctor`](./2026-05-14-decouple-pr-flow-from-storage.md), [Ship merges only GitHub-mergeable PRs](./2026-06-09-ship-merges-only-github-mergeable-prs.md), [Agent review is opt-in; `work.review` defaults to false; independent of `work.usePrs`](./2026-05-12-agent-review-opt-in.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Read-only assessment and implementation-owned corrections](./2026-11-24-read-only-assessment-and-implementation-corrections.md)

Assessment/classification is read-only; authorized implementation roles own source corrections.

Historical decisions: [Reviewer runs only for Fresh PR feedback](./2026-06-09-reviewer-runs-only-for-fresh-pr-feedback.md), [Agent review is opt-in; `work.review` defaults to false; independent of `work.usePrs`](./2026-05-12-agent-review-opt-in.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Candidate-bound host verification evidence](./2026-11-24-candidate-bound-host-verification-evidence.md)

Ordered host gates bind to the exact candidate, base, inputs and policy.

No historical predecessor is listed.

## [Durable feedback processing and draft readiness](./2026-11-24-durable-feedback-and-draft-readiness.md)

Versioned feedback/findings and exact reply identity gate readiness; PR creation stays non-draft.

Historical decisions: [Reviewer runs only for Fresh PR feedback](./2026-06-09-reviewer-runs-only-for-fresh-pr-feedback.md), [Create Trowel PRs as non-draft](./2026-06-10-create-prs-non-draft.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Verified integration and repair candidates](./2026-11-24-verified-integration-and-repair-candidates.md)

Integration binds source/base/method/tree; repairs preserve the contract and conflicts.

Historical decisions: [Host-owned local merges use worktrees](./2026-06-04-merge-based-ship-uses-worktree.md), [Store branch identity as durable metadata](./2026-06-04-store-branch-identity-as-metadata.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [External integration and provider base races](./2026-11-24-external-integration-and-provider-base-races.md)

Reconcile external merges; changed/unprovable-base integration stays human-held.

Historical decisions: [Ship merges only GitHub-mergeable PRs](./2026-06-09-ship-merges-only-github-mergeable-prs.md), [Computed states and cleanup-owned housekeeping](./2026-06-04-computed-states-and-cleanup-owned-housekeeping.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Durable explicit shipping intent](./2026-11-24-durable-explicit-shipping-intent.md)

Work stops ready; Ship intent persists, revision requires reauthorization, cancellation differs from Abort.

Historical decisions: [Explicit ship owns Close-out](./2026-06-04-explicit-ship-owns-close-out.md), [Project work drains actionable Changes without shipping](./2026-06-09-project-work-drains-actionable-changes-without-shipping.md), [Read commands do not finalize or lock](./2026-06-04-read-commands-do-not-finalize.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Bounded recovery and rework](./2026-11-24-bounded-recovery-and-rework.md)

Separate durable recovery/rework episodes have bounded allowance and human fallback.

No historical predecessor is listed.

## [Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md)

Equipped JSON Repo is the sole selected-project workflow runtime authority.

Historical decisions: [File storage: deterministic, project-wide shared-pool integer ids; lock-guarded compute-on-demand allocation](./2026-05-17-file-storage-deterministic-shared-ids.md), [Storage / behavior separation; PR-flow as utility functions; capability primitives](./2026-05-13-storage-behavior-separation.md), [Interactive Lanes use local Trowel worktrees](./2026-07-02-interactive-lanes-use-local-worktrees.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Project-only schema-owned configuration](./2026-11-24-project-only-schema-owned-configuration.md)

Required owning-project config uses schema-owned root and operation-specific harness semantics.

Historical decisions: [Configurable agent harness; support `claude`, `codex`, `pi` behind a per-project choice](./2026-05-17-configurable-agent-harness.md), [Init writes prompted or existing config only](./2026-06-09-init-writes-prompted-or-existing-config-only.md), [Worker-pool AFK loop and retired sliceStepCap](./2026-06-03-worker-pool-loop-and-retire-slice-step-cap.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Same-operation harness-switch preservation](./2026-11-24-same-operation-harness-switch-preservation.md)

Harness change preserves operation, workspace, work and consumed history/allowance.

Historical decisions: [Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md), [Bounded recovery and rework](./2026-11-24-bounded-recovery-and-rework.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## [Pre-merge refresh and residual feedback race](./2026-11-24-pre-merge-refresh-residual-feedback-race.md)

Final refresh enforces known holds while accepting only the residual feedback-arrival race.

Historical decisions: [External integration and provider base races](./2026-11-24-external-integration-and-provider-base-races.md), [Durable feedback processing and draft readiness](./2026-11-24-durable-feedback-and-draft-readiness.md), [Independent merge, native approval and audit policies](./2026-11-24-independent-merge-approval-and-audit-policies.md). Clause-level extension/supersession and preserved provisions are specified in the linked ADR.

## Preservation boundaries

- Host-owned provider effects remain distinct from agent-owned local candidate commits.
- Native Trowel approvals remain distinct from provider reviews, mergeability and required checks.
- Work remains separate from explicit durable Ship intent; reads do not finalize.
- The lazy dedicated Slice-branch rule excludes existing Changes.
- Workflow authority is limited to the selected project store. No previous-store discovery, migration, power-loss guarantee or cross-store fencing is claimed.
- The accepted residual pre-merge feedback race does not waive known holds or the changed/unprovable-base human hold.
- The later accepted 2026-06-10 non-draft PR decision governs over historical draft-first wording.
