# Trowel — Context

Trowel is a personal CLI for Change-driven repository work. It coordinates candidate work and human decisions in one configured project workflow Repo; Git and provider effects remain external facts. It is single-user and single-machine.

## Language

### Workflow records

**Change**:
A work contract with a positive decimal id, Target branch, Change branch, immutable active Revision and zero or more Slices. Lifecycle state is projected from Repo records and observed external facts.
_Avoid_: PRD, ticket, story.

**Change id**:
A positive decimal identifier allocated from the project-wide Change/Slice id sequence.
_Avoid_: PRD id, slug, name.

**Slice**:
A unit in a Change's approved contract with a positive decimal id, title/body, blocker edges, readiness and milestones. Read Slice state through `trowel change status <change-id>`; there is no Slice command group.
_Avoid_: sub-issue, task, ticket.

**Slice branch**:
The Repo-bound implementation branch for a Slice. New Slices start with `sliceBranch: null` and no Slice branch ref. On first implementation, once the Slice is ready and its blockers are satisfied, Trowel creates and records its dedicated branch from the current accepted Change-branch tip.
_Avoid_: eager creation branch, shared Change branch.

**Slice state**:
One of `done`, `landed`, `needs-revision`, `awaiting-review`, `audited`, `implemented`, `in-flight`, `blocked`, `open`, `draft`, computed from workflow milestones/blockers and observed PR/Git facts. Provider query failures do not fall back to stale stored state; `needs-revision` is derived, not stored.
_Avoid_: Bucket, raw state, status.

**Blocker**:
A Slice referenced by another Slice's `blockedBy` list; a Slice becomes actionable only after its blockers are satisfied in the active Revision.
_Avoid_: body trailer, implicit parent.

**Revision**:
An immutable snapshot of the Change/Slice contract and blocker graph. A proposal binds exact active Revision, full snapshot/digest, impact and disposition. Human approval and explicit activation are separate controls.
_Avoid_: mutable spec, in-place edit.

**Grill**:
The interactive `trowel change start` process that returns create, existing-Change or no-Change outcome. Existing/no-Change is successful and does not update a matched Change.
_Avoid_: automatic issue lookup, resume file as authority.

**Lane**:
A foreground interactive workspace backed by a Repo Lane record, local branch and managed worktree, outside Change/Slice work. Reviewed chunks may be locally committed after user acceptance; explicit Lane close squash-merges to captured Target and does not push/open a PR.
_Avoid_: Turn, Change, AFK work.

### Project, config and identity

**Project root**:
The owning Trowel project found by walking upward to the nearest `.trowel/` or `.git/`. A managed Trowel worktree resolves to its owning project.
_Avoid_: guessed repository root.

**Workflow Repo**:
The selected Equipped JSON 5.3.8 store configured by required `storage: { type: "json", path: ... }`. It is sole authority for workflow records/history/logs/controls, including Changes, Slices, Lanes, Grill/resume, Revisions, Operations, receipts and evidence. Git/providers remain external facts. Legacy file/issue data is not discovered, migrated or used as fallback; no power-loss or cross-device/cross-store fencing is claimed.
_Avoid_: Git/GitHub as workflow database.

**Project config**:
Required `.trowel/config.json`, discovered from the owning project root. Only this project config is loaded: schema defaults are lower precedence and explicit project values override them. No global config layer is discovered or merged.
_Avoid_: default < global < project layering.

**Agent harness**:
The required root selection of `claude`, `codex`, `pi` or `hermes`. Harness options are flat; model is a nullable opaque string. Hermes also has a nullable profile. Null model/profile delegates to the harness's configured value; empty strings remain literal.
_Avoid_: inferred model/provider mapping.

**Harness override**:
An optional full harness config for one exact `harnessOverrides` key: `changeStart`, `lane`, `sliceImplement`, `sliceAudit`, `sliceReview`, `changeImplement`, `changeAudit`, `changeReview`, `revisionPlan`, `failureClassify`, `conflictResolve`, or `environmentRepair`. Null/omitted entries use root. A provided override does not inherit missing options from root.
_Avoid_: partial nested option merge.

**Config setting**:
A schema-defined project value. `ship.pr.change`/`ship.pr.slice`, `ship.review.change`/`ship.review.slice`, and `work.audit.change`/`work.audit.slice` default true independently. `work.gate` defaults empty (no commands); `work.recovery.maxAttempts` and `work.rework.maxAttempts` default one; `work.loopPollSeconds` defaults 30; `turn.maxConcurrent` defaults three. Defaults and validation come from the schema; `trowel config` prints resolved config and its generated reference.
_Avoid_: duplicated documentation validation.

### Work, evidence and authority

**Work**:
`trowel change work [change-id] [--loop]` executes actionable scoped work or project work if the id is omitted. It may run configured roles and mutate owned Repo/Git resources, but never independently invokes Change Ship/Close-out.
_Avoid_: implicit merge, Ship or publication.

**Operation**:
Durable work bound to a Change/Revision and exact source/destination/control. Read through `operation list`/`show`; projections omit prompt/private environment/output bodies by default. Including captured output is a disclosure decision.
_Avoid_: self-authorizing agent run.

**Candidate**:
Source observed and admitted by Trowel for an Operation. Identity, source/base and evidence are host-bound; a role verdict alone is not acceptance.
_Avoid_: self-reported commit identity.

**Gate**:
Ordered configured host verification commands bound to candidate/source, relevant base, assembled inputs and policy. Empty command policy means no commands ran, not that CI passed. Relevant source/policy/input changes invalidate evidence.
_Avoid_: unbound green check.

**Assessment**:
Read-only report from Auditor, Reviewer or classifier on host-selected context. It can diagnose/propose but cannot repair source, clear a Gate or authorize publication. Authorized writing roles correct source; affected evidence is then refreshed.
_Avoid_: assessment as implementation.

**Resource**:
Repo ownership record for Operation workspace/branch and its state. Stop intent alone does not release a claim. Unknown writer state stays held until exact cessation evidence or explicit human confirmation.
_Avoid_: inferred stopped child.

**Receipt**:
Durable record of an admitted effect, control, evidence or observation. Unknown outcomes require exact Repo/Git/provider readback before further action; never replay mutations blindly.
_Avoid_: spawn success as effect proof.

**Native approval**:
Explicit human Trowel decision bound to an exact checkpoint or immutable Revision proposal. Distinct from provider review, checks, mergeability and branch protection.
_Avoid_: provider state as native approval.

**Ship intent**:
Durable user request scoped to exact Change/Revision. It is not Ship execution, publication or cleanup. Cancellation requests safe stop; it is not child termination, provider rollback, Resource release or Abort. Material Revision suspends intent pending reauthorization.
_Avoid_: implied delivery or rollback.

**Ship**:
Explicit Change-level `trowel change ship <id>` path. Ready state or Ship intent is not implicit permission to execute; current approvals, verification, external facts and readbacks govern the path.
_Avoid_: Work or intent.

**Abort**:
Explicit Change abandonment and eligible local cleanup. It cannot roll back already merged code; landed/done Changes require Ship guidance. Remote branches are not deleted.
_Avoid_: rollback.

**Native CLI surface**:
Top-level groups are `change`, `lane`, `operation`, `revision`, `shipping`, with `init`, `config`, `doctor`. Use native `--help`; `trowel change start --help` is the ordinary help route for complete self-contained grilling guidance in the current agent session, and reading it does not launch the managed Grill. Invoking `trowel change start` runs the managed flow. Both modes share one CLI-owned Grill process, while host transport and exit rules remain managed-only. There is no `guide` namespace. No `--storage`, `--harness`, generic `--yes`, config-set or generic JSON-output override is exposed.
_Avoid_: invented CLI commands.

## Relationships

- A Change has an immutable active Revision and approved Slice/blocker graph. Revision proposals bind exact current state and digest; human approval and activation are distinct. Affected writers stop and stale candidate/evidence admission is fenced before activation.
- Workflow records/history/logs/controls remain in the configured Equipped JSON Repo. Git refs, PRs, reviews, CI and branch protections are external facts reconciled by exact receipts; none is alternate workflow authority.
- New workflow Slices reserve a null branch identity and have no Slice ref at Change creation. The first eligible implementation creates the dedicated Slice ref from the current accepted Change-branch tip and records its binding; creation publishes only the Change branch. Branch identity belongs to the Repo contract, and external ref changes are read back rather than inferred from names. Existing Changes and legacy data are not migrated or rewritten.
- Work admits only actionable Operations in the active contract. Agents provide candidate source or bounded reports; Trowel binds identities, records effects, runs verification and controls admission. Source changes invalidate affected reports/Gates and require fresh checks.
- Auditor/classifier/Reviewer assessment is read-only; authorized writing roles own source correction. Findings, feedback disposition, targeted verification, provider state and native approval are distinct.
- Gate receipts bind source/candidate, relevant base, assembled inputs and ordered owning-project policy. Empty list means no commands ran, not a CI pass.
- A durable Ship request does not launch Work, publish, merge or clean up. Only explicit Change Ship invokes the existing Ship path; Work never ships. Abort is not rollback. Read-only projections and diagnostics do not create workflow state, finalize or repair.
- A Lane has a Repo record, local branch and managed worktree. Accepted chunks may be committed locally. Explicit close runs outside its worktree and squash-merges into the captured Target; it does not push or open a PR.
- Project values override schema defaults. Optional per-operation harness overrides are whole configs; nullish entries use root, while non-null overrides do not inherit omitted root options.
- Stop/redo/cancellation intent does not fabricate acknowledgements. Unknown execution, publication or provider outcomes remain preserved and held until exact readback.

## Example dialogue

> **Dev:** "Does `trowel change work 12` ship the Change when work reaches ready?"
> **Domain expert:** "No. Work stops and gives explicit Ship guidance. A durable Ship request is intent only; `trowel change ship 12` is the separate Change Ship path."
>
> **Dev:** "Can a Reviewer report or GitHub approval replace a Trowel checkpoint decision?"
> **Domain expert:** "No. Reports and provider facts remain evidence; native approval is a distinct human decision bound to the exact checkpoint or Revision proposal."

## Current contract boundaries

- The old file/issue storage, global-config, legacy turn-file and repair-command descriptions in historical material are not current workflow interfaces. The selected Equipped JSON Repo and native `--help` are authoritative.
- A successful role report, process exit, provider review, mergeability result, or durable Ship intent does not alone authorize terminal acceptance or delivery.
- No service/jobs runtime, `guide` command, global store, cross-store migration, security sandbox, or power-loss/cross-device guarantee is described by this workflow context.

## Repo conventions

- Personal CLI; one user and one machine.
- Node.js >=24.11.0 and pnpm 12.19.0 are declared development requirements; `trowel doctor` checks Node >=24.11.0. `bin/trowel` invokes local `tsx` against source.
- Config and input validation use `valleyed`; Commander defines the native CLI. `trowel --help` is the current command surface; no `guide` command exists.
- `trowel init` prompts for root harness and JSON store path, validates, and writes only project config/schema after confirmation. `trowel config` reads project values and schema defaults. Project config overrides defaults; no global config layer is loaded.
- `trowel change start` accepts request words, stdin, or interactive Grill. Fresh dirty-tree use requires confirmation. Grill outcome, pending resume/discard and history belong to the selected Repo; the host-supplied unique output transport is not authority. Never use `.trowel/start-change-out.json` as current input or workflow store.
- `trowel change create [json]` accepts full `create-change` JSON as one argument or stdin, never both. It validates blocker indexes/graph before effects; empty Slices are allowed. Each call attempts a new Change, with no deduplication/automatic retry. Partial Repo/Git/stash effects are retained for exact inspection, not rolled back.
- Change creation requires the checked-out invocation Target plus usable origin/remote Target; workflow records and effects are stored in the configured Repo. It reserves zero or more Slices with null branch identity and publishes only the Change branch. First eligible implementation creates and records the dedicated Slice branch from the current accepted Change-branch tip; existing Changes are not migrated.
- Work, Operation controls, Revision controls and Ship intent are separate from Change Ship. Native help describes exact prerequisites, effects and recovery/readback for each command. Unknown effects are inspected before action; no blind retries or fabricated acknowledgements.
- Lanes are foreground human-in-the-loop local worktrees. Accepted chunks may be committed locally. Explicit Lane close runs outside the Lane worktree and squash-merges locally; it does not push or open a PR.
- Historical ADRs remain byte-for-byte preserved; the new ADR index describes approved decisions, not runtime implementation proof.

## Out of scope

- Multiple workflow Repos, global config discovery, cross-store migration/fencing, or cross-device sharing.
- Treating agent reports, GitHub state or a second file/issue store as workflow authority.
- Implicit Change Ship, provider rollback, fabricated human/provider approvals, blind retries, or unverified terminal acceptance.
- A `guide` namespace or workflow-services/jobs availability claims.
