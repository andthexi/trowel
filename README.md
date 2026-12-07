# trowel

Personal CLI for Change-driven repository work—grill a request, manage Slices, and finish a Change—or use a foreground Lane for human-led work in a managed Git worktree.

## Requirements and development

Use Node.js 24.11.0 or newer and pnpm 12.19.0. The package declares those development-engine requirements; `trowel doctor` checks Node >=24.11.0. The source CLI runs through `bin/trowel`, which invokes the checkout's local `tsx` against `src/main.ts`; no bundle step is used. The checkout installer `bash scripts/install.sh` resolves its own checkout, checks local prerequisites, then runs `npm link` there. It does not install a registry package. No global link is created by the commands below.

- `pnpm install --frozen-lockfile` uses the lockfile. Dependency lifecycle scripts may be blocked by pnpm's build-script policy; review the actual pnpm result and approve only required scripts using pnpm's normal workflow. This command is not evidence that the current checkout installed successfully.
- `pnpm check` runs formatting check, lint, typecheck and tests.
- `pnpm format` and `pnpm lint:fix` rewrite source when explicitly run.
- `pnpm build` is an alias for `pnpm typecheck`; it emits no build artifacts.
- Pre-commit runs `pnpm check`; commit-msg checks Conventional Commits.

## Workflow records

Trowel is single-user and single-machine. An initialized project selects one Equipped JSON 5.3.8 Repo for workflow runtime data: Changes, Slices, Lanes, Grill history, Revisions, Operations, controls, receipts, logs and evidence. The configured JSON file is visible and ordinary reads do not initialize it. Git and GitHub remain external systems whose observed facts are reconciled; neither is an alternate workflow store. Existing file/issue data is not discovered, migrated or used as fallback. No power-loss guarantee or cross-device/cross-store fencing is claimed.

Project config is `.trowel/config.json`, discovered from the owning project root (nearest `.trowel/` or `.git/`; commands in a managed worktree resolve to its owner). Config is required for operational commands. Only this project config is loaded: project values override schema defaults; there is no global-config layer or merge. Trowel validates config with its schema rather than duplicating field validation in docs.

Minimal valid config:

```json
{
	"storage": { "type": "json", "path": ".trowel/workflow.json" },
	"harness": { "type": "hermes" }
}
```

The required storage discriminator is `json` with a path resolved from the project root. The required root harness selects `claude`, `codex`, `pi` or `hermes`. Harness options are flat under the selected harness; models are nullable opaque strings (including an empty string), and only Hermes has a nullable profile. `null` model/profile means use the harness's own configured default/profile. Optional `harnessOverrides` selects a complete harness config independently for each exact operation key (`changeStart`, `lane`, `sliceImplement`, `sliceAudit`, `sliceReview`, `changeImplement`, `changeAudit`, `changeReview`, `revisionPlan`, `failureClassify`, `conflictResolve`, `environmentRepair`). A null/omitted operation entry uses the root harness; an override does not inherit omitted nested options from the root. Ordinary unknown config object keys are stripped by the schema; unknown operation names are rejected. See `trowel config` for effective values and the schema-generated reference. `trowel init` prompts for harness and storage, then writes only the project config and schema after confirmation; it does not create or migrate the workflow Repo. Invalid existing config must be repaired manually.

## Native commands

`trowel change start --help` provides complete self-contained discussion guidance in the current agent session; reading help does not launch the managed Grill. The shared process ends with create, existing-Change or no-Change outcomes. Only create uses the `change create` JSON contract below; the CLI does not accept an existing/no-Change outcome as a create payload. Invoking `trowel change start` runs the managed flow with operational prerequisites. Both modes use one CLI-owned Grill process; managed transport and exit rules remain native-only.

| Command                                                                            | Purpose                                                                                                                                                    |
| ---------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `trowel change start [request...]`                                                 | Interactive Grill; may create a Change, report an existing Change, or conclude no Change is needed.                                                        |
| `trowel change create [json]`                                                      | Create from complete `create-change` JSON supplied as one argument or stdin; no Grill.                                                                     |
| `trowel change list` / `trowel change status <change-id>`                          | Read Change/Slice lifecycle projections.                                                                                                                   |
| `trowel change work [change-id] [--loop]`                                          | Run actionable scoped work, or project work when the id is omitted. Work does not itself invoke Ship.                                                      |
| `trowel change ship <change-id>`                                                   | Explicit Change Ship/Close-out path.                                                                                                                       |
| `trowel change abort <change-id>`                                                  | Explicit abandonment and eligible local cleanup; not a rollback of merged code.                                                                            |
| `trowel lane start <title...>` / `continue <lane-id>` / `list` / `close <lane-id>` | Foreground interactive Lane lifecycle, separate from Changes and AFK Work.                                                                                 |
| `trowel operation ...`                                                             | Inspect Operations and record exact human checkpoint/allowance/stopped-writer controls. Controls do not start a runner.                                    |
| `trowel revision ...`                                                              | Inspect/propose immutable Revisions, record exact approval/rejection/Stop, read cessation, or explicitly activate. None of these commands starts a runner. |
| `trowel shipping ...`                                                              | Read/control durable Ship intent. A request is not Ship execution; cancellation is not rollback or cleanup.                                                |
| `trowel init`, `trowel config`, `trowel doctor`                                    | Configure the project, read resolved config/reference, or run environment diagnostics.                                                                     |

The native help states each command's prerequisites, effects, readbacks and recovery guidance. Options are command-specific; no generic JSON output, config-set, `--yes`, `--storage`, or `--harness` invocation override is exposed in this CLI. Do not repeat an uncertain mutation with a new identity: inspect the exact Repo/Git/provider result first.

## Create from an approved specification

Use `change start` when Trowel should Grill; use `change create` when the caller has already prepared and approved the specification. The complete JSON shape is:

```json
{
	"outcome": "create-change",
	"change": {
		"title": "Add request logging",
		"body": "Record the agreed purpose and scope."
	},
	"slices": [
		{
			"title": "Add structured request events",
			"body": "Emit the approved structured request event fields.",
			"blockedBy": [],
			"readyForAgent": true
		},
		{
			"title": "Verify request events",
			"body": "Verify the emitted event contract with tests.",
			"blockedBy": [0],
			"readyForAgent": true
		}
	]
}
```

Pass the complete object as one safely quoted argument or raw stdin, not a filename argument and not both. For example, `trowel change create < change.json` reads stdin. `blockedBy` contains zero-based Slice indexes; forward references are valid, but out-of-range indexes, self references and cycles fail validation. Empty `slices` is valid. Only `create-change` is accepted. Validation precedes mutation. The command does not prompt, launch a harness, run Work or Ship, or make an automatic source commit; each call attempts a new Change, with no deduplication or blind retry.

Creation requires a checked-out invocation Target branch and usable `origin`/remote Target. It records the Change, Revision and zero or more Slice records in the configured Repo; new Slices start with `sliceBranch: null`. Creation creates and publishes only the Change branch, then checks it out. It does not eagerly create or publish Slice branch refs. When Work first selects an eligible Slice (ready for an agent with its blockers satisfied), it creates and records that Slice's dedicated branch from the current accepted Change-branch tip. Successful creation leaves the checkout on the Change branch. On partial failure the reserved records, exact effect receipts and stash state are preserved for inspection; no rollback/retry is automatic. Read the reported exact IDs and inspect `git status`, the exact stash and Repo/Git state before any further action.

`change start` can return create, existing-Change or no-Change outcomes. Existing/no-work outcomes are reported in-session; `change create` is the noninteractive create-change JSON entrypoint, not an input surface for every Grill outcome.

## Work, review and approval boundaries

Work executes currently actionable operations; it does not silently ship a ready Change. Slice work follows blocker relationships and uses separate implementation, configured audit, review/finding and verification steps. Read Change status for Slice states; it is not a separate Slice command surface. A successful process/role report is not itself host acceptance. Trowel binds results to observed source, Revision, candidate and verification evidence. Source changes invalidate affected evidence and require the applicable checks again.

The read-only `operation list`/`show` projections can omit prompts, private environment and output bodies; `operation show --include-output` may reveal captured command output. Use it only after confirming that output is safe to display. `checkpoint` records a display checkpoint, not approval. `approve`/`reject` append a human decision for the exact displayed checkpoint and do not start work. `allowance` records a bounded recovery/rework grant only when eligible. For active redo it first records Stop intent; replay only the exact request to read it, wait for owner cessation, inspect evidence, then use a distinct allowance request. `confirm-stopped` is only for independently observed physical exit and closed streams; never invent an ACK.

Revision proposals bind a complete snapshot/digest and impact. `revision approve` is approval only; activation is separate and requires exact owner cessation for affected writers. `revision stop` records intent, not physical Stop; `revision cessation` reads/authenticates evidence and cannot create acknowledgements. `revision activate` activates the exact approved snapshot but does not start a runner. Rejection leaves immutable history intact. A material revision suspends Ship intent pending explicit reauthorization.

`shipping request` records durable explicit intent without starting a runner, publication, Close-out or cleanup. Read it with `shipping show`; cancel is a durable control and does not kill a child, release ownership, undo provider effects or clean resources. Explicit `change ship` remains the Change Ship path. Abort is a separate user-directed abandonment path, and does not undo already merged work. Provider reviews/checks/branch protections are distinct from native approval. Unknown effect outcomes stay held until exact readback; do not fabricate approvals or provider acknowledgements.

## Lanes

A Lane is a local, foreground interactive workspace outside the Change/Slice lifecycle. Lane start requires an initialized project and local Target branch; if the invocation tree is dirty it asks and leaves that work untouched. Continue starts another interactive session in the existing worktree; it does not claim automatic transcript resume. Implement and verify small chunks, review them with the user, then commit only after acceptance. Lane agents do not create Changes or run AFK Work by default. Lane close is explicit, run from the owning project outside the Lane worktree, squash-merges to the captured Target using the normal Git editor, removes the managed worktree and retains the Lane branch. It does not push or open a PR. `lane list` retains closed metadata so IDs are not reused.

## Project context and decisions

See [docs/CONTEXT.md](docs/CONTEXT.md) for the current workflow vocabulary and [docs/adr/README.md](docs/adr/README.md) for accepted architectural decisions and their exact historical relationships. ADR acceptance records an approved decision, not proof of implementation or runtime verification. Workflow and command behavior is described by the current source and native help; ADRs do not override that runtime contract.
