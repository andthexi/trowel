/** Historical injected creation contracts retained only for regression coverage.
 * Not imported by production command modules; S10 removes obsolete seams. */
import {
	changeCreationState,
	stashIfDirty,
	type ChangeCreationRuntime,
	type ChangeCreationState,
	type CreatedChange,
} from './change-creation.ts'
import { resolveGrillSpec, type GrillSpecResult } from './grill-flow.ts'
import type { ChangeMetadataPatch, Storage } from '../storages/types.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { withMutationLock } from '../utils/mutation-lock.ts'
import { slug as slugify } from '../utils/slug.ts'
import { parseCreateChangeInput, parseStartChangeOut, type CreateChangeStartOut, type StartChangeOut } from '../work/start-change-out.ts'

export type ChangeStartRuntime = {
	projectRoot: string
	storage: Storage
	git: GitOps
	changeStartPromptText: string
	runInteractive: (opts: { promptText: string; cwd: string; initialPrompt?: string }) => Promise<void>
	initialPrompt?: string
	readStartChangeOut: () => Promise<string | null>
	preflight: () => Promise<void>
	stdout: (s: string) => void
	confirm: (msg: string) => Promise<boolean>
}

type ChangeStartSpec = CreateChangeStartOut
type ChangeStartGrillResult = GrillSpecResult<StartChangeOut>
type CreatedChangeStart = CreatedChange

export async function materialiseChange(
	rt: ChangeCreationRuntime,
	result: ChangeCreationState,
	spec: CreateChangeStartOut,
): Promise<CreatedChange> {
	return withMutationLock(rt.projectRoot, async () => {
		const created = await rt.storage.createChange(spec.change)
		const changeId = created.id
		const changeBranch = changeBranchName(changeId, created.title)
		const progress: CreatedChange = { changeId, changeBranch, realIds: [], spec }
		try {
			await rt.git.createRemoteBranch(changeBranch, result.targetBranch)
			await updateChangeMetadataOrThrow(rt, changeId, { targetBranch: result.targetBranch, changeBranch })
			result.markMaterialised()
			await rt.git.fetch(changeBranch)
			await rt.git.checkout(changeBranch)
			if (result.stashed) await rt.git.stashPop()
			await createChangeStartSlices(rt, changeId, spec, progress.realIds)
			await updateChangeStartSliceLinks(rt, changeId, spec, progress.realIds)
			return progress
		} catch (e) {
			printPartialCreation(rt, progress)
			throw e
		}
	})
}

function printPartialCreation(rt: ChangeCreationRuntime, created: CreatedChange): void {
	rt.stdout(`\nPartial creation: Change ${created.changeId}; intended Change branch: ${created.changeBranch} (may not exist yet).\n`)
	rt.stdout(`Created Slice ids: ${created.realIds.join(', ') || '(none confirmed)'}. Links/readiness may be incomplete.\n`)
	rt.stdout(
		'Inspect storage, `git status`, and `git stash list` before further action. No automatic rollback or retry; another creation invocation creates a new Change.\n',
	)
}

function changeBranchName(changeId: string, title: string): string {
	return `change-${changeId}-${slugify(title)}`
}

async function updateChangeMetadataOrThrow(rt: ChangeCreationRuntime, changeId: string, patch: ChangeMetadataPatch): Promise<void> {
	try {
		await rt.storage.updateChangeMetadata(changeId, patch)
	} catch (e) {
		throw new Error(`failed to update Change metadata for ${changeId}: ${(e as Error).message}`)
	}
}

async function createChangeStartSlices(
	rt: ChangeCreationRuntime,
	changeId: string,
	spec: CreateChangeStartOut,
	realIds: string[],
): Promise<void> {
	for (const slice of spec.slices) {
		const created = await rt.storage.createSlice(changeId, { title: slice.title, body: slice.body })
		realIds.push(created.id)
	}
}

async function updateChangeStartSliceLinks(
	rt: ChangeCreationRuntime,
	changeId: string,
	spec: CreateChangeStartOut,
	realIds: string[],
): Promise<void> {
	for (const [i, slice] of spec.slices.entries()) {
		const sliceId = realIds[i]!
		await rt.storage.setSliceBlockers(
			changeId,
			sliceId,
			slice.blockedBy.map((idx) => realIds[idx]!),
		)
		await rt.storage.setSliceReadyForAgent(changeId, sliceId, slice.readyForAgent)
	}
}

export async function runChangeStart(rt: ChangeStartRuntime): Promise<void> {
	const result = await resolveChangeStartSpec(rt)
	try {
		await handleChangeStartOutcome(rt, result)
		await result.clearOut()
	} catch (e) {
		await result.recover()
		throw e
	}
}

function resolveChangeStartSpec(rt: ChangeStartRuntime): Promise<ChangeStartGrillResult> {
	return resolveGrillSpec({
		projectRoot: rt.projectRoot,
		git: rt.git,
		readOut: rt.readStartChangeOut,
		preflight: rt.preflight,
		stdout: rt.stdout,
		confirm: rt.confirm,
		parseOut: parseStartChangeOut,
		printResumePreview: (spec) => printResumePreview(rt, spec),
		runInteractive: () =>
			rt.runInteractive({ promptText: rt.changeStartPromptText, cwd: rt.projectRoot, initialPrompt: rt.initialPrompt }),
		missingOutMessage:
			'Change not created. Working tree has grill changes; review with `git status`, then `git checkout .` to discard or stash/commit to keep.\n',
		missingOutError: 'start-change-out.json missing — grill aborted',
		resumePrompt: 'Continue with the spec above? (no → discard and start a fresh grill)',
		invalidPrompt: 'Discard the invalid file and start a fresh grill? (no → abort)',
		outFileName: 'start-change-out.json',
	})
}

async function handleChangeStartOutcome(rt: ChangeStartRuntime, result: ChangeStartGrillResult): Promise<void> {
	if (result.spec.outcome === 'create-change') {
		const created = await materialiseChange(rt, result, result.spec)
		printCreatedChangeStart(rt, created)
		return
	}
	if (result.spec.outcome === 'existing-change') {
		await printExistingChangeStart(rt, result.spec.changeId, result.spec.reason)
		return
	}
	printNoChangeStart(rt, result.spec.reason)
}

function printCreatedChangeStart(rt: ChangeStartRuntime, created: CreatedChangeStart): void {
	rt.stdout(`\nCreated Change ${created.changeId}\n`)
	rt.stdout(`Change branch: ${created.changeBranch} (you are now on it)\n`)
	printCreatedChangeStartSlices(rt, created)
	rt.stdout(
		'\nReview `git status` for uncommitted files (CONTEXT/ADR edits from the grill, and on file storage, the Change/slice artifacts). Commit at your discretion.\n',
	)
	rt.stdout(`\nNext: trowel change work ${created.changeId}\n`)
}

async function printExistingChangeStart(rt: ChangeStartRuntime, changeId: string, reason: string): Promise<void> {
	const change = await rt.storage.findChange(changeId)
	if (!change) throw new Error(`start-change-out.json referenced missing Change '${changeId}'`)
	rt.stdout(`\nExisting Change ${changeId} appears to cover this:\n`)
	rt.stdout(`  ${change.title}\n`)
	if (reason.trim()) rt.stdout(`\nReason: ${reason}\n`)
	rt.stdout('\nNo new Change created.\n')
	rt.stdout(`Inspect it with: trowel change status ${changeId}\n`)
}

function printNoChangeStart(rt: ChangeStartRuntime, reason: string): void {
	rt.stdout('\nNo Change created.\n')
	if (reason.trim()) rt.stdout(`Reason: ${reason}\n`)
}

function printCreatedChangeStartSlices(rt: ChangeStartRuntime, created: CreatedChangeStart): void {
	if (created.realIds.length === 0) return
	rt.stdout('Slices:\n')
	for (const [i, slice] of created.spec.slices.entries()) rt.stdout(`  - ${created.realIds[i]} ${slice.title}\n`)
}

function printResumePreview(rt: ChangeStartRuntime, spec: ReturnType<typeof parseStartChangeOut>): void {
	rt.stdout('\nFound existing .trowel/start-change-out.json from a prior run:\n')
	if (spec.outcome === 'create-change') {
		rt.stdout(`\n# ${spec.change.title}\n\n${spec.change.body}\n`)
		printResumeSlices(rt, spec.slices)
	} else if (spec.outcome === 'existing-change') {
		rt.stdout(`\nExisting Change: ${spec.changeId}\nReason: ${spec.reason}\n`)
	} else {
		rt.stdout(`\nNo Change: ${spec.reason}\n`)
	}
	rt.stdout('\n')
}

function printResumeSlices(rt: ChangeStartRuntime, slices: ChangeStartSpec['slices']): void {
	if (slices.length === 0) return
	rt.stdout('\nSlices:\n')
	for (const [i, slice] of slices.entries()) rt.stdout(resumeSliceLine(i, slice))
}

function resumeSliceLine(i: number, slice: ChangeStartSpec['slices'][number]): string {
	const ready = slice.readyForAgent ? 'AFK' : 'HITL'
	return `  ${i}. ${slice.title}  (${ready}${blockedBySuffix(slice)})\n`
}

function blockedBySuffix(slice: ChangeStartSpec['slices'][number]): string {
	return slice.blockedBy.length > 0 ? ` blocked by [${slice.blockedBy.join(', ')}]` : ''
}

export async function runChangeCreate(rt: ChangeCreationRuntime, raw: string): Promise<void> {
	await createChangeFromSpec(rt, parseCreateChangeInput(raw))
}

async function createChangeFromSpec(rt: ChangeCreationRuntime, spec: ReturnType<typeof parseCreateChangeInput>): Promise<void> {
	const targetBranch = await rt.git.currentBranch()
	const result = changeCreationState(rt.git, targetBranch, await stashIfDirty(rt.git))
	try {
		printCreatedChange(rt, await materialiseChange(rt, result, spec))
	} catch (e) {
		await result.recover()
		throw e
	}
}

function printCreatedChange(rt: Pick<ChangeCreationRuntime, 'stdout'>, created: CreatedChange): void {
	rt.stdout(`\nCreated Change ${created.changeId}\n`)
	rt.stdout(`Change branch: ${created.changeBranch} (you are now on it)\n`)
	if (created.realIds.length > 0) rt.stdout('Slices:\n')
	for (const [i, slice] of created.spec.slices.entries()) rt.stdout(`  - ${created.realIds[i]} ${slice.title}\n`)
	rt.stdout(
		'\nReview `git status` for uncommitted user work. Workflow data belongs to the selected Equipped Repo. Commit source at your discretion.\n',
	)
	rt.stdout(`\nNext: trowel change work ${created.changeId}\n`)
}
