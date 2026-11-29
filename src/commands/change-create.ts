import { changeCreationState, materialiseChange, stashIfDirty, type ChangeCreationRuntime, type CreatedChange } from './change-creation'
import { parseCreateChangeInput } from '../work/start-change-out'

export async function runChangeCreate(rt: ChangeCreationRuntime, raw: string): Promise<void> {
	await createChangeFromSpec(rt, parseCreateChangeInput(raw))
}

export async function changeCreate(raw: string): Promise<void> {
	try {
		const spec = parseCreateChangeInput(raw)
		const { buildStorage, loadCommandBase } = await import('./runtime')
		const base = await loadCommandBase('change create')
		await createChangeFromSpec({
			projectRoot: base.projectRoot,
			git: base.git,
			storage: buildStorage(base),
			stdout: (s) => process.stdout.write(s),
		}, spec)
	} catch (error) {
		process.stderr.write(`trowel change create: ${(error as Error).message}\n`)
		process.exit(1)
	}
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

function printCreatedChange(rt: ChangeCreationRuntime, created: CreatedChange): void {
	rt.stdout(`\nCreated Change ${created.changeId}\n`)
	rt.stdout(`Change branch: ${created.changeBranch} (you are now on it)\n`)
	if (created.realIds.length > 0) rt.stdout('Slices:\n')
	for (const [i, slice] of created.spec.slices.entries()) rt.stdout(`  - ${created.realIds[i]} ${slice.title}\n`)
	rt.stdout('\nReview `git status` for uncommitted files, including file-storage artifacts. Commit at your discretion.\n')
	rt.stdout(`\nNext: trowel change work ${created.changeId}\n`)
}
