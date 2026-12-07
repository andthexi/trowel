import { createRepoGit } from '../utils/git-ops.ts'
import { parseCreateChangeInput } from '../work/start-change-out'
import { materialiseRepoChange, type CreatedChange, type RepoCreationRuntime } from './change-creation'

export async function runChangeCreate(rt: RepoCreationRuntime, raw: string): Promise<void> {
	printCreatedChange(rt, await materialiseRepoChange(rt, parseCreateChangeInput(raw)))
}

export async function changeCreate(raw: string): Promise<void> {
	try {
		const spec = parseCreateChangeInput(raw)
		const { loadCommandBase } = await import('./runtime')
		const { getStorage } = await import('../storages/registry.ts')
		const base = await loadCommandBase('change create')
		const store = await getStorage(base.config.storage, base.projectRoot, base.projectRoot, true)
		try {
			await runChangeCreate(
				{
					projectRoot: base.projectRoot,
					git: createRepoGit(base.projectRoot),
					store,
					stdout: (s) => process.stdout.write(s),
				},
				JSON.stringify(spec),
			)
		} finally {
			await store.close()
		}
	} catch (error) {
		process.stderr.write(`trowel change create: ${(error as Error).message}\n`)
		process.exit(1)
	}
}

function printCreatedChange(rt: Pick<RepoCreationRuntime, 'stdout'>, created: CreatedChange): void {
	rt.stdout(`\nCreated Change ${created.changeId}\n`)
	rt.stdout(`Change branch: ${created.changeBranch} (you are now on it)\n`)
	if (created.realIds.length > 0) rt.stdout('Slices:\n')
	for (const [i, slice] of created.spec.slices.entries()) rt.stdout(`  - ${created.realIds[i]} ${slice.title}\n`)
	rt.stdout(
		'\nReview `git status` for uncommitted user work. Workflow data belongs to the selected Equipped Repo. Commit source at your discretion.\n',
	)
	rt.stdout(`\nNext: trowel change work ${created.changeId}\n`)
}
