import { loadConfig, resolveHarnessForOperation } from '../config/index.ts'
import { getConfiguredHarness } from '../harnesses/registry.ts'
import { loadPrompt } from '../prompts/load.ts'
import { grillSchema } from '../storages/models.ts'
import { getStorage } from '../storages/registry.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withInvocationClaim } from '../work/ownership.ts'
import { materialiseRepoChange, type RepoCreationRuntime } from './change-creation'
import { resolveRepoGrill, type RepoGrillRuntime } from './grill-repo.ts'
import { exitOnCommandError } from './runtime.ts'

export async function runChangeStart(rt: RepoGrillRuntime & RepoCreationRuntime): Promise<void> {
	const result = await resolveRepoGrill(rt)
	let changeId: string | null = null
	if (result.spec.outcome === 'create-change') {
		const created = await materialiseRepoChange(rt, result.spec, result.request.id)
		changeId = created.changeId
		rt.stdout(`Created Change ${changeId}\nChange branch: ${created.changeBranch}\n`)
	} else if (result.spec.outcome === 'existing-change')
		rt.stdout(`Existing Change ${result.spec.changeId}: ${result.spec.reason}\nNo new Change created.\n`)
	else rt.stdout(`No Change created. ${result.spec.reason}\n`)
	await withInvocationClaim(rt.store, async () => {
		const current = (await rt.store.read(grillSchema, result.request.id))!
		await rt.store.transitionGrill(
			current,
			{
				...current,
				resumeDisposition: 'accepted',
				materializedChangeId: changeId,
				updatedAt: new Date().toISOString(),
			},
			{ kind: 'outcome-accepted', changeId },
		)
	})
}

export async function changeStart(opts: { request?: string }): Promise<void> {
	await exitOnCommandError('change start', async () => {
		const { config, projectRoot } = await loadConfig()
		const harness = getConfiguredHarness({ harness: resolveHarnessForOperation(config, 'changeStart') }),
			store = await getStorage(config.storage, projectRoot, projectRoot, true)
		const { confirm } = await import('@inquirer/prompts')
		try {
			await runChangeStart({
				projectRoot,
				store,
				git: createRepoGit(projectRoot),
				initialPrompt: opts.request,
				changeStartPromptText: await loadPrompt('start-change'),
				stdout: (s) => {
					process.stdout.write(s)
				},
				confirm: (message) => confirm({ message, default: false }),
				preflight: async () => {
					if (!(await harness.detectVersion()).installed) throw new Error(`${harness.name} CLI not found`)
				},
				launch: ({ cwd, promptText, initialPrompt }) =>
					harness.spawnInteractive({ cwd, systemPrompt: promptText, initialPrompt }),
			})
		} finally {
			await store.close()
		}
	})
}
