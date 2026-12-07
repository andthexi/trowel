import { resolveHarnessForOperation } from '../../config'
import { getConfiguredHarness } from '../../harnesses/registry.ts'
import { loadPrompt } from '../../prompts/load.ts'
import { laneSchema } from '../../storages/models.ts'
import { getStorage } from '../../storages/registry.ts'
import { createRepoGit } from '../../utils/git-ops.ts'
import {
	startRepoLane,
	parseRepoLaneTitle,
	continueRepoLane,
	closeRepoLane,
	type RepoLaneRuntime,
} from '../../work/lanes.ts'
import { copyWorktreeEntries } from '../../work/worktrees.ts'
import { exitOnCommandError, loadCommandBase } from '../runtime.ts'

export async function laneStart(title: string): Promise<void> {
	await exitOnCommandError('lane start', () => {
		const value = parseRepoLaneTitle(title)
		return withRepoLaneRuntime('lane start', async (rt) => {
			await startRepoLane(rt, value)
		})
	})
}

export async function laneContinue(id: string): Promise<void> {
	await exitOnCommandError('lane continue', () =>
		withRepoLaneRuntime('lane continue', async (rt) => {
			await continueRepoLane(rt, id)
		}),
	)
}

export async function laneClose(id: string): Promise<void> {
	await exitOnCommandError('lane close', () =>
		withRepoLaneRuntime('lane close', async (rt) => {
			await closeRepoLane(rt, id)
		}),
	)
}

export async function laneList(): Promise<void> {
	await exitOnCommandError('lane list', () => withRepoLaneRuntime('lane list', runRepoLaneList))
}

export async function runRepoLaneList(rt: Pick<RepoLaneRuntime, 'store' | 'stdout'>): Promise<void> {
	const lanes = await rt.store.list(laneSchema)
	for (const lane of lanes) {
		const state = lane.closedAt
			? 'closed'
			: lane.metadata.state !== 'ready' ||
				  lane.metadata.outputFailed ||
				  lane.metadata.writerState === 'unknown' ||
				  lane.metadata.writerState === 'running'
				? 'held'
				: 'open'
		rt.stdout(`${lane.id}\t${state}\t${lane.title}\t${lane.branch}\t${lane.targetBranch}\n`)
	}
	if (!lanes.length) rt.stdout('No Lanes found.\n')
}

async function withRepoLaneRuntime(command: string, fn: (rt: RepoLaneRuntime) => Promise<void>): Promise<void> {
	const base = await loadCommandBase(command),
		store = await getStorage(base.config.storage, base.projectRoot, base.projectRoot, command === 'lane start')
	const { confirm } = await import('@inquirer/prompts')
	const harness = getConfiguredHarness({ harness: resolveHarnessForOperation(base.config, 'lane') })
	try {
		await fn({
			store,
			projectRoot: base.projectRoot,
			invocationCwd: process.cwd(),
			git: createRepoGit(base.projectRoot),
			cwdGit: createRepoGit(process.cwd()),
			stdout: (s) => {
				process.stdout.write(s)
			},
			promptText: await loadPrompt('lane'),
			confirm: async (message) => {
				if (!process.stdin.isTTY || !process.stdout.isTTY)
					throw new Error('Lane confirmation/commit editor requires an interactive terminal.')
				return confirm({ message, default: false })
			},
			launch: async ({ cwd, promptText, initialPrompt }) => {
				if (!(await harness.detectVersion()).installed) throw new Error(`${harness.name} CLI not found`)
				return harness.spawnInteractive({ cwd, systemPrompt: promptText, initialPrompt })
			},
			copyToWorktree: (worktree) =>
				copyWorktreeEntries(base.projectRoot, worktree, base.config.turn.copyToWorktree, (s) =>
					process.stdout.write(s),
				),
		})
	} finally {
		await store.close()
	}
}
