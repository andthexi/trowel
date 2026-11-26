import { mkdtemp, mkdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

const mocks = vi.hoisted(() => ({
	loadConfig: vi.fn(),
	createRepoGit: vi.fn(),
	createGh: vi.fn(),
	getStorage: vi.fn(),
	getConfiguredHarness: vi.fn(),
	loadPrompt: vi.fn(),
	tryExec: vi.fn(),
	ensureTrowelDir: vi.fn(),
	copyWorktreeEntries: vi.fn(),
	runEntityLoop: vi.fn(),
	runProjectLoop: vi.fn(),
	spawnTurn: vi.fn(),
}))

vi.mock('../config', async (importOriginal) => ({
	...(await importOriginal<typeof import('../config')>()),
	loadConfig: mocks.loadConfig,
}))
vi.mock('../harnesses/registry.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../harnesses/registry.ts')>()),
	getConfiguredHarness: mocks.getConfiguredHarness,
}))
vi.mock('../prompts/load.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../prompts/load.ts')>()),
	loadPrompt: mocks.loadPrompt,
}))
vi.mock('../storages/registry.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../storages/registry.ts')>()),
	getStorage: mocks.getStorage,
}))
vi.mock('../utils/git-ops.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../utils/git-ops.ts')>()),
	createRepoGit: mocks.createRepoGit,
}))
vi.mock('../utils/gh-ops.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../utils/gh-ops.ts')>()),
	createGh: mocks.createGh,
}))
vi.mock('../utils/shell.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../utils/shell.ts')>()),
	tryExec: mocks.tryExec,
}))
vi.mock('../work/worktrees.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../work/worktrees.ts')>()),
	ensureTrowelDir: mocks.ensureTrowelDir,
	copyWorktreeEntries: mocks.copyWorktreeEntries,
}))
vi.mock('../work/turn.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../work/turn.ts')>()),
	spawnTurn: mocks.spawnTurn,
}))
vi.mock('../work/entity-loop.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../work/entity-loop.ts')>()),
	runEntityLoop: mocks.runEntityLoop,
}))
vi.mock('../work/project-loop.ts', async (importOriginal) => ({
	...(await importOriginal<typeof import('../work/project-loop.ts')>()),
	runProjectLoop: mocks.runProjectLoop,
}))
vi.mock('@inquirer/prompts', () => ({ confirm: vi.fn(async () => true) }))

type HarnessConfig = {
	type: string
	claude: { model: string | null }
	codex: { model: string | null }
	pi: { model: string | null }
	hermes: { model: string | null; profile: string | null }
}

const config = {
	storage: 'file',
	harness: {
		type: 'hermes',
		claude: { model: null },
		codex: { model: null },
		pi: { model: null },
		hermes: { model: null, profile: 'work profile' },
	} satisfies HarnessConfig,
	docs: { changesDir: 'changes' },
	labels: { readyForAgent: 'ready-for-agent', needsRevision: 'needs-revision', change: 'change' },
	abort: { comment: 'Closed via trowel', deleteBranch: 'prompt' },
	ship: { pr: true, mergeMethod: 'merge', deleteBranch: 'prompt', mergeabilityPollSeconds: 30 },
	turn: { copyToWorktree: [], maxConcurrent: 3 },
	work: {
		audit: false,
		perSliceBranches: true,
		worktreeCleanupAge: '24h',
		mergeNoVerify: false,
		loopPollSeconds: 30,
	},
}

let projectRoot: string
let branches: Set<string>
let worktrees: Array<{ path: string; branch: string | null; head: string }>
let git: Record<string, (...args: any[]) => Promise<any>>
let boundHarness: {
	name: string
	detectVersion: ReturnType<typeof vi.fn>
	spawnInteractive: ReturnType<typeof vi.fn>
	spawnPrint: ReturnType<typeof vi.fn>
}

beforeEach(async () => {
	projectRoot = await mkdtemp(path.join(tmpdir(), 'trowel-harness-config-'))
	await mkdir(path.join(projectRoot, '.git'))
	branches = new Set(['main'])
	worktrees = [{ path: projectRoot, branch: 'main', head: 'head' }]
	git = {
		currentBranch: vi.fn(async () => 'main'),
		isWorkingTreeClean: vi.fn(async () => true),
		statusShort: vi.fn(async () => ''),
		localBranchExists: vi.fn(async (branch: string) => branches.has(branch)),
		worktreeAddNewBranch: vi.fn(async (worktreePath: string, branch: string) => {
			branches.add(branch)
			worktrees.push({ path: worktreePath, branch, head: 'head' })
			await mkdir(worktreePath, { recursive: true })
		}),
		worktreeList: vi.fn(async () => worktrees),
	}
	mocks.loadConfig.mockResolvedValue({ config, projectRoot, loaded: [] })
	mocks.createRepoGit.mockReturnValue(git)
	mocks.createGh.mockReturnValue({})
	mocks.getStorage.mockReturnValue({})
	mocks.loadPrompt.mockResolvedValue('role prompt')
	mocks.tryExec.mockResolvedValue({ ok: false, stdout: '', stderr: '' })
	mocks.ensureTrowelDir.mockResolvedValue(undefined)
	mocks.copyWorktreeEntries.mockResolvedValue(undefined)
	mocks.runEntityLoop.mockImplementation(async (_entity, deps) =>
		deps.spawnTurn({
			role: 'implement',
			change: { id: '1', title: 'Change', body: 'body' },
			branch: 'feature',
			turnIn: { change: { id: '1', title: 'Change', body: 'body' } },
		}),
	)
	mocks.runProjectLoop.mockImplementation(async (deps) =>
		deps.spawnTurn('1', {
			role: 'implement',
			change: { id: '1', title: 'Change', body: 'body' },
			branch: 'feature',
			turnIn: { change: { id: '1', title: 'Change', body: 'body' } },
		}),
	)
	mocks.spawnTurn.mockImplementation(async (args, deps) => {
		const worktreePath = path.join(projectRoot, 'agent-worktree')
		await mkdir(path.join(worktreePath, '.trowel'), { recursive: true })
		return deps.runAgent({
			worktree: { changeId: '1', worktreePath },
			logPath: path.join(projectRoot, '.trowel', 'logs', '1', 'change-1-implement.log'),
			role: args.role,
			branch: args.branch,
		})
	})
	boundHarness = {
		name: 'hermes',
		detectVersion: vi.fn(async () => ({ installed: true, version: '1' })),
		spawnInteractive: vi.fn(async () => ({ child: null, waitForExit: Promise.resolve(0) })),
		spawnPrint: vi.fn(async () => ({ child: null, waitForExit: Promise.resolve(17) })),
	}
	mocks.getConfiguredHarness.mockReturnValue(boundHarness)
})

afterEach(async () => {
	await rm(projectRoot, { recursive: true, force: true })
	vi.clearAllMocks()
})

describe('configured harness command boundaries', () => {
	test('Grill uses the bound current harness, passes runtime-only inputs, and propagates a nonzero exit', async () => {
		const { buildGrillCommandRuntime } = await import('./runtime.ts')
		const runtime = await buildGrillCommandRuntime('change start', 'start-change', 'start-change-out.json')
		expect(mocks.getConfiguredHarness).toHaveBeenCalledWith(config)
		await runtime.runInteractive({ promptText: 'grill prompt', cwd: projectRoot, initialPrompt: 'request' })
		expect(boundHarness.spawnInteractive).toHaveBeenCalledWith({
			systemPrompt: 'grill prompt',
			cwd: projectRoot,
			initialPrompt: 'request',
		})

		boundHarness.spawnInteractive.mockResolvedValueOnce({ child: null, waitForExit: Promise.resolve(17) })
		await expect(runtime.runInteractive({ promptText: 'grill prompt', cwd: projectRoot })).rejects.toThrow(
			/hermes exited with code 17/,
		)
	})

	test('Lane start and continue use the configured binding without passing model/profile options', async () => {
		const { laneStart, laneContinue } = await import('./lane/index.ts')
		await laneStart('Configured Hermes lane')
		await laneContinue('1')
		expect(mocks.getConfiguredHarness).toHaveBeenCalledWith(config)
		expect(boundHarness.spawnInteractive).toHaveBeenNthCalledWith(1, {
			systemPrompt: 'role prompt',
			cwd: expect.stringContaining(path.join('.trowel', 'worktrees', 'lanes', '1')),
			initialPrompt: 'Configured Hermes lane',
		})
		expect(boundHarness.spawnInteractive).toHaveBeenNthCalledWith(2, {
			systemPrompt: 'role prompt',
			cwd: expect.stringContaining(path.join('.trowel', 'worktrees', 'lanes', '1')),
		})
	})

	test.each(['scoped', 'project'] as const)(
		'AFK %s work routes Turns through the configured print surface',
		async (scope) => {
			const { buildLoopWiring } = await import('./_loop-wiring.ts')
			const wiring = await buildLoopWiring()
			expect(mocks.getConfiguredHarness).toHaveBeenCalledWith(config)
			if (scope === 'scoped') {
				await wiring.runEntityLoopFor({
					kind: 'change',
					id: '1',
					changeBranch: 'feature',
					targetBranch: 'main',
					title: 'Change',
				})
			} else {
				await wiring.runProjectLoop()
			}
			expect(boundHarness.spawnPrint).toHaveBeenCalledWith({
				prompt: 'role prompt',
				cwd: expect.stringContaining('agent-worktree'),
				logStream: expect.any(Object),
			})
		},
	)

	test.each(['file', 'issue'] as const)(
		'buildStorage selects %s from resolved config and passes its dependencies',
		async (storageKind) => {
			const { buildStorage } = await import('./runtime.ts')
			const selectedConfig = { ...config, storage: storageKind }
			const gh = { marker: 'gh-ops' }
			const base = { config: selectedConfig, projectRoot, git, gh }

			buildStorage(base as unknown as Parameters<typeof buildStorage>[0])

			expect(mocks.getStorage).toHaveBeenCalledWith(storageKind, {
				gh,
				git,
				changesDir: path.resolve(projectRoot, config.docs.changesDir),
				labels: config.labels,
			})
		},
	)

	test('status constructs storage from config.storage with read-only dependencies', async () => {
		const { statusChange } = await import('./status/index.ts')
		const statusConfig = { ...config, storage: 'issue' }
		mocks.loadConfig.mockResolvedValue({ config: statusConfig, projectRoot, loaded: [] })
		mocks.getStorage.mockReturnValue({ findChange: vi.fn(async () => null) })
		const exit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never)
		const stderr = vi.spyOn(process.stderr, 'write').mockReturnValue(true)
		try {
			await statusChange('missing')
			expect(mocks.getStorage).toHaveBeenCalledWith(
				'issue',
				expect.objectContaining({
					gh: expect.any(Object),
					git: expect.any(Object),
					changesDir: path.resolve(projectRoot, config.docs.changesDir),
					labels: config.labels,
				}),
			)
			expect(exit).toHaveBeenCalledWith(1)
			expect(stderr.mock.calls.map(([text]) => text).join('')).toMatch(/Change 'missing' not found/)
		} finally {
			vi.restoreAllMocks()
		}
	})
})
