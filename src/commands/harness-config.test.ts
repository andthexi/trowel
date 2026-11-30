import { mkdtemp, mkdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import { spawnHarness, waitForChildExit } from '../harnesses/process.ts'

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

vi.mock('../config', async (importOriginal) => ({ ...await importOriginal<typeof import('../config')>(), loadConfig: mocks.loadConfig }))
vi.mock('../harnesses/registry.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../harnesses/registry.ts')>(), getConfiguredHarness: mocks.getConfiguredHarness }))
vi.mock('../prompts/load.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../prompts/load.ts')>(), loadPrompt: mocks.loadPrompt }))
vi.mock('../storages/workflow-storage.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../storages/workflow-storage.ts')>(), workflowStorage: mocks.getStorage }))
vi.mock('../utils/git-ops.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../utils/git-ops.ts')>(), createRepoGit: mocks.createRepoGit }))
vi.mock('../utils/gh-ops.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../utils/gh-ops.ts')>(), createGh: mocks.createGh }))
vi.mock('../utils/shell.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../utils/shell.ts')>(), tryExec: mocks.tryExec }))
vi.mock('../work/worktrees.ts', async (importOriginal) => ({
	...await importOriginal<typeof import('../work/worktrees.ts')>(),
	ensureTrowelDir: mocks.ensureTrowelDir,
	copyWorktreeEntries: mocks.copyWorktreeEntries,
}))
vi.mock('../work/turn.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../work/turn.ts')>(), spawnTurn: mocks.spawnTurn }))
vi.mock('../work/entity-loop.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../work/entity-loop.ts')>(), runEntityLoop: mocks.runEntityLoop }))
vi.mock('../work/project-loop.ts', async (importOriginal) => ({ ...await importOriginal<typeof import('../work/project-loop.ts')>(), runProjectLoop: mocks.runProjectLoop }))
vi.mock('@inquirer/prompts', () => ({ confirm: vi.fn(async () => true) }))

const config = (await import('../config')).parseConfigJson(JSON.stringify({
	storage: { type: 'json', path: 'state.json' }, harness: { type: 'hermes', profile: 'work profile' },
	work: { audit: { slice: false, change: true } },
}), 'Harness fixture config')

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
		readCommit: vi.fn(async () => ({ sha: 'a'.repeat(40), tree: 'b'.repeat(40), parents: [] })),
		readRefInventory: vi.fn(async () => []),
		assertWorkspaceOwnership: vi.fn(async () => {}),
	}
	mocks.loadConfig.mockResolvedValue({ config, projectRoot, loaded: [] })
	mocks.createRepoGit.mockReturnValue(git)
	mocks.createGh.mockReturnValue({})
	mocks.getStorage.mockReturnValue({})
	mocks.loadPrompt.mockResolvedValue('role prompt')
	mocks.tryExec.mockResolvedValue({ ok: false, stdout: '', stderr: '' })
	mocks.ensureTrowelDir.mockResolvedValue(undefined)
	mocks.copyWorktreeEntries.mockResolvedValue(undefined)
	mocks.runEntityLoop.mockImplementation(async (_entity, deps) => deps.spawnTurn({
		role: 'implement', change: { id: '1', title: 'Change', body: 'body' }, branch: 'feature', turnIn: { change: { id: '1', title: 'Change', body: 'body' } },
	}))
	mocks.runProjectLoop.mockImplementation(async (deps) => deps.spawnTurn('1', {
		role: 'implement', change: { id: '1', title: 'Change', body: 'body' }, branch: 'feature', turnIn: { change: { id: '1', title: 'Change', body: 'body' } },
	}))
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
		expect(boundHarness.spawnInteractive).toHaveBeenCalledWith({ systemPrompt: 'grill prompt', cwd: projectRoot, initialPrompt: 'request' })

		boundHarness.spawnInteractive.mockResolvedValueOnce({ child: null, waitForExit: Promise.resolve(17) })
		await expect(runtime.runInteractive({ promptText: 'grill prompt', cwd: projectRoot })).rejects.toThrow(/hermes exited with code 17/)
	})

	test('Lane start and continue use the configured binding without passing model/profile options', async () => {
		boundHarness.spawnInteractive.mockImplementation(async () => {
			const child = spawnHarness(process.execPath, ['-e', ''], { cwd: projectRoot, stdio: ['pipe', 'pipe', 'pipe'] })
			child.stdout?.resume(); child.stderr?.resume(); child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		})
		const { laneStart, laneContinue } = await import('./lane/index.ts')
		await laneStart('Configured Hermes lane')
		await laneContinue('1')
		expect(mocks.getConfiguredHarness).toHaveBeenCalledWith({ harness: config.harness })
		expect(boundHarness.spawnInteractive).toHaveBeenNthCalledWith(1, {
			systemPrompt: expect.stringContaining('role prompt'), cwd: expect.stringContaining(path.join('.trowel', 'worktrees', 'lanes', '1')), initialPrompt: 'Configured Hermes lane',
		})
		expect(boundHarness.spawnInteractive).toHaveBeenNthCalledWith(2, {
			systemPrompt: expect.stringContaining('role prompt'), cwd: expect.stringContaining(path.join('.trowel', 'worktrees', 'lanes', '1')), initialPrompt: undefined,
		})
	})

	test.each(['scoped', 'project'] as const)('AFK %s work routes Turns through the configured print surface', async (scope) => {
		const { buildLoopWiring } = await import('./_loop-wiring.ts')
		const wiring = await buildLoopWiring()
		expect(mocks.getConfiguredHarness).toHaveBeenCalledWith(config)
		if (scope === 'scoped') {
			await wiring.runEntityLoopFor({ kind: 'change', id: '1', changeBranch: 'feature', targetBranch: 'main', title: 'Change' })
		} else {
			await wiring.runProjectLoop()
		}
		expect(boundHarness.spawnPrint).toHaveBeenCalledWith({
			prompt: 'role prompt', cwd: expect.stringContaining('agent-worktree'), logStream: expect.any(Object),
		})
	})

	test('buildStorage binds the resolved JSON store to the owning project', async () => {
		const { buildStorage } = await import('./runtime.ts')
		const selectedConfig = config
		const gh = { marker: 'gh-ops' }
		const base = { config: selectedConfig, projectRoot, git, gh }

		buildStorage(base as unknown as Parameters<typeof buildStorage>[0])

		expect(mocks.getStorage).toHaveBeenCalledWith(config.storage, projectRoot, git)
	})

	test('status constructs storage from config.storage with read-only dependencies', async () => {
		const { statusChange } = await import('./status/index.ts')
		const statusConfig = config
		mocks.loadConfig.mockResolvedValue({ config: statusConfig, projectRoot, loaded: [] })
		mocks.getStorage.mockReturnValue({ findChange: vi.fn(async () => null) })
		const exit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never)
		const stderr = vi.spyOn(process.stderr, 'write').mockReturnValue(true)
		try {
			await statusChange('missing')
			expect(mocks.getStorage).toHaveBeenCalledWith(config.storage, projectRoot, expect.any(Object))
			expect(exit).toHaveBeenCalledWith(1)
			expect(stderr.mock.calls.map(([text]) => text).join('')).toMatch(/Change 'missing' not found/)
		} finally {
			vi.restoreAllMocks()
		}
	})
})
