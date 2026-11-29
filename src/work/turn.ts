import { createHash } from 'node:crypto'
import type { BigIntStats } from 'node:fs'
import { lstat, mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { runOwnedExecution, type ExecutionContinuation, type ExecutionLaunchSelection, type OutputChannel, type OwnedExecutionArgs, type OwnedExecutionResult, executionWorkspaceBindingsEqual, resolveExecutionWorkspaceBinding } from './execution.ts'
import { parseVerdict, type TurnIn, type TurnOut } from './verdict.ts'
import { ensureWorktree, type TurnWorktree } from './worktrees.ts'
import { loadConfig } from '../config/config.ts'
import { resolveHarnessForOperation, type Config, type HarnessConfig, type HarnessOperation } from '../config/schema.ts'
import type { Role } from '../prompts/load.ts'
import type { AttemptRecord, ChangeRecord, OperationRecord, RevisionRecord, SliceRecord } from '../storages/models.ts'
import type { Change, Slice } from '../storages/types.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GitOps } from '../utils/git-ops.ts'

export type SpawnTurnArgs = {
	role: Role
	slice?: Slice
	change?: Pick<Change, 'id' | 'title' | 'body'>
	branch: string
	turnIn: TurnIn
}

export type SpawnTurnDeps = {
	changeId: string
	projectRoot: string
	copyToWorktree: string[]
	git: GitOps
	runAgent: (args: { worktree: TurnWorktree; logPath: string; role: Role; branch: string }) => Promise<{ commits: number }>
	log?: (m: string) => void
}

function turnTargetId(args: SpawnTurnArgs): string {
	if (args.slice) return args.slice.id
	if (args.change) return `change-${args.change.id}`
	throw new Error('Turn target missing: expected slice or change')
}

type TurnOutSnapshot = { contents: Buffer; observation: string }

function turnOutObservation(s: BigIntStats): string {
	return [s.dev, s.ino, s.mode, s.nlink, s.uid, s.gid, s.rdev, s.blksize, s.size, s.blocks,
		s.mtimeNs, s.ctimeNs, s.birthtimeNs].map(String).join(':')
}

function isNotFound(error: unknown): boolean {
	return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT'
}

async function snapshotTurnOut(filePath: string): Promise<TurnOutSnapshot | null> {
	let before
	try {
		before = await lstat(filePath, { bigint: true })
	} catch (error) {
		if (isNotFound(error)) return null
		throw error
	}

	let contents: Buffer
	let after
	try {
		contents = await readFile(filePath)
		after = await lstat(filePath, { bigint: true })
	} catch (error) {
		if (isNotFound(error)) return null
		throw error
	}

	const observation = turnOutObservation(after)
	if (turnOutObservation(before) !== observation) {
		throw new Error('turn-out.json changed while being inspected; refusing verdict freshness check')
	}
	return { contents, observation }
}

function freezeSnapshot<T>(value: T): T {
	if (typeof value !== 'object' || value === null || Object.isFrozen(value)) return value
	for (const child of Object.values(value)) freezeSnapshot(child)
	return Object.freeze(value)
}

function stableJson(value: unknown): string {
	if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`
	if (typeof value === 'object' && value !== null) {
		const record = value as Record<string, unknown>
		return `{${Object.keys(record).sort().map((key) => `${JSON.stringify(key)}:${stableJson(record[key])}`).join(',')}}`
	}
	return JSON.stringify(value)
}

export type BuildExecutionLaunch = (args: { harness: HarnessConfig; instructions: string }) => ExecutionLaunchSelection['launch']

export async function resolveExecutionLaunchSelection(args: {
	owningProjectRoot: string
	operation: HarnessOperation
	instructions: string
	contextSnapshot: Record<string, unknown>
	buildLaunch: BuildExecutionLaunch
}): Promise<ExecutionLaunchSelection> {
	const owningProjectRoot = path.resolve(args.owningProjectRoot)
	const resolution = await loadConfig(owningProjectRoot)
	if (resolution.projectRoot !== owningProjectRoot) {
		throw new Error(`Loaded project root '${resolution.projectRoot}' does not match owning project root '${owningProjectRoot}'.`)
	}
	const configPath = resolution.loaded[0]?.path
	if (!configPath) throw new Error(`Project config path missing for owning project root '${owningProjectRoot}'.`)

	const effectiveConfig: Config = structuredClone(resolution.config)
	const selectedHarness = resolveHarnessForOperation(effectiveConfig, args.operation)
	const inputInventory = Object.freeze([...effectiveConfig.turn.copyToWorktree])
	const harness = freezeSnapshot(structuredClone(selectedHarness))
	const configIdentity = createHash('sha256').update(stableJson({ owningProjectRoot, effectiveConfig })).digest('hex')
	const snapshot = freezeSnapshot({
		owningProjectRoot,
		configPath,
		operation: args.operation,
		effectiveConfig: structuredClone(effectiveConfig),
		configuredInputSelection: [...inputInventory],
		input: structuredClone(args.contextSnapshot),
		harness,
	}) satisfies Record<string, unknown>
	const launch = args.buildLaunch({ harness, instructions: args.instructions })

	return {
		harness: {
			name: harness.type,
			model: harness.model,
			...('profile' in harness ? { profile: harness.profile } : {}),
		},
		instructions: args.instructions,
		contextSnapshot: snapshot,
		configIdentity,
		configuredInputSelection: [...inputInventory],
		launch,
	}
}

export type ImplementationHarnessOperation = Extract<HarnessOperation, 'sliceImplement' | 'changeImplement'>

export type RunImplementationTurnArgs = Omit<OwnedExecutionArgs, 'resolveSelection'> & {
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	continuation?: ExecutionContinuation
	git: GitOps
	workspacePath: string
	inputApplicationReceiptId?: string
	destinationKey: string
	commitCount: (worktreePath: string) => Promise<number>
	maxConcurrent: number
	ownStopIntent?: OwnedExecutionArgs['onStopIntent']
	checkControl?: OwnedExecutionArgs['checkControl']
	beforeDispatch?: OwnedExecutionArgs['beforeDispatch']
	harnessOperation: ImplementationHarnessOperation
	owningProjectRoot: string
	instructions: string
	contextSnapshot: Record<string, unknown>
	buildLaunch: BuildExecutionLaunch
}

function isImplementationHarnessOperation(operation: string): operation is ImplementationHarnessOperation {
	return operation === 'sliceImplement' || operation === 'changeImplement'
}

/**
 * Dispatch one admitted implementation operation through the owned execution runner.
 * Selection is deliberately resolved only when the runner reaches its dispatch boundary,
 * after its normal reservation and attempt-consumption steps. A config error there
 * propagates without refunding intent or manufacturing a terminal execution receipt; the
 * runner's reserved resource remains available for its normal reconciliation workflow.
 *
 * This is not wired to spawnTurn callers or the legacy .trowel turn-in/out/log transport.
 */
export async function runImplementationTurn(args: RunImplementationTurnArgs): Promise<OwnedExecutionResult> {
	const operation = args.harnessOperation
	if (!isImplementationHarnessOperation(operation))
		throw new Error(`Implementation turn does not support operation '${operation}'.`)
	if (operation !== args.operation.kind)
		throw new Error(`Implementation harness operation '${operation}' does not match admitted operation kind '${args.operation.kind}'.`)
	const workspacePath = args.workspacePath
	const continuing = args.continuation?.kind === 'continue'
	if (continuing && args.inputApplicationReceiptId) throw new Error('Continuation cannot supply or replace applied-input creation evidence.')
	const sourceRef = args.operation.sourceRef
	const projectRoot = args.owningProjectRoot
	const workspaceBinding = await resolveExecutionWorkspaceBinding({ store: args.store, workspacePath, sourceRef, owningProjectRoot: projectRoot })
	const owningProjectRoot = projectRoot
	const { buildLaunch, harnessOperation: _harnessOperation, ...executionArgs } = args
	return runOwnedExecution({
		...executionArgs,
		inputApplicationReceiptId: continuing ? undefined : args.inputApplicationReceiptId,
		workspaceBinding,
		resolveSelection: () => resolveExecutionLaunchSelection({
			owningProjectRoot,
			operation,
			instructions: args.instructions,
			contextSnapshot: args.contextSnapshot,
			buildLaunch,
			}).then(async (selection) => {

				const beforeLaunch = async (): Promise<void> => {
				const current = await resolveExecutionWorkspaceBinding({ store: args.store, workspacePath, sourceRef, owningProjectRoot })
				if (!executionWorkspaceBindingsEqual(current, workspaceBinding))
					throw new Error('Implementation workspace/project/branch binding changed after reservation; refusing child launch.')
			}
			return { ...selection, beforeLaunch }
		}),
	})
}

export async function spawnTurn(args: SpawnTurnArgs, deps: SpawnTurnDeps): Promise<TurnOut> {
	// One log file per (change, target, role); each Turn appends a section header at start.
	// See ADR `2026-05-12-sandcastle-integration.md` — pre-pivot the path included a runId
	// suffix because worktrees were also per-Turn; post-pivot worktrees are per-branch and
	// logs follow the same one-per-(target,role) shape.
	const logPath = path.join(deps.projectRoot, '.trowel', 'logs', deps.changeId, `${turnTargetId(args)}-${args.role}.log`)

	const worktree = await ensureWorktree({
		changeId: deps.changeId,
		branch: args.branch,
		projectRoot: deps.projectRoot,
		copyToWorktree: deps.copyToWorktree,
		git: deps.git,
		log: deps.log,
	})

	const trowelDir = path.join(worktree.worktreePath, '.trowel')
	await mkdir(trowelDir, { recursive: true })
	const turnOutPath = path.join(trowelDir, 'turn-out.json')
	const priorTurnOut = await snapshotTurnOut(turnOutPath)
	// Turn transport files are still the legacy shared-path protocol; the next migration
	// will give each invocation an owned transport identity before changing cleanup semantics.
	await writeFile(path.join(trowelDir, 'turn-in.json'), JSON.stringify(args.turnIn))

	const agentResult = await deps.runAgent({ worktree, logPath, role: args.role, branch: args.branch })

	const currentTurnOut = await snapshotTurnOut(turnOutPath)
	if (priorTurnOut && currentTurnOut && priorTurnOut.contents.equals(currentTurnOut.contents) &&
		priorTurnOut.observation === currentTurnOut.observation) {
		throw new Error('turn-out.json is unchanged from before this Turn; refusing to accept a stale verdict')
	}
	const rawOut = currentTurnOut?.contents.toString('utf8') ?? null
	return parseVerdict(rawOut, args.role, agentResult.commits)
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeAll, afterAll, beforeEach, afterEach, vi } = import.meta.vitest
	const { createRepoGit } = await import('../utils/git-ops.ts')
	const { setupTestRepo } = await import('../test-utils/git-repo.ts')
	const { stat } = await import('node:fs/promises')
	const { createHash } = await import('node:crypto')

	function fixtureConfig(harness: unknown, override: unknown): Record<string, unknown> {
		return {
			storage: { type: 'json', path: '.trowel/workflow.json' },
			harness,
			harnessOverrides: { sliceImplement: override },
		}
	}

	describe('resolveExecutionLaunchSelection', () => {
		let projectRoot: string
		let candidateRoot: string
		let cleanupProject: () => Promise<void>
		let homeConfigPath: string
		let candidateWorktreeReady: boolean
		let previousHome: string | undefined

		beforeEach(async () => {
			const project = await setupTestRepo({ prefix: 'trowel-turn-owner-' })
			projectRoot = project.root
			candidateRoot = `${projectRoot}-candidate`
			cleanupProject = project.cleanup
			candidateWorktreeReady = false
			previousHome = process.env.HOME
			const syntheticHome = path.join(projectRoot, 'synthetic-home')
			process.env.HOME = syntheticHome
			homeConfigPath = path.join(syntheticHome, '.trowel', 'config.json')
			await mkdir(path.dirname(homeConfigPath), { recursive: true })
			await writeFile(homeConfigPath, '{invalid synthetic home config bytes')
		})

		afterEach(async () => {
			if (candidateWorktreeReady) {
				const { exec } = await import('../utils/shell.ts')
				await exec('git', ['-C', projectRoot, 'worktree', 'remove', '--force', candidateRoot])
			}
			if (cleanupProject) await cleanupProject()
			if (previousHome === undefined) delete process.env.HOME
			else process.env.HOME = previousHome
		})

		async function writeConfig(root: string, config: Record<string, unknown>): Promise<string> {
			const configPath = path.join(root, '.trowel', 'config.json')
			await mkdir(path.dirname(configPath), { recursive: true })
			await writeFile(configPath, JSON.stringify(config, null, 2))
			return configPath
		}

		async function commitConfig(root: string): Promise<void> {
			const { exec } = await import('../utils/shell.ts')
			await exec('git', ['-C', root, 'add', '--', '.trowel/config.json'])
			await exec('git', ['-C', root, 'commit', '-m', 'fixture config history'])
		}

		test('reloads the owning project config and harness override while retaining prior immutable snapshots', async () => {
			const { resolveExecutionLaunchSelection } = await import('./turn.ts')
			const instructions = 'host-rendered instructions\\n  preserve spacing'
			const input = { rendered: { text: 'captured host context', values: [null, ''] } }
			const initialConfig = fixtureConfig({ type: 'claude', model: null }, { type: 'hermes', model: '', profile: '' })
			const projectConfigPath = await writeConfig(projectRoot, initialConfig)
			await commitConfig(projectRoot)
			const { exec } = await import('../utils/shell.ts')
			await exec('git', ['-C', projectRoot, 'worktree', 'add', '-b', 'candidate', candidateRoot, 'HEAD'])
			candidateWorktreeReady = true
			const candidateConfigPath = path.join(candidateRoot, '.trowel', 'config.json')
			const initialOwnerBytes = await readFile(projectConfigPath)
			const initialCandidateBytes = await readFile(candidateConfigPath)
			expect(initialCandidateBytes).toEqual(initialOwnerBytes)

			const launch: ExecutionLaunchSelection['launch'] = async () => { throw new Error('Resolver tests must not invoke the external launch.') }
			const builderCalls: Array<{ harness: HarnessConfig; instructions: string }> = []
			const buildLaunch = (args: typeof builderCalls[number]): ExecutionLaunchSelection['launch'] => {
				builderCalls.push({ harness: args.harness, instructions: args.instructions })
				return launch
			}
			const first = await resolveExecutionLaunchSelection({
				owningProjectRoot: projectRoot,
				operation: 'sliceImplement',
				instructions,
				contextSnapshot: input,
				buildLaunch,
			})
			expect(first.harness).toEqual({ name: 'hermes', model: '', profile: '' })
			expect(first.instructions).toBe(instructions)
			expect(first.contextSnapshot).toMatchObject({
				owningProjectRoot: projectRoot,
				configPath: projectConfigPath,
				operation: 'sliceImplement',
				effectiveConfig: { harness: { type: 'claude', model: null } },
				input: { rendered: { text: 'captured host context', values: [null, ''] } },
				harness: { type: 'hermes', model: '', profile: '' },
			})
			expect(builderCalls).toEqual([{ harness: { type: 'hermes', model: '', profile: '' }, instructions }])
			expect(first.launch).toBe(launch)
			expect(first.configIdentity).toMatch(/^[a-f0-9]{64}$/)
			expect(Object.isFrozen(first.contextSnapshot)).toBe(true)
			expect(Object.isFrozen(first.contextSnapshot.effectiveConfig)).toBe(true)
			expect(Object.isFrozen(first.contextSnapshot.input)).toBe(true)
			expect(Object.isFrozen(first.contextSnapshot.harness)).toBe(true)

			input.rendered.text = 'mutated original input'
			const candidateEdited = fixtureConfig({ type: 'pi', model: 'candidate-after' }, { type: 'codex', model: 'still-candidate' })
			await writeConfig(candidateRoot, candidateEdited)
			const candidateCurrentBytes = await readFile(candidateConfigPath)
			const hash = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex')
			expect(hash(candidateCurrentBytes)).not.toBe(hash(initialCandidateBytes))
			expect(hash(await readFile(projectConfigPath))).toBe(hash(initialOwnerBytes))
			const candidateOnly = await resolveExecutionLaunchSelection({
				owningProjectRoot: projectRoot,
				operation: 'sliceImplement',
				instructions,
				contextSnapshot: input,
				buildLaunch,
			})
			expect(candidateOnly.harness).toEqual(first.harness)
			expect(candidateOnly.configIdentity).toBe(first.configIdentity)

			const currentOwnerConfig = fixtureConfig({ type: 'codex', model: '' }, { type: 'hermes', model: 'owning-after', profile: 'owning-profile' })
			const updatedOwnerBytes = Buffer.from(JSON.stringify(currentOwnerConfig, null, 2))
			await writeFile(projectConfigPath, updatedOwnerBytes)
			expect(hash(updatedOwnerBytes)).not.toBe(hash(initialOwnerBytes))
			expect(hash(updatedOwnerBytes)).not.toBe(hash(candidateCurrentBytes))
			const ownerHistory = await exec('git', ['-C', projectRoot, 'show', 'HEAD:.trowel/config.json'])
			const candidateHistory = await exec('git', ['-C', candidateRoot, 'show', 'HEAD:.trowel/config.json'])
			expect(ownerHistory.stdout).toBe(initialOwnerBytes.toString('utf8'))
			expect(candidateHistory.stdout).toBe(initialOwnerBytes.toString('utf8'))
			expect((await exec('git', ['-C', projectRoot, 'status', '--short', '--', '.trowel/config.json'])).stdout.trim()).toContain('.trowel/config.json')
			const next = await resolveExecutionLaunchSelection({
				owningProjectRoot: projectRoot,
				operation: 'sliceImplement',
				instructions,
				contextSnapshot: input,
				buildLaunch,
			})
			expect(next.harness).toEqual({ name: 'hermes', model: 'owning-after', profile: 'owning-profile' })
			expect(next.contextSnapshot.effectiveConfig).toMatchObject({ harness: { type: 'codex', model: '' } })
			expect(next.configIdentity).not.toBe(first.configIdentity)
			expect(next.instructions).toBe(instructions)
			expect(next.contextSnapshot.input).toEqual({ rendered: { text: 'mutated original input', values: [null, ''] } })
			expect(first.contextSnapshot.input).toEqual({ rendered: { text: 'captured host context', values: [null, ''] } })
			const capturedConfig = first.contextSnapshot.effectiveConfig as Config
			const capturedInput = first.contextSnapshot.input as typeof input
			expect(Reflect.set(capturedConfig, 'harness', { type: 'pi', model: 'mutated' })).toBe(false)
			expect(first.contextSnapshot.effectiveConfig).toMatchObject({ harness: { type: 'claude', model: null } })
			expect(Reflect.set(capturedInput.rendered, 'text', 'mutated snapshot')).toBe(false)
			expect(capturedInput.rendered.text).toBe('captured host context')
			expect(await readFile(homeConfigPath, 'utf8')).toBe('{invalid synthetic home config bytes')
		})

		test('rejects invalid project schema and overrides before invoking the launch builder', async () => {
			const { resolveExecutionLaunchSelection } = await import('./turn.ts')
			const homeBytes = await readFile(homeConfigPath)
			const launch = async () => { throw new Error('Resolver must reject invalid config before building a launch.') }
			const buildLaunch = vi.fn(() => launch)
			for (const invalid of [
				{ storage: { type: 'json', path: '' }, harness: { type: 'claude' }, harnessOverrides: { sliceImplement: { model: 'orphan' } } },
				{ storage: { type: 'json', path: '' }, harness: { type: 'unknown', model: null } },
			]) {
				const configPath = await writeConfig(projectRoot, invalid)
				const before = await readFile(configPath)
				await expect(resolveExecutionLaunchSelection({
					owningProjectRoot: projectRoot,
					operation: 'sliceImplement',
					instructions: 'already rendered',
					contextSnapshot: { supplied: true },
					buildLaunch,
				})).rejects.toThrow(/Invalid config/)
				expect(await readFile(configPath)).toEqual(before)
			}
			expect(buildLaunch).not.toHaveBeenCalled()
			expect(await readFile(homeConfigPath)).toEqual(homeBytes)
		})

		test('refuses an implementation entry whose physical worktree/project/branch is not registered to its Repo owner', async () => {
			const { WorkflowStore } = await import('../storages/workflow-store.ts')
			const { attemptSchema, executionSchema, receiptSchema, resourceSchema } = await import('../storages/models.ts')
			const { createRepoGit } = await import('../utils/git-ops.ts')
			const { exec } = await import('../utils/shell.ts')
			const { setupTestRepo } = await import('../test-utils/git-repo.ts')
			const foreign = await setupTestRepo({ prefix: 'trowel-entry-foreign-' })
			const repoGit = createRepoGit(projectRoot)
			await mkdir(path.join(projectRoot, '.trowel'), { recursive: true })
			const store = await WorkflowStore.open({ filePath: path.join(projectRoot, '.trowel', 'workflow.json'), projectRoot, projectId: 'binding-fixture-project', initialize: true })
			try {
				await exec('git', ['-C', projectRoot, 'worktree', 'add', '-q', '-b', 'binding-fixture', candidateRoot, 'HEAD'])
				candidateWorktreeReady = true
				const timestamp = new Date().toISOString()
				const operation: OperationRecord = {
					id: '10000000-0000-4000-8000-000000000101', changeId: '1', revisionId: '10000000-0000-4000-8000-000000000102',
					kind: 'sliceImplement', sliceIds: ['2'], expectedVersion: '1', sourceRef: 'refs/heads/binding-fixture', destinationRef: 'refs/heads/main',
					expectedSource: 'fixture-source', expectedBase: 'fixture-base', desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp,
				}
				const attempt: AttemptRecord = { id: '10000000-0000-4000-8000-000000000103', changeId: '1', operationId: operation.id, ordinal: '1', budget: '0', consumedAt: timestamp, recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
			const builderCalls: Array<{ harness: HarnessConfig; instructions: string }> = []
				const args: RunImplementationTurnArgs = {
					store, operation, attempt, git: repoGit, workspacePath: candidateRoot, destinationKey: 'binding-fixture:main',
					commitCount: async () => 0, maxConcurrent: 1, harnessOperation: 'sliceImplement', owningProjectRoot: projectRoot,
					instructions: 'fixture instructions', contextSnapshot: {},
					buildLaunch: ({ harness, instructions }) => {
						builderCalls.push({ harness, instructions })
						return async () => { throw new Error('Invalid workspace reached launch.') }
					},
				}
				const cases: Array<{ label: string; input: RunImplementationTurnArgs }> = [
					{ label: 'owning project root mismatch', input: { ...args, owningProjectRoot: foreign.root } },
					{ label: 'unregistered physical workspace', input: { ...args, workspacePath: path.join(projectRoot, 'unregistered-workspace') } },
					{ label: 'foreign project workspace', input: { ...args, workspacePath: foreign.root, git: createRepoGit(foreign.root) } },
					{ label: 'wrong registered branch', input: { ...args, operation: { ...operation, sourceRef: 'refs/heads/main' } } },
					{ label: 'missing source ref', input: { ...args, operation: { ...operation, sourceRef: null } } },
				]
				for (const entry of cases) {
					await expect(runImplementationTurn(entry.input)).rejects.toThrow(/workspace|project root|registered branch/i)
					expect(builderCalls).toEqual([])
					expect(await store.list(attemptSchema)).toEqual([])
					expect(await store.list(resourceSchema)).toEqual([])
					expect(await store.list(executionSchema)).toEqual([])
					expect((await store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === operation.id)).toEqual([])
				}
				await exec('git', ['-C', candidateRoot, 'checkout', '--detach', '-q'])
				await expect(runImplementationTurn(args)).rejects.toThrow(/detached|registered branch/i)
				expect(builderCalls).toEqual([])
				expect(await store.list(attemptSchema)).toEqual([])
				expect(await store.list(resourceSchema)).toEqual([])
				expect(await store.list(executionSchema)).toEqual([])
				expect((await store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === operation.id)).toEqual([])
				await exec('git', ['-C', candidateRoot, 'checkout', '-q', 'binding-fixture'])
			} finally {
				await store.close()
				await foreign.cleanup()
			}
		})

		describe('owned implementation entry (integration)', () => {
			async function prepareImplementationEntry() {
		const { randomUUID } = await import('node:crypto')
		const { mkdtemp, rm } = await import('node:fs/promises')
		const { tmpdir } = await import('node:os')
		const { Writable } = await import('node:stream')
		const { finished } = await import('node:stream/promises')
		const { WorkflowStore } = await import('../storages/workflow-store.ts')
		const { changeSchema, operationSchema, revisionSchema, sliceSchema, attemptSchema, executionSchema, resourceSchema, receiptSchema } = await import('../storages/models.ts')
		const { createRepoGit } = await import('../utils/git-ops.ts')
		const { setupTestRepo } = await import('../test-utils/git-repo.ts')

		const { exec } = await import('../utils/shell.ts')
		const { spawnHarness, waitForChildClose, waitForChildExit } = await import('../harnesses/process.ts')
		const { execFileSync } = await import('node:child_process')
		const { readWriterClaim } = await import('./ownership.ts')

			const repo = await setupTestRepo({ prefix: 'trowel-implementation-entry-' })
			const worktreeParent = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-implementation-entry-worktree-'))
			let workspacePath = ''
			let worktreeAdded = false
			let store: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			const children: Array<import('node:child_process').ChildProcess> = []
			const childCloses: Array<ReturnType<typeof waitForChildClose>> = []
			const childDrains: Array<Promise<void>> = []
			const closeResults: Array<PromiseSettledResult<Awaited<ReturnType<typeof waitForChildClose>>>> = []
			const drainResults: Array<PromiseSettledResult<void>> = []
			const runPromises: Array<Promise<unknown>> = []
			const extraWorkspacePaths: string[] = []
			let cleanupStarted = false
			let fixtureCleaned = false
			let holdFailureChild = false
			let failureWorkspacePath: string | null = null
			let lateWorkspacePath: string | null = null
			let resolveFailureChildReady: (() => void) | undefined
			const failureChildReady = new Promise<void>((resolve) => { resolveFailureChildReady = resolve })
			const cleanupEvents: string[] = []
			const trackRun = <T>(run: Promise<T>): Promise<T> => {
				runPromises.push(run)
				void run.catch(() => undefined)
				return run
			}
			async function cleanupFixture(): Promise<void> {
				if (fixtureCleaned) return
				cleanupStarted = true
				for (const child of children) {
					if (child.exitCode === null && child.signalCode === null) child.kill('SIGINT')
				}
				closeResults.push(...await Promise.allSettled(childCloses))
				cleanupEvents.push('children-closed')
				drainResults.push(...await Promise.allSettled(childDrains))
				cleanupEvents.push('output-drained')
				await Promise.allSettled(runPromises)
				cleanupEvents.push('runs-settled')
				if (store) {
					const closingStore = store
					store = null
					await closingStore.close()
					cleanupEvents.push('store-closed')
				}
				for (const extraWorkspacePath of extraWorkspacePaths) {
					await createRepoGit(repo.root).worktreeRemove(extraWorkspacePath, { force: true })
					cleanupEvents.push((lateWorkspacePath && extraWorkspacePath === lateWorkspacePath) ? 'late-worktree-removed' : 'extra-worktree-removed')
				}
				if (worktreeAdded) {
					await createRepoGit(repo.root).worktreeRemove(workspacePath, { force: true })
					worktreeAdded = false
					cleanupEvents.push('worktree-removed')
				}
				await repo.cleanup()
				await rm(worktreeParent, { recursive: true, force: true })
				fixtureCleaned = true
			}
			try {
				const configPath = path.join(repo.root, '.trowel', 'config.json')
				await mkdir(path.dirname(configPath), { recursive: true })
				const ownerConfig = (harness: unknown, override: unknown, copyToWorktree: string[] = []) => ({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness, harnessOverrides: { sliceImplement: override }, turn: { copyToWorktree } })
				const inputs = ['.synthetic.env', 'manual/provider-input.json']
				const initialConfig = ownerConfig({ type: 'claude', model: null }, { type: 'hermes', model: '', profile: '' }, inputs)
				await mkdir(path.join(repo.root, 'manual'), { recursive: true })
				await writeFile(path.join(repo.root, '.synthetic.env'), 'TOKEN=fixture-only\n')
				await writeFile(path.join(repo.root, 'manual', 'provider-input.json'), '{"fixture":"provider"}\n')
				await writeFile(configPath, JSON.stringify(initialConfig, null, 2))
				await exec('git', ['-C', repo.root, 'add', '--', '.trowel/config.json'])
				await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'implementation turn owner config'])
				await exec('git', ['-C', repo.root, 'branch', 'turn-workspace', 'HEAD'])

				store = await WorkflowStore.open({ filePath: path.join(repo.root, '.trowel', 'workflow.json'), projectRoot: repo.root, projectId: 'implementation-entry-fixture', initialize: true })
				const timestamp = new Date().toISOString()
				const changeId = '1'
				const revisionId = randomUUID()
				const operationId = randomUUID()
				const sliceId = '2'
				const source = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD'])).stdout.trim()
				const base = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD^'])).stdout.trim()
				const change: ChangeRecord = { id: changeId, title: 'Owned implementation entry', body: 'Exercise one slice implementation mapping.', targetBranch: 'main', changeBranch: 'turn-workspace', createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} }
				const revision: RevisionRecord = { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: { title: change.title }, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'fixture' }
				const slice: SliceRecord = { id: sliceId, changeId, title: 'One implementation slice', body: 'Use the runner-owned output transport.', blockedBy: [], readyForAgent: true, sliceBranch: 'turn-workspace', createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} }
				const operation: OperationRecord = { id: operationId, changeId, revisionId, kind: 'sliceImplement', sliceIds: [sliceId], expectedVersion: '1', sourceRef: 'refs/heads/turn-workspace', destinationRef: 'refs/heads/main', expectedSource: source, expectedBase: base, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
				const attempt: AttemptRecord = { id: randomUUID(), changeId, operationId, ordinal: '1', budget: '0', consumedAt: timestamp, recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
				await store.insertImmutable(revisionSchema, revision)
				await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
				await store.admitSlice(slice, { id: randomUUID(), changeId, operationId: null, kind: 'slice-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
				await store.admitOperation(operation, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: source, baseId: base, payload: {}, createdAt: timestamp })
				const { prepareOwnedWorktree } = await import('./execution.ts')
				const ownedWorktree = await prepareOwnedWorktree({ store, operation, copyToWorktree: inputs })
				workspacePath = ownedWorktree.worktreePath
				worktreeAdded = true
				const candidateConfigPath = path.join(workspacePath, '.trowel', 'config.json')
				const candidateConfigBytes = Buffer.from(JSON.stringify(ownerConfig({ type: 'pi', model: 'candidate-root-must-not-win' }, { type: 'claude', model: 'candidate-override' }), null, 2))
				await writeFile(candidateConfigPath, candidateConfigBytes)
				expect(await store.read(changeSchema, changeId)).toEqual(change)
				expect(await store.read(revisionSchema, revisionId)).toEqual(revision)
				expect(await store.read(sliceSchema, sliceId)).toEqual(slice)
				expect(await store.read(operationSchema, operationId)).toEqual(operation)

				const legacyTurnIn = path.join(workspacePath, '.trowel', 'turn-in.json')
				const legacyTurnOut = path.join(workspacePath, '.trowel', 'turn-out.json')
				const legacyLog = path.join(repo.root, '.trowel', 'logs', changeId, `${sliceId}-implement.log`)
				await mkdir(path.dirname(legacyTurnIn), { recursive: true })
				await mkdir(path.dirname(legacyLog), { recursive: true })
				const legacySentinels = {
					turnIn: Buffer.from('legacy turn-in sentinel\n'),
					turnOut: Buffer.from('legacy turn-out sentinel\n'),
					log: Buffer.from('legacy log sentinel\n'),
				}
				await Promise.all([writeFile(legacyTurnIn, legacySentinels.turnIn), writeFile(legacyTurnOut, legacySentinels.turnOut), writeFile(legacyLog, legacySentinels.log)])
				const hostContext = { renderedRole: 'implement', turn: { prompt: 'host supplied context', values: [null, ''] } }
				const instructions = 'Host-rendered implementation instructions, exact bytes λ.'
				const builderCalls: Array<{ harness: HarnessConfig; instructions: string }> = []
				const script = [
					"const fs=require('node:fs')",
					"const outputPath=process.argv[1]",
					"const mode=process.argv[2]",
					"const operationId=process.argv[3]",
					"const revisionId=process.argv[4]",
					"const output=JSON.parse(fs.readFileSync(outputPath,'utf8'))",
					"const bound=output.schema==='trowel.execution-output.v1'&&output.executionId&&output.operationId===operationId&&output.revisionId===revisionId&&output.instructions",
					"if(mode==='first'){fs.writeFileSync('README.md','uncommitted implementation result\\n');fs.writeFileSync('manual.sentinel','preserved manual work\\n')}",
					"if(mode==='continue'&&(fs.readFileSync('README.md','utf8')!=='uncommitted implementation result\\n'||fs.readFileSync('manual.sentinel','utf8')!=='preserved manual work\\n')){process.stderr.write('preserved workspace data missing\\n');process.exitCode=31}",
					"output.verdict='partial'",
					"output.notes=bound?'Implementation result retained for review.':'Execution transport binding mismatch.'",
					"fs.writeFileSync(outputPath,JSON.stringify(output))",
					"if(mode!=='hold')process.stdout.write('implementation stdout λ🙂\\n')",
					"if(mode!=='hold')process.stderr.write('implementation stderr 漢字\\n')",
					"if(mode==='hold'){const hold=setInterval(()=>{},1000);process.on('SIGINT',()=>{clearInterval(hold);process.stdout.write('cleanup stdout drained\\n');process.stderr.write('cleanup stderr drained\\n');setTimeout(()=>process.exit(0),25)});process.stdout.write('cleanup-fixture-hold-ready\\n')}",
				].join(';')
				const turnArgs: RunImplementationTurnArgs = {
					store,
					operation,
					attempt,
					workspacePath,
					inputApplicationReceiptId: ownedWorktree.inputApplicationReceiptId,
					destinationKey: 'turn-workspace:main',
					git: createRepoGit(workspacePath),
					commitCount: async (root: string) => Number((await exec('git', ['-C', root, 'rev-list', '--count', `${source}..HEAD`])).stdout.trim()),
					maxConcurrent: 1,
					harnessOperation: 'sliceImplement' as const,
					owningProjectRoot: repo.root,
					instructions,
					contextSnapshot: hostContext,
					buildLaunch: ({ harness, instructions: rendered }) => {
						builderCalls.push({ harness, instructions: rendered })
						const mode = holdFailureChild ? 'hold' : builderCalls.length === 1 ? 'first' : 'continue'
						const runWorkspace = mode === 'hold' ? failureWorkspacePath : workspacePath
						if (!runWorkspace) throw new Error('Fixture launch workspace was not created.')
						return async ({ outputPath, writeOutput }: Parameters<ExecutionLaunchSelection['launch']>[0]) => {
							if (cleanupStarted) throw new Error('Fixture cleanup started before harness launch.')
						const child = spawnHarness(process.execPath, ['-e', script, outputPath, mode, operationId, revisionId], { cwd: runWorkspace, stdio: ['pipe', 'pipe', 'pipe'] })
						children.push(child)
						const close = waitForChildClose(child)
						childCloses.push(close)
							const pipe = (stream: OutputChannel) => {
							const destination = new Writable({
								write(chunk: Buffer, _encoding: string, callback: (error?: Error | null) => void) {
									void writeOutput(stream, chunk).then(
										() => {
										cleanupEvents.push(`output-written:${stream}:${chunk.toString('utf8')}`)
										if (mode === 'hold' && stream === 'stdout' && chunk.toString('utf8').includes('cleanup-fixture-hold-ready')) resolveFailureChildReady?.()
										process.nextTick(callback)
										},
										(error: unknown) => process.nextTick(callback, error instanceof Error ? error : new Error(String(error))),
									)
								},
							})
							const drained = finished(destination).then(() => { cleanupEvents.push(`stream-drained:${stream}`) })
							childDrains.push(drained)
							void drained.catch(() => undefined)
							return destination
						}
						child.stdout?.pipe(pipe('stdout'))
						child.stderr?.pipe(pipe('stderr'))
						const waitForExit = waitForChildExit(child).then(async (code) => { await close; return code })
						return { child, waitForExit }
					}
				},
				}

				const mismatchBefore = { receipts: await store.readHistory(receiptSchema), resources: await store.list(resourceSchema), attempts: await store.list(attemptSchema), executions: await store.list(executionSchema) }
				await expect(trackRun(runImplementationTurn({ ...turnArgs, harnessOperation: 'changeImplement' }))).rejects.toThrow(/does not match admitted operation kind/)
				expect(await store.readHistory(receiptSchema)).toEqual(mismatchBefore.receipts)
				expect(await store.list(resourceSchema)).toEqual(mismatchBefore.resources)
				expect(await store.list(attemptSchema)).toEqual(mismatchBefore.attempts)
				expect(await store.list(executionSchema)).toEqual(mismatchBefore.executions)

				const first = await trackRun(runImplementationTurn(turnArgs))
				expect(first.execution.outcome).toBe('partial:partial')
				expect(first.execution.harness).toEqual({ name: 'hermes', model: '', profile: '' })
				expect(first.execution.contextSnapshot).toMatchObject({ owningProjectRoot: repo.root, configPath, operation: 'sliceImplement', input: hostContext, effectiveConfig: { harness: { type: 'claude', model: null } }, configuredInputSelection: inputs, appliedInputs: { key: expect.stringMatching(/^[a-f0-9]{64}$/), inventory: inputs }, currentAppliedInputObservations: [{ entry: '.synthetic.env', status: 'present', digest: expect.any(String) }, { entry: 'manual/provider-input.json', status: 'present', digest: expect.any(String) }] })
				expect(first.execution.metadata).toMatchObject({ workspaceBinding: { projectRoot: repo.root, projectId: 'implementation-entry-fixture', workspacePath, branch: 'turn-workspace', appliedInventory: inputs, inputApplicationKey: expect.stringMatching(/^[a-f0-9]{64}$/) }, appliedInventory: inputs, configuredInputSelection: inputs, inputApplicationReceiptId: expect.any(String), inputObservationKey: expect.stringMatching(/^[a-f0-9]{64}$/) })
				expect(first.resource).toMatchObject({ branch: 'turn-workspace', inventory: inputs, metadata: { inputApplicationKey: expect.stringMatching(/^[a-f0-9]{64}$/), inputApplicationReceiptId: expect.any(String), workspaceBinding: { projectRoot: repo.root, projectId: 'implementation-entry-fixture', workspacePath, branch: 'turn-workspace' } } })
				expect(first.execution.metadata.configIdentity).toMatch(/^[a-f0-9]{64}$/)
				expect(first.resource.state).toBe('held')
				expect(first.verdict).toMatchObject({ verdict: 'partial', commits: 0, notes: 'Implementation result retained for review.' })
				expect(builderCalls).toEqual([{ harness: { type: 'hermes', model: '', profile: '' }, instructions }])
				expect(first.transport.path).toContain(path.join('.trowel', 'executions', first.execution.id))
				expect(first.transport.path).not.toContain('turn-out.json')
				const firstExecution = await store.read(executionSchema, first.execution.id)
				const firstTransportBytes = await readFile(first.transport.path)
				const firstChunks = await store.readOutputChunks(first.execution.id)
				const firstReceipts = await store.readHistory(receiptSchema)
				const firstLaunchReceipt = firstReceipts.find((receipt) => receipt.kind === 'execution-launch-claimed' && receipt.payload.executionId === first.execution.id)
				expect(firstLaunchReceipt?.payload).toMatchObject({ workspaceBinding: { projectRoot: repo.root, projectId: 'implementation-entry-fixture', workspacePath, branch: 'turn-workspace', appliedInventory: inputs, inputApplicationKey: first.resource.metadata.inputApplicationKey }, configuredInputSelection: inputs, appliedInputs: { key: first.resource.metadata.inputApplicationKey, receiptId: first.resource.metadata.inputApplicationReceiptId, inventory: inputs } })
				const consumedAttempts = await store.list(attemptSchema)
				expect(consumedAttempts).toHaveLength(1)
				const consumedAttempt = consumedAttempts[0]
				const claim = readWriterClaim(first.resource)
				expect(claim).not.toBeNull()
				const originalConfiguredSelection = [...inputs]
				const inputApplicationReceiptId = first.resource.metadata.inputApplicationReceiptId
				if (typeof inputApplicationReceiptId !== 'string') throw new Error('Missing original application receipt.')
				const originalAppliedReceipt = (await store.readHistory(receiptSchema)).find((receipt) => receipt.id === inputApplicationReceiptId)
				expect(originalAppliedReceipt).toMatchObject({ kind: 'execution-inputs-applied', payload: { executionId: first.execution.id, resourceId: first.resource.id, snapshotKey: first.resource.metadata.inputApplicationKey } })
				expect(JSON.stringify(originalAppliedReceipt)).not.toContain('TOKEN=fixture-only')
				if (!claim?.checkpointId) throw new Error('Owned runner did not return its stopped continuation checkpoint.')
				return {
					async continuation() {
						if (!store) throw new Error('Fixture Repo is closed.')
				const invalidConfigBytes = Buffer.from('{invalid project config after reservation')
				await writeFile(configPath, invalidConfigBytes)
				expect(await readFile(configPath)).toEqual(invalidConfigBytes)
				const trackedWork = await readFile(path.join(workspacePath, 'README.md'))
				const untrackedWork = await readFile(path.join(workspacePath, 'manual.sentinel'))
				await writeFile(path.join(workspacePath, '.synthetic.env'), 'TOKEN=manual-edit-retained\n')
				const manuallyEditedAppliedInput = await readFile(path.join(workspacePath, '.synthetic.env'))
				const ownerEditInputs = ['new-owner-input.json']
				await writeFile(path.join(repo.root, 'new-owner-input.json'), '{"fresh":"config-only"}\n')
				const ownerEdit = ownerConfig({ type: 'codex', model: null }, { type: 'pi', model: '' }, ownerEditInputs)
				const expectedFreshSelection = [...ownerEditInputs]
				await writeFile(configPath, JSON.stringify(ownerEdit, null, 2))
				await store.close()
				store = await WorkflowStore.open({ filePath: path.join(repo.root, '.trowel', 'workflow.json'), projectRoot: repo.root, projectId: 'implementation-entry-fixture' })
				const continued = await trackRun(runImplementationTurn({
					...turnArgs,
					store,
					inputApplicationReceiptId: undefined,
					attempt: consumedAttempt,
					continuation: { kind: 'continue', resourceId: first.resource.id, executionId: first.execution.id, checkpointId: claim.checkpointId! },
				}))
				await Promise.all(childCloses)
				expect(children).toHaveLength(2)
				expect(children.every((child) => child.exitCode === 0 && child.signalCode === null)).toBe(true)
				expect(continued.resource.id).toBe(first.resource.id)
				expect(continued.execution.id).not.toBe(first.execution.id)
				expect(continued.execution.outcome).toBe('partial:partial')
				expect(continued.execution.harness).toEqual({ name: 'pi', model: '' })
				expect(continued.execution.metadata.configIdentity).toMatch(/^[a-f0-9]{64}$/)
				expect(continued.execution.metadata.configIdentity).not.toBe(first.execution.metadata.configIdentity)
				expect(continued.execution.contextSnapshot).toMatchObject({ owningProjectRoot: repo.root, configPath, operation: 'sliceImplement', input: hostContext, effectiveConfig: { harness: { type: 'codex', model: null } }, configuredInputSelection: expectedFreshSelection, appliedInputs: { key: first.resource.metadata.inputApplicationKey, receiptId: inputApplicationReceiptId, inventory: originalConfiguredSelection }, currentAppliedInputObservations: [{ entry: '.synthetic.env', status: 'present', digest: expect.any(String) }, { entry: 'manual/provider-input.json', status: 'present', digest: expect.any(String) }] })
				expect(continued.execution.metadata).toMatchObject({ workspaceBinding: { projectRoot: repo.root, projectId: 'implementation-entry-fixture', workspacePath, branch: 'turn-workspace', appliedInventory: inputs, inputApplicationKey: first.resource.metadata.inputApplicationKey }, appliedInventory: inputs, configuredInputSelection: expectedFreshSelection, inputApplicationReceiptId: inputApplicationReceiptId })
				expect(continued.resource).toMatchObject({ branch: 'turn-workspace', inventory: inputs, metadata: { inputApplicationKey: first.resource.metadata.inputApplicationKey, inputApplicationReceiptId: inputApplicationReceiptId } })
				expect(builderCalls).toEqual([{ harness: { type: 'hermes', model: '', profile: '' }, instructions }, { harness: { type: 'pi', model: '' }, instructions }])
				expect(continued.transport.path).not.toBe(first.transport.path)
				expect(continued.transport.path).toContain(path.join('.trowel', 'executions', continued.execution.id))
				expect(await store.read(executionSchema, first.execution.id)).toEqual(firstExecution)
				expect(await readFile(first.transport.path)).toEqual(firstTransportBytes)
				expect(await store.readOutputChunks(first.execution.id)).toEqual(firstChunks)
				expect((await store.list(attemptSchema))).toEqual([consumedAttempt])
				expect(await store.read(operationSchema, operationId)).toMatchObject({ attemptCount: '1' })
				expect(await readFile(path.join(workspacePath, 'README.md'))).toEqual(trackedWork)
				expect(await readFile(path.join(workspacePath, 'manual.sentinel'))).toEqual(untrackedWork)
				expect(await readFile(path.join(workspacePath, '.synthetic.env'))).toEqual(manuallyEditedAppliedInput)
				await expect(readFile(path.join(workspacePath, 'new-owner-input.json'))).rejects.toThrow()
				expect(await readFile(candidateConfigPath)).toEqual(candidateConfigBytes)
				const outputByStream = (chunks: typeof firstChunks, stream: 'stdout' | 'stderr') => chunks.filter((chunk) => chunk.stream === stream).map((chunk) => chunk.payload).join('')
				expect(outputByStream(await store.readOutputChunks(continued.execution.id), 'stdout')).toBe('implementation stdout λ🙂\n')
				expect(outputByStream(await store.readOutputChunks(continued.execution.id), 'stderr')).toBe('implementation stderr 漢字\n')
				const finalReceipts = await store.readHistory(receiptSchema)
				expect(finalReceipts.find((receipt) => receipt.id === inputApplicationReceiptId)).toEqual(originalAppliedReceipt)
				for (const receipt of firstReceipts) expect(finalReceipts.find((row) => row.id === receipt.id)).toEqual(receipt)
				expect(await store.read(executionSchema, continued.execution.id)).toEqual(continued.execution)
				const beforeConfigFailure = {
					receipts: await store.readHistory(receiptSchema),
					resources: await store.list(resourceSchema),
					attempts: await store.list(attemptSchema),
					executions: await store.list(executionSchema),
				}
				await writeFile(configPath, '{invalid project config after reservation')
				await expect(trackRun(runImplementationTurn({
					...turnArgs,
					store,
					inputApplicationReceiptId: undefined,
					attempt: consumedAttempt,
					continuation: { kind: 'continue', resourceId: continued.resource.id, executionId: continued.execution.id, checkpointId: readWriterClaim(continued.resource)!.checkpointId! },
				}))).rejects.toThrow(/Invalid config/)
				expect(builderCalls).toHaveLength(2)
				expect(children).toHaveLength(2)
				expect(await store.list(attemptSchema)).toEqual([consumedAttempt])
				expect(await store.read(operationSchema, operationId)).toMatchObject({ attemptCount: '1' })
				expect(await store.read(executionSchema, continued.execution.id)).toEqual(continued.execution)
				expect((await store.readHistory(receiptSchema)).filter((row) => row.kind === 'execution-terminal')).toHaveLength(2)
				expect((await store.readHistory(receiptSchema)).some((row) => row.kind === 'execution-launch-claimed' && row.payload.executionId === continued.execution.id && row.payload.configIdentity === continued.execution.metadata.configIdentity)).toBe(true)
				expect((await store.readHistory(receiptSchema)).filter((row) => row.kind === 'execution-terminal')).toHaveLength(2)
				expect((await store.readHistory(receiptSchema)).some((row) => row.kind === 'execution-attempt-continued' && row.payload.attemptId === consumedAttempt.id)).toBe(true)
				expect(await store.list(attemptSchema)).toEqual([consumedAttempt])
				const reservedAfterConfigFailure = (await store.list(resourceSchema)).find((row) => row.id === first.resource.id)
				expect(reservedAfterConfigFailure).toMatchObject({ state: 'held', executionId: null,
					metadata: { claim: { phase: 'unknown', originalExitObserved: false, stdoutClosed: false, stderrClosed: false } } })
				expect((await store.readHistory(receiptSchema)).length).toBe(beforeConfigFailure.receipts.length + 3)
				expect((await store.readHistory(receiptSchema)).find((row) => row.id === readWriterClaim(reservedAfterConfigFailure!)!.checkpointId))
					.toMatchObject({ kind: 'execution-writer-unknown', payload: { resourceId: first.resource.id } })
				expect(await store.list(attemptSchema)).toEqual(beforeConfigFailure.attempts)
				expect(await store.list(executionSchema)).toEqual(beforeConfigFailure.executions)
				expect(await store.list(resourceSchema)).not.toEqual(beforeConfigFailure.resources)
				expect(await readFile(legacyTurnIn)).toEqual(legacySentinels.turnIn)
				expect(await readFile(legacyTurnOut)).toEqual(legacySentinels.turnOut)
				expect(await readFile(legacyLog)).toEqual(legacySentinels.log)

					},
					async lateBindingRefusal() {
						if (!store) throw new Error('Fixture Repo is closed.')
				const lateOperation: OperationRecord = { ...operation, id: randomUUID(), sourceRef: 'refs/heads/late-registration-fixture', attemptCount: '0', updatedAt: new Date().toISOString() }
				await store.admitOperation(lateOperation, { id: randomUUID(), changeId, operationId: lateOperation.id, kind: 'operation-admitted', sourceId: source, baseId: base, payload: {}, createdAt: timestamp })
				await exec('git', ['-C', repo.root, 'branch', 'late-registration-fixture', source])
				const lateWorktree = await prepareOwnedWorktree({ store, operation: lateOperation, copyToWorktree: [] })
				lateWorkspacePath = lateWorktree.worktreePath
				extraWorkspacePaths.push(lateWorkspacePath)
				await writeFile(path.join(lateWorkspacePath, 'manual.sentinel'), 'preserve during late refusal\\n')
				const lateSentinelBytes = await readFile(path.join(lateWorkspacePath, 'manual.sentinel'))
				const lateStatus = await createRepoGit(repo.root).statusShortIn(lateWorkspacePath)
				const lateIndex = await exec('git', ['-C', lateWorkspacePath, 'ls-files', '--stage'])
				const lateReadme = await readFile(path.join(lateWorkspacePath, 'README.md'))

				const lateAttempt: AttemptRecord = { ...attempt, id: randomUUID(), operationId: lateOperation.id, ordinal: '1' }
				let driftDuringReservation = true
				let lateBuilderCalls = 0
				const lateResourceStart = await store.list(resourceSchema)
				const lateReceiptsStart = await store.readHistory(receiptSchema)
				const lateAttemptsStart = await store.list(attemptSchema)
				const lateExecutionsStart = await store.list(executionSchema)
				await writeFile(configPath, JSON.stringify(ownerConfig({ type: 'codex', model: null }, { type: 'pi', model: '' }, []), null, 2))
				const lateArgs: RunImplementationTurnArgs = {
					...turnArgs,
					store,
					inputApplicationReceiptId: lateWorktree.inputApplicationReceiptId,
					operation: lateOperation,
					attempt: lateAttempt,
					workspacePath: lateWorkspacePath!,
					git: createRepoGit(repo.root),
					destinationKey: 'late-registration-fixture:main',
					buildLaunch: (launchArgs) => {
						lateBuilderCalls += 1
						if (driftDuringReservation) {
							driftDuringReservation = false
							execFileSync('git', ['-C', lateWorkspacePath!, 'checkout', '--detach', '-q'])
						}
						return turnArgs.buildLaunch(launchArgs)
					},
				}
				const beforeLateRefusal = { receipts: lateReceiptsStart, attempts: lateAttemptsStart, resources: lateResourceStart, executions: lateExecutionsStart }
				await expect(trackRun(runImplementationTurn(lateArgs))).rejects.toThrow(/detached|workspace\/project\/branch binding changed/i)
				expect(driftDuringReservation).toBe(false)
				expect(lateBuilderCalls).toBe(1)
				expect(children).toHaveLength(1)
				expect((await store.readHistory(receiptSchema)).length).toBeGreaterThan(beforeLateRefusal.receipts.length)
				expect((await store.list(attemptSchema))).toEqual([...beforeLateRefusal.attempts, expect.objectContaining({ id: lateAttempt.id })])
				expect((await store.list(executionSchema))).toEqual(beforeLateRefusal.executions)
				const heldResources = (await store.list(resourceSchema)).filter((row) => row.operationId === lateOperation.id)
				expect(heldResources).toEqual([expect.objectContaining({ state: 'held', metadata: expect.objectContaining({ claim: expect.objectContaining({ phase: 'unknown', originalExitObserved: false }) }) })])
				expect((await store.readHistory(receiptSchema)).find((row) => row.id === readWriterClaim(heldResources[0]!)!.checkpointId))
					.toMatchObject({ kind: 'execution-writer-unknown', payload: { resourceId: heldResources[0]!.id } })
				expect(await readFile(path.join(lateWorkspacePath, 'manual.sentinel'))).toEqual(lateSentinelBytes)
				// Reservation owns a new transport; all preexisting source/manual bytes stay exact.
				expect(await createRepoGit(repo.root).statusShortIn(lateWorkspacePath)).toBe(`?? .trowel/executions/\n${lateStatus}`)
				expect((await exec('git', ['-C', lateWorkspacePath, 'ls-files', '--stage'])).stdout).toBe(lateIndex.stdout)
				expect(await readFile(path.join(lateWorkspacePath, 'README.md'))).toEqual(lateReadme)
				await exec('git', ['-C', lateWorkspacePath, 'checkout', '-q', 'late-registration-fixture'])
					},
					async cleanupFailure() {
						if (!store) throw new Error('Fixture Repo is closed.')
				await writeFile(configPath, JSON.stringify(ownerConfig({ type: 'codex', model: null }, { type: 'pi', model: '' }, []), null, 2))
				const beforeCleanupFailure = cleanupEvents.length
				holdFailureChild = true
				const failureOperation: OperationRecord = { ...operation, id: randomUUID(), sourceRef: 'refs/heads/turn-failure-workspace', attemptCount: '0', updatedAt: new Date().toISOString() }
				await store.admitOperation(failureOperation, { id: randomUUID(), changeId, operationId: failureOperation.id, kind: 'operation-admitted', sourceId: source, baseId: base, payload: {}, createdAt: timestamp })
				const failureAttempt: AttemptRecord = { ...attempt, id: randomUUID(), operationId: failureOperation.id }
				await exec('git', ['-C', repo.root, 'branch', 'turn-failure-workspace', 'HEAD'])
				const failureWorktree = await prepareOwnedWorktree({ store, operation: failureOperation, copyToWorktree: [] })
				failureWorkspacePath = failureWorktree.worktreePath
				extraWorkspacePaths.push(failureWorktree.worktreePath)
				const failureConfigBytes = Buffer.from(JSON.stringify(ownerConfig({ type: 'claude', model: null }, { type: 'hermes', model: '', profile: '' }, []), null, 2))
				await writeFile(path.join(failureWorktree.worktreePath, '.trowel', 'config.json'), failureConfigBytes)
				const failureArgs: RunImplementationTurnArgs = { ...turnArgs, store, inputApplicationReceiptId: failureWorktree.inputApplicationReceiptId, operation: failureOperation, attempt: failureAttempt, workspacePath: failureWorktree.worktreePath, git: createRepoGit(failureWorktree.worktreePath), destinationKey: 'turn-failure-workspace:main', buildLaunch: (launchArgs) => {
					const launch = turnArgs.buildLaunch(launchArgs)
					return async (launchParams) => launch(launchParams)
				} }
				const pendingFailureRun = trackRun(runImplementationTurn(failureArgs))
				await Promise.race([
					failureChildReady,
					pendingFailureRun.then(() => { throw new Error('Failure-fixture run settled before its retained child reported ready.') }),
				])
				const failureChildIndex = children.length - 1
				const failureChild = children[failureChildIndex]
				if (!failureChild) throw new Error('Failure-fixture child handle was not retained.')
				let injectedAssertionFailed = false
				try {
					expect(failureChild.exitCode).toBe(-999)
				} catch {
					injectedAssertionFailed = true
					await cleanupFixture()
				}
				expect(injectedAssertionFailed).toBe(true)
				const failureResult = await pendingFailureRun
				expect(failureResult.execution).toMatchObject({
					changeId,
					operationId: failureOperation.id,
					revisionId,
					outcome: 'partial:partial',
					metadata: { exitCode: 0, signal: null, outputStatus: 'ready' },
				})
				expect(failureResult.transport.executionId).toBe(failureResult.execution.id)
				expect(failureResult.resource).toMatchObject({ operationId: failureOperation.id, executionId: failureResult.execution.id, state: 'held' })
				const cleanupMilestones = cleanupEvents.slice(beforeCleanupFailure)
				const exactMilestoneIndex = (milestone: string): number => {
					const matches = cleanupMilestones.flatMap((event, index) => event === milestone || (milestone === 'extra-worktree-removed' && event === 'late-worktree-removed') ? [index] : [])
					expect(matches).toHaveLength(1)
					return matches[0] ?? -1
				}
				const cleanupOutputEvents = [
					'output-written:stdout:cleanup stdout drained' + '\n',
					'output-written:stderr:cleanup stderr drained' + '\n',
				]
				for (const milestone of cleanupOutputEvents) expect(cleanupMilestones.filter((event) => event === milestone)).toHaveLength(1)
				const closeIndex = exactMilestoneIndex('children-closed')
				const outputDrainIndex = exactMilestoneIndex('output-drained')
				const runsSettledIndex = exactMilestoneIndex('runs-settled')
				const storeClosedIndex = exactMilestoneIndex('store-closed')
				const extraWorktreeRemovedIndex = exactMilestoneIndex('extra-worktree-removed')
				const worktreeRemovedIndex = exactMilestoneIndex('worktree-removed')
				expect(closeIndex).toBeLessThan(storeClosedIndex)
				expect(outputDrainIndex).toBeLessThan(storeClosedIndex)
				expect(runsSettledIndex).toBeLessThan(storeClosedIndex)
				for (const teardownIndex of [storeClosedIndex, extraWorktreeRemovedIndex, worktreeRemovedIndex]) {
					expect(closeIndex).toBeLessThan(teardownIndex)
					expect(outputDrainIndex).toBeLessThan(teardownIndex)
					expect(runsSettledIndex).toBeLessThan(teardownIndex)
				}
				for (const stream of ['stdout', 'stderr'] as const) {
					const outputEvent = `output-written:${stream}:cleanup ${stream} drained` + '\n'
					const writtenIndex = exactMilestoneIndex(outputEvent)
					const streamDrainedIndex = exactMilestoneIndex(`stream-drained:${stream}`)
					expect(writtenIndex).toBeLessThan(streamDrainedIndex)
					expect(streamDrainedIndex).toBeLessThan(extraWorktreeRemovedIndex)
					expect(streamDrainedIndex).toBeLessThan(worktreeRemovedIndex)
				}
				expect(closeResults).toHaveLength(children.length)
				expect(closeResults.at(-1)).toMatchObject({ status: 'fulfilled', value: { code: 0, signal: null } })
				expect(drainResults).toHaveLength(children.length * 2)
				expect(drainResults.every((result) => result.status === 'fulfilled')).toBe(true)
					},
					initial: async () => { expect(first.execution.outcome).toBe('partial:partial'); expect(first.resource.state).toBe('held') },
					close: cleanupFixture,
				}
			} catch (error) {
				await cleanupFixture()
				throw error
			}
			}
			for (const scenario of ['initial', 'continuation', 'lateBindingRefusal', 'cleanupFailure'] as const) {
				describe(scenario, () => {
					let preparation: ReturnType<typeof prepareImplementationEntry> | undefined
					let context: Awaited<ReturnType<typeof prepareImplementationEntry>> | undefined
					let pending: Promise<void> | undefined
					beforeAll(async () => {
						preparation = prepareImplementationEntry()
						context = await preparation
					})
					afterAll(async () => {
						await preparation?.catch(() => undefined)
						await pending?.catch(() => undefined)
						await context?.close()
					})
					test(`preserves owned implementation ${scenario} contract`, async () => {
						pending = context![scenario]()
						await pending
					}, 30_000)
				})
			}
		})

	})

	function makeArgs(overrides: Partial<SpawnTurnArgs> = {}): SpawnTurnArgs {
		const slice: Slice = {
			id: '145',
			title: 'Session Middleware',
			body: 'wire JWT validation',
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			readyForAgent: true,
			blockedBy: [],
			sliceBranch: 'change-142/slice-145-session-middleware',
		}
		return {
			role: 'implement',
			slice,
			branch: 'feature',
			turnIn: { slice: { id: slice.id, title: slice.title, body: slice.body } },
			...overrides,
		}
	}

	describe('spawnTurn (persistent worktree, host-mode)', () => {
		let projectRoot: string
		let git: GitOps
		let cleanupRepo: () => Promise<void>

		beforeEach(async () => {
			const r = await setupTestRepo({ prefix: 'trowel-spawnturn-', branches: ['feature'] })
			projectRoot = r.root
			cleanupRepo = r.cleanup
			git = createRepoGit(projectRoot)
		})
		afterEach(async () => {
			if (cleanupRepo) await cleanupRepo()
		})

		async function writeTurnOut(worktree: TurnWorktree, verdict: Record<string, unknown>): Promise<void> {
			await writeFile(path.join(worktree.worktreePath, '.trowel', 'turn-out.json'), JSON.stringify(verdict))
		}

		function depsWithAgent(runAgent: SpawnTurnDeps['runAgent']): SpawnTurnDeps {
			return { changeId: '142', projectRoot, copyToWorktree: [], git, runAgent }
		}

		test('writes turn-in.json into the worktree and reads turn-out.json into the parsed verdict', async () => {
			let observedTurnIn: TurnIn | null = null
			const args = makeArgs()
			const deps: SpawnTurnDeps = {
				changeId: '142',
				projectRoot,
				copyToWorktree: [],
				git,
				runAgent: async ({ worktree }) => {
					const inRaw = await readFile(path.join(worktree.worktreePath, '.trowel', 'turn-in.json'), 'utf8')
					observedTurnIn = JSON.parse(inRaw) as TurnIn
					await writeTurnOut(worktree, { verdict: 'ready' })
					return { commits: 2 }
				},
			}

			const out = await spawnTurn(args, deps)
			expect(observedTurnIn).toEqual(args.turnIn)
			expect(out.verdict).toBe('ready')
			expect(out.commits).toBe(2)
		})

		test('rejects an untouched prior verdict and preserves its bytes, but accepts a rewritten same verdict', async () => {
			await writeFile(path.join(projectRoot, '.gitignore'), '.trowel/\n')
			const { exec } = await import('node:child_process')
			await new Promise<void>((res, rej) => exec('git add .gitignore && git commit -m "ignore trowel"', { cwd: projectRoot }, (err) => err ? rej(err) : res()))
			await new Promise<void>((res, rej) => exec('git checkout feature && git merge main --no-edit && git checkout main', { cwd: projectRoot }, (err) => err ? rej(err) : res()))

			const turnOutPath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '142', 'feature', '.trowel', 'turn-out.json')
			const first = await spawnTurn(makeArgs(), depsWithAgent(async ({ worktree }) => {
				await writeTurnOut(worktree, { verdict: 'ready' })
				return { commits: 1 }
			}))
			expect(first.verdict).toBe('ready')
			const historicalBytes = await readFile(turnOutPath)

			let secondAgentRan = false
			await expect(spawnTurn(makeArgs(), depsWithAgent(async () => {
				secondAgentRan = true
				return { commits: 1 }
			}))).rejects.toThrow(/unchanged from before this Turn/i)
			expect(secondAgentRan).toBe(true)
			expect(await readFile(turnOutPath)).toEqual(historicalBytes)

			const beforeRewrite = await stat(turnOutPath, { bigint: true })
			const third = await spawnTurn(makeArgs(), depsWithAgent(async ({ worktree }) => {
				await writeTurnOut(worktree, { verdict: 'ready' })
				return { commits: 1 }
			}))
			const afterRewrite = await stat(turnOutPath, { bigint: true })
			expect(third.verdict).toBe('ready')
			expect(afterRewrite.ctimeNs).not.toBe(beforeRewrite.ctimeNs)
		})

		test('lets parseVerdict throw bubble when turn-out.json is missing (no coercion to partial)', async () => {
			const deps = depsWithAgent(async () => ({ commits: 0 }))
			await expect(spawnTurn(makeArgs(), deps)).rejects.toThrow(/verdict file missing/i)
		})

		test('logPath is <projectRoot>/.trowel/logs/<changeId>/<sliceId>-<role>.log (one file per slice+role; appended across Turns)', async () => {
			let observedLogPath: string | null = null
			const deps: SpawnTurnDeps = {
				changeId: '142',
				projectRoot,
				copyToWorktree: [],
				git,
				runAgent: async ({ logPath, worktree }) => {
					observedLogPath = logPath
					await writeTurnOut(worktree, { verdict: 'partial', notes: 'stop' })
					return { commits: 0 }
				},
			}
			await spawnTurn(makeArgs({ role: 'review' }), deps)
			expect(observedLogPath).toBe(path.join(projectRoot, '.trowel', 'logs', '142', '145-review.log'))

			// A second Turn against the same (change, slice, role) resolves to the same path; the
			// runtime opens in append mode and writes a section header per Turn.
			let secondPath: string | null = null
			const deps2: SpawnTurnDeps = {
				...deps,
				runAgent: async ({ logPath, worktree }) => {
					secondPath = logPath
					await writeTurnOut(worktree, { verdict: 'partial', notes: 'stop' })
					return { commits: 0 }
				},
			}
			await spawnTurn(makeArgs({ role: 'review' }), deps2)
			expect(secondPath).toBe(observedLogPath)
		})

		test('passes runAgent a TurnWorktree handle pointing at the persistent worktree path', async () => {
			let observedWorktreePath: string | null = null
			const deps: SpawnTurnDeps = {
				changeId: '142',
				projectRoot,
				copyToWorktree: [],
				git,
				runAgent: async ({ worktree }) => {
					observedWorktreePath = worktree.worktreePath
					await writeTurnOut(worktree, { verdict: 'partial', notes: 'stop' })
					return { commits: 0 }
				},
			}
			await spawnTurn(makeArgs(), deps)
			expect(observedWorktreePath).toBe(path.join(projectRoot, '.trowel', 'worktrees', 'changes', '142', 'feature'))
			const s = await stat(observedWorktreePath!)
			expect(s.isDirectory()).toBe(true)
		})

		test('preserves dirty tracked, untracked, ignored files and Git state when a worktree is reused', async () => {
			await writeFile(path.join(projectRoot, '.gitignore'), '.trowel/\nignored/\n')
			const { exec: runCommand } = await import('../utils/shell.ts')
			await runCommand('git', ['-C', projectRoot, 'add', '.gitignore'])
			await runCommand('git', ['-C', projectRoot, 'commit', '-m', 'ignore turn transport and fixture artifact'])
			await runCommand('git', ['-C', projectRoot, 'checkout', 'feature'])
			await runCommand('git', ['-C', projectRoot, 'merge', 'main', '--no-edit'])
			await runCommand('git', ['-C', projectRoot, 'checkout', 'main'])

			const realGit = git
			const destructiveOps: string[] = []
			git = {
				...realGit,
				restoreAll: async (worktreePath) => {
					destructiveOps.push(`restoreAll:${worktreePath}`)
					await realGit.restoreAll(worktreePath)
				},
				cleanUntracked: async (worktreePath) => {
					destructiveOps.push(`cleanUntracked:${worktreePath}`)
					await realGit.cleanUntracked(worktreePath)
				},
			}

			let firstState: { head: string; status: string; indexEntries: string } | null = null
			const firstDeps = depsWithAgent(async ({ worktree }) => {
				const readmePath = path.join(worktree.worktreePath, 'README.md')
				await writeFile(readmePath, 'staged manual edit\n')
				await runCommand('git', ['-C', worktree.worktreePath, 'add', 'README.md'])
				await writeFile(readmePath, 'unstaged manual edit\n')
				await writeFile(path.join(worktree.worktreePath, 'leftover.txt'), 'untracked manual work\n')
				await mkdir(path.join(worktree.worktreePath, 'ignored'), { recursive: true })
				await writeFile(path.join(worktree.worktreePath, 'ignored', 'sentinel.txt'), 'ignored manual work\n')
				firstState = {
					head: await realGit.resolveRef('HEAD', worktree.worktreePath),
					status: await realGit.statusShortIn(worktree.worktreePath),
					indexEntries: (await runCommand('git', ['-C', worktree.worktreePath, 'ls-files', '--stage'])).stdout,
				}
				await writeTurnOut(worktree, { verdict: 'ready' })
				return { commits: 1 }
			})
			await spawnTurn(makeArgs(), firstDeps)

			let secondObservation: { readme: string; untracked: string; ignored: string; head: string; status: string; indexEntries: string } | null = null
			const secondDeps = depsWithAgent(async ({ worktree }) => {
				secondObservation = {
					readme: await readFile(path.join(worktree.worktreePath, 'README.md'), 'utf8'),
					untracked: await readFile(path.join(worktree.worktreePath, 'leftover.txt'), 'utf8'),
					ignored: await readFile(path.join(worktree.worktreePath, 'ignored', 'sentinel.txt'), 'utf8'),
					head: await realGit.resolveRef('HEAD', worktree.worktreePath),
					status: await realGit.statusShortIn(worktree.worktreePath),
					indexEntries: (await runCommand('git', ['-C', worktree.worktreePath, 'ls-files', '--stage'])).stdout,
				}
				await writeTurnOut(worktree, { verdict: 'ready' })
				return { commits: 1 }
			})
			await spawnTurn(makeArgs(), secondDeps)

			expect(firstState).not.toBeNull()
			expect(secondObservation).toEqual({
				readme: 'unstaged manual edit\n',
				untracked: 'untracked manual work\n',
				ignored: 'ignored manual work\n',
				head: firstState!.head,
				status: firstState!.status,
				indexEntries: firstState!.indexEntries,
			})
			expect(firstState!.status).toContain('MM README.md')
			expect(destructiveOps).toEqual([])
		})

		test('reuses the same worktree across turns (no second checkout)', async () => {
			const deps: SpawnTurnDeps = {
				changeId: '142',
				projectRoot,
				copyToWorktree: [],
				git,
				runAgent: async ({ worktree }) => {
					await writeTurnOut(worktree, { verdict: 'ready' })
					return { commits: 1 }
				},
			}
			await spawnTurn(makeArgs(), deps)
			await spawnTurn(makeArgs(), deps)
			const wts = (await git.worktreeList()).filter((w) => w.path.includes('worktrees'))
			expect(wts).toHaveLength(1)
		})
	})
}
