import type { ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { cp, mkdtemp, mkdir, readFile, realpath, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'

import { afterAll, afterEach, beforeAll, beforeEach as registerBeforeEach, describe, expect, test } from 'vitest'

import {
	attemptSchema,
	candidateSchema,
	executionSchema,
	failureEpisodeSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type OperationRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { recoverFailedGate } from './failure-recovery.ts'
import { runCandidateGates, type GateFailureEvidence, type GateRunResult } from './gates.ts'

const now = '2026-11-27T00:00:00.000Z'
type Lifetime = {
	taskId: string
	pending: Set<Promise<unknown>>
	cleanups: Array<() => Promise<void>>
	children: Map<ChildProcess, Promise<unknown>>
	childAcknowledgmentsFailed: boolean
	startedAt: number
	signal: AbortSignal
}
type Fixture = {
	repo: Awaited<ReturnType<typeof setupTestRepo>>
	storageRoot: string
	store: WorkflowStore
	git: ReturnType<typeof createRepoGit>
	sourceSha: string
	operation: OperationRecord
	workspacePath: string
	candidateId: string
	resourceId: string
	firstAttemptId: string
	failedGate: GateRunResult
	planId: string
	recoveryAttemptId: string
	launches: number
	correction: {
		episodeId: string
		executionId: string
		candidateId: string
		gateId: string
		assessmentId: string
	} | null
}
let lifetime: Lifetime | null = null
let drain: Promise<void> = Promise.resolve()
let fixture: Fixture | null = null

function ownedBody<Args extends unknown[], Result>(
	fn: (...args: Args) => Result | Promise<Result>,
): (...args: Args) => Promise<Result> {
	return (...args) => {
		const owner = lifetime
		if (!owner) throw new Error('Failure-recovery test has no lifetime owner.')
		if (owner.signal.aborted) throw new Error('Aborted scenario cannot start another hook or body.')
		const work = Promise.resolve().then(() => fn(...args))
		owner.pending.add(work)
		return work.finally(() => {
			owner.pending.delete(work)
		})
	}
}

function testOwned(name: string, fn: () => unknown | Promise<unknown>): void {
	test(name, ownedBody(fn))
}

let repoSeed: Awaited<ReturnType<typeof setupTestRepo>> | null = null
let pendingSeed: Promise<void> | null = null
let setup: AsyncGenerator<string, Fixture> | null = null

function progress(phase: string, evidence: Record<string, unknown> = {}): void {
	if (process.env.TROWEL_FAILURE_RECOVERY_PROGRESS !== '1') return
	const owner = lifetime
	// eslint-disable-next-line no-console -- Test-only incremental phase evidence; no production instrumentation.
	console.info(
		JSON.stringify({
			schema: 'trowel.failure-recovery-progress.v1',
			taskId: owner?.taskId ?? null,
			phase,
			elapsedMs: owner ? performance.now() - owner.startedAt : null,
			...evidence,
		}),
	)
}

function beforeEach(fn: Parameters<typeof registerBeforeEach>[0]): void {
	registerBeforeEach(ownedBody(fn))
}

registerBeforeEach(async (context) => {
	// A timed-out Vitest callback still owns its async work. Never supersede it.
	try {
		await drain
	} catch (error) {
		// afterEach already reported this completed owner's preservation failure.
		// It must not poison independent fresh fixtures after ownership is released.
		if (lifetime !== null || fixture !== null || setup !== null) throw error
	}
	if (context.signal.aborted) return
	if (lifetime !== null || fixture !== null || setup !== null)
		throw new Error('Prior failure-recovery owner did not release.')
	lifetime = {
		taskId: context.task.id,
		pending: new Set(),
		cleanups: [],
		children: new Map(),
		childAcknowledgmentsFailed: false,
		startedAt: performance.now(),
		signal: context.signal,
	}
	progress('scenario-start', { name: context.task.name })
})

afterEach((context) => {
	const owner = lifetime
	if (!owner || owner.taskId !== context.task.id) return drain
	drain = (async () => {
		progress('drain-start', { aborted: context.signal.aborted, pending: owner.pending.size })
		while (owner.pending.size > 0) await Promise.allSettled([...owner.pending])
		const childResults = await Promise.allSettled([...owner.children.values()])
		const errors: unknown[] = childResults.flatMap((result) =>
			result.status === 'rejected' ? [result.reason] : [],
		)
		// A failed close acknowledgment cannot authorize physical deletion, but the
		// registered store-close/preservation cleanup must still execute.
		owner.childAcknowledgmentsFailed = errors.length > 0
		try {
			await setup?.return(undefined as never)
		} catch (error) {
			errors.push(error)
		}
		for (const cleanup of owner.cleanups.splice(0).reverse()) {
			try {
				await cleanup()
			} catch (error) {
				errors.push(error)
			}
		}
		progress('drain-complete', {
			errors: errors.map((error) => (error instanceof Error ? error.message : String(error))),
		})
		fixture = null
		setup = null
		lifetime = null
		if (errors.length)
			throw new AggregateError(errors, 'Failure-recovery fixture teardown failed; uncertain paths preserved.')
	})()
	return drain
})

beforeAll(() => {
	pendingSeed = (async () => {
		repoSeed = await setupTestRepo({ prefix: 'trowel-failure-recovery-seed-' })
	})()
	return pendingSeed
})
afterAll(async () => {
	// Drain may reject after preserving uncertain scenario paths. The pristine seed
	// is independent and still must be released once all async owners have settled.
	try {
		await pendingSeed
		await drain
	} finally {
		await repoSeed?.cleanup()
		repoSeed = null
	}
})

async function launchNodeWriter(args: { outputPath: string; cwd: string; source: string }) {
	const owner = lifetime
	if (!owner || owner.signal.aborted) throw new Error('Aborted scenario cannot launch another writer.')
	const { spawnHarness, waitForChildExit, waitForChildClose } = await import('../harnesses/process.ts')
	const child = spawnHarness(process.execPath, ['-e', args.source, args.outputPath], {
		cwd: args.cwd,
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	// Retain the actual close promise before handing the child to production.
	const close = waitForChildClose(child).then((status) => {
		if (!child.stdout?.readableEnded || !child.stderr?.readableEnded)
			throw new Error('Writer close lacked acknowledged output stream ends.')
		progress('writer-close', { pid: child.pid, ...status })
	})
	owner.children.set(child, close)
	void close.catch(() => undefined)
	child.stdout?.resume()
	child.stderr?.resume()
	child.stdin?.end()
	progress('writer-launch', { pid: child.pid, outputPath: args.outputPath })
	return { child, waitForExit: waitForChildExit(child) }
}

async function* prepareFixture(): AsyncGenerator<string, Fixture> {
	const owner = lifetime
	if (!owner || !repoSeed) throw new Error('Scenario owner or immutable Git bootstrap missing.')
	let raw: string | null = null
	let storageRoot: string | null = null
	let store: WorkflowStore | null = null
	let workspacePath: string | null = null
	// Register before the first allocation, including failures before a handle returns.
	owner.cleanups.push(async () => {
		const currentStore = fixture?.store ?? store
		if (currentStore) {
			const resources = await currentStore.list(resourceSchema)
			const uncertain = resources.filter((resource) => resource.state !== 'released')
			progress('cleanup-resource-readback', {
				repo: raw,
				storageRoot,
				resources: resources.map((resource) => ({
					id: resource.id,
					state: resource.state,
					kind: resource.kind,
					executionId: resource.executionId,
					claim: resource.metadata.claim,
				})),
			})
			await currentStore.close()
			if (uncertain.length)
				throw new Error(`Preserved private paths with unacknowledged/held Resources: ${raw}; ${storageRoot}`)
		}
		if (owner.childAcknowledgmentsFailed)
			throw new Error(`Preserved private paths after failed child-close acknowledgment: ${raw}; ${storageRoot}`)
		if (workspacePath && raw) await exec('git', ['-C', raw, 'worktree', 'remove', '--force', workspacePath])
		if (raw) {
			await rm(raw, { recursive: true, force: true })
			expect(await stat(raw).catch((error: { code?: string }) => error.code)).toBe('ENOENT')
		}
		if (storageRoot) {
			await rm(storageRoot, { recursive: true, force: true })
			expect(await stat(storageRoot).catch((error: { code?: string }) => error.code)).toBe('ENOENT')
		}
	})
	raw = await mkdtemp(path.join(tmpdir(), 'trowel-failure-recovery-'))
	await cp(repoSeed.root, raw, { recursive: true })
	const repo = { root: await realpath(raw), cleanup: () => rm(raw!, { recursive: true, force: true }) }
	for (const file of ['README.md', '.git/config']) {
		const own = await stat(path.join(repo.root, file)),
			seed = await stat(path.join(repoSeed.root, file))
		expect([own.dev, own.ino]).not.toEqual([seed.dev, seed.ino])
		expect(own.nlink).toBe(1)
	}
	progress('repo-created', { repo: repo.root })
	yield 'repo-created'
	storageRoot = await mkdtemp(path.join(tmpdir(), 'trowel-failure-store-'))

	await writeFile(path.join(repo.root, 'README.md'), 'baseline source\n')
	await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
	const storagePath = path.join(storageRoot, 'workflow.json')
	const gateCommand = 'test "$(cat README.md)" = "corrected source"'
	await writeFile(
		path.join(repo.root, '.trowel', 'config.json'),
		JSON.stringify({
			storage: { type: 'json', path: storagePath },
			harness: { type: 'claude' },
			work: { gate: [gateCommand] },
		}),
		'utf8',
	)
	await exec('git', ['-C', repo.root, 'add', 'README.md', '.trowel/config.json'])
	await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'prepare failed-gate recovery fixture'])
	const git = createRepoGit(repo.root)
	const sourceSha = await git.resolveRef('HEAD', repo.root)
	const changeId = '1',
		operationId = randomUUID(),
		revisionId = randomUUID(),
		branch = `failure-${operationId}`
	await exec('git', ['-C', repo.root, 'branch', branch, sourceSha])
	store = await WorkflowStore.open({
		filePath: storagePath,
		projectRoot: repo.root,
		projectId: 'failure-recovery-integration',
		initialize: true,
	})
	const change = {
		id: changeId,
		title: 'Gate recovery',
		body: 'Real gate-to-correction path.',
		targetBranch: 'main',
		changeBranch: branch,
		createdAt: now,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const revision = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: { title: change.title },
		blockerGraph: {},
		approvedAt: now,
		approvedBy: 'fixture',
	}
	const operation: OperationRecord = {
		id: operationId,
		changeId,
		revisionId,
		kind: 'sliceImplement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: now,
	}
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: now,
	})
	await store.insertImmutable(revisionSchema, revision)
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: now,
	})
	progress('operation-admitted', { operationId, sourceSha, storagePath })
	yield 'operation-admitted'
	progress('worktree-prepare-start')
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: [] })
	workspacePath = prepared.worktreePath
	progress('worktree-prepared', { workspacePath })
	yield 'worktree-prepared'
	const firstAttempt = {
		id: randomUUID(),
		changeId,
		operationId,
		ordinal: '1',
		budget: '0',
		consumedAt: now,
		recoveryEpisodeId: null,
		reworkEpisodeId: null,
		grantId: null,
	}
	const firstSource =
		"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));fs.writeFileSync('README.md','candidate source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','candidate source']);o.verdict='ready';o.notes='Committed first Candidate.';fs.writeFileSync(p,JSON.stringify(o))"
	const first = await runOwnedExecution({
		store,
		git,
		operation,
		attempt: firstAttempt,
		workspacePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		destinationKey: `failure-recovery-${operationId}`,
		instructions: 'Produce the candidate before verification.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async (cwd) =>
			Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${sourceSha}..HEAD`])).stdout.trim()),
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'Produce the candidate before verification.',
			contextSnapshot: {},
			configIdentity: 'failure-recovery-fixture',
			configuredInputSelection: [],
			launch: ({ outputPath }) => launchNodeWriter({ outputPath, cwd: workspacePath!, source: firstSource }),
		}),
	})
	progress('initial-producer-complete', {
		outcome: first.execution.outcome,
		candidateId: first.candidate?.id ?? null,
	})
	if (!first.candidate)
		throw new Error(
			`Real initial S3 producer did not admit Candidate: ${first.execution.outcome}; ${String(first.execution.metadata.outputReason)}`,
		)
	const currentOperation = await store.read(operationSchema, operationId)
	if (!currentOperation) throw new Error('Current Operation missing after S3 writer.')
	yield 'producer-stopped'
	progress('initial-gate-start')
	const failedGate = await runCandidateGates({
		store,
		candidateId: first.candidate.id,
		attemptId: String(first.execution.metadata.attemptId),
		step: 'implement',
		projectRoot: repo.root,
		workspace: workspacePath,
	})
	if (failedGate.gate.status !== 'failed' || !failedGate.failureEvidence)
		throw new Error('Fixture did not produce persisted failed Gate evidence.')
	progress('initial-gate-complete', { gateId: failedGate.gate.id, status: failedGate.gate.status })
	return {
		repo,
		storageRoot,
		store,
		git,
		sourceSha,
		operation: currentOperation,
		workspacePath,
		candidateId: first.candidate.id,
		resourceId: first.resource.id,
		firstAttemptId: firstAttempt.id,
		failedGate,
		planId: randomUUID(),
		recoveryAttemptId: randomUUID(),
		launches: 0,
		correction: null,
	}
}

async function recoverObserved(args: Parameters<typeof recoverFailedGate>[0]) {
	const startedAt = performance.now()
	progress('recover-start', { planId: args.planId })
	const deadline = setTimeout(
		() =>
			progress('recover-budget-exceeded', { planId: args.planId, callElapsedMs: performance.now() - startedAt }),
		5000,
	)
	try {
		const outcome = await recoverFailedGate({ ...args, signal: lifetime!.signal })
		const callElapsedMs = performance.now() - startedAt
		progress('recover-complete', { ...outcome, callElapsedMs })
		if (process.env.TROWEL_FAILURE_RECOVERY_PROGRESS === '1') {
			const view = await args.store.readOperationView(args.operation.id)
			progress('recover-boundary-readback', {
				planId: args.planId,
				assessments: view?.assessments.map((row) => ({ id: row.id, role: row.role })),
				attempts: view?.attempts,
				episodes: view?.failureEpisodes,
				executions: view?.executions.map((row) => ({
					id: row.id,
					outcome: row.outcome,
					attemptId: row.metadata.attemptId,
				})),
				gates: view?.gates.map((row) => ({
					id: row.id,
					candidateId: row.candidateId,
					step: row.step,
					status: row.status,
				})),
				receipts: view?.receipts.map((row) => ({
					id: row.id,
					kind: row.kind,
					payload: row.kind === 'failure-attempt-planned' ? row.payload : undefined,
				})),
			})
		}
		// Replay prerequisites cannot hide a >5s production call inside a 10s hook.
		if (callElapsedMs > 5000)
			throw new Error(`recoverFailedGate exceeded its unchanged 5000ms call budget (${callElapsedMs}ms).`)
		return outcome
	} catch (error) {
		progress('recover-error', {
			callElapsedMs: performance.now() - startedAt,
			error: error instanceof Error ? error.message : String(error),
		})
		throw error
	} finally {
		clearTimeout(deadline)
	}
}

describe('gate classifier to corrective execution', () => {
	beforeEach(() => {
		setup = prepareFixture()
	})
	for (const stage of [
		'repo-created',
		'operation-admitted',
		'worktree-prepared',
		'producer-stopped',
		'gate-stopped',
	]) {
		beforeEach(async (context) => {
			if (context.signal.aborted) return
			const result = await setup!.next()
			if (stage === 'gate-stopped') {
				if (!result.done) throw new Error('Private failed-Gate fixture did not finish.')
				fixture = result.value
			} else if (result.done || result.value !== stage) throw new Error(`Fixture did not finish ${stage}.`)
		})
	}
	beforeEach(async (context) => {
		if (
			context.task.name === 'reopened durable plan reconciliation does not invoke a second correction' ||
			context.task.name.startsWith('closed recovery replay ')
		)
			await correctFixture()
	})

	testOwned('produces a real source-bound S3 Candidate and persisted failed Gate', async () => {
		if (!fixture) throw new Error('Private failed-Gate fixture missing.')
		expect(fixture.failedGate.gate).toMatchObject({ status: 'failed', candidateId: fixture.candidateId })
		expect((await fixture.store.list(candidateSchema)).map((row) => row.id)).toEqual([fixture.candidateId])
		expect((await fixture.store.list(attemptSchema)).map((row) => row.id)).toEqual([fixture.firstAttemptId])
	})

	const replayArgs = async (f: Fixture): Promise<Parameters<typeof recoverFailedGate>[0]> => {
		const candidate = await f.store.read(candidateSchema, f.candidateId)
		const resource = await f.store.read(resourceSchema, f.resourceId)
		if (!candidate || !resource) throw new Error('Original producer disappeared.')
		return {
			store: f.store,
			git: f.git,
			projectRoot: f.repo.root,
			operation: f.operation,
			candidate,
			resource,
			workspacePath: f.workspacePath,
			failureGate: f.failedGate,
			failureEvidence: f.failedGate.failureEvidence!,
			planId: f.planId,
			attemptId: f.recoveryAttemptId,
			instructions: 'Recover the exact failed Gate.',
			contextSnapshot: {},
			commitCount: async () => 1,
			buildLaunch: () => async () => {
				throw new Error('Unexpected replacement launch')
			},
			runClassifier: async () => {
				throw new Error('Unexpected classifier launch')
			},
		}
	}

	for (const field of ['attemptId', 'grantId', 'planId'] as const)
		testOwned(`closed recovery replay refuses changed ${field}`, async () => {
			const f = fixture!,
				args = await replayArgs(f),
				before = await readFile(path.join(f.storageRoot, 'workflow.json'))
			const result = await recoverObserved({ ...args, [field]: randomUUID() })
			expect(result.status).not.toBe('corrected')
			expect(await readFile(path.join(f.storageRoot, 'workflow.json'))).toEqual(before)
			expect(f.launches).toBe(1)
		})

	testOwned('closed recovery replay preserves success after later committed source advances', async () => {
		const f = fixture!,
			args = await replayArgs(f)
		await writeFile(path.join(f.workspacePath, 'README.md'), 'later source\n')
		await exec('git', ['-C', f.workspacePath, 'add', 'README.md'])
		await exec('git', ['-C', f.workspacePath, 'commit', '-q', '-m', 'later fixture source'])
		const before = await readFile(path.join(f.storageRoot, 'workflow.json'))
		const result = await recoverObserved(args)
		expect(result).toMatchObject({
			status: 'corrected',
			assessmentId: f.correction!.assessmentId,
			candidateId: f.correction!.candidateId,
			gateId: f.correction!.gateId,
		})
		expect(await readFile(path.join(f.storageRoot, 'workflow.json'))).toEqual(before)
		expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toBe('later source\n')
	})

	testOwned('closed recovery replay refuses competing incomplete closure history', async () => {
		const f = fixture!,
			args = await replayArgs(f)
		await f.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: f.operation.changeId,
			operationId: f.operation.id,
			kind: 'failure-episode-closed',
			sourceId: f.sourceSha,
			baseId: f.sourceSha,
			payload: { episodeId: f.correction!.episodeId, gateId: f.correction!.gateId },
			createdAt: new Date().toISOString(),
		})
		const before = await readFile(path.join(f.storageRoot, 'workflow.json'))
		expect(await recoverObserved(args)).toMatchObject({ status: 'reconcile' })
		expect(await readFile(path.join(f.storageRoot, 'workflow.json'))).toEqual(before)
	})

	testOwned('closed recovery replay refuses a competing classifier authorization', async () => {
		const f = fixture!,
			args = await replayArgs(f)
		const authorization = (await f.store.readHistory(receiptSchema)).find(
			(row) => row.kind === 'failure-recovery-authorized',
		)!
		await f.store.insertImmutable(receiptSchema, { ...authorization, id: randomUUID() })
		const before = await readFile(path.join(f.storageRoot, 'workflow.json'))
		expect(await recoverObserved(args)).toMatchObject({ status: 'reconcile' })
		expect(await readFile(path.join(f.storageRoot, 'workflow.json'))).toEqual(before)
	})

	testOwned('rejects forged caller failure evidence before classifier or allowance consumption', async () => {
		const f = fixture!,
			args = await replayArgs(f),
			before = await readFile(path.join(f.storageRoot, 'workflow.json'))
		const forged = { ...args.failureEvidence, finalAdmission: { admissible: true, reason: 'caller invented' } }
		expect(
			await recoverObserved({
				...args,
				failureEvidence: forged,
				failureGate: { ...f.failedGate, failureEvidence: forged },
			}),
		).toMatchObject({ status: 'human' })
		expect(await f.store.list(failureEpisodeSchema)).toEqual([])
		expect(await readFile(path.join(f.storageRoot, 'workflow.json'))).toEqual(before)
	})

	testOwned('invalid recovery identifiers fail before classifier or state writes', async () => {
		const f = fixture!,
			args = await replayArgs(f),
			before = await readFile(path.join(f.storageRoot, 'workflow.json'))
		expect(await recoverObserved({ ...args, planId: 'not-a-uuid' })).toMatchObject({ status: 'reconcile' })
		expect(await readFile(path.join(f.storageRoot, 'workflow.json'))).toEqual(before)
	})

	for (const response of [
		{ exitCode: 7, raw: null },
		{
			exitCode: 0,
			raw: '{"cause":"inconclusive","evidence":[],"proposal":"human","explanation":"No safe repair"}',
		},
		{ exitCode: 0, raw: 'invalid json' },
		{ exitCode: 0, raw: null },
		...[
			{ cause: 'process', proposal: 'retry' },
			{ cause: 'protocol', proposal: 'retry' },
			{ cause: 'configuration', proposal: 'repair' },
			{ cause: 'unsupported', proposal: 'repair' },
			{ cause: 'source', proposal: 'revision' },
		].map((report) => ({
			exitCode: 0,
			raw: JSON.stringify({ ...report, evidence: [], explanation: 'Unsupported automatic boundary.' }),
		})),
	])
		testOwned(
			`classifier refusal ${response.exitCode}/${response.raw} does not consume or launch correction`,
			async () => {
				const f = fixture!,
					args = await replayArgs(f)
				let launches = 0
				const configPath = path.join(f.repo.root, '.trowel', 'config.json')
				const configBefore = await readFile(configPath)
				const sourceBefore = await f.git.resolveRef('HEAD', f.workspacePath)
				const outcome = await recoverObserved({
					...args,
					runClassifier: async () => response,
					buildLaunch: () => async () => {
						launches++
						throw new Error('Refused classifier cannot launch')
					},
				})
				expect(outcome).toMatchObject({ status: 'human' })
				expect(launches).toBe(0)
				expect(await f.store.list(failureEpisodeSchema)).toEqual([])
				expect(
					(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'failure-attempt-planned'),
				).toEqual([])
				expect(await f.store.list(attemptSchema)).toHaveLength(1)
				expect(await readFile(configPath)).toEqual(configBefore)
				expect(await f.git.resolveRef('HEAD', f.workspacePath)).toBe(sourceBefore)
			},
		)

	testOwned('zero configured recovery allowance never launches a correction', async () => {
		const f = fixture!,
			args = await replayArgs(f)
		const configPath = path.join(f.repo.root, '.trowel', 'config.json')
		const config = JSON.parse(await readFile(configPath, 'utf8'))
		await writeFile(
			configPath,
			JSON.stringify({ ...config, work: { ...config.work, recovery: { maxAttempts: 0 } } }),
		)
		expect(
			await recoverObserved({
				...args,
				runClassifier: async (_invocation, evidence) => ({
					exitCode: 0,
					raw: JSON.stringify({
						cause: 'gate',
						proposal: 'repair',
						explanation: 'failure',
						evidence: [`gate:${evidence.gateId}`, `execution:${evidence.executionId}`],
					}),
				}),
			}),
		).toMatchObject({ status: 'human' })
		expect(await f.store.list(failureEpisodeSchema)).toMatchObject([{ used: '0', limit: '0', open: true }])
		expect(await f.store.list(attemptSchema)).toHaveLength(1)
	})

	const correctFixture = async (options: { reassess?: Parameters<typeof recoverFailedGate>[0]['reassess'] } = {}) => {
		if (!fixture) throw new Error('Private failed-Gate fixture missing.')
		const f = fixture
		const candidate = await f.store.read(candidateSchema, f.candidateId)
		const resource = await f.store.read(resourceSchema, f.resourceId)
		if (!candidate) throw new Error('Original S3 Candidate disappeared.')
		if (!resource) throw new Error('Original S3 Resource disappeared.')
		const correctionSource =
			"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));fs.writeFileSync('README.md','corrected source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','corrected source']);o.verdict='ready';o.notes='Committed correction.';fs.writeFileSync(p,JSON.stringify(o))"
		const outcome = await recoverObserved({
			store: f.store,
			git: f.git,
			projectRoot: f.repo.root,
			operation: f.operation,
			candidate,
			resource,
			workspacePath: f.workspacePath,
			failureGate: f.failedGate,
			failureEvidence: f.failedGate.failureEvidence!,
			planId: f.planId,
			attemptId: f.recoveryAttemptId,
			instructions: 'Correct only the observed verification failure.',
			contextSnapshot: { fixture: 'real-failure-recovery' },
			commitCount: async (cwd) =>
				Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${f.sourceSha}..HEAD`])).stdout.trim()),
			buildLaunch: () => {
				progress('dispatch-selection-built')
				return async ({ outputPath }: { outputPath: string }) => {
					progress('corrective-launch-boundary')
					f.launches += 1
					return launchNodeWriter({ outputPath, cwd: f.workspacePath, source: correctionSource })
				}
			},
			runClassifier: async (
				invocation: { role: string; assessmentContext: { scope: { kind: string; gateId?: string } } },
				evidence: GateFailureEvidence,
			) => {
				progress('classifier-callback', { gateId: evidence.gateId, executionId: evidence.executionId })
				expect(invocation.role).toBe('classifier')
				expect(invocation.assessmentContext.scope).toMatchObject({ kind: 'gate', gateId: f.failedGate.gate.id })
				return {
					exitCode: 0,
					raw: JSON.stringify({
						cause: 'gate',
						evidence: [`gate:${evidence.gateId}`, `execution:${evidence.executionId}`],
						proposal: 'repair',
						explanation: 'The persisted verification command rejected the current Candidate.',
					}),
				}
			},
			now: () => new Date().toISOString(),
			reassess: options.reassess,
		})
		if (outcome.status !== 'corrected') {
			if (options.reassess) return outcome
			throw new Error(`Corrective path did not complete: ${outcome.status} ${outcome.reason}`)
		}
		f.correction = {
			episodeId: outcome.episodeId,
			executionId: outcome.executionId,
			candidateId: outcome.candidateId,
			gateId: outcome.gateId,
			assessmentId: outcome.assessmentId,
		}
		expect(f.launches).toBe(1)
		expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toBe('corrected source\n')
		expect(await exec('git', ['-C', f.workspacePath, 'show', '-s', '--format=%s', 'HEAD'])).toMatchObject({
			stdout: 'corrected source\n',
		})
		expect(await f.store.read(candidateSchema, outcome.candidateId)).toMatchObject({
			id: outcome.candidateId,
			sourceSha: await f.git.resolveRef('HEAD', f.workspacePath),
			baseSha: f.sourceSha,
		})
		expect(await f.store.read(executionSchema, outcome.executionId)).toMatchObject({
			outcome: 'completed:ready',
			metadata: { attemptId: f.recoveryAttemptId, candidateId: outcome.candidateId },
		})
		expect(await f.store.read(gateSchema, outcome.gateId)).toMatchObject({
			candidateId: outcome.candidateId,
			step: 'repair',
			status: 'passed',
		})
		expect(await f.store.list(attemptSchema)).toHaveLength(2)
		expect(await f.store.list(failureEpisodeSchema)).toMatchObject([{ used: '1', limit: '1', open: false }])
		expect(
			(await f.store.readHistory(receiptSchema)).some(
				(receipt) => receipt.id === f.planId && receipt.kind === 'failure-attempt-planned',
			),
		).toBe(true)
		return outcome
	}

	testOwned('runs one actual corrective writer after exact classifier admission and verifies its Candidate', () =>
		correctFixture(),
	)

	testOwned('new correction findings keep the same consumed recovery episode open', async () => {
		const f = fixture!
		const outcome = await correctFixture({
			reassess: async (produced) => {
				const { runReadOnlyAssessment } = await import('./assessment.ts')
				const { persistAssessmentReportFindings } = await import('./findings.ts')
				const audit = await runReadOnlyAssessment({
					store: f.store,
					git: f.git,
					changeId: f.operation.changeId,
					operationId: f.operation.id,
					candidateId: produced.candidate!.id,
					resourceId: produced.resource.id,
					workspacePath: f.workspacePath,
					role: 'audit',
					runRole: async () => ({
						exitCode: 0,
						raw: '{"result":"findings","summary":"new issue","findings":[{"title":"Follow-up","detail":"Still unresolved","severity":"issue","paths":["README.md"]}]}',
					}),
				})
				expect(
					await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id }),
				).toHaveLength(1)
				return false
			},
		})
		expect(outcome).toMatchObject({ status: 'held' })
		expect(await f.store.list(failureEpisodeSchema)).toMatchObject([{ used: '1', limit: '1', open: true }])
		expect(
			(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'failure-attempt-planned'),
		).toHaveLength(1)
		expect(
			(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'failure-episode-closed'),
		).toEqual([])
		expect(f.launches).toBe(1)
	})

	testOwned('reopened durable plan reconciliation does not invoke a second correction', async () => {
		if (!fixture) throw new Error('Failed-Gate fixture missing.')
		const f = fixture
		if (f.correction === null) throw new Error('Successful actual correction was not produced by the prior stage.')
		const correction = f.correction
		await f.store.close()
		f.store = await WorkflowStore.open({
			filePath: path.join(f.storageRoot, 'workflow.json'),
			projectRoot: f.repo.root,
			projectId: 'failure-recovery-integration',
		})
		const executionsBefore = await f.store.readHistory(executionSchema)
		const candidate = await f.store.read(candidateSchema, f.candidateId)
		const reopenedResource = await f.store.read(resourceSchema, f.resourceId)
		if (!candidate) throw new Error('Reopened original Candidate missing.')
		if (!reopenedResource) throw new Error('Reopened original Resource missing.')
		const replay = await recoverObserved({
			store: f.store,
			git: f.git,
			projectRoot: f.repo.root,
			operation: f.operation,
			candidate,
			resource: reopenedResource,
			workspacePath: f.workspacePath,
			failureGate: f.failedGate,
			failureEvidence: f.failedGate.failureEvidence!,
			planId: f.planId,
			attemptId: f.recoveryAttemptId,
			instructions: 'Do not redispatch a consumed recovery plan.',
			contextSnapshot: {},
			commitCount: async () => 1,
			buildLaunch: () => async () => {
				f.launches += 1
				throw new Error('replay must not launch')
			},
			runClassifier: async () => {
				throw new Error('replay must not rerun classifier')
			},
		})
		expect(replay).toMatchObject({
			status: 'corrected',
			planId: f.planId,
			episodeId: correction.episodeId,
			executionId: correction.executionId,
			candidateId: correction.candidateId,
			gateId: correction.gateId,
		})
		expect(f.launches).toBe(1)
		expect(await f.store.readHistory(executionSchema)).toEqual(executionsBefore)
	})
})
