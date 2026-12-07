import type { ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { appendFile, cp, lstat, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'

import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from 'vitest'

import {
	attemptSchema,
	candidateSchema,
	executionSchema,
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
import { observeCurrentAssessmentSource, runReadOnlyAssessment } from './assessment.ts'
import { readProducerTransportChain } from './execution-transports.ts'
import {
	prepareOwnedWorktree,
	continueOwnedExecution,
	resolveActualExecutionWorkspaceBinding,
	runOwnedExecution,
	type OwnedExecutionArgs,
	type OwnedExecutionResult,
	type RetainedCandidateEntry,
} from './execution.ts'
import { runCandidateGates } from './gates.ts'
import {
	assertStopAcknowledged,
	readNeverLaunchedCessation,
	readNeverLaunchedHistory,
	readWriterClaim,
	reconcileWriterClaims,
} from './ownership.ts'
import { ensureFailureEpisode, prepareRecoveryAttempt } from './recovery.ts'
import { resolveExecutionLaunchSelection } from './turn.ts'

type Scenario =
	| 'normal-new'
	| 'same-attempt'
	| 'missing-input'
	| 'empty'
	| 'copied'
	| 'fresh-harness'
	| 'store-drift'
	| 'input-selection'
	| 'source-edit'
	| 'foreign-producer'
	| 'old-transport'
	| 'new-transport'
	| 'late-config'
type Fixture = {
	root: string
	storageRoot: string
	store: WorkflowStore
	git: ReturnType<typeof createRepoGit>
	operation: OperationRecord
	workspacePath: string
	sourceSha: string
	first: OwnedExecutionResult
	args: OwnedExecutionArgs
	entry: RetainedCandidateEntry
	input: string[]
	config: Record<string, unknown>
	launches: number
	selected: string | null
}
type Owner = {
	pending: Set<Promise<unknown>>
	children: Array<{ child: ChildProcess; close: Promise<unknown> }>
	cleanups: Array<() => Promise<void>>
	signal: AbortSignal
}
let seed: Awaited<ReturnType<typeof setupTestRepo>> | null = null
let pendingSeed: Promise<void> | null = null
let owner: Owner | null = null
let fixture: Fixture | null = null
let setup: AsyncGenerator<string, Fixture> | null = null
let drain: Promise<void> = Promise.resolve()
async function progress(phase: string, evidence: Record<string, unknown> = {}) {
	if (process.env.RETAINED_PROGRESS)
		await appendFile(
			process.env.RETAINED_PROGRESS,
			JSON.stringify({ phase, at: performance.now(), ...evidence }) + '\n',
		)
}

function owned<T>(fn: () => Promise<T>): Promise<T> {
	const current = owner
	if (!current || current.signal.aborted) throw new Error('Retained execution scenario has no live owner.')
	const work = Promise.resolve().then(fn)
	current.pending.add(work)
	void work.then(
		() => current.pending.delete(work),
		() => current.pending.delete(work),
	)
	return work
}
async function writer(outputPath: string, cwd: string, text: string) {
	const current = owner
	if (!current || current.signal.aborted) throw new Error('Aborted scenario cannot launch a writer.')
	const { spawnHarness, waitForChildClose, waitForChildExit } = await import('../harnesses/process.ts')
	const script =
		"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],text=process.argv[2],o=JSON.parse(fs.readFileSync(p,'utf8'));fs.writeFileSync('README.md',text);cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','retained candidate fixture']);o.verdict='ready';o.notes='Committed real fixture source.';fs.writeFileSync(p,JSON.stringify(o))"
	const child = spawnHarness(process.execPath, ['-e', script, outputPath, text], {
		cwd,
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	const close = waitForChildClose(child).then(() => {
		if (!child.stdout?.readableEnded || !child.stderr?.readableEnded)
			throw new Error('Writer close did not acknowledge both streams.')
	})
	current.children.push({ child, close })
	void close.catch(() => undefined)
	child.stdout?.resume()
	child.stderr?.resume()
	child.stdin?.end()
	return { child, waitForExit: waitForChildExit(child) }
}

beforeAll(() => {
	pendingSeed = (async () => {
		seed = await setupTestRepo({ prefix: 'retained-execution-seed-' })
	})()
	return pendingSeed
})
afterAll(async () => {
	try {
		await pendingSeed
		await drain
	} finally {
		await seed?.cleanup()
	}
})
beforeEach(async (context) => {
	await drain
	if (owner || fixture || setup) throw new Error('Prior retained execution owner did not drain.')
	owner = { pending: new Set(), children: [], cleanups: [], signal: context.signal }
})
afterEach(() => {
	const current = owner
	if (!current) return drain
	drain = (async () => {
		while (current.pending.size) await Promise.allSettled([...current.pending])
		const closed = await Promise.allSettled(current.children.map((item) => item.close))
		const errors = closed.flatMap((item) => (item.status === 'rejected' ? [item.reason] : []))
		try {
			await setup?.return(undefined as never)
		} catch (error) {
			errors.push(error)
		}
		for (const cleanup of current.cleanups.reverse())
			try {
				await cleanup()
			} catch (error) {
				errors.push(error)
			}
		owner = null
		fixture = null
		setup = null
		if (errors.length) throw new AggregateError(errors, 'Retained execution teardown preserved uncertain paths.')
	})()
	return drain
})

async function* prepare(scenario: Scenario, splitPlan = false): AsyncGenerator<string, Fixture> {
	if (!owner || !seed) throw new Error('Private owner/seed missing.')
	const current = owner
	let root: string | null = null,
		storageRoot: string | null = null,
		workspacePath: string | null = null
	let store: WorkflowStore | null = null
	current.cleanups.push(async () => {
		let uncertain = false
		if (store) {
			uncertain = (await store.list(resourceSchema)).some((row) => row.state !== 'released')
			await store.close()
		}
		if (
			(await Promise.allSettled(current.children.map((item) => item.close))).some(
				(item) => item.status === 'rejected',
			)
		)
			throw new Error(
				`Preserved private retained fixture after failed child acknowledgment: ${root}; ${storageRoot}`,
			)
		if (uncertain) {
			// eslint-disable-next-line no-console -- Expected refusal leaves exact durable claim/evidence; never force-delete it.
			console.info(`Preserved private retained fixture with reserved/held Resource: ${root}; ${storageRoot}`)
			return
		}
		if (root && workspacePath) await exec('git', ['-C', root, 'worktree', 'remove', '--force', workspacePath])
		if (root) await rm(root, { recursive: true, force: true })
		if (storageRoot) await rm(storageRoot, { recursive: true, force: true })
	})
	root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'retained-execution-'))
	await cp(seed.root, root, { recursive: true })
	root = await realpath(root)
	for (const relative of ['README.md', '.git/config']) {
		const actual = await lstat(path.join(root, relative)),
			pristine = await lstat(path.join(seed.root, relative))
		expect([actual.dev, actual.ino]).not.toEqual([pristine.dev, pristine.ino])
		expect(actual.nlink).toBe(1)
	}
	yield 'private-repo'
	storageRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'retained-store-'))
	const storagePath = path.join(storageRoot, 'workflow.json')
	const input =
		scenario === 'copied' || scenario === 'input-selection' || scenario === 'missing-input'
			? ['.env.retained-fixture']
			: []
	if (input.length) {
		await writeFile(path.join(root, '.env.retained-fixture'), 'synthetic copied input\n')
		const exclude = path.join(root, '.git', 'info', 'exclude')
		await writeFile(exclude, `${await readFile(exclude, 'utf8')}\n.env.retained-fixture\n`)
	}
	await mkdir(path.join(root, '.trowel'), { recursive: true })
	const config: Record<string, unknown> = {
		storage: { type: 'json', path: storagePath },
		harness: { type: 'claude', model: 'H1' },
		turn: { copyToWorktree: input, maxConcurrent: 1 },
		work: { gate: ['test "$(cat README.md)" = "corrected source"'] },
	}
	await writeFile(path.join(root, '.trowel', 'config.json'), JSON.stringify(config))
	await exec('git', ['-C', root, 'add', '.trowel/config.json'])
	await exec('git', ['-C', root, 'commit', '-q', '-m', 'retained fixture config'])
	const git = createRepoGit(root),
		sourceSha = await git.resolveRef('HEAD', root)
	const now = new Date().toISOString(),
		operationId = randomUUID(),
		revisionId = randomUUID(),
		branch = `retained-${operationId}`
	await exec('git', ['-C', root, 'branch', branch, sourceSha])
	store = await WorkflowStore.open({
		filePath: storagePath,
		projectRoot: root,
		projectId: 'retained-execution',
		initialize: true,
	})
	const operation: OperationRecord = {
		id: operationId,
		changeId: '1',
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
	await store.admitChange(
		{
			id: '1',
			title: 'Retained dispatch',
			body: 'Real retained fixture.',
			targetBranch: 'main',
			changeBranch: branch,
			createdAt: now,
			closedAt: null,
			activeRevisionId: revisionId,
			materialization: {},
		},
		{
			id: randomUUID(),
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		},
	)
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: now,
		approvedBy: 'fixture',
	})
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId: '1',
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: now,
	})
	yield 'admitted'
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: input })
	workspacePath = prepared.worktreePath
	yield 'prepared'
	const firstAttempt = {
		id: randomUUID(),
		changeId: '1',
		operationId,
		ordinal: '1',
		budget: '0',
		consumedAt: now,
		recoveryEpisodeId: null,
		reworkEpisodeId: null,
		grantId: null,
	}
	const first = await runOwnedExecution({
		store,
		git,
		operation,
		attempt: firstAttempt,
		workspacePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		destinationKey: operationId,
		instructions: 'Produce failed Candidate.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async (cwd) =>
			Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${sourceSha}..HEAD`])).stdout.trim()),
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'Produce failed Candidate.',
			contextSnapshot: {},
			configIdentity: 'fixture',
			configuredInputSelection: input,
			launch: ({ outputPath }) => writer(outputPath, workspacePath!, 'candidate source\n'),
		}),
	})
	if (!first.candidate) throw new Error(`Actual producer failed: ${first.execution.outcome}`)
	yield 'producer'
	const failed = await runCandidateGates({
		store,
		candidateId: first.candidate.id,
		attemptId: firstAttempt.id,
		step: 'implement',
		projectRoot: root,
		workspace: workspacePath,
	})
	if (failed.gate.status !== 'failed') throw new Error('Actual Gate did not fail.')
	yield 'failed-gate'
	const assessment = await runReadOnlyAssessment({
		store,
		git,
		changeId: '1',
		operationId,
		candidateId: first.candidate.id,
		resourceId: first.resource.id,
		role: 'classifier',
		workspacePath,
		context: { kind: 'gate', gateId: failed.gate.id, phase: 'implement' },
		runRole: async () => ({
			exitCode: 0,
			raw: JSON.stringify({
				cause: 'gate',
				evidence: [`gate:${failed.gate.id}`, `execution:${failed.executionId}`],
				proposal: 'repair',
				explanation: 'Persisted command rejected source.',
			}),
		}),
	})
	yield 'classifier'
	const episode = await ensureFailureEpisode({
		store,
		changeId: '1',
		operationId,
		revisionId,
		kind: 'recovery',
		projectMaxAttempts: 1,
		failure: { kind: 'gate', id: failed.gate.id },
	})
	yield 'episode'
	const plan = await prepareRecoveryAttempt({
		store,
		changeId: '1',
		operationId,
		revisionId,
		kind: 'recovery',
		episodeId: episode.id,
		expectedUsed: episode.used,
		planId: randomUUID(),
		attemptId: randomUUID(),
		failure: { kind: 'gate', id: failed.gate.id },
	})
	if (splitPlan) yield 'plan'
	const bound = await observeCurrentAssessmentSource({ store, assessmentId: assessment.assessment.id, git })
	if (splitPlan) yield 'binding'
	const entry: RetainedCandidateEntry = {
		kind: 'retained-candidate',
		candidateId: first.candidate.id,
		producerExecutionId: first.execution.id,
		producerResourceId: first.resource.id,
		candidateReceiptId: bound.bindings.producerCandidateReceipt.id,
		producerTerminalReceiptId: bound.bindings.producerTerminalReceipt.id,
		planId: plan.planId,
		assessmentId: assessment.assessment.id,
		assessmentReceiptId: assessment.receipt.id,
	}
	const currentOperation = await store.read(operationSchema, operationId)
	if (!currentOperation) throw new Error('Actual Operation missing.')
	const f: Fixture = {
		root,
		storageRoot,
		store,
		git,
		operation: currentOperation,
		workspacePath,
		sourceSha,
		first,
		entry,
		input,
		config,
		launches: 0,
		selected: null,
		args: {
			store,
			git,
			operation: currentOperation,
			attempt: plan.attempt,
			retainedCandidate: entry,
			workspacePath,
			destinationKey: operationId,
			instructions: 'Correct failed Candidate.',
			contextSnapshot: {},
			maxConcurrent: 1,
			commitCount: async (cwd) =>
				Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${sourceSha}..HEAD`])).stdout.trim()),
			beforeDispatch: () => progress('before-reservation', { scenario }),
			resolveSelection: async () => {
				await progress('selection-entry', { scenario })
				if (scenario === 'fresh-harness')
					await writeFile(
						path.join(root!, '.trowel', 'config.json'),
						JSON.stringify({ ...config, harness: { type: 'claude', model: 'H2' } }),
					)
				const selection = await resolveExecutionLaunchSelection({
					owningProjectRoot: root!,
					operation: 'sliceImplement',
					instructions: 'Correct failed Candidate.',
					contextSnapshot: {},
					buildLaunch: ({ harness }) => {
						f.selected = harness.model
						return async ({ outputPath }) => {
							await progress('actual-child-launch', { scenario })
							f.launches += 1
							return writer(outputPath, workspacePath!, 'corrected source\n')
						}
					},
				})
				return {
					...selection,
					beforeRetainedLaunch: async (launch) => {
						await progress('before-retained-launch', {
							scenario,
							resourceId: launch.resourceId,
							outputPath: launch.transport.path,
						})
						if (scenario === 'new-transport' && launch)
							await writeFile(launch.transport.path, 'tampered new transport')
						if (scenario === 'late-config')
							await writeFile(
								path.join(root!, '.trowel', 'config.json'),
								JSON.stringify({ ...config, harness: { type: 'claude', model: 'H3' } }),
							)
					},
				}
			},
		},
	}
	return f
}

describe('retained admission refusal contracts', () => {
	beforeEach(() => {
		setup = prepare('empty', true)
	})
	for (const stage of [
		'private-repo',
		'admitted',
		'prepared',
		'producer',
		'failed-gate',
		'classifier',
		'episode',
		'plan',
		'binding',
		'classifier-plan',
	])
		beforeEach(() =>
			owned(async () => {
				await progress('inverse-setup-start', { stage })
				const step = await setup!.next()
				await progress('inverse-setup-complete', { stage })
				if (stage === 'classifier-plan') {
					if (!step.done) throw new Error('Classifier/plan setup did not finish.')
					fixture = step.value
				} else if (step.done || step.value !== stage) throw new Error(`Fixture did not finish ${stage}.`)
			}),
		)

	test('final callback stop yields zero launch and exact immutable never-launched held terminal', () =>
		owned(async () => {
			if (!fixture) throw new Error('Owned retained fixture missing.')
			const f = fixture,
				resolve = f.args.resolveSelection
			const childrenBefore = owner!.children.length,
				listenersBefore = process.listenerCount('SIGINT')
			let control: 'running' | 'stopping' = 'running',
				callbackCount = 0
			f.args.checkControl = async () => control
			f.args.resolveSelection = async () => {
				const selection = await resolve()
				return {
					...selection,
					beforeRetainedLaunch: async (launch) => {
						await selection.beforeRetainedLaunch?.(launch)
						callbackCount += 1
						control = 'stopping'
					},
				}
			}
			const started = performance.now()
			await expect(runOwnedExecution(f.args)).rejects.toThrow(/final launch fence/)
			const callMs = performance.now() - started
			await progress('inverse-refusal-complete', { callMs, root: f.root, storageRoot: f.storageRoot })
			expect(callMs).toBeLessThanOrEqual(5000)
			expect(callbackCount).toBe(1)
			expect(f.launches).toBe(0)
			expect(owner!.children.length).toBe(childrenBefore)
			expect(process.listenerCount('SIGINT')).toBe(listenersBefore)
			const executions = (await f.store.readHistory(executionSchema)).filter(
				(e) => e.metadata.attemptId === f.args.attempt.id,
			)
			expect(executions).toHaveLength(1)
			const execution = executions[0]!
			const resources = (await f.store.list(resourceSchema)).filter((r) => r.executionId === execution.id)
			expect(resources).toHaveLength(1)
			const resource = resources[0]!
			const evidence = {
				kind: 'never-launched',
				launchInvoked: false,
				childHandleObserved: false,
				childExitObserved: false,
				streamsCreated: false,
			}
			expect(execution.outcome).toBe('never-launched')
			expect(execution.metadata.cessationEvidence).toEqual(evidence)
			expect(execution.metadata.candidateId).toBeUndefined()
			expect(resource).toMatchObject({
				changeId: f.operation.changeId,
				operationId: f.operation.id,
				state: 'held',
				ownerInvocationId: execution.metadata.invocationId,
				path: f.workspacePath,
				metadata: {
					cessationEvidence: evidence,
					claim: {
						phase: 'stopped',
						executionId: execution.id,
						attemptId: f.args.attempt.id,
						originalExitObserved: false,
						stdoutClosed: false,
						stderrClosed: false,
					},
				},
			})
			const receipts = await f.store.readHistory(receiptSchema)
			const terminals = receipts.filter(
				(r) => r.kind === 'execution-terminal' && r.payload.executionId === execution.id,
			)
			const stops = receipts.filter(
				(r) => r.kind === 'execution-resource-stopped' && r.payload.executionId === execution.id,
			)
			expect(terminals).toHaveLength(1)
			expect(stops).toHaveLength(1)
			expect(terminals[0]).toMatchObject({
				changeId: f.operation.changeId,
				operationId: f.operation.id,
				sourceId: f.operation.expectedSource,
				baseId: f.operation.expectedBase,
				payload: {
					executionId: execution.id,
					resourceId: resource.id,
					invocationId: resource.ownerInvocationId,
					attemptId: f.args.attempt.id,
					noChildLaunched: true,
					originalExitObserved: false,
					cessationEvidence: evidence,
					candidateId: null,
				},
			})
			expect(stops[0]!.payload.stopReceiptId).toBe(terminals[0]!.id)
			expect((resource.metadata.claim as Record<string, unknown>).stopReceiptId).toBe(terminals[0]!.id)
			expect(await f.store.read(executionSchema, execution.id)).toEqual(execution)
			expect(await f.store.read(resourceSchema, resource.id)).toEqual(resource)
			expect(await f.store.list(attemptSchema)).toHaveLength(2)
			expect((await f.store.read(operationSchema, f.operation.id))?.attemptCount).toBe('2')
			expect(await f.store.list(candidateSchema)).toEqual([f.first.candidate])
			await progress('inverse-readback-complete', {
				callMs,
				executionId: execution.id,
				resourceId: resource.id,
				terminalId: terminals[0]!.id,
				stopReceiptId: stops[0]!.id,
				childCount: owner!.children.length,
				launches: f.launches,
			})
		}))

	describe('actual retained refusal and continuation phases', () => {
		async function* exercise() {
			if (!fixture) throw new Error('Owned retained fixture missing.')
			const f = fixture,
				spans: Record<string, number> = {},
				beforeChildren = owner!.children.length
			const checkpoint = (entering: string) =>
				progress('cessation-partial', {
					entering,
					spans: { ...spans },
					root: f.root,
					storageRoot: f.storageRoot,
					childCount: owner!.children.length,
				})
			const resolve = f.args.resolveSelection
			let selections = 0
			f.args.resolveSelection = async () => {
				selections += 1
				await checkpoint('late-selection-refusal')
				throw new Error('Actual retained late selection refused before launch')
			}
			await checkpoint('runOwnedExecution-no-child')
			let started = performance.now()
			await expect(runOwnedExecution(f.args)).rejects.toThrow(/Actual retained late selection refused/)
			spans.noChild = performance.now() - started
			expect(selections).toBe(1)
			expect(f.launches).toBe(0)
			expect(owner!.children.length).toBe(beforeChildren)
			yield 'actual no-child selection refusal'
			await checkpoint('exact-cessation-readback')
			const held = (await f.store.list(resourceSchema)).find(
				(r) => r.state === 'held' && readWriterClaim(r)?.attemptId === f.args.attempt.id,
			)!
			const claim = readWriterClaim(held)!
			expect(held.state).toBe('held')
			expect(claim.originalExitObserved).toBe(false)
			expect(claim.stdoutClosed).toBe(false)
			expect(claim.stderrClosed).toBe(false)
			expect(() => assertStopAcknowledged(claim)).toThrow(/not proven stopped/)
			started = performance.now()
			const proof = await readNeverLaunchedCessation(f.store, held)
			spans.cessationProof = performance.now() - started
			expect(() => assertStopAcknowledged(claim, proof)).not.toThrow()
			expect(() => assertStopAcknowledged({ ...claim, invocationId: randomUUID() }, proof)).toThrow(
				/not proven stopped/,
			)
			expect(reconcileWriterClaims([claim], randomUUID()).held).toHaveLength(1)
			expect(reconcileWriterClaims([claim], randomUUID(), new Map([[held.id, proof]])).resumable).toEqual([claim])
			await expect(
				readNeverLaunchedCessation(f.store, { ...held, ownerInvocationId: randomUUID() }),
			).rejects.toThrow(/current held claim differs/)
			const consumed = await f.store.read(attemptSchema, f.args.attempt.id)
			if (!consumed) throw new Error('Actual consumed Attempt missing.')
			const originalExecution = await f.store.read(executionSchema, claim.executionId!)
			expect(originalExecution?.outcome).toBe('never-launched')
			const { retainedCandidate: _entry, ...continuationArgs } = f.args
			f.args.resolveSelection = resolve
			yield 'exact never-launched cessation proof'
			await checkpoint('same-attempt-continuation')
			started = performance.now()
			const continued = await continueOwnedExecution({
				...continuationArgs,
				resolveSelection: resolve,
				attempt: consumed,
				resourceId: held.id,
				executionId: claim.executionId!,
				checkpointId: claim.checkpointId!,
			})
			spans.continuation = performance.now() - started
			yield 'same consumed Attempt real continuation'
			await checkpoint('continuation-canonical-readback')
			expect(continued.execution.outcome).toBe('completed:ready')
			expect(continued.resource.id).toBe(held.id)
			expect(continued.resource.metadata.cessationEvidence).toBeUndefined()
			expect(await f.store.read(attemptSchema, consumed.id)).toEqual(consumed)
			expect((await f.store.read(operationSchema, f.operation.id))?.attemptCount).toBe(consumed.ordinal)
			expect(await f.store.read(executionSchema, claim.executionId!)).toEqual(originalExecution)
			if (!continued.candidate) throw new Error('Actual continuation Candidate missing.')
			const operation = await f.store.read(operationSchema, f.operation.id)
			if (!operation) throw new Error('Actual continued Operation missing.')
			const binding = await resolveActualExecutionWorkspaceBinding({
				store: f.store,
				workspacePath: f.workspacePath,
				sourceRef: operation.sourceRef,
			})
			started = performance.now()
			const chain = await readProducerTransportChain({
				store: f.store,
				operation,
				candidate: continued.candidate,
				workspaceBinding: binding,
				currentInputs: 'exact',
			})
			spans.chain = performance.now() - started
			expect(chain.nodes.map((node) => node.execution.id)).toEqual([f.first.execution.id, continued.execution.id])
			expect(chain.nodes.at(-1)!.startedSourceSha).toBe(f.first.candidate!.sourceSha)
			expect(chain.nodes.at(-1)!.appliedReceipt.payload.executionId).toBe(claim.executionId)
			expect(chain.transports.map((item) => item.executionId)).toEqual([
				f.first.execution.id,
				continued.execution.id,
			])
			yield 'current complete producer transport chain'
			const ledger = await f.store.readHistory(receiptSchema)
			const stoppedReceipt = ledger.find(
				(r) => r.kind === 'execution-resource-stopped' && r.payload.executionId === continued.execution.id,
			)!
			const damagedId = randomUUID()
			await f.store.insertImmutable(receiptSchema, {
				...stoppedReceipt,
				id: damagedId,
				operationId: operation.id,
				payload: { ...stoppedReceipt.payload, executionId: randomUUID(), stopReceiptId: claim.stopReceiptId },
			})
			await checkpoint('foreign-cessation-stop-inverse')
			const originalReservation = ledger.find(
				(r) => r.kind === 'execution-resource-reserved' && r.payload.executionId === claim.executionId,
			)!
			await expect(
				readNeverLaunchedHistory({
					store: f.store,
					operation,
					attempt: consumed,
					execution: originalExecution!,
					reservation: originalReservation,
				}),
			).rejects.toThrow(/Resource stop missing or competing/)
			await checkpoint('verified-source-contract')
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		for (const phase of [
			'actual no-child selection refusal',
			'exact never-launched cessation proof',
			'same consumed Attempt real continuation',
			'current complete producer transport chain',
		])
			beforeEach(() =>
				owned(async () => {
					const started = performance.now()
					expect(await phases.next()).toMatchObject({ done: false, value: phase })
					expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
				}),
			)
		test('actual retained selection refusal admits only exact cessation then same Attempt continuation', () =>
			owned(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	})

	for (const foreign of ['changeId', 'operationId'] as const)
		test(`literal foreign requested ${foreign} refuses before reservation/domain writes`, () =>
			owned(async () => {
				if (!fixture) throw new Error('Owned retained fixture missing.')
				const f = fixture,
					bytes = await readFile(f.store.identity.filePath)
				f.args.attempt = { ...f.args.attempt, [foreign]: foreign === 'changeId' ? '2' : randomUUID() }
				await expect(runOwnedExecution(f.args)).rejects.toThrow(/differs literally/)
				expect(await readFile(f.store.identity.filePath)).toEqual(bytes)
				expect(f.launches).toBe(0)
			}))

	test('duplicate selected ordinal plan refuses before reservation/domain writes', () =>
		owned(async () => {
			if (!fixture) throw new Error('Owned retained fixture missing.')
			const f = fixture,
				plan = await f.store.read(receiptSchema, f.entry.planId)
			if (!plan) throw new Error('Actual plan missing.')
			const competingId = randomUUID()
			await f.store.insertImmutable(receiptSchema, {
				...plan,
				id: competingId,
				payload: { ...plan.payload, planId: competingId, attemptId: randomUUID() },
			})
			const bytes = await readFile(f.store.identity.filePath)
			await expect(runOwnedExecution(f.args)).rejects.toThrow(/exactly one selected/)
			expect(await readFile(f.store.identity.filePath)).toEqual(bytes)
			expect(f.launches).toBe(0)
		}))

	test('wrong literal config store refuses before successful proof sessions', () =>
		owned(async () => {
			if (!fixture) throw new Error('Owned retained fixture missing.')
			const f = fixture,
				bytes = await readFile(f.store.identity.filePath),
				identity = await lstat(f.store.identity.filePath)
			await writeFile(
				path.join(f.root, '.trowel', 'config.json'),
				JSON.stringify({
					...f.config,
					storage: { type: 'json', path: path.join(f.storageRoot, 'foreign.json') },
				}),
			)
			await expect(runOwnedExecution(f.args)).rejects.toThrow(/selected store target/)
			expect(await readFile(f.store.identity.filePath)).toEqual(bytes)
			const after = await lstat(f.store.identity.filePath)
			expect([after.dev, after.ino, after.mtimeMs]).toEqual([identity.dev, identity.ino, identity.mtimeMs])
			expect(f.launches).toBe(0)
		}))
})

for (const scenario of [
	'normal-new',
	'same-attempt',
	'missing-input',
	'empty',
	'copied',
	'fresh-harness',
	'store-drift',
	'input-selection',
	'source-edit',
	'foreign-producer',
	'old-transport',
	'new-transport',
	'late-config',
] satisfies Scenario[])
	for (const contract of ['empty', 'copied', 'fresh-harness'].includes(scenario)
		? ['execution', 'gate-context']
		: ['refusal'])
		describe(`retained Candidate ${scenario} ${contract}`, () => {
			let priorProduced: OwnedExecutionResult | null = null

			beforeEach(() => {
				setup = prepare(scenario)
			})
			for (const stage of [
				'private-repo',
				'admitted',
				'prepared',
				'producer',
				'failed-gate',
				'classifier',
				'episode',
				'classifier-plan',
			])
				beforeEach(() =>
					owned(async () => {
						await progress('setup-stage-start', { scenario, stage })
						const step = await setup!.next()
						await progress('setup-stage-complete', { scenario, stage })
						if (stage === 'classifier-plan') {
							if (!step.done) throw new Error('Classifier/plan setup did not finish.')
							fixture = step.value
						} else if (step.done || step.value !== stage)
							throw new Error(`Fixture did not finish ${stage}.`)
					}),
				)
			beforeEach(() =>
				owned(async () => {
					priorProduced = null
					if (contract !== 'gate-context') return
					const f = fixture!
					if (scenario === 'copied')
						await writeFile(path.join(f.workspacePath, '.env.retained-fixture'), 'retained user edit\n')
					const started = performance.now()
					priorProduced = await runOwnedExecution(f.args)
					expect(
						performance.now() - started,
						'Retained execution prerequisite exceeded original 5000ms',
					).toBeLessThanOrEqual(5000)
					expect(priorProduced.execution.outcome).toBe('completed:ready')
					expect(priorProduced.candidate).not.toBeNull()
				}),
			)
			test('uses actual retained-entry source/input/transport/config fences', () =>
				owned(async () => {
					if (!fixture || !fixture.first.candidate)
						throw new Error('Private fixture missing actual producer Candidate.')
					const f = fixture
					const oldCandidate = f.first.candidate
					if (!oldCandidate) throw new Error('Actual retained Candidate missing.')
					if (scenario === 'normal-new') f.args.retainedCandidate = undefined
					if (scenario === 'same-attempt') {
						const firstAttemptId = f.first.execution.metadata.attemptId
						if (typeof firstAttemptId !== 'string') throw new Error('Actual first Attempt missing.')
						const actual = await f.store.read(attemptSchema, firstAttemptId)
						if (!actual) throw new Error('Actual first Attempt record missing.')
						f.args.attempt = actual
					}
					if (scenario === 'missing-input') await rm(path.join(f.workspacePath, '.env.retained-fixture'))
					if (scenario === 'copied' && !priorProduced)
						await writeFile(path.join(f.workspacePath, '.env.retained-fixture'), 'retained user edit\n')
					if (scenario === 'store-drift')
						await writeFile(
							path.join(f.root, '.trowel', 'config.json'),
							JSON.stringify({
								...f.config,
								storage: { type: 'json', path: path.join(f.storageRoot, 'different.json') },
							}),
						)
					if (scenario === 'input-selection')
						await writeFile(
							path.join(f.root, '.trowel', 'config.json'),
							JSON.stringify({ ...f.config, turn: { copyToWorktree: [], maxConcurrent: 1 } }),
						)
					if (scenario === 'source-edit')
						await writeFile(path.join(f.workspacePath, 'README.md'), 'arbitrary source edit\n')
					if (scenario === 'foreign-producer')
						f.args.retainedCandidate = { ...f.entry, producerExecutionId: randomUUID() }
					if (scenario === 'old-transport') await writeFile(f.first.transport.path, 'tampered old transport')
					if (scenario === 'empty' || scenario === 'copied' || scenario === 'fresh-harness') {
						await progress('run-start', { scenario, root: f.root, storageRoot: f.storageRoot })
						const started = performance.now()
						const produced = priorProduced ?? (await runOwnedExecution(f.args))
						const callMs = performance.now() - started
						await progress('run-complete', {
							scenario,
							callMs,
							outcome: produced.execution.outcome,
							candidateId: produced.candidate?.id,
						})
						if (callMs > 5000)
							throw new Error(
								`Actual retained execution exceeded unchanged 5000ms call budget (${callMs}ms).`,
							)
						expect(produced.execution.outcome).toBe('completed:ready')
						expect(produced.candidate?.sourceSha).toBe(await f.git.resolveRef('HEAD', f.workspacePath))
						expect(produced.candidate?.sourceSha).not.toBe(oldCandidate.sourceSha)
						expect(f.launches).toBe(1)
						expect(f.selected).toBe(scenario === 'fresh-harness' ? 'H2' : 'H1')
						expect((await f.store.read(operationSchema, f.operation.id))?.expectedSource).toBe(f.sourceSha)
						expect(await f.store.list(attemptSchema)).toHaveLength(2)
						expect(produced.execution.metadata.retainedCandidateId).toBe(oldCandidate.id)
						const applied = (await f.store.readHistory(receiptSchema)).find(
							(row) => row.id === produced.resource.metadata.inputApplicationReceiptId,
						)
						expect(applied?.payload.retainedAppliedReceiptId).toBe(
							f.first.resource.metadata.inputApplicationReceiptId,
						)
						expect(applied?.payload.snapshot).toEqual(
							(await f.store.readHistory(receiptSchema)).find(
								(row) => row.id === f.first.resource.metadata.inputApplicationReceiptId,
							)?.payload.snapshot,
						)
						if (scenario === 'copied')
							expect(await readFile(path.join(f.workspacePath, '.env.retained-fixture'), 'utf8')).toBe(
								'retained user edit\n',
							)
						if (contract === 'execution') {
							expect(await f.store.read(candidateSchema, oldCandidate.id)).toEqual(oldCandidate)
							expect(await f.store.read(executionSchema, produced.execution.id)).toEqual(
								produced.execution,
							)
							return
						}
						const correctedGate = await runCandidateGates({
							store: f.store,
							candidateId: produced.candidate!.id,
							attemptId: f.args.attempt.id,
							step: 'repair',
							projectRoot: f.root,
							workspace: f.workspacePath,
						})
						expect(correctedGate.gate.status).toBe('passed')
						expect(correctedGate.gate.commands).toHaveLength(1)
						expect(correctedGate.gate.commands[0]?.command).toBe(
							'test "$(cat README.md)" = "corrected source"',
						)
						const classification = await runReadOnlyAssessment({
							store: f.store,
							git: f.git,
							changeId: '1',
							operationId: f.operation.id,
							candidateId: produced.candidate!.id,
							resourceId: produced.resource.id,
							role: 'classifier',
							workspacePath: f.workspacePath,
							context: { kind: 'gate', gateId: correctedGate.gate.id, phase: 'repair' },
							runRole: async () => ({
								exitCode: 0,
								raw: JSON.stringify({
									cause: 'gate',
									evidence: [
										`gate:${correctedGate.gate.id}`,
										`execution:${correctedGate.executionId}`,
									],
									proposal: 'repair',
									explanation: 'Exact read-only corrective Gate context.',
								}),
							}),
						})
						expect(classification.context.candidateId).toBe(produced.candidate!.id)
						expect(classification.context.scope.kind).toBe('gate')
						expect(classification.sourceKey).toBe(correctedGate.gate.sourceKey)
						const observed = await observeCurrentAssessmentSource({
							store: f.store,
							assessmentId: classification.assessment.id,
							git: f.git,
						})
						expect(observed.bindings.chain?.transports.map((item) => item.executionId)).toEqual([
							f.first.execution.id,
							produced.execution.id,
						])
						expect(observed.context).toEqual(classification.context)
						expect(await f.store.read(candidateSchema, oldCandidate.id)).toEqual(oldCandidate)
						expect(await f.store.read(executionSchema, produced.execution.id)).toEqual(produced.execution)
					} else {
						await progress('run-start', { scenario, root: f.root, storageRoot: f.storageRoot })
						const started = performance.now()
						await expect(runOwnedExecution(f.args)).rejects.toThrow()
						const callMs = performance.now() - started
						await progress('refusal-complete', { scenario, callMs })
						if (callMs > 5000)
							throw new Error(
								`Actual retained refusal exceeded unchanged 5000ms call budget (${callMs}ms).`,
							)
						expect(f.launches).toBe(0)
						expect(await f.store.read(candidateSchema, oldCandidate.id)).toEqual(oldCandidate)
						if (scenario === 'new-transport' || scenario === 'late-config' || scenario === 'normal-new')
							expect(await f.store.list(attemptSchema)).toHaveLength(2)
						else expect(await f.store.list(attemptSchema)).toHaveLength(1)
						if (scenario === 'source-edit')
							expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toBe(
								'arbitrary source edit\n',
							)
					}
				}))
		})
