import { spawn, type ChildProcess } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import { lstat } from 'node:fs/promises'
import path from 'node:path'

import { describe, test, expect, beforeEach, afterAll, afterEach } from 'vitest'

import { pathForProject } from '../config/config.ts'
import {
	attemptSchema,
	candidateSchema,
	changeSchema,
	executionSchema,
	gateSchema,
	maximumOutputChunkBytes,
	outputChunkSchema,
	operationSchema,
	revisionSchema,
	type AttemptRecord,
	type CandidateRecord,
	type ChangeRecord,
	type ExecutionRecord,
	type GateRecord,
	type OperationRecord,
	type OutputChunkRecord,
	type RevisionRecord,
	type ImmutableSchema,
	type StoredRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { gatePhases, type GatePhase } from './gate-phase.ts'
import { runCandidateGates, type GateRunResult } from './gates.ts'
import { observeAppliedInputContents, parseInputApplicationSnapshot } from './worktrees.ts'

const { mkdtemp, mkdir, readFile, rm, writeFile } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')
const { exec } = await import('../utils/shell.ts')
const { setupTestRepo } = await import('../test-utils/git-repo.ts')
const { createRepoGit } = await import('../utils/git-ops.ts')
const { prepareOwnedWorktree, runOwnedExecution, continueOwnedExecution } = await import('./execution.ts')
const { receiptSchema, resourceSchema } = await import('../storages/models.ts')
const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')

type Fixture = {
	ownerRoot: string
	workspace: string
	storePath: string
	store: WorkflowStore
	candidate: CandidateRecord
	operation: OperationRecord
	attempt: AttemptRecord
	phase: GatePhase
	cleanupRepo: () => Promise<void>
}
const fixtures: Fixture[] = []
const pendingFixtureReadbacks = new Set<Promise<unknown>>()
const producerSetupOwners = new Set<{
	controller: AbortController
	settled: Promise<unknown>
	cleanup(): Promise<void>
}>()
const pendingProducerSetups = new Set<{
	controller: AbortController
	settled: Promise<unknown>
	cleanup(): Promise<void>
}>()
const producerSetupTestSeam: { afterStoreOpen?: (root: string, store: WorkflowStore) => Promise<void> } = {}
async function drainProducerSetups(): Promise<void> {
	const pending = [...pendingProducerSetups]
	for (const owner of pending) owner.controller.abort()
	await Promise.allSettled(pending.map((owner) => owner.settled))
	await Promise.all(pending.map((owner) => owner.cleanup()))
}
const timestamp = () => new Date().toISOString()
const appendFailureMarker = path.join(
	process.env.TMPDIR ?? tmpdir(),
	`trowel-gate-after-append-failure-${randomUUID()}`,
)
const reusableGateMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-prepared-reuse-${randomUUID()}`)
const changedPolicyMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-prepared-policy-${randomUUID()}`)
const reuseStopMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-reuse-stop-${randomUUID()}`)
const explicitRetryMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-prepared-retry-${randomUUID()}`)
let appendFailureFixture: Fixture | null = null
let latestGateFixture: Fixture | null = null
let latestPassedGate: GateRunResult | null = null
let latestGateMarker: string | null = null
let continuationObservationFixture: Fixture | null = null
const preparedAssembledFixtures: Array<{
	fixture: Fixture
	first: GateRunResult
	marker: string
	policy: string
	step: GatePhase
}> = []
const pendingFixtureGates = new Map<Promise<GateRunResult>, AbortController>()
function runFixtureGates(args: Parameters<typeof runCandidateGates>[0]): Promise<GateRunResult> {
	const controller = new AbortController()
	const signal = args.signal ? AbortSignal.any([args.signal, controller.signal]) : controller.signal
	const run = runCandidateGates({ ...args, signal })
	pendingFixtureGates.set(run, controller)
	void run.then(
		() => pendingFixtureGates.delete(run),
		() => pendingFixtureGates.delete(run),
	)
	return run
}
async function drainFixtureGates(): Promise<void> {
	for (const controller of pendingFixtureGates.values()) controller.abort()
	await Promise.allSettled([...pendingFixtureGates.keys()])
}
const preparedCorruptionFixtures: Array<{
	fixture: Fixture
	first: GateRunResult
	marker: string
	policy: string
	corruption: 'sequence' | 'bytes'
}> = []
const isolatedPreparedFixtures: Fixture[] = []
const isolatedPreparedMarkers: string[] = []
let failedRetryFixture: { fixture: Fixture; first: GateRunResult; marker: string } | null = null
let interruptedRetryFixture: {
	fixture: Fixture
	first: GateRunResult
	marker: string
	ready: string
	release: string
	policy: string[]
} | null = null
const preparedReuseFixtures = new Map<string, { fixture: Fixture; first: GateRunResult }>()
let preparedInputReuseMarker: string
let preparedOrderedFixture: Fixture
const orderedMarker = path.join(tmpdir(), `trowel-gate-skipped-${randomUUID()}`)
const orderedPolicy = [
	String.raw`printf '%s|%s|%s|%s|%s|%s|%s\n' "$TROWEL_GATE_STEP" "$TROWEL_CHANGE_ID" "$TROWEL_OPERATION_ID" "$TROWEL_SLICE_IDS" "$TROWEL_CANDIDATE_SHA" "$TROWEL_REVISION_ID" "${'${TROWEL_BASE_SHA-}'}"; printf 'out λ🙂\n'; printf 'err 漢字\n' >&2`,
	"printf 'failed λ\n' >&2; exit 7",
	`touch '${orderedMarker}'`,
]
const failureHandoffFixtures = new Map<
	string,
	{ fixture: Fixture; result: GateRunResult; originalExecution: ExecutionRecord; originalBytes: Buffer }
>()

async function createPreparedFixture(policy: string[]): Promise<Fixture> {
	const produced = await createS3ProducerFixture({ policy })
	const candidate = (await produced.store.list(candidateSchema))[0]
	if (!candidate) throw new Error('Real S3 producer fixture failed to persist its prepared gate Candidate.')
	return {
		ownerRoot: produced.root,
		workspace: produced.workspacePath,
		storePath: produced.storePath,
		store: produced.store,
		candidate,
		operation: produced.operation,
		attempt: produced.attempt,
		phase: 'implement',
		cleanupRepo: produced.cleanupRepo,
	}
}

async function createFixture(
	policy: string[],
	options: { phase?: GatePhase; base?: boolean; mode?: 'ready' | 'partial'; continuationInputEdit?: boolean } = {},
): Promise<Fixture> {
	const produced = await createS3ProducerFixture({
		policy,
		base: options.base,
		mode: options.mode,
		continuationInputEdit: options.continuationInputEdit,
	})
	const candidate = (await produced.store.list(candidateSchema))[0]
	if (!candidate) throw new Error('Real S3 producer fixture failed to persist its Candidate.')
	const fixture = {
		ownerRoot: produced.root,
		workspace: produced.workspacePath,
		storePath: produced.storePath,
		store: produced.store,
		candidate,
		operation: produced.operation,
		attempt: produced.attempt,
		phase: options.phase ?? 'implement',
		cleanupRepo: produced.cleanupRepo,
	}
	fixtures.push(fixture)
	return fixture
}

async function createUnprovenFixture(policy: string[]): Promise<Fixture> {
	const ownerRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-gate-unproven-owner-'))
	await mkdir(path.join(ownerRoot, '.trowel'), { recursive: true })
	await writeFile(
		pathForProject(ownerRoot),
		JSON.stringify({
			storage: { type: 'json', path: '.trowel/workflow.json' },
			harness: { type: 'claude' },
			work: { gate: policy },
		}),
		'utf8',
	)
	const repo = await setupTestRepo({ prefix: 'trowel-gate-unproven-candidate-' })
	const sourceSha = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD'])).stdout.trim()
	const treeSha = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD^{tree}'])).stdout.trim()
	const storePath = path.join(ownerRoot, '.trowel', 'workflow.json')
	const store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: ownerRoot,
		projectId: 'gate-unproven-owner',
		initialize: true,
	})
	const changeId = '1'
	const operationId = randomUUID()
	const revisionId = randomUUID()
	const candidate: CandidateRecord = {
		id: randomUUID(),
		changeId,
		operationId,
		revisionId,
		sourceSha,
		baseSha: null,
		treeSha,
		assembledTreeSha: null,
		createdAt: timestamp(),
		evidenceRefs: [],
	}
	const operation: OperationRecord = {
		id: operationId,
		changeId,
		revisionId,
		kind: 'sliceImplement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: 'refs/heads/main',
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: null,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '1',
		metadata: {},
		updatedAt: timestamp(),
	}
	const attempt: AttemptRecord = {
		id: randomUUID(),
		changeId,
		operationId,
		ordinal: '1',
		budget: '1',
		consumedAt: timestamp(),
		recoveryEpisodeId: null,
		reworkEpisodeId: null,
		grantId: null,
	}
	const revision: RevisionRecord = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: { title: 'Unproven gate fixture' },
		blockerGraph: {},
		approvedAt: timestamp(),
		approvedBy: 'fixture',
	}
	const change: ChangeRecord = {
		id: changeId,
		title: 'Unproven gate fixture',
		body: 'No S3 producer receipt',
		targetBranch: 'main',
		changeBranch: 'main',
		createdAt: timestamp(),
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	await store.insertImmutable(revisionSchema, revision)
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp(),
	})
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: null,
		payload: {},
		createdAt: timestamp(),
	})
	await store.insertImmutable(candidateSchema, candidate)
	await store.insertImmutable(attemptSchema, attempt)
	const fixture = {
		ownerRoot,
		workspace: repo.root,
		storePath,
		store,
		candidate,
		operation,
		attempt,
		phase: 'implement' as const,
		cleanupRepo: repo.cleanup,
	}
	fixtures.push(fixture)
	return fixture
}

function readBack(fixture: Fixture, executionId: string, gateId: string) {
	const readback = (async () => {
		await fixture.store.close()
		const reopened = await WorkflowStore.open({
			filePath: fixture.storePath,
			projectRoot: fixture.ownerRoot,
			projectId: 's3-gate-fixture',
		})
		try {
			return {
				execution: await reopened.read(executionSchema, executionId),
				gate: await reopened.read(gateSchema, gateId),
				output: await reopened.readOutputChunks(executionId),
			}
		} finally {
			await reopened.close()
		}
	})()
	pendingFixtureReadbacks.add(readback)
	void readback.then(
		() => pendingFixtureReadbacks.delete(readback),
		() => pendingFixtureReadbacks.delete(readback),
	)
	return readback
}

async function setExpectedVersionThroughRepo(fixture: Fixture, expectedVersion: string): Promise<void> {
	const [{ Repo }, { JsonAdapter }] = await Promise.all([
		import('equipped/orm'),
		import('equipped/orm/adapters/json'),
	])
	const adapter = JsonAdapter.create({ filePath: fixture.storePath })
	const repo = Repo.from(adapter)
		.resolve((name: string) => ({ table: name }))
		.build()
	await adapter.connect()
	try {
		await repo.session(async () => {
			const current = await repo.on(operationSchema).one().id(fixture.operation.id).find()
			if (!current) throw new Error('Operation fixture disappeared during Repo version transition.')
			await repo
				.on(operationSchema)
				.one()
				.id(fixture.operation.id)
				.update({ ...current, expectedVersion })
		})
	} finally {
		await adapter.disconnect()
	}
}

async function closeChangeAndDriftOperationThroughRepo(fixture: Fixture): Promise<void> {
	const [{ Repo }, { JsonAdapter }] = await Promise.all([
		import('equipped/orm'),
		import('equipped/orm/adapters/json'),
	])
	const adapter = JsonAdapter.create({ filePath: fixture.storePath })
	const repo = Repo.from(adapter)
		.resolve((name: string) => ({ table: name }))
		.build()
	await adapter.connect()
	try {
		await repo.session(async () => {
			const change = await repo.on(changeSchema).one().id(fixture.operation.changeId).find()
			if (!change) throw new Error('Change fixture disappeared during closed-state transition.')
			await repo
				.on(changeSchema)
				.one()
				.id(fixture.operation.changeId)
				.update({ ...change, closedAt: timestamp() })
			const operation = await repo.on(operationSchema).one().id(fixture.operation.id).find()
			if (!operation) throw new Error('Operation fixture disappeared during metadata transition.')
			await repo
				.on(operationSchema)
				.one()
				.id(fixture.operation.id)
				.update({ ...operation, metadata: { ...operation.metadata, lateGateDrift: true } })
		})
	} finally {
		await adapter.disconnect()
	}
}

async function rewritePersistedGateEvidence(
	fixture: Fixture,
	updates: {
		gateId?: string
		executionId?: string
		gate?: (current: GateRecord) => GateRecord | null
		execution?: (current: ExecutionRecord) => ExecutionRecord | null
		output?: (current: OutputChunkRecord) => OutputChunkRecord | null
		delete?: 'gate' | 'execution' | 'output'
	},
): Promise<void> {
	await fixture.store.close()
	const [{ Repo }, { JsonAdapter }] = await Promise.all([
		import('equipped/orm'),
		import('equipped/orm/adapters/json'),
	])
	const adapter = JsonAdapter.create({ filePath: fixture.storePath })
	const repo = Repo.from(adapter)
		.resolve((name: string) => ({ table: name }))
		.build()
	await adapter.connect()
	try {
		await repo.session(async () => {
			if (updates.gate) {
				for (const current of await repo.on(gateSchema).all().find()) {
					if (current.id !== updates.gateId) continue
					const updated = updates.gate(current)
					if (updated) await repo.on(gateSchema).one().id(current.id).update(updated)
					else await repo.on(gateSchema).one().id(current.id).delete()
				}
			}
			if (updates.delete === 'gate' && updates.gateId) await repo.on(gateSchema).one().id(updates.gateId).delete()
			if (updates.execution) {
				for (const current of await repo.on(executionSchema).all().find()) {
					if (current.id !== updates.executionId) continue
					const updated = updates.execution(current)
					if (updated) await repo.on(executionSchema).one().id(current.id).update(updated)
					else await repo.on(executionSchema).one().id(current.id).delete()
				}
			}
			if (updates.delete === 'execution' && updates.executionId)
				await repo.on(executionSchema).one().id(updates.executionId).delete()
			if (updates.output) {
				for (const current of await repo.on(outputChunkSchema).all().find()) {
					if (current.executionId !== updates.executionId) continue
					const updated = updates.output(current)
					if (updated) await repo.on(outputChunkSchema).one().id(current.id).update(updated)
					else await repo.on(outputChunkSchema).one().id(current.id).delete()
				}
			}
			if (updates.delete === 'output' && updates.executionId) {
				for (const current of await repo.on(outputChunkSchema).all().find()) {
					if (current.executionId === updates.executionId)
						await repo.on(outputChunkSchema).one().id(current.id).delete()
				}
			}
		})
	} finally {
		await adapter.disconnect()
	}
	fixture.store = await WorkflowStore.open({
		filePath: fixture.storePath,
		projectRoot: fixture.ownerRoot,
		projectId: 's3-gate-fixture',
	})
}

async function withGatePolicy<T>(fixture: Fixture, command: string, run: () => Promise<T>): Promise<T> {
	const configPath = pathForProject(fixture.ownerRoot)
	const original = await readFile(configPath, 'utf8')
	const config = JSON.parse(original) as { work: { gate: string[] } }
	config.work.gate = [command]
	await writeFile(configPath, JSON.stringify(config), 'utf8')
	try {
		return await run()
	} finally {
		await writeFile(configPath, original, 'utf8')
	}
}

let latestSetupController = new AbortController()
let latestSetupRun: Promise<void> | undefined

beforeEach(async (context) => {
	if (!context.task.name.includes('keeps the actual Repo append rejection')) return
	const produced = await createS3ProducerFixture({
		policy: [`printf 'unacknowledged λ🙂'`, `touch '${appendFailureMarker}'`],
	})
	const candidate = (await produced.store.list(candidateSchema))[0]
	if (!candidate)
		throw new Error('Real S3 producer fixture failed to persist its Candidate for append-failure coverage.')
	appendFailureFixture = {
		ownerRoot: produced.root,
		workspace: produced.workspacePath,
		storePath: produced.storePath,
		store: produced.store,
		candidate,
		operation: produced.operation,
		attempt: produced.attempt,
		phase: 'implement',
		cleanupRepo: produced.cleanupRepo,
	}
}, 15_000)

beforeEach(async (context) => {
	if (!context.task.name.includes('a newer failed Gate')) return
	latestSetupController = new AbortController()
	latestSetupRun = (async () => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-latest-prepared-${randomUUID()}`)
		latestGateMarker = marker
		latestGateFixture = await createPreparedFixture([`printf x >> '${marker}'`])
		latestPassedGate = await runFixtureGates({
			candidateId: latestGateFixture.candidate.id,
			attemptId: latestGateFixture.attempt.id,
			step: 'implement',
			projectRoot: latestGateFixture.ownerRoot,
			workspace: latestGateFixture.workspace,
			store: latestGateFixture.store,
			signal: latestSetupController.signal,
		})
	})()
	await latestSetupRun
}, 15_000)

beforeEach(async (context) => {
	if (!context.task.name.includes('a newer failed Gate')) return
	latestSetupRun = (async () => {
		const failed = await withGatePolicy(latestGateFixture!, 'exit 7', () =>
			runFixtureGates({
				candidateId: latestGateFixture!.candidate.id,
				attemptId: latestGateFixture!.attempt.id,
				step: 'implement',
				projectRoot: latestGateFixture!.ownerRoot,
				workspace: latestGateFixture!.workspace,
				store: latestGateFixture!.store,
				signal: latestSetupController.signal,
			}),
		)
		if (failed.gate.status !== 'failed')
			throw new Error('Prepared newer-failure fixture did not persist a failed Gate.')
	})()
	await latestSetupRun
}, 15_000)
beforeEach(async (context) => {
	if (!context.task.name.includes('never reuses implementation evidence')) return
	preparedAssembledFixtures.length = 0
	const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-assembled-phase-${randomUUID()}`)
	const policy = `printf x >> '${marker}'; printf 'persisted output'`
	const fixture = await createPreparedFixture([policy])
	isolatedPreparedFixtures.push(fixture)
	isolatedPreparedMarkers.push(marker)
	const first = await runFixtureGates({
		candidateId: fixture.candidate.id,
		attemptId: fixture.attempt.id,
		step: 'implement',
		projectRoot: fixture.ownerRoot,
		workspace: fixture.workspace,
		store: fixture.store,
	})
	if (first.gate.status !== 'passed' || (await readFile(marker, 'utf8')) !== 'x')
		throw new Error('Prepared assembled fixture did not produce one passed baseline Gate.')
	for (const step of ['slice-merge', 'change-merge', 'post-merge'] as const)
		preparedAssembledFixtures.push({ fixture, first, marker, policy, step })
}, 15_000)

beforeEach(async (context) => {
	if (!context.task.name.includes('persisted chunk sequence drift')) return
	const corruption = 'sequence' as const
	const marker = path.join(
		process.env.TMPDIR ?? tmpdir(),
		`trowel-gate-chunk-corruption-${corruption}-${randomUUID()}`,
	)
	const policy = `printf x >> '${marker}'; printf 'persisted output'`
	const fixture = await createPreparedFixture([policy])
	isolatedPreparedFixtures.push(fixture)
	isolatedPreparedMarkers.push(marker)
	const first = await runFixtureGates({
		candidateId: fixture.candidate.id,
		attemptId: fixture.attempt.id,
		step: 'implement',
		projectRoot: fixture.ownerRoot,
		workspace: fixture.workspace,
		store: fixture.store,
	})
	if (first.gate.status !== 'passed' || (await readFile(marker, 'utf8')) !== 'x')
		throw new Error(`Prepared ${corruption} corruption fixture did not produce one passed baseline Gate.`)
	preparedCorruptionFixtures.push({ fixture, first, marker, policy, corruption })
}, 15_000)

beforeEach(async (context) => {
	if (!context.task.name.includes('persisted chunk bytes drift')) return
	const corruption = 'bytes' as const
	const marker = path.join(
		process.env.TMPDIR ?? tmpdir(),
		`trowel-gate-chunk-corruption-${corruption}-${randomUUID()}`,
	)
	const policy = `printf x >> '${marker}'; printf 'persisted output'`
	const fixture = await createPreparedFixture([policy])
	isolatedPreparedFixtures.push(fixture)
	isolatedPreparedMarkers.push(marker)
	const first = await runFixtureGates({
		candidateId: fixture.candidate.id,
		attemptId: fixture.attempt.id,
		step: 'implement',
		projectRoot: fixture.ownerRoot,
		workspace: fixture.workspace,
		store: fixture.store,
	})
	if (first.gate.status !== 'passed' || (await readFile(marker, 'utf8')) !== 'x')
		throw new Error(`Prepared ${corruption} corruption fixture did not produce one passed baseline Gate.`)
	preparedCorruptionFixtures.push({ fixture, first, marker, policy, corruption })
}, 15_000)
beforeEach(async (context) => {
	if (!context.task.name.includes('refuses selected Gate reuse after a real applied-input change')) return
	const marker = path.join(tmpdir(), `trowel-gate-reuse-input-${randomUUID()}`)
	const fixture = await createPreparedFixture([`touch '${marker}'`])
	isolatedPreparedFixtures.push(fixture)
	isolatedPreparedMarkers.push(marker)
	const first = await runFixtureGates({
		candidateId: fixture.candidate.id,
		attemptId: fixture.attempt.id,
		step: 'implement',
		projectRoot: fixture.ownerRoot,
		workspace: fixture.workspace,
		store: fixture.store,
	})
	if (first.gate.status !== 'passed' || (await readFile(marker, 'utf8')) !== '')
		throw new Error('Applied-input reuse fixture did not produce its passed baseline Gate.')
	preparedReuseFixtures.set('input', { fixture, first })
	preparedInputReuseMarker = marker
})
beforeEach(async (context) => {
	if (!context.task.name.includes('runs real ordered non-login shell commands')) return
	preparedOrderedFixture = await createPreparedFixture(orderedPolicy)
	isolatedPreparedFixtures.push(preparedOrderedFixture)
	isolatedPreparedMarkers.push(orderedMarker)
})
for (const kind of ['admission', 'outcome', 'missing-execution'])
	beforeEach(async (context) => {
		const labels = {
			admission: 'malformed final admission',
			outcome: 'outcome drift',
			'missing-execution': 'missing persisted Execution',
		}
		if (!context.task.name.includes(labels[kind as keyof typeof labels])) return
		const fixture = await createPreparedFixture(["printf 'persisted failure\\n'; exit 7"])
		isolatedPreparedFixtures.push(fixture)
		const result = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		const originalExecution = await fixture.store.read(executionSchema, result.executionId)
		if (!originalExecution || result.gate.status !== 'failed')
			throw new Error('Failure-handoff fixture did not produce its real failed baseline.')
		failureHandoffFixtures.set(kind, {
			fixture,
			result,
			originalExecution,
			originalBytes: await readFile(fixture.storePath),
		})
	})

beforeEach(async (context) => {
	if (!context.task.name.includes('admits current observations after S3 continuation input edit')) return
	const produced = await createS3ProducerFixture({
		policy: ['test "$(cat .fixture-secret)" = "manual continuation bytes"', 'test ! -e .new-secret'],
		mode: 'partial',
		continuationInputEdit: true,
	})
	const candidate = (await produced.store.list(candidateSchema))[0]
	if (!candidate) throw new Error('Real S3 continuation fixture failed to persist its Candidate.')
	continuationObservationFixture = {
		ownerRoot: produced.root,
		workspace: produced.workspacePath,
		storePath: produced.storePath,
		store: produced.store,
		candidate,
		operation: produced.operation,
		attempt: produced.attempt,
		phase: 'implement',
		cleanupRepo: produced.cleanupRepo,
	}
}, 15_000)

beforeEach(async (context) => {
	if (!context.task.name.includes('a failed Gate retry')) return
	const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-failed-retry-${randomUUID()}`)
	const fixture = await createPreparedFixture([`printf x >> '${marker}'`, 'exit 7'])
	isolatedPreparedFixtures.push(fixture)
	isolatedPreparedMarkers.push(marker)
	const first = await runFixtureGates({
		candidateId: fixture.candidate.id,
		attemptId: fixture.attempt.id,
		step: 'implement',
		projectRoot: fixture.ownerRoot,
		workspace: fixture.workspace,
		store: fixture.store,
	})
	failedRetryFixture = { fixture, first, marker }
})

beforeEach(async (context) => {
	if (!context.task.name.includes('an interrupted Gate retry')) return
	const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupted-retry-${randomUUID()}`)
	const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupted-ready-${randomUUID()}`)
	const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupted-release-${randomUUID()}`)
	const policy = [
		`printf x >> '${marker}'`,
		`printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done`,
	]
	const fixture = await createPreparedFixture(policy)
	isolatedPreparedFixtures.push(fixture)
	isolatedPreparedMarkers.push(marker, ready, release)
	const controller = new AbortController()
	const run = runFixtureGates({
		candidateId: fixture.candidate.id,
		attemptId: fixture.attempt.id,
		step: 'implement',
		projectRoot: fixture.ownerRoot,
		workspace: fixture.workspace,
		store: fixture.store,
		signal: controller.signal,
	})
	try {
		while ((await readFile(ready, 'utf8').catch(() => '')) !== 'ready')
			await new Promise((resolve) => setTimeout(resolve, 10))
		controller.abort()
		const first = await run
		await writeFile(release, 'release before retry')
		interruptedRetryFixture = { fixture, first, marker, ready, release, policy }
	} finally {
		controller.abort()
		await writeFile(release, 'release fixture')
		await run.catch(() => undefined)
	}
})

for (const [key, policy, phase] of [
	['reuse', [`printf x >> '${reusableGateMarker}'`], 'implement'],
	['policy', [`printf x >> '${changedPolicyMarker}'`], 'implement'],
	['retry', [`printf x >> '${explicitRetryMarker}'`], 'implement'],
	['empty', [], 'change-assess'],
	['stop', [`touch '${reuseStopMarker}'`], 'implement'],
] as const)
	beforeEach(async (context) => {
		const names = {
			reuse: 'reuses only an exact explicitly',
			policy: 'changed Gate policy',
			retry: 'explicit retry replays',
			empty: 'reuses truthful empty-policy',
			stop: 'a durable stop committed after',
		}
		if (!context.task.name.includes(names[key])) return
		const fixture = await createPreparedFixture([...policy])
		isolatedPreparedFixtures.push(fixture)
		const first = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: phase,
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		preparedReuseFixtures.set(key, { fixture, first })
	})

afterAll(async () => {
	latestSetupController.abort()
	await drainProducerSetups()
	await latestSetupRun?.catch(() => undefined)
	await drainFixtureGates()
	await Promise.allSettled([...pendingFixtureReadbacks])
	if (appendFailureFixture) {
		await appendFailureFixture.store.close().catch(() => undefined)
		await appendFailureFixture.cleanupRepo()
		await rm(appendFailureFixture.ownerRoot, { recursive: true, force: true })
	}
	for (const fixture of [latestGateFixture, continuationObservationFixture]) {
		if (!fixture) continue
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
	}
	for (const fixture of isolatedPreparedFixtures) {
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
	}
	await rm(appendFailureMarker, { force: true })
	if (latestGateMarker) await rm(latestGateMarker, { force: true })
	await Promise.all([changedPolicyMarker, explicitRetryMarker].map((file) => rm(file, { force: true })))
	await Promise.all(isolatedPreparedMarkers.map((marker) => rm(marker, { force: true })))
	await Promise.all([...producerSetupOwners].map((owner) => owner.cleanup()))
})

afterEach(async () => {
	latestSetupController.abort()
	await drainProducerSetups()
	await drainFixtureGates()
	await latestSetupRun?.catch(() => undefined)
	await drainFixtureGates()
	await Promise.allSettled([...pendingFixtureReadbacks])
	await Promise.all(
		fixtures.splice(0).map(async (fixture) => {
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
		}),
	)
})

function createS3ProducerFixture(
	options: { policy?: string[]; base?: boolean; mode?: 'ready' | 'partial'; continuationInputEdit?: boolean } = {},
): Promise<{
	root: string
	storePath: string
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	workspacePath: string
	startSha: string
	inputPath: string
	cleanupRepo: () => Promise<void>
}> {
	const controller = new AbortController()
	let ownedRepo: Awaited<ReturnType<typeof setupTestRepo>> | undefined
	let ownedStore: WorkflowStore | undefined
	let cleanupTask: Promise<void> | undefined
	const cleanup = (): Promise<void> =>
		(cleanupTask ??= (async () => {
			await ownedStore?.close()
			await ownedRepo?.cleanup()
		})())
	const construction = (async () => {
		try {
			const repo = (ownedRepo = await setupTestRepo({ prefix: 'trowel-gate-s3-producer-' }))
			if (controller.signal.aborted) throw new Error('S3 producer fixture setup was cancelled.')
			const root = repo.root
			await writeFile(path.join(root, '.gitignore'), '.fixture-secret\n.trowel/\n')
			await exec('git', ['-C', root, 'add', '.gitignore'])
			await exec('git', ['-C', root, 'commit', '-q', '-m', 'S3 gate fixture ignores private input'])
			const startSha = (await exec('git', ['-C', root, 'rev-parse', 'HEAD'])).stdout.trim()
			const baseSha = options.base === false ? null : startSha
			const inputPath = path.join(root, '.fixture-secret')
			await writeFile(inputPath, 'private synthetic fixture bytes\n')
			await mkdir(path.join(root, '.trowel'), { recursive: true })
			await writeFile(
				pathForProject(root),
				JSON.stringify({
					storage: { type: 'json', path: '.trowel/workflow.json' },
					harness: { type: 'claude' },
					turn: { copyToWorktree: ['.fixture-secret'] },
					work: { gate: options.policy ?? ['test -f .fixture-secret'] },
				}),
				'utf8',
			)
			const storePath = path.join(root, '.trowel', 'workflow.json')
			const store = (ownedStore = await WorkflowStore.open({
				filePath: storePath,
				projectRoot: root,
				projectId: 's3-gate-fixture',
				initialize: true,
			}))
			await producerSetupTestSeam.afterStoreOpen?.(root, store)
			if (controller.signal.aborted) throw new Error('S3 producer fixture setup was cancelled.')
			const changeId = '1'
			const operationId = randomUUID()
			const revisionId = randomUUID()
			const attempt: AttemptRecord = {
				id: randomUUID(),
				changeId,
				operationId,
				ordinal: '1',
				budget: '0',
				consumedAt: timestamp(),
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
			}
			const operation: OperationRecord = {
				id: operationId,
				changeId,
				revisionId,
				kind: 'sliceImplement',
				sliceIds: [],
				expectedVersion: '1',
				sourceRef: `refs/heads/s4-${operationId}`,
				destinationRef: 'refs/heads/main',
				expectedSource: startSha,
				expectedBase: baseSha,
				desiredControl: 'running',
				status: 'pending',
				attemptCount: '0',
				metadata: {},
				updatedAt: timestamp(),
			}
			const revision: RevisionRecord = {
				id: revisionId,
				changeId,
				revision: '1',
				parentRevisionId: null,
				contract: { title: 'S3 producer-to-gate' },
				blockerGraph: {},
				approvedAt: timestamp(),
				approvedBy: 'test fixture',
			}
			const change: ChangeRecord = {
				id: changeId,
				title: 'S3 gate fixture',
				body: 'Actual S3 Candidate admission proof',
				targetBranch: 'main',
				changeBranch: 'candidate',
				createdAt: timestamp(),
				closedAt: null,
				activeRevisionId: revisionId,
				materialization: {},
			}
			const git = createRepoGit(root)
			if (!operation.sourceRef?.startsWith('refs/heads/'))
				throw new Error('S3 fixture needs a local source branch.')
			await exec('git', ['-C', root, 'branch', operation.sourceRef.slice('refs/heads/'.length), startSha])
			await store.insertImmutable(revisionSchema, revision)
			await store.admitChange(change, {
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'change-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp(),
			})
			await store.admitOperation(operation, {
				id: randomUUID(),
				changeId,
				operationId,
				kind: 'operation-admitted',
				sourceId: startSha,
				baseId: baseSha,
				payload: {},
				createdAt: timestamp(),
			})
			const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: ['.fixture-secret'] })
			const outputScript =
				"const fs=require('node:fs');const cp=require('node:child_process');const outputPath=process.argv[1];const mode=process.argv[2];const output=JSON.parse(fs.readFileSync(outputPath,'utf8'));if(mode!=='partial'){fs.writeFileSync('README.md','actual S3 candidate\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['-c','user.name=S3 Fixture','-c','user.email=s3@example.test','commit','-q','-m','actual S3 producer candidate']);output.verdict='ready'}else{output.verdict='partial'}output.notes='';fs.writeFileSync(outputPath,JSON.stringify(output))"
			const produced = await runOwnedExecution({
				store,
				git,
				operation,
				attempt,
				checkControl: async () => (controller.signal.aborted ? 'stopping' : 'running'),
				workspacePath: prepared.worktreePath,
				inputApplicationReceiptId: prepared.inputApplicationReceiptId,
				destinationKey: `s4-gate-${operation.id}`,
				instructions: 'Produce one committed S3 Candidate.',
				contextSnapshot: { fixture: 'real-s3-producer' },
				maxConcurrent: 1,
				commitCount: async (worktreePath) =>
					Number(
						(
							await exec('git', ['-C', worktreePath, 'rev-list', '--count', `${startSha}..HEAD`])
						).stdout.trim(),
					),
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					instructions: 'Produce one committed S3 Candidate.',
					contextSnapshot: {},
					configIdentity: 's3-gate-fixture',
					configuredInputSelection: ['.fixture-secret'],
					launch: async ({ outputPath }) => {
						const child = spawnHarness(
							process.execPath,
							['-e', outputScript, outputPath, options.mode ?? 'ready'],
							{
								cwd: prepared.worktreePath,
								stdio: ['pipe', 'pipe', 'pipe'],
							},
						)
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						return { child, waitForExit: waitForChildExit(child) }
					},
				}),
			})
			if (options.mode === 'partial') {
				if (produced.candidate || produced.resource.state !== 'held')
					throw new Error('Partial S3 fixture unexpectedly admitted a Candidate.')
				const heldClaim = produced.resource.metadata.claim
				if (
					typeof heldClaim !== 'object' ||
					heldClaim === null ||
					Array.isArray(heldClaim) ||
					!('stopReceiptId' in heldClaim) ||
					typeof heldClaim.stopReceiptId !== 'string'
				)
					throw new Error('Partial S3 fixture has no acknowledged terminal checkpoint.')
				if (options.continuationInputEdit)
					await writeFile(path.join(prepared.worktreePath, '.fixture-secret'), 'manual continuation bytes\n')
				const consumedAttempt = await store.read(attemptSchema, attempt.id)
				if (!consumedAttempt) throw new Error('Partial S3 fixture lost its consumed Attempt record.')
				const continued = await continueOwnedExecution({
					store,
					git,
					operation,
					checkControl: async () => (controller.signal.aborted ? 'stopping' : 'running'),
					attempt: consumedAttempt,
					workspacePath: prepared.worktreePath,
					resourceId: produced.resource.id,
					executionId: produced.execution.id,
					checkpointId: heldClaim.stopReceiptId,
					destinationKey: `s4-gate-${operation.id}`,
					instructions: 'Continue one partial S3 Candidate.',
					contextSnapshot: { fixture: 'real-s3-continuation' },
					maxConcurrent: 1,
					commitCount: async (worktreePath) =>
						Number(
							(
								await exec('git', ['-C', worktreePath, 'rev-list', '--count', `${startSha}..HEAD`])
							).stdout.trim(),
						),
					resolveSelection: async () => ({
						harness: { name: 'fixture-node', model: null },
						instructions: 'Continue one partial S3 Candidate.',
						contextSnapshot: {},
						configIdentity: 's3-gate-fixture',
						configuredInputSelection: options.continuationInputEdit ? ['.new-secret'] : ['.fixture-secret'],
						launch: async ({ outputPath }) => {
							const child = spawnHarness(process.execPath, ['-e', outputScript, outputPath, 'ready'], {
								cwd: prepared.worktreePath,
								stdio: ['pipe', 'pipe', 'pipe'],
							})
							child.stdout?.resume()
							child.stderr?.resume()
							child.stdin?.end()
							return { child, waitForExit: waitForChildExit(child) }
						},
					}),
				})
				if (!continued.candidate)
					throw new Error(
						`Real S3 continuation fixture failed to admit its Candidate: ${String(continued.execution.outcome)}`,
					)
				return {
					root,
					storePath,
					store,
					operation,
					attempt: consumedAttempt,
					workspacePath: prepared.worktreePath,
					startSha,
					inputPath,
					cleanupRepo: cleanup,
				}
			}
			if (!produced.candidate)
				throw new Error(`Real S3 fixture failed to admit its Candidate: ${String(produced.execution.outcome)}`)
			return {
				root,
				storePath,
				store,
				operation,
				attempt,
				workspacePath: prepared.worktreePath,
				startSha,
				inputPath,
				cleanupRepo: cleanup,
			}
		} catch (error) {
			await cleanup()
			throw error
		}
	})()
	const owner = { controller, settled: construction, cleanup }
	producerSetupOwners.add(owner)
	pendingProducerSetups.add(owner)
	void construction.then(
		() => pendingProducerSetups.delete(owner),
		() => pendingProducerSetups.delete(owner),
	)
	return construction
}

describe('candidate-bound verification gate core', () => {
	test('producer setup drain settles a partially constructed Repo before removing its files', async () => {
		let opened!: () => void
		let release!: () => void
		const storeOpened = new Promise<void>((resolve) => {
			opened = resolve
		})
		const held = new Promise<void>((resolve) => {
			release = resolve
		})
		let root = ''
		let store: WorkflowStore | undefined
		const previous = producerSetupTestSeam.afterStoreOpen
		producerSetupTestSeam.afterStoreOpen = async (fixtureRoot, fixtureStore) => {
			root = fixtureRoot
			store = fixtureStore
			opened()
			await held
		}
		let construction: ReturnType<typeof createS3ProducerFixture> | undefined
		let drain: Promise<void> | undefined
		try {
			construction = createS3ProducerFixture()
			void construction.catch(() => undefined)
			await storeOpened
			expect(pendingProducerSetups.size).toBe(1)
			let drained = false
			drain = drainProducerSetups().then(() => {
				drained = true
			})
			await new Promise((resolve) => setImmediate(resolve))
			expect(drained).toBe(false)
			expect(await lstat(root)).toBeDefined()
			expect(await store!.list(gateSchema)).toEqual([])
			release()
			await expect(construction).rejects.toThrow(/setup was cancelled/)
			await drain
			expect(pendingProducerSetups.size).toBe(0)
			await expect(lstat(root)).rejects.toMatchObject({ code: 'ENOENT' })
			await expect(store!.list(gateSchema)).rejects.toThrow(/closed/)
		} finally {
			producerSetupTestSeam.afterStoreOpen = previous
			release()
			await construction?.catch(() => undefined)
			await drain
		}
	})

	test('producer setup failure closes and removes its partially created private Repo', async () => {
		let root = ''
		let store: WorkflowStore | undefined
		const previous = producerSetupTestSeam.afterStoreOpen
		producerSetupTestSeam.afterStoreOpen = async (fixtureRoot, fixtureStore) => {
			root = fixtureRoot
			store = fixtureStore
			throw new Error('injected producer setup failure')
		}
		try {
			await expect(createS3ProducerFixture()).rejects.toThrow('injected producer setup failure')
			expect(pendingProducerSetups.size).toBe(0)
			await expect(lstat(root)).rejects.toMatchObject({ code: 'ENOENT' })
			await expect(store!.list(gateSchema)).rejects.toThrow(/closed/)
		} finally {
			producerSetupTestSeam.afterStoreOpen = previous
		}
	})
	test('fixture teardown aborts and settles an unawaited real gate before closing its Repo', async () => {
		const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-teardown-ready-${randomUUID()}`)
		const fixture = await createFixture([
			`trap 'printf drained; exit 130' INT; printf ready > '${ready}'; while :; do sleep 0.01; done`,
		])
		try {
			const run = runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			while ((await readFile(ready, 'utf8').catch(() => '')) !== 'ready')
				await new Promise((resolve) => setTimeout(resolve, 10))
			await drainFixtureGates()
			expect(pendingFixtureGates.size).toBe(0)
			const result = await run
			expect(result.gate.status).toBe('interrupted')
			const output = await fixture.store.readOutputChunks(result.executionId)
			expect(
				output
					.filter((row) => row.stream === 'stdout')
					.map((row) => row.payload)
					.join(''),
			).toBe('drained')
			expect(
				(await fixture.store.readHistory(receiptSchema)).some(
					(row) =>
						row.kind === 'verification-gate-terminal' && row.payload.executionId === result.executionId,
				),
			).toBe(true)
		} finally {
			await drainFixtureGates()
			await rm(ready, { force: true })
		}
	}, 15_000)

	test('admits an advanced real S3 Candidate through immutable inputs and exact owned transport, then reopens gate evidence', async () => {
		const fixture = await createS3ProducerFixture()
		try {
			const candidatesBefore = await fixture.store.list(candidateSchema)
			expect(candidatesBefore).toHaveLength(1)
			const candidate = candidatesBefore[0]!
			expect(candidate.sourceSha).not.toBe(fixture.operation.expectedSource)
			expect((await fixture.store.read(operationSchema, fixture.operation.id))?.expectedSource).toBe(
				fixture.startSha,
			)
			const resources = await fixture.store.list(resourceSchema)
			const resource = resources.find((row) => row.operationId === fixture.operation.id)!
			expect(resource.inventory).toEqual(['.fixture-secret'])
			expect(JSON.stringify(resource.metadata)).not.toContain('private synthetic fixture bytes')
			const result = await runFixtureGates({
				candidateId: candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.root,
				workspace: fixture.workspacePath,
				store: fixture.store,
			})
			expect(result.gate.status).toBe('passed')
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0]).toMatchObject({ status: 'passed', exitCode: 0 })
			const actualInputs = result.gate && (await fixture.store.read(executionSchema, result.executionId))
			expect(actualInputs?.contextSnapshot.actualInputs).toMatchObject({
				candidateSha: candidate.sourceSha,
				startedSourceSha: fixture.startSha,
				baseSha: fixture.startSha,
				attemptId: fixture.attempt.id,
				attemptOrdinal: fixture.attempt.ordinal,
				inputInventory: ['.fixture-secret'],
				inputApplicationReceiptId: resource.metadata.inputApplicationReceiptId,
			})
			const producerReceipts = (await fixture.store.readHistory(receiptSchema)).filter(
				(row) => row.operationId === fixture.operation.id,
			)
			expect(producerReceipts.map((row) => row.kind)).toEqual(
				expect.arrayContaining([
					'candidate-admitted',
					'execution-inputs-applied',
					'worktree-inputs-created',
					'execution-terminal',
					'execution-resource-stopped',
				]),
			)
			await fixture.store.close()
			const reopened = await WorkflowStore.open({
				filePath: fixture.storePath,
				projectRoot: fixture.root,
				projectId: 's3-gate-fixture',
			})
			try {
				const persistedGate = await reopened.read(gateSchema, result.gate.id)
				const persistedExecution = await reopened.read(executionSchema, result.executionId)
				expect(persistedGate).toMatchObject({
					candidateId: candidate.id,
					status: 'passed',
					inputKey: result.gate.inputKey,
				})
				expect(persistedExecution?.contextSnapshot.actualInputs).toEqual(
					actualInputs?.contextSnapshot.actualInputs,
				)
				expect((await reopened.read(operationSchema, fixture.operation.id))?.expectedSource).toBe(
					fixture.startSha,
				)
				expect((await reopened.list(candidateSchema)).map((row) => row.id)).toEqual([candidate.id])
			} finally {
				await reopened.close()
			}
		} finally {
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
		}
	}, 15_000)

	test('reuses only an exact explicitly selected immutable Gate without changing history or rerunning its command', async () => {
		const { fixture, first } = preparedReuseFixtures.get('reuse')!
		const gateBytes = JSON.stringify(await fixture.store.readHistory(gateSchema))
		const executionBytes = JSON.stringify(await fixture.store.readHistory(executionSchema))
		const reused = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
			reuseGateId: first.gate.id,
		})
		expect(reused).toMatchObject({
			reused: true,
			gate: first.gate,
			executionId: first.executionId,
			failureEvidence: null,
		})
		expect(JSON.stringify(await fixture.store.readHistory(gateSchema))).toBe(gateBytes)
		expect(JSON.stringify(await fixture.store.readHistory(executionSchema))).toBe(executionBytes)
		expect(await readFile(reusableGateMarker, 'utf8')).toBe('x')
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
	})

	test('changed Gate policy falls through to a full command-1 run', async () => {
		const { fixture, first } = preparedReuseFixtures.get('policy')!
		const changedPolicy = await withGatePolicy(fixture, `printf y >> '${changedPolicyMarker}'`, () =>
			runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
				reuseGateId: first.gate.id,
			}),
		)
		expect(changedPolicy.reused).toBe(false)
		expect(changedPolicy.reuseMissReason).toContain('replaying the full policy from command 1')
		expect(changedPolicy.gate.id).not.toBe(first.gate.id)
		expect(await readFile(changedPolicyMarker, 'utf8')).toBe('xy')
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
	})

	test('explicit retry replays command 1 even when the selected Gate is otherwise reusable', async () => {
		const { fixture, first } = preparedReuseFixtures.get('retry')!
		const retry = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
			reuseGateId: first.gate.id,
			retry: true,
		})
		expect(retry).toMatchObject({
			reused: false,
			gate: {
				status: 'passed',
				commands: [{ command: `printf x >> '${explicitRetryMarker}'`, status: 'passed' }],
			},
		})
		expect(await readFile(explicitRetryMarker, 'utf8')).toBe('xx')
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
	})

	test('reuses truthful empty-policy evidence without claiming a CI pass or creating new records', async () => {
		const { fixture, first } = preparedReuseFixtures.get('empty')!
		const gateRows = JSON.stringify(await fixture.store.readHistory(gateSchema))
		const executionRows = JSON.stringify(await fixture.store.readHistory(executionSchema))
		const receiptsBefore = JSON.stringify(await fixture.store.readHistory(receiptSchema))
		const reused = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'change-assess',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
			reuseGateId: first.gate.id,
		})
		expect(first.gate.status).toBe('empty')
		expect(reused).toMatchObject({ reused: true, gate: first.gate, executionId: first.executionId })
		expect(JSON.stringify(await fixture.store.readHistory(gateSchema))).toBe(gateRows)
		expect(JSON.stringify(await fixture.store.readHistory(executionSchema))).toBe(executionRows)
		expect(JSON.stringify(await fixture.store.readHistory(receiptSchema))).toBe(receiptsBefore)
	})

	test('a newer failed Gate prevents reuse of an older passed Gate for the same candidate/attempt/phase', async () => {
		const fixture = latestGateFixture
		const passed = latestPassedGate
		if (!fixture || !passed) throw new Error('Prepared latest-failure fixture was not created in beforeAll.')
		const latestPolicyRun = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
			reuseGateId: passed.gate.id,
		})
		expect(latestPolicyRun.reused).toBe(false)
		expect(latestPolicyRun.gate.id).not.toBe(passed.gate.id)
		expect(latestPolicyRun.gate.status).toBe('passed')
		expect(latestPolicyRun.gate.commands.map((command) => command.command)).toEqual(
			passed.gate.commands.map((command) => command.command),
		)
		expect(latestGateMarker).not.toBeNull()
		expect(await readFile(latestGateMarker!, 'utf8')).toBe('xx')
	})

	let sourceReuseFixture: { fixture: Fixture; first: GateRunResult } | undefined
	beforeEach(async (context) => {
		if (!context.task.name.includes('refuses selected Gate reuse after a real source edit without reverting it'))
			return
		const fixture = await createPreparedFixture([':'])
		isolatedPreparedFixtures.push(fixture)
		const first = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		sourceReuseFixture = { fixture, first }
	}, 15_000)

	test('refuses selected Gate reuse after a real source edit without reverting it', async () => {
		const { fixture, first } = sourceReuseFixture!
		const changed = 'S4 changed source must remain\n'
		const sourcePath = path.join(fixture.workspace, 'README.md')
		const original = await readFile(sourcePath, 'utf8')
		try {
			await writeFile(sourcePath, changed)
			await expect(
				runFixtureGates({
					candidateId: fixture.candidate.id,
					attemptId: fixture.attempt.id,
					step: 'implement',
					projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace,
					store: fixture.store,
					reuseGateId: first.gate.id,
				}),
			).rejects.toThrow(/committed source snapshot/)
			expect(await readFile(sourcePath, 'utf8')).toBe(changed)
			expect(await fixture.store.readHistory(gateSchema)).toHaveLength(1)
		} finally {
			await writeFile(sourcePath, original)
		}
	})

	test('refuses selected Gate reuse after a real applied-input change', async () => {
		const marker = preparedInputReuseMarker
		const { fixture, first } = preparedReuseFixtures.get('input')!
		try {
			await writeFile(path.join(fixture.workspace, '.fixture-secret'), 'changed applied input bytes\\n')
			await expect(
				runFixtureGates({
					candidateId: fixture.candidate.id,
					attemptId: fixture.attempt.id,
					step: 'implement',
					projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace,
					store: fixture.store,
					reuseGateId: first.gate.id,
				}),
			).rejects.toThrow(/copied input|applied-input|observation/)
			expect(await readFile(marker, 'utf8')).toBe('')
			expect(await fixture.store.readHistory(gateSchema)).toHaveLength(1)
		} finally {
			await rm(marker, { force: true })
		}
	})

	test('a failed Gate retry reruns the complete policy beginning at command 1', async () => {
		if (!failedRetryFixture) throw new Error('Failed retry fixture is not prepared.')
		const { fixture, first: failed, marker } = failedRetryFixture
		const raw = JSON.parse((await readFile(fixture.storePath, 'utf8')) as string) as {
			trowelExecution: Record<string, Record<string, unknown>>
		}
		const persisted = raw.trowelExecution[failed.executionId]
		expect(failed.gate.status).toBe('failed')
		expect(persisted?.outcome).toBe('failed')
		const persistedCommands = (await fixture.store.read(gateSchema, failed.gate.id))?.commands ?? []
		expect(persistedCommands.map((command) => command.command)).toEqual([`printf x >> '${marker}'`, 'exit 7'])
		expect(failed.failureEvidence?.category).toBe('verified-command-failure')
		expect(await readFile(marker, 'utf8')).toBe('x')
		const retry = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
			reuseGateId: failed.gate.id,
			retry: true,
		})
		expect(retry.reused).toBe(false)
		expect(retry.gate.commands.map((command) => command.command)).toEqual([`printf x >> '${marker}'`, 'exit 7'])
		expect(await readFile(marker, 'utf8')).toBe('xx')
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
		await rm(marker, { force: true })
	})

	test('an interrupted Gate retry reruns command 1 and does not resume at the interrupted command', async () => {
		if (!interruptedRetryFixture) throw new Error('Interrupted retry fixture is not prepared.')
		const { fixture, first: interrupted, marker, policy: interruptedPolicy } = interruptedRetryFixture
		expect(interrupted.gate.status).toBe('interrupted')
		expect(interrupted.failureEvidence?.category).toBe('interrupted')
		expect(await readFile(marker, 'utf8')).toBe('x')
		const retry = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
			reuseGateId: interrupted.gate.id,
			retry: true,
		})
		expect(retry.reused).toBe(false)
		expect(retry.gate.commands.map((command) => command.command)).toEqual(interruptedPolicy)
		expect(await readFile(marker, 'utf8')).toBe('xx')
		await fixture.store.close().catch(() => undefined)
		await fixture.cleanupRepo()
		await rm(fixture.ownerRoot, { recursive: true, force: true })
	})

	test.each(['slice-merge', 'change-merge', 'post-merge'] as const)(
		'never reuses implementation evidence for assembled %s phase',
		async (step) => {
			const prepared = preparedAssembledFixtures.find((item) => item.step === step)
			const fixture = prepared?.fixture
			const first = prepared?.first
			if (!fixture || !first || !prepared)
				throw new Error('Prepared assembled-phase fixture was not created in beforeAll.')
			const before = await readFile(prepared.marker, 'utf8')
			const originalGate = await fixture.store.read(gateSchema, first.gate.id)
			const second = await runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step,
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
				reuseGateId: first.gate.id,
			})
			expect(second.reused).toBe(false)
			expect(second.gate.id).not.toBe(first.gate.id)
			expect(second.gate.commands.map((command) => command.command)).toEqual([prepared.policy])
			expect(await readFile(prepared.marker, 'utf8')).toBe(`${before}x`)
			expect(await fixture.store.read(gateSchema, first.gate.id)).toEqual(originalGate)
		},
	)

	describe.each(['survival', 'replacement-refusal'] as const)('controller loss %s fixture', (contract) => {
		let ready: string, release: string, finished: string, fixture: Awaited<ReturnType<typeof createFixture>>
		beforeEach(async () => {
			const started = performance.now()
			ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-orphan-ready-${randomUUID()}`)
			release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-orphan-release-${randomUUID()}`)
			finished = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-orphan-finished-${randomUUID()}`)
			const survivingChild = `const fs=require('node:fs');fs.writeFileSync(${JSON.stringify(ready)},String(process.pid));const timer=setInterval(()=>{if(fs.existsSync(${JSON.stringify(release)})){clearInterval(timer);fs.writeFileSync(${JSON.stringify(finished)},'done')}},10)`
			fixture = await createFixture([`node -e ${JSON.stringify(survivingChild).replace(/\$/g, '\\$')}`])
			expect(
				performance.now() - started,
				'Controller-loss producer prerequisite exceeded original 5000ms',
			).toBeLessThanOrEqual(5_000)
		})
		async function* exerciseController() {
			const { spawn: spawnController } = await import('node:child_process')
			const { pathToFileURL } = await import('node:url')
			const source = `
			const { WorkflowStore } = await import(${JSON.stringify(pathToFileURL(path.resolve('src/storages/workflow-store.ts')).href)})
			const { runCandidateGates } = await import(${JSON.stringify(pathToFileURL(path.resolve('src/work/gates.ts')).href)})
			const request = JSON.parse(process.argv[1])
			const store = await WorkflowStore.open({filePath:request.storePath,projectRoot:request.projectRoot,projectId:'s3-gate-fixture'})
			try { await runCandidateGates({...request,store}) } finally { await store.close() }
		`
			const controller = spawnController(
				process.execPath,
				[
					'--input-type=module',
					'-e',
					source,
					JSON.stringify({
						candidateId: fixture.candidate.id,
						attemptId: fixture.attempt.id,
						step: 'implement',
						projectRoot: fixture.ownerRoot,
						workspace: fixture.workspace,
						storePath: fixture.storePath,
					}),
				],
				{ stdio: ['ignore', 'ignore', 'pipe'] },
			)
			let errors = ''
			controller.stderr?.on('data', (bytes) => {
				errors += String(bytes)
			})
			const closed = new Promise<void>((resolve) => controller.once('close', () => resolve()))
			try {
				const started = performance.now()
				for (
					;
					performance.now() - started < 5000 &&
					controller.exitCode === null &&
					controller.signalCode === null &&
					!(await readFile(ready).then(
						() => true,
						() => false,
					));
				)
					await new Promise((resolve) => setTimeout(resolve, 10))
				const shellPid = Number(
					await readFile(ready, 'utf8').catch(() => {
						throw new Error(`Gate child never started: ${errors}`)
					}),
				)
				yield
				const resource = (await fixture.store.list(resourceSchema)).find(
					(row) => row.kind === 'verification-gate',
				)
				expect(resource).toMatchObject({
					state: 'active',
					metadata: { claim: { phase: 'running', originalExitObserved: false } },
				})
				controller.kill('SIGKILL')
				await closed
				expect(() => process.kill(shellPid, 0)).not.toThrow()
				if (contract === 'survival') {
					// Controller death is not child cessation or a stopped-writer ACK.
					expect(await fixture.store.read(resourceSchema, resource!.id)).toEqual(resource)
					expect(
						(await fixture.store.readHistory(receiptSchema)).filter(
							(row) =>
								row.kind === 'verification-gate-command-acknowledged' ||
								row.kind === 'verification-gate-terminal',
						),
					).toEqual([])
				} else {
					// Keep real loss -> admission -> held evidence in one callback.
					await expect(
						runFixtureGates({
							candidateId: fixture.candidate.id,
							attemptId: fixture.attempt.id,
							step: 'implement',
							projectRoot: fixture.ownerRoot,
							workspace: fixture.workspace,
							store: fixture.store,
							retry: true,
						}),
					).rejects.toThrow(/stop acknowledgment/)
					expect(await fixture.store.read(resourceSchema, resource!.id)).toMatchObject({
						state: 'held',
						metadata: { claim: { phase: 'unknown', originalExitObserved: false } },
					})
				}
				expect(await fixture.store.list(gateSchema)).toEqual([])
				expect(
					(await fixture.store.readHistory(receiptSchema)).filter(
						(row) => row.kind === 'human-stopped-writer-confirmed',
					),
				).toEqual([])
			} finally {
				if (controller.exitCode === null && controller.signalCode === null) controller.kill('SIGKILL')
				await closed
				await writeFile(release, 'release exact fixture child')
				for (
					let tries = 0;
					tries < 200 &&
					!(await readFile(finished).then(
						() => true,
						() => false,
					));
					tries++
				)
					await new Promise((resolve) => setTimeout(resolve, 10))
				await readFile(finished).catch(() => {
					throw new Error(
						`Exact Gate child did not acknowledge release; preserve ${ready}, ${release}, ${finished}.`,
					)
				})
				await Promise.all([ready, release, finished].map((file) => rm(file, { force: true })))
			}
		}
		let controllerPhases: ReturnType<typeof exerciseController>
		beforeEach(async () => {
			controllerPhases = exerciseController()
			const started = performance.now()
			expect((await controllerPhases.next()).done).toBe(false)
			expect(
				performance.now() - started,
				'Actual surviving Gate launch exceeded original 5000ms',
			).toBeLessThanOrEqual(5000)
		})
		afterEach(async () => {
			await controllerPhases?.return()
		})
		test(`controller loss preserves the real surviving gate (${contract})`, async () => {
			expect((await controllerPhases.next()).done).toBe(true)
		})
	})

	let typedFailureFixture: Fixture | undefined
	beforeEach(async (context) => {
		if (
			!context.task.name.includes(
				'returns typed failure evidence from persisted Gate/Execution and exact output rows',
			)
		)
			return
		typedFailureFixture = await createPreparedFixture(["printf 'verified failure\\n'; exit 7"])
		isolatedPreparedFixtures.push(typedFailureFixture)
	})

	test('returns typed failure evidence from persisted Gate/Execution and exact output rows', async () => {
		const fixture = typedFailureFixture!
		const result = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		expect(result.failureEvidence).toMatchObject({
			kind: 'gate-failure-evidence.v1',
			category: 'verified-command-failure',
			gateId: result.gate.id,
			executionId: result.executionId,
			candidateId: fixture.candidate.id,
			persistedOutputComplete: true,
			commands: [{ index: 0, status: 'failed', exitCode: 7, stdoutComplete: true, stderrComplete: true }],
			appendFailures: [],
		})
		const rows = await fixture.store.readOutputChunks(result.executionId)
		expect(result.failureEvidence?.persistedOutputChunkIds).toEqual(rows.map((row) => row.id))
	})

	test.each(['sequence', 'bytes'] as const)(
		'refuses selected reuse after reopened persisted chunk %s drift and then replays full policy',
		async (corruption) => {
			const prepared = preparedCorruptionFixtures.find((item) => item.corruption === corruption)
			if (!prepared) throw new Error(`Prepared ${corruption} corruption fixture is absent.`)
			const { fixture, first, marker: preparedMarker, policy } = prepared
			expect(policy).toContain('persisted output')
			expect(await readFile(preparedMarker, 'utf8')).toBe('x')
			await rewritePersistedGateEvidence(fixture, {
				executionId: first.executionId,
				output: (chunk) =>
					chunk.stream !== 'stdout'
						? chunk
						: corruption === 'sequence'
							? { ...chunk, sequence: '9' }
							: { ...chunk, payload: `${chunk.payload}!`, encodedBytes: chunk.encodedBytes + 1 },
			})
			const result = await runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
				reuseGateId: first.gate.id,
			})
			expect(result.reused).toBe(false)
			expect(result.gate.commands.map((command) => command.command)).toEqual([policy])
			expect(await readFile(preparedMarker, 'utf8')).toBe('xx')
		},
	)

	test('admits current observations after S3 continuation input edit without rewriting creation receipt', async () => {
		const fixture = continuationObservationFixture
		if (!fixture) throw new Error('Real S3 continuation observation fixture was not created in beforeAll.')
		const candidate = fixture.candidate
		const resource = (await fixture.store.list(resourceSchema)).find(
			(row) => row.operationId === fixture.operation.id,
		)!
		const producerReceipts = (await fixture.store.readHistory(receiptSchema)).filter(
			(row) => row.operationId === fixture.operation.id,
		)
		const applicationReceipt = producerReceipts.find(
			(row) => row.id === resource.metadata.inputApplicationReceiptId,
		)!
		const creationReceipt = producerReceipts.find((row) => row.id === applicationReceipt.payload.creationReceiptId)!
		const originalSnapshot = applicationReceipt.payload.snapshot
		const parsedSnapshot = parseInputApplicationSnapshot(originalSnapshot)
		if (!parsedSnapshot) throw new Error('Continuation fixture lost its original applied-input snapshot.')
		const producerExecution = await fixture.store.read(
			executionSchema,
			applicationReceipt.payload.executionId as string,
		)
		const candidateReceipt = producerReceipts.find(
			(row) => row.kind === 'candidate-admitted' && row.payload.candidateId === candidate.id,
		)!
		const originalObservationKey = candidateReceipt.payload.inputObservationKey
		const result = await runFixtureGates({
			candidateId: candidate.id,
			attemptId: fixture.attempt.id,
			step: 'implement',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		expect(result.gate.status).toBe('passed')
		expect(result.gate.commands).toHaveLength(2)
		expect(await readFile(path.join(fixture.workspace, '.fixture-secret'), 'utf8')).toBe(
			'manual continuation bytes\n',
		)
		expect((await fixture.store.read(resourceSchema, resource.id))?.inventory).toEqual(['.fixture-secret'])
		expect((await fixture.store.read(receiptSchema, applicationReceipt.id))?.payload.snapshot).toEqual(
			originalSnapshot,
		)
		expect((await fixture.store.read(receiptSchema, creationReceipt.id))?.payload.snapshot).toEqual(
			originalSnapshot,
		)
		expect((await fixture.store.read(receiptSchema, candidateReceipt.id))?.payload.inputObservationKey).toBe(
			originalObservationKey,
		)
		expect(
			(await fixture.store.read(executionSchema, producerExecution!.id))?.metadata
				.currentAppliedInputObservations,
		).toEqual(producerExecution?.metadata.currentAppliedInputObservations)
		const gateExecution = await fixture.store.read(executionSchema, result.executionId)
		expect(gateExecution?.contextSnapshot.actualInputs).toMatchObject({ inputInventory: ['.fixture-secret'] })
		expect(gateExecution?.contextSnapshot.actualInputs).toMatchObject({
			inputObservations: await observeAppliedInputContents(parsedSnapshot),
		})
		expect((await observeAppliedInputContents(parsedSnapshot))[0]?.digest).not.toBe(
			parsedSnapshot.entries[0]?.destinationDigest,
		)
	})

	test('rejects fixture-lookalike input without real producer evidence before command launch', async () => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-fixture-lookalike-${randomUUID()}`)
		const fixture = await createUnprovenFixture([`touch '${marker}'`])
		try {
			const forgedRequest = {
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement' as const,
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
				fixtureAdmission: {
					kind: 'host-input-free-fixture' as const,
					candidateId: fixture.candidate.id,
					operationId: fixture.operation.id,
					sourceSha: fixture.candidate.sourceSha,
				},
			}
			await expect(runFixtureGates(forgedRequest)).rejects.toThrow(
				/exact immutable S3 candidate-admitted receipt/,
			)
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			expect(await fixture.store.list(gateSchema)).toEqual([])
		} finally {
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
			await rm(marker, { force: true })
		}
	})

	test('refuses missing producer receipt and stale copied input before any shell command', async () => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-refused-${randomUUID()}`)
		const fixture = await createUnprovenFixture([`touch '${marker}'`])
		await expect(
			runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			}),
		).rejects.toThrow(/exact immutable S3 candidate-admitted receipt/)
		expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		expect(await fixture.store.list(gateSchema)).toEqual([])

		const produced = await createS3ProducerFixture()
		try {
			const candidate = (await produced.store.list(candidateSchema))[0]!
			await writeFile(path.join(produced.workspacePath, '.fixture-secret'), 'changed private fixture bytes\n')
			await expect(
				runFixtureGates({
					candidateId: candidate.id,
					attemptId: produced.attempt.id,
					step: 'implement',
					projectRoot: produced.root,
					workspace: produced.workspacePath,
					store: produced.store,
				}),
			).rejects.toThrow(/copied input|applied-input|observation/)
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			expect(await produced.store.list(gateSchema)).toEqual([])
		} finally {
			await produced.store.close().catch(() => undefined)
			await produced.cleanupRepo()
			await rm(marker, { force: true })
		}
	})
	test('fails a real S3 gate command when an applied input drifts during execution', async () => {
		const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-input-ready-${randomUUID()}`)
		const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-input-release-${randomUUID()}`)
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-input-later-${randomUUID()}`)
		const fixture = await createS3ProducerFixture()
		let run: Promise<GateRunResult> | undefined
		try {
			const candidate = (await fixture.store.list(candidateSchema))[0]!
			const waitForDrift = `const fs=require('node:fs');fs.writeFileSync(${JSON.stringify(ready)},'ready');const timer=setInterval(()=>{if(fs.existsSync(${JSON.stringify(release)})){clearInterval(timer);process.stdout.write('done')}},10)`
			await writeFile(
				pathForProject(fixture.root),
				JSON.stringify({
					storage: { type: 'json', path: '.trowel/workflow.json' },
					harness: { type: 'claude' },
					work: {
						gate: [`node -e ${JSON.stringify(waitForDrift).replace(/\$/g, '\\$')}`, `touch '${marker}'`],
					},
				}),
				'utf8',
			)
			run = runFixtureGates({
				candidateId: candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.root,
				workspace: fixture.workspacePath,
				store: fixture.store,
			})
			let commandReady = false
			for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
				commandReady = await readFile(ready, 'utf8')
					.then((value) => value === 'ready')
					.catch(() => false)
				if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
			}
			expect(commandReady).toBe(true)
			await writeFile(path.join(fixture.workspacePath, '.fixture-secret'), 'during-gate drift\n')
			await writeFile(release, 'continue')
			const result = await run
			expect(result.gate).toMatchObject({ status: 'failed' })
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0]).toMatchObject({ status: 'failed' })
			expect(await readFile(path.join(fixture.workspacePath, '.fixture-secret'), 'utf8')).toBe(
				'during-gate drift\n',
			)
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			const reopened = await WorkflowStore.open({
				filePath: fixture.storePath,
				projectRoot: fixture.root,
				projectId: 's3-gate-fixture',
			})
			try {
				const persisted = {
					execution: await reopened.read(executionSchema, result.executionId),
					gate: await reopened.read(gateSchema, result.gate.id),
				}
				expect(persisted.gate?.status).toBe('failed')
				expect(persisted.execution?.metadata.finalAdmission).toMatchObject({ admissible: false })
			} finally {
				await reopened.close()
			}
		} finally {
			// Release the exact child and join its Gate before closing the store.
			await writeFile(release, 'continue')
			await run?.catch(() => undefined)
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
		}
	})

	describe.each(['inode', 'bytes'] as const)('S3 transport %s tampering (integration)', (mutation) => {
		let preparation: ReturnType<typeof createS3ProducerFixture> | undefined
		let fixture: Awaited<ReturnType<typeof createS3ProducerFixture>> | undefined
		let pending: Promise<void> | undefined
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-transport-${mutation}-${randomUUID()}`)
		beforeEach(async () => {
			preparation = createS3ProducerFixture()
			fixture = await preparation
		})
		afterEach(async () => {
			await preparation?.catch(() => undefined)
			await pending?.catch(() => undefined)
			if (fixture) {
				await fixture.store.close()
				await fixture.cleanupRepo()
			}
			await rm(marker, { force: true })
		})
		test('rejects tampering before any gate command or evidence', async () => {
			pending = (async () => {
				const produced = fixture!
				const candidate = (await produced.store.list(candidateSchema))[0]!
				const resource = (await produced.store.list(resourceSchema)).find(
					(row) => row.operationId === produced.operation.id,
				)!
				const transport = resource.metadata.transport as { path: string }
				if (mutation === 'bytes') await writeFile(transport.path, '{"tampered":true}')
				else {
					const bytes = await readFile(transport.path)
					const retired = `${transport.path}.old-fixture-inode`
					await (await import('node:fs/promises')).rename(transport.path, retired)
					await writeFile(transport.path, bytes)
					const oldStat = await (await import('node:fs/promises')).stat(retired)
					const newStat = await (await import('node:fs/promises')).stat(transport.path)
					expect([newStat.dev, newStat.ino]).not.toEqual([oldStat.dev, oldStat.ino])
				}
				await writeFile(
					pathForProject(produced.root),
					JSON.stringify({
						storage: { type: 'json', path: '.trowel/workflow.json' },
						harness: { type: 'claude' },
						work: { gate: [`touch '${marker}'`] },
					}),
					'utf8',
				)
				await expect(
					runFixtureGates({
						candidateId: candidate.id,
						attemptId: produced.attempt.id,
						step: 'implement',
						projectRoot: produced.root,
						workspace: produced.workspacePath,
						store: produced.store,
					}),
				).rejects.toThrow(mutation === 'inode' ? /physical path\/dev\/ino changed/ : /transport/i)
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				expect(await produced.store.list(gateSchema)).toEqual([])
			})()
			await pending
		})
	})

	test('runs real ordered non-login shell commands with exact host phase/context, owner config, Unicode streams and Repo reopen', async () => {
		const marker = orderedMarker
		const fixture = preparedOrderedFixture
		const keys = [
			'TROWEL_GATE_STEP',
			'TROWEL_CHANGE_ID',
			'TROWEL_OPERATION_ID',
			'TROWEL_SLICE_IDS',
			'TROWEL_CANDIDATE_SHA',
			'TROWEL_BASE_SHA',
			'TROWEL_REVISION_ID',
		]
		const previous = Object.fromEntries(keys.map((key) => [key, process.env[key]]))
		for (const key of keys) process.env[key] = `forged-${key}`
		process.env.GATE_SECRET_SENTINEL = 'secret-value-must-not-be-logged'
		try {
			const result = await runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: fixture.phase,
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			expect(result.gate.status).toBe('failed')
			expect(result.gate.policy).toHaveLength(3)
			expect(result.gate.commands).toHaveLength(2)
			expect(result.gate.commands[0]).toMatchObject({
				status: 'passed',
				exitCode: 0,
				sourceReadOnlyAdmissible: true,
			})
			expect(result.gate.commands[1]).toMatchObject({ status: 'failed', exitCode: 7 })
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(persisted.gate).toMatchObject({ step: 'implement', status: 'failed', policy: result.gate.policy })
			expect(persisted.execution).toMatchObject({
				attempt: fixture.attempt.ordinal,
				metadata: {
					gateKind: 'verification',
					attemptId: fixture.attempt.id,
					attemptOrdinal: fixture.attempt.ordinal,
				},
			})
			const stdout = persisted.output
				.filter((chunk) => chunk.stream === 'stdout')
				.map((chunk) => chunk.payload)
				.join('')
			const stderr = persisted.output
				.filter((chunk) => chunk.stream === 'stderr')
				.map((chunk) => chunk.payload)
				.join('')
			expect(stdout).toContain(
				`implement|1|${fixture.operation.id}|[]|${fixture.candidate.sourceSha}|${fixture.candidate.revisionId}|${fixture.candidate.baseSha}`,
			)
			expect(stdout).toContain('out λ🙂')
			expect(stderr).toContain('err 漢字')
			expect(stderr).toContain('failed λ')
			const commandEvidence = persisted.gate?.commands as Array<{
				stdout: { chunkCount: number; firstSequence: string | null; lastSequence: string | null }
				stderr: { chunkCount: number; firstSequence: string | null; lastSequence: string | null }
			}>
			const streamChunks = {
				stdout: persisted.output.filter((chunk) => chunk.stream === 'stdout'),
				stderr: persisted.output.filter((chunk) => chunk.stream === 'stderr'),
			}
			const streamOffsets = { stdout: 0, stderr: 0 }
			for (const command of commandEvidence) {
				for (const stream of ['stdout', 'stderr'] as const) {
					const evidence = command[stream]
					const actual = streamChunks[stream].slice(
						streamOffsets[stream],
						streamOffsets[stream] + evidence.chunkCount,
					)
					expect(actual).toHaveLength(evidence.chunkCount)
					expect(evidence.firstSequence).toBe(actual[0]?.sequence ?? null)
					expect(evidence.lastSequence).toBe(actual.at(-1)?.sequence ?? null)
					streamOffsets[stream] += evidence.chunkCount
				}
			}
			expect(streamOffsets).toEqual({ stdout: streamChunks.stdout.length, stderr: streamChunks.stderr.length })
			expect(
				JSON.stringify({ gate: persisted.gate, execution: persisted.execution, output: persisted.output }),
			).not.toContain('secret-value-must-not-be-logged')
			expect(
				await readFile(path.join(fixture.workspace, 'candidate-config-was-used'), 'utf8').catch(() => null),
			).toBeNull()
		} finally {
			for (const [key, value] of Object.entries(previous)) {
				if (value === undefined) delete process.env[key]
				else process.env[key] = value
			}
			delete process.env.GATE_SECRET_SENTINEL
			await rm(marker, { force: true })
		}
	})

	test('records an empty owner policy as empty, never as a CI pass', async () => {
		const fixture = await createFixture([], { phase: 'change-assess' })
		const result = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'change-assess',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		const persisted = await readBack(fixture, result.executionId, result.gate.id)
		expect(result.gate).toMatchObject({ status: 'empty', policy: [], commands: [] })
		expect(persisted.output).toEqual([])
		expect(persisted.execution?.outcome).toBe('empty')
	})

	test('uses the exact phase vocabulary and clears inherited base when the candidate has none', async () => {
		expect(gatePhases).toEqual([
			'implement',
			'repair',
			'resolve-conflict',
			'change-assess',
			'slice-merge',
			'change-merge',
			'post-merge',
		])
		const fixture = await createFixture([`printf '%s' "${'${TROWEL_BASE_SHA-absent}'}"`], {
			phase: 'post-merge',
			base: false,
		})
		const priorBase = process.env.TROWEL_BASE_SHA
		process.env.TROWEL_BASE_SHA = 'ambient-must-be-cleared'
		try {
			const result = await runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'post-merge',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(result.gate.status).toBe('passed')
			expect(persisted.gate?.step).toBe('post-merge')
			expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('absent')
			expect(persisted.execution?.contextSnapshot).not.toHaveProperty('reservedEnvironment.TROWEL_BASE_SHA')
			expect(persisted.execution?.metadata.finalAdmission).toEqual({ admissible: true, reason: null })
		} finally {
			if (priorBase === undefined) delete process.env.TROWEL_BASE_SHA
			else process.env.TROWEL_BASE_SHA = priorBase
		}
	})

	test('retains every byte above the former 1 MiB cap in UTF-8 bounded chunks', async () => {
		const largeBytes = 1_100_000
		const fixture = await createFixture([`printf '%*s' ${largeBytes} '' | tr ' ' 'a'; printf ' λ🙂'`], {
			phase: 'repair',
		})
		const result = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'repair',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		const persisted = await readBack(fixture, result.executionId, result.gate.id)
		const output = persisted.output
			.filter((chunk) => chunk.stream === 'stdout')
			.map((chunk) => chunk.payload)
			.join('')
		const expected = `${'a'.repeat(largeBytes)} λ🙂`
		expect(result.gate.status).toBe('passed')
		expect(createHash('sha256').update(output).digest('hex')).toBe(
			createHash('sha256').update(expected).digest('hex'),
		)
		expect(output).toBe(expected)
		expect(persisted.output.every((chunk) => chunk.encodedBytes <= 64 * 1024)).toBe(true)
		expect(persisted.output.every((chunk) => chunk.encodedBytes === Buffer.byteLength(chunk.payload, 'utf8'))).toBe(
			true,
		)
	})

	test('keeps the actual Repo append rejection as an unknown bounded chunk and skips later commands', async () => {
		const marker = appendFailureMarker
		const fixture = appendFailureFixture
		if (!fixture) throw new Error('Append-failure real S3 fixture was not prepared before the test.')
		const append = fixture.store.appendOutputChunk.bind(fixture.store)
		let injected = false
		fixture.store.appendOutputChunk = async (chunk) => {
			if (!injected) {
				injected = true
				const { WorkflowRepositoryError } = await import('../storages/workflow-store.ts')
				throw new WorkflowRepositoryError('stale-transition', 'typed transient sequence rejection')
			}
			return append(chunk)
		}
		try {
			const result = await runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			expect(result.gate.status).toBe('failed')
			expect(result.gate.commands).toHaveLength(1)
			expect(result.outputAppendFailures).toHaveLength(1)
			expect(result.outputAppendFailures[0]).toMatchObject({
				persistence: 'unknown',
				error: 'typed transient sequence rejection',
				chunk: { stream: 'stdout', sequence: '1', payload: 'unacknowledged λ🙂' },
			})
			expect(result.failureEvidence).toMatchObject({
				kind: 'gate-failure-evidence.v1',
				category: 'output-incomplete',
				persistedOutputComplete: false,
				appendFailures: [
					{
						stream: 'stdout',
						sequence: '1',
						persistence: 'unknown',
						error: 'typed transient sequence rejection',
						payloadStatus: 'not-known-persisted',
					},
				],
			})
			expect(JSON.stringify(result.failureEvidence)).not.toContain('unacknowledged λ🙂')
			expect(Buffer.byteLength(result.outputAppendFailures[0].chunk.payload, 'utf8')).toBeLessThanOrEqual(
				maximumOutputChunkBytes,
			)
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(persisted.gate?.status).toBe('failed')
			expect(persisted.output).toEqual([])
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		} finally {
			await rm(marker, { force: true })
		}
	})

	test.each(['changed', 'invalid', 'missing'] as const)(
		'holds active Gate policy %s without later shell effects or fabricated command failure',
		async (mutation) => {
			const ready = path.join(tmpdir(), `trowel-gate-policy-ready-${randomUUID()}`)
			const release = path.join(tmpdir(), `trowel-gate-policy-release-${randomUUID()}`)
			const marker = path.join(tmpdir(), `trowel-gate-policy-later-${randomUUID()}`)
			const policy = [
				`printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done; printf done`,
				`touch '${marker}'`,
			]
			const fixture = await createFixture(policy)
			const configPath = pathForProject(fixture.ownerRoot)
			let run: Promise<GateRunResult> | undefined
			try {
				run = runFixtureGates({
					candidateId: fixture.candidate.id,
					attemptId: fixture.attempt.id,
					step: 'implement',
					projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace,
					store: fixture.store,
				})
				let commandReady = false
				for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
					commandReady = await readFile(ready, 'utf8')
						.then((value) => value === 'ready')
						.catch(() => false)
					if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(commandReady).toBe(true)
				if (mutation === 'missing') await rm(configPath)
				else if (mutation === 'invalid') await writeFile(configPath, '{invalid policy bytes')
				else {
					const config = JSON.parse(await readFile(configPath, 'utf8'))
					config.work.gate = [...policy].reverse()
					await writeFile(configPath, JSON.stringify(config))
				}
				await writeFile(release, 'continue')
				const result = await run
				expect(result.gate).toMatchObject({ status: 'failed', policy })
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({
					exitCode: 0,
					spawnError: null,
					streamError: null,
					sourceReadOnlyAdmissible: true,
				})
				expect(result.failureEvidence).toMatchObject({
					category: 'admission-hold',
					finalAdmission: { admissible: false, reason: expect.stringMatching(/policy/i) },
				})
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate).toMatchObject({ status: 'failed', policy })
				expect(persisted.execution).toMatchObject({
					outcome: 'failed',
					metadata: { finalAdmission: { admissible: false }, outcomeSnapshot: 'failed' },
				})
				expect(
					persisted.output
						.filter((chunk) => chunk.stream === 'stdout')
						.map((chunk) => chunk.payload)
						.join(''),
				).toBe('done')
			} finally {
				await writeFile(release, 'release fixture')
				await run?.catch(() => undefined)
				await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
			}
		},
	)

	test('holds Gate policy drift at terminal insertion with coherent reopened evidence', async () => {
		const fixture = await createFixture(['printf terminal'])
		const configPath = pathForProject(fixture.ownerRoot)
		const insertImmutable = fixture.store.insertImmutable.bind(fixture.store)
		let changed = false
		fixture.store.insertImmutable = async (schema, record) => {
			const inserted = await insertImmutable(schema, record)
			if (schema === gateSchema && !changed) {
				changed = true
				const config = JSON.parse(await readFile(configPath, 'utf8'))
				config.work.gate = ['printf replacement']
				await writeFile(configPath, JSON.stringify(config))
			}
			return inserted
		}
		try {
			const result = await runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			expect(changed).toBe(true)
			expect(result.gate).toMatchObject({ status: 'failed', policy: ['printf terminal'] })
			expect(result.gate.commands[0]).toMatchObject({ status: 'passed', exitCode: 0 })
			expect(result.failureEvidence).toMatchObject({
				category: 'admission-hold',
				finalAdmission: { admissible: false, reason: expect.stringMatching(/policy/i) },
			})
			expect(await fixture.store.list(gateSchema)).toHaveLength(1)
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(persisted.gate).toMatchObject({ status: 'failed', policy: ['printf terminal'] })
			expect(persisted.execution).toMatchObject({
				outcome: 'failed',
				metadata: { outcomeSnapshot: 'failed', finalAdmission: { admissible: false } },
			})
			expect(
				persisted.output
					.filter((chunk) => chunk.stream === 'stdout')
					.map((chunk) => chunk.payload)
					.join(''),
			).toBe('terminal')
		} finally {
			fixture.store.insertImmutable = insertImmutable
		}
	})

	test('rejects an unconsumed or foreign Attempt before shell effects', async () => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-attempt-rejected-${randomUUID()}`)
		const fixture = await createFixture([`touch '${marker}'`])
		await expect(
			runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: randomUUID(),
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			}),
		).rejects.toThrow(/consumed Attempt binding/)
		expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		expect(await fixture.store.list(gateSchema)).toEqual([])
		await rm(marker, { force: true })
	})

	test('does not pass or launch later shell commands when Operation version changes during a real shell command', async () => {
		const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-ready-${randomUUID()}`)
		const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-release-${randomUUID()}`)
		const signaled = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-signaled-${randomUUID()}`)
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-later-${randomUUID()}`)
		const fixture = await createFixture([
			`trap 'printf "child finished"; printf "SIGINT" > "${signaled}"; exit 0' INT; printf 'ready' > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done; printf 'child finished'`,
			`touch '${marker}'`,
		])
		let run: Promise<GateRunResult> | undefined
		try {
			run = runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			let commandReady = false
			for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
				commandReady = await readFile(ready, 'utf8')
					.then((value) => value === 'ready')
					.catch(() => false)
				if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
			}
			expect(commandReady).toBe(true)
			await setExpectedVersionThroughRepo(fixture, '2')
			let childSignaled = false
			for (let tries = 0; tries < 500 && !childSignaled; tries += 1) {
				childSignaled = await readFile(signaled, 'utf8')
					.then((value) => value === 'SIGINT')
					.catch(() => false)
				if (!childSignaled) await new Promise((resolve) => setTimeout(resolve, 10))
			}
			expect(childSignaled).toBe(true)
			await writeFile(release, 'release shell')
			const result = await run
			expect(result.gate.status).toBe('failed')
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0]).toMatchObject({ status: 'failed', stdout: { complete: true } })
			expect(result.gate.commands[0].command).toContain('child finished')
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(persisted.gate?.status).toBe('failed')
			expect(persisted.execution?.outcome).toBe('failed')
			expect(
				persisted.output
					.filter((chunk) => chunk.stream === 'stdout')
					.map((chunk) => chunk.payload)
					.join(''),
			).toContain('child finished')
		} finally {
			await writeFile(release, 'release shell during teardown')
			await run?.catch(() => undefined)
			await Promise.all([ready, release, signaled, marker].map((file) => rm(file, { force: true })))
		}
	}, 15_000)

	test.each(['execution-pending', 'execution-staged', 'gate-pending', 'gate-staged'] as const)(
		'aborts at real %s insertion without passed or orphaned evidence',
		async (point) => {
			const fixture = await createFixture(["printf 'terminal insert output'"])
			const insertImmutable = fixture.store.insertImmutable.bind(fixture.store)
			const controller = new AbortController()
			fixture.store.insertImmutable = async <S extends ImmutableSchema>(
				schema: S,
				record: StoredRecord<S>,
			): Promise<StoredRecord<S>> => {
				const isExecution = schema === executionSchema
				const isGate = schema === gateSchema
				const pendingPoint =
					(point === 'execution-pending' && isExecution) || (point === 'gate-pending' && isGate)
				const stagedPoint = (point === 'execution-staged' && isExecution) || (point === 'gate-staged' && isGate)
				if (pendingPoint) controller.abort()
				const inserted = await insertImmutable(schema, record)
				if (stagedPoint) controller.abort()
				return inserted
			}
			try {
				await withGatePolicy(fixture, "printf 'terminal insert output'", async () => {
					const result = await runFixtureGates({
						candidateId: fixture.candidate.id,
						attemptId: fixture.attempt.id,
						step: 'implement',
						projectRoot: fixture.ownerRoot,
						workspace: fixture.workspace,
						store: fixture.store,
						signal: controller.signal,
					})
					const persisted = await readBack(fixture, result.executionId, result.gate.id)
					expect(controller.signal.aborted).toBe(true)
					expect(result.gate.status).toBe('interrupted')
					expect(result.gate.commands).toHaveLength(1)
					expect(result.gate.commands[0]).toMatchObject({
						status: 'passed',
						exitCode: 0,
						stdout: { complete: true },
					})
					expect(persisted.gate?.status).toBe('interrupted')
					expect(persisted.execution?.outcome).toBe('interrupted')
					expect(persisted.execution?.metadata).toMatchObject({
						gateId: result.gate.id,
						finalAdmission: { admissible: false },
					})
					expect(persisted.execution?.metadata.outcomeSnapshot).toBe(persisted.execution?.outcome)
					expect(persisted.gate?.status).toBe(result.gate.status)
					expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('terminal insert output')
					const reopened = await WorkflowStore.open({
						filePath: fixture.storePath,
						projectRoot: fixture.ownerRoot,
						projectId: 's3-gate-fixture',
					})
					try {
						expect(
							(await reopened.list(gateSchema)).filter((gate) => gate.id === result.gate.id),
						).toHaveLength(1)
						expect(
							(await reopened.list(executionSchema)).filter(
								(execution) => execution.id === result.executionId,
							),
						).toHaveLength(1)
					} finally {
						await reopened.close()
					}
				})
			} finally {
				fixture.store.insertImmutable = insertImmutable
			}
		},
		15_000,
	)

	test('propagates unrelated terminal insert rejection without converting it into interrupted evidence', async () => {
		const fixture = await createFixture(["printf 'terminal insert output'"])
		const operationBefore = await fixture.store.readOperationView(fixture.operation.id)
		if (!operationBefore) throw new Error('Terminal insert rejection fixture lost its Operation view.')
		const insertImmutable = fixture.store.insertImmutable.bind(fixture.store)
		const failure = new Error('injected terminal execution insert rejection')
		fixture.store.insertImmutable = async <S extends ImmutableSchema>(
			schema: S,
			record: StoredRecord<S>,
		): Promise<StoredRecord<S>> => {
			if (schema === executionSchema) throw failure
			return insertImmutable(schema, record)
		}
		try {
			await withGatePolicy(fixture, "printf 'terminal insert output'", async () => {
				await expect(
					runFixtureGates({
						candidateId: fixture.candidate.id,
						attemptId: fixture.attempt.id,
						step: 'implement',
						projectRoot: fixture.ownerRoot,
						workspace: fixture.workspace,
						store: fixture.store,
					}),
				).rejects.toBe(failure)
			})
		} finally {
			fixture.store.insertImmutable = insertImmutable
		}
		await fixture.store.close()
		const reopened = await WorkflowStore.open({
			filePath: fixture.storePath,
			projectRoot: fixture.ownerRoot,
			projectId: 's3-gate-fixture',
		})
		fixture.store = reopened
		const after = await reopened.readOperationView(fixture.operation.id)
		if (!after) throw new Error('Terminal failure lost the Operation view.')
		expect(after.operation).toEqual(operationBefore.operation)
		expect(after.executions).toEqual(operationBefore.executions)
		expect(after.gates).toEqual(operationBefore.gates)
		expect(after.attempts).toEqual(operationBefore.attempts)
		expect(after.candidates).toEqual(operationBefore.candidates)
		for (const original of operationBefore.resources)
			expect(after.resources.find((row) => row.id === original.id)).toEqual(original)
		for (const original of operationBefore.receipts)
			expect(after.receipts.find((row) => row.id === original.id)).toEqual(original)
		const gateResource = after.resources.find((row) => row.kind === 'verification-gate')
		expect(gateResource).toMatchObject({
			state: 'held',
			metadata: {
				claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true },
			},
		})
		expect(after.receipts.filter((row) => row.kind === 'verification-gate-terminal')).toEqual([])
		expect(after.receipts.filter((row) => row.kind === 'human-stopped-writer-confirmed')).toEqual([])
	}, 15_000)

	test('rechecks current closed Change and Operation metadata before admitting a later command', async () => {
		const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-binding-ready-${randomUUID()}`)
		const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-binding-release-${randomUUID()}`)
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-binding-later-${randomUUID()}`)
		const fixture = await createFixture([
			`printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done; printf done`,
			`touch '${marker}'`,
		])
		let run: Promise<GateRunResult> | undefined
		try {
			run = runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			let commandReady = false
			for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
				commandReady = await readFile(ready, 'utf8')
					.then((value) => value === 'ready')
					.catch(() => false)
				if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
			}
			expect(commandReady).toBe(true)
			await closeChangeAndDriftOperationThroughRepo(fixture)
			await writeFile(release, 'release shell')
			const result = await run
			expect(result.gate).toMatchObject({ status: 'failed' })
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0]).toMatchObject({ status: 'failed' })
			expect((await fixture.store.read(changeSchema, fixture.operation.changeId))?.closedAt).not.toBeNull()
			expect((await fixture.store.read(operationSchema, fixture.operation.id))?.metadata).toMatchObject({
				lateGateDrift: true,
			})
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		} finally {
			await run?.catch(() => undefined)
			await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
		}
	}, 30_000)

	test('rejects a non-phase Operation-kind token as phase and an unknown phase schema value', async () => {
		const fixture = await createFixture([':'])
		await expect(
			runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'sliceImplement' as GatePhase,
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			}),
		).rejects.toThrow(/Invalid host-selected gate phase/)
	})

	test('fails read-only source mutation, preserves changed bytes and skips later commands', async () => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-source-write-later-${randomUUID()}`)
		const fixture = await createFixture([`printf 'changed λ\\n' > README.md`, `touch '${marker}'`])
		const result = await runFixtureGates({
			candidateId: fixture.candidate.id,
			attemptId: fixture.attempt.id,
			step: 'repair',
			projectRoot: fixture.ownerRoot,
			workspace: fixture.workspace,
			store: fixture.store,
		})
		expect(result.gate.status).toBe('failed')
		expect(result.gate.commands).toHaveLength(1)
		expect(result.gate.commands[0]).toMatchObject({
			status: 'failed',
			sourceReadOnlyAdmissible: false,
			sourceChangedPaths: { paths: ['README.md'], count: 1 },
		})
		expect(await readFile(path.join(fixture.workspace, 'README.md'), 'utf8')).toBe('changed λ\n')
		expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
	})

	test.each(['tracked', 'untracked'] as const)('rejects dirty %s source before spawning', async (kind) => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-dirty-${kind}-${randomUUID()}`)
		const fixture = await createFixture([`touch '${marker}'`])
		if (kind === 'tracked')
			await writeFile(path.join(fixture.workspace, 'README.md'), 'uncommitted tracked edit\n', 'utf8')
		else await writeFile(path.join(fixture.workspace, 'new-source.txt'), 'untracked source\n', 'utf8')
		await expect(
			runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			}),
		).rejects.toThrow(/not a clean committed source snapshot/)
		expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		expect(await fixture.store.list(gateSchema)).toEqual([])
		await rm(marker, { force: true })
	})

	test('durable stopping control interrupts the owned shell and persists drained terminal evidence', async () => {
		const started = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-durable-stop-start-${randomUUID()}`)
		const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-durable-stop-release-${randomUUID()}`)
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-durable-stop-skipped-${randomUUID()}`)
		const command = `trap 'printf "durable stop stdout λ\\\\n"; printf "durable stop stderr 漢字\\\\n" >&2; sleep 1.2; exit 130' INT; printf READY > '${started}'; while [ ! -e '${release}' ]; do sleep 0.02; done; printf "natural finish\\\\n"`
		const fixture = await createFixture([command, `touch '${marker}'`])
		let run: Promise<GateRunResult> | undefined
		const fallback = setTimeout(() => {
			void writeFile(release, 'bounded fixture fallback')
		}, 8_000)
		try {
			run = runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			let ready = false
			for (let tries = 0; tries < 500 && !ready; tries += 1) {
				ready = await readFile(started, 'utf8')
					.then((value) => value === 'READY')
					.catch(() => false)
				if (!ready) await new Promise((resolve) => setTimeout(resolve, 10))
			}
			expect(ready).toBe(true)
			const current = await fixture.store.read(operationSchema, fixture.operation.id)
			if (!current) throw new Error('Durable-stop fixture lost its Operation.')
			await fixture.store.appendReceiptAndTransition(
				operationSchema,
				current.id,
				{ desiredControl: 'running' },
				{
					id: randomUUID(),
					changeId: current.changeId,
					operationId: current.id,
					kind: 'operation-control-requested',
					sourceId: current.expectedSource,
					baseId: current.expectedBase,
					payload: { desiredControl: 'stopping' },
					createdAt: timestamp(),
				},
				(operation) => ({ ...operation, desiredControl: 'stopping' as const, updatedAt: timestamp() }),
			)
			const result = await run
			expect(result.gate.status).toBe('interrupted')
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0]).toMatchObject({
				status: 'interrupted',
				exitCode: 130,
				stdout: { complete: true },
				stderr: { complete: true },
			})
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(persisted.gate?.status).toBe('interrupted')
			expect(persisted.execution?.outcome).toBe('interrupted')
			expect(persisted.execution?.metadata.outcomeSnapshot).toBe(persisted.execution?.outcome)
			expect(
				persisted.output
					.filter((chunk) => chunk.stream === 'stdout')
					.map((chunk) => chunk.payload)
					.join(''),
			).toContain('durable stop stdout λ')
			expect(
				persisted.output
					.filter((chunk) => chunk.stream === 'stderr')
					.map((chunk) => chunk.payload)
					.join(''),
			).toContain('durable stop stderr 漢字')
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		} finally {
			clearTimeout(fallback)
			await writeFile(release, 'release fixture if interrupted path regresses')
			await run?.catch(() => undefined)
			await Promise.all([started, release, marker].map((file) => rm(file, { force: true })))
		}
	}, 15_000)

	test('public gate entry excludes a native competing process before its shell effect', async () => {
		const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-claim-ready-${randomUUID()}`)
		const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-claim-release-${randomUUID()}`)
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-claim-loser-${randomUUID()}`)
		const fixture = await createFixture([
			`if [ "$TROWEL_GATE_STEP" = repair ]; then touch '${marker}'; fi; printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.02; done`,
		])
		let owner: Promise<GateRunResult> | undefined
		let contender: ChildProcess | undefined
		try {
			owner = runFixtureGates({
				candidateId: fixture.candidate.id,
				attemptId: fixture.attempt.id,
				step: 'implement',
				projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace,
				store: fixture.store,
			})
			let started = false
			for (let tries = 0; tries < 500 && !started; tries += 1) {
				started = await readFile(ready, 'utf8')
					.then((value) => value === 'ready')
					.catch(() => false)
				if (!started) await new Promise((resolve) => setTimeout(resolve, 10))
			}
			expect(started).toBe(true)
			const childSource = `
				import { WorkflowStore } from ${JSON.stringify(new URL('../storages/workflow-store.ts', import.meta.url).href)}
				import { runCandidateGates } from ${JSON.stringify(new URL('./gates.ts', import.meta.url).href)}
				const request = JSON.parse(process.argv[1])
				const store = await WorkflowStore.open(request.store)
				try { await runCandidateGates({ ...request.run, store }); process.stdout.write('UNEXPECTED_ADMISSION\\n') }
				catch (error) { process.stdout.write((error instanceof Error ? error.message : String(error)) + '\\n') }
				finally { await store.close() }
			`
			contender = spawn(
				process.execPath,
				[
					'--input-type=module',
					'-e',
					childSource,
					JSON.stringify({
						store: {
							filePath: fixture.storePath,
							projectRoot: fixture.ownerRoot,
							projectId: 's3-gate-fixture',
						},
						run: {
							candidateId: fixture.candidate.id,
							attemptId: fixture.attempt.id,
							step: 'repair',
							projectRoot: fixture.ownerRoot,
							workspace: fixture.workspace,
						},
					}),
				],
				{
					cwd: process.cwd(),
					env: { ...process.env, TMPDIR: fixture.ownerRoot },
					stdio: ['ignore', 'pipe', 'pipe'],
				},
			)
			let stdout = ''
			let stderr = ''
			contender.stdout?.setEncoding('utf8').on('data', (chunk: string) => {
				stdout += chunk
			})
			contender.stderr?.setEncoding('utf8').on('data', (chunk: string) => {
				stderr += chunk
			})
			const closed = new Promise<{ code: number | null; signal: string | null }>((resolve) =>
				contender!.once('close', (code, signal) => resolve({ code, signal })),
			)
			const result = await closed
			expect(result).toMatchObject({ code: 0, signal: null })
			expect(stdout).toMatch(/Another Trowel invocation owns this workflow store/)
			expect(stderr).toBe('')
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			await writeFile(release, 'release')
			expect((await owner).gate.status).toBe('passed')
		} finally {
			await writeFile(release, 'release fixture if contender path regresses')
			if (contender && contender.exitCode === null && contender.signalCode === null) contender.kill('SIGINT')
			await owner?.catch(() => undefined)
			await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
		}
	}, 15_000)

	test.each(['AbortSignal', 'controller SIGINT'] as const)(
		'%s interrupts the owned shell, drains trap output, and skips later commands',
		async (trigger) => {
			const started = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupt-start-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupt-skipped-${randomUUID()}`)
			const command = `trap 'sleep 1.2; printf "stopped λ\\n"; exit 130' INT; printf 'READY\\n' > '${started}'; while :; do sleep 0.02; done`
			const fixture = await createFixture([command, `touch '${marker}'`])
			const controller = new AbortController()
			let run: Promise<GateRunResult> | undefined
			try {
				run = runFixtureGates({
					candidateId: fixture.candidate.id,
					attemptId: fixture.attempt.id,
					step: 'implement',
					projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace,
					store: fixture.store,
					signal: controller.signal,
				})
				let ready = false
				for (let tries = 0; tries < 500 && !ready; tries += 1) {
					ready = await readFile(started, 'utf8')
						.then((value) => value === 'READY\n')
						.catch(() => false)
					if (!ready) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(ready).toBe(true)
				if (trigger === 'AbortSignal') controller.abort()
				else process.emit('SIGINT')
				const result = await run
				expect(result.gate.status).toBe('interrupted')
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({
					status: 'interrupted',
					command,
					exitCode: 130,
					stdout: { complete: true },
				})
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(
					persisted.output
						.filter((chunk) => chunk.stream === 'stdout')
						.map((chunk) => chunk.payload)
						.join(''),
				).toBe('stopped λ\n')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			} finally {
				controller.abort()
				await run?.catch(() => undefined)
				await rm(started, { force: true })
				await rm(marker, { force: true })
			}
		},
		15_000,
	)
})
