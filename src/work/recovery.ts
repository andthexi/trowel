import { createHash, randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { PipeError, v } from 'valleyed'

import { loadConfig, pathForProject } from '../config/config.ts'
import {
	attemptSchema,
	assessmentSchema,
	candidateSchema,
	changeSchema,
	executionSchema,
	failureEpisodeSchema,
	findingSchema,
	gateSchema,
	grantSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type AttemptRecord,
	type CandidateRecord,
	type ExecutionRecord,
	type FailureEpisodeRecord,
	type GrantRecord,
	type ReceiptRecord,
	type ResourceRecord,
	validateStoredRecord,
} from '../storages/models.ts'
import { WorkflowRepositoryError, type WorkflowStore } from '../storages/workflow-store.ts'
import { observeGitSourceState } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { sourceStateKey } from './candidate-source.ts'
import { producerTransportExemptions, readProducerTransportChain } from './execution-transports.ts'
import { assertGateCommandHistory } from './gate-command-history.ts'
import {
	isExactHumanConfirmationReceipt,
	isExactUnknownWriterCheckpoint,
	readHistoricalGateProducer,
	readWriterClaim,
} from './ownership.ts'
import { observeAppliedInputContents, parseInputApplicationSnapshot } from './worktrees.ts'

export type FailureEpisodeKind = 'recovery' | 'rework'
export type FailureReference = { kind: 'gate'; id: string } | { kind: 'finding'; id: string }
export type FailureEvidenceIdentity = FailureReference & { candidateId: string; revisionId: string; sourceSha: string }
export type RecoveryAttemptPlan = Readonly<{
	planId: string
	episode: FailureEpisodeRecord
	attempt: AttemptRecord
	failure: FailureEvidenceIdentity
	grant: GrantRecord | null
	replayed: boolean
}>

const referencePipe = v.object({
	kind: v.in(['gate', 'finding'] as const),
	id: v.string().pipe(v.custom((s) => s.length > 0, 'must not be empty')),
})
const failureIdentityPipe = v.object({
	kind: v.in(['gate', 'finding'] as const),
	id: v.string().pipe(v.custom((s) => s.length > 0, 'must not be empty')),
	candidateId: v.string().pipe(v.custom((s) => s.length > 0, 'must not be empty')),
	revisionId: v.string().pipe(v.custom((s) => s.length > 0, 'must not be empty')),
	sourceSha: v.string().pipe(v.custom((s) => s.length > 0, 'must not be empty')),
})
const timestampPipe = v.string().pipe(
	v.custom((s) => {
		const d = new Date(s)
		return Number.isFinite(d.getTime()) && d.toISOString() === s
	}, 'must be canonical UTC'),
)
function fail(code: ConstructorParameters<typeof WorkflowRepositoryError>[0], message: string): never {
	throw new WorkflowRepositoryError(code, message)
}
function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value)
}
const readReference = v.compile(referencePipe)
const readFailureIdentity = v.compile(failureIdentityPipe)
const readTime = v.compile(timestampPipe)
const readClosureCandidateBinding = v.compile(
	v.object({
		executionId: v.string(),
		resourceId: v.string(),
		attemptId: v.string(),
		workspacePath: v.string(),
		revisionId: v.string(),
		candidateSourceKey: v.string(),
		inputApplicationReceiptId: v.string(),
		inputApplicationKey: v.string(),
		inputObservationKey: v.string(),
	}),
)
const readString = v.compile(v.string())
const readAssessmentId = v.compile(assessmentSchema.fields.id.pipe)
const readGrantCount = v.compile(attemptSchema.fields.ordinal.pipe)
function validateReference(value: FailureReference): void {
	if (readReference(value) instanceof PipeError) fail('invalid-record', 'Malformed failure reference.')
}
function validateFailureIdentity(value: FailureEvidenceIdentity): void {
	if (readFailureIdentity(value) instanceof PipeError) fail('invalid-record', 'Malformed persisted failure identity.')
}
function validateTime(value: string): void {
	if (readTime(value) instanceof PipeError) fail('invalid-record', `Invalid accounting timestamp '${value}'.`)
}
const readUuid = v.compile(attemptSchema.fields.id.pipe)
const readCount = v.compile(failureEpisodeSchema.fields.used.pipe)
const readMaxAttempts = v.compile(
	v
		.number()
		.pipe(v.int())
		.pipe(v.gte(0))
		.pipe(v.custom((value: number) => Number.isSafeInteger(value), 'must be a safe integer')),
)
function validateUuid(value: string, label: string): void {
	if (readUuid(value) instanceof PipeError) fail('invalid-record', `${label} ID must be a canonical UUID.`)
}
function validateCount(value: string): void {
	if (readCount(value) instanceof PipeError) fail('invalid-record', 'Expected count must be a non-negative decimal.')
}
const readStream = v.compile(
	v.object({
		chunkCount: v.number().pipe(v.int()).pipe(v.gte(0)),
		firstSequence: v.nullable(attemptSchema.fields.ordinal.pipe),
		lastSequence: v.nullable(attemptSchema.fields.ordinal.pipe),
		totalBytes: v.number().pipe(v.int()).pipe(v.gte(0)),
		retainedBytes: v.number().pipe(v.int()).pipe(v.gte(0)),
		complete: v.boolean(),
	}),
)

async function currentOwner(store: WorkflowStore, changeId: string, operationId: string, revisionId: string) {
	const [change, operation, revision] = await Promise.all([
		store.read(changeSchema, changeId),
		store.read(operationSchema, operationId),
		store.read(revisionSchema, revisionId),
	])
	if (!change || !operation || !revision) fail('record-not-found', 'Change, Operation, or Revision is missing.')
	if (
		change.id !== operation.changeId ||
		revision.changeId !== change.id ||
		operation.revisionId !== revision.id ||
		change.activeRevisionId !== revision.id
	)
		fail('identity-change', 'Accounting owner is not bound to the active Change Revision.')
	if (change.closedAt !== null || operation.desiredControl !== 'running')
		fail('stale-transition', 'Accounting is blocked for a closed Change or stopped Operation.')
	return { change, operation, revision }
}

async function requireLatestCandidate(store: WorkflowStore, candidate: CandidateRecord): Promise<void> {
	const rows = (await store.readOperationRecords(candidateSchema, candidate.operationId)).filter(
		(r) => r.changeId === candidate.changeId && r.operationId === candidate.operationId,
	)
	const latestTime = rows.reduce((latest, r) => (r.createdAt > latest ? r.createdAt : latest), '')
	const latest = rows.filter((r) => r.createdAt === latestTime)
	if (latest.length !== 1 || latest[0]!.id !== candidate.id)
		fail('stale-transition', 'Evidence is not bound to the unique latest Candidate.')
}

function gateStream(value: unknown) {
	const summary = readStream(value)
	if (summary instanceof PipeError || !summary.complete || summary.retainedBytes !== summary.totalBytes) return null
	if (summary.chunkCount === 0)
		return summary.firstSequence === null && summary.lastSequence === null && summary.totalBytes === 0
			? summary
			: null
	if (
		summary.firstSequence === null ||
		summary.lastSequence === null ||
		BigInt(summary.lastSequence) - BigInt(summary.firstSequence) + 1n !== BigInt(summary.chunkCount)
	)
		return null
	return summary
}
async function verifyGateBytes(
	store: WorkflowStore,
	executionId: string,
	commands: readonly Record<string, unknown>[],
): Promise<boolean> {
	let chunks
	try {
		chunks = await store.readOutputChunks(executionId)
	} catch {
		return false
	}
	if (
		chunks.some(
			(c) =>
				c.executionId !== executionId ||
				c.stream === 'system' ||
				c.encodedBytes !== Buffer.byteLength(c.payload, 'utf8'),
		)
	)
		return false
	for (const stream of ['stdout', 'stderr'] as const) {
		const rows = chunks.filter((c) => c.stream === stream)
		let offset = 0
		for (const command of commands) {
			const summary = gateStream(command[stream])
			if (!summary) return false
			const segment = rows.slice(offset, offset + summary.chunkCount)
			if (
				segment.length !== summary.chunkCount ||
				(segment[0]?.sequence ?? null) !== summary.firstSequence ||
				(segment.at(-1)?.sequence ?? null) !== summary.lastSequence ||
				segment.reduce((n, c) => n + c.encodedBytes, 0) !== summary.totalBytes
			)
				return false
			offset += summary.chunkCount
		}
		if (offset !== rows.length || rows.some((c, i) => c.sequence !== String(i + 1))) return false
	}
	return true
}

async function readGateProof(
	store: WorkflowStore,
	gateId: string,
	wanted: 'failed' | 'passed',
	boundary: 'current' | 'historical' = 'current',
) {
	const gate = await store.read(gateSchema, gateId)
	if (!gate || gate.status !== wanted || gate.commands.length === 0)
		fail('record-not-found', `Persisted ${wanted} Gate '${gateId}' is missing.`)
	const [candidate, changes, executions, receipts, resources] = await Promise.all([
		store.read(candidateSchema, gate.candidateId),
		store.readRecordsById(changeSchema, gate.changeId),
		store.readGateExecutions(gateId),
		store.readReceiptKinds(['failure-attempt-planned']),
		store.readGateResources(gateId),
	])
	const operation = candidate ? await store.read(operationSchema, candidate.operationId) : null
	const change = changes.find((c) => c.id === gate.changeId)
	const revision = candidate ? ((await store.readRecordsById(revisionSchema, candidate.revisionId))[0] ?? null) : null
	if (
		!candidate ||
		!operation ||
		!change ||
		!revision ||
		candidate.changeId !== gate.changeId ||
		revision.changeId !== change.id ||
		operation.changeId !== change.id ||
		operation.revisionId !== revision.id ||
		(boundary === 'current' && change.activeRevisionId !== revision.id) ||
		gate.baseSha !== candidate.baseSha ||
		!gate.sourceKey
	)
		fail('identity-change', `Gate '${gateId}' is foreign or stale against its Candidate/Change/Operation/Revision.`)
	if (boundary === 'current') await requireLatestCandidate(store, candidate)
	const execRows = executions.filter((e) => e.metadata.gateId === gate.id)
	if (execRows.length !== 1) fail('record-conflict', 'Gate must join exactly one persisted host Execution.')
	const execution = execRows[0]!
	if (execution.changeId !== gate.changeId || execution.operationId !== operation.id)
		fail('identity-change', 'Gate Execution is foreign to its owner.')
	const aid = execution.metadata.attemptId
	const attempts = typeof aid === 'string' ? await store.readRecordsById(attemptSchema, aid) : []
	const attemptRows = attempts.filter(
		(a) => a.id === aid && a.changeId === gate.changeId && a.operationId === operation.id,
	)
	if (typeof aid !== 'string' || attemptRows.length !== 1)
		fail('record-not-found', 'Gate lacks its exact persisted producer Attempt.')
	const attempt = attemptRows[0]!
	const plans = receipts.filter(
		(r) =>
			r.kind === 'failure-attempt-planned' &&
			r.changeId === gate.changeId &&
			r.operationId === operation.id &&
			r.payload.attemptId === attempt.id,
	)
	if (plans.length > 1) fail('record-conflict', 'Attempt has ambiguous pre-consumption plans.')
	if (plans.length === 1) {
		const plan = plans[0]!,
			episode = await store.read(failureEpisodeSchema, String(plan.payload.episodeId))
		if (
			!episode ||
			!plannedAttemptMatches(attempt, attemptFromPlan(episode, plan.payload)) ||
			plan.sourceId !== operation.expectedSource ||
			plan.baseId !== operation.expectedBase ||
			plan.payload.revisionId !== candidate.revisionId
		)
			fail('identity-change', 'Gate Attempt does not match its exact durable pre-consumption plan.')
	}
	if (
		execution.id !== gate.commands[0]?.executionId ||
		execution.revisionId !== candidate.revisionId ||
		execution.attempt !== attempt.ordinal ||
		execution.outcome !== wanted ||
		execution.metadata.outcomeSnapshot !== wanted ||
		execution.metadata.attemptOrdinal !== attempt.ordinal ||
		execution.metadata.candidateId !== candidate.id ||
		execution.metadata.gateKind !== 'verification' ||
		execution.metadata.sourceKey !== gate.sourceKey ||
		execution.metadata.inputKey !== gate.inputKey ||
		!isRecord(execution.metadata.finalAdmission) ||
		(wanted === 'passed' &&
			(execution.metadata.finalAdmission.admissible !== true ||
				execution.metadata.finalAdmission.reason !== null))
	)
		fail('identity-change', 'Gate Execution does not bind the persisted outcome/Candidate/Attempt.')
	const commands = gate.commands as readonly Record<string, unknown>[]
	if (
		commands.some(
			(c, i) =>
				c.command !== gate.policy[i] ||
				c.executionId !== execution.id ||
				!gateStream(c.stdout) ||
				!gateStream(c.stderr) ||
				!Array.isArray(c.outputAppendFailures) ||
				c.outputAppendFailures.length !== 0 ||
				(wanted === 'passed' &&
					(c.status !== 'passed' ||
						c.exitCode !== 0 ||
						c.spawnError !== null ||
						c.streamError !== null ||
						c.sourceReadOnlyAdmissible !== true ||
						c.sourceBeforeKey !== gate.sourceKey ||
						c.sourceAfterKey !== gate.sourceKey)),
		)
	)
		fail('invalid-record', 'Gate command/output evidence incomplete or inconsistent.')
	if (wanted === 'failed' && !commands.some((c) => c.status !== 'passed'))
		fail('invalid-record', 'Gate has no failed command evidence.')
	if (!(await verifyGateBytes(store, execution.id, commands)))
		fail('invalid-record', 'Gate lacks complete persisted stdout/stderr bytes.')
	const gateResources = resources.filter((r) => r.kind === 'verification-gate' && r.metadata.gateId === gate.id)
	if (gateResources.length !== 1) fail('record-conflict', 'Gate must join exactly one Resource.')
	const resource = gateResources[0]!,
		claim = readWriterClaim(resource)
	const commandReceipts = await store.readGateCommandReceipts(resource, execution.id)
	if (claim)
		assertGateCommandHistory({ history: commandReceipts, resource, claim, operation, commands: gate.commands })
	if (
		!claim ||
		resource.changeId !== gate.changeId ||
		resource.operationId !== operation.id ||
		resource.state !== 'released' ||
		resource.executionId !== null ||
		resource.metadata.executionId !== execution.id ||
		resource.metadata.attemptId !== attempt.id ||
		resource.metadata.candidateId !== candidate.id ||
		claim.phase !== 'stopped' ||
		!claim.originalExitObserved ||
		!claim.stdoutClosed ||
		!claim.stderrClosed ||
		claim.executionId !== execution.id ||
		claim.attemptId !== attempt.id ||
		claim.revisionId !== candidate.revisionId ||
		claim.resourceId !== resource.id ||
		claim.operationId !== operation.id ||
		claim.invocationId !== execution.metadata.invocationId ||
		!claim.stopReceiptId
	)
		fail('stale-transition', 'Gate Resource has no acknowledged stopped-writer proof.')
	const terminalRows = commandReceipts.filter(
		(r) =>
			r.kind === 'verification-gate-terminal' &&
			(r.id === claim.stopReceiptId ||
				r.payload.gateId === gate.id ||
				r.payload.executionId === execution.id ||
				r.payload.resourceId === resource.id),
	)
	if (terminalRows.length !== 1) fail('record-conflict', 'Gate terminal history is missing or competing.')
	const terminal = terminalRows[0]!
	if (
		terminal.id !== claim.stopReceiptId ||
		terminal.changeId !== gate.changeId ||
		terminal.operationId !== operation.id ||
		terminal.sourceId !== operation.expectedSource ||
		terminal.baseId !== operation.expectedBase ||
		terminal.payload.resourceId !== resource.id ||
		terminal.payload.gateId !== gate.id ||
		terminal.payload.executionId !== execution.id ||
		terminal.payload.candidateId !== candidate.id ||
		terminal.payload.attemptId !== attempt.id ||
		terminal.payload.invocationId !== claim.invocationId ||
		terminal.payload.workspacePath !== claim.workspacePath ||
		terminal.payload.destinationKey !== claim.destinationKey ||
		terminal.payload.outcome !== wanted ||
		terminal.payload.stdoutClosed !== true ||
		terminal.payload.stderrClosed !== true ||
		terminal.payload.outputPersistenceComplete !== true ||
		terminal.payload.noChildLaunched !== false ||
		terminal.payload.originalExitObserved !== true
	)
		fail('identity-change', 'Gate terminal receipt does not bind the exact stopped writer/outcome.')
	return { gate, candidate, operation, attempt, execution, resource, terminal }
}

/** Canonical historical failed-Gate authority. Reuse accounting's stopped/output
 * proof without changing its bodies or importing assessment into producer readers.
 * This is not episode closure, replay, timestamp or category acceptance.
 */
export async function readHistoricalFailedGate(args: {
	store: WorkflowStore
	gateId: string
	producer?: import('./execution-transports.ts').ProducerChainNode
}) {
	return withGitReadController(() => args.store.withSession(() => readHistoricalFailedGateInSession(args)))
}

/** A mechanical retry retains an already-consumed Attempt. Reuse the complete
 * stopped-command/output and captured producer proof without inventing an Attempt. */
export async function readSuccessfulGateEvidence(args: { store: WorkflowStore; gateId: string; current: boolean }) {
	return withGitReadController(() =>
		args.store.withSession(async () => {
			const proof = await readGateProof(
				args.store,
				args.gateId,
				'passed',
				args.current ? 'current' : 'historical',
			)
			const captured = await readHistoricalGateProducer(args.store, args.gateId)
			if (
				!isDeepStrictEqual(captured.producer.candidate, proof.candidate) ||
				captured.producer.attempt.id !== proof.attempt.id
			)
				fail('identity-change', 'Successful Gate captured producer differs from persisted Candidate/Attempt.')
			if (args.current) await assertCurrentClosureProof(args.store, proof)
			return { ...proof, producer: captured.producer }
		}),
	)
}

async function readHistoricalFailedGateInSession(args: {
	store: WorkflowStore
	gateId: string
	producer?: import('./execution-transports.ts').ProducerChainNode
}) {
	const proof = await readGateProof(args.store, args.gateId, 'failed', 'historical')
	const captured = await readHistoricalGateProducer(args.store, args.gateId)
	const { gate, candidate, operation, attempt, execution, resource, terminal } = proof
	const producer = args.producer ?? captured.producer,
		history = await args.store.readHistory(receiptSchema)
	const claim = readWriterClaim(resource)!
	assertGateCommandHistory({ history, resource, claim, operation, commands: gate.commands })
	const bound = (r: ReceiptRecord) =>
		r.changeId === operation.changeId &&
		r.operationId === operation.id &&
		r.sourceId === operation.expectedSource &&
		r.baseId === operation.expectedBase
	const reservations = history.filter(
		(r) =>
			r.kind === 'verification-gate-resource-reserved' &&
			(r.payload.gateId === gate.id ||
				r.payload.executionId === execution.id ||
				r.payload.resourceId === resource.id),
	)
	if (reservations.length !== 1)
		fail('record-conflict', 'Historical failed Gate reservation is missing or competing.')
	const reservation = reservations[0]!,
		r = reservation.payload,
		c = execution.contextSnapshot
	const policyKey = createHash('sha256').update(JSON.stringify(gate.policy)).digest('hex')
	if (
		candidate.id !== producer.candidate.id ||
		attempt.id !== producer.attempt.id ||
		!isDeepStrictEqual(candidate, producer.candidate) ||
		gate.sourceKey !== producer.candidateReceipt.payload.candidateSourceKey ||
		!bound(reservation) ||
		r.gateId !== gate.id ||
		r.resourceId !== resource.id ||
		r.executionId !== execution.id ||
		r.candidateId !== candidate.id ||
		r.attemptId !== attempt.id ||
		r.revisionId !== operation.revisionId ||
		r.invocationId !== claim.invocationId ||
		resource.ownerInvocationId !== null ||
		r.storeIdentity !== args.store.identity.filePath ||
		r.workspacePath !== producer.resource.path ||
		resource.path !== r.workspacePath ||
		r.destinationKey !== claim.destinationKey ||
		resource.metadata.destinationKey !== claim.destinationKey ||
		claim.workspacePath !== resource.path ||
		r.producerResourceId !== producer.resource.id ||
		resource.metadata.producerResourceId !== producer.resource.id ||
		r.producerAdmissionKey !== execution.metadata.producerAdmissionKey ||
		r.producerAdmissionKey !== resource.metadata.producerAdmissionKey ||
		typeof r.producerAdmissionKey !== 'string' ||
		!/^[0-9a-f]{64}$/.test(r.producerAdmissionKey) ||
		execution.metadata.policySha256 !== policyKey ||
		c.policySha256 !== policyKey ||
		!isDeepStrictEqual(c.policy, gate.policy) ||
		c.inputKey !== gate.inputKey ||
		c.sourceKey !== gate.sourceKey ||
		c.step !== gate.step ||
		c.baseSha !== candidate.baseSha ||
		c.projectRoot !== args.store.identity.projectRoot ||
		typeof c.configPath !== 'string' ||
		!isRecord(c.reservedEnvironment) ||
		!isRecord(c.actualInputs)
	)
		fail('identity-change', 'Historical failed Gate owner/reservation/policy/producer domains differ.')
	if (!isDeepStrictEqual(captured.producer, producer) || captured.reservation.id !== reservation.id)
		fail('identity-change', 'Historical failed Gate supplied producer differs from independent snapshot readback.')
	const i = c.actualInputs,
		b = producer.appliedReceipt.payload.workspaceBinding
	if (
		i.candidateId !== candidate.id ||
		i.candidateSha !== candidate.sourceSha ||
		i.baseSha !== candidate.baseSha ||
		i.revisionId !== operation.revisionId ||
		i.attemptId !== attempt.id ||
		i.attemptOrdinal !== attempt.ordinal ||
		!isDeepStrictEqual(i.workspaceBinding, b) ||
		i.inputApplicationKey !== producer.inputs.snapshotKey ||
		i.inputApplicationReceiptId !== producer.appliedReceipt.id ||
		i.inputApplicationExecutionId !== producer.appliedReceipt.payload.executionId ||
		!isDeepStrictEqual(i.inputInventory, producer.inputs.configuredSelection) ||
		!Array.isArray(i.inputObservations) ||
		i.inputObservations.some(
			(item) => !isRecord(item) || item.status !== 'present' || typeof item.digest !== 'string',
		) ||
		!isDeepStrictEqual(
			i.inputObservations.map((item) => (item as Record<string, unknown>).entry),
			producer.inputs.configuredSelection,
		) ||
		createHash('sha256').update(JSON.stringify(i.inputObservations)).digest('hex') !== i.inputObservationKey ||
		i.producerCandidateReceiptId !== producer.candidateReceipt.id ||
		i.producerTerminalReceiptId !== producer.terminalReceipt.id ||
		!isDeepStrictEqual(i.transport, {
			path: producer.transport.path,
			executionId: producer.transport.executionId,
			identity: producer.transport.identity,
		}) ||
		i.startedSourceSha !== producer.startedSourceSha
	)
		fail('identity-change', 'Historical failed Gate captured producer/input context differs.')
	const expectedInputKey = createHash('sha256')
		.update(
			JSON.stringify({
				candidate: {
					id: candidate.id,
					changeId: candidate.changeId,
					operationId: candidate.operationId,
					revisionId: candidate.revisionId,
					sourceSha: candidate.sourceSha,
					baseSha: candidate.baseSha,
					treeSha: candidate.treeSha,
				},
				frozenInputs: i,
				producerAdmissionKey: execution.metadata.producerAdmissionKey,
				step: gate.step,
				projectRoot: c.projectRoot,
				configPath: c.configPath,
				policySha256: policyKey,
				context: c.reservedEnvironment,
			}),
		)
		.digest('hex')
	if (expectedInputKey !== gate.inputKey)
		fail('identity-change', 'Historical failed Gate input key differs from actual captured inputs.')
	const commands = gate.commands as readonly Record<string, unknown>[]
	for (const [index, command] of commands.entries()) {
		const launches = history.filter(
			(row) =>
				row.kind === 'verification-gate-launch-claimed' &&
				row.payload.executionId === execution.id &&
				row.payload.commandIndex === index,
		)
		const acks = history.filter(
			(row) =>
				row.kind === 'verification-gate-command-acknowledged' &&
				row.payload.executionId === execution.id &&
				row.payload.commandIndex === index,
		)
		if (launches.length !== 1 || acks.length !== 1)
			fail('record-conflict', 'Historical failed Gate command launch/acknowledgment is missing or competing.')
		for (const row of [launches[0]!, acks[0]!])
			if (
				!bound(row) ||
				row.payload.resourceId !== resource.id ||
				row.payload.gateId !== gate.id ||
				row.payload.attemptId !== attempt.id ||
				row.payload.invocationId !== claim.invocationId ||
				row.payload.workspacePath !== resource.path ||
				row.payload.destinationKey !== claim.destinationKey
			)
				fail('identity-change', 'Historical failed Gate command ownership differs.')
		const a = acks[0]!.payload
		if (
			a.candidateId !== candidate.id ||
			a.originalExitObserved !== true ||
			a.stdoutClosed !== true ||
			a.stderrClosed !== true ||
			a.outputPersistenceComplete !== true ||
			a.exitCode !== command.exitCode ||
			a.signal !== command.signal ||
			!isDeepStrictEqual(a.stdout, command.stdout) ||
			!isDeepStrictEqual(a.stderr, command.stderr) ||
			command.sourceReadOnlyAdmissible !== true ||
			command.sourceBeforeKey !== gate.sourceKey ||
			command.sourceAfterKey !== gate.sourceKey ||
			command.spawnError !== null ||
			command.streamError !== null
		)
			fail(
				'invalid-record',
				'Historical classifier Gate was not an actual read-only stopped command with complete output.',
			)
	}
	return { ...proof, reservation, terminal, producer }
}

/** A historical pass is not current success. Rejoin live source/inputs and latest required phase. */
async function assertCurrentClosureProof(
	store: WorkflowStore,
	proof: Awaited<ReturnType<typeof readGateProof>>,
): Promise<void> {
	const { gate, candidate, operation, attempt, execution } = proof
	const current = await currentOwner(store, candidate.changeId, operation.id, candidate.revisionId)
	if (!isDeepStrictEqual(current.operation, operation))
		fail('stale-transition', 'Closure Operation changed before final source verification.')
	await requireLatestCandidate(store, candidate)
	if (operation.attemptCount !== attempt.ordinal) fail('stale-transition', 'Closure Attempt is not current.')
	const phaseGates = (await store.readHistory(gateSchema)).filter(
		(row) => row.changeId === candidate.changeId && row.candidateId === candidate.id && row.step === gate.step,
	)
	const latestAt = phaseGates.reduce((latest, row) => (row.createdAt > latest ? row.createdAt : latest), '')
	const latest = phaseGates.filter((row) => row.createdAt === latestAt)
	if (latest.length !== 1 || latest[0]!.id !== gate.id)
		fail('stale-transition', 'Closure requires the unique latest applicable Gate, not an older pass.')
	const config = await loadConfig(store.identity.projectRoot)
	if (
		config.loaded[0]?.path !== pathForProject(config.projectRoot) ||
		!isDeepStrictEqual(config.config.work.gate, gate.policy)
	)
		fail('stale-transition', 'Closure Gate policy is no longer current.')
	const policyKey = createHash('sha256').update(JSON.stringify(gate.policy)).digest('hex')
	if (execution.metadata.policySha256 !== policyKey) fail('identity-change', 'Closure policy proof differs.')
	const receipts = await store.readHistory(receiptSchema)
	const admissions = receipts.filter(
		(row) =>
			row.kind === 'candidate-admitted' &&
			row.changeId === candidate.changeId &&
			row.operationId === operation.id &&
			row.payload.candidateId === candidate.id,
	)
	if (admissions.length !== 1) fail('record-conflict', 'Closure lacks unique S3 Candidate provenance.')
	const admission = admissions[0]!
	const identity = readClosureCandidateBinding(admission.payload)
	if (identity instanceof PipeError) fail('invalid-record', 'Closure S3 Candidate binding is malformed.')
	const producer = await store.read(executionSchema, identity.executionId)
	const resource = await store.read(resourceSchema, identity.resourceId)
	const claim = resource ? readWriterClaim(resource) : null
	if (
		!producer ||
		!resource ||
		!claim ||
		resource.state !== 'released' ||
		resource.executionId !== producer.id ||
		resource.path !== identity.workspacePath ||
		resource.operationId !== operation.id ||
		resource.changeId !== candidate.changeId ||
		claim.phase !== 'stopped' ||
		!claim.originalExitObserved ||
		!claim.stdoutClosed ||
		!claim.stderrClosed ||
		claim.executionId !== producer.id ||
		claim.attemptId !== attempt.id ||
		producer.metadata.attemptId !== attempt.id ||
		identity.attemptId !== attempt.id ||
		producer.metadata.candidateId !== candidate.id ||
		producer.outcome !== 'completed:ready' ||
		producer.revisionId !== candidate.revisionId ||
		identity.revisionId !== candidate.revisionId ||
		admission.sourceId !== operation.expectedSource ||
		admission.baseId !== operation.expectedBase ||
		identity.candidateSourceKey !== gate.sourceKey
	)
		fail('identity-change', 'Closure S3 producer/Resource/Attempt binding differs.')
	const terminal = receipts.find((row) => row.id === claim.stopReceiptId)
	if (
		!terminal ||
		terminal.kind !== 'execution-terminal' ||
		terminal.changeId !== candidate.changeId ||
		terminal.operationId !== operation.id ||
		terminal.sourceId !== operation.expectedSource ||
		terminal.baseId !== operation.expectedBase ||
		terminal.payload.executionId !== producer.id ||
		terminal.payload.resourceId !== resource.id ||
		terminal.payload.candidateId !== candidate.id ||
		terminal.payload.attemptId !== attempt.id ||
		terminal.payload.candidateSourceKey !== gate.sourceKey ||
		terminal.payload.stdoutClosed !== true ||
		terminal.payload.stderrClosed !== true
	)
		fail('identity-change', 'Closure S3 stopped terminal proof differs.')
	// Match Gate/assessment's independently joined and physically re-read set,
	// including exact stopped same-Attempt predecessors, never arbitrary paths.
	// Resolve at runtime: execution.ts captures its output pipe at module init.
	const { resolveActualExecutionWorkspaceBinding } = await import('./execution.ts')
	const workspaceBinding = await resolveActualExecutionWorkspaceBinding({
		store,
		workspacePath: resource.path,
		sourceRef: operation.sourceRef,
	})
	const chain = await readProducerTransportChain({
		store,
		candidate,
		operation,
		workspaceBinding,
		currentInputs: 'exact',
	})
	const canonical = chain.nodes[chain.nodes.length - 1]!
	if (
		!isDeepStrictEqual(canonical.execution, producer) ||
		!isDeepStrictEqual(canonical.resource, resource) ||
		!isDeepStrictEqual(canonical.attempt, attempt) ||
		!isDeepStrictEqual(canonical.candidateReceipt, admission) ||
		!isDeepStrictEqual(canonical.terminalReceipt, terminal)
	)
		fail('identity-change', 'Closure canonical producer differs from current Gate provenance.')
	const source = await observeGitSourceState(resource.path, producerTransportExemptions(chain.transports))
	if (source.treeSha !== candidate.treeSha) fail('stale-transition', 'Closure Candidate tree changed.')
	if (
		source.head !== candidate.sourceSha ||
		source.headRef !== operation.sourceRef ||
		sourceStateKey(source) !== gate.sourceKey ||
		source.dirtyPaths.length !== 0 ||
		source.untracked.length !== 0
	)
		fail('stale-transition', 'Closure source is no longer the verified current Candidate.')
	const inputReceipt = receipts.find((row) => row.id === identity.inputApplicationReceiptId)
	const snapshot = inputReceipt ? parseInputApplicationSnapshot(inputReceipt.payload.snapshot) : null
	if (
		!inputReceipt ||
		inputReceipt.kind !== 'execution-inputs-applied' ||
		!snapshot ||
		snapshot.snapshotKey !== identity.inputApplicationKey ||
		snapshot.workspacePath !== resource.path ||
		inputReceipt.sourceId !== operation.expectedSource ||
		inputReceipt.baseId !== operation.expectedBase ||
		inputReceipt.payload.resourceId !== resource.id
	)
		fail('identity-change', 'Closure copied-input provenance differs.')
	const inputs = await observeAppliedInputContents(snapshot)
	if (
		inputs.some((row) => row.status !== 'present') ||
		createHash('sha256').update(JSON.stringify(inputs)).digest('hex') !== identity.inputObservationKey ||
		!isRecord(execution.contextSnapshot.actualInputs) ||
		!isDeepStrictEqual(execution.contextSnapshot.actualInputs.inputObservations, inputs)
	)
		fail('stale-transition', 'Closure copied inputs no longer match verified input evidence.')
}

const readOriginalFindingPayload = v.compile(
	v.object({
		title: v.string(),
		detail: v.string(),
		severity: v.in(['blocker', 'issue', 'note'] as const),
		paths: v.array(v.string()),
		sourceKey: v.string(),
		candidateId: candidateSchema.fields.id.pipe,
		revisionId: revisionSchema.fields.id.pipe,
	}),
)

/** Disposition rewrites the projection timestamp. Authenticate only the immutable
 * original Audit/Finding publication, including competing foreign-domain claims.
 */
async function readOriginalFindingProof(
	store: WorkflowStore,
	findingId: string,
	owner: { changeId: string; operationId: string },
) {
	const selected = await store.read(operationSchema, owner.operationId)
	if (selected?.metadata.integratedRepair === true) {
		const finding = await store.read(findingSchema, findingId)
		if (!finding) fail('record-not-found', 'Integrated repair Finding missing.')
		await (await import('./repair-bindings.ts')).readRepairFindingBinding(store, selected, finding)
		owner = { changeId: owner.changeId, operationId: finding.operationId }
	}
	const history = await store.readReceiptPublicationHistory()
	const originals = history.filter((r) => r.kind === 'finding-recorded' && r.payload.findingId === findingId)
	if (originals.length !== 1) fail('record-conflict', 'Finding lacks its unique immutable original receipt.')
	const original = originals[0]!,
		payload = readOriginalFindingPayload(original.payload.finding)
	if (payload instanceof PipeError) fail('invalid-record', 'Original Finding payload is malformed.')
	const assessmentId = readAssessmentId(original.payload.assessmentId)
	if (assessmentId instanceof PipeError) fail('invalid-record', 'Original Finding Assessment identity is malformed.')
	const [candidate, assessment] = await Promise.all([
		store.read(candidateSchema, payload.candidateId),
		store.read(assessmentSchema, assessmentId),
	])
	const admissions = history.filter(
		(r) => r.kind === 'assessment-admitted' && r.payload.assessmentId === assessmentId,
	)
	if (!candidate || !assessment || admissions.length !== 1)
		fail('record-conflict', 'Original Finding lacks unique immutable Assessment/Candidate provenance.')
	const admission = admissions[0]!,
		a = admission.payload
	const items = Array.isArray(assessment.report.findings) ? assessment.report.findings : []
	if (
		original.changeId !== owner.changeId ||
		original.operationId !== owner.operationId ||
		original.baseId !== null ||
		original.sourceId !== payload.sourceKey ||
		!isDeepStrictEqual(original.payload, {
			findingId,
			assessmentId,
			candidateId: candidate.id,
			revisionId: payload.revisionId,
			finding: payload,
			disposition: 'unresolved',
			verificationRefs: [],
		}) ||
		candidate.changeId !== owner.changeId ||
		candidate.operationId !== owner.operationId ||
		candidate.revisionId !== payload.revisionId ||
		assessment.changeId !== owner.changeId ||
		assessment.operationId !== owner.operationId ||
		assessment.candidateId !== candidate.id ||
		assessment.role !== 'audit' ||
		assessment.sourceKey !== payload.sourceKey ||
		!items.some(
			(item) =>
				isRecord(item) &&
				item.title === payload.title &&
				item.detail === payload.detail &&
				item.severity === payload.severity &&
				isDeepStrictEqual(item.paths, payload.paths),
		) ||
		admission.changeId !== owner.changeId ||
		admission.operationId !== owner.operationId ||
		admission.sourceId !== candidate.sourceSha ||
		admission.baseId !== candidate.baseSha ||
		a.candidateId !== candidate.id ||
		a.candidateSha !== candidate.sourceSha ||
		a.baseSha !== candidate.baseSha ||
		a.revisionId !== payload.revisionId ||
		a.role !== 'audit' ||
		a.sourceKey !== payload.sourceKey ||
		!isDeepStrictEqual(a.report, assessment.report) ||
		candidate.createdAt > assessment.createdAt ||
		admission.createdAt !== assessment.createdAt ||
		assessment.createdAt > original.createdAt ||
		history.findIndex((r) => r.id === admission.id) >= history.findIndex((r) => r.id === original.id)
	)
		fail(
			'identity-change',
			'Finding lacks exact immutable original Assessment/Candidate/source/time/payload provenance.',
		)
	return {
		original,
		candidate,
		history,
		identity: {
			kind: 'finding' as const,
			id: findingId,
			candidateId: candidate.id,
			revisionId: candidate.revisionId,
			sourceSha: candidate.sourceSha,
		},
	}
}

async function readFailure(
	store: WorkflowStore,
	reference: FailureReference,
	owner: { changeId: string; operationId: string },
): Promise<FailureEvidenceIdentity> {
	validateReference(reference)
	if (reference.kind === 'gate') {
		const proof = await readGateProof(store, reference.id, 'failed')
		if (proof.gate.changeId !== owner.changeId || proof.operation.id !== owner.operationId)
			fail('identity-change', 'Gate failure is foreign to accounting owner.')
		return {
			kind: 'gate',
			id: proof.gate.id,
			candidateId: proof.candidate.id,
			revisionId: proof.candidate.revisionId,
			sourceSha: proof.candidate.sourceSha,
		}
	}
	const finding = await store.read(findingSchema, reference.id)
	if (!finding || finding.disposition !== 'unresolved') fail('record-not-found', 'Unresolved Finding is missing.')
	if (finding.changeId !== owner.changeId || finding.operationId !== owner.operationId) {
		const operation = await store.read(operationSchema, owner.operationId)
		if (!operation || operation.metadata.integratedRepair !== true)
			fail('identity-change', 'Finding is foreign to the current Change/Operation.')
		await (await import('./repair-bindings.ts')).readRepairFindingBinding(store, operation, finding)
	}
	const { history: receipts, candidate } = await readOriginalFindingProof(store, finding.id, owner)
	const dispositions = receipts.filter(
		(r) =>
			r.kind === 'finding-disposition' &&
			r.changeId === finding.changeId &&
			r.operationId === finding.operationId &&
			r.payload.findingId === finding.id,
	)
	const latest = dispositions.reduce<ReceiptRecord | null>(
		(prior, row) => (prior === null || row.createdAt > prior.createdAt ? row : prior),
		null,
	)
	if (
		latest &&
		(finding.disposition !== latest.payload.disposition ||
			!isDeepStrictEqual(finding.verificationRefs, latest.payload.verificationRefs))
	)
		fail('invalid-record', 'Finding projection disagrees with its disposition receipt.')
	return {
		kind: 'finding',
		id: finding.id,
		candidateId: candidate.id,
		revisionId: candidate.revisionId,
		sourceSha: candidate.sourceSha,
	}
}

async function episodeCreation(store: WorkflowStore, episode: FailureEpisodeRecord): Promise<ReceiptRecord> {
	const rows = (await store.readHistory(receiptSchema)).filter(
		(r) =>
			(r.kind === 'failure-episode-opened' || r.kind === 'mechanical-recovery-opened') &&
			r.changeId === episode.changeId &&
			r.operationId === episode.operationId &&
			r.payload.episodeId === episode.id,
	)
	if (
		rows.length !== 1 ||
		(rows[0]!.kind === 'mechanical-recovery-opened'
			? episode.kind !== 'recovery'
			: rows[0]!.payload.kind !== episode.kind) ||
		rows[0]!.sourceId === null
	)
		fail('record-not-found', 'Episode lacks unique durable creation receipt.')
	const initialLimit = readCount(rows[0]!.payload.limit)
	if (initialLimit instanceof PipeError) fail('invalid-record', 'Episode initial allowance is malformed.')
	const grants = (await store.readHistory(grantSchema)).filter((grant) => grant.episodeId === episode.id)
	if (
		grants.some(
			(grant) =>
				grant.changeId !== episode.changeId ||
				grant.operationId !== episode.operationId ||
				grant.kind !== episode.kind,
		)
	)
		fail('identity-change', 'Episode allowance has foreign Grants.')
	const allowance = grants.reduce((total, grant) => total + BigInt(grant.count), BigInt(initialLimit))
	if (episode.limit !== allowance.toString())
		fail('invalid-record', 'Episode allowance differs from immutable creation and explicit Grants.')
	return rows[0]!
}

function closurePayload(episode: FailureEpisodeRecord, used: string, proof: Awaited<ReturnType<typeof readGateProof>>) {
	return {
		episodeId: episode.id,
		kind: episode.kind,
		used,
		gateId: proof.gate.id,
		candidateId: proof.candidate.id,
		executionId: proof.execution.id,
		attemptId: proof.attempt.id,
		terminalReceiptId: proof.terminal.id,
	}
}
const readClosure = v.compile(
	v.object({
		episodeId: failureEpisodeSchema.fields.id.pipe,
		kind: failureEpisodeSchema.fields.kind.pipe,
		used: failureEpisodeSchema.fields.used.pipe,
		gateId: gateSchema.fields.id.pipe,
		candidateId: candidateSchema.fields.id.pipe,
		executionId: executionSchema.fields.id.pipe,
		attemptId: attemptSchema.fields.id.pipe,
		terminalReceiptId: receiptSchema.fields.id.pipe,
	}),
)

/** Keep conflict selection on the complete history. This separate index fences
 * selected proof receipts at the canonical closure and checks producer causality.
 */
function historicalPublication(history: ReceiptRecord[], closure: ReceiptRecord) {
	const positions = new Map(history.map((r, index) => [r.id, index]))
	const cutoff = positions.get(closure.id)!
	const position = (receipt: ReceiptRecord): number => {
		const at = positions.get(receipt.id)
		if (at === undefined || at > cutoff)
			fail('identity-change', 'Closure required proof follows its canonical publication cutoff.')
		return at
	}
	return {
		before: (earlier: ReceiptRecord, later: ReceiptRecord): void => {
			if (position(earlier) >= position(later))
				fail('identity-change', 'Closure required proof violates causal publication order.')
		},
	}
}
type HistoricalPublication = ReturnType<typeof historicalPublication>

/** Immutable historical joins only: later source edits, Candidates and failed Gates cannot revoke a real boundary. */
async function readHistoricalClosure(
	store: WorkflowStore,
	episode: FailureEpisodeRecord,
	receiptId: string,
): Promise<ReceiptRecord> {
	const history = await store.readReceiptPublicationHistory()
	// Count all claims for this episode, including foreign/malformed competing claims. Never choose a timestamp winner.
	const closures = history.filter((r) => r.kind === 'failure-episode-closed' && r.payload.episodeId === episode.id)
	if (closures.length !== 1 || closures[0]!.id !== receiptId)
		fail(
			'record-conflict',
			'Closure history is missing, competing, or does not identify the unique closure receipt.',
		)
	const receipt = closures[0]!,
		identity = readClosure(receipt.payload)
	const publication = historicalPublication(history, receipt)
	if (identity instanceof PipeError) fail('invalid-record', 'Closure proof payload is incomplete or malformed.')
	if (episode.open || episode.closedAt === null) fail('stale-transition', 'Closure has no closed episode projection.')
	validateTime(episode.closedAt)
	if (
		receipt.changeId !== episode.changeId ||
		receipt.operationId !== episode.operationId ||
		receipt.createdAt !== episode.closedAt ||
		identity.kind !== episode.kind ||
		identity.used !== episode.used
	)
		fail('identity-change', 'Closure differs from its exact closed episode projection.')
	const proof = await readGateProof(store, identity.gateId, 'passed', 'historical')
	const { gate, candidate, operation, attempt, execution, terminal } = proof
	if (
		operation.id !== episode.operationId ||
		gate.changeId !== episode.changeId ||
		(episode.kind === 'recovery' ? attempt.recoveryEpisodeId : attempt.reworkEpisodeId) !== episode.id ||
		receipt.sourceId !== operation.expectedSource ||
		receipt.baseId !== operation.expectedBase ||
		!isDeepStrictEqual(receipt.payload, closurePayload(episode, episode.used, proof))
	)
		fail('identity-change', 'Closure does not bind its complete historical successful proof.')
	const creation = await episodeCreation(store, episode)
	const initialFailure = readFailureIdentity(creation.payload.initialFailure)
	publication.before(creation, receipt)
	if (
		initialFailure instanceof PipeError ||
		creation.createdAt !== episode.createdAt ||
		creation.payload.revisionId !== candidate.revisionId ||
		creation.sourceId !== receipt.sourceId ||
		creation.baseId !== receipt.baseId ||
		initialFailure.revisionId !== candidate.revisionId ||
		initialFailure.kind !== (episode.kind === 'recovery' ? 'gate' : 'finding')
	)
		fail('identity-change', 'Closure lacks its exact episode creation history.')
	if (initialFailure.kind === 'gate') {
		const initial = await readGateProof(store, initialFailure.id, 'failed', 'historical')
		publication.before(initial.terminal, creation)
		if (
			initial.gate.changeId !== episode.changeId ||
			initial.operation.id !== episode.operationId ||
			initial.gate.createdAt > creation.createdAt ||
			initial.candidate.id !== initialFailure.candidateId ||
			initial.candidate.revisionId !== initialFailure.revisionId ||
			initial.candidate.sourceSha !== initialFailure.sourceSha
		)
			fail('identity-change', 'Closure initial Gate failure history differs.')
	} else {
		const initial = await readOriginalFindingProof(store, initialFailure.id, episode)
		publication.before(initial.original, creation)
		if (
			!isDeepStrictEqual(initial.identity, initialFailure) ||
			initial.original.createdAt > creation.createdAt ||
			history.findIndex((r) => r.id === initial.original.id) >= history.findIndex((r) => r.id === creation.id)
		)
			fail('identity-change', 'Closure immutable initial Finding failure history differs.')
	}
	const plans = history.filter((r) => r.kind === 'failure-attempt-planned' && r.payload.episodeId === episode.id)
	if (
		BigInt(plans.length) !== BigInt(episode.used) ||
		new Set(plans.map((p) => p.payload.attemptId)).size !== plans.length
	)
		fail('identity-change', 'Closure consumed count differs from unique immutable plan history.')
	const ordered = plans
		.map((plan) => {
			const expectedUsed = readCount(plan.payload.expectedUsed)
			if (expectedUsed instanceof PipeError) fail('invalid-record', 'Closure consumed plan count is malformed.')
			return { plan, expectedUsed: BigInt(expectedUsed) }
		})
		.sort((a, b) => (a.expectedUsed < b.expectedUsed ? -1 : a.expectedUsed > b.expectedUsed ? 1 : 0))
	for (const [index, { plan }] of ordered.entries()) {
		publication.before(creation, plan)
		publication.before(plan, terminal)
		if (index > 0) publication.before(ordered[index - 1]!.plan, plan)
		const planned = attemptFromPlan(episode, plan.payload),
			actual = await store.read(attemptSchema, planned.id)
		if (
			!actual ||
			!plannedAttemptMatches(actual, planned) ||
			plan.changeId !== episode.changeId ||
			plan.operationId !== episode.operationId ||
			plan.sourceId !== receipt.sourceId ||
			plan.baseId !== receipt.baseId ||
			plan.payload.kind !== episode.kind ||
			plan.payload.revisionId !== candidate.revisionId ||
			plan.payload.expectedUsed !== String(index) ||
			plan.createdAt < creation.createdAt ||
			plan.createdAt > receipt.createdAt ||
			actual.consumedAt > receipt.createdAt
		)
			fail('identity-change', 'Closure consumed Attempt history differs from its episode plans.')
	}
	if (!plans.some((p) => p.payload.attemptId === attempt.id))
		fail('identity-change', 'Closure successful Attempt has no consumed episode plan.')
	if (
		candidate.createdAt < creation.createdAt ||
		execution.startedAt < attempt.consumedAt ||
		execution.stoppedAt !== gate.createdAt ||
		gate.createdAt < execution.startedAt ||
		terminal.createdAt < gate.createdAt ||
		terminal.createdAt > receipt.createdAt
	)
		fail('identity-change', 'Closure successful proof creation history is inconsistent.')
	const policyKey = createHash('sha256').update(JSON.stringify(gate.policy)).digest('hex')
	if (
		gate.commands.length !== gate.policy.length ||
		execution.metadata.policySha256 !== policyKey ||
		execution.contextSnapshot.policySha256 !== policyKey ||
		!isDeepStrictEqual(execution.contextSnapshot.policy, gate.policy)
	)
		fail('identity-change', 'Closure historical policy/command proof differs.')
	const phaseIds = new Set(
		(await store.readHistory(gateSchema))
			.filter((r) => r.changeId === episode.changeId && r.candidateId === candidate.id && r.step === gate.step)
			.map((r) => r.id),
	)
	const publishedBeforeClose = history.slice(
		0,
		history.findIndex((r) => r.id === receipt.id),
	)
	const phaseTerminals = publishedBeforeClose.filter(
		(r) => r.kind === 'verification-gate-terminal' && phaseIds.has(String(r.payload.gateId)),
	)
	if (phaseTerminals.at(-1)?.id !== terminal.id)
		fail('identity-change', 'Closure was not the latest successful Gate at its canonical publication boundary.')
	if (
		!publishedBeforeClose.some((r) => r.id === creation.id) ||
		plans.some((p) => !publishedBeforeClose.some((r) => r.id === p.id))
	)
		fail('identity-change', 'Closure precedes its episode creation or consumed plan publication.')
	publication.before(terminal, receipt)
	// The Gate can launch only after S3's terminal Resource transition. Use its
	// actual reservation publication as the causal anchor, never startedAt.
	const gateReservations = history.filter(
		(r) =>
			r.kind === 'verification-gate-resource-reserved' &&
			(r.payload.gateId === gate.id ||
				r.payload.executionId === execution.id ||
				r.payload.resourceId === proof.resource.id),
	)
	if (gateReservations.length !== 1)
		fail('record-conflict', 'Closure Gate reservation history is missing or competing.')
	const gateReservation = gateReservations[0]!,
		g = gateReservation.payload
	if (
		gateReservation.changeId !== episode.changeId ||
		gateReservation.operationId !== operation.id ||
		gateReservation.sourceId !== operation.expectedSource ||
		gateReservation.baseId !== operation.expectedBase ||
		g.gateId !== gate.id ||
		g.executionId !== execution.id ||
		g.resourceId !== proof.resource.id ||
		g.candidateId !== candidate.id ||
		g.attemptId !== attempt.id ||
		g.revisionId !== candidate.revisionId ||
		g.invocationId !== terminal.payload.invocationId ||
		g.workspacePath !== terminal.payload.workspacePath ||
		g.destinationKey !== terminal.payload.destinationKey
	)
		fail('identity-change', 'Closure Gate reservation does not bind its exact producer identity.')
	publication.before(gateReservation, terminal)
	const successfulPlan = plans.find((p) => p.payload.attemptId === attempt.id)!
	await assertHistoricalCandidateProof(
		store,
		proof,
		history,
		receipt.createdAt,
		publication,
		successfulPlan,
		gateReservation,
	)
	return receipt
}

async function assertHistoricalCandidateProof(
	store: WorkflowStore,
	proof: Awaited<ReturnType<typeof readGateProof>>,
	history: ReceiptRecord[],
	closedAt: string,
	publication: HistoricalPublication,
	plan: ReceiptRecord,
	gateReservation: ReceiptRecord,
): Promise<void> {
	const { gate, candidate, operation, attempt, execution } = proof
	const admissions = history.filter((r) => r.kind === 'candidate-admitted' && r.payload.candidateId === candidate.id)
	if (admissions.length !== 1) fail('record-conflict', 'Closure historical Candidate admission is not unique.')
	const admission = admissions[0]!,
		p = admission.payload
	const producerId = readUuid(p.executionId),
		resourceId = readUuid(p.resourceId)
	if (producerId instanceof PipeError || resourceId instanceof PipeError)
		fail('invalid-record', 'Closure historical Candidate producer identity is malformed.')
	const producer = await store.read(executionSchema, producerId)
	const terminals = history.filter((r) => r.kind === 'execution-terminal' && r.payload.executionId === producerId)
	if (!producer || terminals.length !== 1)
		fail('record-conflict', 'Closure historical S3 producer/terminal proof is missing or ambiguous.')
	const terminal = terminals[0]!,
		t = terminal.payload
	publication.before(admission, terminal)
	publication.before(terminal, proof.terminal)
	if (
		admission.changeId !== candidate.changeId ||
		admission.operationId !== operation.id ||
		admission.sourceId !== operation.expectedSource ||
		admission.baseId !== operation.expectedBase ||
		p.attemptId !== attempt.id ||
		p.revisionId !== candidate.revisionId ||
		p.candidateSourceKey !== gate.sourceKey ||
		p.sourceAfterKey !== gate.sourceKey ||
		producer.changeId !== candidate.changeId ||
		producer.operationId !== operation.id ||
		producer.revisionId !== candidate.revisionId ||
		producer.attempt !== attempt.ordinal ||
		producer.outcome !== 'completed:ready' ||
		producer.metadata.attemptId !== attempt.id ||
		producer.metadata.resourceId !== resourceId ||
		producer.metadata.candidateId !== candidate.id ||
		producer.metadata.candidateSourceKey !== gate.sourceKey ||
		!isRecord(producer.metadata.sourceAfter) ||
		producer.metadata.sourceAfter.head !== candidate.sourceSha ||
		!isRecord(producer.metadata.sourceComparison) ||
		producer.metadata.sourceComparison.writerCandidate !== true ||
		producer.metadata.sourceComparison.afterKey !== gate.sourceKey ||
		terminal.changeId !== candidate.changeId ||
		terminal.operationId !== operation.id ||
		terminal.sourceId !== operation.expectedSource ||
		terminal.baseId !== operation.expectedBase ||
		t.resourceId !== resourceId ||
		t.candidateId !== candidate.id ||
		t.attemptId !== attempt.id ||
		t.candidateSourceKey !== gate.sourceKey ||
		t.invocationId !== p.invocationId ||
		t.invocationId !== producer.metadata.invocationId ||
		t.workspacePath !== p.workspacePath ||
		t.destinationKey !== p.destinationKey ||
		t.outcome !== 'completed:ready' ||
		t.stdoutClosed !== true ||
		t.stderrClosed !== true ||
		terminal.createdAt < attempt.consumedAt ||
		producer.stoppedAt !== terminal.createdAt ||
		admission.createdAt < candidate.createdAt ||
		admission.createdAt > terminal.createdAt ||
		terminal.createdAt > execution.startedAt ||
		terminal.createdAt > closedAt
	)
		fail('identity-change', 'Closure historical Candidate/Execution/Attempt/terminal binding differs.')
	const stops = history.filter((r) => r.kind === 'execution-resource-stopped' && r.payload.executionId === producerId)
	if (
		stops.length !== 1 ||
		stops[0]!.payload.resourceId !== resourceId ||
		stops[0]!.payload.stopReceiptId !== terminal.id ||
		stops[0]!.payload.candidateId !== candidate.id ||
		stops[0]!.changeId !== candidate.changeId ||
		stops[0]!.operationId !== operation.id ||
		stops[0]!.sourceId !== operation.expectedSource ||
		stops[0]!.baseId !== operation.expectedBase ||
		stops[0]!.createdAt !== terminal.createdAt
	)
		fail('identity-change', 'Closure historical S3 stopped Resource history differs.')
	publication.before(terminal, stops[0]!)
	publication.before(stops[0]!, gateReservation)
	if (gateReservation.payload.producerResourceId !== resourceId)
		fail('identity-change', 'Closure Gate reservation does not bind the historical S3 Resource.')
	const inputId = readUuid(p.inputApplicationReceiptId)
	if (inputId instanceof PipeError) fail('invalid-record', 'Closure historical input receipt identity is malformed.')
	const input = history.find((r) => r.id === inputId),
		snapshot = input ? parseInputApplicationSnapshot(input.payload.snapshot) : null
	const observations = producer.metadata.currentAppliedInputObservations
	if (
		!input ||
		input.kind !== 'execution-inputs-applied' ||
		!snapshot ||
		snapshot.snapshotKey !== p.inputApplicationKey ||
		snapshot.workspacePath !== p.workspacePath ||
		input.changeId !== candidate.changeId ||
		input.operationId !== operation.id ||
		input.sourceId !== operation.expectedSource ||
		input.baseId !== operation.expectedBase ||
		input.payload.resourceId !== resourceId ||
		input.payload.executionId !== producer.metadata.inputApplicationExecutionId ||
		producer.metadata.inputApplicationReceiptId !== input.id ||
		producer.metadata.inputApplicationKey !== snapshot.snapshotKey ||
		t.inputApplicationReceiptId !== input.id ||
		t.inputApplicationKey !== snapshot.snapshotKey ||
		t.inputObservationKey !== p.inputObservationKey ||
		!Array.isArray(observations) ||
		observations.some((r) => !isRecord(r) || r.status !== 'present') ||
		createHash('sha256').update(JSON.stringify(observations)).digest('hex') !== p.inputObservationKey ||
		producer.metadata.inputObservationKey !== p.inputObservationKey ||
		!isRecord(execution.contextSnapshot.actualInputs) ||
		!isDeepStrictEqual(execution.contextSnapshot.actualInputs.inputObservations, observations)
	)
		fail('identity-change', 'Closure historical copied-input provenance differs.')
	publication.before(input, admission)
	const creationId = input.payload.creationReceiptId
	if (creationId === null) {
		if (
			snapshot.boundary !== 'explicit-empty-selection' ||
			snapshot.configuredSelection.length !== 0 ||
			snapshot.entries.length !== 0
		)
			fail('identity-change', 'Closure historical inputs omit their creation history.')
	} else {
		const id = readUuid(creationId)
		if (id instanceof PipeError) fail('invalid-record', 'Closure historical input creation ID is malformed.')
		const creation = history.find((r) => r.id === id)
		if (
			!creation ||
			creation.kind !== 'worktree-inputs-created' ||
			creation.changeId !== candidate.changeId ||
			creation.operationId !== operation.id ||
			creation.sourceId !== operation.expectedSource ||
			creation.baseId !== operation.expectedBase ||
			creation.payload.snapshotKey !== snapshot.snapshotKey ||
			!isDeepStrictEqual(parseInputApplicationSnapshot(creation.payload.snapshot), snapshot) ||
			creation.createdAt > input.createdAt
		)
			fail('identity-change', 'Closure historical input creation proof differs.')
		publication.before(creation, input)
	}
	await assertHistoricalAttemptLedger(
		store,
		history,
		attempt,
		producer,
		resourceId,
		operation,
		publication,
		plan,
		admission,
		input,
	)
}

/** S3 publishes consumption then reservation in the same session. Reservations bind
 * each invocation's actual Execution; continuation names its unique predecessor.
 */
async function assertHistoricalAttemptLedger(
	store: WorkflowStore,
	history: ReceiptRecord[],
	attempt: AttemptRecord,
	producer: ExecutionRecord,
	resourceId: string,
	operation: import('../storages/models.ts').OperationRecord,
	publication: HistoricalPublication,
	plan: ReceiptRecord,
	admission: ReceiptRecord,
	input: ReceiptRecord,
): Promise<void> {
	const claims = history.filter(
		(r) =>
			(r.kind === 'execution-attempt-consumed' || r.kind === 'execution-attempt-continued') &&
			r.payload.attemptId === attempt.id,
	)
	const reservations = history.filter(
		(r) =>
			(r.kind === 'execution-resource-reserved' || r.kind === 'execution-resource-continuation-reserved') &&
			r.payload.attemptId === attempt.id,
	)
	if (
		claims.length === 0 ||
		claims.length !== reservations.length ||
		claims.filter((r) => r.kind === 'execution-attempt-consumed').length !== 1
	)
		fail(
			'record-conflict',
			'Closure historical S3 Attempt ledger lacks one original consumption and exact continuation reservations.',
		)
	const domainMatches = (r: ReceiptRecord) =>
		r.changeId === attempt.changeId &&
		r.operationId === operation.id &&
		r.sourceId === operation.expectedSource &&
		r.baseId === operation.expectedBase
	const seen = new Set<string>()
	let priorId: string | null = null
	for (const [index, claim] of claims.entries()) {
		const reservation = reservations[index]!,
			p = reservation.payload
		publication.before(plan, claim)
		publication.before(claim, reservation)
		publication.before(reservation, admission)
		if (index === 0) {
			publication.before(claim, input)
			publication.before(input, reservation)
			if (p.executionId !== input.payload.executionId)
				fail('identity-change', 'Closure inputs do not belong to the original S3 reservation.')
		}
		const executionId = readUuid(p.executionId)
		if (executionId instanceof PipeError)
			fail('invalid-record', 'S3 Attempt reservation Execution identity is malformed.')
		const claimAt = history.findIndex((r) => r.id === claim.id),
			reserveAt = history.findIndex((r) => r.id === reservation.id)
		if (
			!domainMatches(claim) ||
			!domainMatches(reservation) ||
			claim.payload.ordinal !== attempt.ordinal ||
			claim.payload.priorExecutionId !== priorId ||
			claim.kind !== (index === 0 ? 'execution-attempt-consumed' : 'execution-attempt-continued') ||
			reservation.kind !==
				(index === 0 ? 'execution-resource-reserved' : 'execution-resource-continuation-reserved') ||
			p.priorExecutionId !== priorId ||
			p.resourceId !== resourceId ||
			seen.has(executionId) ||
			reserveAt <= claimAt ||
			(index + 1 < claims.length && reserveAt >= history.findIndex((r) => r.id === claims[index + 1]!.id))
		)
			fail(
				'identity-change',
				'Closure historical S3 consumption/continuation ledger is conflicting or out of publication order.',
			)
		const execution = await store.read(executionSchema, executionId)
		const terminals = history.filter(
			(r) => r.kind === 'execution-terminal' && r.payload.executionId === executionId,
		)
		const unknowns = history.filter(
			(r) => r.kind === 'execution-writer-unknown' && r.payload.executionId === executionId,
		)
		// Count same-Execution or same-terminal stop claims before selecting a
		// domain. Resource ID alone is shared by legitimate linear continuations.
		const stops = history.filter(
			(r) =>
				r.kind === 'execution-resource-stopped' &&
				(r.payload.executionId === executionId ||
					terminals.some((terminal) => r.payload.stopReceiptId === terminal.id)),
		)
		if (terminals.length === 0 && index + 1 < claims.length && unknowns.length === 1) {
			if (stops.length > 0)
				fail('record-conflict', 'Historical unknown writer has an unjoined ordinary Resource-stop claim.')
			// S3 also admits continuation from an exact human-confirmed unknown writer,
			// even when no Execution survived. Rejoin that immutable contract, not the
			// Resource projection that a later continuation has legitimately replaced.
			const checkpoint = unknowns[0]!
			const invocationId = readString(p.invocationId),
				workspacePath = readString(p.workspacePath),
				destinationKey = readString(p.destinationKey)
			if (
				invocationId instanceof PipeError ||
				workspacePath instanceof PipeError ||
				destinationKey instanceof PipeError
			)
				fail('invalid-record', 'Historical unknown writer reservation binding is malformed.')
			const expected = {
				resourceId,
				executionId,
				checkpointId: checkpoint.id,
				changeId: attempt.changeId,
				operationId: operation.id,
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				revisionId: operation.revisionId,
				invocationId,
				attemptId: attempt.id,
				workspacePath,
				destinationKey,
			}
			const confirmations = history.filter(
				(r) => r.kind === 'human-stopped-writer-confirmed' && r.payload.checkpointId === checkpoint.id,
			)
			if (
				!isExactUnknownWriterCheckpoint(checkpoint, expected) ||
				confirmations.length !== 1 ||
				!isExactHumanConfirmationReceipt(confirmations[0]!, expected) ||
				history.findIndex((r) => r.id === checkpoint.id) <= reserveAt ||
				history.findIndex((r) => r.id === confirmations[0]!.id) <=
					history.findIndex((r) => r.id === checkpoint.id) ||
				history.findIndex((r) => r.id === confirmations[0]!.id) >=
					history.findIndex((r) => r.id === claims[index + 1]!.id) ||
				(execution &&
					(execution.changeId !== attempt.changeId ||
						execution.operationId !== operation.id ||
						execution.revisionId !== operation.revisionId ||
						execution.attempt !== attempt.ordinal ||
						execution.metadata.attemptId !== attempt.id ||
						execution.metadata.resourceId !== resourceId ||
						execution.metadata.invocationId !== invocationId))
			)
				fail(
					'identity-change',
					'Historical S3 continuation lacks exact acknowledged unknown writer provenance.',
				)
			publication.before(reservation, checkpoint)
			publication.before(checkpoint, confirmations[0]!)
			publication.before(confirmations[0]!, claims[index + 1]!)
		} else {
			if (
				!execution ||
				execution.changeId !== attempt.changeId ||
				execution.operationId !== operation.id ||
				execution.revisionId !== operation.revisionId ||
				execution.attempt !== attempt.ordinal ||
				execution.metadata.attemptId !== attempt.id ||
				execution.metadata.resourceId !== resourceId ||
				execution.metadata.invocationId !== p.invocationId ||
				terminals.length !== 1
			)
				fail(
					'identity-change',
					'Closure historical S3 ledger lacks its exact Execution and unique stopped terminal.',
				)
			const terminal = terminals[0]!,
				t = terminal.payload
			publication.before(reservation, terminal)
			if (
				!domainMatches(terminal) ||
				t.resourceId !== resourceId ||
				t.attemptId !== attempt.id ||
				t.invocationId !== p.invocationId ||
				t.workspacePath !== p.workspacePath ||
				t.destinationKey !== p.destinationKey ||
				t.outcome !== execution.outcome ||
				t.stdoutClosed !== true ||
				t.stderrClosed !== true ||
				execution.stoppedAt !== terminal.createdAt ||
				history.findIndex((r) => r.id === terminal.id) <= reserveAt ||
				(index + 1 < claims.length &&
					history.findIndex((r) => r.id === terminal.id) >=
						history.findIndex((r) => r.id === claims[index + 1]!.id))
			)
				fail(
					'identity-change',
					'Closure historical S3 continuation does not follow its acknowledged predecessor terminal.',
				)
			if (stops.length !== 1)
				fail('record-conflict', 'Closure historical S3 ledger Resource-stop history is missing or competing.')
			const stop = stops[0]!
			// The interrupted-before-launch producer publishes only these three
			// fields; ordinary terminal publication also binds outcome/source/Candidate.
			const expectedStop =
				execution.outcome === 'interrupted-before-launch'
					? { executionId, resourceId, stopReceiptId: terminal.id }
					: {
							executionId,
							resourceId,
							stopReceiptId: terminal.id,
							outcome: execution.outcome,
							sourceKey: isRecord(execution.metadata.sourceComparison)
								? execution.metadata.sourceComparison.afterKey
								: undefined,
							candidateId: execution.metadata.candidateId ?? null,
						}
			if (
				!domainMatches(stop) ||
				stop.createdAt !== terminal.createdAt ||
				!isDeepStrictEqual(stop.payload, expectedStop)
			)
				fail(
					'identity-change',
					'Closure historical S3 ledger Resource-stop does not bind its exact producer transition.',
				)
			publication.before(terminal, stop)
			if (index + 1 < claims.length) publication.before(stop, claims[index + 1]!)
		}
		if (priorId !== null) {
			const previous = reservations[index - 1]!.payload
			if (p.workspacePath !== previous.workspacePath || p.destinationKey !== previous.destinationKey)
				fail(
					'identity-change',
					'Closure historical S3 continuation changes its original workspace/destination.',
				)
		}
		seen.add(executionId)
		priorId = executionId
	}
	if (priorId !== producer.id || claims[0]!.createdAt < attempt.consumedAt)
		fail('identity-change', 'Closure successful producer is not the final exact S3 Attempt continuation.')
}

export async function ensureFailureEpisode(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	revisionId: string
	kind: FailureEpisodeKind
	projectMaxAttempts: number
	failure: FailureReference
	previousClosureReceiptId?: string
	now?: () => string
}): Promise<FailureEpisodeRecord> {
	if (readMaxAttempts(args.projectMaxAttempts) instanceof PipeError)
		fail('invalid-record', 'Project maxAttempts must be a non-negative integer.')
	validateReference(args.failure)
	return args.store.withSession(async () => {
		const { change, operation } = await currentOwner(args.store, args.changeId, args.operationId, args.revisionId)
		const failure = await readFailure(args.store, args.failure, {
			changeId: args.changeId,
			operationId: args.operationId,
		})
		validateFailureIdentity(failure)
		const open = (await args.store.list(failureEpisodeSchema)).filter(
			(r) => r.changeId === change.id && r.operationId === operation.id && r.kind === args.kind && r.open,
		)
		if (
			failure.revisionId !== args.revisionId ||
			(args.kind === 'recovery' && failure.kind !== 'gate') ||
			(args.kind === 'rework' && failure.kind !== 'finding')
		)
			fail('identity-change', 'Failure does not match the active Revision and required episode kind.')
		if (open.length > 1) fail('record-conflict', 'Ambiguous open failure episodes.')
		if (open.length === 1) {
			await episodeCreation(args.store, open[0]!)
			return open[0]!
		}
		const closed = (await args.store.list(failureEpisodeSchema)).filter(
			(row) =>
				row.changeId === change.id && row.operationId === operation.id && row.kind === args.kind && !row.open,
		)
		for (const prior of closed) {
			const creation = await episodeCreation(args.store, prior)
			if (isDeepStrictEqual(creation.payload.initialFailure, failure))
				fail('stale-transition', 'Closed failure identity cannot replenish its allowance.')
		}
		let previousClosure: ReceiptRecord | null = null
		if (closed.length > 0) {
			if (!args.previousClosureReceiptId)
				fail(
					'stale-transition',
					'A new episode requires an explicit successful prior closure boundary, not a new source/config/failure ID.',
				)
			const latestAt = closed.reduce(
				(latest, row) => ((row.closedAt ?? '') > latest ? row.closedAt! : latest),
				'',
			)
			const latest = closed.filter((row) => row.closedAt === latestAt)
			if (latest.length !== 1) fail('record-conflict', 'Episode boundary has ambiguous latest closed episodes.')
			previousClosure = await readHistoricalClosure(args.store, latest[0]!, args.previousClosureReceiptId)
			const publications = await args.store.readReceiptPublicationHistory()
			const failureReceipt =
				args.failure.kind === 'gate'
					? (await readGateProof(args.store, args.failure.id, 'failed')).terminal
					: (
							await readOriginalFindingProof(args.store, args.failure.id, {
								changeId: change.id,
								operationId: operation.id,
							})
						).original
			const previousClosureId = previousClosure.id
			if (
				failureReceipt.createdAt <= previousClosure.createdAt ||
				publications.findIndex((r) => r.id === failureReceipt.id) <=
					publications.findIndex((r) => r.id === previousClosureId)
			)
				fail(
					'stale-transition',
					'Failure predates successful closure publication; it cannot start a fresh episode.',
				)
		} else if (args.previousClosureReceiptId !== undefined)
			fail('identity-change', 'First episode has no prior closure boundary.')
		const createdAt = (args.now ?? (() => new Date().toISOString()))()
		validateTime(createdAt)
		const episode: FailureEpisodeRecord = {
			id: randomUUID(),
			changeId: change.id,
			operationId: operation.id,
			kind: args.kind,
			used: '0',
			limit: String(args.projectMaxAttempts),
			open: true,
			createdAt,
			closedAt: null,
		}
		const receipt: ReceiptRecord = {
			id: randomUUID(),
			changeId: change.id,
			operationId: operation.id,
			kind: 'failure-episode-opened',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				episodeId: episode.id,
				kind: episode.kind,
				limit: episode.limit,
				initialFailure: failure,
				revisionId: args.revisionId,
				previousClosureReceiptId: previousClosure?.id ?? null,
			},
			createdAt,
		}
		await args.store.admitFailureEpisode(episode, receipt)
		const saved = await args.store.read(failureEpisodeSchema, episode.id)
		if (
			!isDeepStrictEqual(saved, episode) ||
			!isDeepStrictEqual(await args.store.read(receiptSchema, receipt.id), receipt)
		)
			fail('invalid-record', 'Episode failed exact persistence readback.')
		return saved!
	})
}

function planPayload(args: {
	planId: string
	attemptId: string
	episode: FailureEpisodeRecord
	revisionId: string
	expectedUsed: string
	ordinal: string
	budget: string
	consumedAt: string
	failure: FailureEvidenceIdentity
	grantId: string | null
}): Record<string, unknown> {
	return {
		planId: args.planId,
		attemptId: args.attemptId,
		episodeId: args.episode.id,
		kind: args.episode.kind,
		changeId: args.episode.changeId,
		operationId: args.episode.operationId,
		revisionId: args.revisionId,
		expectedUsed: args.expectedUsed,
		ordinal: args.ordinal,
		budget: args.budget,
		consumedAt: args.consumedAt,
		failure: args.failure,
		grantId: args.grantId,
	}
}

function attemptFromPlan(episode: FailureEpisodeRecord, payload: Record<string, unknown>): AttemptRecord {
	return validateStoredRecord(attemptSchema, {
		id: payload.attemptId,
		changeId: episode.changeId,
		operationId: episode.operationId,
		ordinal: payload.ordinal,
		budget: payload.budget,
		consumedAt: payload.consumedAt,
		recoveryEpisodeId: episode.kind === 'recovery' ? episode.id : null,
		reworkEpisodeId: episode.kind === 'rework' ? episode.id : null,
		grantId: payload.grantId,
	})
}

function plannedAttemptMatches(actual: AttemptRecord, planned: AttemptRecord): boolean {
	return (
		actual.id === planned.id &&
		actual.changeId === planned.changeId &&
		actual.operationId === planned.operationId &&
		actual.ordinal === planned.ordinal &&
		actual.budget === planned.budget &&
		actual.recoveryEpisodeId === planned.recoveryEpisodeId &&
		actual.reworkEpisodeId === planned.reworkEpisodeId &&
		actual.grantId === planned.grantId
	)
}

/** Domain-read-only reservation proof. Caller owns config preflight and a fresh
 * same-store session; this never prepares, consumes, or repairs accounting state.
 * Timestamp/classifier/closure replay acceptance is deliberately separate.
 */
export async function readRecoveryReservation(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	revisionId: string
	planId: string
	attempt: AttemptRecord
	consumed: boolean
}): Promise<{ receipt: ReceiptRecord; episode: FailureEpisodeRecord; attempt: AttemptRecord }> {
	validateUuid(args.planId, 'Plan')
	const requested = validateStoredRecord(attemptSchema, args.attempt)
	if (requested.changeId !== args.changeId || requested.operationId !== args.operationId)
		fail('identity-change', 'Requested recovery Attempt owner differs literally from admission owner.')
	const { operation } = await currentOwner(args.store, args.changeId, args.operationId, args.revisionId)
	const [history, allAttempts, episodes] = await Promise.all([
		args.store.readHistory(receiptSchema),
		args.store.list(attemptSchema),
		args.store.list(failureEpisodeSchema),
	])
	const episodeKind = requested.reworkEpisodeId === null ? 'recovery' : 'rework'
	const episodeId = requested.recoveryEpisodeId ?? requested.reworkEpisodeId
	const open = episodes.filter(
		(e) => e.changeId === args.changeId && e.operationId === operation.id && e.kind === episodeKind && e.open,
	)
	if (open.length > 1) fail('record-conflict', 'Ambiguous open failure episodes.')
	const attempts = allAttempts.filter((a) => a.changeId === args.changeId && a.operationId === operation.id)
	if (
		new Set(attempts.map((a) => a.ordinal)).size !== attempts.length ||
		attempts.reduce((n, a) => (BigInt(a.ordinal) > n ? BigInt(a.ordinal) : n), 0n) !==
			BigInt(operation.attemptCount)
	)
		fail('stale-transition', 'Operation counter/max/unique ordinal disagrees with same-owner Attempts.')
	const plans = history.filter(
		(r) =>
			r.kind === 'failure-attempt-planned' &&
			(r.id === args.planId || r.payload.planId === args.planId || r.payload.attemptId === requested.id),
	)
	if (plans.length !== 1 || plans[0]!.id !== args.planId)
		fail('record-conflict', 'Selected recovery plan has competing identity claims.')
	const receipt = plans[0]!,
		p = receipt.payload
	const episode = open.find((e) => e.id === p.episodeId)
	if (
		!episode ||
		episode.id !== episodeId ||
		!episode.open ||
		episode.kind !== episodeKind ||
		episode.changeId !== args.changeId ||
		episode.operationId !== operation.id
	)
		fail('identity-change', 'Reservation lacks its exact open recovery Episode.')
	const creation = await episodeCreation(args.store, episode)
	const grants = (await args.store.readHistory(grantSchema)).filter((g) => g.episodeId === episode.id)
	for (const grant of grants) {
		const authorizations = history.filter(
			(r) =>
				r.kind === 'failure-grant-authorized' && isRecord(r.payload.grant) && r.payload.grant.id === grant.id,
		)
		if (
			authorizations.length !== 1 ||
			readCount(authorizations[0]!.payload.expectedLimit) instanceof PipeError ||
			!grantReceiptMatches(authorizations[0]!, grant, authorizations[0]!.payload.expectedLimit as string) ||
			authorizations[0]!.sourceId !== operation.expectedSource ||
			authorizations[0]!.baseId !== operation.expectedBase
		)
			fail('identity-change', 'Reservation allowance Grant lacks its exact canonical authorization.')
	}
	const expectedUsed = readCount(p.expectedUsed)
	if (
		expectedUsed instanceof PipeError ||
		episode.used !== (BigInt(expectedUsed) + 1n).toString() ||
		BigInt(episode.used) > BigInt(episode.limit) ||
		p.budget !== (BigInt(episode.limit) - BigInt(expectedUsed)).toString()
	)
		fail('stale-transition', 'Reservation Episode usage/budget/allowance differs from canonical plan.')
	const expected = attemptFromPlan(episode, p)
	if (
		receipt.changeId !== args.changeId ||
		receipt.operationId !== operation.id ||
		receipt.sourceId !== operation.expectedSource ||
		receipt.baseId !== operation.expectedBase ||
		p.planId !== receipt.id ||
		p.changeId !== args.changeId ||
		p.operationId !== operation.id ||
		p.revisionId !== args.revisionId ||
		p.kind !== episode.kind ||
		!plannedAttemptMatches(requested, expected) ||
		creation.sourceId !== operation.expectedSource ||
		creation.baseId !== operation.expectedBase ||
		creation.payload.revisionId !== args.revisionId
	)
		fail('identity-change', 'Reservation differs from literal requested Attempt and canonical owner/creation.')
	const initialFailure = readFailureIdentity(creation.payload.initialFailure)
	const failure = readFailureIdentity(p.failure)
	if (
		initialFailure instanceof PipeError ||
		failure instanceof PipeError ||
		initialFailure.kind !== (episodeKind === 'recovery' ? 'gate' : 'finding') ||
		failure.kind !== initialFailure.kind ||
		initialFailure.revisionId !== args.revisionId ||
		failure.revisionId !== args.revisionId
	)
		fail('identity-change', 'Reservation creation/failure identity is malformed or foreign.')
	if (requested.grantId) {
		const grant = await args.store.read(grantSchema, requested.grantId)
		if (
			!grant ||
			grant.changeId !== args.changeId ||
			grant.operationId !== operation.id ||
			grant.episodeId !== episode.id ||
			grant.kind !== episode.kind ||
			grant.count === '0'
		)
			fail('identity-change', 'Reservation selected Grant is missing or foreign.')
	}
	const actual = allAttempts.find((a) => a.id === requested.id)
	const ordinal = args.consumed ? operation.attemptCount : (BigInt(operation.attemptCount) + 1n).toString()
	const ordinalPlans = history.filter(
		(r) =>
			r.kind === 'failure-attempt-planned' &&
			r.changeId === args.changeId &&
			r.operationId === operation.id &&
			r.payload.ordinal === ordinal,
	)
	if (requested.ordinal !== ordinal || ordinalPlans.length !== 1 || ordinalPlans[0]!.id !== receipt.id)
		fail('record-conflict', 'Next/current ordinal must have exactly one selected durable plan.')
	if (
		args.consumed
			? !actual || !plannedAttemptMatches(actual, expected)
			: actual !== undefined || attempts.some((a) => a.ordinal === ordinal)
	)
		fail('record-conflict', 'Selected reservation consumption state differs from canonical Attempt history.')
	return { receipt, episode, attempt: expected }
}

/** Atomically consume episode allowance and persist the downstream intent; never launches work. */
export async function prepareRecoveryAttempt(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	revisionId: string
	kind: FailureEpisodeKind
	episodeId: string
	expectedUsed: string
	planId: string
	attemptId: string
	failure: FailureReference
	grantId?: string | null
	now?: () => string
}): Promise<RecoveryAttemptPlan> {
	validateUuid(args.planId, 'Plan')
	validateUuid(args.attemptId, 'Attempt')
	validateCount(args.expectedUsed)
	validateReference(args.failure)
	return args.store.withSession(async () => {
		const { operation } = await currentOwner(args.store, args.changeId, args.operationId, args.revisionId)
		const episode = await args.store.read(failureEpisodeSchema, args.episodeId)
		if (!episode) fail('record-not-found', 'Failure episode is missing.')
		if (
			episode.changeId !== args.changeId ||
			episode.operationId !== args.operationId ||
			episode.kind !== args.kind
		)
			fail('identity-change', 'Episode binding differs.')
		await episodeCreation(args.store, episode)
		const failure = await readFailure(args.store, args.failure, {
			changeId: args.changeId,
			operationId: args.operationId,
		})
		validateFailureIdentity(failure)
		if (
			failure.revisionId !== args.revisionId ||
			(args.kind === 'recovery' ? failure.kind !== 'gate' : failure.kind !== 'finding')
		)
			fail('identity-change', 'Failure is not bound to current Revision/episode kind.')
		const prior = await args.store.read(receiptSchema, args.planId)
		if (prior) {
			if (!episode.open || BigInt(episode.used) <= BigInt(args.expectedUsed))
				fail('stale-transition', 'Plan replay has no current consumed episode evidence.')
			const expected = {
				planId: args.planId,
				attemptId: args.attemptId,
				episodeId: episode.id,
				kind: episode.kind,
				changeId: episode.changeId,
				operationId: operation.id,
				revisionId: args.revisionId,
				expectedUsed: args.expectedUsed,
				failure,
				grantId: args.grantId ?? null,
			}
			if (
				prior.kind !== 'failure-attempt-planned' ||
				prior.changeId !== args.changeId ||
				prior.operationId !== operation.id ||
				prior.sourceId !== operation.expectedSource ||
				prior.baseId !== operation.expectedBase ||
				Object.entries(expected).some(([key, value]) => !isDeepStrictEqual(prior.payload[key], value))
			)
				fail('record-conflict', 'Plan ID already binds different intent.')
			const attempt = attemptFromPlan(episode, prior.payload)
			let grant: GrantRecord | null = null
			if (args.grantId) {
				grant = await args.store.read(grantSchema, args.grantId)
				if (!grant || grant.episodeId !== episode.id || grant.kind !== episode.kind)
					fail('identity-change', 'Replay Grant missing or foreign.')
			}
			return Object.freeze({ planId: args.planId, episode, attempt, failure, grant, replayed: true })
		}
		if (!episode.open || episode.used !== args.expectedUsed)
			fail('stale-transition', 'Episode is closed or expected-used CAS changed.')
		const heldWriters = (await args.store.list(resourceSchema)).filter(
			(resource) =>
				resource.changeId === args.changeId &&
				resource.operationId === operation.id &&
				resource.state !== 'released',
		)
		if (heldWriters.length > 0)
			fail(
				'stale-transition',
				'Accounting cannot authorize replacement while any writer remains active or held; exact continuation is separate.',
			)
		let grant: GrantRecord | null = null
		if (args.grantId) {
			grant = await args.store.read(grantSchema, args.grantId)
			if (
				!grant ||
				grant.changeId !== args.changeId ||
				grant.operationId !== operation.id ||
				grant.episodeId !== episode.id ||
				grant.kind !== episode.kind ||
				grant.count === '0'
			)
				fail('identity-change', 'Selected explicit Grant is missing or foreign.')
		}
		if (BigInt(episode.used) >= BigInt(episode.limit))
			fail('stale-transition', 'Episode allowance exhausted; an explicit persisted Grant must extend it first.')
		const attempts = (await args.store.list(attemptSchema)).filter(
			(a) => a.changeId === args.changeId && a.operationId === operation.id,
		)
		if (
			attempts.reduce((n, a) => (BigInt(a.ordinal) > n ? BigInt(a.ordinal) : n), 0n) !==
			BigInt(operation.attemptCount)
		)
			fail('stale-transition', 'Operation counter disagrees with persisted Attempts.')
		const ordinal = (BigInt(operation.attemptCount) + 1n).toString()
		if (attempts.some((a) => a.ordinal === ordinal) || (await args.store.read(attemptSchema, args.attemptId)))
			fail('record-conflict', 'Attempt identity/ordinal already exists.')
		const history = await args.store.readHistory(receiptSchema)
		for (const row of history.filter(
			(r) =>
				r.kind === 'failure-attempt-planned' &&
				r.changeId === args.changeId &&
				r.operationId === operation.id &&
				r.payload.ordinal === ordinal,
		)) {
			const plannedId = row.payload.attemptId
			if (plannedId === args.attemptId) continue
			const hasAttempt = typeof plannedId === 'string' && attempts.some((a) => a.id === plannedId)
			if (!hasAttempt)
				fail('stale-transition', 'A durable unconsumed plan already reserves the next Attempt ordinal.')
		}
		const consumedAt = (args.now ?? (() => new Date().toISOString()))()
		validateTime(consumedAt)
		const payload = planPayload({
			planId: args.planId,
			attemptId: args.attemptId,
			episode,
			revisionId: args.revisionId,
			expectedUsed: args.expectedUsed,
			ordinal,
			budget: (BigInt(episode.limit) - BigInt(episode.used)).toString(),
			consumedAt,
			failure,
			grantId: grant?.id ?? null,
		})
		const receipt: ReceiptRecord = {
			id: args.planId,
			changeId: args.changeId,
			operationId: operation.id,
			kind: 'failure-attempt-planned',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload,
			createdAt: consumedAt,
		}
		await args.store.admitFailureAttempt(episode.id, args.expectedUsed, receipt)
		const saved = await args.store.read(failureEpisodeSchema, episode.id)
		if (
			!saved ||
			saved.used !== (BigInt(args.expectedUsed) + 1n).toString() ||
			!isDeepStrictEqual(await args.store.read(receiptSchema, receipt.id), receipt)
		)
			fail('invalid-record', 'Plan consumption failed exact persistence readback.')
		return Object.freeze({
			planId: args.planId,
			episode: saved,
			attempt: attemptFromPlan(saved, payload),
			failure,
			grant,
			replayed: false,
		})
	})
}

function grantReceiptMatches(receipt: ReceiptRecord, grant: GrantRecord, expectedLimit: string): boolean {
	return (
		receipt.kind === 'failure-grant-authorized' &&
		receipt.changeId === grant.changeId &&
		receipt.operationId === grant.operationId &&
		receipt.payload.expectedLimit === expectedLimit &&
		isDeepStrictEqual(receipt.payload.grant, grant)
	)
}
/** Applies an already-authorized persisted Grant. grantedBy is never treated as authorization. */
export async function applyAuthorizedFailureGrant(args: {
	store: WorkflowStore
	grant: GrantRecord
	authorizationReceiptId: string
}): Promise<FailureEpisodeRecord> {
	return args.store.withSession(async () => {
		const grant = validateStoredRecord(grantSchema, args.grant)
		if (readGrantCount(grant.count) instanceof PipeError)
			fail('invalid-record', 'Grant count must be positive decimal.')
		const [episode, auth, existing] = await Promise.all([
			args.store.read(failureEpisodeSchema, grant.episodeId),
			args.store.read(receiptSchema, args.authorizationReceiptId),
			args.store.read(grantSchema, grant.id),
		])
		if (!episode) fail('record-not-found', 'Grant episode is missing.')
		if (
			grant.changeId !== episode.changeId ||
			grant.operationId !== episode.operationId ||
			grant.kind !== episode.kind
		)
			fail('identity-change', 'Grant episode/kind binding differs.')
		if (!auth || !grantReceiptMatches(auth, grant, auth.payload.expectedLimit as string))
			fail('record-not-found', 'Exact persisted Grant authorization receipt missing.')
		const expectedLimit = readCount(auth.payload.expectedLimit)
		if (expectedLimit instanceof PipeError) fail('invalid-record', 'Grant authorization limit is malformed.')
		const operation = await args.store.read(operationSchema, episode.operationId)
		if (!operation) fail('record-not-found', 'Grant Operation is missing.')
		await currentOwner(args.store, episode.changeId, episode.operationId, operation.revisionId)
		if (auth.sourceId !== operation.expectedSource || auth.baseId !== operation.expectedBase)
			fail('identity-change', 'Grant authorization source/base differs from current Operation.')
		if (existing) {
			await episodeCreation(args.store, episode)
			if (!isDeepStrictEqual(existing, grant))
				fail('record-conflict', 'Grant replay differs from already applied immutable Grant.')
			if (!episode.open) fail('stale-transition', 'Grant episode is closed.')
			return episode
		}
		if (!episode.open || expectedLimit !== episode.limit)
			fail('stale-transition', 'Grant authorization is stale or episode closed.')
		await args.store.recordFailureGrant(grant, episode.limit)
		const [saved, savedGrant] = await Promise.all([
			args.store.read(failureEpisodeSchema, episode.id),
			args.store.read(grantSchema, grant.id),
		])
		if (
			!saved ||
			saved.limit !== (BigInt(episode.limit) + BigInt(grant.count)).toString() ||
			!isDeepStrictEqual(savedGrant, grant)
		)
			fail('invalid-record', 'Grant application failed exact readback.')
		return saved
	})
}

async function continuationProof(args: {
	store: WorkflowStore
	checkpoint: ReceiptRecord
	operation: import('../storages/models.ts').OperationRecord
	resource: ResourceRecord
	attempt: AttemptRecord
	executionId: string
	workspacePath?: string
	destinationKey?: string
}): Promise<boolean> {
	const { checkpoint, operation, resource, attempt, executionId } = args,
		claim = readWriterClaim(resource)
	if (
		!claim ||
		checkpoint.changeId !== resource.changeId ||
		checkpoint.operationId !== operation.id ||
		checkpoint.sourceId !== operation.expectedSource ||
		checkpoint.baseId !== operation.expectedBase ||
		resource.changeId !== operation.changeId ||
		resource.operationId !== operation.id ||
		resource.state !== 'held' ||
		resource.executionId !== executionId ||
		claim.phase !== 'stopped' ||
		claim.executionId !== executionId ||
		claim.attemptId !== attempt.id ||
		claim.revisionId !== operation.revisionId ||
		claim.resourceId !== resource.id ||
		claim.operationId !== operation.id ||
		!claim.stopReceiptId ||
		claim.checkpointId !== checkpoint.id ||
		claim.workspacePath !== resource.path ||
		claim.destinationKey !== resource.metadata.destinationKey ||
		(args.workspacePath !== undefined && args.workspacePath !== claim.workspacePath) ||
		(args.destinationKey !== undefined && args.destinationKey !== claim.destinationKey)
	)
		return false
	if (checkpoint.kind === 'execution-terminal')
		return (
			claim.humanStoppedConfirmed !== true &&
			claim.stopReceiptId === checkpoint.id &&
			claim.originalExitObserved &&
			claim.stdoutClosed &&
			claim.stderrClosed &&
			checkpoint.payload.executionId === executionId &&
			checkpoint.payload.resourceId === resource.id &&
			checkpoint.payload.attemptId === attempt.id &&
			checkpoint.payload.workspacePath === claim.workspacePath &&
			checkpoint.payload.destinationKey === claim.destinationKey &&
			checkpoint.payload.stdoutClosed === true &&
			checkpoint.payload.stderrClosed === true &&
			typeof checkpoint.payload.outcome === 'string'
		)
	if (
		checkpoint.kind !== 'execution-writer-unknown' ||
		claim.humanStoppedConfirmed !== true ||
		!claim.humanConfirmationReceiptId
	)
		return false
	const expected = {
		resourceId: resource.id,
		executionId,
		checkpointId: checkpoint.id,
		changeId: resource.changeId,
		operationId: operation.id,
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		revisionId: claim.revisionId,
		invocationId: claim.invocationId,
		attemptId: attempt.id,
		workspacePath: claim.workspacePath,
		destinationKey: claim.destinationKey,
	}
	return (
		isExactUnknownWriterCheckpoint(checkpoint, expected) &&
		isExactHumanConfirmationReceipt(
			await args.store.read(receiptSchema, claim.humanConfirmationReceiptId),
			expected,
		)
	)
}
/** Read-only exact continuation proof; never changes Resource or allowance state. */
export async function readRecoveryContinuation(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	revisionId: string
	attemptId: string
	resourceId: string
	executionId: string
	checkpointId: string
	workspacePath?: string
	destinationKey?: string
}): Promise<{
	attempt: AttemptRecord
	execution: ExecutionRecord | null
	resource: ResourceRecord
	checkpoint: ReceiptRecord
}> {
	return args.store.withSession(async () => {
		const { operation } = await currentOwner(args.store, args.changeId, args.operationId, args.revisionId)
		const [attempt, resource, execution, checkpoint, receipts, episodes] = await Promise.all([
			args.store.read(attemptSchema, args.attemptId),
			args.store.read(resourceSchema, args.resourceId),
			args.store.read(executionSchema, args.executionId),
			args.store.read(receiptSchema, args.checkpointId),
			args.store.readHistory(receiptSchema),
			args.store.list(failureEpisodeSchema),
		])
		if (!attempt || attempt.changeId !== args.changeId || attempt.operationId !== args.operationId)
			fail('record-not-found', 'Continuation requires exact persisted Attempt.')
		const plans = receipts.filter(
			(r) =>
				r.kind === 'failure-attempt-planned' &&
				r.changeId === args.changeId &&
				r.operationId === args.operationId &&
				r.payload.attemptId === attempt.id,
		)
		if (plans.length > 1) fail('record-conflict', 'Continuation Attempt has ambiguous durable plans.')
		if (plans.length === 1) {
			const plan = plans[0]!,
				episodeId = plan.payload.episodeId,
				episode = typeof episodeId === 'string' ? episodes.find((e) => e.id === episodeId) : null
			if (
				!episode ||
				!plannedAttemptMatches(attempt, attemptFromPlan(episode, plan.payload)) ||
				episode.changeId !== args.changeId ||
				episode.operationId !== args.operationId ||
				plan.sourceId !== operation.expectedSource ||
				plan.baseId !== operation.expectedBase ||
				plan.payload.revisionId !== args.revisionId
			)
				fail('identity-change', 'Continuation Attempt differs from exact durable plan.')
		}
		for (const [episodeId, kind] of [
			[attempt.recoveryEpisodeId, 'recovery'],
			[attempt.reworkEpisodeId, 'rework'],
		] as const) {
			if (!episodeId) continue
			const episode = episodes.find((e) => e.id === episodeId)
			if (
				!episode ||
				!episode.open ||
				episode.changeId !== args.changeId ||
				episode.operationId !== args.operationId ||
				episode.kind !== kind
			)
				fail('stale-transition', `Continuation ${kind} episode is missing, closed, or foreign.`)
		}
		if (attempt.grantId) {
			const grant = await args.store.read(grantSchema, attempt.grantId)
			if (
				!grant ||
				grant.changeId !== args.changeId ||
				grant.operationId !== args.operationId ||
				grant.episodeId !== (attempt.recoveryEpisodeId ?? attempt.reworkEpisodeId)
			)
				fail('identity-change', 'Continuation Grant missing or foreign.')
		}
		if (
			!resource ||
			!checkpoint ||
			!(await continuationProof({
				store: args.store,
				checkpoint,
				operation,
				resource,
				attempt,
				executionId: args.executionId,
				workspacePath: args.workspacePath,
				destinationKey: args.destinationKey,
			}))
		)
			fail('stale-transition', 'Continuation lacks exact held Resource/acknowledged checkpoint.')
		if (!execution && checkpoint.kind !== 'execution-writer-unknown')
			fail('record-not-found', 'Terminal checkpoint lacks persisted Execution.')
		if (
			execution &&
			(execution.id !== args.executionId ||
				execution.changeId !== args.changeId ||
				execution.operationId !== args.operationId ||
				execution.revisionId !== args.revisionId ||
				execution.attempt !== attempt.ordinal ||
				execution.metadata.attemptId !== attempt.id ||
				execution.metadata.resourceId !== resource.id)
		)
			fail('identity-change', 'Continuation Execution binding differs.')
		if (attempt.ordinal !== operation.attemptCount)
			fail('stale-transition', 'Continuation Attempt is not current Operation consumed ordinal.')
		return Object.freeze({ attempt, execution, resource, checkpoint })
	})
}
/** Close only from a successful host Gate bound to an Attempt carrying this episode. */
export async function closeFailureEpisodeWithEvidence(args: {
	store: WorkflowStore
	episodeId: string
	expectedUsed: string
	gateId: string
	closureReceiptId?: string
	now?: () => string
	signal?: AbortSignal
	stopped?: () => boolean
}): Promise<FailureEpisodeRecord> {
	const assertNotStopped = () => {
		if (args.signal?.aborted || args.stopped?.())
			throw new Error('Failure episode closure stopped or aborted; no closure admitted.')
	}
	validateCount(args.expectedUsed)
	return args.store.withSession(async () => {
		assertNotStopped()
		const episode = await args.store.read(failureEpisodeSchema, args.episodeId)
		if (!episode) fail('record-not-found', 'Failure episode is missing.')
		if (!episode.open && args.closureReceiptId) {
			const prior = await readHistoricalClosure(args.store, episode, args.closureReceiptId)
			if (prior.payload.gateId !== args.gateId || episode.used !== args.expectedUsed)
				fail('record-conflict', 'Closure replay differs from its exact historical boundary.')
			return episode
		}
		const operation = await args.store.read(operationSchema, episode.operationId)
		if (!operation) fail('record-not-found', 'Closure Operation is missing.')
		await currentOwner(args.store, episode.changeId, episode.operationId, operation.revisionId)
		const proof = await readGateProof(args.store, args.gateId, 'passed')
		if (
			proof.operation.id !== episode.operationId ||
			proof.gate.changeId !== episode.changeId ||
			(episode.kind === 'recovery' ? proof.attempt.recoveryEpisodeId : proof.attempt.reworkEpisodeId) !==
				episode.id
		)
			fail('identity-change', 'Successful Gate Attempt is not episode-bound.')
		await episodeCreation(args.store, episode)
		const prior = args.closureReceiptId ? await args.store.read(receiptSchema, args.closureReceiptId) : null
		const proofIdentity = closurePayload(episode, args.expectedUsed, proof)
		if (prior) {
			if (
				prior.kind !== 'failure-episode-closed' ||
				prior.changeId !== episode.changeId ||
				prior.operationId !== episode.operationId ||
				prior.sourceId !== proof.operation.expectedSource ||
				prior.baseId !== proof.operation.expectedBase ||
				!isDeepStrictEqual(prior.payload, proofIdentity) ||
				episode.open ||
				episode.closedAt !== prior.createdAt ||
				episode.used !== args.expectedUsed
			)
				fail('record-conflict', 'Closure receipt ID is bound to different closure.')
			return episode
		}
		const closureHistory = (await args.store.readHistory(receiptSchema)).filter(
			(r) => r.kind === 'failure-episode-closed' && r.payload.episodeId === episode.id,
		)
		if (closureHistory.length > 0) fail('record-conflict', 'Open episode already has competing closure history.')
		if (!episode.open || episode.used !== args.expectedUsed)
			fail('stale-transition', 'Episode closed or expected-used CAS changed.')
		const closedAt = (args.now ?? (() => new Date().toISOString()))()
		validateTime(closedAt)
		await assertCurrentClosureProof(args.store, proof)
		const receipt: ReceiptRecord = {
			id: args.closureReceiptId ?? randomUUID(),
			changeId: episode.changeId,
			operationId: episode.operationId,
			kind: 'failure-episode-closed',
			sourceId: proof.operation.expectedSource,
			baseId: proof.operation.expectedBase,
			payload: proofIdentity,
			createdAt: closedAt,
		}
		assertNotStopped()
		await args.store.closeFailureEpisode(episode.id, args.expectedUsed, closedAt, receipt)
		assertNotStopped()
		const [saved, savedReceipt] = await Promise.all([
			args.store.read(failureEpisodeSchema, episode.id),
			args.store.read(receiptSchema, receipt.id),
		])
		if (!saved || saved.open || saved.used !== episode.used || !isDeepStrictEqual(savedReceipt, receipt))
			fail('invalid-record', 'Closure failed exact readback.')
		assertNotStopped()
		return saved
	})
}
