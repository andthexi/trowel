import { AsyncLocalStorage } from 'node:async_hooks'
import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, open, realpath } from 'node:fs/promises'
import path from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import { OrmLockError } from 'equipped/orm'
import { PipeError, v } from 'valleyed'

import {
	attemptSchema,
	candidateSchema,
	changeSchema,
	executionSchema,
	gateSchema,
	grillSchema,
	laneSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	validateStoredRecord,
	type AttemptRecord,
	type CandidateRecord,
	type ChangeRecord,
	type ExecutionRecord,
	type OperationRecord,
	type ReceiptRecord,
	type ResourceRecord,
	type RevisionRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { parseInputApplicationSnapshot } from './worktrees.ts'

export type WriterClaim = {
	invocationId: string
	ownerPid: number
	ownerStartedAt: string
	executionId: string | null
	revisionId: string
	resourceId: string
	operationId: string
	attemptId: string
	workspacePath: string
	destinationKey: string
	phase: 'reserved' | 'running' | 'stopping' | 'unknown' | 'stopped'
	originalExitObserved: boolean
	stdoutClosed: boolean
	stderrClosed: boolean
	stopReceiptId: string | null
	humanStoppedConfirmed?: boolean
	checkpointId?: string
	humanConfirmationReceiptId?: string
}

export type InvocationContext = { invocationId: string; storeIdentity: string; startedAt: string }
const invocationOwner = new AsyncLocalStorage<{ store: WorkflowStore; context: InvocationContext; active: boolean }>()
type GateProducerBinding = {
	kind: 's3-producer'
	candidate: CandidateRecord
	operation: OperationRecord
	change: ChangeRecord
	revision: RevisionRecord
	attempt: AttemptRecord
	resource: ResourceRecord | null
	execution: ExecutionRecord | null
	inputs: import('./worktrees.ts').InputApplicationSnapshot
	inputObservations: import('./worktrees.ts').AppliedInputObservation[]
	inputObservationKey: string
	workspaceBinding: import('./execution.ts').ExecutionWorkspaceBinding
	transport: import('../utils/git-ops.ts').SourceTransportExemption | null
	chain?: Pick<import('./execution-transports.ts').ProducerTransportChain, 'key' | 'transports'>
	startedSourceSha: string
	candidateReceiptId: string | null
	terminalReceiptId: string | null
}
/** Original Gate hash preimage; preserve field order and optional-chain bytes. */
export function gateProducerProjection(binding: GateProducerBinding) {
	return {
		kind: binding.kind,
		candidate: binding.candidate,
		operation: binding.operation,
		change: binding.change,
		revision: binding.revision,
		attempt: binding.attempt,
		resource: binding.resource,
		execution: binding.execution,
		inputs: binding.inputs,
		inputObservations: binding.inputObservations,
		inputObservationKey: binding.inputObservationKey,
		workspaceBinding: binding.workspaceBinding,
		transport: binding.transport,
		...(binding.chain ? { transportChainKey: binding.chain.key, transports: binding.chain.transports } : {}),
		startedSourceSha: binding.startedSourceSha,
		candidateReceiptId: binding.candidateReceiptId,
		terminalReceiptId: binding.terminalReceiptId,
	}
}
/** Unique immutable reservation supplies the preimage, never caller history or
 * today's mutable values. Command/output/stopped proof stays distinct.
 */
export async function readHistoricalGateProducer(store: WorkflowStore, gateId: string) {
	return store.withSession(() => readHistoricalGateProducerInSession(store, gateId))
}
const readGateProducerEnvelope = v.compile(
	v.object({
		schema: v.in(['trowel.gate-producer-snapshot.v1'] as const),
		projection: v.record(v.string(), v.any()),
	}),
)
async function readHistoricalGateProducerInSession(store: WorkflowStore, gateId: string) {
	const require = (ok: boolean, message: string): void => {
		if (!ok) throw new Error(`Historical Gate producer rejected: ${message}`)
	}
	const gate = await store.read(gateSchema, gateId)
	require(gate !== null, 'Gate missing')
	const [executions, resources] = await Promise.all([
		store.readGateExecutions(gateId),
		store.readGateResources(gateId),
	])
	const ge = executions.filter((e) => e.metadata.gateId === gateId),
		gr = resources.filter((r) => r.kind === 'verification-gate' && r.metadata.gateId === gateId)
	require(ge.length === 1 && gr.length === 1, 'Gate Execution/Resource missing or competing')
	const execution = ge[0]!,
		resource = gr[0]!
	const receipts = await store.readGateCommandReceipts(resource, execution.id)
	const rows = receipts.filter(
		(r) =>
			r.kind === 'verification-gate-resource-reserved' &&
			(r.payload.gateId === gateId ||
				r.payload.executionId === execution.id ||
				r.payload.resourceId === resource.id),
	)
	require(rows.length === 1, 'reservation missing or competing')
	const reservation = rows[0]!,
		r = reservation.payload
	if (r.producerAdmissionSnapshot === undefined)
		throw new Error(
			'historical-producer-projection-unavailable: immutable complete Gate preimage absent; preserve history without migration.',
		)
	const raw = readGateProducerEnvelope(r.producerAdmissionSnapshot)
	if (raw instanceof PipeError) throw new Error('Historical Gate producer rejected: snapshot version/shape invalid')
	const p = raw.projection
	const candidate = validateStoredRecord(candidateSchema, p.candidate),
		operation = validateStoredRecord(operationSchema, p.operation)
	const change = validateStoredRecord(changeSchema, p.change),
		revision = validateStoredRecord(revisionSchema, p.revision)
	const attempt = validateStoredRecord(attemptSchema, p.attempt),
		producerResource = validateStoredRecord(resourceSchema, p.resource)
	const producerExecution = validateStoredRecord(executionSchema, p.execution),
		inputs = parseInputApplicationSnapshot(p.inputs)
	const { appliedInputObservationsPipe, readProducerTransportChain, producerTransportExemptions } =
		await import('./execution-transports.ts')
	const observations = v.compile(appliedInputObservationsPipe)(p.inputObservations)
	const binding = readGateWorkspaceBinding(p.workspaceBinding)
	if (binding instanceof PipeError || observations instanceof PipeError || !inputs)
		throw new Error('Historical Gate producer rejected: input/workspace scalars invalid')
	const digest = (value: unknown): string => createHash('sha256').update(JSON.stringify(value)).digest('hex')
	const { isCurrentOperationRevision } = await import('./revisions.ts')
	require(p.kind === 's3-producer' &&
		candidate.id === gate!.candidateId &&
		candidate.changeId === gate!.changeId &&
		candidate.operationId === operation.id &&
		operation.changeId === change.id &&
		operation.revisionId === revision.id &&
		candidate.revisionId === revision.id &&
		revision.changeId === change.id &&
		(await isCurrentOperationRevision(store, operation, change.activeRevisionId)) &&
		change.closedAt === null &&
		operation.desiredControl === 'running' &&
		operation.expectedBase === candidate.baseSha &&
		attempt.operationId === operation.id &&
		attempt.changeId === change.id &&
		BigInt(attempt.ordinal) <= BigInt(operation.attemptCount) &&
		binding.projectRoot === store.identity.projectRoot &&
		binding.projectId === store.identity.projectId &&
		binding.storeFilePath ===
			store.identity.filePath, 'captured owner/revision/source/base/control/store domains differ')
	require(isDeepStrictEqual(await store.read(candidateSchema, candidate.id), candidate) &&
		isDeepStrictEqual(await store.read(revisionSchema, revision.id), revision) &&
		isDeepStrictEqual(await store.read(attemptSchema, attempt.id), attempt) &&
		isDeepStrictEqual(
			await store.read(executionSchema, producerExecution.id),
			producerExecution,
		), 'captured immutable producer differs')
	const currentOperation = await store.read(operationSchema, operation.id)
	require(currentOperation !== null &&
		currentOperation.changeId === operation.changeId &&
		currentOperation.revisionId === operation.revisionId &&
		currentOperation.expectedVersion === operation.expectedVersion &&
		currentOperation.expectedSource === operation.expectedSource &&
		currentOperation.expectedBase === operation.expectedBase &&
		currentOperation.sourceRef === operation.sourceRef, 'current Operation identity domains differ')
	require((await realpath(binding.projectRoot)) === binding.projectRoot &&
		(await realpath(binding.workspacePath)) === binding.workspacePath, 'physical Repo/workspace changed')
	const worktrees = await createRepoGit(binding.projectRoot).worktreeList()
	require(worktrees.some((w) => w.path === binding.workspacePath && w.branch === binding.branch) &&
		operation.sourceRef === `refs/heads/${binding.branch}`, 'registered Repo branch/workspace differs')
	const chain = await readProducerTransportChain({
		store,
		candidate,
		operation,
		workspaceBinding: binding,
		currentInputs: 'safe',
	})
	const producer = chain.nodes.at(-1)!
	require(isDeepStrictEqual(producer.resource, producerResource) &&
		isDeepStrictEqual(producer.execution, producerExecution) &&
		isDeepStrictEqual(producer.attempt, attempt) &&
		isDeepStrictEqual(producer.inputs, inputs) &&
		isDeepStrictEqual(producer.inputObservations, observations) &&
		producer.inputObservationKey === p.inputObservationKey &&
		producer.startedSourceSha === p.startedSourceSha &&
		producer.candidateReceipt.id === p.candidateReceiptId &&
		producer.terminalReceipt.id === p.terminalReceiptId &&
		isDeepStrictEqual(
			p.transport,
			producerTransportExemptions([producer.transport])[0],
		), 'captured producer/input/receipt/physical transport joins differ')
	const actualInputs = execution.contextSnapshot.actualInputs
	require(typeof actualInputs === 'object' &&
		actualInputs !== null &&
		!Array.isArray(actualInputs), 'Gate captured inputs missing')
	const i = actualInputs as Record<string, unknown>
	require(i.candidateId === candidate.id &&
		i.candidateSha === candidate.sourceSha &&
		i.baseSha === candidate.baseSha &&
		i.revisionId === revision.id &&
		i.attemptId === attempt.id &&
		i.attemptOrdinal === attempt.ordinal &&
		isDeepStrictEqual(i.workspaceBinding, binding) &&
		i.inputApplicationKey === inputs.snapshotKey &&
		i.inputApplicationReceiptId === producer.appliedReceipt.id &&
		i.inputApplicationExecutionId === producer.appliedReceipt.payload.executionId &&
		isDeepStrictEqual(i.inputInventory, inputs.configuredSelection) &&
		isDeepStrictEqual(i.inputObservations, observations) &&
		i.inputObservationKey === p.inputObservationKey &&
		i.startedSourceSha === p.startedSourceSha &&
		i.producerCandidateReceiptId === p.candidateReceiptId &&
		i.producerTerminalReceiptId === p.terminalReceiptId &&
		isDeepStrictEqual(i.transport, p.transport), 'Gate captured input projection differs from full preimage')
	const hasChain = Object.hasOwn(p, 'transportChainKey') || Object.hasOwn(p, 'transports')
	require(hasChain
		? p.transportChainKey === chain.key &&
				isDeepStrictEqual(p.transports, chain.transports) &&
				i.transportChainKey === p.transportChainKey &&
				isDeepStrictEqual(i.transports, p.transports)
		: producer.entryReceipt === null &&
				producer.priorTransports.length === 0 &&
				i.transportChainKey === undefined &&
				i.transports === undefined, 'captured canonical chain differs')
	// Preserve raw validated nested serialization, not pipe-normalized objects.
	const exact = p as unknown as ReturnType<typeof gateProducerProjection>
	const projection = gateProducerProjection({
		...exact,
		...(hasChain ? { chain: { key: exact.transportChainKey!, transports: exact.transports! } } : {}),
	})
	require(isDeepStrictEqual(p, projection) &&
		digest(projection) === r.producerAdmissionKey &&
		r.producerAdmissionKey === execution.metadata.producerAdmissionKey &&
		r.producerAdmissionKey === resource.metadata.producerAdmissionKey, 'exact historical projection/key differs')
	require(reservation.changeId === change.id &&
		reservation.operationId === operation.id &&
		reservation.sourceId === operation.expectedSource &&
		reservation.baseId === operation.expectedBase &&
		r.gateId === gateId &&
		r.executionId === execution.id &&
		r.resourceId === resource.id &&
		r.candidateId === candidate.id &&
		r.attemptId === attempt.id &&
		r.revisionId === revision.id &&
		r.producerResourceId === producerResource.id &&
		execution.changeId === change.id &&
		execution.operationId === operation.id &&
		execution.revisionId === revision.id &&
		execution.attempt === attempt.ordinal &&
		resource.changeId === change.id &&
		resource.operationId === operation.id &&
		resource.path === binding.workspacePath &&
		resource.branch === binding.branch &&
		r.destinationKey === producerResource.metadata.destinationKey &&
		r.destinationKey === resource.metadata.destinationKey &&
		r.invocationId === execution.metadata.invocationId &&
		r.storeIdentity === binding.storeFilePath &&
		r.workspacePath === binding.workspacePath, 'reservation immutable owner differs')
	return { reservation, projection, producer, chain, key: digest(projection) }
}
export type OwnershipErrorCode =
	'runner-busy' | 'claim-conflict' | 'unknown-writer' | 'store-identity-changed' | 'invalid-claim'

const nonBlankString = v.string().pipe(v.custom((value) => value.trim().length > 0, 'must not be blank'))
const readGateWorkspaceBinding = v.compile(
	v.object({
		projectRoot: nonBlankString,
		projectId: nonBlankString,
		storeFilePath: nonBlankString,
		workspacePath: nonBlankString,
		branch: nonBlankString,
	}),
)
const humanConfirmationPayloadPipe = v.object({
	resourceId: nonBlankString,
	executionId: nonBlankString,
	checkpointId: nonBlankString,
	invocationId: nonBlankString,
	revisionId: nonBlankString,
	attemptId: nonBlankString,
	workspacePath: nonBlankString,
	destinationKey: nonBlankString,
	confirmedBy: nonBlankString,
	evidence: nonBlankString,
})
const humanConfirmationPayloadValidator = v.compile(humanConfirmationPayloadPipe, { allErrors: true })
const writerClaimCheckpointPipe = v.object({
	resourceId: nonBlankString,
	executionId: v.nullable(nonBlankString),
	invocationId: nonBlankString,
	revisionId: nonBlankString,
	attemptId: nonBlankString,
	workspacePath: nonBlankString,
	destinationKey: nonBlankString,
})
const writerClaimCheckpointValidator = v.compile(writerClaimCheckpointPipe, { allErrors: true })
const unknownCheckpointPayloadValidator = v.compile(
	v.object({
		resourceId: nonBlankString,
		executionId: nonBlankString,
		invocationId: nonBlankString,
		revisionId: nonBlankString,
		attemptId: nonBlankString,
		workspacePath: nonBlankString,
		destinationKey: nonBlankString,
		previousClaim: v.optional(writerClaimCheckpointPipe),
	}),
	{ allErrors: true },
)

export function isExactUnknownWriterCheckpoint(
	receipt: ReceiptRecord | null,
	expected: {
		resourceId: string
		executionId: string
		checkpointId: string
		changeId: string
		operationId: string
		sourceId: string | null
		baseId: string | null
		revisionId: string
		invocationId: string
		attemptId: string
		workspacePath: string
		destinationKey: string
	},
): boolean {
	if (
		!receipt ||
		receipt.id !== expected.checkpointId ||
		receipt.kind !== 'execution-writer-unknown' ||
		receipt.changeId !== expected.changeId ||
		receipt.operationId !== expected.operationId ||
		receipt.sourceId !== expected.sourceId ||
		receipt.baseId !== expected.baseId
	)
		return false
	const payload = unknownCheckpointPayloadValidator(receipt.payload)
	if (
		payload instanceof PipeError ||
		payload.resourceId !== expected.resourceId ||
		payload.executionId !== expected.executionId ||
		payload.invocationId !== expected.invocationId ||
		payload.revisionId !== expected.revisionId ||
		payload.attemptId !== expected.attemptId ||
		payload.workspacePath !== expected.workspacePath ||
		payload.destinationKey !== expected.destinationKey
	)
		return false
	const previousClaim = payload.previousClaim
	return (
		previousClaim === undefined ||
		(previousClaim.resourceId === expected.resourceId &&
			previousClaim.executionId === expected.executionId &&
			previousClaim.invocationId === expected.invocationId &&
			previousClaim.revisionId === expected.revisionId &&
			previousClaim.attemptId === expected.attemptId &&
			previousClaim.workspacePath === expected.workspacePath &&
			previousClaim.destinationKey === expected.destinationKey)
	)
}

export function isExactHumanConfirmationReceipt(
	receipt: ReceiptRecord | null,
	expected: {
		resourceId: string
		executionId: string
		checkpointId: string
		changeId: string
		operationId: string
		sourceId: string | null
		baseId: string | null
		revisionId: string
		invocationId: string
		attemptId: string
		workspacePath: string
		destinationKey: string
	},
): boolean {
	if (
		!receipt ||
		receipt.kind !== 'human-stopped-writer-confirmed' ||
		receipt.changeId !== expected.changeId ||
		receipt.operationId !== expected.operationId ||
		receipt.sourceId !== expected.sourceId ||
		receipt.baseId !== expected.baseId
	)
		return false
	const payload = humanConfirmationPayloadValidator(receipt.payload)
	return (
		!(payload instanceof PipeError) &&
		payload.resourceId === expected.resourceId &&
		payload.executionId === expected.executionId &&
		payload.checkpointId === expected.checkpointId &&
		payload.invocationId === expected.invocationId &&
		payload.revisionId === expected.revisionId &&
		payload.attemptId === expected.attemptId &&
		payload.workspacePath === expected.workspacePath &&
		payload.destinationKey === expected.destinationKey
	)
}

export class OwnershipError extends Error {
	readonly code: OwnershipErrorCode
	readonly claims: WriterClaim[]
	constructor(code: OwnershipErrorCode, message: string, claims: WriterClaim[] = []) {
		super(message)
		this.code = code
		this.claims = claims
		this.name = 'OwnershipError'
	}
}

export function readWriterClaim(resource: ResourceRecord): WriterClaim | null {
	const value = resource.metadata.claim
	if (typeof value !== 'object' || value === null || Array.isArray(value)) return null
	const claim = value as WriterClaim
	return claim.resourceId === resource.id && claim.operationId === resource.operationId ? claim : null
}

export function newWriterClaim(
	args: Omit<
		WriterClaim,
		| 'phase'
		| 'originalExitObserved'
		| 'stdoutClosed'
		| 'stderrClosed'
		| 'stopReceiptId'
		| 'humanStoppedConfirmed'
		| 'checkpointId'
		| 'humanConfirmationReceiptId'
	>,
): WriterClaim {
	return {
		...args,
		phase: 'reserved',
		originalExitObserved: false,
		stdoutClosed: false,
		stderrClosed: false,
		stopReceiptId: null,
	}
}

export function assertNoConflictingClaims(claims: WriterClaim[], candidate: WriterClaim): void {
	const conflicts = claims.filter(
		(claim) =>
			claim.phase !== 'stopped' &&
			(claim.workspacePath === candidate.workspacePath || claim.destinationKey === candidate.destinationKey),
	)
	if (conflicts.length)
		throw new OwnershipError(
			'claim-conflict',
			`Execution resource conflicts with active claim(s): ${conflicts.map((claim) => `${claim.operationId}/${claim.executionId ?? 'reserved'} at ${claim.workspacePath}`).join(', ')}.`,
			conflicts,
		)
}

/** Opened identity and fresh final bytes are separate proof obligations.
 * The optional scheduling seam holds the original real operation before its
 * final native reads; it cannot replace bytes, identity, or digest checks.
 * No guarantee is made against a write after the final decision.
 */
export async function readPhysicalTransport<T>(
	args: {
		path: string
		identity: { dev: number; ino: number }
		sha256: string
		label: string
		initialIdentityError?: string
		initialDigestError?: string
		beforeFinalReadback?: () => Promise<void>
	},
	validate: (bytes: Buffer) => T | Promise<T>,
): Promise<T> {
	const require = (ok: boolean, message: string): void => {
		if (!ok) throw new Error(`${args.label}: ${message}`)
	}
	const info = await lstat(args.path)
	require(path.resolve(args.path) === args.path &&
		(await realpath(args.path)) === args.path &&
		info.isFile() &&
		!info.isSymbolicLink() &&
		info.dev === args.identity.dev &&
		info.ino === args.identity.ino, args.initialIdentityError ??
		'physical path/dev/ino changed; physical identity/bytes changed')
	const handle = await open(args.path, constants.O_RDONLY | constants.O_NOFOLLOW)
	try {
		const assertIdentity = async () => {
			// Independent fresh observations at this exact boundary; settle every
			// native read before refusal and retain descriptor/path error precedence.
			const [openedResult, currentResult, resolvedResult] = await Promise.allSettled([
				handle.stat(),
				lstat(args.path),
				realpath(args.path),
			])
			if (openedResult.status === 'rejected') throw openedResult.reason
			if (currentResult.status === 'rejected') throw currentResult.reason
			const opened = openedResult.value,
				current = currentResult.value
			require(opened.isFile() &&
				opened.dev === info.dev &&
				opened.ino === info.ino &&
				current.isFile() &&
				!current.isSymbolicLink() &&
				current.dev === opened.dev &&
				current.ino === opened.ino, 'identity changed during final readback')
			if (resolvedResult.status === 'rejected') throw resolvedResult.reason
			require(resolvedResult.value === args.path, 'identity changed during final readback')
		}
		await assertIdentity()
		const bytes = await handle.readFile()
		require(createHash('sha256').update(bytes).digest('hex') === args.sha256, args.initialDigestError ??
			'final bytes changed; physical identity/bytes changed')
		const result = await validate(bytes)
		await args.beforeFinalReadback?.()
		await assertIdentity()
		const digest = createHash('sha256'),
			chunk = Buffer.alloc(65536)
		let position = 0
		while (true) {
			const { bytesRead } = await handle.read(chunk, 0, chunk.length, position)
			if (!bytesRead) break
			digest.update(chunk.subarray(0, bytesRead))
			position += bytesRead
		}
		await assertIdentity()
		require(digest.digest('hex') ===
			args.sha256, 'final bytes changed during final readback; physical identity/bytes changed')
		return result
	} finally {
		await handle.close()
	}
}

const neverLaunchedEvidence = Object.freeze({
	kind: 'never-launched',
	launchInvoked: false,
	childHandleObserved: false,
	childExitObserved: false,
	streamsCreated: false,
})
const initialIdentityPipe = v.object({
	dev: v.number().pipe(v.int()).pipe(v.gte(0)),
	ino: v.number().pipe(v.int()).pipe(v.gte(0)),
})
const initialHashPipe = v.string().pipe(v.custom((s) => /^[0-9a-f]{64}$/.test(s), 'must be SHA-256'))
const initialTransportPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	path: nonBlankString,
	identity: initialIdentityPipe,
	initialSha256: initialHashPipe,
})
const initialTransportValidator = v.compile(initialTransportPipe)
const heldInitialTransportValidator = v.compile(
	v.object({ path: nonBlankString, identity: initialIdentityPipe, initialSha256: v.optional(initialHashPipe) }),
)
const pendingTransportEnvelopeValidator = v.compile(
	v.object({
		schema: v.in(['trowel.execution-output.v1'] as const),
		executionId: executionSchema.fields.id.pipe,
		operationId: operationSchema.fields.id.pipe,
		revisionId: revisionSchema.fields.id.pipe,
		sourceId: v.nullable(v.string()),
		baseId: v.nullable(v.string()),
		instructions: v.string(),
		contextSnapshot: v.record(v.string(), v.any()),
		harness: v.record(v.string(), v.any()),
		verdict: v.null(),
	}),
)
/** Authenticate only immutable initial pending output; never parse it as ready
 * output or take current file bytes as a historical digest. Null means authentic
 * refusal before creation, not a missing file declared in immutable evidence.
 */
export async function readNeverLaunchedTransport(args: {
	execution: ExecutionRecord
	operation: OperationRecord
	workspacePath: string
	resourceTransport?: unknown
	beforeFinalReadback?: () => Promise<void>
}): Promise<import('./execution-transports.ts').CanonicalProducerTransport | null> {
	const { execution, operation } = args,
		m = execution.metadata
	cessationRequire(
		execution.outcome === 'never-launched' &&
			isDeepStrictEqual(m.cessationEvidence, neverLaunchedEvidence) &&
			m.outputStatus === undefined &&
			m.launchInvoked !== true &&
			m.childHandleObserved !== true,
		'contradictory launch/output metadata',
	)
	if (m.transport === undefined) {
		cessationRequire(
			args.resourceTransport === undefined || args.resourceTransport === null,
			'Resource transport has no immutable initial evidence',
		)
		return null
	}
	const raw = initialTransportValidator(m.transport)
	cessationRequire(!(raw instanceof PipeError), 'immutable initial transport malformed')
	if (args.resourceTransport !== undefined && args.resourceTransport !== null) {
		const held = heldInitialTransportValidator(args.resourceTransport)
		cessationRequire(
			!(held instanceof PipeError) &&
				held.path === raw.path &&
				isDeepStrictEqual(held.identity, raw.identity) &&
				(held.initialSha256 === undefined || held.initialSha256 === raw.initialSha256) &&
				(args.resourceTransport as Record<string, unknown>).finalSha256 === undefined,
			'Resource/immutable initial transport conflict',
		)
	}
	cessationRequire(
		(m.transport as Record<string, unknown>).finalSha256 === undefined &&
			raw.executionId === execution.id &&
			path.resolve(raw.path) === raw.path &&
			path.dirname(raw.path) === path.join(args.workspacePath, '.trowel', 'executions', execution.id) &&
			/^turn-out-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$/.test(
				path.basename(raw.path),
			),
		'initial transport foreign path/Execution or final output',
	)
	await readPhysicalTransport(
		{
			path: raw.path,
			identity: raw.identity,
			sha256: raw.initialSha256,
			label: 'Never-launched cessation rejected',
			initialIdentityError: 'initial transport physical identity/bytes changed',
			initialDigestError: 'initial transport physical identity/bytes changed',
			beforeFinalReadback: args.beforeFinalReadback,
		},
		(bytes) => {
			let envelope: unknown
			try {
				envelope = JSON.parse(bytes.toString('utf8'))
			} catch {
				throw new Error('Never-launched initial envelope malformed')
			}
			const output = pendingTransportEnvelopeValidator(envelope)
			cessationRequire(
				!(output instanceof PipeError) &&
					output.executionId === execution.id &&
					output.operationId === operation.id &&
					output.revisionId === execution.revisionId &&
					output.sourceId === operation.expectedSource &&
					output.baseId === operation.expectedBase &&
					output.instructions === execution.instructions &&
					isDeepStrictEqual(output.contextSnapshot, execution.contextSnapshot) &&
					isDeepStrictEqual(output.harness, execution.harness),
				'initial pending envelope differs from immutable Execution',
			)
		},
	)
	return { path: raw.path, executionId: execution.id, identity: raw.identity, finalSha256: raw.initialSha256 }
}
declare const cessationBrand: unique symbol
export type AdmittedCessation = Readonly<{ [cessationBrand]: true }>
const admittedCessations = new WeakMap<AdmittedCessation, WriterClaim>()
function admitsCessation(claim: WriterClaim, proof: AdmittedCessation | undefined): boolean {
	return proof !== undefined && isDeepStrictEqual(admittedCessations.get(proof), claim)
}
function cessationRequire(condition: boolean, message: string): asserts condition {
	if (!condition) throw new OwnershipError('unknown-writer', `Never-launched cessation rejected: ${message}`)
}
function cessationOne(rows: ReceiptRecord[], label: string): ReceiptRecord {
	cessationRequire(rows.length === 1, `${label} missing or competing`)
	return rows[0]!
}

/** Immutable retained refusal proof, also usable after legitimate Resource reuse.
 * A launch claim records preparation, NOT invocation of spawn. Its presence is
 * allowed; child/output observations and competing unknown/terminal claims are not.
 */
export async function readNeverLaunchedHistory(args: {
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	execution: ExecutionRecord
	reservation: ReceiptRecord
}): Promise<{ terminal: ReceiptRecord; stopped: ReceiptRecord; entry: ReceiptRecord; applied: ReceiptRecord }> {
	const { store, operation, attempt, execution, reservation } = args
	const history = await store.readHistory(receiptSchema)
	cessationRequire(
		isDeepStrictEqual(await store.read(executionSchema, execution.id), execution) &&
			isDeepStrictEqual(await store.read(attemptSchema, attempt.id), attempt) &&
			isDeepStrictEqual(await store.read(receiptSchema, reservation.id), reservation),
		'supplied immutable readback differs',
	)
	const bound = (r: ReceiptRecord) =>
		r.changeId === operation.changeId &&
		r.operationId === operation.id &&
		r.sourceId === operation.expectedSource &&
		r.baseId === operation.expectedBase
	const p = reservation.payload,
		m = execution.metadata
	cessationRequire(
		bound(reservation) &&
			reservation.kind === 'execution-resource-reserved' &&
			p.priorExecutionId === null &&
			p.executionId === execution.id &&
			p.attemptId === attempt.id &&
			p.resourceId === m.resourceId &&
			p.invocationId === m.invocationId &&
			p.storeIdentity === store.identity.filePath &&
			p.invocationStartedAt === execution.startedAt &&
			execution.changeId === operation.changeId &&
			execution.operationId === operation.id &&
			execution.revisionId === operation.revisionId &&
			execution.attempt === attempt.ordinal &&
			attempt.operationId === operation.id &&
			attempt.changeId === operation.changeId &&
			BigInt(attempt.ordinal) <= BigInt(operation.attemptCount) &&
			execution.outcome === 'never-launched' &&
			execution.stoppedAt !== null &&
			isDeepStrictEqual(m.cessationEvidence, neverLaunchedEvidence) &&
			m.candidateId === undefined &&
			m.exitCode === undefined &&
			m.signal === undefined &&
			m.childPid === undefined &&
			m.originalExitObserved !== true &&
			m.stdoutClosed !== true &&
			m.stderrClosed !== true &&
			m.launchInvoked !== true &&
			m.childHandleObserved !== true &&
			m.childExitObserved !== true &&
			m.streamsCreated !== true &&
			m.outputStatus === undefined,
		'foreign reservation/Execution/Attempt or child observation',
	)
	const terminal = cessationOne(
		history.filter(
			(r) =>
				r.kind === 'execution-terminal' &&
				(r.payload.executionId === execution.id ||
					(r.payload.resourceId === p.resourceId && r.payload.invocationId === p.invocationId)),
		),
		'terminal',
	)
	const t = terminal.payload
	cessationRequire(
		bound(terminal) &&
			t.executionId === execution.id &&
			t.resourceId === p.resourceId &&
			t.invocationId === p.invocationId &&
			t.attemptId === attempt.id &&
			t.revisionId === operation.revisionId &&
			t.workspacePath === p.workspacePath &&
			t.destinationKey === p.destinationKey &&
			t.ownerPid === m.ownerPid &&
			t.ownerStartedAt === m.ownerStartedAt &&
			m.ownerStartedAt === execution.startedAt &&
			typeof m.ownerPid === 'number' &&
			Number.isSafeInteger(m.ownerPid) &&
			m.ownerPid > 0 &&
			t.outcome === 'never-launched' &&
			t.stoppedAt === execution.stoppedAt &&
			terminal.createdAt === execution.stoppedAt &&
			t.noChildLaunched === true &&
			t.originalExitObserved === false &&
			t.stdoutClosed === false &&
			t.stderrClosed === false &&
			t.launchInvoked !== true &&
			t.childHandleObserved !== true &&
			t.childExitObserved !== true &&
			t.streamsCreated !== true &&
			t.exitCode === undefined &&
			t.signal === undefined &&
			t.childPid === undefined &&
			t.candidateId === null &&
			t.outputStatus === undefined &&
			isDeepStrictEqual(t.cessationEvidence, neverLaunchedEvidence) &&
			t.refusalReason === m.refusalReason,
		'terminal does not bind exact no-child cessation',
	)
	const stopped = cessationOne(
		history.filter(
			(r) =>
				r.kind === 'execution-resource-stopped' &&
				(r.payload.executionId === execution.id || r.payload.stopReceiptId === terminal.id),
		),
		'Resource stop',
	)
	cessationRequire(
		bound(stopped) &&
			stopped.createdAt === terminal.createdAt &&
			isDeepStrictEqual(stopped.payload, {
				resourceId: p.resourceId,
				executionId: execution.id,
				stopReceiptId: terminal.id,
				cessationEvidence: neverLaunchedEvidence,
			}),
		'Resource stop differs',
	)
	cessationRequire(
		!history.some((r) => r.kind === 'execution-writer-unknown' && r.payload.executionId === execution.id) &&
			!history.some((r) => r.kind === 'candidate-admitted' && r.payload.executionId === execution.id) &&
			(await store.readOutputChunks(execution.id)).length === 0,
		'competing unknown/Candidate or actual output',
	)
	const consumed = cessationOne(
		history.filter((r) => r.kind === 'execution-attempt-consumed' && r.payload.attemptId === attempt.id),
		'consumption',
	)
	cessationRequire(
		bound(consumed) &&
			isDeepStrictEqual(consumed.payload, {
				attemptId: attempt.id,
				ordinal: attempt.ordinal,
				priorExecutionId: null,
			}),
		'Attempt consumption differs',
	)
	const entry = cessationOne(
		history.filter(
			(r) => r.kind === 'execution-retained-candidate-bound' && r.payload.executionId === execution.id,
		),
		'retained entry',
	)
	const e = entry.payload
	const candidate = typeof e.candidateId === 'string' ? await store.read(candidateSchema, e.candidateId) : null
	cessationRequire(
		bound(entry) &&
			e.kind === 'retained-candidate' &&
			e.resourceId === p.resourceId &&
			e.invocationId === p.invocationId &&
			e.attemptId === attempt.id &&
			e.episodeId === attempt.recoveryEpisodeId &&
			attempt.recoveryEpisodeId !== null &&
			attempt.reworkEpisodeId === null &&
			candidate !== null &&
			candidate.operationId === operation.id &&
			candidate.changeId === operation.changeId &&
			candidate.revisionId === operation.revisionId &&
			candidate.sourceSha === e.retainedSourceSha &&
			candidate.baseSha === operation.expectedBase,
		'not an exact retained corrective refusal',
	)
	const plan = cessationOne(
		history.filter(
			(r) =>
				r.kind === 'failure-attempt-planned' &&
				(r.id === e.planId || r.payload.planId === e.planId || r.payload.attemptId === attempt.id),
		),
		'retained plan',
	)
	cessationRequire(
		bound(plan) &&
			plan.id === e.planId &&
			plan.payload.planId === plan.id &&
			plan.payload.attemptId === attempt.id &&
			plan.payload.ordinal === attempt.ordinal &&
			plan.payload.budget === attempt.budget &&
			plan.payload.grantId === attempt.grantId &&
			plan.payload.episodeId === attempt.recoveryEpisodeId &&
			plan.payload.revisionId === operation.revisionId,
		'retained plan/consumed Attempt differs',
	)
	const applied = cessationOne(
		history.filter((r) => r.id === m.inputApplicationReceiptId),
		'applied input',
	)
	const input = parseInputApplicationSnapshot(applied.payload.snapshot)
	cessationRequire(
		bound(applied) &&
			applied.kind === 'execution-inputs-applied' &&
			input !== null &&
			applied.payload.executionId === execution.id &&
			applied.payload.resourceId === p.resourceId &&
			input.snapshotKey === m.inputApplicationKey &&
			applied.payload.snapshotKey === input.snapshotKey &&
			input.workspacePath === p.workspacePath &&
			input.changeId === operation.changeId &&
			isDeepStrictEqual(applied.payload.workspaceBinding, m.workspaceBinding) &&
			input.branch === (m.workspaceBinding as { branch?: unknown } | undefined)?.branch &&
			applied.payload.retainedAppliedReceiptId === e.originalAppliedReceiptId &&
			applied.payload.retainedCandidateId === e.candidateId &&
			applied.payload.creationReceiptId === e.creationReceiptId &&
			applied.payload.retainedInputObservationKey === e.inputObservationKey,
		'input/retained origin/workspace differs',
	)
	const originalApplied = cessationOne(
		history.filter((r) => r.id === e.originalAppliedReceiptId),
		'original applied input',
	)
	cessationRequire(
		bound(originalApplied) &&
			originalApplied.kind === 'execution-inputs-applied' &&
			isDeepStrictEqual(parseInputApplicationSnapshot(originalApplied.payload.snapshot), input) &&
			originalApplied.payload.creationReceiptId === applied.payload.creationReceiptId,
		'retained snapshot differs from actual original input origin',
	)
	const candidateReceipt = cessationOne(
		history.filter((r) => r.kind === 'candidate-admitted' && r.payload.candidateId === candidate!.id),
		'retained Candidate admission',
	)
	const producer =
		typeof e.producerExecutionId === 'string' ? await store.read(executionSchema, e.producerExecutionId) : null
	const producerTerminal = cessationOne(
		history.filter((r) => r.kind === 'execution-terminal' && r.payload.executionId === e.producerExecutionId),
		'retained producer terminal',
	)
	const producerStop = cessationOne(
		history.filter(
			(r) => r.kind === 'execution-resource-stopped' && r.payload.executionId === e.producerExecutionId,
		),
		'retained producer stop',
	)
	cessationRequire(
		producer !== null &&
			bound(candidateReceipt) &&
			bound(producerTerminal) &&
			bound(producerStop) &&
			candidateReceipt.id === e.candidateReceiptId &&
			candidateReceipt.payload.executionId === producer.id &&
			candidateReceipt.payload.resourceId === e.producerResourceId &&
			candidateReceipt.payload.revisionId === operation.revisionId &&
			candidateReceipt.payload.candidateSourceKey === e.retainedSourceKey &&
			producerTerminal.id === e.producerTerminalReceiptId &&
			producerTerminal.payload.resourceId === e.producerResourceId &&
			producerTerminal.payload.candidateId === candidate!.id &&
			producerTerminal.payload.candidateSourceKey === e.retainedSourceKey &&
			producerTerminal.payload.stdoutClosed === true &&
			producerTerminal.payload.stderrClosed === true &&
			producer.outcome === 'completed:ready' &&
			producer.operationId === operation.id &&
			producer.changeId === operation.changeId &&
			producer.revisionId === operation.revisionId &&
			producer.metadata.candidateId === candidate!.id &&
			producer.metadata.inputApplicationReceiptId === originalApplied.id &&
			producerStop.payload.resourceId === e.producerResourceId &&
			producerStop.payload.stopReceiptId === producerTerminal.id,
		'retained original producer/input chain differs',
	)
	await readNeverLaunchedTransport({ execution, operation, workspacePath: String(p.workspacePath) })
	return { terminal, stopped, entry, applied }
}

/** Fresh store-backed current Resource readback; capability carries no authority
 * for another claim or a later launch. It never releases or refunds anything.
 */
export async function readNeverLaunchedCessation(
	store: WorkflowStore,
	resource: ResourceRecord,
): Promise<AdmittedCessation> {
	return (await readNeverLaunchedCessationProof(store, resource)).cessation
}

/** One fresh admitted session supplies cessation and its independently joined
 * immutable producer/input/transport facts; no cross-call cache or new authority. */
export async function readNeverLaunchedCessationProof(store: WorkflowStore, resource: ResourceRecord) {
	return store.withSession(async () => {
		const current = await store.read(resourceSchema, resource.id)
		const claim = current ? readWriterClaim(current) : null
		cessationRequire(
			current !== null &&
				isDeepStrictEqual(current, resource) &&
				claim !== null &&
				claim.executionId !== null &&
				current.state === 'held' &&
				current.executionId === claim.executionId &&
				claim.phase === 'stopped' &&
				claim.originalExitObserved === false &&
				claim.stdoutClosed === false &&
				claim.stderrClosed === false &&
				claim.humanStoppedConfirmed !== true &&
				claim.humanConfirmationReceiptId === undefined &&
				current.ownerInvocationId === claim.invocationId &&
				claim.workspacePath === current.path &&
				claim.destinationKey === current.metadata.destinationKey &&
				current.metadata.launchInvoked !== true &&
				current.metadata.childHandleObserved !== true &&
				current.metadata.childExitObserved !== true &&
				current.metadata.streamsCreated !== true &&
				current.metadata.originalExitObserved !== true &&
				current.metadata.stdoutClosed !== true &&
				current.metadata.stderrClosed !== true &&
				current.metadata.outputStatus === undefined &&
				isDeepStrictEqual(current.metadata.cessationEvidence, neverLaunchedEvidence),
			'current held claim differs',
		)
		const [operation, attempt, execution, history] = await Promise.all([
			store.read(operationSchema, current.operationId),
			store.read(attemptSchema, claim.attemptId),
			store.read(executionSchema, claim.executionId),
			store.readHistory(receiptSchema),
		])
		cessationRequire(
			operation !== null &&
				attempt !== null &&
				execution !== null &&
				operation.changeId === current.changeId &&
				operation.revisionId === claim.revisionId &&
				execution.metadata.invocationId === claim.invocationId &&
				execution.metadata.resourceId === current.id &&
				execution.metadata.attemptId === claim.attemptId,
			'current owner/Execution/Attempt missing',
		)
		const change = await store.read(changeSchema, operation.changeId)
		cessationRequire(
			change !== null && change.activeRevisionId === operation.revisionId,
			'current Change revision differs',
		)
		const reservation = cessationOne(
			history.filter(
				(r) =>
					(r.kind === 'execution-resource-reserved' ||
						r.kind === 'execution-resource-continuation-reserved') &&
					r.payload.executionId === execution.id,
			),
			'reservation',
		)
		const proof = await readNeverLaunchedHistory({ store, operation, attempt, execution, reservation })
		// Independently rejoin the retained source producer; a receipt label alone
		// is not sufficient authority even when its no-child flags agree.
		const { readProducerTransportChain } = await import('./execution-transports.ts')
		const candidate = await store.read(candidateSchema, String(proof.entry.payload.candidateId))
		cessationRequire(candidate !== null, 'retained source Candidate missing')
		const binding = readGateWorkspaceBinding(current.metadata.workspaceBinding)
		cessationRequire(
			!(binding instanceof PipeError) &&
				binding.projectRoot === store.identity.projectRoot &&
				binding.projectId === store.identity.projectId &&
				binding.storeFilePath === store.identity.filePath &&
				binding.workspacePath === current.path &&
				binding.branch === current.branch,
			'foreign Repo workspace binding',
		)
		const { resolveActualExecutionWorkspaceBinding } = await import('./execution.ts')
		const physicalBinding = await resolveActualExecutionWorkspaceBinding({
			store,
			workspacePath: current.path,
			sourceRef: operation.sourceRef,
		})
		cessationRequire(
			isDeepStrictEqual(binding, physicalBinding),
			'current registered physical Repo binding differs',
		)
		const chain = await readProducerTransportChain({
			store,
			operation,
			candidate,
			workspaceBinding: binding,
			currentInputs: 'safe',
		})
		const producer = chain.nodes.at(-1)!
		cessationRequire(
			producer.execution.id === proof.entry.payload.producerExecutionId &&
				producer.resource.id === proof.entry.payload.producerResourceId &&
				producer.candidateReceipt.id === proof.entry.payload.candidateReceiptId &&
				producer.terminalReceipt.id === proof.entry.payload.producerTerminalReceiptId &&
				isDeepStrictEqual(chain.transports, proof.entry.payload.retainedTransports),
			'retained source producer chain differs',
		)
		cessationRequire(
			claim.ownerPid === execution.metadata.ownerPid &&
				claim.ownerStartedAt === execution.metadata.ownerStartedAt &&
				claim.stopReceiptId === proof.terminal.id &&
				claim.checkpointId === proof.terminal.id &&
				claim.ownerStartedAt === reservation.payload.invocationStartedAt &&
				Number.isSafeInteger(claim.ownerPid) &&
				claim.ownerPid > 0 &&
				isDeepStrictEqual(current.metadata.workspaceBinding, execution.metadata.workspaceBinding) &&
				current.branch === (execution.metadata.workspaceBinding as { branch?: unknown } | undefined)?.branch &&
				current.metadata.inputApplicationReceiptId === proof.applied.id &&
				current.metadata.inputApplicationExecutionId === execution.id &&
				current.metadata.inputApplicationKey === proof.applied.payload.snapshotKey,
			'claim checkpoint/input/owner/workspace differs',
		)
		const publication = await store.readReceiptPublicationHistory()
		const consumed = cessationOne(
			publication.filter((r) => r.kind === 'execution-attempt-consumed' && r.payload.attemptId === attempt.id),
			'original publication consumption',
		)
		const index = (r: ReceiptRecord) => publication.findIndex((row) => row.id === r.id)
		cessationRequire(
			index(consumed) < index(reservation) &&
				index(reservation) < index(proof.terminal) &&
				index(proof.terminal) < index(proof.stopped),
			'original consumption/reservation/cessation publication order differs',
		)
		const capability = Object.freeze({}) as AdmittedCessation
		admittedCessations.set(capability, structuredClone(claim))
		const ownTransport = await readNeverLaunchedTransport({
			execution,
			operation,
			workspacePath: current.path,
			resourceTransport: current.metadata.transport,
		})
		return {
			cessation: capability,
			history: {
				reservations: [reservation],
				consumed,
				transports: ownTransport ? [ownTransport] : [],
				originExecutionId: execution.id,
			},
			chain,
		}
	})
}

export function reconcileWriterClaims(
	claims: WriterClaim[],
	currentInvocationId: string,
	cessationProofs: ReadonlyMap<string, AdmittedCessation> = new Map(),
): { resumable: WriterClaim[]; held: WriterClaim[] } {
	const resumable: WriterClaim[] = []
	const held: WriterClaim[] = []
	for (const claim of claims) {
		if (
			(claim.phase === 'stopped' &&
				claim.originalExitObserved &&
				claim.stdoutClosed &&
				claim.stderrClosed &&
				claim.stopReceiptId !== null) ||
			(claim.phase === 'stopped' &&
				claim.humanStoppedConfirmed === true &&
				claim.stopReceiptId !== null &&
				claim.humanConfirmationReceiptId !== undefined) ||
			admitsCessation(claim, cessationProofs.get(claim.resourceId))
		)
			resumable.push(claim)
		else if (
			claim.phase === 'stopped' ||
			claim.invocationId !== currentInvocationId ||
			claim.phase === 'unknown' ||
			claim.phase === 'running' ||
			claim.phase === 'stopping'
		)
			held.push({ ...claim, phase: 'unknown' })
		else resumable.push(claim)
	}
	return { resumable, held }
}

export function assertStopAcknowledged(claim: WriterClaim, cessation?: AdmittedCessation): void {
	const processProof = claim.originalExitObserved && claim.stdoutClosed && claim.stderrClosed
	const humanProof = claim.humanStoppedConfirmed === true && claim.humanConfirmationReceiptId !== undefined
	if ((!processProof && !humanProof && !admitsCessation(claim, cessation)) || claim.stopReceiptId === null)
		throw new OwnershipError(
			'unknown-writer',
			`Writer '${claim.executionId ?? claim.resourceId}' is not proven stopped; preserve and hold resource '${claim.workspacePath}'.`,
			[claim],
		)
}

export async function withInvocationClaim<T>(
	store: WorkflowStore,
	fn: (context: InvocationContext) => Promise<T>,
	initialize = false,
): Promise<T> {
	const retained = invocationOwner.getStore()
	if (retained?.store === store) {
		if (!retained.active || retained.context.storeIdentity !== store.identity.filePath)
			throw new OwnershipError(
				'store-identity-changed',
				'Invocation owner is no longer active; no nested effects authorized.',
			)
		return fn(retained.context)
	}
	const invocationId = randomUUID()
	try {
		return await store.withRunnerLock(async () => {
			const [grills, lanes] = await store.withSession(() =>
				Promise.all([store.list(grillSchema), store.list(laneSchema)]),
			)
			if (
				grills.some((r) => r.snapshot.writerState === 'running' || r.snapshot.writerState === 'unknown') ||
				lanes.some((r) => r.metadata.writerState === 'running' || r.metadata.writerState === 'unknown')
			)
				throw new OwnershipError(
					'unknown-writer',
					'Prior interactive Grill/Lane writer cessation is unproven; same-store effects held without PID inference.',
				)
			const context = {
				invocationId,
				storeIdentity: store.identity.filePath,
				startedAt: new Date().toISOString(),
			}
			const owner = { store, context, active: true }
			let binding: T
			try {
				binding = await invocationOwner.run(owner, () => withGitReadController(() => fn(context)))
			} finally {
				owner.active = false
			}
			if (store.identity.filePath !== context.storeIdentity)
				throw new OwnershipError(
					'store-identity-changed',
					'Selected workflow store identity changed during an effect-driving invocation; restart and explicitly select the intended store.',
				)
			return binding
		}, initialize)
	} catch (error) {
		if (error instanceof OrmLockError && error.reason === 'busy')
			throw new OwnershipError(
				'runner-busy',
				`Another Trowel invocation owns this workflow store. Inspect its owner/status; no second effect runner was started. ${error.message}`,
			)
		throw error
	}
}

export async function holdUnacknowledgedClaims(
	store: WorkflowStore,
	currentInvocationId?: string,
): Promise<ResourceRecord[]> {
	const resources = await store.readResourceStates(['active', 'reserved'])
	const held: ResourceRecord[] = []
	for (const resource of resources) {
		if (resource.state !== 'active' && resource.state !== 'reserved') continue
		const rawClaim = resource.metadata.claim
		const validClaim = typeof rawClaim === 'object' && rawClaim !== null && !Array.isArray(rawClaim)
		const claim = validClaim ? (rawClaim as WriterClaim) : null
		if (currentInvocationId !== undefined && claim?.invocationId === currentInvocationId) continue
		if (resource.metadata.cessationEvidence !== undefined) {
			try {
				await readNeverLaunchedCessation(store, resource)
				continue
			} catch {
				/* Invalid/mismatched cessation never authorizes a stop. */
			}
		}
		if (
			claim?.phase === 'stopped' &&
			claim.originalExitObserved &&
			claim.stdoutClosed &&
			claim.stderrClosed &&
			claim.stopReceiptId !== null
		)
			continue
		const operation = await store.read(operationSchema, resource.operationId)
		if (!operation || operation.changeId !== resource.changeId)
			throw new OwnershipError(
				'invalid-claim',
				`Cannot reconcile resource '${resource.id}' without its matching Operation.`,
			)
		const rawProjection = claim
			? {
					resourceId: claim.resourceId,
					executionId: claim.executionId,
					invocationId: claim.invocationId,
					revisionId: claim.revisionId,
					attemptId: claim.attemptId,
					workspacePath: claim.workspacePath,
					destinationKey: claim.destinationKey,
				}
			: null
		const claimProjection = rawProjection ? writerClaimCheckpointValidator(rawProjection) : null
		const validProjection =
			claimProjection instanceof PipeError || claimProjection === null ? null : claimProjection
		const checkpointId = randomUUID()
		const checkpointPayload = {
			resourceId: validProjection?.resourceId ?? resource.id,
			executionId: validProjection?.executionId ?? resource.executionId ?? null,
			invocationId: validProjection?.invocationId ?? resource.ownerInvocationId ?? null,
			revisionId: validProjection?.revisionId ?? null,
			attemptId: validProjection?.attemptId ?? null,
			workspacePath: validProjection?.workspacePath ?? resource.path,
			destinationKey: validProjection?.destinationKey ?? resource.metadata.destinationKey ?? null,
		}
		const receipt: ReceiptRecord = {
			id: checkpointId,
			changeId: resource.changeId,
			operationId: resource.operationId,
			kind: 'execution-writer-unknown',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				...checkpointPayload,
				reason: validClaim
					? 'original writer exit and stream-close receipt unavailable'
					: 'persisted writer claim is missing or malformed',
				previousClaim: rawClaim ?? null,
			},
			createdAt: new Date().toISOString(),
		}
		const nextClaim = claim ? { ...claim, phase: 'unknown' as const, checkpointId } : rawClaim
		const next: ResourceRecord = {
			...resource,
			state: 'held',
			metadata: { ...resource.metadata, claim: nextClaim },
			updatedAt: new Date().toISOString(),
		}
		held.push(
			await store.appendReceiptAndTransition(
				resourceSchema,
				resource.id,
				{ state: resource.state, ownerInvocationId: resource.ownerInvocationId, metadata: resource.metadata },
				receipt,
				() => next,
			),
		)
	}
	return held
}

export async function confirmWriterStopped(args: {
	store: WorkflowStore
	resourceId: string
	executionId: string
	checkpointId: string
	confirmedBy: string
	evidence: string
}): Promise<ResourceRecord> {
	return args.store.withSession(async () => {
		const resource = await args.store.read(resourceSchema, args.resourceId)
		if (!resource) throw new OwnershipError('invalid-claim', `Resource '${args.resourceId}' was not found.`)
		const rawClaim = resource.metadata.claim
		if (typeof rawClaim !== 'object' || rawClaim === null || Array.isArray(rawClaim))
			throw new OwnershipError('invalid-claim', `Resource '${resource.id}' has no writer claim.`)
		const claim = rawClaim as WriterClaim
		if (
			resource.state !== 'held' ||
			claim.phase !== 'unknown' ||
			claim.resourceId !== resource.id ||
			claim.operationId !== resource.operationId ||
			claim.executionId !== args.executionId ||
			claim.checkpointId !== args.checkpointId
		)
			throw new OwnershipError(
				'invalid-claim',
				`Resource '${resource.id}' is not the exact held unknown execution/checkpoint binding.`,
				[claim],
			)
		const operation = await args.store.read(operationSchema, resource.operationId)
		if (!operation || operation.changeId !== resource.changeId || operation.revisionId !== claim.revisionId)
			throw new OwnershipError(
				'invalid-claim',
				`Resource '${resource.id}' has no matching current operation/revision.`,
			)
		const validation = humanConfirmationPayloadValidator({
			resourceId: resource.id,
			executionId: args.executionId,
			checkpointId: args.checkpointId,
			invocationId: claim.invocationId,
			revisionId: claim.revisionId,
			attemptId: claim.attemptId,
			workspacePath: claim.workspacePath,
			destinationKey: claim.destinationKey,
			confirmedBy: args.confirmedBy,
			evidence: args.evidence,
		})
		if (validation instanceof PipeError)
			throw new OwnershipError(
				'invalid-claim',
				`Stopped-writer confirmation is incomplete: ${validation.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
				[claim],
			)
		if (claim.workspacePath !== resource.path || claim.destinationKey !== resource.metadata.destinationKey)
			throw new OwnershipError(
				'invalid-claim',
				`Resource '${resource.id}' workspace/destination changed after the writer checkpoint.`,
				[claim],
			)
		const execution = await args.store.read(executionSchema, args.executionId)
		if (
			execution &&
			(execution.changeId !== resource.changeId ||
				execution.operationId !== operation.id ||
				execution.revisionId !== claim.revisionId ||
				execution.metadata.resourceId !== resource.id ||
				execution.metadata.invocationId !== claim.invocationId ||
				execution.metadata.attemptId !== claim.attemptId)
		)
			throw new OwnershipError(
				'invalid-claim',
				`Persisted execution '${args.executionId}' no longer matches this exact resource claim.`,
				[claim],
			)
		const attempt = await args.store.read(attemptSchema, claim.attemptId)
		if (
			!attempt ||
			attempt.changeId !== resource.changeId ||
			attempt.operationId !== operation.id ||
			(execution
				? attempt.ordinal !== execution.attempt
				: BigInt(operation.attemptCount) < BigInt(attempt.ordinal))
		)
			throw new OwnershipError('invalid-claim', `Resource '${resource.id}' has no matching consumed attempt.`, [
				claim,
			])
		const history = await args.store.readHistory(receiptSchema)
		const checkpoint = history.find((candidate) => candidate.id === args.checkpointId) ?? null
		const checkpointPayload = checkpoint ? unknownCheckpointPayloadValidator(checkpoint.payload) : null
		const previousClaim =
			checkpointPayload instanceof PipeError || checkpointPayload === null
				? undefined
				: checkpointPayload.previousClaim
		if (
			!checkpoint ||
			checkpoint.kind !== 'execution-writer-unknown' ||
			checkpoint.changeId !== resource.changeId ||
			checkpoint.operationId !== operation.id ||
			checkpoint.sourceId !== operation.expectedSource ||
			checkpoint.baseId !== operation.expectedBase ||
			checkpointPayload instanceof PipeError ||
			checkpointPayload === null ||
			checkpointPayload.resourceId !== resource.id ||
			checkpointPayload.executionId !== args.executionId ||
			checkpointPayload.invocationId !== claim.invocationId ||
			checkpointPayload.revisionId !== claim.revisionId ||
			checkpointPayload.attemptId !== claim.attemptId ||
			checkpointPayload.workspacePath !== claim.workspacePath ||
			checkpointPayload.destinationKey !== claim.destinationKey ||
			(previousClaim !== undefined &&
				(previousClaim.resourceId !== resource.id ||
					previousClaim.executionId !== args.executionId ||
					previousClaim.invocationId !== claim.invocationId ||
					previousClaim.revisionId !== claim.revisionId ||
					previousClaim.attemptId !== claim.attemptId ||
					previousClaim.workspacePath !== claim.workspacePath ||
					previousClaim.destinationKey !== claim.destinationKey))
		)
			throw new OwnershipError(
				'invalid-claim',
				`Checkpoint '${args.checkpointId}' is not the persisted unknown-writer checkpoint for this exact resource/execution.`,
				[claim],
			)
		const receipt: ReceiptRecord = {
			id: randomUUID(),
			changeId: resource.changeId,
			operationId: operation.id,
			kind: 'human-stopped-writer-confirmed',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				resourceId: resource.id,
				executionId: args.executionId,
				checkpointId: args.checkpointId,
				invocationId: claim.invocationId,
				revisionId: claim.revisionId,
				attemptId: claim.attemptId,
				workspacePath: claim.workspacePath,
				destinationKey: claim.destinationKey,
				confirmedBy: args.confirmedBy,
				evidence: args.evidence,
			},
			createdAt: new Date().toISOString(),
		}
		const nextClaim: WriterClaim = {
			...claim,
			phase: 'stopped',
			stopReceiptId: receipt.id,
			humanStoppedConfirmed: true,
			humanConfirmationReceiptId: receipt.id,
		}
		const next: ResourceRecord = {
			...resource,
			state: 'held',
			metadata: { ...resource.metadata, claim: nextClaim },
			updatedAt: new Date().toISOString(),
		}
		return args.store.appendReceiptAndTransition(
			resourceSchema,
			resource.id,
			{ state: 'held', ownerInvocationId: resource.ownerInvocationId, metadata: resource.metadata },
			receipt,
			() => next,
		)
	})
}
