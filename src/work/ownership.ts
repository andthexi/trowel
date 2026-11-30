import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, open, realpath } from 'node:fs/promises'
import path from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import { OrmLockError } from 'equipped/orm'
import { PipeError, v } from 'valleyed'

import { parseInputApplicationSnapshot } from './worktrees.ts'
import { attemptSchema, candidateSchema, changeSchema, executionSchema, gateSchema, grillSchema, laneSchema, operationSchema, receiptSchema, resourceSchema, revisionSchema, validateStoredRecord, type AttemptRecord, type CandidateRecord, type ChangeRecord, type ExecutionRecord, type OperationRecord, type ReceiptRecord, type ResourceRecord, type RevisionRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'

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
type GateProducerBinding = {
	kind: 's3-producer'; candidate: CandidateRecord; operation: OperationRecord; change: ChangeRecord; revision: RevisionRecord;
	attempt: AttemptRecord; resource: ResourceRecord | null; execution: ExecutionRecord | null;
	inputs: import('./worktrees.ts').InputApplicationSnapshot; inputObservations: import('./worktrees.ts').AppliedInputObservation[];
	inputObservationKey: string; workspaceBinding: import('./execution.ts').ExecutionWorkspaceBinding;
	transport: import('../utils/git-ops.ts').SourceTransportExemption | null;
	chain?: Pick<import('./execution-transports.ts').ProducerTransportChain, 'key' | 'transports'>;
	startedSourceSha: string; candidateReceiptId: string | null; terminalReceiptId: string | null;
}
/** Original Gate hash preimage; preserve field order and optional-chain bytes. */
export function gateProducerProjection(binding: GateProducerBinding) {
	return { kind: binding.kind, candidate: binding.candidate, operation: binding.operation,
		change: binding.change, revision: binding.revision, attempt: binding.attempt, resource: binding.resource,
		execution: binding.execution, inputs: binding.inputs, inputObservations: binding.inputObservations,
		inputObservationKey: binding.inputObservationKey, workspaceBinding: binding.workspaceBinding,
		transport: binding.transport, ...(binding.chain ? { transportChainKey: binding.chain.key, transports: binding.chain.transports } : {}), startedSourceSha: binding.startedSourceSha,
		candidateReceiptId: binding.candidateReceiptId, terminalReceiptId: binding.terminalReceiptId }
}
/** Unique immutable reservation supplies the preimage, never caller history or
 * today's mutable values. Command/output/stopped proof stays distinct.
 */
export async function readHistoricalGateProducer(store: WorkflowStore, gateId: string) {
	return store.withSession(() => readHistoricalGateProducerInSession(store, gateId))
}
const readGateProducerEnvelope = v.compile(v.object({ schema: v.in(['trowel.gate-producer-snapshot.v1'] as const), projection: v.record(v.string(), v.any()) }))
async function readHistoricalGateProducerInSession(store: WorkflowStore, gateId: string) {
	const require = (ok: boolean, message: string): void => { if (!ok) throw new Error(`Historical Gate producer rejected: ${message}`) }
	const gate = await store.read(gateSchema, gateId)
	require(gate !== null, 'Gate missing')
	const [receipts, executions, resources] = await Promise.all([store.readHistory(receiptSchema), store.readHistory(executionSchema), store.list(resourceSchema)])
	const ge = executions.filter((e) => e.metadata.gateId === gateId), gr = resources.filter((r) => r.kind === 'verification-gate' && r.metadata.gateId === gateId)
	require(ge.length === 1 && gr.length === 1, 'Gate Execution/Resource missing or competing')
	const execution = ge[0]!, resource = gr[0]!
	const rows = receipts.filter((r) => r.kind === 'verification-gate-resource-reserved'
		&& (r.payload.gateId === gateId || r.payload.executionId === execution.id || r.payload.resourceId === resource.id))
	require(rows.length === 1, 'reservation missing or competing')
	const reservation = rows[0]!, r = reservation.payload
	if (r.producerAdmissionSnapshot === undefined) throw new Error('historical-producer-projection-unavailable: immutable complete Gate preimage absent; preserve history without migration.')
	const raw = readGateProducerEnvelope(r.producerAdmissionSnapshot)
	if (raw instanceof PipeError) throw new Error('Historical Gate producer rejected: snapshot version/shape invalid')
	const p = raw.projection
	const candidate = validateStoredRecord(candidateSchema, p.candidate), operation = validateStoredRecord(operationSchema, p.operation)
	const change = validateStoredRecord(changeSchema, p.change), revision = validateStoredRecord(revisionSchema, p.revision)
	const attempt = validateStoredRecord(attemptSchema, p.attempt), producerResource = validateStoredRecord(resourceSchema, p.resource)
	const producerExecution = validateStoredRecord(executionSchema, p.execution), inputs = parseInputApplicationSnapshot(p.inputs)
	const { appliedInputObservationsPipe, readProducerTransportChain, producerTransportExemptions } = await import('./execution-transports.ts')
	const observations = v.compile(appliedInputObservationsPipe)(p.inputObservations)
	const binding = readGateWorkspaceBinding(p.workspaceBinding)
	if (binding instanceof PipeError || observations instanceof PipeError || !inputs) throw new Error('Historical Gate producer rejected: input/workspace scalars invalid')
	const digest = (value: unknown): string => createHash('sha256').update(JSON.stringify(value)).digest('hex')
	const { isCurrentOperationRevision } = await import('./revisions.ts')
	require(p.kind === 's3-producer' && candidate.id === gate!.candidateId && candidate.changeId === gate!.changeId && candidate.operationId === operation.id
		&& operation.changeId === change.id && operation.revisionId === revision.id && candidate.revisionId === revision.id && revision.changeId === change.id
		&& await isCurrentOperationRevision(store, operation, change.activeRevisionId) && change.closedAt === null && operation.desiredControl === 'running'
		&& operation.expectedBase === candidate.baseSha && attempt.operationId === operation.id && attempt.changeId === change.id
		&& BigInt(attempt.ordinal) <= BigInt(operation.attemptCount) && binding.projectRoot === store.identity.projectRoot
		&& binding.projectId === store.identity.projectId && binding.storeFilePath === store.identity.filePath,
		'captured owner/revision/source/base/control/store domains differ')
	require(isDeepStrictEqual(await store.read(candidateSchema, candidate.id), candidate)
		&& isDeepStrictEqual(await store.read(revisionSchema, revision.id), revision)
		&& isDeepStrictEqual(await store.read(attemptSchema, attempt.id), attempt)
		&& isDeepStrictEqual(await store.read(executionSchema, producerExecution.id), producerExecution), 'captured immutable producer differs')
	const currentOperation = await store.read(operationSchema, operation.id)
	require(currentOperation !== null && currentOperation.changeId === operation.changeId && currentOperation.revisionId === operation.revisionId
		&& currentOperation.expectedVersion === operation.expectedVersion && currentOperation.expectedSource === operation.expectedSource
		&& currentOperation.expectedBase === operation.expectedBase && currentOperation.sourceRef === operation.sourceRef, 'current Operation identity domains differ')
	require(await realpath(binding.projectRoot) === binding.projectRoot && await realpath(binding.workspacePath) === binding.workspacePath,
		'physical Repo/workspace changed')
	const worktrees = await createRepoGit(binding.projectRoot).worktreeList()
	require(worktrees.some((w) => w.path === binding.workspacePath && w.branch === binding.branch)
		&& operation.sourceRef === `refs/heads/${binding.branch}`, 'registered Repo branch/workspace differs')
	const chain = await readProducerTransportChain({ store, candidate, operation, workspaceBinding: binding, currentInputs: 'safe' })
	const producer = chain.nodes.at(-1)!
	require(isDeepStrictEqual(producer.resource, producerResource) && isDeepStrictEqual(producer.execution, producerExecution)
		&& isDeepStrictEqual(producer.attempt, attempt) && isDeepStrictEqual(producer.inputs, inputs)
		&& isDeepStrictEqual(producer.inputObservations, observations) && producer.inputObservationKey === p.inputObservationKey
		&& producer.startedSourceSha === p.startedSourceSha && producer.candidateReceipt.id === p.candidateReceiptId
		&& producer.terminalReceipt.id === p.terminalReceiptId && isDeepStrictEqual(p.transport, producerTransportExemptions([producer.transport])[0]),
		'captured producer/input/receipt/physical transport joins differ')
	const actualInputs = execution.contextSnapshot.actualInputs
	require(typeof actualInputs === 'object' && actualInputs !== null && !Array.isArray(actualInputs), 'Gate captured inputs missing')
	const i = actualInputs as Record<string, unknown>
	require(i.candidateId === candidate.id && i.candidateSha === candidate.sourceSha && i.baseSha === candidate.baseSha
		&& i.revisionId === revision.id && i.attemptId === attempt.id && i.attemptOrdinal === attempt.ordinal
		&& isDeepStrictEqual(i.workspaceBinding, binding) && i.inputApplicationKey === inputs.snapshotKey
		&& i.inputApplicationReceiptId === producer.appliedReceipt.id && i.inputApplicationExecutionId === producer.appliedReceipt.payload.executionId
		&& isDeepStrictEqual(i.inputInventory, inputs.configuredSelection) && isDeepStrictEqual(i.inputObservations, observations)
		&& i.inputObservationKey === p.inputObservationKey && i.startedSourceSha === p.startedSourceSha
		&& i.producerCandidateReceiptId === p.candidateReceiptId && i.producerTerminalReceiptId === p.terminalReceiptId
		&& isDeepStrictEqual(i.transport, p.transport), 'Gate captured input projection differs from full preimage')
	const hasChain = Object.hasOwn(p, 'transportChainKey') || Object.hasOwn(p, 'transports')
	require(hasChain ? p.transportChainKey === chain.key && isDeepStrictEqual(p.transports, chain.transports)
		&& i.transportChainKey === p.transportChainKey && isDeepStrictEqual(i.transports, p.transports)
		: producer.entryReceipt === null && producer.priorTransports.length === 0 && i.transportChainKey === undefined && i.transports === undefined, 'captured canonical chain differs')
	// Preserve raw validated nested serialization, not pipe-normalized objects.
	const exact = p as unknown as ReturnType<typeof gateProducerProjection>
	const projection = gateProducerProjection({ ...exact,
		...(hasChain ? { chain: { key: exact.transportChainKey!, transports: exact.transports! } } : {}) })
	require(isDeepStrictEqual(p, projection) && digest(projection) === r.producerAdmissionKey
		&& r.producerAdmissionKey === execution.metadata.producerAdmissionKey && r.producerAdmissionKey === resource.metadata.producerAdmissionKey, 'exact historical projection/key differs')
	require(reservation.changeId === change.id && reservation.operationId === operation.id && reservation.sourceId === operation.expectedSource
		&& reservation.baseId === operation.expectedBase && r.gateId === gateId && r.executionId === execution.id && r.resourceId === resource.id
		&& r.candidateId === candidate.id && r.attemptId === attempt.id && r.revisionId === revision.id && r.producerResourceId === producerResource.id
		&& execution.changeId === change.id && execution.operationId === operation.id && execution.revisionId === revision.id && execution.attempt === attempt.ordinal
		&& resource.changeId === change.id && resource.operationId === operation.id && resource.path === binding.workspacePath && resource.branch === binding.branch
		&& r.destinationKey === producerResource.metadata.destinationKey && r.destinationKey === resource.metadata.destinationKey
		&& r.invocationId === execution.metadata.invocationId && r.storeIdentity === binding.storeFilePath && r.workspacePath === binding.workspacePath, 'reservation immutable owner differs')
	return { reservation, projection, producer, chain, key: digest(projection) }
}
export type OwnershipErrorCode = 'runner-busy' | 'claim-conflict' | 'unknown-writer' | 'store-identity-changed' | 'invalid-claim'

const nonBlankString = v.string().pipe(v.custom((value) => value.trim().length > 0, 'must not be blank'))
const readGateWorkspaceBinding = v.compile(v.object({ projectRoot: nonBlankString, projectId: nonBlankString, storeFilePath: nonBlankString, workspacePath: nonBlankString, branch: nonBlankString }))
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
const unknownCheckpointPayloadValidator = v.compile(v.object({
	resourceId: nonBlankString,
	executionId: nonBlankString,
	invocationId: nonBlankString,
	revisionId: nonBlankString,
	attemptId: nonBlankString,
	workspacePath: nonBlankString,
	destinationKey: nonBlankString,
	previousClaim: v.optional(writerClaimCheckpointPipe),
}), { allErrors: true })

export function isExactUnknownWriterCheckpoint(
	receipt: ReceiptRecord | null,
	expected: { resourceId: string; executionId: string; checkpointId: string; changeId: string; operationId: string; sourceId: string | null; baseId: string | null; revisionId: string; invocationId: string; attemptId: string; workspacePath: string; destinationKey: string },
): boolean {
	if (!receipt || receipt.id !== expected.checkpointId || receipt.kind !== 'execution-writer-unknown' || receipt.changeId !== expected.changeId || receipt.operationId !== expected.operationId || receipt.sourceId !== expected.sourceId || receipt.baseId !== expected.baseId) return false
	const payload = unknownCheckpointPayloadValidator(receipt.payload)
	if (payload instanceof PipeError || payload.resourceId !== expected.resourceId || payload.executionId !== expected.executionId || payload.invocationId !== expected.invocationId || payload.revisionId !== expected.revisionId || payload.attemptId !== expected.attemptId || payload.workspacePath !== expected.workspacePath || payload.destinationKey !== expected.destinationKey) return false
	const previousClaim = payload.previousClaim
	return previousClaim === undefined || (previousClaim.resourceId === expected.resourceId && previousClaim.executionId === expected.executionId && previousClaim.invocationId === expected.invocationId && previousClaim.revisionId === expected.revisionId && previousClaim.attemptId === expected.attemptId && previousClaim.workspacePath === expected.workspacePath && previousClaim.destinationKey === expected.destinationKey)
}

export function isExactHumanConfirmationReceipt(
	receipt: ReceiptRecord | null,
	expected: { resourceId: string; executionId: string; checkpointId: string; changeId: string; operationId: string; sourceId: string | null; baseId: string | null; revisionId: string; invocationId: string; attemptId: string; workspacePath: string; destinationKey: string },
): boolean {
	if (!receipt || receipt.kind !== 'human-stopped-writer-confirmed' || receipt.changeId !== expected.changeId || receipt.operationId !== expected.operationId || receipt.sourceId !== expected.sourceId || receipt.baseId !== expected.baseId) return false
	const payload = humanConfirmationPayloadValidator(receipt.payload)
	return !(payload instanceof PipeError)
		&& payload.resourceId === expected.resourceId
		&& payload.executionId === expected.executionId
		&& payload.checkpointId === expected.checkpointId
		&& payload.invocationId === expected.invocationId
		&& payload.revisionId === expected.revisionId
		&& payload.attemptId === expected.attemptId
		&& payload.workspacePath === expected.workspacePath
		&& payload.destinationKey === expected.destinationKey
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

export function newWriterClaim(args: Omit<WriterClaim, 'phase' | 'originalExitObserved' | 'stdoutClosed' | 'stderrClosed' | 'stopReceiptId' | 'humanStoppedConfirmed' | 'checkpointId' | 'humanConfirmationReceiptId'>): WriterClaim {
	return { ...args, phase: 'reserved', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null }
}

export function assertNoConflictingClaims(claims: WriterClaim[], candidate: WriterClaim): void {
	const conflicts = claims.filter((claim) => claim.phase !== 'stopped'
		&& (claim.workspacePath === candidate.workspacePath || claim.destinationKey === candidate.destinationKey))
	if (conflicts.length) throw new OwnershipError('claim-conflict', `Execution resource conflicts with active claim(s): ${conflicts.map((claim) => `${claim.operationId}/${claim.executionId ?? 'reserved'} at ${claim.workspacePath}`).join(', ')}.`, conflicts)
}

/** Opened identity and fresh final bytes are separate proof obligations.
 * The optional scheduling seam holds the original real operation before its
 * final native reads; it cannot replace bytes, identity, or digest checks.
 * No guarantee is made against a write after the final decision.
 */
export async function readPhysicalTransport<T>(args: { path: string; identity: { dev: number; ino: number }; sha256: string; label: string; initialIdentityError?: string; initialDigestError?: string; beforeFinalReadback?: () => Promise<void> }, validate: (bytes: Buffer) => T | Promise<T>): Promise<T> {
	const require = (ok: boolean, message: string): void => { if (!ok) throw new Error(`${args.label}: ${message}`) }
	const info = await lstat(args.path)
	require(path.resolve(args.path) === args.path && await realpath(args.path) === args.path && info.isFile() && !info.isSymbolicLink()
		&& info.dev === args.identity.dev && info.ino === args.identity.ino, args.initialIdentityError ?? 'physical path/dev/ino changed; physical identity/bytes changed')
	const handle = await open(args.path, constants.O_RDONLY | constants.O_NOFOLLOW)
	try {
		const assertIdentity = async () => {
			// Independent fresh observations at this exact boundary; settle every
			// native read before refusal and retain descriptor/path error precedence.
			const [openedResult, currentResult, resolvedResult] = await Promise.allSettled([
				handle.stat(), lstat(args.path), realpath(args.path),
			])
			if (openedResult.status === 'rejected') throw openedResult.reason
			if (currentResult.status === 'rejected') throw currentResult.reason
			const opened = openedResult.value, current = currentResult.value
			require(opened.isFile() && opened.dev === info.dev && opened.ino === info.ino && current.isFile() && !current.isSymbolicLink()
				&& current.dev === opened.dev && current.ino === opened.ino, 'identity changed during final readback')
			if (resolvedResult.status === 'rejected') throw resolvedResult.reason
			require(resolvedResult.value === args.path, 'identity changed during final readback')
		}
		await assertIdentity()
		const bytes = await handle.readFile()
		require(createHash('sha256').update(bytes).digest('hex') === args.sha256, args.initialDigestError ?? 'final bytes changed; physical identity/bytes changed')
		const result = await validate(bytes)
		await args.beforeFinalReadback?.()
		await assertIdentity()
		const digest = createHash('sha256'), chunk = Buffer.alloc(65536)
		let position = 0
		while (true) {
			const { bytesRead } = await handle.read(chunk, 0, chunk.length, position)
			if (!bytesRead) break
			digest.update(chunk.subarray(0, bytesRead)); position += bytesRead
		}
		await assertIdentity()
		require(digest.digest('hex') === args.sha256, 'final bytes changed during final readback; physical identity/bytes changed')
		return result
	} finally { await handle.close() }
}

const neverLaunchedEvidence = Object.freeze({ kind: 'never-launched', launchInvoked: false, childHandleObserved: false, childExitObserved: false, streamsCreated: false })
const initialIdentityPipe = v.object({ dev: v.number().pipe(v.int()).pipe(v.gte(0)), ino: v.number().pipe(v.int()).pipe(v.gte(0)) })
const initialHashPipe = v.string().pipe(v.custom((s) => /^[0-9a-f]{64}$/.test(s), 'must be SHA-256'))
const initialTransportPipe = v.object({ executionId: executionSchema.fields.id.pipe, path: nonBlankString,
	identity: initialIdentityPipe, initialSha256: initialHashPipe })
const initialTransportValidator = v.compile(initialTransportPipe)
const heldInitialTransportValidator = v.compile(v.object({ path: nonBlankString, identity: initialIdentityPipe, initialSha256: v.optional(initialHashPipe) }))
const pendingTransportEnvelopeValidator = v.compile(v.object({ schema: v.in(['trowel.execution-output.v1'] as const), executionId: executionSchema.fields.id.pipe,
	operationId: operationSchema.fields.id.pipe, revisionId: revisionSchema.fields.id.pipe, sourceId: v.nullable(v.string()), baseId: v.nullable(v.string()),
	instructions: v.string(), contextSnapshot: v.record(v.string(), v.any()), harness: v.record(v.string(), v.any()), verdict: v.null() }))
/** Authenticate only immutable initial pending output; never parse it as ready
 * output or take current file bytes as a historical digest. Null means authentic
 * refusal before creation, not a missing file declared in immutable evidence.
 */
export async function readNeverLaunchedTransport(args: { execution: ExecutionRecord; operation: OperationRecord; workspacePath: string; resourceTransport?: unknown; beforeFinalReadback?: () => Promise<void> }): Promise<import('./execution-transports.ts').CanonicalProducerTransport | null> {
	const { execution, operation } = args, m = execution.metadata
	cessationRequire(execution.outcome === 'never-launched' && isDeepStrictEqual(m.cessationEvidence, neverLaunchedEvidence)
		&& m.outputStatus === undefined && m.launchInvoked !== true && m.childHandleObserved !== true,
		'contradictory launch/output metadata')
	if (m.transport === undefined) {
		cessationRequire(args.resourceTransport === undefined || args.resourceTransport === null, 'Resource transport has no immutable initial evidence')
		return null
	}
	const raw = initialTransportValidator(m.transport)
	cessationRequire(!(raw instanceof PipeError), 'immutable initial transport malformed')
	if (args.resourceTransport !== undefined && args.resourceTransport !== null) {
		const held = heldInitialTransportValidator(args.resourceTransport)
		cessationRequire(!(held instanceof PipeError) && held.path === raw.path && isDeepStrictEqual(held.identity, raw.identity)
			&& (held.initialSha256 === undefined || held.initialSha256 === raw.initialSha256)
			&& (args.resourceTransport as Record<string, unknown>).finalSha256 === undefined, 'Resource/immutable initial transport conflict')
	}
	cessationRequire((m.transport as Record<string, unknown>).finalSha256 === undefined
		&& raw.executionId === execution.id && path.resolve(raw.path) === raw.path
		&& path.dirname(raw.path) === path.join(args.workspacePath, '.trowel', 'executions', execution.id)
		&& /^turn-out-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$/.test(path.basename(raw.path)), 'initial transport foreign path/Execution or final output')
	await readPhysicalTransport({ path: raw.path, identity: raw.identity, sha256: raw.initialSha256, label: 'Never-launched cessation rejected', initialIdentityError: 'initial transport physical identity/bytes changed', initialDigestError: 'initial transport physical identity/bytes changed', beforeFinalReadback: args.beforeFinalReadback }, (bytes) => {
		let envelope: unknown
		try { envelope = JSON.parse(bytes.toString('utf8')) } catch { throw new Error('Never-launched initial envelope malformed') }
		const output = pendingTransportEnvelopeValidator(envelope)
		cessationRequire(!(output instanceof PipeError) && output.executionId === execution.id && output.operationId === operation.id
			&& output.revisionId === execution.revisionId && output.sourceId === operation.expectedSource && output.baseId === operation.expectedBase
			&& output.instructions === execution.instructions && isDeepStrictEqual(output.contextSnapshot, execution.contextSnapshot)
			&& isDeepStrictEqual(output.harness, execution.harness), 'initial pending envelope differs from immutable Execution')
	})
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
	store: WorkflowStore; operation: OperationRecord; attempt: AttemptRecord; execution: ExecutionRecord; reservation: ReceiptRecord
}): Promise<{ terminal: ReceiptRecord; stopped: ReceiptRecord; entry: ReceiptRecord; applied: ReceiptRecord }> {
	const { store, operation, attempt, execution, reservation } = args
	const history = await store.readHistory(receiptSchema)
	cessationRequire(isDeepStrictEqual(await store.read(executionSchema, execution.id), execution)
		&& isDeepStrictEqual(await store.read(attemptSchema, attempt.id), attempt)
		&& isDeepStrictEqual(await store.read(receiptSchema, reservation.id), reservation), 'supplied immutable readback differs')
	const bound = (r: ReceiptRecord) => r.changeId === operation.changeId && r.operationId === operation.id
		&& r.sourceId === operation.expectedSource && r.baseId === operation.expectedBase
	const p = reservation.payload, m = execution.metadata
	cessationRequire(bound(reservation) && reservation.kind === 'execution-resource-reserved' && p.priorExecutionId === null
		&& p.executionId === execution.id && p.attemptId === attempt.id && p.resourceId === m.resourceId
		&& p.invocationId === m.invocationId && p.storeIdentity === store.identity.filePath && p.invocationStartedAt === execution.startedAt
		&& execution.changeId === operation.changeId && execution.operationId === operation.id && execution.revisionId === operation.revisionId
		&& execution.attempt === attempt.ordinal && attempt.operationId === operation.id && attempt.changeId === operation.changeId
		&& BigInt(attempt.ordinal) <= BigInt(operation.attemptCount) && execution.outcome === 'never-launched' && execution.stoppedAt !== null
		&& isDeepStrictEqual(m.cessationEvidence, neverLaunchedEvidence) && m.candidateId === undefined
		&& m.exitCode === undefined && m.signal === undefined && m.childPid === undefined
		&& m.originalExitObserved !== true && m.stdoutClosed !== true && m.stderrClosed !== true && m.launchInvoked !== true
		&& m.childHandleObserved !== true && m.childExitObserved !== true && m.streamsCreated !== true && m.outputStatus === undefined, 'foreign reservation/Execution/Attempt or child observation')
	const terminal = cessationOne(history.filter((r) => r.kind === 'execution-terminal'
		&& (r.payload.executionId === execution.id || r.payload.resourceId === p.resourceId && r.payload.invocationId === p.invocationId)), 'terminal')
	const t = terminal.payload
	cessationRequire(bound(terminal) && t.executionId === execution.id && t.resourceId === p.resourceId && t.invocationId === p.invocationId
		&& t.attemptId === attempt.id && t.revisionId === operation.revisionId && t.workspacePath === p.workspacePath && t.destinationKey === p.destinationKey
		&& t.ownerPid === m.ownerPid && t.ownerStartedAt === m.ownerStartedAt && m.ownerStartedAt === execution.startedAt
		&& typeof m.ownerPid === 'number' && Number.isSafeInteger(m.ownerPid) && m.ownerPid > 0
		&& t.outcome === 'never-launched' && t.stoppedAt === execution.stoppedAt && terminal.createdAt === execution.stoppedAt
		&& t.noChildLaunched === true && t.originalExitObserved === false && t.stdoutClosed === false && t.stderrClosed === false
		&& t.launchInvoked !== true && t.childHandleObserved !== true && t.childExitObserved !== true && t.streamsCreated !== true
		&& t.exitCode === undefined && t.signal === undefined && t.childPid === undefined
		&& t.candidateId === null && t.outputStatus === undefined && isDeepStrictEqual(t.cessationEvidence, neverLaunchedEvidence) && t.refusalReason === m.refusalReason,
		'terminal does not bind exact no-child cessation')
	const stopped = cessationOne(history.filter((r) => r.kind === 'execution-resource-stopped'
		&& (r.payload.executionId === execution.id || r.payload.stopReceiptId === terminal.id)), 'Resource stop')
	cessationRequire(bound(stopped) && stopped.createdAt === terminal.createdAt
		&& isDeepStrictEqual(stopped.payload, { resourceId: p.resourceId, executionId: execution.id, stopReceiptId: terminal.id, cessationEvidence: neverLaunchedEvidence }), 'Resource stop differs')
	cessationRequire(!history.some((r) => r.kind === 'execution-writer-unknown' && r.payload.executionId === execution.id)
		&& !history.some((r) => r.kind === 'candidate-admitted' && r.payload.executionId === execution.id)
		&& (await store.readOutputChunks(execution.id)).length === 0, 'competing unknown/Candidate or actual output')
	const consumed = cessationOne(history.filter((r) => r.kind === 'execution-attempt-consumed' && r.payload.attemptId === attempt.id), 'consumption')
	cessationRequire(bound(consumed) && isDeepStrictEqual(consumed.payload, { attemptId: attempt.id, ordinal: attempt.ordinal, priorExecutionId: null }), 'Attempt consumption differs')
	const entry = cessationOne(history.filter((r) => r.kind === 'execution-retained-candidate-bound' && r.payload.executionId === execution.id), 'retained entry')
	const e = entry.payload
	const candidate = typeof e.candidateId === 'string' ? await store.read(candidateSchema, e.candidateId) : null
	cessationRequire(bound(entry) && e.kind === 'retained-candidate' && e.resourceId === p.resourceId && e.invocationId === p.invocationId
		&& e.attemptId === attempt.id && e.episodeId === attempt.recoveryEpisodeId && attempt.recoveryEpisodeId !== null && attempt.reworkEpisodeId === null
		&& candidate !== null && candidate.operationId === operation.id && candidate.changeId === operation.changeId && candidate.revisionId === operation.revisionId
		&& candidate.sourceSha === e.retainedSourceSha && candidate.baseSha === operation.expectedBase, 'not an exact retained corrective refusal')
	const plan = cessationOne(history.filter((r) => r.kind === 'failure-attempt-planned'
		&& (r.id === e.planId || r.payload.planId === e.planId || r.payload.attemptId === attempt.id)), 'retained plan')
	cessationRequire(bound(plan) && plan.id === e.planId && plan.payload.planId === plan.id && plan.payload.attemptId === attempt.id
		&& plan.payload.ordinal === attempt.ordinal && plan.payload.budget === attempt.budget && plan.payload.grantId === attempt.grantId
		&& plan.payload.episodeId === attempt.recoveryEpisodeId && plan.payload.revisionId === operation.revisionId, 'retained plan/consumed Attempt differs')
	const applied = cessationOne(history.filter((r) => r.id === m.inputApplicationReceiptId), 'applied input')
	const input = parseInputApplicationSnapshot(applied.payload.snapshot)
	cessationRequire(bound(applied) && applied.kind === 'execution-inputs-applied' && input !== null
		&& applied.payload.executionId === execution.id && applied.payload.resourceId === p.resourceId && input.snapshotKey === m.inputApplicationKey
		&& applied.payload.snapshotKey === input.snapshotKey && input.workspacePath === p.workspacePath && input.changeId === operation.changeId
		&& isDeepStrictEqual(applied.payload.workspaceBinding, m.workspaceBinding) && input.branch === (m.workspaceBinding as { branch?: unknown } | undefined)?.branch
		&& applied.payload.retainedAppliedReceiptId === e.originalAppliedReceiptId && applied.payload.retainedCandidateId === e.candidateId
		&& applied.payload.creationReceiptId === e.creationReceiptId && applied.payload.retainedInputObservationKey === e.inputObservationKey, 'input/retained origin/workspace differs')
	const originalApplied = cessationOne(history.filter((r) => r.id === e.originalAppliedReceiptId), 'original applied input')
	cessationRequire(bound(originalApplied) && originalApplied.kind === 'execution-inputs-applied'
		&& isDeepStrictEqual(parseInputApplicationSnapshot(originalApplied.payload.snapshot), input)
		&& originalApplied.payload.creationReceiptId === applied.payload.creationReceiptId, 'retained snapshot differs from actual original input origin')
	const candidateReceipt = cessationOne(history.filter((r) => r.kind === 'candidate-admitted' && r.payload.candidateId === candidate!.id), 'retained Candidate admission')
	const producer = typeof e.producerExecutionId === 'string' ? await store.read(executionSchema, e.producerExecutionId) : null
	const producerTerminal = cessationOne(history.filter((r) => r.kind === 'execution-terminal' && r.payload.executionId === e.producerExecutionId), 'retained producer terminal')
	const producerStop = cessationOne(history.filter((r) => r.kind === 'execution-resource-stopped' && r.payload.executionId === e.producerExecutionId), 'retained producer stop')
	cessationRequire(producer !== null && bound(candidateReceipt) && bound(producerTerminal) && bound(producerStop)
		&& candidateReceipt.id === e.candidateReceiptId && candidateReceipt.payload.executionId === producer.id
		&& candidateReceipt.payload.resourceId === e.producerResourceId && candidateReceipt.payload.revisionId === operation.revisionId
		&& candidateReceipt.payload.candidateSourceKey === e.retainedSourceKey && producerTerminal.id === e.producerTerminalReceiptId
		&& producerTerminal.payload.resourceId === e.producerResourceId && producerTerminal.payload.candidateId === candidate!.id
		&& producerTerminal.payload.candidateSourceKey === e.retainedSourceKey && producerTerminal.payload.stdoutClosed === true && producerTerminal.payload.stderrClosed === true
		&& producer.outcome === 'completed:ready' && producer.operationId === operation.id && producer.changeId === operation.changeId && producer.revisionId === operation.revisionId
		&& producer.metadata.candidateId === candidate!.id && producer.metadata.inputApplicationReceiptId === originalApplied.id
		&& producerStop.payload.resourceId === e.producerResourceId && producerStop.payload.stopReceiptId === producerTerminal.id, 'retained original producer/input chain differs')
	await readNeverLaunchedTransport({ execution, operation, workspacePath: String(p.workspacePath) })
	return { terminal, stopped, entry, applied }
}

/** Fresh store-backed current Resource readback; capability carries no authority
 * for another claim or a later launch. It never releases or refunds anything.
 */
export async function readNeverLaunchedCessation(store: WorkflowStore, resource: ResourceRecord): Promise<AdmittedCessation> {
	return (await readNeverLaunchedCessationProof(store, resource)).cessation
}

/** One fresh admitted session supplies cessation and its independently joined
 * immutable producer/input/transport facts; no cross-call cache or new authority. */
export async function readNeverLaunchedCessationProof(store: WorkflowStore, resource: ResourceRecord) {
	return store.withSession(async () => {
		const current = await store.read(resourceSchema, resource.id)
		const claim = current ? readWriterClaim(current) : null
		cessationRequire(current !== null && isDeepStrictEqual(current, resource) && claim !== null && claim.executionId !== null
			&& current.state === 'held' && current.executionId === claim.executionId && claim.phase === 'stopped'
			&& claim.originalExitObserved === false && claim.stdoutClosed === false && claim.stderrClosed === false
			&& claim.humanStoppedConfirmed !== true && claim.humanConfirmationReceiptId === undefined
			&& current.ownerInvocationId === claim.invocationId && claim.workspacePath === current.path && claim.destinationKey === current.metadata.destinationKey
			&& current.metadata.launchInvoked !== true && current.metadata.childHandleObserved !== true && current.metadata.childExitObserved !== true
			&& current.metadata.streamsCreated !== true && current.metadata.originalExitObserved !== true && current.metadata.stdoutClosed !== true && current.metadata.stderrClosed !== true
			&& current.metadata.outputStatus === undefined && isDeepStrictEqual(current.metadata.cessationEvidence, neverLaunchedEvidence), 'current held claim differs')
		const [operation, attempt, execution, history] = await Promise.all([store.read(operationSchema, current.operationId),
			store.read(attemptSchema, claim.attemptId), store.read(executionSchema, claim.executionId), store.readHistory(receiptSchema)])
		cessationRequire(operation !== null && attempt !== null && execution !== null && operation.changeId === current.changeId
			&& operation.revisionId === claim.revisionId && execution.metadata.invocationId === claim.invocationId
			&& execution.metadata.resourceId === current.id && execution.metadata.attemptId === claim.attemptId, 'current owner/Execution/Attempt missing')
		const change = await store.read(changeSchema, operation.changeId)
		cessationRequire(change !== null && change.activeRevisionId === operation.revisionId, 'current Change revision differs')
		const reservation = cessationOne(history.filter((r) => (r.kind === 'execution-resource-reserved' || r.kind === 'execution-resource-continuation-reserved')
			&& r.payload.executionId === execution.id), 'reservation')
		const proof = await readNeverLaunchedHistory({ store, operation, attempt, execution, reservation })
		// Independently rejoin the retained source producer; a receipt label alone
		// is not sufficient authority even when its no-child flags agree.
		const { readProducerTransportChain } = await import('./execution-transports.ts')
		const candidate = await store.read(candidateSchema, String(proof.entry.payload.candidateId))
		cessationRequire(candidate !== null, 'retained source Candidate missing')
		const binding = readGateWorkspaceBinding(current.metadata.workspaceBinding)
		cessationRequire(!(binding instanceof PipeError) && binding.projectRoot === store.identity.projectRoot && binding.projectId === store.identity.projectId
			&& binding.storeFilePath === store.identity.filePath && binding.workspacePath === current.path && binding.branch === current.branch, 'foreign Repo workspace binding')
		const { resolveActualExecutionWorkspaceBinding } = await import('./execution.ts')
		const physicalBinding = await resolveActualExecutionWorkspaceBinding({ store, workspacePath: current.path, sourceRef: operation.sourceRef })
		cessationRequire(isDeepStrictEqual(binding, physicalBinding), 'current registered physical Repo binding differs')
		const chain = await readProducerTransportChain({ store, operation, candidate, workspaceBinding: binding, currentInputs: 'safe' })
		const producer = chain.nodes.at(-1)!
		cessationRequire(producer.execution.id === proof.entry.payload.producerExecutionId && producer.resource.id === proof.entry.payload.producerResourceId
			&& producer.candidateReceipt.id === proof.entry.payload.candidateReceiptId && producer.terminalReceipt.id === proof.entry.payload.producerTerminalReceiptId
			&& isDeepStrictEqual(chain.transports, proof.entry.payload.retainedTransports), 'retained source producer chain differs')
		cessationRequire(claim.ownerPid === execution.metadata.ownerPid && claim.ownerStartedAt === execution.metadata.ownerStartedAt
			&& claim.stopReceiptId === proof.terminal.id && claim.checkpointId === proof.terminal.id
			&& claim.ownerStartedAt === reservation.payload.invocationStartedAt && Number.isSafeInteger(claim.ownerPid) && claim.ownerPid > 0
			&& isDeepStrictEqual(current.metadata.workspaceBinding, execution.metadata.workspaceBinding)
			&& current.branch === (execution.metadata.workspaceBinding as { branch?: unknown } | undefined)?.branch
			&& current.metadata.inputApplicationReceiptId === proof.applied.id && current.metadata.inputApplicationExecutionId === execution.id
			&& current.metadata.inputApplicationKey === proof.applied.payload.snapshotKey, 'claim checkpoint/input/owner/workspace differs')
		const publication = await store.readReceiptPublicationHistory()
		const consumed = cessationOne(publication.filter((r) => r.kind === 'execution-attempt-consumed' && r.payload.attemptId === attempt.id), 'original publication consumption')
		const index = (r: ReceiptRecord) => publication.findIndex((row) => row.id === r.id)
		cessationRequire(index(consumed) < index(reservation) && index(reservation) < index(proof.terminal)
			&& index(proof.terminal) < index(proof.stopped), 'original consumption/reservation/cessation publication order differs')
		const capability = Object.freeze({}) as AdmittedCessation
		admittedCessations.set(capability, structuredClone(claim))
		const ownTransport = await readNeverLaunchedTransport({ execution, operation, workspacePath: current.path, resourceTransport: current.metadata.transport })
		return { cessation: capability, history: { reservations: [reservation], consumed, transports: ownTransport ? [ownTransport] : [], originExecutionId: execution.id }, chain }
	})
}

export function reconcileWriterClaims(claims: WriterClaim[], currentInvocationId: string, cessationProofs: ReadonlyMap<string, AdmittedCessation> = new Map()): { resumable: WriterClaim[]; held: WriterClaim[] } {
	const resumable: WriterClaim[] = []
	const held: WriterClaim[] = []
	for (const claim of claims) {
		if ((claim.phase === 'stopped' && claim.originalExitObserved && claim.stdoutClosed && claim.stderrClosed && claim.stopReceiptId !== null)
			|| (claim.phase === 'stopped' && claim.humanStoppedConfirmed === true && claim.stopReceiptId !== null && claim.humanConfirmationReceiptId !== undefined)
			|| admitsCessation(claim, cessationProofs.get(claim.resourceId))) resumable.push(claim)
		else if (claim.phase === 'stopped' || claim.invocationId !== currentInvocationId || claim.phase === 'unknown' || claim.phase === 'running' || claim.phase === 'stopping') held.push({ ...claim, phase: 'unknown' })
		else resumable.push(claim)
	}
	return { resumable, held }
}

export function assertStopAcknowledged(claim: WriterClaim, cessation?: AdmittedCessation): void {
	const processProof = claim.originalExitObserved && claim.stdoutClosed && claim.stderrClosed
	const humanProof = claim.humanStoppedConfirmed === true && claim.humanConfirmationReceiptId !== undefined
	if ((!processProof && !humanProof && !admitsCessation(claim, cessation)) || claim.stopReceiptId === null)
		throw new OwnershipError('unknown-writer', `Writer '${claim.executionId ?? claim.resourceId}' is not proven stopped; preserve and hold resource '${claim.workspacePath}'.`, [claim])
}

export async function withInvocationClaim<T>(store: WorkflowStore, fn: (context: InvocationContext) => Promise<T>, initialize = false): Promise<T> {
	const invocationId = randomUUID()
	try {
		return await store.withRunnerLock(async () => {
			const [grills, lanes] = await Promise.all([store.list(grillSchema), store.list(laneSchema)])
			if (grills.some((r) => r.snapshot.writerState === 'running' || r.snapshot.writerState === 'unknown')
				|| lanes.some((r) => r.metadata.writerState === 'running' || r.metadata.writerState === 'unknown'))
				throw new OwnershipError('unknown-writer', 'Prior interactive Grill/Lane writer cessation is unproven; same-store effects held without PID inference.')
			const context = { invocationId, storeIdentity: store.identity.filePath, startedAt: new Date().toISOString() }
			const binding = await withGitReadController(() => fn(context))
			if (store.identity.filePath !== context.storeIdentity) throw new OwnershipError('store-identity-changed', 'Selected workflow store identity changed during an effect-driving invocation; restart and explicitly select the intended store.')
			return binding
		}, initialize)
	} catch (error) {
		if (error instanceof OrmLockError && error.reason === 'busy') throw new OwnershipError('runner-busy', `Another Trowel invocation owns this workflow store. Inspect its owner/status; no second effect runner was started. ${error.message}`)
		throw error
	}
}

export async function holdUnacknowledgedClaims(store: WorkflowStore, currentInvocationId?: string): Promise<ResourceRecord[]> {
	const resources = await store.list(resourceSchema)
	const held: ResourceRecord[] = []
	for (const resource of resources) {
		if (resource.state !== 'active' && resource.state !== 'reserved') continue
		const rawClaim = resource.metadata.claim
		const validClaim = typeof rawClaim === 'object' && rawClaim !== null && !Array.isArray(rawClaim)
		const claim = validClaim ? rawClaim as WriterClaim : null
		if (currentInvocationId !== undefined && claim?.invocationId === currentInvocationId) continue
		if (resource.metadata.cessationEvidence !== undefined) {
			try { await readNeverLaunchedCessation(store, resource); continue }
			catch { /* Invalid/mismatched cessation never authorizes a stop. */ }
		}
		if (claim?.phase === 'stopped' && claim.originalExitObserved && claim.stdoutClosed && claim.stderrClosed && claim.stopReceiptId !== null) continue
		const operation = await store.read(operationSchema, resource.operationId)
		if (!operation || operation.changeId !== resource.changeId) throw new OwnershipError('invalid-claim', `Cannot reconcile resource '${resource.id}' without its matching Operation.`)
		const rawProjection = claim ? {
			resourceId: claim.resourceId,
			executionId: claim.executionId,
			invocationId: claim.invocationId,
			revisionId: claim.revisionId,
			attemptId: claim.attemptId,
			workspacePath: claim.workspacePath,
			destinationKey: claim.destinationKey,
		} : null
		const claimProjection = rawProjection ? writerClaimCheckpointValidator(rawProjection) : null
		const validProjection = claimProjection instanceof PipeError || claimProjection === null ? null : claimProjection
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
			payload: { ...checkpointPayload, reason: validClaim ? 'original writer exit and stream-close receipt unavailable' : 'persisted writer claim is missing or malformed', previousClaim: rawClaim ?? null },
			createdAt: new Date().toISOString(),
		}
		const nextClaim = claim ? { ...claim, phase: 'unknown' as const, checkpointId } : rawClaim
		const next: ResourceRecord = { ...resource, state: 'held', metadata: { ...resource.metadata, claim: nextClaim }, updatedAt: new Date().toISOString() }
		held.push(await store.appendReceiptAndTransition(resourceSchema, resource.id, { state: resource.state, ownerInvocationId: resource.ownerInvocationId, metadata: resource.metadata }, receipt, () => next))
	}
	return held
}

export async function confirmWriterStopped(args: { store: WorkflowStore; resourceId: string; executionId: string; checkpointId: string; confirmedBy: string; evidence: string }): Promise<ResourceRecord> {
	return args.store.withSession(async () => {
		const resource = await args.store.read(resourceSchema, args.resourceId)
		if (!resource) throw new OwnershipError('invalid-claim', `Resource '${args.resourceId}' was not found.`)
		const rawClaim = resource.metadata.claim
		if (typeof rawClaim !== 'object' || rawClaim === null || Array.isArray(rawClaim)) throw new OwnershipError('invalid-claim', `Resource '${resource.id}' has no writer claim.`)
		const claim = rawClaim as WriterClaim
		if (resource.state !== 'held' || claim.phase !== 'unknown' || claim.resourceId !== resource.id || claim.operationId !== resource.operationId || claim.executionId !== args.executionId || claim.checkpointId !== args.checkpointId)
			throw new OwnershipError('invalid-claim', `Resource '${resource.id}' is not the exact held unknown execution/checkpoint binding.`, [claim])
		const operation = await args.store.read(operationSchema, resource.operationId)
		if (!operation || operation.changeId !== resource.changeId || operation.revisionId !== claim.revisionId)
			throw new OwnershipError('invalid-claim', `Resource '${resource.id}' has no matching current operation/revision.`)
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
		if (validation instanceof PipeError) throw new OwnershipError('invalid-claim', `Stopped-writer confirmation is incomplete: ${validation.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`, [claim])
		if (claim.workspacePath !== resource.path || claim.destinationKey !== resource.metadata.destinationKey)
			throw new OwnershipError('invalid-claim', `Resource '${resource.id}' workspace/destination changed after the writer checkpoint.`, [claim])
		const execution = await args.store.read(executionSchema, args.executionId)
		if (execution && (execution.changeId !== resource.changeId || execution.operationId !== operation.id || execution.revisionId !== claim.revisionId || execution.metadata.resourceId !== resource.id || execution.metadata.invocationId !== claim.invocationId || execution.metadata.attemptId !== claim.attemptId))
			throw new OwnershipError('invalid-claim', `Persisted execution '${args.executionId}' no longer matches this exact resource claim.`, [claim])
		const attempt = await args.store.read(attemptSchema, claim.attemptId)
		if (!attempt || attempt.changeId !== resource.changeId || attempt.operationId !== operation.id || (execution ? attempt.ordinal !== execution.attempt : BigInt(operation.attemptCount) < BigInt(attempt.ordinal)))
			throw new OwnershipError('invalid-claim', `Resource '${resource.id}' has no matching consumed attempt.`, [claim])
		const history = await args.store.readHistory(receiptSchema)
		const checkpoint = history.find((candidate) => candidate.id === args.checkpointId) ?? null
		const checkpointPayload = checkpoint ? unknownCheckpointPayloadValidator(checkpoint.payload) : null
		const previousClaim = checkpointPayload instanceof PipeError || checkpointPayload === null ? undefined : checkpointPayload.previousClaim
		if (!checkpoint || checkpoint.kind !== 'execution-writer-unknown' || checkpoint.changeId !== resource.changeId || checkpoint.operationId !== operation.id || checkpoint.sourceId !== operation.expectedSource || checkpoint.baseId !== operation.expectedBase || checkpointPayload instanceof PipeError || checkpointPayload === null || checkpointPayload.resourceId !== resource.id || checkpointPayload.executionId !== args.executionId || checkpointPayload.invocationId !== claim.invocationId || checkpointPayload.revisionId !== claim.revisionId || checkpointPayload.attemptId !== claim.attemptId || checkpointPayload.workspacePath !== claim.workspacePath || checkpointPayload.destinationKey !== claim.destinationKey || (previousClaim !== undefined && (previousClaim.resourceId !== resource.id || previousClaim.executionId !== args.executionId || previousClaim.invocationId !== claim.invocationId || previousClaim.revisionId !== claim.revisionId || previousClaim.attemptId !== claim.attemptId || previousClaim.workspacePath !== claim.workspacePath || previousClaim.destinationKey !== claim.destinationKey)))
			throw new OwnershipError('invalid-claim', `Checkpoint '${args.checkpointId}' is not the persisted unknown-writer checkpoint for this exact resource/execution.`, [claim])
		const receipt: ReceiptRecord = {
			id: randomUUID(), changeId: resource.changeId, operationId: operation.id, kind: 'human-stopped-writer-confirmed',
			sourceId: operation.expectedSource, baseId: operation.expectedBase,
			payload: { resourceId: resource.id, executionId: args.executionId, checkpointId: args.checkpointId, invocationId: claim.invocationId, revisionId: claim.revisionId, attemptId: claim.attemptId, workspacePath: claim.workspacePath, destinationKey: claim.destinationKey, confirmedBy: args.confirmedBy, evidence: args.evidence },
			createdAt: new Date().toISOString(),
		}
		const nextClaim: WriterClaim = { ...claim, phase: 'stopped', stopReceiptId: receipt.id, humanStoppedConfirmed: true, humanConfirmationReceiptId: receipt.id }
		const next: ResourceRecord = { ...resource, state: 'held', metadata: { ...resource.metadata, claim: nextClaim }, updatedAt: new Date().toISOString() }
		return args.store.appendReceiptAndTransition(resourceSchema, resource.id, { state: 'held', ownerInvocationId: resource.ownerInvocationId, metadata: resource.metadata }, receipt, () => next)
	})
}

if (import.meta.vitest) {
	const { describe, test, expect, afterEach } = import.meta.vitest
	const { mkdtemp, mkdir, readFile, rm, access } = await import('node:fs/promises')
	const { spawn } = await import('node:child_process')
	const { createConnection } = await import('node:net')
	const { tmpdir } = await import('node:os')
	const path = await import('node:path')
	const { performance } = await import('node:perf_hooks')
	const { randomUUID } = await import('node:crypto')
	const { WorkflowStore } = await import('../storages/workflow-store.ts')
	const { attemptSchema, executionSchema, operationSchema, receiptSchema, resourceSchema, revisionSchema } = await import('../storages/models.ts')
	const { setupTestRepo } = await import('../test-utils/git-repo.ts')
	const { createRepoGit } = await import('../utils/git-ops.ts')
	const { exec } = await import('../utils/shell.ts')
	const { runOwnedExecution } = await import('./execution.ts')

	describe('execution writer ownership', () => {
		const roots: string[] = []
		const ownedFixtures: Array<{ close: () => Promise<void> }> = []
		const workers: Array<{
			child: ReturnType<typeof spawn>
			stdout: string
			stderr: string
			closed: Promise<{ code: number | null; signal: string | null }>
			waitFor: (text: string, timeoutMs?: number) => Promise<void>
		}> = []
		const childSource = `
			import { randomUUID } from 'node:crypto'
			import { writeFile } from 'node:fs/promises'
			import { WorkflowStore } from './src/storages/workflow-store.ts'
			import { operationSchema, receiptSchema } from './src/storages/models.ts'
			import { OwnershipError, withInvocationClaim } from './src/work/ownership.ts'
			const [filePath, projectRoot, operationId, changeId, markerPath, mode] = process.argv.slice(1)
			const store = await WorkflowStore.open({ filePath, projectRoot, projectId: 'invocation-lock-project' })
			let callbackCount = 0
			try {
				try {
					await withInvocationClaim(store, async (context) => {
						callbackCount += 1
						if (mode === 'hold') {
							const released = new Promise((resolve) => process.stdin.once('data', resolve))
						process.stdout.write('LOCKED\\n')
						await released
						process.stdin.pause()
					}
					await writeFile(markerPath, context.invocationId, 'utf8')
					const operation = await store.read(operationSchema, operationId)
					if (!operation) throw new Error('Invocation-lock operation disappeared')
					const receipt = {
						id: randomUUID(), changeId, operationId, kind: 'invocation-callback-effect',
						sourceId: operation.expectedSource, baseId: operation.expectedBase,
						payload: { callbackCount, invocationId: context.invocationId, storeIdentity: context.storeIdentity },
						createdAt: new Date().toISOString(),
					}
					await store.insertImmutable(receiptSchema, receipt)
					process.stdout.write('EFFECT ' + receipt.id + ' ' + callbackCount + '\\n')
				})
				} catch (error) {
					if (!(error instanceof OwnershipError) || error.code !== 'runner-busy') throw error
					process.stdout.write('BUSY\\n')
				}
				if (mode === 'contend-and-control') {
					if (callbackCount !== 0) throw new Error('Busy contender callback unexpectedly ran')
					const current = await store.read(operationSchema, operationId)
					if (!current) throw new Error('Control target operation disappeared')
					const controlReceipt = {
						id: randomUUID(), changeId, operationId, kind: 'operation-control-requested',
						sourceId: current.expectedSource, baseId: current.expectedBase,
						payload: { desiredControl: 'stopping' }, createdAt: new Date().toISOString(),
					}
					await store.appendReceiptAndTransition(operationSchema, operationId, { desiredControl: current.desiredControl }, controlReceipt, (operation) => ({ ...operation, desiredControl: 'stopping', updatedAt: new Date().toISOString() }))
					const readback = await store.read(operationSchema, operationId)
					const proof = await store.read(receiptSchema, controlReceipt.id)
					if (readback?.desiredControl !== 'stopping' || proof?.kind !== 'operation-control-requested') throw new Error('Durable control request did not read back')
					process.stdout.write('CONTROL_DONE ' + controlReceipt.id + '\\n')
				}
			} finally {
				await store.close()
			}
		`


		async function ownedFixture() {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-unknown-writer-'))
			roots.push(root)
			const repo = await setupTestRepo({ prefix: 'trowel-unknown-writer-repo-' })
			const storePath = path.join(root, 'workflow.json')
			const store = await WorkflowStore.open({ filePath: storePath, projectRoot: repo.root, projectId: 'unknown-writer-test', initialize: true })
			expect(store.identity.projectRoot).toBe(repo.root)
			const timestamp = new Date().toISOString()
			const changeId = '1'
			const revisionId = randomUUID()
			const operationId = randomUUID()
			const source = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD'])).stdout.trim()
			const operation = { id: operationId, changeId, revisionId, kind: 'implement', sliceIds: [], expectedVersion: '1', sourceRef: 'refs/heads/main', destinationRef: 'refs/heads/main', expectedSource: source, expectedBase: source, desiredControl: 'running' as const, status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
			await store.admitChange({ id: changeId, title: 'Unknown writer', body: 'fixture', targetBranch: 'main', changeBranch: 'main', createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} }, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'fixture' })
			await store.admitOperation(operation, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: source, baseId: source, payload: {}, createdAt: timestamp })
			const attempt = { id: randomUUID(), changeId, operationId, ordinal: '1', budget: '0', consumedAt: timestamp, recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
			const childHandles: Array<{ child: ReturnType<typeof spawn>; close: Promise<void> }> = []
			const writerScript = "process.stdout.write('writer alive\\n'); setInterval(()=>{},1000)"
			const args = {
				store, git: createRepoGit(repo.root), operation, attempt, workspacePath: repo.root, destinationKey: 'main',
				instructions: 'Use the fixture writer.', contextSnapshot: { fixture: true }, maxConcurrent: 1,
				commitCount: async () => 0,
				resolveSelection: async () => ({ harness: { name: 'owned-test', model: null }, instructions: 'Use the fixture writer.', contextSnapshot: {}, configIdentity: 'fixture', launch: async () => {
					const child = spawn(process.execPath, ['-e', writerScript], { cwd: repo.root, stdio: ['ignore', 'pipe', 'pipe'] })
					childHandles.push({ child, close: new Promise<void>((resolve) => child.once('close', resolve)) })
					return { child, waitForExit: new Promise<number>(() => {}) }
				} }),
			}
			const close = async () => {
				for (const ownedChild of childHandles) if (ownedChild.child.exitCode === null && ownedChild.child.signalCode === null) ownedChild.child.kill('SIGKILL')
				await Promise.all(childHandles.map((ownedChild) => ownedChild.close))
				await store.close()
				await repo.cleanup()
				await rm(root, { recursive: true, force: true })
			}
			ownedFixtures.push({ close })
			return { root, repo, store, storePath, operation, attempt, args, close, get launchCount() { return childHandles.length } }
		}

		async function fixture(fileName = 'workflow.db', projectRoot?: string) {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-invocation-lock-'))
			roots.push(root)
			const storePath = path.join(root, fileName)
			const identityRoot = projectRoot ?? root
			await mkdir(path.dirname(storePath), { recursive: true })
			const store = await WorkflowStore.open({ filePath: storePath, projectRoot: identityRoot, projectId: 'invocation-lock-project', initialize: true })
			const timestamp = new Date().toISOString()
			const revisionId = randomUUID()
			const operationId = randomUUID()
			await store.admitChange(
				{ id: '1', title: 'Invocation lock', body: 'fixture', targetBranch: 'main', changeBranch: 'topic', createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} },
				{ id: randomUUID(), changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp },
			)
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'test' })
			await store.admitOperation(
				{ id: operationId, changeId: '1', revisionId, kind: 'invocation-lock-test', sliceIds: [], expectedVersion: '1', sourceRef: 'refs/heads/topic', destinationRef: 'refs/heads/main', expectedSource: 'source-sha', expectedBase: 'base-sha', desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp },
				{ id: randomUUID(), changeId: '1', operationId, kind: 'operation-admitted', sourceId: 'source-sha', baseId: 'base-sha', payload: {}, createdAt: timestamp },
			)
			await store.close()
			return { root, storePath, operationId, changeId: '1' }
		}

		function startWorker(args: { root: string; storePath: string; operationId: string; changeId: string; markerPath: string; mode: string }) {
			const child = spawn(process.execPath, ['--input-type=module', '-e', childSource, args.storePath, args.root, args.operationId, args.changeId, args.markerPath, args.mode], {
				cwd: process.cwd(), env: { ...process.env, TMPDIR: args.root }, stdio: ['pipe', 'pipe', 'pipe'],
			})
			const worker = { child, stdout: '', stderr: '', closed: Promise.resolve({ code: null, signal: null }) as Promise<{ code: number | null; signal: string | null }>, waitFor: async (_text: string, _timeoutMs = 10_000): Promise<void> => {} }
			let notify: (() => void) | undefined
			child.stdout.setEncoding('utf8').on('data', (chunk: string) => { worker.stdout += chunk; notify?.(); notify = undefined })
			child.stderr.setEncoding('utf8').on('data', (chunk: string) => { worker.stderr += chunk })
			worker.closed = new Promise((resolve) => child.once('close', (code, signal) => resolve({ code, signal })))
			worker.waitFor = async (text, timeoutMs = 10_000) => {
				const deadline = performance.now() + timeoutMs
				while (!worker.stdout.includes(text)) {
					const remaining = deadline - performance.now()
					if (remaining <= 0) throw new Error(`Timed out waiting for fixture process output '${text}': ${worker.stdout}; ${worker.stderr}`)
					await Promise.race([
						new Promise<void>((resolve) => { notify = resolve }),
						new Promise<void>((resolve) => setTimeout(resolve, remaining)),
					])
				}
			}
			workers.push(worker)
			return worker
		}

		afterEach(async () => {
			for (const fixture of ownedFixtures.splice(0)) await fixture.close()
			for (const worker of workers.splice(0)) {
				if (worker.child.exitCode === null && worker.child.signalCode === null) worker.child.kill('SIGKILL')
				await Promise.race([worker.closed, new Promise((_, reject) => setTimeout(() => reject(new Error('Owned invocation-lock fixture process did not close')), 5_000))])
			}
			await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
		})

		test('a native cross-process claim excludes effects while separate reads/control work, then releases for one reacquisition', async () => {
			const fixtureData = await fixture()
			const ownerMarker = path.join(fixtureData.root, 'owner-launch.marker')
			const contenderMarker = path.join(fixtureData.root, 'contender-launch.marker')
			const owner = startWorker({ ...fixtureData, markerPath: ownerMarker, mode: 'hold' })
			await owner.waitFor('LOCKED\n')

			const contenderStarted = performance.now()
			const contender = startWorker({ ...fixtureData, markerPath: contenderMarker, mode: 'contend-and-control' })
			await contender.waitFor('CONTROL_DONE ', 10_000)
			const contenderExit = await Promise.race([contender.closed, new Promise<never>((_, reject) => setTimeout(() => reject(new Error('Busy contender did not exit promptly')), 10_000))])
			expect(contenderExit.code).toBe(0)
			expect(performance.now() - contenderStarted).toBeLessThan(10_000)
			expect(contender.stdout).toContain('BUSY\n')
			expect(contender.stdout).toContain('CONTROL_DONE ')
			expect(contender.stdout).not.toContain('EFFECT ')
			expect(contender.stderr).toBe('')
			expect(owner.child.exitCode).toBeNull()
			await expect(access(contenderMarker)).rejects.toMatchObject({ code: 'ENOENT' })

			const controlReceiptId = contender.stdout.match(/CONTROL_DONE ([0-9a-f-]+)/)?.[1]
			expect(controlReceiptId).toBeTruthy()
			const duringLock = await WorkflowStore.open({ filePath: fixtureData.storePath, projectRoot: fixtureData.root, projectId: 'invocation-lock-project' })
			expect(await duringLock.read(operationSchema, fixtureData.operationId)).toMatchObject({ desiredControl: 'stopping' })
			expect(await duringLock.read(receiptSchema, controlReceiptId!)).toMatchObject({ kind: 'operation-control-requested', operationId: fixtureData.operationId, payload: { desiredControl: 'stopping' } })
			expect((await duringLock.readHistory(receiptSchema)).filter((receipt) => receipt.kind === 'invocation-callback-effect')).toHaveLength(0)
			await duringLock.close()

			const alternate = await fixture('alternate/workflow.db', fixtureData.root)
			const alternateMarker = path.join(alternate.root, 'alternate-launch.marker')
			const independent = startWorker({ ...alternate, root: fixtureData.root, markerPath: alternateMarker, mode: 'independent' })
			const independentExit = await Promise.race([independent.closed, new Promise<never>((_, reject) => setTimeout(() => reject(new Error('Different store path was incorrectly fenced')), 10_000))])
			expect(independentExit.code).toBe(0)
			expect(independent.stdout).toContain('EFFECT ')
			expect(await readFile(alternateMarker, 'utf8')).toMatch(/^[0-9a-f-]+$/)
			expect(owner.child.exitCode).toBeNull()

			owner.child.stdin.write('release\n')
			const ownerExit = await Promise.race([owner.closed, new Promise<never>((_, reject) => setTimeout(() => reject(new Error('Invocation owner did not release and exit')), 10_000))])
			expect(ownerExit.code).toBe(0)
			expect(owner.stdout).toContain('EFFECT ')
			expect(owner.stdout).toContain(' 1\n')
			expect(await readFile(ownerMarker, 'utf8')).toMatch(/^[0-9a-f-]+$/)

			const reacquireMarker = path.join(fixtureData.root, 'reacquire-launch.marker')
			const reacquire = startWorker({ ...fixtureData, markerPath: reacquireMarker, mode: 'independent' })
			const reacquireExit = await Promise.race([reacquire.closed, new Promise<never>((_, reject) => setTimeout(() => reject(new Error('Invocation claim did not reacquire after orderly release')), 10_000))])
			expect(reacquireExit.code).toBe(0)
			expect(reacquire.stdout).toContain('EFFECT ')
			expect(reacquire.stdout).toContain(' 1\n')
			expect(await readFile(reacquireMarker, 'utf8')).toMatch(/^[0-9a-f-]+$/)

			const reopened = await WorkflowStore.open({ filePath: fixtureData.storePath, projectRoot: fixtureData.root, projectId: 'invocation-lock-project' })
			const effects = (await reopened.readHistory(receiptSchema)).filter((receipt) => receipt.kind === 'invocation-callback-effect')
			expect(effects).toHaveLength(2)
			expect(effects.map((receipt) => receipt.payload.callbackCount)).toEqual([1, 1])
			expect(new Set(effects.map((receipt) => receipt.payload.invocationId)).size).toBe(2)
			expect((await reopened.read(operationSchema, fixtureData.operationId))?.desiredControl).toBe('stopping')
			await reopened.close()

			const alternateStore = await WorkflowStore.open({ filePath: alternate.storePath, projectRoot: fixtureData.root, projectId: 'invocation-lock-project' })
			expect((await alternateStore.readHistory(receiptSchema)).filter((receipt) => receipt.kind === 'invocation-callback-effect')).toHaveLength(1)
			await alternateStore.close()
		}, 30_000)


		test('lost controller and surviving writer stay unknown until exact human confirmation', async () => {
			const fixture = await ownedFixture()
			const socketPath = path.join(fixture.root, 'writer.sock')
			const stopToken = randomUUID()
			const pingToken = randomUUID()
			const writerScript = [
				"const net = require('node:net')",
				"const [socketPath, stopToken] = process.argv.slice(1)",
				"const server = net.createServer((socket) => { let received = ''; socket.on('data', (chunk) => { received += chunk.toString(); if (received.trimEnd() === stopToken) { process.stdout.write('WRITER_STOPPED ' + stopToken, () => { socket.end(); server.close(() => process.exit(0)) }); return } if (received.startsWith('PING:')) socket.end('PONG:' + received.slice(5).trim()) }) })",
				"server.listen(socketPath, () => process.stdout.write('WRITER_READY'))",
			].join(';')
			const controllerScript = `
				import { spawn } from 'node:child_process'
				import { WorkflowStore } from ${JSON.stringify(new URL('../storages/workflow-store.ts', import.meta.url).href)}
				import { operationSchema } from ${JSON.stringify(new URL('../storages/models.ts', import.meta.url).href)}
				import { runOwnedExecution } from ${JSON.stringify(new URL('./execution.ts', import.meta.url).href)}
				import { createRepoGit } from ${JSON.stringify(new URL('../utils/git-ops.ts', import.meta.url).href)}
				import { waitForChildExit } from ${JSON.stringify(new URL('../harnesses/process.ts', import.meta.url).href)}
				const p = JSON.parse(process.argv[1])
				const store = await WorkflowStore.open({ filePath: p.storePath, projectRoot: p.repoRoot, projectId: 'unknown-writer-test' })
				const operation = await store.read(operationSchema, p.operationId)
				if (!operation) throw new Error('controller cannot read admitted operation')
				const writerScript = ${JSON.stringify(writerScript)}
				await runOwnedExecution({
					store, git: createRepoGit(p.repoRoot), operation, attempt: p.attempt, workspacePath: p.repoRoot, destinationKey: 'main',
					instructions: 'Use the fixture writer.', contextSnapshot: { fixture: true }, maxConcurrent: 1, commitCount: async () => 0,
					resolveSelection: async () => ({ harness: { name: 'owned-test', model: null }, instructions: 'Use the fixture writer.', contextSnapshot: {}, configIdentity: 'fixture', launch: async () => {
						const child = spawn(process.execPath, ['-e', writerScript, p.socketPath, p.stopToken], { cwd: p.repoRoot, stdio: ['ignore', process.stdout, process.stderr] })
						process.stdout.write('WRITER_PID ' + child.pid + ' PID_END')
						return { child, waitForExit: waitForChildExit(child) }
					} }),
				})
				await store.close()
			`
			const controller = spawn(process.execPath, ['--input-type=module', '-e', controllerScript, JSON.stringify({ storePath: fixture.storePath, repoRoot: fixture.repo.root, operationId: fixture.operation.id, attempt: fixture.attempt, socketPath, stopToken })], { cwd: process.cwd(), env: { ...process.env, TMPDIR: fixture.root }, stdio: ['ignore', 'pipe', 'pipe'] })
			let stdout = ''
			let stderr = ''
			let wakeOutputWaiter: (() => void) | undefined
			let controllerClosed = false
			const wakeOutput = () => { const wake = wakeOutputWaiter; wakeOutputWaiter = undefined; wake?.() }
			const controllerExitPromise = new Promise<{ code: number | null; signal: string | null }>((resolve) => controller.once('exit', (code, signal) => { wakeOutput(); resolve({ code, signal }) }))
			const controllerClosePromise = new Promise<{ code: number | null; signal: string | null }>((resolve) => controller.once('close', (code, signal) => { controllerClosed = true; resolve({ code, signal }) }))
			controller.stdout.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk; wakeOutput() })
			controller.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk; wakeOutput() })
			let writerStopped = false
			let humanReceiptId: string | null = null
			const withTimeout = async <T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> => {
				let timer: ReturnType<typeof setTimeout> | undefined
				try {
					return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error(message)), timeoutMs) })])
				} finally { if (timer !== undefined) clearTimeout(timer) }
			}
			const waitForWriterReady = async () => {
				if (stdout.includes('WRITER_READY') && stdout.includes('WRITER_PID ')) return
				await withTimeout(new Promise<void>((resolve, reject) => {
					const check = () => {
						if (stdout.includes('WRITER_READY') && stdout.includes('WRITER_PID ')) { wakeOutputWaiter = undefined; resolve() }
						else if (controller.exitCode !== null || controller.signalCode !== null) { wakeOutputWaiter = undefined; reject(new Error(`Test controller exited before writer readiness: ${stdout}; ${stderr}`)) }
						else wakeOutputWaiter = check
					}
					check()
				}), 20_000, `Timed out waiting for the controller's real writer readiness output: ${stdout}; ${stderr}`)
			}
			const exchangeWithWriter = async (message: string, expectedResponse?: string) => withTimeout(new Promise<void>((resolve, reject) => {
				const socket = createConnection(socketPath)
				let response = ''
				let settled = false
				const finish = (error?: Error) => {
					if (settled) return
					settled = true
					if (error) { socket.destroy(); reject(error) }
					else resolve()
				}
				socket.setEncoding('utf8')
				socket.on('data', (chunk: string) => { response += chunk })
				socket.once('connect', () => socket.end(message))
				socket.once('error', (error) => finish(error))
				socket.once('close', () => finish(expectedResponse !== undefined && response !== expectedResponse ? new Error(`Writer socket response mismatch: ${JSON.stringify(response)}`) : undefined))
			}), 5_000, `Timed out exchanging a message with the owned writer socket: ${socketPath}`)
			const stopWriter = async () => {
				if (writerStopped) return
				await exchangeWithWriter(stopToken)
				writerStopped = true
			}
			const loseController = async () => {
				if (controller.exitCode === null && controller.signalCode === null) controller.kill('SIGKILL')
				return withTimeout(controllerExitPromise, 5_000, 'Exact owned controller did not emit its exit event')
			}
			try {
				await waitForWriterReady()
				const reportedWriterPid = Number(stdout.match(/WRITER_PID ([0-9]+)/)?.[1])
				expect(Number.isInteger(reportedWriterPid) && reportedWriterPid > 0).toBe(true)
				const active = (await fixture.store.list(resourceSchema)).find((row) => row.state === 'active')!
				const firstClaim = readWriterClaim(active)!
				expect(firstClaim).toMatchObject({ phase: 'running', invocationId: active.ownerInvocationId, revisionId: fixture.operation.revisionId, attemptId: fixture.attempt.id, resourceId: active.id, workspacePath: fixture.repo.root, destinationKey: 'main' })
				const controllerExit = await loseController()
				expect(controllerExit).toMatchObject({ code: null, signal: 'SIGKILL' })
				await exchangeWithWriter(`PING:${pingToken}`, `PONG:${pingToken}`)
				expect(controllerClosed).toBe(false)
				const held = await holdUnacknowledgedClaims(fixture.store, 'replacement-controller')
				expect(held).toHaveLength(1)
				const checkpointId = readWriterClaim(held[0])!.checkpointId!
				expect(held[0]).toMatchObject({ state: 'held', executionId: active.executionId, metadata: { claim: { phase: 'unknown', executionId: firstClaim.executionId, checkpointId } } })
				expect((await fixture.store.readHistory(receiptSchema)).find((row) => row.id === checkpointId)).toMatchObject({ kind: 'execution-writer-unknown', operationId: fixture.operation.id, sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: { resourceId: active.id, executionId: firstClaim.executionId, invocationId: firstClaim.invocationId, revisionId: fixture.operation.revisionId, attemptId: fixture.attempt.id, workspacePath: fixture.repo.root, destinationKey: 'main' } })
				const reopened = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.repo.root, projectId: 'unknown-writer-test' })
				expect(reopened.identity.projectRoot).toBe(fixture.repo.root)
				try {
					const persisted = await reopened.read(resourceSchema, active.id)
					expect(persisted).toMatchObject({ state: 'held', executionId: active.executionId, metadata: { claim: { phase: 'unknown', executionId: firstClaim.executionId, checkpointId } } })
					const attemptCountBefore = (await reopened.list(attemptSchema)).length
					await expect(runOwnedExecution({ ...fixture.args, store: reopened })).rejects.toThrow(/held writer resource/)
					expect(await reopened.list(attemptSchema)).toHaveLength(attemptCountBefore)
					expect(fixture.launchCount).toBe(0)
					const confirmArgs = { store: reopened, resourceId: active.id, executionId: firstClaim.executionId!, checkpointId, confirmedBy: 'operator@example.test', evidence: 'Controller lost; writer remained alive and was stopped only through its exact fixture socket.' }
					await expect(confirmWriterStopped({ ...confirmArgs, resourceId: '00000000-0000-4000-8000-000000000099' })).rejects.toMatchObject({ code: 'invalid-claim' })
					await expect(confirmWriterStopped({ ...confirmArgs, executionId: '00000000-0000-4000-8000-000000000099' })).rejects.toMatchObject({ code: 'invalid-claim' })
					await expect(confirmWriterStopped({ ...confirmArgs, checkpointId: '00000000-0000-4000-8000-000000000099' })).rejects.toMatchObject({ code: 'invalid-claim' })
					await expect(confirmWriterStopped({ ...confirmArgs, confirmedBy: '  ' })).rejects.toMatchObject({ code: 'invalid-claim' })
					expect((await reopened.readHistory(receiptSchema)).filter((row) => row.kind === 'human-stopped-writer-confirmed')).toHaveLength(0)
					await stopWriter()
					await withTimeout(controllerClosePromise, 10_000, 'Controller output pipes did not close after exact writer shutdown')
					expect(stdout).toContain(`WRITER_STOPPED ${stopToken}`)
					expect(controllerClosed).toBe(true)
					const confirmed = await confirmWriterStopped(confirmArgs)
					humanReceiptId = readWriterClaim(confirmed)!.humanConfirmationReceiptId!
					expect(confirmed).toMatchObject({ state: 'held', executionId: active.executionId, metadata: { claim: { phase: 'stopped', humanStoppedConfirmed: true, executionId: firstClaim.executionId, checkpointId } } })
					expect(await reopened.readHistory(receiptSchema)).toEqual(expect.arrayContaining([expect.objectContaining({ id: humanReceiptId, kind: 'human-stopped-writer-confirmed', operationId: fixture.operation.id, sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: { resourceId: active.id, executionId: firstClaim.executionId, checkpointId, invocationId: firstClaim.invocationId, revisionId: fixture.operation.revisionId, attemptId: fixture.attempt.id, workspacePath: fixture.repo.root, destinationKey: 'main', confirmedBy: 'operator@example.test', evidence: confirmArgs.evidence } })]))
					await reopened.close()
					const confirmationReadback = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.repo.root, projectId: 'unknown-writer-test' })
					try {
						expect(await confirmationReadback.read(resourceSchema, active.id)).toMatchObject({ state: 'held', executionId: active.executionId, metadata: { claim: { phase: 'stopped', humanStoppedConfirmed: true, checkpointId, humanConfirmationReceiptId: humanReceiptId } } })
						expect(await confirmationReadback.read(receiptSchema, humanReceiptId)).toMatchObject({ kind: 'human-stopped-writer-confirmed', payload: { resourceId: active.id, executionId: firstClaim.executionId, checkpointId, invocationId: firstClaim.invocationId, attemptId: fixture.attempt.id, workspacePath: fixture.repo.root, destinationKey: 'main' } })
					} finally { await confirmationReadback.close() }
				} finally { await reopened.close() }
				const postStop = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.repo.root, projectId: 'unknown-writer-test' })
				try { expect(await postStop.read(resourceSchema, active.id)).toMatchObject({ state: 'held', metadata: { claim: { phase: 'stopped', humanStoppedConfirmed: true, humanConfirmationReceiptId: humanReceiptId } } }) } finally { await postStop.close() }
			} finally {
				if (stdout.includes('WRITER_READY') && !writerStopped) await stopWriter()
				if (controller.exitCode === null && controller.signalCode === null) controller.kill('SIGKILL')
				await withTimeout(controllerExitPromise, 5_000, 'Test controller did not exit during fixture cleanup')
				await withTimeout(controllerClosePromise, 10_000, 'Test controller pipes did not close during fixture cleanup')
			}
		}, 30_000)

		test('refuses human confirmation when the held resource workspace changed since the checkpoint', async () => {
			const fixture = await ownedFixture()
			const claim = newWriterClaim({ invocationId: randomUUID(), ownerPid: 999999999, ownerStartedAt: new Date().toISOString(), executionId: randomUUID(), revisionId: fixture.operation.revisionId, resourceId: randomUUID(), operationId: fixture.operation.id, attemptId: randomUUID(), workspacePath: fixture.repo.root, destinationKey: 'main' })
			const executionId = claim.executionId!
			const attempt = { ...fixture.attempt, id: claim.attemptId, consumedAt: new Date().toISOString() }
			await fixture.store.insertImmutable(attemptSchema, attempt)
			const execution = { id: executionId, changeId: '1', operationId: fixture.operation.id, revisionId: fixture.operation.revisionId, attempt: '1', harness: { name: 'test', model: null }, instructions: 'test', contextSnapshot: {}, startedAt: claim.ownerStartedAt, stoppedAt: null, outcome: null, metadata: { invocationId: claim.invocationId, resourceId: claim.resourceId, attemptId: claim.attemptId } }
			await fixture.store.insertImmutable(executionSchema, execution)
			const resource = { id: claim.resourceId, changeId: '1', operationId: fixture.operation.id, executionId, kind: 'worktree', path: claim.workspacePath, branch: 'main', ownerInvocationId: claim.invocationId, state: 'active' as const, inventory: [], metadata: { claim: { ...claim, phase: 'running' as const }, destinationKey: claim.destinationKey }, updatedAt: new Date().toISOString() }
			await fixture.store.admitResource(resource, { id: randomUUID(), changeId: '1', operationId: fixture.operation.id, kind: 'execution-resource-reserved', sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: {}, createdAt: new Date().toISOString() })
			const held = (await holdUnacknowledgedClaims(fixture.store, 'new-invocation'))[0]
			const checkpointId = readWriterClaim(held)!.checkpointId!
			await fixture.store.appendReceiptAndTransition(resourceSchema, held.id, { state: 'held', ownerInvocationId: held.ownerInvocationId }, { id: randomUUID(), changeId: '1', operationId: fixture.operation.id, kind: 'workspace-mutated', sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: {}, createdAt: new Date().toISOString() }, (current) => ({ ...current, path: `${current.path}-changed` }))
			await expect(confirmWriterStopped({ store: fixture.store, resourceId: held.id, executionId, checkpointId, confirmedBy: 'operator@example.test', evidence: 'The controller and writer are stopped.' })).rejects.toMatchObject({ code: 'invalid-claim' })
			expect((await fixture.store.readHistory(receiptSchema)).filter((row) => row.kind === 'human-stopped-writer-confirmed')).toHaveLength(0)
		})

		test('confirmation leaves unrelated held writer resource untouched', async () => {
			const fixture = await ownedFixture()
			const claim = newWriterClaim({ invocationId: randomUUID(), ownerPid: 999999998, ownerStartedAt: new Date().toISOString(), executionId: randomUUID(), revisionId: fixture.operation.revisionId, resourceId: randomUUID(), operationId: fixture.operation.id, attemptId: randomUUID(), workspacePath: fixture.repo.root, destinationKey: 'main' })
			const attempt = { ...fixture.attempt, id: claim.attemptId, consumedAt: new Date().toISOString() }
			await fixture.store.insertImmutable(attemptSchema, attempt)
			await fixture.store.insertImmutable(executionSchema, { id: claim.executionId!, changeId: '1', operationId: fixture.operation.id, revisionId: fixture.operation.revisionId, attempt: '1', harness: { name: 'test', model: null }, instructions: 'test', contextSnapshot: {}, startedAt: claim.ownerStartedAt, stoppedAt: null, outcome: null, metadata: { invocationId: claim.invocationId, resourceId: claim.resourceId, attemptId: claim.attemptId } })
			const target = { id: claim.resourceId, changeId: '1', operationId: fixture.operation.id, executionId: claim.executionId, kind: 'worktree', path: claim.workspacePath, branch: 'main', ownerInvocationId: claim.invocationId, state: 'active' as const, inventory: [], metadata: { claim: { ...claim, phase: 'running' as const }, destinationKey: claim.destinationKey }, updatedAt: new Date().toISOString() }
			await fixture.store.admitResource(target, { id: randomUUID(), changeId: '1', operationId: fixture.operation.id, kind: 'execution-resource-reserved', sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: {}, createdAt: new Date().toISOString() })
			const held = (await holdUnacknowledgedClaims(fixture.store, 'replacement'))[0]
			const checkpointId = readWriterClaim(held)!.checkpointId!
			const unrelatedOperationId = randomUUID()
			const unrelatedClaim = newWriterClaim({ invocationId: randomUUID(), ownerPid: 999999997, ownerStartedAt: new Date().toISOString(), executionId: null, revisionId: fixture.operation.revisionId, resourceId: randomUUID(), operationId: unrelatedOperationId, attemptId: randomUUID(), workspacePath: `${fixture.repo.root}-other`, destinationKey: 'other-destination' })
			await fixture.store.admitOperation({ ...fixture.operation, id: unrelatedOperationId, expectedVersion: '2' }, { id: randomUUID(), changeId: '1', operationId: unrelatedOperationId, kind: 'operation-admitted', sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: {}, createdAt: new Date().toISOString() })
			await fixture.store.admitResource({ id: unrelatedClaim.resourceId, changeId: '1', operationId: unrelatedOperationId, executionId: null, kind: 'worktree', path: unrelatedClaim.workspacePath, branch: 'other', ownerInvocationId: unrelatedClaim.invocationId, state: 'held', inventory: [], metadata: { claim: { ...unrelatedClaim, phase: 'unknown', checkpointId: randomUUID() }, destinationKey: unrelatedClaim.destinationKey }, updatedAt: new Date().toISOString() }, { id: randomUUID(), changeId: '1', operationId: unrelatedOperationId, kind: 'resource-held-fixture', sourceId: fixture.operation.expectedSource, baseId: fixture.operation.expectedBase, payload: {}, createdAt: new Date().toISOString() })
			await confirmWriterStopped({ store: fixture.store, resourceId: held.id, executionId: held.executionId!, checkpointId, confirmedBy: 'operator@example.test', evidence: 'The controller and writer are stopped.' })
			expect(await fixture.store.read(resourceSchema, unrelatedClaim.resourceId)).toMatchObject({ state: 'held', metadata: { claim: { phase: 'unknown', resourceId: unrelatedClaim.resourceId, operationId: unrelatedOperationId } } })
		})
		test('parallel operations in one invocation cannot self-claim a workspace or destination', () => {
			const first = newWriterClaim({ invocationId: 'invocation-a', ownerPid: 1, ownerStartedAt: 'started', executionId: null, revisionId: 'revision-a', resourceId: 'resource-a', operationId: 'operation-a', attemptId: 'attempt-a', workspacePath: '/workspace/a', destinationKey: 'main' })
			const second = newWriterClaim({ invocationId: 'invocation-a', ownerPid: 1, ownerStartedAt: 'started', executionId: null, revisionId: 'revision-a', resourceId: 'resource-b', operationId: 'operation-b', attemptId: 'attempt-b', workspacePath: '/workspace/b', destinationKey: 'main' })
			expect(() => assertNoConflictingClaims([first], second)).toThrow(/conflicts/)
		})
	})
}
