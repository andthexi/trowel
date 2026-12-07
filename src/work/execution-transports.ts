import { createHash } from 'node:crypto'
import path from 'node:path'

import { PipeError, v, type Pipe } from 'valleyed'

import {
	assessmentSchema,
	attemptSchema,
	candidateSchema,
	executionSchema,
	failureEpisodeSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	resourcePipe,
	resourceSchema,
	type AttemptRecord,
	type CandidateRecord,
	type ExecutionRecord,
	type OperationRecord,
	type ReceiptRecord,
	type ResourceRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { SourceStateObservation, SourceTransportExemption } from '../utils/git-ops.ts'
import { sourceStateKey } from './candidate-source.ts'
import type { ExecutionWorkspaceBinding } from './execution.ts'
import {
	isExactHumanConfirmationReceipt,
	isExactUnknownWriterCheckpoint,
	readNeverLaunchedHistory,
	readNeverLaunchedTransport,
	readPhysicalTransport,
} from './ownership.ts'
import { readHistoricalFailedGate } from './recovery.ts'
import { parseWorkflowReport } from './verdict.ts'
import {
	observeAppliedInputContents,
	parseInputApplicationSnapshot,
	type AppliedInputObservation,
	type InputApplicationSnapshot,
} from './worktrees.ts'

const hashPipe = v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest'))
const identityPipe = v.object({
	dev: v.number().pipe(v.int()).pipe(v.gte(0)),
	ino: v.number().pipe(v.int()).pipe(v.gte(0)),
})
const id = receiptSchema.fields.id.pipe
const workspacePipe = v.object({
	projectRoot: v.string(),
	projectId: v.string(),
	storeFilePath: v.string(),
	workspacePath: v.string(),
	branch: v.string(),
})
const transportDeclarationPipe = v.object({
	path: v.string(),
	identity: identityPipe,
	finalSha256: v.optional(v.nullable(hashPipe)),
})
const transportPipe = v.object({ path: v.string(), identity: identityPipe, finalSha256: hashPipe })
const canonicalTransportPipe = v.object({
	path: v.string(),
	executionId: executionSchema.fields.id.pipe,
	identity: identityPipe,
	finalSha256: hashPipe,
})
const exemptionPipe = v.object({
	path: v.string(),
	executionId: executionSchema.fields.id.pipe,
	identity: identityPipe,
})
export const executionTransportOutputPipe = v.object({
	schema: v.in(['trowel.execution-output.v1'] as const),
	executionId: v.string(),
	operationId: v.string(),
	revisionId: v.string(),
	sourceId: v.nullable(v.string()),
	baseId: v.nullable(v.string()),
	verdict: v.string(),
	notes: v.optional(v.string()),
	explanation: v.optional(v.string()),
})
export const appliedInputObservationsPipe = v.array(
	v.object({
		entry: v.string(),
		status: v.in(['present', 'missing', 'unsafe'] as const),
		digest: v.nullable(hashPipe),
	}),
)
const sourcePipe = v.object({
	head: candidateSchema.fields.sourceSha.pipe,
	headRef: v.string(),
	refsSha256: hashPipe,
	indexSha256: hashPipe,
	dirtyPaths: v.array(v.string()),
	tracked: v.array(v.object({ path: v.string(), sha256: hashPipe })),
	untracked: v.array(v.object({ path: v.string(), sha256: hashPipe })),
	ignored: v.array(v.string()),
	transportExemptions: v.array(exemptionPipe),
})
const comparisonPipe = v.object({ beforeKey: hashPipe, afterKey: hashPipe, writerCandidate: v.is(true as const) })
const retainedFields = {
	retainedCandidateId: v.optional(candidateSchema.fields.id.pipe),
	retainedPlanId: v.optional(id),
	retainedTransports: v.optional(v.array(canonicalTransportPipe)),
}
const candidateProofPipe = v.object({
	candidateId: candidateSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	invocationId: resourceSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	workspacePath: v.string(),
	branch: v.string(),
	destinationKey: v.string(),
	inputApplicationReceiptId: id,
	inputApplicationKey: hashPipe,
	inputObservationKey: hashPipe,
	sourceBeforeKey: hashPipe,
	sourceAfterKey: hashPipe,
	candidateSourceKey: hashPipe,
	freshEvidenceRequired: v.is(true as const),
	...retainedFields,
})
const producerMetadataPipe = v.object({
	invocationId: resourceSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	candidateId: candidateSchema.fields.id.pipe,
	candidateSourceKey: hashPipe,
	freshEvidenceRequired: v.is(true as const),
	inputApplicationReceiptId: id,
	inputApplicationExecutionId: executionSchema.fields.id.pipe,
	inputApplicationKey: hashPipe,
	inputObservationKey: hashPipe,
	currentAppliedInputObservations: appliedInputObservationsPipe,
	workspaceBinding: workspacePipe,
	sourceBefore: sourcePipe,
	sourceAfter: sourcePipe,
	sourceComparison: comparisonPipe,
	outputStatus: v.in(['ready'] as const),
	...retainedFields,
})
const resourceMetadataPipe = v.object({
	destinationKey: v.string(),
	workspaceBinding: workspacePipe,
	inputApplicationReceiptId: id,
	inputApplicationExecutionId: executionSchema.fields.id.pipe,
	inputApplicationKey: hashPipe,
	transport: transportPipe,
	claim: v.object({
		resourceId: resourceSchema.fields.id.pipe,
		operationId: operationSchema.fields.id.pipe,
		executionId: executionSchema.fields.id.pipe,
		invocationId: resourceSchema.fields.id.pipe,
		attemptId: attemptSchema.fields.id.pipe,
		revisionId: operationSchema.fields.revisionId.pipe,
		workspacePath: v.string(),
		destinationKey: v.string(),
		phase: v.in(['stopped'] as const),
		stopReceiptId: id,
		originalExitObserved: v.is(true as const),
		stdoutClosed: v.is(true as const),
		stderrClosed: v.is(true as const),
	}),
})
const terminalPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	invocationId: resourceSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	workspacePath: v.string(),
	destinationKey: v.string(),
	outcome: v.in(['completed:ready'] as const),
	stoppedAt: executionSchema.fields.startedAt.pipe,
	stdoutClosed: v.is(true as const),
	stderrClosed: v.is(true as const),
	outputStatus: v.in(['ready'] as const),
	candidateId: candidateSchema.fields.id.pipe,
	inputApplicationReceiptId: id,
	inputApplicationKey: hashPipe,
	inputObservationKey: hashPipe,
	candidateSourceKey: hashPipe,
	freshEvidenceRequired: v.is(true as const),
})
const stoppedPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	stopReceiptId: id,
	candidateId: candidateSchema.fields.id.pipe,
	outcome: v.in(['completed:ready'] as const),
	sourceKey: hashPipe,
})
const inputPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	workspaceBinding: workspacePipe,
	creationReceiptId: v.nullable(id),
	snapshotKey: hashPipe,
	snapshot: v.any(),
	retainedAppliedReceiptId: v.optional(id),
	retainedCandidateId: v.optional(candidateSchema.fields.id.pipe),
	retainedInputObservationKey: v.optional(hashPipe),
})
const entryPipe = v.object({
	kind: v.in(['retained-candidate'] as const),
	candidateId: candidateSchema.fields.id.pipe,
	producerExecutionId: executionSchema.fields.id.pipe,
	producerResourceId: resourceSchema.fields.id.pipe,
	producerTerminalReceiptId: id,
	candidateReceiptId: id,
	planId: id,
	assessmentId: assessmentSchema.fields.id.pipe,
	assessmentReceiptId: id,
	findingId: v.optional(id),
	attemptId: attemptSchema.fields.id.pipe,
	episodeId: failureEpisodeSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	invocationId: resourceSchema.fields.id.pipe,
	retainedSourceSha: candidateSchema.fields.sourceSha.pipe,
	retainedSourceKey: hashPipe,
	originalAppliedReceiptId: id,
	creationReceiptId: v.nullable(id),
	currentAppliedInputObservations: appliedInputObservationsPipe,
	inputObservationKey: hashPipe,
	retainedTransports: v.array(canonicalTransportPipe),
})
const planPipe = v.object({
	planId: id,
	attemptId: attemptSchema.fields.id.pipe,
	episodeId: failureEpisodeSchema.fields.id.pipe,
	kind: v.in(['recovery', 'rework'] as const),
	changeId: operationSchema.fields.changeId.pipe,
	operationId: operationSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	expectedUsed: failureEpisodeSchema.fields.used.pipe,
	ordinal: attemptSchema.fields.ordinal.pipe,
	budget: attemptSchema.fields.budget.pipe,
	consumedAt: attemptSchema.fields.consumedAt.pipe,
	grantId: attemptSchema.fields.grantId.pipe,
	failure: v.object({
		kind: v.in(['gate', 'finding'] as const),
		id,
		candidateId: candidateSchema.fields.id.pipe,
		revisionId: operationSchema.fields.revisionId.pipe,
		sourceSha: candidateSchema.fields.sourceSha.pipe,
	}),
})
const classifierContextPipe = v.object({
	candidateId: candidateSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	sourceKey: hashPipe,
	workspacePath: v.string(),
	resourceId: resourceSchema.fields.id.pipe,
	role: v.in(['classifier'] as const),
	context: v.object({
		schema: v.in(['trowel.assessment-context.v1'] as const),
		role: v.in(['classifier'] as const),
		changeId: operationSchema.fields.changeId.pipe,
		operationId: operationSchema.fields.id.pipe,
		candidateId: candidateSchema.fields.id.pipe,
		revisionId: operationSchema.fields.revisionId.pipe,
		candidateSha: candidateSchema.fields.sourceSha.pipe,
		baseSha: candidateSchema.fields.baseSha.pipe,
		sourceKey: hashPipe,
		scope: v.object({
			kind: v.in(['gate'] as const),
			gateId: gateSchema.fields.id.pipe,
			phase: v.string(),
			gate: v.object({
				changeId: operationSchema.fields.changeId.pipe,
				operationId: operationSchema.fields.id.pipe,
				candidateId: candidateSchema.fields.id.pipe,
				revisionId: operationSchema.fields.revisionId.pipe,
				sourceKey: hashPipe,
				baseSha: candidateSchema.fields.baseSha.pipe,
				phase: v.string(),
				status: v.in(['failed'] as const),
				policy: v.array(v.string()),
				policyKey: hashPipe,
				inputKey: hashPipe,
				gateCreatedAt: gateSchema.fields.createdAt.pipe,
				executionId: executionSchema.fields.id.pipe,
				executionOutcome: v.in(['failed'] as const),
			}),
		}),
	}),
	contextKey: hashPipe,
})
const creationPipe = v.object({ snapshot: v.any(), snapshotKey: hashPipe, workspaceBinding: workspacePipe })
const historicalStoppedClaimPipe = v.object({
	phase: v.in(['stopped'] as const),
	executionId: executionSchema.fields.id.pipe,
	invocationId: id,
	attemptId: id,
	resourceId: id,
	operationId: id,
	revisionId: id,
	workspacePath: v.string(),
	destinationKey: v.string(),
	stopReceiptId: id,
	checkpointId: id,
	originalExitObserved: v.boolean(),
	stdoutClosed: v.boolean(),
	stderrClosed: v.boolean(),
	humanStoppedConfirmed: v.optional(v.boolean()),
	humanConfirmationReceiptId: v.optional(id),
})
const consumptionPipe = v.object({
	attemptId: attemptSchema.fields.id.pipe,
	ordinal: attemptSchema.fields.ordinal.pipe,
	priorExecutionId: v.nullable(executionSchema.fields.id.pipe),
})

const reservationPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	invocationId: resourceSchema.fields.id.pipe,
	storeIdentity: v.string(),
	invocationStartedAt: executionSchema.fields.startedAt.pipe,
	priorExecutionId: v.nullable(executionSchema.fields.id.pipe),
	attemptId: attemptSchema.fields.id.pipe,
	workspacePath: v.string(),
	destinationKey: v.string(),
})
const launchContextPipe = v.object({
	invocationId: resourceSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	operationId: operationSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	sourceId: v.nullable(v.string()),
	baseId: v.nullable(v.string()),
	workspaceBinding: workspacePipe,
	configuredInputSelection: v.array(v.string()),
	inputObservationKey: hashPipe,
	currentAppliedInputObservations: appliedInputObservationsPipe,
	appliedInputs: v.object({
		key: hashPipe,
		receiptId: id,
		originExecutionId: executionSchema.fields.id.pipe,
		inventory: v.array(v.string()),
		entries: v.array(
			v.object({
				entry: v.string(),
				status: v.string(),
				sourceDigest: v.nullable(v.string()),
				destinationDigest: v.nullable(v.string()),
				reason: v.nullable(v.string()),
			}),
		),
	}),
})

export type CanonicalProducerTransport = SourceTransportExemption & { finalSha256: string }
export type ProducerChainNode = {
	candidate: CandidateRecord
	execution: ExecutionRecord
	resource: ResourceRecord
	attempt: AttemptRecord
	candidateReceipt: ReceiptRecord
	terminalReceipt: ReceiptRecord
	stoppedReceipt: ReceiptRecord
	consumedReceipt: ReceiptRecord
	appliedReceipt: ReceiptRecord
	creationReceiptId: string | null
	inputs: InputApplicationSnapshot
	inputObservations: AppliedInputObservation[]
	inputObservationKey: string
	transport: CanonicalProducerTransport
	startedSourceSha: string
	entryReceipt: ReceiptRecord | null
	planReceipt: ReceiptRecord | null
	priorTransports: CanonicalProducerTransport[]
}
export type ProducerTransportChain = {
	nodes: ProducerChainNode[]
	transports: CanonicalProducerTransport[]
	key: string
}
// Caller compatibility applies only at the initial physical checks. Labels,
// native errors and final-readback diagnostics remain the reader's contract.
type InitialTransportErrors = Pick<
	Parameters<typeof readPhysicalTransport>[0],
	'initialIdentityError' | 'initialDigestError'
>
const compiled = new Map<object, (json: string) => unknown>()
function parseProof<T>(pipe: Pipe<any, T>, json: string, label: string): T {
	let parse = compiled.get(pipe)
	if (!parse) {
		parse = v.compile(v.fromJson(pipe))
		compiled.set(pipe, parse)
	}
	const result = parse(json)
	if (result instanceof PipeError)
		throw new Error(`${label}: ${result.messages.map((item) => item.message).join('; ')}`)
	return result as T
}
const same = (left: unknown, right: unknown): boolean => JSON.stringify(left) === JSON.stringify(right)
const hash = (value: unknown): string => createHash('sha256').update(JSON.stringify(value)).digest('hex')
function requireProof(condition: boolean, message: string): asserts condition {
	if (!condition) throw new Error(`Retained producer chain: ${message}`)
}
function one<T>(rows: T[], message: string): T {
	requireProof(rows.length === 1, message)
	return rows[0]!
}
export function producerTransportExemptions(transports: CanonicalProducerTransport[]): SourceTransportExemption[] {
	return transports.map(({ path: transportPath, executionId, identity }) => ({
		path: transportPath,
		executionId,
		identity,
	}))
}

/** Each call physically re-reads final bytes and JSON; metadata is not authority. */
export async function readProducerTransport(args: {
	value: unknown
	execution: ExecutionRecord
	operation: OperationRecord
	workspacePath: string
	initialTransportErrors?: InitialTransportErrors
}): Promise<CanonicalProducerTransport> {
	const value = parseProof(transportPipe, JSON.stringify(args.value), 'Producer transport rejected')
	const expectedDirectory = path.join(args.workspacePath, '.trowel', 'executions', args.execution.id)
	requireProof(
		path.resolve(value.path) === value.path &&
			path.dirname(value.path) === expectedDirectory &&
			/^turn-out-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$/.test(
				path.basename(value.path),
			),
		'transport path differs from exact producer-owned location',
	)
	await readPhysicalTransport(
		{
			path: value.path,
			identity: value.identity,
			sha256: value.finalSha256,
			label: 'Retained producer chain',
			initialIdentityError: args.initialTransportErrors?.initialIdentityError,
			initialDigestError: args.initialTransportErrors?.initialDigestError ?? 'transport final bytes changed',
		},
		(bytes) => {
			const output = parseProof(
				executionTransportOutputPipe,
				bytes.toString('utf8'),
				'Producer transport JSON rejected',
			)
			requireProof(
				output.executionId === args.execution.id &&
					output.operationId === args.operation.id &&
					output.revisionId === args.operation.revisionId &&
					output.sourceId === args.operation.expectedSource &&
					output.baseId === args.operation.expectedBase &&
					output.verdict === 'ready',
				'transport JSON foreign original source/base/execution/verdict',
			)
		},
	)
	return {
		path: value.path,
		executionId: args.execution.id,
		identity: value.identity,
		finalSha256: value.finalSha256,
	}
}

/** Persisted launch payload and actual Execution context must describe the same
 * applied inputs. Safe current copied-input edits remain a separate domain.
 */
async function assertLaunchInputs(args: {
	execution: ExecutionRecord
	operation: OperationRecord
	reservation: ReceiptRecord
	receipts: ReceiptRecord[]
	applied: ReceiptRecord
	inputs: InputApplicationSnapshot
	observations: AppliedInputObservation[]
	inputObservationKey: string
	binding: ExecutionWorkspaceBinding
}) {
	const { execution, operation, reservation, receipts, applied, inputs, observations, inputObservationKey, binding } =
		args
	const launch = one(
		receipts.filter((row) => row.kind === 'execution-launch-claimed' && row.payload.executionId === execution.id),
		'actual launch missing/duplicate',
	)
	const p = launch.payload
	const context = parseProof(
		launchContextPipe,
		JSON.stringify(execution.contextSnapshot),
		'Actual produced input context rejected',
	)
	const expectedApplied = {
		key: inputs.snapshotKey,
		receiptId: applied.id,
		originExecutionId: applied.payload.executionId,
		inventory: inputs.configuredSelection,
		entries: inputs.entries.map(({ entry, status, sourceDigest, destinationDigest, reason }) => ({
			entry,
			status,
			sourceDigest,
			destinationDigest,
			reason,
		})),
	}
	requireProof(
		launch.changeId === operation.changeId &&
			launch.operationId === operation.id &&
			launch.sourceId === operation.expectedSource &&
			launch.baseId === operation.expectedBase &&
			p.resourceId === reservation.payload.resourceId &&
			p.invocationId === reservation.payload.invocationId &&
			p.attemptId === reservation.payload.attemptId &&
			p.storeIdentity === binding.storeFilePath &&
			p.invocationStartedAt === execution.startedAt &&
			(p.sourceBefore === undefined ||
				(execution.outcome === 'interrupted-before-launch' && execution.metadata.sourceBefore === undefined) ||
				same(p.sourceBefore, execution.metadata.sourceBefore)) &&
			same(p.contextSnapshot, execution.contextSnapshot) &&
			same(p.harness, execution.harness) &&
			p.instructions === execution.instructions &&
			context.executionId === execution.id &&
			context.invocationId === p.invocationId &&
			context.operationId === operation.id &&
			context.revisionId === operation.revisionId &&
			context.sourceId === operation.expectedSource &&
			context.baseId === operation.expectedBase &&
			same(context.workspaceBinding, binding) &&
			same(context.appliedInputs, expectedApplied) &&
			same(p.appliedInputs, expectedApplied) &&
			context.inputObservationKey === inputObservationKey &&
			p.inputObservationKey === inputObservationKey &&
			same(context.currentAppliedInputObservations, observations) &&
			same(p.currentAppliedInputObservations, observations) &&
			same(context.configuredInputSelection, execution.metadata.configuredInputSelection) &&
			same(p.configuredInputSelection, context.configuredInputSelection),
		'actual launch/produced input origin or captured observations disagree',
	)
}

export type AttemptContinuationHistory = {
	reservations: ReceiptRecord[]
	consumed: ReceiptRecord
	transports: CanonicalProducerTransport[]
	originExecutionId: string
}
/** Traverse exact immutable reservation/predecessor snapshots, never old mutable
 * Resource projections. Missing historical evidence is unsupported, not inferred.
 */
export async function readAttemptContinuationHistory(args: {
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	executionId: string
	resourceId: string
	binding: ExecutionWorkspaceBinding
	currentPriorResource?: ResourceRecord
	initialTransportErrors?: InitialTransportErrors
}): Promise<AttemptContinuationHistory> {
	return args.store.withSession(() => readAttemptContinuationHistoryInSession(args))
}
/** Admission proof for an existing stopped writer, not a future receipt. */
export async function readStoppedAttemptContinuation(args: {
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	resource: ResourceRecord
	binding: ExecutionWorkspaceBinding
}): Promise<AttemptContinuationHistory> {
	return args.store.withSession(async () => {
		requireProof(
			same(await args.store.read(resourceSchema, args.resource.id), args.resource) &&
				same(await args.store.read(attemptSchema, args.attempt.id), args.attempt) &&
				args.resource.state === 'held' &&
				args.resource.executionId !== null,
			'historical-provenance-unavailable: exact stopped Resource/Attempt differs',
		)
		return readAttemptContinuationHistoryInSession({
			...args,
			resourceId: args.resource.id,
			executionId: args.resource.executionId!,
			currentPriorResource: args.resource,
		})
	})
}
async function readAttemptContinuationHistoryInSession(args: {
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	executionId: string
	resourceId: string
	binding: ExecutionWorkspaceBinding
	currentPriorResource?: ResourceRecord
	initialTransportErrors?: InitialTransportErrors
}): Promise<AttemptContinuationHistory> {
	const { store, operation, attempt, binding } = args
	const history = await store.readReceiptKinds([
		'execution-resource-reserved',
		'execution-resource-continuation-reserved',
		'execution-attempt-consumed',
		'execution-attempt-continued',
		'execution-terminal',
		'execution-writer-unknown',
		'human-stopped-writer-confirmed',
		'execution-resource-stopped',
		'execution-launch-claimed',
		'execution-inputs-applied',
	])
	const domain = (r: ReceiptRecord) =>
		r.changeId === operation.changeId &&
		r.operationId === operation.id &&
		r.sourceId === operation.expectedSource &&
		r.baseId === operation.expectedBase
	const rows = history.filter(
		(r) =>
			(r.kind === 'execution-resource-reserved' || r.kind === 'execution-resource-continuation-reserved') &&
			r.payload.attemptId === attempt.id,
	)
	const target = one(
		rows.filter((r) => r.payload.executionId === args.executionId),
		'continuation target reservation missing/duplicate',
	)
	const stoppedTarget = args.currentPriorResource !== undefined
	const cutoff = stoppedTarget ? history.length : history.indexOf(target),
		reservations = rows.filter((r) => history.indexOf(r) <= history.indexOf(target))
	const claims = history.filter(
		(r) =>
			(r.kind === 'execution-attempt-consumed' || r.kind === 'execution-attempt-continued') &&
			r.payload.attemptId === attempt.id &&
			history.indexOf(r) < cutoff,
	)
	requireProof(
		reservations.length === claims.length && reservations.length > 0,
		'continuation consumption/reservation count differs',
	)
	const consumed = one(
		claims.filter((r) => r.kind === 'execution-attempt-consumed'),
		'original consumption missing/duplicate',
	)
	const transports: CanonicalProducerTransport[] = [],
		seen = new Set<string>()
	let previousId: string | null = null
	for (const [index, reservation] of [...reservations, ...(stoppedTarget ? [target] : [])].entries()) {
		const finalTarget = stoppedTarget && index === reservations.length
		const p = parseProof(reservationPipe, JSON.stringify(reservation.payload), 'Continuation reservation rejected'),
			claim = claims[index]!
		const c = finalTarget
			? null
			: parseProof(consumptionPipe, JSON.stringify(claim.payload), 'Continuation consumption rejected')
		if (!finalTarget && c)
			requireProof(
				domain(reservation) &&
					domain(claim) &&
					p.attemptId === attempt.id &&
					c.attemptId === attempt.id &&
					c.ordinal === attempt.ordinal &&
					p.resourceId === args.resourceId &&
					p.workspacePath === binding.workspacePath &&
					p.storeIdentity === binding.storeFilePath &&
					p.priorExecutionId === previousId &&
					c.priorExecutionId === previousId &&
					!seen.has(p.executionId) &&
					claim.kind === (index === 0 ? 'execution-attempt-consumed' : 'execution-attempt-continued') &&
					reservation.kind ===
						(index === 0 ? 'execution-resource-reserved' : 'execution-resource-continuation-reserved') &&
					history.indexOf(claim) < history.indexOf(reservation) &&
					(index === 0 || history.indexOf(reservations[index - 1]!) < history.indexOf(claim)),
				'continuation ancestry foreign/conflicting/out of order',
			)
		if (index > 0 || finalTarget) {
			const prior = finalTarget ? reservation : reservations[index - 1]!
			const predecessorId = finalTarget ? p.executionId : previousId!
			const old = await store.read(executionSchema, predecessorId)
			if (old)
				requireProof(
					old.changeId === operation.changeId &&
						old.operationId === operation.id &&
						old.revisionId === operation.revisionId &&
						old.attempt === attempt.ordinal &&
						old.metadata.attemptId === attempt.id &&
						old.metadata.resourceId === args.resourceId &&
						old.metadata.invocationId === prior.payload.invocationId,
					'predecessor Execution foreign immutable owner',
				)
			const snapshot = finalTarget
				? args.currentPriorResource!
				: reservation.payload.priorResourceSnapshot === undefined
					? null
					: parseProof(
							resourcePipe,
							JSON.stringify(reservation.payload.priorResourceSnapshot),
							'Historical prior Resource snapshot rejected',
						)
			// Legacy evidence may establish a narrow immutable stopped boundary,
			// not a fabricated prior Resource projection. Missing transport later refuses.
			const terminalRows = history.filter(
				(r) => r.kind === 'execution-terminal' && r.payload.executionId === predecessorId,
			)
			const oldTerminal =
				snapshot || terminalRows.length === 0
					? null
					: one(terminalRows, 'historical-provenance-unavailable: predecessor terminal duplicate')
			const oldCheckpoint =
				!snapshot && !oldTerminal
					? one(
							history.filter(
								(r) => r.kind === 'execution-writer-unknown' && r.payload.executionId === predecessorId,
							),
							'historical-provenance-unavailable: predecessor checkpoint missing/duplicate',
						)
					: null
			const oldConfirmation = oldCheckpoint
				? one(
						history.filter(
							(r) =>
								r.kind === 'human-stopped-writer-confirmed' &&
								r.payload.checkpointId === oldCheckpoint.id,
						),
						'historical-provenance-unavailable: predecessor confirmation missing/duplicate',
					)
				: null
			if (oldTerminal)
				requireProof(
					old !== null &&
						domain(oldTerminal) &&
						oldTerminal.payload.resourceId === args.resourceId &&
						oldTerminal.payload.invocationId === prior.payload.invocationId &&
						oldTerminal.payload.attemptId === attempt.id &&
						oldTerminal.payload.workspacePath === binding.workspacePath &&
						oldTerminal.payload.destinationKey === p.destinationKey &&
						oldTerminal.payload.outcome === old.outcome &&
						oldTerminal.createdAt === old.stoppedAt,
					'legacy immutable predecessor stop differs',
				)
			const checkpointId = finalTarget
				? (snapshot!.metadata.claim as Record<string, unknown>).checkpointId
				: snapshot
					? reservation.payload.priorCheckpointId
					: (oldTerminal?.id ?? oldCheckpoint!.id)
			const stoppedClaim = snapshot
				? snapshot.metadata.claim
				: oldCheckpoint
					? {
							...parseProof(
								v.record(v.string(), v.any()),
								JSON.stringify(oldCheckpoint.payload.previousClaim),
								'historical-provenance-unavailable: authentic prior claim absent',
							),
							phase: 'stopped',
							checkpointId: oldCheckpoint.id,
							stopReceiptId: oldConfirmation!.id,
							humanStoppedConfirmed: true,
							humanConfirmationReceiptId: oldConfirmation!.id,
						}
					: {
							phase: 'stopped',
							executionId: predecessorId,
							invocationId: prior.payload.invocationId,
							attemptId: attempt.id,
							resourceId: args.resourceId,
							operationId: operation.id,
							revisionId: operation.revisionId,
							workspacePath: binding.workspacePath,
							destinationKey: p.destinationKey,
							stopReceiptId: oldTerminal!.id,
							checkpointId,
							originalExitObserved: old?.outcome !== 'never-launched',
							stdoutClosed: oldTerminal!.payload.stdoutClosed,
							stderrClosed: oldTerminal!.payload.stderrClosed,
						}
			requireProof(
				(snapshot === null ||
					(snapshot.state === 'held' &&
						snapshot.id === args.resourceId &&
						snapshot.path === binding.workspacePath &&
						snapshot.branch === binding.branch &&
						snapshot.changeId === operation.changeId &&
						snapshot.operationId === operation.id &&
						snapshot.metadata.destinationKey === p.destinationKey &&
						same(snapshot.metadata.workspaceBinding, binding))) &&
					prior.payload.destinationKey === p.destinationKey,
				'historical held snapshot foreign workspace/destination',
			)
			const expected = {
				resourceId: args.resourceId,
				executionId: predecessorId!,
				checkpointId: String(checkpointId),
				changeId: operation.changeId,
				operationId: operation.id,
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				revisionId: operation.revisionId,
				invocationId: String(prior.payload.invocationId),
				attemptId: attempt.id,
				workspacePath: binding.workspacePath,
				destinationKey: p.destinationKey,
			}
			const sc = parseProof(
				historicalStoppedClaimPipe,
				JSON.stringify(stoppedClaim),
				'Historical stopped claim rejected',
			)
			requireProof(
				sc.executionId === predecessorId &&
					sc.resourceId === args.resourceId &&
					sc.operationId === operation.id &&
					sc.invocationId === expected.invocationId &&
					sc.attemptId === attempt.id &&
					sc.revisionId === operation.revisionId &&
					sc.workspacePath === binding.workspacePath &&
					sc.destinationKey === p.destinationKey &&
					sc.checkpointId === expected.checkpointId &&
					(snapshot === null || snapshot.ownerInvocationId === expected.invocationId),
				'historical stopped claim differs',
			)
			let stopBoundary: ReceiptRecord
			if (old?.outcome === 'never-launched') {
				const proof = await readNeverLaunchedHistory({
					store,
					operation,
					attempt,
					execution: old,
					reservation: prior,
				})
				requireProof(
					sc.originalExitObserved === false &&
						sc.stdoutClosed === false &&
						sc.stderrClosed === false &&
						sc.stopReceiptId === proof.terminal.id &&
						sc.checkpointId === proof.terminal.id &&
						(snapshot === null ||
							same(snapshot.metadata.cessationEvidence, old.metadata.cessationEvidence)),
					'historical cessation claim differs',
				)
				stopBoundary = proof.stopped
			} else if (sc.humanStoppedConfirmed === true) {
				const checkpoint = one(
					history.filter((r) => r.id === sc.checkpointId),
					'unknown predecessor checkpoint missing/duplicate',
				)
				const confirmation = one(
					history.filter(
						(r) => r.kind === 'human-stopped-writer-confirmed' && r.payload.checkpointId === checkpoint.id,
					),
					'human predecessor confirmation missing/duplicate',
				)
				requireProof(
					isExactUnknownWriterCheckpoint(checkpoint, expected) &&
						isExactHumanConfirmationReceipt(confirmation, expected) &&
						confirmation.id === sc.humanConfirmationReceiptId &&
						sc.stopReceiptId === confirmation.id,
					'historical human confirmation differs',
				)
				stopBoundary = confirmation
			} else {
				requireProof(
					old !== null && sc.originalExitObserved && sc.stdoutClosed && sc.stderrClosed,
					'predecessor lacks acknowledged stop',
				)
				const terminal = one(
					history.filter((r) => r.kind === 'execution-terminal' && r.payload.executionId === predecessorId),
					'predecessor terminal missing/duplicate',
				)
				const t = terminal.payload
				requireProof(
					domain(terminal) &&
						t.resourceId === args.resourceId &&
						t.attemptId === attempt.id &&
						t.invocationId === expected.invocationId &&
						t.workspacePath === binding.workspacePath &&
						t.destinationKey === p.destinationKey &&
						t.stdoutClosed === true &&
						t.stderrClosed === true &&
						t.outcome === old.outcome &&
						old.stoppedAt === terminal.createdAt &&
						sc.stopReceiptId === terminal.id &&
						sc.checkpointId === terminal.id,
					'predecessor terminal differs from exact held stop',
				)
				stopBoundary = one(
					history.filter(
						(r) =>
							r.kind === 'execution-resource-stopped' &&
							(r.payload.executionId === predecessorId || r.payload.stopReceiptId === terminal.id),
					),
					'predecessor stop missing/duplicate',
				)
				requireProof(
					domain(stopBoundary) &&
						stopBoundary.payload.resourceId === args.resourceId &&
						stopBoundary.payload.executionId === predecessorId &&
						stopBoundary.payload.stopReceiptId === terminal.id &&
						stopBoundary.createdAt === terminal.createdAt,
					'predecessor Resource stop differs',
				)
			}
			if (!old) {
				const originLaunch = one(
					history.filter(
						(r) => r.kind === 'execution-launch-claimed' && r.payload.executionId === predecessorId,
					),
					'unknown origin launch missing/duplicate',
				)
				requireProof(
					domain(originLaunch) &&
						originLaunch.payload.resourceId === args.resourceId &&
						originLaunch.payload.attemptId === attempt.id &&
						originLaunch.payload.invocationId === expected.invocationId,
					'unknown input origin lacks exact original launch',
				)
			}
			if (old && old.outcome !== 'never-launched') {
				const applied = one(
					history.filter((r) => r.id === old.metadata.inputApplicationReceiptId),
					'historical-provenance-unavailable: predecessor applied input missing/duplicate',
				)
				const inputs = parseInputApplicationSnapshot(applied.payload.snapshot)
				requireProof(
					domain(applied) &&
						applied.kind === 'execution-inputs-applied' &&
						inputs !== null &&
						applied.payload.resourceId === args.resourceId &&
						applied.payload.executionId === reservations[0]!.payload.executionId &&
						inputs.snapshotKey === old.metadata.inputApplicationKey &&
						same(applied.payload.workspaceBinding, binding),
					'historical-provenance-unavailable: predecessor input origin differs',
				)
				const observations = parseProof(
					appliedInputObservationsPipe,
					JSON.stringify(old.metadata.currentAppliedInputObservations),
					'Historical input observations rejected',
				)
				const observationKey = parseProof(
					hashPipe,
					JSON.stringify(old.metadata.inputObservationKey),
					'Historical input observation key rejected',
				)
				await assertLaunchInputs({
					execution: old,
					operation,
					reservation: prior,
					receipts: history,
					applied,
					inputs,
					observations,
					inputObservationKey: observationKey,
					binding,
				})
			}
			requireProof(
				history.findIndex((r) => r.id === stopBoundary.id) > history.indexOf(prior) &&
					(finalTarget || history.findIndex((r) => r.id === stopBoundary.id) < history.indexOf(claim)),
				'continuation precedes exact original stop',
			)
			const immutableTransportValues = [
				old?.metadata.transport,
				...history
					.filter(
						(r) =>
							domain(r) &&
							r.payload.executionId === predecessorId &&
							r.payload.resourceId === args.resourceId &&
							r.payload.invocationId === prior.payload.invocationId &&
							(r.kind === 'execution-terminal' ||
								r.kind === 'execution-launch-claimed' ||
								r.kind === 'execution-writer-unknown'),
					)
					.map((r) => r.payload.transport),
			].filter((v) => v !== undefined && v !== null)
			const declarations = [...immutableTransportValues, snapshot?.metadata.transport].filter(
				(v) => v !== undefined && v !== null,
			)
			const parsed = declarations.map((value) =>
				parseProof(transportDeclarationPipe, JSON.stringify(value), 'historical transport rejected'),
			)
			const first = parsed[0]
			for (const declared of parsed)
				requireProof(
					first !== undefined &&
						declared.path === first.path &&
						declared.identity.dev === first.identity.dev &&
						declared.identity.ino === first.identity.ino &&
						(declared.finalSha256 == null ||
							parsed.every(
								(other) => other.finalSha256 == null || other.finalSha256 === declared.finalSha256,
							)),
					'conflicting immutable historical transport observations',
				)
			const boundValues = [
				old?.metadata.transport,
				...history
					.filter(
						(r) =>
							domain(r) &&
							r.kind === 'execution-terminal' &&
							r.payload.executionId === predecessorId &&
							r.payload.resourceId === args.resourceId &&
							r.payload.invocationId === prior.payload.invocationId,
					)
					.map((r) => r.payload.transport),
				...(sc.humanStoppedConfirmed === true
					? history
							.filter(
								(r) =>
									r.id === sc.checkpointId &&
									r.kind === 'execution-writer-unknown' &&
									domain(r) &&
									r.payload.executionId === predecessorId &&
									r.payload.resourceId === args.resourceId &&
									r.payload.invocationId === prior.payload.invocationId,
							)
							.map((r) => r.payload.transport)
					: []),
			]
			const value = boundValues
				.filter((v) => v !== undefined && v !== null)
				.map((value) =>
					parseProof(transportDeclarationPipe, JSON.stringify(value), 'bound historical transport rejected'),
				)
				.find((v) => v.finalSha256 != null)

			if (old?.outcome === 'never-launched') {
				const initial = await readNeverLaunchedTransport({
					execution: old,
					operation,
					workspacePath: binding.workspacePath,
					resourceTransport: snapshot?.metadata.transport,
				})
				if (initial) {
					if (
						!finalTarget &&
						reservation.payload.priorTransportObservation !== undefined &&
						reservation.payload.priorTransportObservation !== null
					)
						requireProof(
							same(reservation.payload.priorTransportObservation, initial),
							'refused prior transport observation differs',
						)
					transports.push(initial)
				}
			} else if (value !== undefined && value !== null) {
				const raw = value
				requireProof(
					path.resolve(raw.path) === raw.path &&
						path.dirname(raw.path) ===
							path.join(binding.workspacePath, '.trowel', 'executions', predecessorId) &&
						/^turn-out-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$/.test(
							path.basename(raw.path),
						),
					'old continuation transport foreign path',
				)
				requireProof(
					raw.finalSha256 != null,
					'historical-provenance-unavailable: immutable final byte proof absent',
				)
				const canonical = {
					path: raw.path,
					executionId: predecessorId,
					identity: raw.identity,
					finalSha256: raw.finalSha256,
				}
				await readPhysicalTransport(
					{
						...raw,
						sha256: raw.finalSha256,
						label: 'Old continuation transport',
						initialIdentityError: args.initialTransportErrors?.initialIdentityError,
						initialDigestError: args.initialTransportErrors?.initialDigestError,
					},
					() => {
						if (!finalTarget && reservation.payload.priorTransportObservation != null) {
							const observed = parseProof(
								canonicalTransportPipe,
								JSON.stringify(reservation.payload.priorTransportObservation),
								'Old transport consumption observation rejected',
							)
							requireProof(
								observed.path === canonical.path &&
									observed.executionId === canonical.executionId &&
									observed.identity.dev === canonical.identity.dev &&
									observed.identity.ino === canonical.identity.ino &&
									observed.finalSha256 === canonical.finalSha256,
								'old continuation differs from admitted exact prior observation',
							)
						}
					},
				)
				transports.push(canonical)
			} else
				requireProof(
					false,
					'historical-provenance-unavailable: immutable predecessor physical transport/digest absent; preserve without migration',
				)
		}
		seen.add(p.executionId)
		previousId = p.executionId
	}
	return { reservations, consumed, transports, originExecutionId: String(reservations[0]!.payload.executionId) }
}

/** Read-only recursive join. Caller supplies the independently resolved physical Repo binding. */
export async function readProducerTransportChain(args: {
	store: WorkflowStore
	candidate: CandidateRecord
	operation: OperationRecord
	workspaceBinding: ExecutionWorkspaceBinding
	currentInputs?: 'safe' | 'exact'
	initialTransportErrors?: InitialTransportErrors
}): Promise<ProducerTransportChain> {
	return args.store.withSession(() => readProducerTransportChainInSession(args))
}
async function readProducerTransportChainInSession(args: {
	store: WorkflowStore
	candidate: CandidateRecord
	operation: OperationRecord
	workspaceBinding: ExecutionWorkspaceBinding
	currentInputs?: 'safe' | 'exact'
	initialTransportErrors?: InitialTransportErrors
}): Promise<ProducerTransportChain> {
	const { store, operation, workspaceBinding: binding } = args
	requireProof(
		binding.projectRoot === store.identity.projectRoot &&
			binding.projectId === store.identity.projectId &&
			binding.storeFilePath === store.identity.filePath &&
			path.resolve(binding.workspacePath) === binding.workspacePath,
		'projection supplied foreign Repo identity',
	)
	const receipts = await store.readReceiptKinds([
		'candidate-admitted',
		'execution-resource-continuation-reserved',
		'execution-terminal',
		'execution-resource-stopped',
		'execution-attempt-consumed',
		'execution-inputs-applied',
		'execution-retained-candidate-bound',
		'failure-attempt-planned',
		'assessment-admitted',
		'finding-recorded',
		'worktree-inputs-created',
		'execution-launch-claimed',
	])
	const visited = new Set<string>(),
		executionIds = new Set<string>(),
		resourceIds = new Set<string>(),
		paths = new Set<string>(),
		identities = new Set<string>()
	const nodes: ProducerChainNode[] = []
	const bound = (receipt: ReceiptRecord, kind: string): void =>
		requireProof(
			receipt.kind === kind &&
				receipt.changeId === operation.changeId &&
				receipt.operationId === operation.id &&
				receipt.sourceId === operation.expectedSource &&
				receipt.baseId === operation.expectedBase,
			`${kind} foreign immutable Operation source/base`,
		)
	const receiptById = (receiptId: string, kind: string): ReceiptRecord => {
		const row = one(
			receipts.filter((row) => row.id === receiptId),
			`${kind} missing/duplicate receipt`,
		)
		bound(row, kind)
		return row
	}
	const visit = async (candidate: CandidateRecord): Promise<void> => {
		requireProof(!visited.has(candidate.id), 'cycle/duplicate Candidate edge')
		visited.add(candidate.id)
		requireProof(
			candidate.changeId === operation.changeId &&
				candidate.operationId === operation.id &&
				candidate.revisionId === operation.revisionId &&
				candidate.baseSha === operation.expectedBase,
			'Candidate foreign Operation/Revision/base',
		)
		const admission = one(
			receipts.filter((row) => row.kind === 'candidate-admitted' && row.payload.candidateId === candidate.id),
			'Candidate admission missing/duplicate',
		)
		bound(admission, 'candidate-admitted')
		const proof = parseProof(
			candidateProofPipe,
			JSON.stringify(admission.payload),
			'Producer Candidate proof rejected',
		)
		const producerExecution = one(
			await store.readRecordsById(executionSchema, proof.executionId),
			'producer Execution missing/duplicate',
		)
		const releasedProjection = one(
			await store.readRecordsById(resourceSchema, proof.resourceId),
			'stopped Resource missing/duplicate',
		)
		const historicalContinuations = receipts.filter(
			(r) =>
				r.kind === 'execution-resource-continuation-reserved' &&
				r.payload.priorExecutionId === producerExecution.id &&
				r.payload.resourceId === releasedProjection.id,
		)
		let resource = releasedProjection
		if (resource.executionId !== producerExecution.id) {
			const continuation = one(historicalContinuations, 'historical producer Resource snapshot missing/duplicate')
			bound(continuation, 'execution-resource-continuation-reserved')
			resource = parseProof(
				resourcePipe,
				JSON.stringify(continuation.payload.priorResourceSnapshot),
				'Historical producer Resource snapshot rejected',
			)
		}
		const execution = producerExecution
		const attempt = one(
			await store.readRecordsById(attemptSchema, proof.attemptId),
			'producer Attempt missing/duplicate',
		)
		const metadata = parseProof(
			producerMetadataPipe,
			JSON.stringify(execution.metadata),
			'Producer Execution proof rejected',
		)
		const owned = parseProof(
			resourceMetadataPipe,
			JSON.stringify(resource.metadata),
			'Producer stopped Resource proof rejected',
		)
		requireProof(
			!executionIds.has(execution.id) && !resourceIds.has(resource.id),
			'duplicate producer Execution/Resource edge',
		)
		executionIds.add(execution.id)
		resourceIds.add(resource.id)
		requireProof(
			proof.candidateId === candidate.id &&
				proof.revisionId === operation.revisionId &&
				proof.workspacePath === binding.workspacePath &&
				proof.branch === binding.branch &&
				proof.destinationKey === owned.destinationKey,
			'Candidate receipt foreign workspace/revision/destination',
		)
		requireProof(
			execution.changeId === operation.changeId &&
				execution.operationId === operation.id &&
				execution.revisionId === operation.revisionId &&
				execution.attempt === attempt.ordinal &&
				execution.outcome === 'completed:ready' &&
				execution.stoppedAt !== null &&
				metadata.attemptId === attempt.id &&
				metadata.resourceId === resource.id &&
				metadata.candidateId === candidate.id &&
				metadata.invocationId === proof.invocationId &&
				metadata.candidateSourceKey === proof.candidateSourceKey,
			'Execution foreign Candidate/Attempt/outcome',
		)
		requireProof(
			attempt.changeId === operation.changeId &&
				attempt.operationId === operation.id &&
				BigInt(attempt.ordinal) <= BigInt(operation.attemptCount),
			'Attempt foreign/unconsumed ordinal',
		)
		requireProof(
			resource.changeId === operation.changeId &&
				resource.operationId === operation.id &&
				resource.executionId === execution.id &&
				resource.state === 'released' &&
				resource.path === binding.workspacePath &&
				resource.branch === binding.branch &&
				resource.ownerInvocationId === metadata.invocationId &&
				same(owned.workspaceBinding, binding) &&
				same(metadata.workspaceBinding, binding),
			'Resource foreign/unstopped physical Repo binding',
		)
		const claim = owned.claim
		requireProof(
			claim.resourceId === resource.id &&
				claim.operationId === operation.id &&
				claim.executionId === execution.id &&
				claim.attemptId === attempt.id &&
				claim.revisionId === operation.revisionId &&
				claim.invocationId === metadata.invocationId &&
				claim.workspacePath === binding.workspacePath &&
				claim.destinationKey === proof.destinationKey,
			'stopped claim foreign domain identity',
		)
		const terminal = receiptById(claim.stopReceiptId, 'execution-terminal')
		requireProof(
			receipts.filter((row) => row.kind === 'execution-terminal' && row.payload.executionId === execution.id)
				.length === 1,
			'duplicate terminal edge',
		)
		const terminalProof = parseProof(
			terminalPipe,
			JSON.stringify(terminal.payload),
			'Producer terminal proof rejected',
		)
		requireProof(
			terminalProof.executionId === execution.id &&
				terminalProof.resourceId === resource.id &&
				terminalProof.attemptId === attempt.id &&
				terminalProof.invocationId === metadata.invocationId &&
				terminalProof.workspacePath === binding.workspacePath &&
				terminalProof.destinationKey === proof.destinationKey &&
				terminalProof.candidateId === candidate.id &&
				terminalProof.stoppedAt === execution.stoppedAt &&
				terminal.createdAt === execution.stoppedAt &&
				terminalProof.candidateSourceKey === proof.candidateSourceKey,
			'terminal does not join exact producer/closed streams/source',
		)
		const stopped = one(
			receipts.filter(
				(row) =>
					row.kind === 'execution-resource-stopped' &&
					row.payload.resourceId === resource.id &&
					row.payload.executionId === execution.id,
			),
			'stopped Resource receipt missing/duplicate',
		)
		bound(stopped, 'execution-resource-stopped')
		const stoppedProof = parseProof(
			stoppedPipe,
			JSON.stringify(stopped.payload),
			'Producer stopped transition rejected',
		)
		requireProof(
			stoppedProof.stopReceiptId === terminal.id &&
				stoppedProof.candidateId === candidate.id &&
				stoppedProof.sourceKey === proof.sourceAfterKey,
			'stopped receipt foreign terminal/Candidate/source',
		)
		requireProof(
			stoppedProof.executionId === execution.id && stoppedProof.resourceId === resource.id,
			'stopped transition foreign execution/resource',
		)
		const originalConsumed = one(
			receipts.filter((row) => row.kind === 'execution-attempt-consumed' && row.payload.attemptId === attempt.id),
			'consumed Attempt missing/duplicate',
		)
		bound(originalConsumed, 'execution-attempt-consumed')
		const consumption = parseProof(
			consumptionPipe,
			JSON.stringify(originalConsumed.payload),
			'Producer consumption rejected',
		)
		requireProof(
			consumption.attemptId === attempt.id &&
				consumption.ordinal === attempt.ordinal &&
				consumption.priorExecutionId === null,
			'consumption foreign ordinal/entry',
		)
		const applied = receiptById(owned.inputApplicationReceiptId, 'execution-inputs-applied')
		const input = parseProof(inputPipe, JSON.stringify(applied.payload), 'Producer applied-input proof rejected')
		const inputs = parseInputApplicationSnapshot(input.snapshot)
		requireProof(inputs !== null, 'applied input snapshot invalid hash/schema')
		requireProof(
			new Set(inputs.configuredSelection).size === inputs.configuredSelection.length,
			'duplicate copied-input provenance entries',
		)
		requireProof(
			input.executionId === owned.inputApplicationExecutionId &&
				input.resourceId === resource.id &&
				same(input.workspaceBinding, binding) &&
				input.snapshotKey === inputs.snapshotKey &&
				inputs.snapshotKey === owned.inputApplicationKey &&
				inputs.workspacePath === binding.workspacePath &&
				inputs.changeId === operation.changeId &&
				inputs.branch === binding.branch &&
				same(inputs.configuredSelection, resource.inventory) &&
				same(
					inputs.entries.map((entry) => entry.entry),
					inputs.configuredSelection,
				) &&
				inputs.entries.every((entry) => entry.status === 'applied'),
			'applied input snapshot foreign execution/resource/inventory',
		)
		requireProof(
			proof.inputApplicationReceiptId === applied.id &&
				metadata.inputApplicationReceiptId === applied.id &&
				terminalProof.inputApplicationReceiptId === applied.id &&
				proof.inputApplicationKey === inputs.snapshotKey &&
				metadata.inputApplicationKey === inputs.snapshotKey &&
				terminalProof.inputApplicationKey === inputs.snapshotKey &&
				metadata.inputApplicationExecutionId === input.executionId &&
				metadata.inputObservationKey === proof.inputObservationKey &&
				terminalProof.inputObservationKey === proof.inputObservationKey &&
				hash(metadata.currentAppliedInputObservations) === proof.inputObservationKey &&
				metadata.currentAppliedInputObservations.every((item) => item.status === 'present') &&
				same(
					metadata.currentAppliedInputObservations.map((item) => item.entry),
					inputs.configuredSelection,
				),
			'input observation/receipt identity disagrees across producer evidence',
		)
		const ancestry = await readAttemptContinuationHistory({
			store,
			operation,
			attempt,
			executionId: execution.id,
			resourceId: resource.id,
			binding,
			initialTransportErrors: args.initialTransportErrors,
		})
		const consumed = ancestry.consumed
		const reservation = ancestry.reservations[ancestry.reservations.length - 1]!
		requireProof(
			input.executionId === ancestry.originExecutionId,
			'input origin is not the actual original consumption/reservation',
		)
		await assertLaunchInputs({
			execution,
			operation,
			reservation,
			receipts,
			applied,
			inputs,
			observations: metadata.currentAppliedInputObservations,
			inputObservationKey: proof.inputObservationKey,
			binding,
		})
		const continued = ancestry.reservations.length > 1
		const originExecutionId = ancestry.originExecutionId
		const entryRows = receipts.filter(
			(row) => row.kind === 'execution-retained-candidate-bound' && row.payload.executionId === originExecutionId,
		)
		const originExecution = await store.read(executionSchema, originExecutionId)
		const originMetadata = originExecution?.metadata ?? {}
		let retainedSourceAfter: SourceStateObservation | undefined
		let entryReceipt: ReceiptRecord | null = null,
			planReceipt: ReceiptRecord | null = null
		let startedSourceSha = operation.expectedSource
		requireProof(startedSourceSha !== null, 'producer has no original admitted source')
		if (
			proof.retainedCandidateId !== undefined ||
			proof.retainedPlanId !== undefined ||
			metadata.retainedCandidateId !== undefined ||
			metadata.retainedPlanId !== undefined ||
			entryRows.length > 0
		) {
			entryReceipt = one(entryRows, 'retained entry missing/duplicate')
			bound(entryReceipt, 'execution-retained-candidate-bound')
			const entry = parseProof(entryPipe, JSON.stringify(entryReceipt.payload), 'Retained entry chain rejected')
			const preceding = one(
				await store.readRecordsById(candidateSchema, entry.candidateId),
				'preceding Candidate missing/duplicate',
			)
			const entryOrigin = ancestry.reservations[0]!.payload
			requireProof(
				(continued
					? proof.retainedCandidateId === undefined && metadata.retainedCandidateId === undefined
					: proof.retainedCandidateId === preceding.id &&
						metadata.retainedCandidateId === preceding.id &&
						proof.retainedPlanId === entry.planId &&
						metadata.retainedPlanId === entry.planId) &&
					entry.executionId === originExecutionId &&
					entry.resourceId === resource.id &&
					entry.attemptId === attempt.id &&
					entry.invocationId === entryOrigin.invocationId &&
					entry.retainedSourceSha === preceding.sourceSha &&
					(continued ||
						(entry.inputObservationKey === proof.inputObservationKey &&
							same(entry.currentAppliedInputObservations, metadata.currentAppliedInputObservations))),
				'retained entry disagrees with actual producer/Candidate/inputs',
			)
			await visit(preceding)
			const previous = nodes[nodes.length - 1]!
			requireProof(
				entry.producerExecutionId === previous.execution.id &&
					entry.producerResourceId === previous.resource.id &&
					entry.producerTerminalReceiptId === previous.terminalReceipt.id &&
					entry.candidateReceiptId === previous.candidateReceipt.id &&
					entry.retainedSourceKey === previous.candidateReceipt.payload.candidateSourceKey &&
					BigInt(attempt.ordinal) === BigInt(previous.attempt.ordinal) + 1n &&
					proof.destinationKey === previous.candidateReceipt.payload.destinationKey,
				'retained edge foreign preceding producer/ordinal/destination',
			)
			retainedSourceAfter = parseProof(
				sourcePipe,
				JSON.stringify(previous.execution.metadata.sourceAfter),
				'Predecessor source projection rejected',
			)
			const canonical = nodes.flatMap((node) => [...node.priorTransports, node.transport])
			requireProof(
				same(entry.retainedTransports, canonical) &&
					(continued ||
						(same(proof.retainedTransports, canonical) && same(metadata.retainedTransports, canonical))),
				'declared transport list differs from independently joined history',
			)
			requireProof(
				input.retainedAppliedReceiptId === previous.appliedReceipt.id &&
					input.retainedCandidateId === preceding.id &&
					input.retainedInputObservationKey === entry.inputObservationKey &&
					entry.originalAppliedReceiptId === previous.appliedReceipt.id &&
					input.creationReceiptId === previous.creationReceiptId &&
					entry.creationReceiptId === previous.creationReceiptId &&
					same(inputs, previous.inputs) &&
					input.executionId === originExecutionId,
				'retained applied-input edge does not reach exact original creation',
			)
			planReceipt = receiptById(entry.planId, 'failure-attempt-planned')
			const plan = parseProof(planPipe, JSON.stringify(planReceipt.payload), 'Retained plan chain rejected')
			const rework = plan.kind === 'rework'
			requireProof(
				receipts.filter((row) => row.kind === 'failure-attempt-planned' && row.payload.attemptId === attempt.id)
					.length === 1 &&
					plan.planId === planReceipt.id &&
					plan.attemptId === attempt.id &&
					plan.episodeId === entry.episodeId &&
					plan.episodeId === (rework ? attempt.reworkEpisodeId : attempt.recoveryEpisodeId) &&
					plan.changeId === operation.changeId &&
					plan.operationId === operation.id &&
					plan.revisionId === operation.revisionId &&
					plan.ordinal === attempt.ordinal &&
					plan.budget === attempt.budget &&
					plan.grantId === attempt.grantId &&
					(rework ? attempt.recoveryEpisodeId === null : attempt.reworkEpisodeId === null) &&
					plan.failure.candidateId === preceding.id &&
					plan.failure.revisionId === preceding.revisionId &&
					plan.failure.sourceSha === preceding.sourceSha,
				'plan foreign actual Attempt/preceding Candidate',
			)
			const assessment = await store.read(assessmentSchema, entry.assessmentId)
			const assessmentReceipt = one(
				receipts.filter((row) => row.id === entry.assessmentReceiptId),
				'classifier admission missing/duplicate',
			)
			requireProof(
				assessmentReceipt.kind === 'assessment-admitted' &&
					assessmentReceipt.changeId === operation.changeId &&
					assessmentReceipt.operationId === operation.id &&
					assessmentReceipt.sourceId === preceding.sourceSha &&
					assessmentReceipt.baseId === preceding.baseSha,
				'classifier admission foreign Candidate source/base',
			)
			if (rework) {
				const { readOriginalFindingEvidence } = await import('./findings.ts')
				const finding = await readOriginalFindingEvidence({
					store,
					changeId: operation.changeId,
					operationId: operation.id,
					findingId: entry.findingId!,
				})
				const originals = receipts.filter(
					(row) => row.kind === 'finding-recorded' && row.payload.findingId === entry.findingId,
				)
				const report = parseWorkflowReport('audit', JSON.stringify(assessment?.report))
				requireProof(
					plan.failure.kind === 'finding' &&
						plan.failure.id === entry.findingId &&
						finding !== undefined &&
						originals.length === 1 &&
						originals[0]!.payload.assessmentId === entry.assessmentId &&
						originals[0]!.changeId === operation.changeId &&
						originals[0]!.operationId === operation.id &&
						finding.payload.candidateId === preceding.id &&
						finding.payload.sourceKey === entry.retainedSourceKey &&
						assessment !== null &&
						assessment.role === 'audit' &&
						assessment.changeId === operation.changeId &&
						assessment.operationId === operation.id &&
						assessment.candidateId === preceding.id &&
						assessment.sourceKey === entry.retainedSourceKey &&
						assessmentReceipt.payload.assessmentId === assessment.id &&
						same(assessmentReceipt.payload.report, assessment.report) &&
						'findings' in report &&
						report.findings.some(
							(item) =>
								item.title === finding!.payload.title &&
								item.detail === finding!.payload.detail &&
								same(item.paths, finding!.payload.paths),
						),
					'retained rework has no exact immutable Audit Finding authority',
				)
			} else {
				const gate = await store.read(gateSchema, plan.failure.id)
				requireProof(
					assessment !== null &&
						gate !== null &&
						assessment.role === 'classifier' &&
						assessment.changeId === operation.changeId &&
						assessment.operationId === operation.id &&
						assessment.candidateId === preceding.id &&
						assessment.sourceKey === entry.retainedSourceKey &&
						assessmentReceipt.payload.assessmentId === assessment.id &&
						assessmentReceipt.payload.candidateId === preceding.id &&
						assessmentReceipt.payload.sourceKey === entry.retainedSourceKey &&
						same(assessmentReceipt.payload.report, assessment.report) &&
						gate.changeId === operation.changeId &&
						gate.candidateId === preceding.id &&
						gate.sourceKey === entry.retainedSourceKey &&
						gate.status === 'failed',
					'plan assessment/Gate references foreign history',
				)
				const classifier = parseProof(
					classifierContextPipe,
					JSON.stringify(assessmentReceipt.payload),
					'Historical classifier context rejected',
				)
				const report = parseWorkflowReport('classifier', JSON.stringify(assessment!.report))
				const gateExecution = (await readHistoricalFailedGate({ store, gateId: gate!.id, producer: previous }))
					.execution
				const target = classifier.context.scope.gate
				requireProof(
					hash(classifier.context) === classifier.contextKey &&
						same(target.policy, gate!.policy) &&
						target.policyKey === hash(gate!.policy) &&
						target.gateCreatedAt === gate!.createdAt,
					'historical classifier context key/policy differs from exact Gate',
				)
				requireProof(
					classifier.executionId === previous.execution.id &&
						classifier.resourceId === previous.resource.id &&
						classifier.workspacePath === binding.workspacePath &&
						classifier.candidateId === preceding.id &&
						classifier.sourceKey === entry.retainedSourceKey &&
						classifier.context.revisionId === operation.revisionId &&
						classifier.revisionId === operation.revisionId &&
						classifier.context.changeId === operation.changeId &&
						classifier.context.operationId === operation.id &&
						classifier.context.candidateId === preceding.id &&
						classifier.context.candidateSha === preceding.sourceSha &&
						classifier.context.baseSha === preceding.baseSha &&
						classifier.context.sourceKey === entry.retainedSourceKey &&
						classifier.context.scope.gateId === gate!.id &&
						classifier.context.scope.phase === gate!.step &&
						target.phase === gate!.step &&
						target.executionId === gateExecution.id &&
						target.candidateId === preceding.id &&
						target.operationId === operation.id &&
						target.changeId === operation.changeId &&
						target.revisionId === operation.revisionId &&
						target.sourceKey === entry.retainedSourceKey &&
						target.baseSha === preceding.baseSha &&
						target.inputKey === gate!.inputKey &&
						gateExecution.operationId === operation.id &&
						gateExecution.changeId === operation.changeId &&
						gateExecution.revisionId === operation.revisionId &&
						gateExecution.metadata.candidateId === preceding.id &&
						gateExecution.metadata.sourceKey === entry.retainedSourceKey &&
						gateExecution.outcome === 'failed' &&
						'cause' in report &&
						report.cause === 'gate' &&
						report.proposal === 'repair' &&
						report.evidence.length === 2 &&
						report.evidence.includes(`gate:${gate!.id}`) &&
						report.evidence.includes(`execution:${gateExecution.id}`),
					'historical classifier/plan is not bound to exact preceding Gate and producer',
				)
			}
			startedSourceSha = preceding.sourceSha
		} else {
			requireProof(
				proof.retainedPlanId === undefined &&
					metadata.retainedPlanId === undefined &&
					(continued
						? same(proof.retainedTransports, ancestry.transports) &&
							same(metadata.retainedTransports, ancestry.transports)
						: proof.retainedTransports === undefined && metadata.retainedTransports === undefined) &&
					input.retainedAppliedReceiptId === undefined &&
					input.retainedCandidateId === undefined &&
					input.retainedInputObservationKey === undefined,
				'unproved retained metadata/input edge',
			)
			if (input.creationReceiptId === null)
				requireProof(
					inputs.boundary === 'explicit-empty-selection' &&
						inputs.entries.length === 0 &&
						inputs.configuredSelection.length === 0,
					'manufactured empty input provenance',
				)
			else {
				const creation = receiptById(input.creationReceiptId, 'worktree-inputs-created')
				const created = parseProof(
					creationPipe,
					JSON.stringify(creation.payload),
					'Original copied-input creation rejected',
				)
				requireProof(
					inputs.boundary === 'worktree-creation' &&
						created.snapshotKey === inputs.snapshotKey &&
						same(created.workspaceBinding, binding) &&
						same(parseInputApplicationSnapshot(created.snapshot), inputs),
					'copied inputs differ from actual original worktree creation',
				)
			}
		}
		if (continued && !entryReceipt)
			requireProof(
				input.retainedAppliedReceiptId === undefined && input.retainedCandidateId === undefined,
				'normal continuation has an unproved retained input origin',
			)
		for (const priorTransport of ancestry.transports) {
			requireProof(
				!paths.has(priorTransport.path) && !identities.has(JSON.stringify(priorTransport.identity)),
				'duplicate/conflicting predecessor transport',
			)
			paths.add(priorTransport.path)
			identities.add(JSON.stringify(priorTransport.identity))
		}
		const transport = await readProducerTransport({
			value: owned.transport,
			execution,
			operation,
			workspacePath: binding.workspacePath,
			initialTransportErrors: args.initialTransportErrors,
		})
		requireProof(
			!paths.has(transport.path) && !identities.has(JSON.stringify(transport.identity)),
			'duplicate/conflicting transport path/dev/ino',
		)
		paths.add(transport.path)
		identities.add(JSON.stringify(transport.identity))
		const inherited = [
			...nodes.flatMap((node) => [...node.priorTransports, node.transport]),
			...ancestry.transports,
		]
		if (continued)
			requireProof(
				same(proof.retainedTransports, inherited) && same(metadata.retainedTransports, inherited),
				'continuation transports differ from exact ancestry',
			)
		const exemptions = producerTransportExemptions([...inherited, transport]).map((item) => ({
			...item,
			path: path.relative(binding.workspacePath, item.path),
		}))
		if (continued) startedSourceSha = metadata.sourceBefore.head
		if (retainedSourceAfter && !continued) {
			const priorProjection = {
				...metadata.sourceBefore,
				transportExemptions: metadata.sourceBefore.transportExemptions.filter(
					(item) => item.executionId !== execution.id,
				),
			}
			requireProof(
				same(priorProjection, retainedSourceAfter) &&
					sourceStateKey(priorProjection) === entryReceipt!.payload.retainedSourceKey,
				'retained sourceBefore projection differs from authenticated predecessor sourceAfter/key',
			)
		}
		if (continued && retainedSourceAfter && originMetadata.sourceBefore !== undefined) {
			const originSource = parseProof(
				sourcePipe,
				JSON.stringify(originMetadata.sourceBefore),
				'Retained continuation origin source rejected',
			)
			const priorProjection = {
				...originSource,
				transportExemptions: originSource.transportExemptions.filter(
					(item) => item.executionId !== originExecutionId,
				),
			}
			requireProof(
				same(priorProjection, retainedSourceAfter) &&
					sourceStateKey(priorProjection) === entryReceipt!.payload.retainedSourceKey,
				'continued retained origin sourceBefore differs from predecessor',
			)
		}
		requireProof(
			metadata.sourceBefore.head === startedSourceSha &&
				metadata.sourceBefore.headRef === operation.sourceRef &&
				metadata.sourceAfter.head === candidate.sourceSha &&
				metadata.sourceAfter.headRef === operation.sourceRef &&
				same(metadata.sourceBefore.transportExemptions, exemptions) &&
				same(metadata.sourceAfter.transportExemptions, exemptions) &&
				sourceStateKey(metadata.sourceBefore) === proof.sourceBeforeKey &&
				sourceStateKey(metadata.sourceAfter) === proof.sourceAfterKey &&
				metadata.sourceComparison.beforeKey === proof.sourceBeforeKey &&
				metadata.sourceComparison.afterKey === proof.sourceAfterKey &&
				proof.sourceAfterKey === proof.candidateSourceKey &&
				metadata.sourceAfter.dirtyPaths.length === 0 &&
				metadata.sourceAfter.untracked.length === 0,
			'source observation/key is not bound to actual started Candidate and canonical transports',
		)
		nodes.push({
			candidate,
			execution,
			resource,
			attempt,
			candidateReceipt: admission,
			terminalReceipt: terminal,
			stoppedReceipt: stopped,
			consumedReceipt: consumed,
			appliedReceipt: applied,
			creationReceiptId: input.creationReceiptId,
			inputs,
			inputObservations: metadata.currentAppliedInputObservations,
			inputObservationKey: proof.inputObservationKey,
			transport,
			startedSourceSha,
			entryReceipt,
			planReceipt,
			priorTransports: ancestry.transports,
		})
	}
	const persistedCandidate = one(
		await store.readRecordsById(candidateSchema, args.candidate.id),
		'current Candidate missing/duplicate',
	)
	requireProof(
		same(persistedCandidate, args.candidate),
		'current Candidate differs from persisted producer selection',
	)
	await visit(persistedCandidate)
	const current = nodes[nodes.length - 1]!
	const observed = await observeAppliedInputContents(current.inputs)
	requireProof(
		observed.every((item) => item.status === 'present'),
		'current copied inputs missing/unsafe',
	)
	if (args.currentInputs === 'exact')
		requireProof(same(observed, current.inputObservations), 'current copied input observations changed')
	// Preserve canonical key bytes for existing non-continuation history. New
	// prior transport authority is included only when that ancestry actually exists.
	const keyedNodes = nodes.map(({ priorTransports, ...node }) =>
		priorTransports.length ? { ...node, priorTransports } : node,
	)
	return {
		nodes,
		transports: nodes.flatMap((node) => [...node.priorTransports, node.transport]),
		key: hash(keyedNodes),
	}
}
