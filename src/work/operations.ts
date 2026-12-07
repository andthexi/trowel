import { createHash, randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { PipeError, v } from 'valleyed'

import { loadConfig, pathForProject, resolveStoragePath } from '../config/config.ts'
import {
	candidateSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	failureEpisodeSchema,
	gateSchema,
	grantSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	attemptSchema,
	validateStoredRecord,
	type CandidateRecord,
	type ChangeRecord,
	type DecisionRecord,
	type ExecutionRecord,
	type GateRecord,
	type OperationRecord,
	type ProposalRecord,
	type ReceiptRecord,
	type ResourceRecord,
	type RevisionRecord,
	type SliceRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { listCurrentFindings } from './findings.ts'
import { assertCurrentCandidateGate, gatePhases, type GatePhase } from './gates.ts'
import {
	authenticateRevisionProposal,
	createRevisionSnapshot,
	hasUnchangedOperationRevision,
	isCurrentOperationRevision,
	validateBlockerGraph,
	type BlockerGraphInput,
	type RevisionProposalBinding,
	type RevisionSnapshot,
} from './revisions.ts'

/** Immutable host-selected context used for every native checkpoint admission. */
export type OperationGateContext = Readonly<{
	changeId: string
	projectRoot: string
	workspace: string
	attemptId: string
	step: GatePhase
	gateId: string
	candidateId: string
}>

const operationGateContextValidator = v.compile(
	v.merge(
		v.record(
			v.in(['changeId', 'projectRoot', 'workspace', 'attemptId', 'step', 'gateId', 'candidateId'] as const),
			v.any(),
		),
		v.object({
			changeId: v.string(),
			projectRoot: v.string(),
			workspace: v.string(),
			attemptId: attemptSchema.fields.id.pipe,
			step: v.in(gatePhases),
			gateId: gateSchema.fields.id.pipe,
			candidateId: candidateSchema.fields.id.pipe,
		}),
	),
)
function validateGateContext(value: unknown): OperationGateContext {
	const result = operationGateContextValidator(value)
	if (result instanceof PipeError) throw new Error('Host-selected Gate context is malformed.')
	return Object.freeze(result)
}

export type CurrentOperationHold = Readonly<{
	operationId: string
	proposalId: string | null
	resourceId: string | null
	reason:
		| 'pending-revision-proposal'
		| 'operation-approval'
		| 'operation-control'
		| 'operation-status'
		| 'stale-revision'
		| 'active-resource'
		| 'invalid-scope'
	detail: string
	proposalBindingId?: string | null
}>

export type ActionableOperationSelection = Readonly<{
	operation: OperationRecord | null
	holds: readonly CurrentOperationHold[]
}>

export type CurrentOperationAdmission = Readonly<{
	change: ChangeRecord
	revision: RevisionRecord
	candidate: CandidateRecord
	slices: readonly SliceRecord[]
	latestGates: readonly GateRecord[]
	gateContext: OperationGateContext
}>

export type OperationAuthorizationEvidence = Readonly<{
	receipts: readonly ReceiptRecord[]
	decisions: readonly DecisionRecord[]
	revisions?: readonly RevisionRecord[]
	proposals?: readonly ProposalRecord[]
}>

export type OperationRevisionContext = Readonly<{
	change: ChangeRecord
	currentRevision: RevisionRecord | null
	currentSlices: readonly SliceRecord[]
	revisions?: readonly RevisionRecord[]
}>

const acceptedSlicePayloadPipe = v.compile(
	v.merge(
		v.record(
			v.in(['sliceId', 'revisionId', 'operationId', 'candidateId', 'checkpointId', 'decisionId'] as const),
			v.any(),
		),
		v.object({
			sliceId: sliceSchema.pkField.pipe,
			revisionId: revisionSchema.pkField.pipe,
			operationId: operationSchema.pkField.pipe,
			candidateId: candidateSchema.pkField.pipe,
			checkpointId: receiptSchema.pkField.pipe,
			decisionId: decisionSchema.pkField.pipe,
		}),
	),
	{ allErrors: true },
)

/** Code-owned integration consumers supply exact current acceptance, never closure timestamps. */
export function selectAcceptedSliceIds(args: {
	changeId: string
	revisionId: string
	operations: readonly OperationRecord[]
	receipts: readonly ReceiptRecord[]
	decisions: readonly DecisionRecord[]
}): ReadonlySet<string> {
	const accepted = new Set<string>()
	const rows = args.receipts.filter((row) => row.kind === 'slice-accepted' && row.changeId === args.changeId)
	for (const receipt of rows) {
		const payload = acceptedSlicePayloadPipe(receipt.payload)
		if (payload instanceof PipeError || payload.revisionId !== args.revisionId) continue
		const operation = args.operations.find(
			(row) => row.id === payload.operationId && row.changeId === args.changeId,
		)
		const decisions = args.decisions.filter(
			(row) => row.id === payload.decisionId || row.checkpointId === payload.checkpointId,
		)
		const checkpoint = args.receipts.find((row) => row.id === payload.checkpointId)
		if (
			!operation ||
			operation.revisionId !== args.revisionId ||
			!operation.sliceIds.includes(payload.sliceId) ||
			receipt.operationId !== operation.id ||
			receipt.sourceId !== operation.expectedSource ||
			receipt.baseId !== operation.expectedBase ||
			rows.filter((row) => row.payload.sliceId === payload.sliceId && row.payload.revisionId === args.revisionId)
				.length !== 1 ||
			decisions.length !== 1 ||
			decisions[0]!.changeId !== args.changeId ||
			decisions[0]!.disposition !== 'approved' ||
			!checkpoint ||
			checkpoint.kind !== 'operation-checkpoint' ||
			checkpoint.payload.digest !== decisions[0]!.digest
		)
			continue
		try {
			const binding = validateCheckpointBinding(checkpoint.payload.binding)
			const marker = approvalCheckpointMarkerValidator(operation.metadata.approvalCheckpoint)
			if (
				!(marker instanceof PipeError) &&
				marker.disposition === 'approved' &&
				marker.decisionId === payload.decisionId &&
				binding.candidate.id === payload.candidateId &&
				hasBackedOperationApproval(operation, marker, args)
			)
				accepted.add(payload.sliceId)
		} catch {
			/* Unproven acceptance remains held. */
		}
	}
	return accepted
}

/** Pure current holds derived from actual persisted Proposal, Operation and Resource records. */
export function selectCurrentOperationHolds(args: {
	changeId: string
	activeRevisionId: string | null
	operations: readonly OperationRecord[]
	proposals: readonly ProposalRecord[]
	resources: readonly ResourceRecord[]
	authorizationEvidence?: OperationAuthorizationEvidence
	revisionContext?: OperationRevisionContext
	sliceScope?: { changeId: string; revisionId: string; graph: BlockerGraphInput }
}): readonly CurrentOperationHold[] {
	const holds: CurrentOperationHold[] = []
	let knownSliceIds: Set<string> | null = null
	if (args.sliceScope?.changeId === args.changeId && args.sliceScope.revisionId === args.activeRevisionId) {
		try {
			knownSliceIds = new Set(validateBlockerGraph(args.sliceScope.graph).map((node) => node.id))
		} catch {
			/* Unknown scope conservatively holds. */
		}
	}
	const proposals = args.proposals.filter((proposal) => proposal.changeId === args.changeId)
	const proposalStates: Array<{
		proposal: ProposalRecord
		state: 'pending' | 'rejected' | 'historical-rejected' | 'approved-pending-activation' | 'activated' | 'invalid'
		impact: RevisionProposalBinding['impact'] | null
		bindingKey: string | null
		reason: string | null
	}> = proposals.map((proposal) => {
		if (!args.revisionContext || args.authorizationEvidence === undefined)
			return {
				proposal,
				state: 'invalid' as const,
				impact: null,
				bindingKey: null,
				reason: 'Proposal authority evidence is unavailable.',
			}
		let snapshot: RevisionSnapshot | null = null
		try {
			if (
				args.revisionContext.change.id === args.changeId &&
				args.revisionContext.change.activeRevisionId === args.activeRevisionId &&
				args.revisionContext.currentSlices.every((slice) => slice.changeId === args.changeId)
			)
				snapshot = createRevisionSnapshot(
					args.revisionContext.change,
					args.revisionContext.currentSlices,
					args.revisionContext.currentRevision ?? undefined,
				)
		} catch {
			/* malformed current scope remains change-wide held */
		}
		return {
			proposal,
			...authenticateRevisionProposal({
				proposal,
				currentRevision: args.revisionContext.currentRevision,
				revisions: args.revisionContext.revisions,
				proposals: args.proposals,
				currentRevisionId: args.activeRevisionId,
				currentSnapshot: snapshot,
				receipts: args.authorizationEvidence.receipts,
				decisions: args.authorizationEvidence.decisions,
			}),
		}
	})
	const resourcesByOperation = new Map<string, ResourceRecord[]>()
	for (const resource of args.resources) {
		if (resource.changeId !== args.changeId || resource.state === 'released') continue
		const list = resourcesByOperation.get(resource.operationId) ?? []
		list.push(resource)
		resourcesByOperation.set(resource.operationId, list)
	}

	for (const operation of args.operations) {
		if (operation.changeId !== args.changeId) continue
		if (
			operation.revisionId !== args.activeRevisionId &&
			!hasCurrentOperationRevision({
				operation,
				activeRevisionId: args.activeRevisionId,
				receipts: args.authorizationEvidence?.receipts ?? [],
				decisions: args.authorizationEvidence?.decisions ?? [],
				revisions: args.revisionContext?.revisions ?? [],
				proposals: args.proposals,
			})
		)
			holds.push(
				Object.freeze({
					operationId: operation.id,
					proposalId: null,
					resourceId: null,
					reason: 'stale-revision',
					detail: 'Operation revision differs from current active revision.',
				}),
			)
		const operationScope = new Set(operation.sliceIds)
		if (
			operationScope.size > 0 &&
			(knownSliceIds === null || [...operationScope].some((id) => !knownSliceIds.has(id)))
		)
			holds.push(
				Object.freeze({
					operationId: operation.id,
					proposalId: null,
					resourceId: null,
					reason: 'invalid-scope',
					detail: 'Operation Slice scope is not known in the current Change revision.',
				}),
			)
		for (const { proposal, state, impact, bindingKey } of proposalStates) {
			if (state === 'rejected' || state === 'historical-rejected' || state === 'activated') continue
			if (
				(state !== 'pending' && state !== 'approved-pending-activation') ||
				proposal.expectedRevisionId !== args.activeRevisionId
			) {
				holds.push(
					Object.freeze({
						operationId: operation.id,
						proposalId: proposal.id,
						resourceId: null,
						reason: 'stale-revision',
						detail:
							state === 'invalid'
								? 'Revision proposal authority is missing, malformed, or ambiguous; preserve a conservative Change-wide hold.'
								: 'A revision proposal is not bound to the current active revision; preserve the conservative hold.',
					}),
				)
				continue
			}
			const proposedScope =
				impact && knownSliceIds && impact.sliceIds.every((id) => knownSliceIds.has(id))
					? new Set(impact.sliceIds)
					: null
			const overlaps =
				operationScope.size === 0 ||
				proposedScope === null ||
				proposedScope.size === 0 ||
				[...operationScope].some((id) => proposedScope.has(id))
			if (overlaps)
				holds.push(
					Object.freeze({
						operationId: operation.id,
						proposalId: proposal.id,
						resourceId: null,
						reason: 'pending-revision-proposal',
						proposalBindingId: bindingKey,
						detail:
							state === 'approved-pending-activation'
								? 'An approved revision awaits activation; preserve its affected operation hold.'
								: 'A pending revision proposal affects this operation scope.',
					}),
				)
		}
		if (operation.desiredControl !== 'running')
			holds.push(
				Object.freeze({
					operationId: operation.id,
					proposalId: null,
					resourceId: null,
					reason: 'operation-control',
					detail: `Operation control is ${operation.desiredControl}.`,
				}),
			)
		const approvalCheckpoint = operation.metadata.approvalCheckpoint
		if (Object.hasOwn(operation.metadata, 'approvalCheckpoint')) {
			const marker = approvalCheckpointMarkerValidator(approvalCheckpoint)
			const markerMalformed = marker instanceof PipeError || !isDeepStrictEqual(marker, approvalCheckpoint)
			const approvedEvidenceValid =
				!markerMalformed &&
				marker.disposition === 'approved' &&
				args.authorizationEvidence !== undefined &&
				hasBackedOperationApproval(operation, marker, {
					...args.authorizationEvidence,
					revisions: args.revisionContext?.revisions ?? args.authorizationEvidence.revisions,
					proposals: args.proposals,
				})
			if (markerMalformed || marker.disposition !== 'approved' || !approvedEvidenceValid)
				holds.push(
					Object.freeze({
						operationId: operation.id,
						proposalId: null,
						resourceId: null,
						reason: 'operation-approval',
						detail: markerMalformed
							? 'Operation authorization checkpoint metadata is malformed.'
							: marker.disposition === 'approved'
								? 'Approved authorization marker lacks its exact immutable checkpoint/Decision/receipt chain.'
								: `Operation authorization checkpoint is ${marker.disposition}.`,
					}),
				)
		}
		if (operation.status !== 'pending')
			holds.push(
				Object.freeze({
					operationId: operation.id,
					proposalId: null,
					resourceId: null,
					reason: 'operation-status',
					detail: `Operation status is ${operation.status}; only pending operations are actionable.`,
				}),
			)
		for (const resource of resourcesByOperation.get(operation.id) ?? [])
			holds.push(
				Object.freeze({
					operationId: operation.id,
					proposalId: null,
					resourceId: resource.id,
					reason: 'active-resource',
					detail: `Operation resource is ${resource.state}.`,
				}),
			)
	}
	return Object.freeze(holds)
}

export function selectActionableOperation(
	args: Parameters<typeof selectCurrentOperationHolds>[0] & {
		operationId: string
		expectedRevisionId: string
		expectedOperation: OperationRecord
	},
): ActionableOperationSelection {
	const operation =
		args.operations.find((item) => item.id === args.operationId && item.changeId === args.changeId) ?? null
	if (!operation)
		throw new Error(`Host-selected Operation '${args.operationId}' is missing from current Change scope.`)
	if (
		operation.revisionId !== args.expectedRevisionId ||
		(args.expectedRevisionId !== args.activeRevisionId &&
			!hasCurrentOperationRevision({
				operation,
				activeRevisionId: args.activeRevisionId,
				receipts: args.authorizationEvidence?.receipts ?? [],
				decisions: args.authorizationEvidence?.decisions ?? [],
				revisions: args.revisionContext?.revisions ?? [],
				proposals: args.proposals,
			}))
	)
		throw new Error('Host-selected Operation is not bound to the exact active Revision.')
	if (!isDeepStrictEqual(operation, args.expectedOperation))
		throw new Error('Host-selected Operation source expectation differs from its independent expected binding.')
	const holds = selectCurrentOperationHolds({ ...args, operations: [operation] })
	if (holds.length > 0) return Object.freeze({ operation: null, holds })
	return Object.freeze({ operation, holds: Object.freeze([]) })
}

const storeGateContextPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'changeId',
				'activeRevisionId',
				'operationId',
				'expectedRevisionId',
				'expectedOperation',
				'sliceScope',
				'gateContext',
				'store',
			] as const),
			v.any(),
		),
		v.object({
			changeId: v.string(),
			activeRevisionId: v.nullable(v.string()),
			operationId: v.string(),
			expectedRevisionId: v.string(),
			expectedOperation: v.any(),
			sliceScope: v.optional(v.any()),
			gateContext: v.any(),
			store: v.any(),
		}),
	),
)

/** Read selection inputs and authorization records together from the authoritative store. */
export async function selectStoredActionableOperation(
	args: Omit<
		Parameters<typeof selectActionableOperation>[0],
		'operations' | 'proposals' | 'resources' | 'authorizationEvidence'
	> & {
		store: WorkflowStore
		gateContext: OperationGateContext
	},
): Promise<ActionableOperationSelection> {
	const checked = storeGateContextPipe(args)
	if (checked instanceof PipeError) throw new Error('Store-backed Operation selector host context is malformed.')
	const gateContext = validateGateContext(checked.gateContext)
	if (gateContext.changeId !== args.changeId)
		throw new Error('Host-selected Gate Change context differs from selector scope.')
	const expectedOperation = validateStoredRecord(operationSchema, args.expectedOperation)
	if (!isDeepStrictEqual(expectedOperation, args.expectedOperation))
		throw new Error('Host-selected Operation is not an exact persisted schema record.')
	return withGitReadController(() => selectStoredCurrent({ ...args, gateContext }))
}

export type OperationCheckpointBinding = Readonly<{
	change: ChangeRecord
	revision: RevisionRecord
	operation: OperationRecord
	candidate: CandidateRecord
	candidateReceipt: ReceiptRecord
	resources: readonly ResourceRecord[]
	gates: readonly { gate: GateRecord; execution: ExecutionRecord; terminalReceipt: ReceiptRecord }[]
	gateContext: OperationGateContext
}>
export type OperationCheckpoint = Readonly<{
	id: string
	changeId: string
	operationId: string
	candidateId: string
	digest: string
	createdAt: string
	approvable: boolean
	binding: OperationCheckpointBinding
	gateContext: OperationGateContext
}>
export type OperationCheckpointResult = Readonly<{ checkpoint: OperationCheckpoint; operation: OperationRecord }>

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value)
}
const approvalCheckpointMarkerValidator = v.compile(
	v.or([
		v.merge(
			v.record(
				v.in(['checkpointId', 'digest', 'disposition', 'displayedAt', 'priorUpdatedAt'] as const),
				v.any(),
			),
			v.object({
				checkpointId: receiptSchema.pkField.pipe,
				digest: decisionSchema.fields.digest.pipe,
				disposition: v.in(['pending'] as const),
				displayedAt: operationSchema.fields.updatedAt.pipe,
				priorUpdatedAt: operationSchema.fields.updatedAt.pipe,
			}),
		),
		v.merge(
			v.record(v.in(['checkpointId', 'digest', 'disposition', 'decisionId', 'feedback'] as const), v.any()),
			v.object({
				checkpointId: receiptSchema.pkField.pipe,
				digest: decisionSchema.fields.digest.pipe,
				disposition: v.in(['rejected'] as const),
				decisionId: decisionSchema.pkField.pipe,
				feedback: v.optional(v.string()),
			}),
		),
		v.merge(
			v.record(v.in(['checkpointId', 'digest', 'disposition', 'decisionId'] as const), v.any()),
			v.object({
				checkpointId: receiptSchema.pkField.pipe,
				digest: decisionSchema.fields.digest.pipe,
				disposition: v.in(['approved'] as const),
				decisionId: decisionSchema.pkField.pipe,
			}),
		),
	]),
	{ allErrors: true },
)

function hasBackedOperationApproval(
	operation: OperationRecord,
	markerValue: unknown,
	evidence: OperationAuthorizationEvidence,
): boolean {
	const marker = approvalCheckpointMarkerValidator(markerValue)
	if (marker instanceof PipeError || marker.disposition !== 'approved') return false
	const { checkpointId, digest, decisionId } = marker
	const checkpoints = evidence.receipts.filter(
		(row) => row.id === checkpointId && row.kind === 'operation-checkpoint',
	)
	if (checkpoints.length !== 1) return false
	const checkpoint = checkpoints[0]!
	if (
		!isExactStoredRecord(receiptSchema, checkpoint) ||
		checkpoint.changeId !== operation.changeId ||
		checkpoint.operationId !== operation.id ||
		checkpoint.sourceId !== operation.expectedSource ||
		checkpoint.baseId !== operation.expectedBase ||
		checkpoint.payload.digest !== digest ||
		!isRecord(checkpoint.payload.binding)
	)
		return false
	let binding: OperationCheckpointBinding
	try {
		binding = validateCheckpointBinding(checkpoint.payload.binding)
	} catch {
		return false
	}
	if (
		binding.change.id !== operation.changeId ||
		!hasCurrentOperationRevision({
			operation: binding.operation,
			activeRevisionId: binding.change.activeRevisionId,
			receipts: evidence.receipts,
			decisions: evidence.decisions,
			revisions: evidence.revisions ?? [],
			proposals: evidence.proposals ?? [],
		}) ||
		binding.revision.id !== operation.revisionId ||
		binding.revision.changeId !== operation.changeId ||
		binding.operation.id !== operation.id ||
		binding.operation.changeId !== operation.changeId ||
		binding.operation.revisionId !== operation.revisionId ||
		binding.candidate.changeId !== operation.changeId ||
		binding.candidate.operationId !== operation.id ||
		binding.candidate.revisionId !== operation.revisionId ||
		binding.candidateReceipt.changeId !== operation.changeId ||
		binding.candidateReceipt.operationId !== operation.id ||
		binding.candidateReceipt.kind !== 'candidate-admitted' ||
		binding.candidateReceipt.payload.candidateId !== binding.candidate.id ||
		binding.candidateReceipt.sourceId !== operation.expectedSource ||
		binding.candidateReceipt.baseId !== operation.expectedBase ||
		binding.operation.expectedSource !== operation.expectedSource ||
		binding.operation.expectedBase !== operation.expectedBase ||
		Object.hasOwn(binding.operation.metadata, 'approvalCheckpoint') ||
		binding.operation.updatedAt > checkpoint.createdAt
	)
		return false
	if (checkpointDigest(binding) !== digest) return false
	const checkpointDecisionRows = evidence.decisions.filter((row) => row.checkpointId === checkpoint.id)
	if (checkpointDecisionRows.length !== 1 || checkpointDecisionRows[0]!.id !== decisionId) return false
	const decision = checkpointDecisionRows[0]!
	if (
		!isExactStoredRecord(decisionSchema, decision) ||
		decision.changeId !== operation.changeId ||
		decision.checkpointId !== checkpoint.id ||
		decision.kind !== 'operation-approved' ||
		decision.digest !== digest ||
		decision.disposition !== 'approved' ||
		decision.createdAt !== operation.updatedAt
	)
		return false
	const allDecisionReceipts = evidence.receipts.filter(
		(row) =>
			(row.kind === 'operation-checkpoint-approved' || row.kind === 'operation-checkpoint-rejected') &&
			(row.payload.checkpointId === checkpoint.id || row.payload.decisionId === decisionId),
	)
	if (allDecisionReceipts.length !== 1 || allDecisionReceipts[0]!.kind !== 'operation-checkpoint-approved')
		return false
	const decisionReceipts = allDecisionReceipts.filter(
		(row) =>
			row.changeId === operation.changeId &&
			row.operationId === operation.id &&
			row.payload.checkpointId === checkpoint.id &&
			row.payload.decisionId === decisionId,
	)
	if (decisionReceipts.length !== 1) return false
	const decisionReceipt = decisionReceipts[0]!
	if (
		!isExactStoredRecord(receiptSchema, decisionReceipt) ||
		decisionReceipt.payload.decisionId !== decision.id ||
		decisionReceipt.payload.digest !== digest ||
		decisionReceipt.createdAt !== decision.createdAt ||
		decisionReceipt.sourceId !== operation.expectedSource ||
		decisionReceipt.baseId !== operation.expectedBase
	)
		return false
	const displayReceipts = evidence.receipts.filter(
		(row) =>
			row.kind === 'operation-checkpoint-displayed' &&
			row.changeId === operation.changeId &&
			row.operationId === operation.id &&
			row.payload.checkpointId === checkpoint.id &&
			row.payload.digest === digest,
	)
	if (displayReceipts.length !== 1) return false
	const displayReceipt = displayReceipts[0]!
	if (
		!isExactStoredRecord(receiptSchema, displayReceipt) ||
		checkpoint.createdAt !== displayReceipt.createdAt ||
		displayReceipt.createdAt > decisionReceipt.createdAt ||
		displayReceipt.sourceId !== operation.expectedSource ||
		displayReceipt.baseId !== operation.expectedBase
	)
		return false
	if (
		binding.change.id !== operation.changeId ||
		binding.operation.id !== operation.id ||
		binding.operation.revisionId !== operation.revisionId ||
		binding.operation.expectedSource !== operation.expectedSource ||
		binding.operation.expectedBase !== operation.expectedBase ||
		Object.hasOwn(binding.operation.metadata, 'approvalCheckpoint') ||
		binding.operation.updatedAt > displayReceipt.createdAt
	)
		return false
	if (checkpointDigest(binding) !== digest) return false
	const checkpointOperation = { ...binding.operation, metadata: { ...binding.operation.metadata } }
	const currentOperation = {
		...operation,
		metadata: { ...operation.metadata },
		updatedAt: binding.operation.updatedAt,
	}
	delete currentOperation.metadata.approvalCheckpoint
	return isDeepStrictEqual(checkpointOperation, currentOperation)
}

/** Allow only the exact host-owned display/approval bookkeeping layered over a
 * Gate's immutable producer Operation preimage. The Gate preimage itself is
 * never normalized or re-hashed. */
export async function readExactOperationCheckpointProducer(args: {
	store: WorkflowStore
	currentOperation: OperationRecord
	gateContext: OperationGateContext
}): Promise<OperationRecord | null> {
	return args.store.withSession(async () => {
		const [receipts, decisions, revisions, proposals] = await Promise.all([
			args.store.readHistory(receiptSchema),
			args.store.readHistory(decisionSchema),
			args.store.list(revisionSchema),
			args.store.list(proposalSchema),
		])
		return readOperationCheckpointProducer({ ...args, receipts, decisions, revisions, proposals })
	})
}

export function readOperationCheckpointProducer(
	args: OperationAuthorizationEvidence & {
		currentOperation: OperationRecord
		gateContext?: OperationGateContext
	},
	seen = new Set<string>(),
): OperationRecord | null {
	const { currentOperation, gateContext, receipts, decisions } = args
	const markerValue = currentOperation.metadata.approvalCheckpoint
	const marker = approvalCheckpointMarkerValidator(markerValue)
	if (
		marker instanceof PipeError ||
		!isDeepStrictEqual(marker, markerValue) ||
		(marker.disposition !== 'pending' && marker.disposition !== 'approved')
	)
		return null

	const checkpointRows = receipts.filter((row) => row.id === marker.checkpointId)
	if (checkpointRows.length !== 1 || checkpointRows[0]!.kind !== 'operation-checkpoint') return null
	const checkpoint = checkpointRows[0]!
	if (seen.has(checkpoint.id)) return null
	seen.add(checkpoint.id)
	if (
		!isExactStoredRecord(receiptSchema, checkpoint) ||
		checkpoint.changeId !== currentOperation.changeId ||
		checkpoint.operationId !== currentOperation.id ||
		checkpoint.sourceId !== currentOperation.expectedSource ||
		checkpoint.baseId !== currentOperation.expectedBase ||
		checkpoint.payload.digest !== marker.digest ||
		!isRecord(checkpoint.payload.binding)
	)
		return null
	let binding: OperationCheckpointBinding
	try {
		binding = validateCheckpointBinding(checkpoint.payload.binding)
	} catch {
		return null
	}
	if (marker.disposition === 'approved' && !hasBackedOperationApproval(currentOperation, marker, args)) return null
	const producerOperation = binding.operation
	if (
		producerOperation.id !== currentOperation.id ||
		producerOperation.changeId !== currentOperation.changeId ||
		producerOperation.revisionId !== currentOperation.revisionId ||
		producerOperation.expectedSource !== currentOperation.expectedSource ||
		producerOperation.expectedBase !== currentOperation.expectedBase ||
		producerOperation.sourceRef !== currentOperation.sourceRef ||
		(gateContext !== undefined && !isDeepStrictEqual(binding.gateContext, gateContext)) ||
		checkpointDigest(binding) !== marker.digest
	)
		return null
	const displayRows = receipts.filter(
		(row) =>
			row.kind === 'operation-checkpoint-displayed' &&
			row.changeId === currentOperation.changeId &&
			row.operationId === currentOperation.id &&
			row.payload.checkpointId === checkpoint.id &&
			row.payload.digest === marker.digest,
	)
	if (displayRows.length !== 1) return null
	const display = displayRows[0]!
	if (
		!isExactStoredRecord(receiptSchema, display) ||
		display.createdAt !== checkpoint.createdAt ||
		display.sourceId !== currentOperation.expectedSource ||
		display.baseId !== currentOperation.expectedBase
	)
		return null
	if (marker.disposition === 'pending') {
		const checkpointDecisions = decisions.filter((row) => row.checkpointId === checkpoint.id)
		const stagedDecisionId = isRecord(markerValue) ? markerValue.decisionId : null
		const stagedApproval =
			typeof stagedDecisionId === 'string' &&
			checkpointDecisions.length === 1 &&
			isExactStoredRecord(decisionSchema, checkpointDecisions[0]) &&
			checkpointDecisions[0]!.id === stagedDecisionId &&
			checkpointDecisions[0]!.changeId === currentOperation.changeId &&
			checkpointDecisions[0]!.kind === 'operation-approved' &&
			checkpointDecisions[0]!.digest === marker.digest &&
			checkpointDecisions[0]!.disposition === 'approved' &&
			!receipts.some(
				(row) =>
					(row.kind === 'operation-checkpoint-approved' || row.kind === 'operation-checkpoint-rejected') &&
					row.payload.checkpointId === checkpoint.id,
			)
		const currentProjection = {
			...producerOperation,
			metadata: { ...producerOperation.metadata, approvalCheckpoint: markerValue },
			updatedAt: marker.displayedAt,
		}
		if (
			checkpoint.createdAt !== marker.displayedAt ||
			!isDeepStrictEqual(currentOperation, currentProjection) ||
			(checkpointDecisions.length > 0 && !stagedApproval) ||
			receipts.some(
				(row) =>
					(row.kind === 'operation-checkpoint-approved' || row.kind === 'operation-checkpoint-rejected') &&
					row.payload.checkpointId === checkpoint.id,
			)
		)
			return null
		return Object.hasOwn(producerOperation.metadata, 'approvalCheckpoint')
			? readOperationCheckpointProducer({ ...args, currentOperation: producerOperation, gateContext }, seen)
			: producerOperation
	}
	return Object.hasOwn(producerOperation.metadata, 'approvalCheckpoint')
		? readOperationCheckpointProducer({ ...args, currentOperation: producerOperation, gateContext }, seen)
		: producerOperation
}

function hasCurrentOperationRevision(args: Parameters<typeof hasUnchangedOperationRevision>[0]): boolean {
	const operationProducer =
		readOperationCheckpointProducer({ ...args, currentOperation: args.operation }) ?? args.operation
	return hasUnchangedOperationRevision({ ...args, operationProducer })
}

function isExactStoredRecord<S extends typeof receiptSchema | typeof decisionSchema>(
	schema: S,
	record: unknown,
): boolean {
	try {
		return isDeepStrictEqual(validateStoredRecord(schema, record), record)
	} catch {
		return false
	}
}

const checkpointBindingShapeValidator = v.compile(
	v.merge(
		v.record(
			v.in([
				'change',
				'revision',
				'operation',
				'candidate',
				'candidateReceipt',
				'resources',
				'gates',
				'gateContext',
			] as const),
			v.any(),
		),
		v.object({
			change: v.any(),
			revision: v.any(),
			operation: v.any(),
			candidate: v.any(),
			candidateReceipt: v.any(),
			resources: v.array(v.any()),
			gates: v.array(v.object({ gate: v.any(), execution: v.any(), terminalReceipt: v.any() })),
			gateContext: v.any(),
		}),
	),
	{ allErrors: true },
)
function validateCheckpointBinding(value: unknown): OperationCheckpointBinding {
	const shape = checkpointBindingShapeValidator(value)
	if (shape instanceof PipeError) throw new Error('Checkpoint binding is malformed.')
	const binding: OperationCheckpointBinding = {
		change: validateStoredRecord(changeSchema, shape.change),
		revision: validateStoredRecord(revisionSchema, shape.revision),
		operation: validateStoredRecord(operationSchema, shape.operation),
		candidate: validateStoredRecord(candidateSchema, shape.candidate),
		candidateReceipt: validateStoredRecord(receiptSchema, shape.candidateReceipt),
		resources: Object.freeze(shape.resources.map((record) => validateStoredRecord(resourceSchema, record))),
		gates: Object.freeze(
			shape.gates.map(({ gate, execution, terminalReceipt }) =>
				Object.freeze({
					gate: validateStoredRecord(gateSchema, gate),
					execution: validateStoredRecord(executionSchema, execution),
					terminalReceipt: validateStoredRecord(receiptSchema, terminalReceipt),
				}),
			),
		),
		gateContext: validateGateContext(shape.gateContext),
	}
	if (!isDeepStrictEqual(binding, value))
		throw new Error('Checkpoint binding is not an exact persisted schema record.')
	return Object.freeze(binding)
}
function stableValue(value: unknown): unknown {
	return Array.isArray(value)
		? value.map(stableValue)
		: isRecord(value)
			? Object.fromEntries(
					Object.keys(value)
						.sort()
						.map((key) => [key, stableValue(value[key])]),
				)
			: value
}
function operationBusinessUpdatedAt(operation: OperationRecord): string {
	const checkpoint = operation.metadata.approvalCheckpoint
	if (
		isRecord(checkpoint) &&
		checkpoint.displayedAt === operation.updatedAt &&
		typeof checkpoint.priorUpdatedAt === 'string'
	)
		return checkpoint.priorUpdatedAt
	return operation.updatedAt
}
function canonicalOperation(operation: OperationRecord): Record<string, unknown> {
	const metadata = { ...operation.metadata }
	delete metadata.approvalCheckpoint
	return { ...operation, metadata, updatedAt: operationBusinessUpdatedAt(operation) }
}
function canonicalCheckpointBinding(binding: OperationCheckpointBinding): unknown {
	return stableValue({ ...binding, operation: canonicalOperation(binding.operation) })
}
function checkpointDigest(binding: OperationCheckpointBinding): string {
	return createHash('sha256')
		.update(JSON.stringify(canonicalCheckpointBinding(binding)), 'utf8')
		.digest('hex')
}
function operationReceipt(
	changeId: string,
	operation: OperationRecord,
	kind: string,
	payload: Record<string, unknown>,
	createdAt: string,
): ReceiptRecord {
	return {
		id: randomUUID(),
		changeId,
		operationId: operation.id,
		kind,
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload,
		createdAt,
	}
}

async function currentGate(store: WorkflowStore, context: OperationGateContext): Promise<GateRecord> {
	return assertCurrentCandidateGate({
		store,
		projectRoot: context.projectRoot,
		workspace: context.workspace,
		candidateId: context.candidateId,
		attemptId: context.attemptId,
		step: context.step,
		gateId: context.gateId,
	})
}

function currentSelectionHold(
	operationId: string,
	resourceId: string | null,
	reason: CurrentOperationHold['reason'],
	detail: string,
): CurrentOperationHold {
	return Object.freeze({ operationId, proposalId: null, resourceId, reason, detail })
}

function withCurrentHold(
	selection: ActionableOperationSelection,
	detail: string,
	operationId = selection.operation?.id ?? 'unknown',
	reason: CurrentOperationHold['reason'] = 'operation-approval',
): ActionableOperationSelection {
	return Object.freeze({
		operation: null,
		holds: Object.freeze([...selection.holds, currentSelectionHold(operationId, null, reason, detail)]),
	})
}

async function selectStoredCurrent(
	args: Parameters<typeof selectStoredActionableOperation>[0],
): Promise<ActionableOperationSelection> {
	const { store, changeId, operationId, gateContext } = args
	return store.withSession(async () => {
		const [
			operations,
			proposals,
			resources,
			receipts,
			decisions,
			changes,
			revisions,
			candidates,
			slices,
			gates,
			attempts,
		] = await Promise.all([
			store.list(operationSchema),
			store.list(proposalSchema),
			store.list(resourceSchema),
			store.readHistory(receiptSchema),
			store.readHistory(decisionSchema),
			store.list(changeSchema),
			store.list(revisionSchema),
			store.list(candidateSchema),
			store.list(sliceSchema),
			store.list(gateSchema),
			store.list(attemptSchema),
		])
		const change = changes.find((row) => row.id === changeId)
		if (!change || change.closedAt !== null || change.activeRevisionId !== args.activeRevisionId) {
			const currentOperation = operations.find((row) => row.id === operationId && row.changeId === changeId)
			const currentRevision = revisions.filter(
				(row) => row.id === change?.activeRevisionId && row.changeId === changeId,
			)
			const currentSlices = slices.filter((row) => row.changeId === changeId)
			const base = currentOperation
				? selectCurrentOperationHolds({
						changeId,
						activeRevisionId: args.activeRevisionId,
						operations: [currentOperation],
						proposals,
						resources,
						authorizationEvidence: { receipts, decisions },
						...(change
							? {
									revisionContext: {
										change,
										currentRevision: currentRevision.length === 1 ? currentRevision[0]! : null,
										currentSlices,
									},
								}
							: {}),
						sliceScope: args.sliceScope,
					})
				: []
			return {
				operation: null,
				holds: Object.freeze([
					...base,
					currentSelectionHold(
						operationId,
						null,
						'operation-status',
						'Authoritative Change is missing, closed, or its active Revision changed.',
					),
				]),
			}
		}
		const operation = operations.find((row) => row.id === operationId && row.changeId === changeId)
		if (
			!operation ||
			!isDeepStrictEqual(operation, args.expectedOperation) ||
			!(await isCurrentOperationRevision(store, operation, change.activeRevisionId))
		) {
			const base = operation
				? selectCurrentOperationHolds({
						changeId,
						activeRevisionId: change.activeRevisionId,
						operations: [operation],
						proposals,
						resources,
						authorizationEvidence: { receipts, decisions },
						sliceScope: args.sliceScope,
					})
				: []
			return {
				operation: null,
				holds: Object.freeze([
					...base,
					currentSelectionHold(
						operationId,
						null,
						'stale-revision',
						'Host-selected Operation differs from the authoritative active operation.',
					),
				]),
			}
		}
		const currentSelection = (): ActionableOperationSelection => {
			const currentRevision = revisions.filter(
				(row) => row.id === change.activeRevisionId && row.changeId === changeId,
			)
			const currentSlices = slices.filter((row) => row.changeId === changeId)
			const holds = selectCurrentOperationHolds({
				changeId,
				activeRevisionId: change.activeRevisionId,
				operations: [operation],
				proposals,
				resources,
				authorizationEvidence: { receipts, decisions },
				revisionContext: {
					change,
					currentRevision: currentRevision.length === 1 ? currentRevision[0]! : null,
					currentSlices,
					revisions,
				},
				sliceScope: args.sliceScope,
			})
			return holds.length === 0 ? { operation, holds } : { operation: null, holds }
		}
		let graph: ReturnType<typeof validateBlockerGraph>
		const activeRevision = revisions.find((row) => row.id === change.activeRevisionId && row.changeId === changeId)
		const activeIds = new Set(Object.keys(activeRevision?.blockerGraph ?? {}))
		const currentSlices = slices.filter((slice) => slice.changeId === changeId && activeIds.has(slice.id))
		try {
			graph = validateBlockerGraph(currentSlices.map((slice) => ({ id: slice.id, blockedBy: slice.blockedBy })))
		} catch {
			return withCurrentHold(
				currentSelection(),
				'Current Change blocker graph is malformed.',
				operationId,
				'invalid-scope',
			)
		}
		if (
			!args.sliceScope ||
			args.sliceScope.changeId !== changeId ||
			args.sliceScope.revisionId !== change.activeRevisionId
		)
			return withCurrentHold(
				currentSelection(),
				'Host-selected Slice scope does not match the authoritative current Change/Revision.',
				operationId,
				'invalid-scope',
			)
		try {
			if (!isDeepStrictEqual(validateBlockerGraph(args.sliceScope.graph), graph))
				return withCurrentHold(
					currentSelection(),
					'Host-selected blocker graph differs from authoritative current Slices.',
					operationId,
					'invalid-scope',
				)
		} catch {
			return withCurrentHold(
				currentSelection(),
				'Host-selected blocker graph is malformed.',
				operationId,
				'invalid-scope',
			)
		}
		const scope = new Set(operation.sliceIds)
		const selectedSlices = currentSlices.filter((slice) => scope.has(slice.id))
		const currentSlicesById = new Map(currentSlices.map((slice) => [slice.id, slice]))
		const acceptedSlices = selectAcceptedSliceIds({
			changeId,
			revisionId: change.activeRevisionId!,
			operations,
			receipts,
			decisions,
		})
		const workflowAccepted = new Set(acceptedSlices)
		const { readWorkflowSliceAcceptance } = await import('./workflow-acceptance.ts')
		for (const receipt of receipts.filter(
			(r) =>
				r.kind === 'workflow-slices-accepted' &&
				r.changeId === changeId &&
				r.payload.revisionId === change.activeRevisionId,
		)) {
			try {
				for (const id of (await readWorkflowSliceAcceptance(store, receipt)).operation.sliceIds)
					workflowAccepted.add(id)
			} catch {
				/* Unproven historical integration does not satisfy blockers. */
			}
		}
		const heldScope = selectedSlices.some((slice) =>
			slice.blockedBy.some((id) => !currentSlicesById.has(id) || !workflowAccepted.has(id)),
		)
		if (
			selectedSlices.length !== scope.size ||
			selectedSlices.some(
				(slice) => slice.closedAt !== null || (operation.kind === 'sliceImplement' && !slice.readyForAgent),
			) ||
			heldScope
		)
			return withCurrentHold(
				currentSelection(),
				'Current Operation Slice/blocker scope is incomplete or held.',
				operationId,
				'invalid-scope',
			)
		const revision = revisions.filter((row) => row.id === change.activeRevisionId && row.changeId === changeId)
		if (revision.length !== 1)
			return withCurrentHold(
				currentSelection(),
				'Authoritative active Revision is missing or ambiguous.',
				operationId,
				'stale-revision',
			)
		const currentCandidates = candidates.filter(
			(row) =>
				row.changeId === changeId && row.operationId === operationId && row.revisionId === operation.revisionId,
		)
		const candidateCreatedAt = currentCandidates.reduce(
			(latest, row) => (row.createdAt > latest ? row.createdAt : latest),
			'',
		)
		const currentCandidate = currentCandidates.filter((row) => row.createdAt === candidateCreatedAt)
		if (currentCandidate.length !== 1 || currentCandidate[0]!.id !== gateContext.candidateId)
			return withCurrentHold(
				currentSelection(),
				'Host-selected Candidate is not the unique latest active Candidate.',
				operationId,
			)
		const attempt = attempts.filter(
			(row) => row.id === gateContext.attemptId && row.changeId === changeId && row.operationId === operationId,
		)
		if (attempt.length !== 1)
			return withCurrentHold(currentSelection(), 'Host-selected Attempt is missing or foreign.', operationId)
		const latestGateRows = gates.filter(
			(row) =>
				row.changeId === changeId &&
				row.candidateId === gateContext.candidateId &&
				row.step === gateContext.step,
		)
		const gateCreatedAt = latestGateRows.reduce(
			(latest, row) => (row.createdAt > latest ? row.createdAt : latest),
			'',
		)
		const latestGate = latestGateRows.filter((row) => row.createdAt === gateCreatedAt)
		if (latestGate.length !== 1 || latestGate[0]!.id !== gateContext.gateId)
			return withCurrentHold(
				currentSelection(),
				'Host-selected Gate is not the unique latest for its Candidate phase.',
				operationId,
			)
		const selected = selectActionableOperation({
			...args,
			operations: [operation],
			proposals,
			resources,
			authorizationEvidence: { receipts, decisions },
			revisionContext: {
				change,
				currentRevision: revision.length === 1 ? revision[0]! : null,
				currentSlices,
				revisions,
			},
			sliceScope: args.sliceScope,
		})
		if (!selected.operation) return selected
		try {
			const findings = await listCurrentFindings({ store, changeId })
			if (findings.some((row) => row.finding.disposition === 'unresolved'))
				return withCurrentHold(selected, 'Current Change has unresolved Findings.')
		} catch {
			return withCurrentHold(selected, 'Current Finding authority is unavailable or ambiguous.')
		}
		const checkpoint = receipts.filter(
			(row) =>
				row.kind === 'operation-checkpoint' && row.changeId === changeId && row.operationId === operationId,
		)
		const marker = operation.metadata.approvalCheckpoint
		if (
			!isRecord(marker) ||
			marker.disposition !== 'approved' ||
			!hasBackedOperationApproval(operation, marker, { receipts, decisions, revisions, proposals })
		)
			return withCurrentHold(selected, 'Exact immutable operation approval chain is missing or held.')
		const checkpointRow = checkpoint.find((row) => row.id === marker.checkpointId)
		if (!checkpointRow || !isRecord(checkpointRow.payload.binding))
			return withCurrentHold(selected, 'Exact immutable approval checkpoint is missing.')
		const oldBinding = validateCheckpointBinding(checkpointRow.payload.binding)
		if (!isDeepStrictEqual(oldBinding.gateContext, gateContext))
			return withCurrentHold(selected, 'Approval checkpoint host-selected Gate context differs.')
		let freshGate: GateRecord
		try {
			freshGate = await currentGate(store, gateContext)
		} catch {
			return withCurrentHold(
				selected,
				'Current native Gate owner/source/input/policy/producer evidence is stale or held.',
			)
		}
		if (freshGate.id !== gateContext.gateId || (freshGate.status !== 'passed' && freshGate.status !== 'empty'))
			return withCurrentHold(
				selected,
				'Current native Gate owner/source/input/policy/producer evidence is stale or held.',
			)
		let latestBinding: OperationCheckpointBinding
		try {
			latestBinding = await readOperationCheckpointBinding(
				store,
				changeId,
				operationId,
				gateContext.candidateId,
				gateContext,
			)
		} catch {
			return withCurrentHold(selected, 'Current Change/Revision/Candidate/Gate binding is stale or held.')
		}
		const approvalBinding = { ...latestBinding, operation: oldBinding.operation }
		if (checkpointDigest(approvalBinding) !== marker.digest)
			return withCurrentHold(
				selected,
				'Current Change/Revision/Candidate/Gate differs from the exact approved history chain.',
			)
		// Close the selection boundary with a fresh durable projection and native Gate/source/policy proof.
		try {
			const finalBinding = await readOperationCheckpointBinding(
				store,
				changeId,
				operationId,
				gateContext.candidateId,
				gateContext,
			)
			const finalOperation = await store.read(operationSchema, operationId)
			const finalChange = await store.read(changeSchema, changeId)
			const finalGate = await currentGate(store, gateContext)
			const finalConfig = await loadConfig(gateContext.projectRoot)
			if (
				!finalOperation ||
				!finalChange ||
				finalChange.closedAt !== null ||
				finalChange.activeRevisionId !== args.activeRevisionId ||
				!isDeepStrictEqual(finalOperation, operation) ||
				finalGate.id !== gateContext.gateId ||
				(finalGate.status !== 'passed' && finalGate.status !== 'empty') ||
				JSON.stringify(finalConfig.config.work.gate) !== JSON.stringify(finalGate.policy) ||
				pathForProject(finalConfig.projectRoot) !== pathForProject(gateContext.projectRoot) ||
				resolveStoragePath(finalConfig.config, gateContext.projectRoot) !== store.identity.filePath ||
				checkpointDigest({ ...finalBinding, operation: oldBinding.operation }) !== marker.digest
			)
				return withCurrentHold(
					selected,
					'Current Change/Operation/Gate authority changed at the final selection boundary.',
				)
		} catch {
			return withCurrentHold(
				selected,
				'Current Change/Operation/Gate authority could not be proven at the final selection boundary.',
			)
		}
		return selected
	})
}

async function readOperationCheckpointBinding(
	store: WorkflowStore,
	changeId: string,
	operationId: string,
	candidateId: string,
	gateContext: OperationGateContext,
): Promise<OperationCheckpointBinding> {
	const [
		change,
		operation,
		candidate,
		candidates,
		revisions,
		receipts,
		resources,
		gates,
		executions,
		slices,
		attempts,
	] = await Promise.all([
		store.read(changeSchema, changeId),
		store.read(operationSchema, operationId),
		store.read(candidateSchema, candidateId),
		store.readOperationRecords(candidateSchema, operationId),
		store.list(revisionSchema),
		store.readHistory(receiptSchema),
		store.readOperationRecords(resourceSchema, operationId),
		store.readCandidateGates(candidateId),
		store.readOperationRecords(executionSchema, operationId),
		store.list(sliceSchema),
		store.readOperationRecords(attemptSchema, operationId),
	])
	if (
		gateContext.changeId !== changeId ||
		gateContext.candidateId !== candidateId ||
		gateContext.projectRoot !== store.identity.projectRoot
	)
		throw new Error('Checkpoint host-selected project/Change/Candidate context differs from the bound evidence.')
	if (
		!change ||
		!operation ||
		!candidate ||
		operation.changeId !== changeId ||
		candidate.changeId !== changeId ||
		candidate.operationId !== operationId
	)
		throw new Error('Checkpoint Change/Operation/Candidate is missing or foreign.')
	if (change.closedAt !== null) throw new Error('Closed Change cannot receive operation approval.')
	if (operation.desiredControl !== 'running' || operation.status !== 'pending')
		throw new Error('Operation is not awaiting human authorization.')
	if (
		change.activeRevisionId === null ||
		!(await isCurrentOperationRevision(store, operation, change.activeRevisionId)) ||
		candidate.revisionId !== operation.revisionId
	)
		throw new Error('Checkpoint is not bound to the exact active Revision.')
	const revision = revisions.find((row) => row.id === operation.revisionId && row.changeId === changeId)
	if (!revision) throw new Error('Checkpoint active Revision is missing or foreign.')
	const expectedSlices = operation.sliceIds
	if (
		expectedSlices.some((id) => {
			const matches = slices.filter((slice) => slice.id === id && slice.changeId === changeId)
			return (
				matches.length !== 1 ||
				matches[0]!.closedAt !== null ||
				(operation.kind === 'sliceImplement' && !matches[0]!.readyForAgent)
			)
		})
	)
		throw new Error('Checkpoint current Slice scope is missing, closed, or not ready.')
	try {
		const activeRevision = revisions.find((row) => row.id === change.activeRevisionId && row.changeId === changeId)
		const activeIds = new Set(Object.keys(activeRevision?.blockerGraph ?? {}))
		validateBlockerGraph(
			slices
				.filter((slice) => slice.changeId === changeId && activeIds.has(slice.id))
				.map((slice) => ({ id: slice.id, blockedBy: slice.blockedBy })),
		)
	} catch {
		throw new Error('Checkpoint current Change blocker graph is malformed.')
	}
	const selectedAttempts = attempts.filter(
		(row) => row.id === gateContext.attemptId && row.changeId === changeId && row.operationId === operationId,
	)
	if (selectedAttempts.length !== 1) throw new Error('Checkpoint host-selected Attempt is missing or foreign.')
	const operationCandidates = candidates.filter(
		(row) =>
			row.changeId === changeId && row.operationId === operationId && row.revisionId === operation.revisionId,
	)
	const newestAt = operationCandidates.reduce((latest, row) => (row.createdAt > latest ? row.createdAt : latest), '')
	const newest = operationCandidates.filter((row) => row.createdAt === newestAt)
	if (newest.length !== 1 || newest[0]!.id !== candidateId)
		throw new Error('Candidate is not the unique latest persisted Candidate.')
	const candidateRows = receipts.filter(
		(row) =>
			row.kind === 'candidate-admitted' &&
			row.changeId === changeId &&
			row.operationId === operationId &&
			row.payload.candidateId === candidateId,
	)
	if (
		candidateRows.length !== 1 ||
		candidateRows[0]!.sourceId !== operation.expectedSource ||
		candidateRows[0]!.baseId !== operation.expectedBase ||
		candidate.baseSha !== operation.expectedBase
	)
		throw new Error('Candidate admission source/base binding is stale or ambiguous.')
	const candidateReceipt = candidateRows[0]!
	const executionId = candidateReceipt.payload.executionId
	const resourceId = candidateReceipt.payload.resourceId
	if (typeof executionId !== 'string' || typeof resourceId !== 'string')
		throw new Error('Candidate admission lacks execution/resource IDs.')
	const producerExecutions = executions.filter(
		(row) => row.id === executionId && row.changeId === changeId && row.operationId === operationId,
	)
	const resource = resources.find(
		(row) => row.id === resourceId && row.changeId === changeId && row.operationId === operationId,
	)
	const terminalRows = receipts.filter(
		(row) =>
			row.kind === 'execution-terminal' &&
			row.changeId === changeId &&
			row.operationId === operationId &&
			row.payload.executionId === executionId,
	)
	if (
		producerExecutions.length !== 1 ||
		!resource ||
		resource.executionId !== executionId ||
		resource.state !== 'released' ||
		terminalRows.length !== 1 ||
		terminalRows[0]!.sourceId !== operation.expectedSource ||
		terminalRows[0]!.baseId !== operation.expectedBase ||
		terminalRows[0]!.payload.candidateId !== candidateId ||
		terminalRows[0]!.payload.stdoutClosed !== true ||
		terminalRows[0]!.payload.stderrClosed !== true
	)
		throw new Error('Candidate lacks exact producer stop/resource terminal evidence.')
	const producerAttempts = await store.readOperationRecords(attemptSchema, operationId)
	const selectedAttempt = producerAttempts.filter(
		(row) => row.id === gateContext.attemptId && row.changeId === changeId && row.operationId === operationId,
	)
	if (selectedAttempt.length !== 1) throw new Error('Checkpoint host-selected Attempt is missing or foreign.')
	const gateRows = gates.filter(
		(gate) => gate.changeId === changeId && gate.candidateId === candidateId && gate.step === gateContext.step,
	)
	const latestByStep = new Map<string, GateRecord[]>()
	for (const gate of gateRows) {
		const rows = latestByStep.get(gate.step) ?? []
		if (!rows.length || gate.createdAt > rows[0]!.createdAt) latestByStep.set(gate.step, [gate])
		else if (gate.createdAt === rows[0]!.createdAt) rows.push(gate)
	}
	const evidence = [...latestByStep.values()].flat().map((gate) => {
		if (gate.baseSha !== candidate.baseSha) throw new Error(`Gate '${gate.id}' base differs from Candidate.`)
		const matches = executions.filter(
			(row) => row.metadata.gateId === gate.id && row.changeId === changeId && row.operationId === operationId,
		)
		if (matches.length !== 1) throw new Error(`Gate '${gate.id}' has ambiguous Execution.`)
		const execution = matches[0]!
		const admission = execution.metadata.finalAdmission
		if (
			execution.revisionId !== candidate.revisionId ||
			execution.outcome !== gate.status ||
			execution.metadata.outcomeSnapshot !== gate.status ||
			execution.metadata.gateKind !== 'verification' ||
			execution.metadata.candidateId !== candidateId ||
			execution.contextSnapshot.sourceKey !== gate.sourceKey ||
			execution.contextSnapshot.baseSha !== gate.baseSha ||
			execution.contextSnapshot.inputKey !== gate.inputKey ||
			JSON.stringify(execution.contextSnapshot.policy) !== JSON.stringify(gate.policy) ||
			!isRecord(admission) ||
			((gate.status === 'passed' || gate.status === 'empty') &&
				(admission.admissible !== true || admission.reason !== null))
		)
			throw new Error(`Gate '${gate.id}' evidence is stale.`)
		const terminal = receipts.filter(
			(row) =>
				row.kind === 'verification-gate-terminal' &&
				row.changeId === changeId &&
				row.operationId === operationId &&
				row.payload.gateId === gate.id &&
				row.payload.executionId === execution.id,
		)
		if (
			terminal.length !== 1 ||
			terminal[0]!.sourceId !== operation.expectedSource ||
			terminal[0]!.baseId !== operation.expectedBase ||
			terminal[0]!.payload.candidateId !== candidateId ||
			terminal[0]!.payload.stdoutClosed !== true ||
			terminal[0]!.payload.stderrClosed !== true ||
			terminal[0]!.payload.outputPersistenceComplete !== true
		)
			throw new Error(`Gate '${gate.id}' lacks terminal receipt.`)
		return { gate, execution, terminalReceipt: terminal[0]! }
	})
	const currentGateRecords = gates.filter(
		(row) => row.changeId === changeId && row.candidateId === candidateId && row.step === gateContext.step,
	)
	const latestGateAt = currentGateRecords.reduce(
		(latest, row) => (row.createdAt > latest ? row.createdAt : latest),
		'',
	)
	const currentGateRows = currentGateRecords.filter((row) => row.createdAt === latestGateAt)
	if (currentGateRows.length > 0 && (currentGateRows.length !== 1 || currentGateRows[0]!.id !== gateContext.gateId))
		throw new Error('Checkpoint Gate is not the unique latest host-selected Candidate phase Gate.')
	const admittedBinding: OperationCheckpointBinding = {
		change,
		revision,
		operation,
		candidate,
		candidateReceipt,
		resources: Object.freeze(
			resources
				.filter((row) => row.changeId === changeId && row.operationId === operationId)
				.sort((a, b) => a.id.localeCompare(b.id)),
		),
		gates: Object.freeze(evidence),
		gateContext,
	}
	if (evidence.some(({ gate }) => gate.id === gateContext.gateId)) return Object.freeze(admittedBinding)
	return Object.freeze({ ...admittedBinding, gates: Object.freeze(evidence) })
}

export async function createOperationCheckpoint(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	candidateId: string
	gateContext: OperationGateContext
}): Promise<OperationCheckpointResult> {
	return withGitReadController(() => createOperationCheckpointWithinReader(args))
}

async function createOperationCheckpointWithinReader(
	args: Parameters<typeof createOperationCheckpoint>[0],
): Promise<OperationCheckpointResult> {
	const gateContext = validateGateContext(args.gateContext)
	let physicalGate: GateRecord | null = null
	try {
		physicalGate = await currentGate(args.store, gateContext)
	} catch (error) {
		const persistedGates = await args.store.readCandidateGates(gateContext.candidateId)
		if (
			persistedGates.some(
				(gate) => gate.candidateId === gateContext.candidateId && gate.step === gateContext.step,
			)
		)
			throw error
		/* A genuinely absent Gate is displayed as non-approvable, never accepted. */
	}
	if (
		physicalGate &&
		(physicalGate.id !== gateContext.gateId ||
			physicalGate.changeId !== args.changeId ||
			physicalGate.candidateId !== args.candidateId ||
			physicalGate.step !== gateContext.step ||
			(physicalGate.status !== 'passed' && physicalGate.status !== 'empty'))
	)
		throw new Error('Host-selected current Gate differs from the exact successful or empty verification evidence.')
	const binding = await args.store.withSession(() =>
		readOperationCheckpointBinding(args.store, args.changeId, args.operationId, args.candidateId, gateContext),
	)
	if (binding.operation.desiredControl !== 'running' || binding.operation.status !== 'pending')
		throw new Error('Operation is not awaiting human authorization.')
	if (binding.gates.some(({ gate }) => gate.status === 'failed' || gate.status === 'interrupted'))
		throw new Error('Current verification evidence is failed or held.')
	const approvable =
		binding.gates.length > 0 &&
		binding.gates.every(({ gate }) => gate.status === 'passed' || gate.status === 'empty')
	const createdAt = new Date().toISOString(),
		id = randomUUID()
	const priorUpdatedAt = operationBusinessUpdatedAt(binding.operation)
	const digestBinding = {
		...binding,
		operation: {
			...binding.operation,
			metadata: {
				...binding.operation.metadata,
				approvalCheckpoint: {
					checkpointId: id,
					digest: '',
					disposition: 'pending',
					displayedAt: createdAt,
					priorUpdatedAt,
				},
			},
			updatedAt: createdAt,
		},
	}
	const digest = checkpointDigest(digestBinding)
	return args.store.withSession(async () => {
		if (physicalGate) {
			const freshGate = await currentGate(args.store, gateContext)
			if (freshGate.id !== gateContext.gateId)
				throw new Error('Host-selected current Gate changed before checkpoint display.')
		}
		const latest = await readOperationCheckpointBinding(
			args.store,
			args.changeId,
			args.operationId,
			args.candidateId,
			gateContext,
		)
		if (checkpointDigest(latest) !== checkpointDigest(binding))
			throw new Error('Current operation checkpoint changed before display.')
		await args.store.insertImmutable(receiptSchema, {
			id,
			changeId: args.changeId,
			operationId: args.operationId,
			kind: 'operation-checkpoint',
			sourceId: binding.operation.expectedSource,
			baseId: binding.operation.expectedBase,
			payload: { digest, binding },
			createdAt,
		})
		const operation = await args.store.appendReceiptAndTransition(
			operationSchema,
			args.operationId,
			binding.operation,
			operationReceipt(
				args.changeId,
				binding.operation,
				'operation-checkpoint-displayed',
				{ checkpointId: id, digest },
				createdAt,
			),
			(current) => ({
				...current,
				metadata: {
					...current.metadata,
					approvalCheckpoint: {
						checkpointId: id,
						digest,
						disposition: 'pending',
						displayedAt: createdAt,
						priorUpdatedAt,
					},
				},
				updatedAt: createdAt,
			}),
		)
		return Object.freeze({
			checkpoint: Object.freeze({
				id,
				changeId: args.changeId,
				operationId: args.operationId,
				candidateId: args.candidateId,
				digest,
				createdAt,
				approvable,
				binding,
				gateContext,
			}),
			operation,
		})
	})
}

export type OperationAllowanceRequest = Readonly<{
	store: WorkflowStore
	changeId: string
	operationId: string
	episodeId: string
	checkpointId: string
	expectedLimit: string
	expectedOperation: OperationRecord
	requestId: string
	decidedBy: string
	mode: 'retry' | 'redo'
}>
const operationAllowanceArgsPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'store',
				'changeId',
				'operationId',
				'episodeId',
				'checkpointId',
				'expectedLimit',
				'expectedOperation',
				'requestId',
				'decidedBy',
				'mode',
			] as const),
			v.any(),
		),
		v.object({
			store: v.define((value: unknown) => value),
			changeId: changeSchema.pkField.pipe,
			operationId: operationSchema.pkField.pipe,
			episodeId: failureEpisodeSchema.pkField.pipe,
			checkpointId: receiptSchema.pkField.pipe,
			expectedLimit: failureEpisodeSchema.fields.limit.pipe,
			expectedOperation: v.define((value: unknown) => {
				try {
					return validateStoredRecord(operationSchema, value)
				} catch {
					return PipeError.root('Invalid allowance Operation', value)
				}
			}),
			requestId: receiptSchema.pkField.pipe,
			decidedBy: v.string().pipe(v.custom((value) => value.trim().length > 0, 'must not be blank')),
			mode: v.in(['retry', 'redo'] as const),
		}),
	),
	{ allErrors: true },
)
const operationAllowanceReceiptPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'mode',
				'checkpointId',
				'expectedLimit',
				'expectedOperation',
				'expectedEpisode',
				'grantId',
				'decisionId',
				'authorizationId',
			] as const),
			v.any(),
		),
		v.object({
			mode: v.in(['retry', 'redo'] as const),
			checkpointId: receiptSchema.pkField.pipe,
			expectedLimit: failureEpisodeSchema.fields.limit.pipe,
			expectedOperation: v.define((value: unknown) => {
				try {
					return validateStoredRecord(operationSchema, value)
				} catch {
					return PipeError.root('Invalid allowance Operation', value)
				}
			}),
			expectedEpisode: v.define((value: unknown) => {
				try {
					return validateStoredRecord(failureEpisodeSchema, value)
				} catch {
					return PipeError.root('Invalid allowance episode', value)
				}
			}),
			grantId: grantSchema.pkField.pipe,
			decisionId: decisionSchema.pkField.pipe,
			authorizationId: receiptSchema.pkField.pipe,
		}),
	),
	{ allErrors: true },
)

const operationRedoStopReceiptPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'mode',
				'checkpointId',
				'episodeId',
				'expectedLimit',
				'expectedOperation',
				'expectedEpisode',
				'decidedBy',
			] as const),
			v.any(),
		),
		v.object({
			mode: v.is('redo' as const),
			checkpointId: receiptSchema.pkField.pipe,
			episodeId: failureEpisodeSchema.pkField.pipe,
			expectedLimit: failureEpisodeSchema.fields.limit.pipe,
			expectedOperation: v.define((value: unknown) => {
				try {
					return validateStoredRecord(operationSchema, value)
				} catch {
					return PipeError.root('Invalid redo Operation', value)
				}
			}),
			expectedEpisode: v.define((value: unknown) => {
				try {
					return validateStoredRecord(failureEpisodeSchema, value)
				} catch {
					return PipeError.root('Invalid redo episode', value)
				}
			}),
			decidedBy: decisionSchema.fields.decidedBy.pipe,
		}),
	),
	{ allErrors: true },
)

/** An explicit allowance control never launches work or clears an unknown Resource. */
export async function grantOperationAllowance(args: OperationAllowanceRequest) {
	const input = operationAllowanceArgsPipe(args)
	if (input instanceof PipeError) throw new Error('Invalid Operation allowance request.')
	const config = await loadConfig(args.store.identity.projectRoot)
	if (resolveStoragePath(config.config, args.store.identity.projectRoot) !== args.store.identity.filePath)
		throw new Error('Operation allowance selected store changed.')
	return args.store.withSession(async () => {
		const [change, operation, episode, checkpoint, resources, prior] = await Promise.all([
			args.store.read(changeSchema, args.changeId),
			args.store.read(operationSchema, args.operationId),
			args.store.read(failureEpisodeSchema, args.episodeId),
			args.store.read(receiptSchema, args.checkpointId),
			args.store.list(resourceSchema),
			args.store.read(receiptSchema, args.requestId),
		])
		if (
			!change ||
			change.closedAt !== null ||
			!operation ||
			operation.changeId !== args.changeId ||
			!episode ||
			!episode.open ||
			episode.changeId !== change.id ||
			episode.operationId !== operation.id ||
			!checkpoint ||
			checkpoint.changeId !== change.id ||
			checkpoint.operationId !== operation.id ||
			checkpoint.sourceId !== operation.expectedSource ||
			checkpoint.baseId !== operation.expectedBase ||
			!(await isCurrentOperationRevision(args.store, operation, change.activeRevisionId))
		)
			throw new Error('Operation allowance owner, episode or checkpoint is stale.')
		if (prior) {
			if (prior.kind === 'operation-redo-stop-requested') {
				const payload = operationRedoStopReceiptPipe(prior.payload)
				if (
					payload instanceof PipeError ||
					prior.changeId !== change.id ||
					prior.operationId !== operation.id ||
					prior.sourceId !== operation.expectedSource ||
					prior.baseId !== operation.expectedBase ||
					payload.mode !== args.mode ||
					payload.checkpointId !== checkpoint.id ||
					payload.episodeId !== episode.id ||
					payload.decidedBy !== args.decidedBy ||
					payload.expectedLimit !== args.expectedLimit ||
					!isDeepStrictEqual(payload.expectedOperation, args.expectedOperation) ||
					!isDeepStrictEqual(payload.expectedEpisode, episode) ||
					!isDeepStrictEqual(operation, {
						...payload.expectedOperation,
						desiredControl: 'stopping',
						updatedAt: prior.createdAt,
					})
				)
					throw new Error('Operation redo stop replay conflicts with immutable intent.')
				// This request owns Stop intent only. A distinct request with the fresh
				// cessation checkpoint authorizes allowance after the owner stops.
				return { status: 'stopping' as const, operation, receipt: prior, replayed: true }
			}
			const payload = operationAllowanceReceiptPipe(prior.payload)
			if (payload instanceof PipeError) throw new Error('Operation allowance replay payload is malformed.')
			const grant = await args.store.read(grantSchema, payload.grantId)
			const decision = await args.store.read(decisionSchema, payload.decisionId)
			const authorization = await args.store.read(receiptSchema, payload.authorizationId)
			if (
				prior.kind !== 'operation-allowance-granted' ||
				prior.changeId !== change.id ||
				prior.operationId !== operation.id ||
				prior.payload.mode !== args.mode ||
				prior.payload.checkpointId !== checkpoint.id ||
				prior.payload.expectedLimit !== args.expectedLimit ||
				!isDeepStrictEqual(prior.payload.expectedOperation, args.expectedOperation) ||
				!grant ||
				!decision ||
				decision.decidedBy !== args.decidedBy ||
				decision.checkpointId !== checkpoint.id ||
				grant.episodeId !== episode.id ||
				grant.operationId !== operation.id ||
				grant.grantedBy !== args.decidedBy ||
				decision.kind !== `operation-${args.mode}` ||
				decision.disposition !== 'granted' ||
				decision.changeId !== change.id ||
				prior.sourceId !== operation.expectedSource ||
				prior.baseId !== operation.expectedBase ||
				grant.changeId !== change.id ||
				grant.kind !== episode.kind ||
				payload.expectedEpisode.id !== episode.id ||
				payload.expectedEpisode.operationId !== operation.id ||
				payload.expectedEpisode.changeId !== change.id ||
				payload.expectedEpisode.kind !== episode.kind ||
				payload.expectedEpisode.limit !== args.expectedLimit ||
				decision.digest !==
					createHash('sha256')
						.update(
							JSON.stringify({
								operation: payload.expectedOperation,
								episode: payload.expectedEpisode,
								checkpoint,
								count: Number(grant.count),
								mode: args.mode,
							}),
						)
						.digest('hex') ||
				decision.createdAt !== prior.createdAt ||
				grant.createdAt !== prior.createdAt ||
				!authorization ||
				authorization.kind !== 'failure-grant-authorized' ||
				authorization.changeId !== change.id ||
				authorization.operationId !== operation.id ||
				authorization.sourceId !== operation.expectedSource ||
				authorization.baseId !== operation.expectedBase ||
				!isDeepStrictEqual(authorization.payload, { expectedLimit: args.expectedLimit, grant })
			)
				throw new Error('Operation allowance replay conflicts with immutable authorization.')
			return { status: 'granted' as const, operation, episode, grant, decision, receipt: prior, replayed: true }
		}
		if (!isDeepStrictEqual(operation, args.expectedOperation) || episode.limit !== args.expectedLimit)
			throw new Error('Operation allowance expected observations changed.')
		const episodeCreations = (await args.store.readHistory(receiptSchema)).filter(
			(row) =>
				row.kind === 'failure-episode-opened' &&
				row.changeId === change.id &&
				row.operationId === operation.id &&
				row.payload.episodeId === episode.id,
		)
		if (
			episodeCreations.length !== 1 ||
			episodeCreations[0]!.sourceId !== operation.expectedSource ||
			episodeCreations[0]!.baseId !== operation.expectedBase ||
			episodeCreations[0]!.payload.kind !== episode.kind
		)
			throw new Error('Operation allowance episode creation authority is missing or competing.')
		const ownedCheckpoint =
			(checkpoint.kind === 'failure-episode-opened' && checkpoint.id === episodeCreations[0]!.id) ||
			((checkpoint.kind === 'execution-terminal' || checkpoint.kind === 'execution-writer-unknown') &&
				resources.some(
					(row) =>
						row.operationId === operation.id &&
						row.id === checkpoint.payload.resourceId &&
						row.executionId === checkpoint.payload.executionId,
				))
		if (!ownedCheckpoint)
			throw new Error('Operation allowance requires the exact episode or owned execution checkpoint.')
		const owned = resources.filter(
			(row) => row.changeId === change.id && row.operationId === operation.id && row.state !== 'released',
		)
		const active = owned.some((row) => row.state === 'active' || row.state === 'reserved')
		const count = config.config.work[episode.kind].maxAttempts
		if (count === 0) throw new Error('Current configured Operation allowance is zero.')
		const stopConfig = await loadConfig(args.store.identity.projectRoot)
		if (
			resolveStoragePath(stopConfig.config, args.store.identity.projectRoot) !== args.store.identity.filePath ||
			stopConfig.config.work[episode.kind].maxAttempts !== count
		)
			throw new Error('Operation allowance configuration changed before stop authorization.')
		if (active) {
			if (args.mode !== 'redo') throw new Error('Active Operation requires redo stop before allowance.')
			if (operation.desiredControl !== 'running')
				throw new Error('Active Operation already has Stop intent; replay its exact request.')
			const now = new Date().toISOString()
			const receipt = {
				...operationReceipt(
					change.id,
					operation,
					'operation-redo-stop-requested',
					{
						mode: args.mode,
						checkpointId: checkpoint.id,
						episodeId: episode.id,
						expectedLimit: args.expectedLimit,
						expectedOperation: operation,
						expectedEpisode: episode,
						decidedBy: args.decidedBy,
					},
					now,
				),
				id: args.requestId,
			}
			const stopped = await args.store.appendReceiptAndTransition(
				operationSchema,
				operation.id,
				operation,
				receipt,
				(current) => ({
					...current,
					desiredControl: 'stopping' as const,
					updatedAt: now,
				}),
			)
			if (!isDeepStrictEqual(await args.store.read(receiptSchema, receipt.id), receipt))
				throw new Error('Operation redo Stop intent readback differs.')
			return { status: 'stopping' as const, operation: stopped, receipt, replayed: false }
		}
		if (operation.desiredControl !== 'running') {
			const { readStoppedAttemptContinuation } = await import('./execution-transports.ts')
			const { readWriterClaim } = await import('./ownership.ts')
			for (const resource of owned) {
				const claim = readWriterClaim(resource)
				const attempt = claim ? await args.store.read(attemptSchema, claim.attemptId) : null
				if (!claim || !attempt || claim.checkpointId !== checkpoint.id || !resource.branch)
					throw new Error('Redo cessation checkpoint is not exact.')
				await readStoppedAttemptContinuation({
					store: args.store,
					operation,
					attempt,
					resource,
					binding: {
						projectRoot: args.store.identity.projectRoot,
						projectId: args.store.identity.projectId,
						storeFilePath: args.store.identity.filePath,
						workspacePath: resource.path,
						branch: resource.branch,
					},
				})
			}
			if (owned.length === 0) throw new Error('Stopped Operation has no original cessation authority.')
		}
		const currentConfig = await loadConfig(args.store.identity.projectRoot)
		if (
			resolveStoragePath(currentConfig.config, args.store.identity.projectRoot) !==
				args.store.identity.filePath ||
			currentConfig.config.work[episode.kind].maxAttempts !== count
		)
			throw new Error('Operation allowance configuration changed before authorization.')
		const now = new Date().toISOString(),
			grantId = randomUUID(),
			decisionId = randomUUID()
		const digest = createHash('sha256')
			.update(JSON.stringify({ operation, episode, checkpoint, count, mode: args.mode }))
			.digest('hex')
		const decision = validateStoredRecord(decisionSchema, {
			id: decisionId,
			changeId: change.id,
			kind: `operation-${args.mode}`,
			checkpointId: checkpoint.id,
			digest,
			disposition: 'granted',
			decidedBy: args.decidedBy,
			createdAt: now,
		})
		const grant = validateStoredRecord(grantSchema, {
			id: grantId,
			changeId: change.id,
			operationId: operation.id,
			episodeId: episode.id,
			kind: episode.kind,
			count: String(count),
			grantedBy: args.decidedBy,
			createdAt: now,
		})
		await args.store.insertImmutable(decisionSchema, decision)
		const authorization = operationReceipt(
			change.id,
			operation,
			'failure-grant-authorized',
			{ expectedLimit: episode.limit, grant },
			now,
		)
		await args.store.insertImmutable(receiptSchema, authorization)
		const running =
			operation.desiredControl === 'running'
				? operation
				: await args.store.appendReceiptAndTransition(
						operationSchema,
						operation.id,
						operation,
						operationReceipt(
							change.id,
							operation,
							'operation-redo-authorized',
							{ decisionId, checkpointId: checkpoint.id },
							now,
						),
						(current) => ({ ...current, desiredControl: 'running' as const, updatedAt: now }),
					)
		const { applyAuthorizedFailureGrant } = await import('./recovery.ts')
		const savedEpisode = await applyAuthorizedFailureGrant({
			store: args.store,
			grant,
			authorizationReceiptId: authorization.id,
		})
		const receipt = {
			...operationReceipt(
				change.id,
				running,
				'operation-allowance-granted',
				{
					mode: args.mode,
					checkpointId: checkpoint.id,
					expectedLimit: args.expectedLimit,
					expectedOperation: args.expectedOperation,
					expectedEpisode: episode,
					grantId,
					decisionId,
					authorizationId: authorization.id,
				},
				now,
			),
			id: args.requestId,
		}
		await args.store.insertImmutable(receiptSchema, receipt)
		if (!isDeepStrictEqual(await args.store.read(receiptSchema, receipt.id), receipt))
			throw new Error('Operation allowance readback differs.')
		return {
			status: 'granted' as const,
			operation: running,
			episode: savedEpisode,
			grant,
			decision,
			receipt,
			replayed: false,
		}
	})
}

export function approveOperationCheckpoint(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	checkpointId: string
	decidedBy: string
}): Promise<OperationRecord> {
	return withGitReadController(() => decideOperationCheckpoint({ ...args, disposition: 'approved' }))
}
export function rejectOperationCheckpoint(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	checkpointId: string
	decidedBy: string
	feedback?: string
}): Promise<OperationRecord> {
	return decideOperationCheckpoint({ ...args, disposition: 'rejected', feedback: args.feedback })
}

async function decideOperationCheckpoint(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	checkpointId: string
	decidedBy: string
	disposition: 'approved' | 'rejected'
	feedback?: string
}): Promise<OperationRecord> {
	let currentGateRecord: GateRecord | null = null
	if (args.disposition === 'approved') {
		const initialToken = await args.store.read(receiptSchema, args.checkpointId)
		if (
			!initialToken ||
			initialToken.kind !== 'operation-checkpoint' ||
			initialToken.changeId !== args.changeId ||
			initialToken.operationId !== args.operationId
		)
			throw new Error('Checkpoint is missing or foreign.')
		const initialBinding = validateCheckpointBinding(initialToken.payload.binding)
		const initialOperation = await args.store.read(operationSchema, args.operationId)
		const initialMarker = initialOperation?.metadata.approvalCheckpoint
		if (
			!initialOperation ||
			!isRecord(initialMarker) ||
			initialMarker.checkpointId !== initialToken.id ||
			initialMarker.digest !== initialToken.payload.digest ||
			initialMarker.disposition !== 'pending'
		)
			throw new Error('Checkpoint is stale or already decided.')
		const currentBusinessOperation = {
			...initialOperation,
			metadata: { ...initialOperation.metadata },
			updatedAt: initialBinding.operation.updatedAt,
		}
		delete currentBusinessOperation.metadata.approvalCheckpoint
		const displayedOperation = { ...initialBinding.operation, metadata: { ...initialBinding.operation.metadata } }
		delete displayedOperation.metadata.approvalCheckpoint
		if (!isDeepStrictEqual(currentBusinessOperation, displayedOperation))
			throw new Error('Current Operation binding differs from the displayed checkpoint.')
		const preflight = await args.store.withSession(() =>
			readOperationCheckpointBinding(
				args.store,
				args.changeId,
				args.operationId,
				initialBinding.candidate.id,
				initialBinding.gateContext,
			),
		)
		if (checkpointDigest(preflight) !== initialToken.payload.digest)
			throw new Error('Checkpoint binding changed; refresh the token.')
		try {
			currentGateRecord = await currentGate(args.store, initialBinding.gateContext)
		} catch (error) {
			throw new Error(
				`Current verification evidence is absent or held: ${error instanceof Error ? error.message : String(error)}`,
				{ cause: error },
			)
		}
	}
	const token = await args.store.read(receiptSchema, args.checkpointId)
	if (
		!token ||
		token.kind !== 'operation-checkpoint' ||
		token.changeId !== args.changeId ||
		token.operationId !== args.operationId
	)
		throw new Error('Checkpoint is missing or foreign.')
	const tokenBinding = validateCheckpointBinding(token.payload.binding)
	const initialOperation = await args.store.read(operationSchema, args.operationId)
	const initialMarker = initialOperation?.metadata.approvalCheckpoint
	if (
		!initialOperation ||
		!isRecord(initialMarker) ||
		initialMarker.checkpointId !== token.id ||
		initialMarker.digest !== token.payload.digest ||
		initialMarker.disposition !== 'pending'
	)
		throw new Error('Checkpoint is stale or already decided.')
	if (
		args.disposition === 'approved' &&
		currentGateRecord &&
		(currentGateRecord.id !== tokenBinding.gateContext.gateId ||
			(currentGateRecord.status !== 'passed' && currentGateRecord.status !== 'empty'))
	)
		throw new Error('Current verification evidence is absent or held.')
	return args.store.withSession(async () => {
		const operation = await args.store.read(operationSchema, args.operationId),
			currentToken = await args.store.read(receiptSchema, args.checkpointId)
		if (
			!operation ||
			operation.changeId !== args.changeId ||
			!currentToken ||
			currentToken.kind !== 'operation-checkpoint' ||
			currentToken.changeId !== args.changeId ||
			currentToken.operationId !== args.operationId
		)
			throw new Error('Checkpoint is missing or foreign.')
		const hold = operation.metadata.approvalCheckpoint
		if (
			!isRecord(hold) ||
			hold.checkpointId !== currentToken.id ||
			hold.disposition !== 'pending' ||
			hold.digest !== currentToken.payload.digest
		)
			throw new Error('Checkpoint binding changed after display.')
		const currentBusinessOperation = {
			...operation,
			metadata: { ...operation.metadata },
			updatedAt: tokenBinding.operation.updatedAt,
		}
		delete currentBusinessOperation.metadata.approvalCheckpoint
		const displayedOperation = { ...tokenBinding.operation, metadata: { ...tokenBinding.operation.metadata } }
		delete displayedOperation.metadata.approvalCheckpoint
		if (!isDeepStrictEqual(currentBusinessOperation, displayedOperation))
			throw new Error('Current Operation binding differs from the displayed checkpoint.')
		if (
			operation.desiredControl !== 'running' ||
			operation.status !== 'pending' ||
			currentToken.sourceId !== operation.expectedSource ||
			currentToken.baseId !== operation.expectedBase
		)
			throw new Error('Operation source/base/control/status changed after display.')
		if (
			args.disposition === 'approved' &&
			currentGateRecord &&
			(currentGateRecord.id !== tokenBinding.gateContext.gateId ||
				(currentGateRecord.status !== 'passed' && currentGateRecord.status !== 'empty') ||
				tokenBinding.change.closedAt !== null)
		)
			throw new Error('Current verification evidence or Change authority changed after display.')
		const latestAttempt = await args.store.read(attemptSchema, tokenBinding.gateContext.attemptId)
		if (
			!latestAttempt ||
			latestAttempt.changeId !== args.changeId ||
			latestAttempt.operationId !== args.operationId
		)
			throw new Error('Host-selected Attempt changed after display.')
		if (args.disposition === 'approved') {
			const approvalAdmission = await readOperationCheckpointBinding(
				args.store,
				args.changeId,
				args.operationId,
				tokenBinding.candidate.id,
				tokenBinding.gateContext,
			)
			if (approvalAdmission.candidate.id !== tokenBinding.candidate.id)
				throw new Error('Checkpoint Candidate is not the latest persisted Candidate.')
			const currentOperationForGate = await args.store.read(operationSchema, args.operationId)
			if (
				!currentOperationForGate ||
				!(await readExactOperationCheckpointProducer({
					store: args.store,
					currentOperation: currentOperationForGate,
					gateContext: tokenBinding.gateContext,
				}))
			)
				throw new Error('Current checkpoint bindings changed after display.')
		}
		if (
			tokenBinding.change.id !== args.changeId ||
			tokenBinding.operation.id !== args.operationId ||
			tokenBinding.candidate.changeId !== args.changeId ||
			tokenBinding.candidate.operationId !== args.operationId
		)
			throw new Error('Checkpoint binding is foreign.')
		const storedDigest = checkpointDigest(tokenBinding)
		if (storedDigest !== token.payload.digest) throw new Error('Stored checkpoint binding digest is invalid.')
		const latest = await readOperationCheckpointBinding(
			args.store,
			args.changeId,
			args.operationId,
			tokenBinding.candidate.id,
			tokenBinding.gateContext,
		)
		const currentHold = latest.operation.metadata.approvalCheckpoint
		if (
			!isRecord(currentHold) ||
			currentHold.checkpointId !== currentToken.id ||
			currentHold.digest !== currentToken.payload.digest ||
			currentHold.disposition !== 'pending'
		)
			throw new Error('Checkpoint is stale or already decided.')
		const digest = checkpointDigest(latest)
		if (digest !== token.payload.digest) throw new Error('Checkpoint binding changed; refresh the token.')
		if (
			args.disposition === 'approved' &&
			(!latest.gates.some(({ gate }) => gate.id === tokenBinding.gateContext.gateId) ||
				latest.gates.some(({ gate }) => gate.status !== 'passed' && gate.status !== 'empty'))
		)
			throw new Error('Current verification evidence is absent or held.')
		if (args.disposition === 'approved') {
			const findings = await listCurrentFindings({ store: args.store, changeId: args.changeId })
			if (findings.some((row) => row.finding.disposition === 'unresolved'))
				throw new Error('Operation approval cannot waive unresolved Findings.')
			const finalGate = await currentGate(args.store, tokenBinding.gateContext)
			if (
				finalGate.id !== tokenBinding.gateContext.gateId ||
				(finalGate.status !== 'passed' && finalGate.status !== 'empty')
			)
				throw new Error('Current verification evidence changed at the approval Decision boundary.')
		}
		const now = new Date().toISOString(),
			decisionId = randomUUID()
		const decision: DecisionRecord = {
			id: decisionId,
			changeId: args.changeId,
			kind: `operation-${args.disposition}`,
			checkpointId: currentToken.id,
			digest,
			disposition: args.disposition,
			decidedBy: args.decidedBy,
			createdAt: now,
		}
		await args.store.insertImmutable(decisionSchema, decision)
		const finalOperation = latest.operation
		const receipt = operationReceipt(
			args.changeId,
			finalOperation,
			`operation-checkpoint-${args.disposition}`,
			{ checkpointId: currentToken.id, digest, decisionId, feedback: args.feedback ?? null },
			now,
		)
		const updated = await args.store.appendReceiptAndTransition(
			operationSchema,
			finalOperation.id,
			finalOperation,
			receipt,
			(current) => ({
				...current,
				metadata: {
					...current.metadata,
					approvalCheckpoint: {
						checkpointId: currentToken.id,
						digest,
						disposition: args.disposition,
						decisionId,
						...(args.feedback === undefined ? {} : { feedback: args.feedback }),
					},
				},
				updatedAt: now,
			}),
		)
		return updated
	})
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const timestamp = '2026-01-01T00:00:00.000Z'
	const operation = (overrides: Partial<OperationRecord> = {}): OperationRecord => ({
		id: '10000000-0000-4000-8000-000000000001',
		changeId: '1',
		revisionId: '10000000-0000-4000-8000-000000000002',
		kind: 'sliceImplement',
		sliceIds: ['2'],
		expectedVersion: '1',
		sourceRef: null,
		destinationRef: null,
		expectedSource: null,
		expectedBase: null,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: timestamp,
		...overrides,
	})
	const proposal = (overrides: Partial<ProposalRecord> = {}): ProposalRecord => ({
		id: '10000000-0000-4000-8000-000000000003',
		changeId: '1',
		expectedRevisionId: '10000000-0000-4000-8000-000000000002',
		diff: '[]',
		digest: 'digest',
		impact: { directlyAffected: ['2'], crossAffected: [], sliceIds: ['2'] },
		existingWorkDisposition: 'preserve',
		decision: 'pending',
		createdAt: timestamp,
		decidedAt: null,
		...overrides,
	})
	const resource = (overrides: Partial<ResourceRecord> = {}): ResourceRecord => ({
		id: '10000000-0000-4000-8000-000000000004',
		changeId: '1',
		operationId: operation().id,
		executionId: null,
		kind: 'slice',
		path: '/workspace',
		branch: null,
		ownerInvocationId: null,
		state: 'held',
		inventory: [],
		metadata: {},
		updatedAt: timestamp,
		...overrides,
	})

	describe('selectCurrentOperationHolds', () => {
		test('authenticates exact pending proposal history and holds its direct and dependent operations only', async () => {
			const { createRevisionSnapshot, createRevisionProposalBinding } = await import('./revisions.ts')
			const change: ChangeRecord = {
				id: '1',
				title: 'change',
				body: 'body',
				targetBranch: 'main',
				changeBranch: null,
				createdAt: timestamp,
				closedAt: null,
				activeRevisionId: operation().revisionId,
				materialization: {},
			}
			const slices: SliceRecord[] = [
				{
					id: '1',
					changeId: '1',
					title: 'one',
					body: 'body',
					blockedBy: [],
					readyForAgent: true,
					sliceBranch: null,
					createdAt: timestamp,
					closedAt: null,
					implementedAt: null,
					auditedAt: null,
					materialization: {},
				},
				{
					id: '2',
					changeId: '1',
					title: 'two',
					body: 'body',
					blockedBy: ['1'],
					readyForAgent: true,
					sliceBranch: null,
					createdAt: timestamp,
					closedAt: null,
					implementedAt: null,
					auditedAt: null,
					materialization: {},
				},
				{
					id: '3',
					changeId: '1',
					title: 'three',
					body: 'body',
					blockedBy: [],
					readyForAgent: true,
					sliceBranch: null,
					createdAt: timestamp,
					closedAt: null,
					implementedAt: null,
					auditedAt: null,
					materialization: {},
				},
			]
			const before = createRevisionSnapshot(change, slices)
			const after = createRevisionSnapshot(
				change,
				slices.map((slice) => (slice.id === '1' ? { ...slice, body: 'proposed' } : slice)),
			)
			const currentRevision: RevisionRecord = {
				id: operation().revisionId,
				changeId: '1',
				revision: '1',
				parentRevisionId: null,
				contract: before.contract,
				blockerGraph: before.blockerGraph,
				approvedAt: timestamp,
				approvedBy: 'human',
			}
			const binding = createRevisionProposalBinding(currentRevision, before, after, ['1'], [], 'preserve')
			const proposalId = '10000000-0000-4000-8000-000000000003'
			const requestId = '10000000-0000-4000-8000-000000000005'
			const currentProposal: ProposalRecord = {
				id: proposalId,
				changeId: '1',
				expectedRevisionId: currentRevision.id,
				diff: binding.diff,
				digest: binding.digest,
				impact: binding.impact,
				existingWorkDisposition: 'preserve',
				decision: 'pending',
				createdAt: timestamp,
				decidedAt: null,
			}
			const admission: ReceiptRecord = {
				id: requestId,
				changeId: '1',
				operationId: null,
				kind: 'revision-proposal-admitted',
				sourceId: null,
				baseId: null,
				createdAt: timestamp,
				payload: {
					proposalId,
					requestId,
					expectedRevisionId: currentRevision.id,
					before,
					after,
					directlyAffected: ['1'],
					crossAffected: [],
					existingWorkDisposition: 'preserve',
					diff: binding.diff,
					digest: binding.digest,
					impact: binding.impact,
				},
			}
			const authority = authenticateRevisionProposal({
				proposal: currentProposal,
				currentRevision,
				currentRevisionId: currentRevision.id,
				currentSnapshot: before,
				receipts: [admission],
				decisions: [],
			})
			expect(authority).toMatchObject({ state: 'pending', bindingKey: requestId })
			const holds = selectCurrentOperationHolds({
				changeId: '1',
				activeRevisionId: currentRevision.id,
				operations: [
					operation({ id: 'op-one', sliceIds: ['1'] }),
					operation({ id: 'op-two', sliceIds: ['2'] }),
					operation({ id: 'op-three', sliceIds: ['3'] }),
				],
				proposals: [currentProposal],
				resources: [],
				authorizationEvidence: { receipts: [admission], decisions: [] },
				revisionContext: { change, currentRevision, currentSlices: slices },
				sliceScope: {
					changeId: '1',
					revisionId: currentRevision.id,
					graph: slices.map(({ id, blockedBy }) => ({ id, blockedBy })),
				},
			})
			expect(
				holds
					.filter((item) => item.reason === 'pending-revision-proposal')
					.map((item) => [item.operationId, item.proposalBindingId]),
			).toEqual([
				['op-one', requestId],
				['op-two', requestId],
			])
		})

		test('holds malformed and unauthenticated proposals change-wide rather than releasing overlap scope', () => {
			const pending = selectCurrentOperationHolds({
				changeId: '1',
				activeRevisionId: operation().revisionId,
				operations: [operation({ id: 'op-one' }), operation({ id: 'op-two', sliceIds: ['9'] })],
				proposals: [proposal({ impact: { sliceIds: ['999'] } })],
				resources: [],
				sliceScope: {
					changeId: '1',
					revisionId: operation().revisionId,
					graph: [
						{ id: '2', blockedBy: [] },
						{ id: '9', blockedBy: [] },
					],
				},
			})
			expect(
				pending
					.filter((hold) => hold.proposalId === proposal().id && hold.reason === 'stale-revision')
					.map((hold) => hold.operationId),
			).toEqual(['op-one', 'op-two'])
		})

		test('refuses an operation scoped to an unknown Slice even with no proposal', () => {
			const op = operation({ sliceIds: ['999'] })
			const args = {
				changeId: '1',
				activeRevisionId: op.revisionId,
				operations: [op],
				proposals: [],
				resources: [],
				operationId: op.id,
				expectedRevisionId: op.revisionId,
				expectedOperation: op,
				sliceScope: { changeId: '1', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] },
			}
			expect(selectActionableOperation(args)).toMatchObject({
				operation: null,
				holds: [{ reason: 'invalid-scope' }],
			})
		})

		test('requires a revision-and-Change bound graph for nonempty operation scopes, but preserves empty change-wide scope', () => {
			const op = operation()
			const args = {
				changeId: '1',
				activeRevisionId: op.revisionId,
				operations: [op],
				proposals: [],
				resources: [],
				operationId: op.id,
				expectedRevisionId: op.revisionId,
				expectedOperation: op,
			}
			expect(selectActionableOperation(args)).toMatchObject({ operation: null })
			expect(
				selectActionableOperation({
					...args,
					sliceScope: { changeId: '9', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] },
				}),
			).toMatchObject({ operation: null })
			const wholeChange = operation({ sliceIds: [] })
			expect(
				selectActionableOperation({ ...args, operations: [wholeChange], expectedOperation: wholeChange })
					.operation?.id,
			).toBe(op.id)
		})

		test('retains actual control, status and unreleased resource holds', () => {
			const op = operation({ desiredControl: 'stopping', status: 'running' })
			const held = selectCurrentOperationHolds({
				changeId: '1',
				activeRevisionId: op.revisionId,
				operations: [op],
				proposals: [],
				resources: [
					resource({ operationId: op.id, state: 'held' }),
					resource({ id: 'released', operationId: op.id, state: 'released' }),
				],
				sliceScope: { changeId: '1', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] },
			})
			expect(held.map(({ reason, resourceId }) => [reason, resourceId])).toEqual([
				['operation-control', null],
				['operation-status', null],
				['active-resource', resource().id],
			])
		})

		test('treats an unscoped proposal as a conservative change-wide hold', () => {
			const held = selectCurrentOperationHolds({
				changeId: '1',
				activeRevisionId: 'new-revision',
				operations: [operation({ sliceIds: ['9'] })],
				proposals: [proposal({ impact: {} })],
				resources: [],
			})
			expect(held.map((item) => item.reason)).toEqual(['stale-revision', 'invalid-scope', 'stale-revision'])
		})

		test('selects host-scoped current operation only when the exact current proposal binding matches', async () => {
			const { createRevisionSnapshot, createRevisionProposalBinding } = await import('./revisions.ts')
			const op = operation()
			const proposalOperation = operation({
				id: '10000000-0000-4000-8000-000000000009',
				expectedVersion: '2',
				expectedSource: 'old-source',
				expectedBase: 'old-base',
			})
			const change: ChangeRecord = {
				id: '1',
				title: 'change',
				body: 'body',
				targetBranch: 'main',
				changeBranch: null,
				createdAt: timestamp,
				closedAt: null,
				activeRevisionId: op.revisionId,
				materialization: {},
			}
			const slice: SliceRecord = {
				id: '2',
				changeId: '1',
				title: 'slice',
				body: 'body',
				blockedBy: [],
				readyForAgent: true,
				sliceBranch: null,
				createdAt: timestamp,
				closedAt: null,
				implementedAt: null,
				auditedAt: null,
				materialization: {},
			}
			const before = createRevisionSnapshot(change, [slice])
			const after = createRevisionSnapshot(change, [{ ...slice, title: 'revised slice' }])
			const revision: RevisionRecord = {
				id: op.revisionId,
				changeId: '1',
				revision: '1',
				parentRevisionId: null,
				contract: before.contract,
				blockerGraph: before.blockerGraph,
				approvedAt: timestamp,
				approvedBy: 'human',
			}
			const binding = createRevisionProposalBinding(revision, before, after, ['2'], [], 'preserve')
			const currentProposal = proposal({ diff: binding.diff, digest: binding.digest, impact: binding.impact })
			const admission: ReceiptRecord = {
				id: '10000000-0000-4000-8000-000000000005',
				changeId: '1',
				operationId: null,
				kind: 'revision-proposal-admitted',
				sourceId: null,
				baseId: null,
				createdAt: timestamp,
				payload: {
					proposalId: currentProposal.id,
					requestId: '10000000-0000-4000-8000-000000000005',
					expectedRevisionId: op.revisionId,
					before,
					after,
					directlyAffected: ['2'],
					crossAffected: [],
					existingWorkDisposition: 'preserve',
					diff: binding.diff,
					digest: binding.digest,
					impact: binding.impact,
				},
			}
			const args = {
				changeId: '1',
				activeRevisionId: op.revisionId,
				operations: [op, proposalOperation],
				proposals: [currentProposal],
				resources: [],
				authorizationEvidence: { receipts: [admission], decisions: [] },
				revisionContext: { change, currentRevision: revision, currentSlices: [slice] },
				sliceScope: { changeId: '1', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] },
				operationId: op.id,
				expectedRevisionId: op.revisionId,
				expectedOperation: op,
			}
			expect(selectActionableOperation(args)).toMatchObject({
				operation: null,
				holds: [{ proposalId: currentProposal.id, reason: 'pending-revision-proposal' }],
			})
			expect(
				selectActionableOperation({ ...args, proposals: [proposal({ ...currentProposal, digest: 'stale' })] }),
			).toMatchObject({
				operation: null,
			})
			expect(
				selectActionableOperation({
					...args,
					proposals: [proposal({ ...currentProposal, id: proposalOperation.id })],
				}),
			).toMatchObject({ operation: null })
			expect(() => selectActionableOperation({ ...args, expectedOperation: proposalOperation })).toThrow(
				/operation source expectation/i,
			)
			expect(() =>
				selectActionableOperation({ ...args, proposals: [], expectedOperation: proposalOperation }),
			).toThrow(/operation source expectation/i)
			expect(selectActionableOperation({ ...args, proposals: [] }).operation?.id).toBe(op.id)
		})
	})
}
