import { createHash, randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { PipeError, v } from 'valleyed'

import { validateBlockerGraph, type BlockerGraphInput } from './revisions.ts'
import { candidateSchema, changeSchema, decisionSchema, executionSchema, gateSchema, operationSchema, proposalSchema, receiptSchema, resourceSchema, revisionSchema, validateStoredRecord, type CandidateRecord, type ChangeRecord, type DecisionRecord, type ExecutionRecord, type GateRecord, type OperationRecord, type ProposalRecord, type ReceiptRecord, type ResourceRecord, type RevisionRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'

export type CurrentOperationHold = Readonly<{
	operationId: string
	proposalId: string | null
	resourceId: string | null
	reason: 'pending-revision-proposal' | 'operation-approval' | 'operation-control' | 'operation-status' | 'stale-revision' | 'active-resource' | 'invalid-scope'
	detail: string
}>

export type ActionableOperationSelection = Readonly<{
	operation: OperationRecord | null
	holds: readonly CurrentOperationHold[]
}>

export type OperationAuthorizationEvidence = Readonly<{
	receipts: readonly ReceiptRecord[]
	decisions: readonly DecisionRecord[]
}>

/** Pure current holds derived from actual persisted Proposal, Operation and Resource records. */
export function selectCurrentOperationHolds(args: {
	changeId: string
	activeRevisionId: string | null
	operations: readonly OperationRecord[]
	proposals: readonly ProposalRecord[]
	resources: readonly ResourceRecord[]
	authorizationEvidence?: OperationAuthorizationEvidence
	sliceScope?: { changeId: string; revisionId: string; graph: BlockerGraphInput }
}): readonly CurrentOperationHold[] {
	const holds: CurrentOperationHold[] = []
	let knownSliceIds: Set<string> | null = null
	if (args.sliceScope?.changeId === args.changeId && args.sliceScope.revisionId === args.activeRevisionId) {
		try { knownSliceIds = new Set(validateBlockerGraph(args.sliceScope.graph).map((node) => node.id)) } catch { /* Unknown scope conservatively holds. */ }
	}
	const pending = args.proposals.filter((proposal) => proposal.changeId === args.changeId && proposal.decision === 'pending')
	const resourcesByOperation = new Map<string, ResourceRecord[]>()
	for (const resource of args.resources) {
		if (resource.changeId !== args.changeId || resource.state === 'released') continue
		const list = resourcesByOperation.get(resource.operationId) ?? []
		list.push(resource)
		resourcesByOperation.set(resource.operationId, list)
	}

	for (const operation of args.operations) {
		if (operation.changeId !== args.changeId) continue
		if (operation.revisionId !== args.activeRevisionId) holds.push(Object.freeze({ operationId: operation.id, proposalId: null, resourceId: null, reason: 'stale-revision', detail: 'Operation revision differs from current active revision.' }))
		const operationScope = new Set(operation.sliceIds)
		if (operationScope.size > 0 && (knownSliceIds === null || [...operationScope].some((id) => !knownSliceIds.has(id))))
			holds.push(Object.freeze({ operationId: operation.id, proposalId: null, resourceId: null, reason: 'invalid-scope', detail: 'Operation Slice scope is not known in the current Change revision.' }))
		for (const proposal of pending) {
			if (proposal.expectedRevisionId !== args.activeRevisionId) {
				holds.push(Object.freeze({
					operationId: operation.id, proposalId: proposal.id, resourceId: null, reason: 'stale-revision',
					detail: 'A pending revision proposal is not bound to the current active revision; preserve the conservative hold.',
				}))
				continue
			}
			const proposedScope = proposalSliceIds(proposal, knownSliceIds)
			const overlaps = operationScope.size === 0 || proposedScope === null || proposedScope.size === 0
				|| [...operationScope].some((id) => proposedScope.has(id))
			if (overlaps) holds.push(Object.freeze({
				operationId: operation.id,
				proposalId: proposal.id,
				resourceId: null,
				reason: 'pending-revision-proposal',
				detail: 'A pending revision proposal affects this operation scope.',
			}))
		}
		if (operation.desiredControl !== 'running') holds.push(Object.freeze({
			operationId: operation.id, proposalId: null, resourceId: null, reason: 'operation-control',
			detail: `Operation control is ${operation.desiredControl}.`,
		}))
		const approvalCheckpoint = operation.metadata.approvalCheckpoint
		if (Object.hasOwn(operation.metadata, 'approvalCheckpoint')) {
			const marker = approvalCheckpointMarkerValidator(approvalCheckpoint)
			const markerMalformed = marker instanceof PipeError || !isDeepStrictEqual(marker, approvalCheckpoint)
			const approvedEvidenceValid = !markerMalformed && marker.disposition === 'approved'
				&& args.authorizationEvidence !== undefined && hasBackedOperationApproval(operation, marker, args.authorizationEvidence)
			if (markerMalformed || marker.disposition !== 'approved' || !approvedEvidenceValid) holds.push(Object.freeze({
				operationId: operation.id, proposalId: null, resourceId: null, reason: 'operation-approval',
				detail: markerMalformed ? 'Operation authorization checkpoint metadata is malformed.'
					: marker.disposition === 'approved' ? 'Approved authorization marker lacks its exact immutable checkpoint/Decision/receipt chain.'
						: `Operation authorization checkpoint is ${marker.disposition}.`,
			}))
		}
		if (operation.status !== 'pending') holds.push(Object.freeze({
			operationId: operation.id, proposalId: null, resourceId: null, reason: 'operation-status',
			detail: `Operation status is ${operation.status}; only pending operations are actionable.`,
		}))
		for (const resource of resourcesByOperation.get(operation.id) ?? []) holds.push(Object.freeze({
			operationId: operation.id, proposalId: null, resourceId: resource.id, reason: 'active-resource',
			detail: `Operation resource is ${resource.state}.`,
		}))
	}
	return Object.freeze(holds)
}

export function selectActionableOperation(args: Parameters<typeof selectCurrentOperationHolds>[0] & {
	operationId: string
	expectedRevisionId: string
	expectedOperation: OperationRecord
}): ActionableOperationSelection {
	const operation = args.operations.find((item) => item.id === args.operationId && item.changeId === args.changeId) ?? null
	if (!operation) throw new Error(`Host-selected Operation '${args.operationId}' is missing from current Change scope.`)
	if (operation.revisionId !== args.expectedRevisionId || args.expectedRevisionId !== args.activeRevisionId)
		throw new Error('Host-selected Operation is not bound to the exact active Revision.')
	if (!isDeepStrictEqual(operation, args.expectedOperation))
		throw new Error('Host-selected Operation source expectation differs from its independent expected binding.')
	const holds = selectCurrentOperationHolds({ ...args, operations: [operation] })
	if (holds.length > 0) return Object.freeze({ operation: null, holds })
	return Object.freeze({ operation, holds: Object.freeze([]) })
}

/** Read selection inputs and authorization records together from the authoritative store. */
export async function selectStoredActionableOperation(args: Omit<Parameters<typeof selectActionableOperation>[0], 'operations' | 'proposals' | 'resources' | 'authorizationEvidence'> & {
	store: WorkflowStore
}): Promise<ActionableOperationSelection> {
	return args.store.withSession(async () => {
		const [operations, proposals, resources, receipts, decisions] = await Promise.all([
			args.store.list(operationSchema), args.store.list(proposalSchema), args.store.list(resourceSchema),
			args.store.readHistory(receiptSchema), args.store.readHistory(decisionSchema),
		])
		return selectActionableOperation({ ...args, operations, proposals, resources, authorizationEvidence: { receipts, decisions } })
	})
}

export type OperationCheckpointBinding = Readonly<{ change: ChangeRecord; revision: RevisionRecord; operation: OperationRecord; candidate: CandidateRecord; candidateReceipt: ReceiptRecord; resources: readonly ResourceRecord[]; gates: readonly { gate: GateRecord; execution: ExecutionRecord; terminalReceipt: ReceiptRecord }[] }>
export type OperationCheckpoint = Readonly<{ id: string; changeId: string; operationId: string; candidateId: string; digest: string; createdAt: string; approvable: boolean; binding: OperationCheckpointBinding }>
export type OperationCheckpointResult = Readonly<{ checkpoint: OperationCheckpoint; operation: OperationRecord }>

function isRecord(value: unknown): value is Record<string, unknown> { return typeof value === 'object' && value !== null && !Array.isArray(value) }
const approvalCheckpointMarkerValidator = v.compile(v.or([
	v.merge(v.record(v.in(['checkpointId', 'digest', 'disposition', 'displayedAt', 'priorUpdatedAt'] as const), v.any()), v.object({
		checkpointId: receiptSchema.pkField.pipe,
		digest: decisionSchema.fields.digest.pipe,
		disposition: v.in(['pending'] as const),
		displayedAt: operationSchema.fields.updatedAt.pipe,
		priorUpdatedAt: operationSchema.fields.updatedAt.pipe,
	})),
	v.merge(v.record(v.in(['checkpointId', 'digest', 'disposition', 'decisionId', 'feedback'] as const), v.any()), v.object({
		checkpointId: receiptSchema.pkField.pipe,
		digest: decisionSchema.fields.digest.pipe,
		disposition: v.in(['rejected'] as const),
		decisionId: decisionSchema.pkField.pipe,
		feedback: v.optional(v.string()),
	})),
	v.merge(v.record(v.in(['checkpointId', 'digest', 'disposition', 'decisionId'] as const), v.any()), v.object({
		checkpointId: receiptSchema.pkField.pipe,
		digest: decisionSchema.fields.digest.pipe,
		disposition: v.in(['approved'] as const),
		decisionId: decisionSchema.pkField.pipe,
	})),
]), { allErrors: true })

function hasBackedOperationApproval(operation: OperationRecord, marker: Record<string, unknown>, evidence: OperationAuthorizationEvidence): boolean {
	const { checkpointId, digest, decisionId } = marker
	if (typeof checkpointId !== 'string' || typeof digest !== 'string' || typeof decisionId !== 'string') return false
	const checkpoints = evidence.receipts.filter((row) => row.id === checkpointId && row.kind === 'operation-checkpoint')
	if (checkpoints.length !== 1) return false
	const checkpoint = checkpoints[0]!
	if (!isExactStoredRecord(receiptSchema, checkpoint)
		|| checkpoint.changeId !== operation.changeId || checkpoint.operationId !== operation.id
		|| checkpoint.sourceId !== operation.expectedSource || checkpoint.baseId !== operation.expectedBase || checkpoint.payload.digest !== digest
		|| !isRecord(checkpoint.payload.binding)) return false
	let binding: OperationCheckpointBinding
	try { binding = validateCheckpointBinding(checkpoint.payload.binding) } catch { return false }
	if (binding.change.id !== operation.changeId || binding.change.activeRevisionId !== operation.revisionId
		|| binding.revision.id !== operation.revisionId || binding.revision.changeId !== operation.changeId
		|| binding.operation.id !== operation.id || binding.operation.changeId !== operation.changeId || binding.operation.revisionId !== operation.revisionId
		|| binding.candidate.changeId !== operation.changeId || binding.candidate.operationId !== operation.id || binding.candidate.revisionId !== operation.revisionId
		|| binding.candidateReceipt.changeId !== operation.changeId || binding.candidateReceipt.operationId !== operation.id
		|| binding.candidateReceipt.kind !== 'candidate-admitted' || binding.candidateReceipt.payload.candidateId !== binding.candidate.id
		|| binding.candidateReceipt.sourceId !== operation.expectedSource || binding.candidateReceipt.baseId !== operation.expectedBase
		|| binding.operation.expectedSource !== operation.expectedSource || binding.operation.expectedBase !== operation.expectedBase
		|| Object.hasOwn(binding.operation.metadata, 'approvalCheckpoint') || binding.operation.updatedAt > checkpoint.createdAt) return false
	if (checkpointDigest(binding) !== digest) return false
	const checkpointDecisionRows = evidence.decisions.filter((row) => row.checkpointId === checkpoint.id)
	if (checkpointDecisionRows.length !== 1 || checkpointDecisionRows[0]!.id !== decisionId) return false
	const decision = checkpointDecisionRows[0]!
	if (!isExactStoredRecord(decisionSchema, decision)
		|| decision.changeId !== operation.changeId || decision.checkpointId !== checkpoint.id
		|| decision.kind !== 'operation-approved' || decision.digest !== digest || decision.disposition !== 'approved'
		|| decision.createdAt !== operation.updatedAt) return false
	const allDecisionReceipts = evidence.receipts.filter((row) => (row.kind === 'operation-checkpoint-approved' || row.kind === 'operation-checkpoint-rejected')
		&& (row.payload.checkpointId === checkpoint.id || row.payload.decisionId === decisionId))
	if (allDecisionReceipts.length !== 1 || allDecisionReceipts[0]!.kind !== 'operation-checkpoint-approved') return false
	const decisionReceipts = allDecisionReceipts.filter((row) => row.changeId === operation.changeId && row.operationId === operation.id
		&& row.payload.checkpointId === checkpoint.id && row.payload.decisionId === decisionId)
	if (decisionReceipts.length !== 1) return false
	const decisionReceipt = decisionReceipts[0]!
	if (!isExactStoredRecord(receiptSchema, decisionReceipt)
		|| decisionReceipt.payload.decisionId !== decision.id || decisionReceipt.payload.digest !== digest || decisionReceipt.createdAt !== decision.createdAt
		|| decisionReceipt.sourceId !== operation.expectedSource || decisionReceipt.baseId !== operation.expectedBase) return false
	const displayReceipts = evidence.receipts.filter((row) => row.kind === 'operation-checkpoint-displayed'
		&& row.changeId === operation.changeId && row.operationId === operation.id
		&& row.payload.checkpointId === checkpoint.id && row.payload.digest === digest)
	if (displayReceipts.length !== 1) return false
	const displayReceipt = displayReceipts[0]!
	if (!isExactStoredRecord(receiptSchema, displayReceipt)
		|| checkpoint.createdAt !== displayReceipt.createdAt || displayReceipt.createdAt > decisionReceipt.createdAt
		|| displayReceipt.sourceId !== operation.expectedSource || displayReceipt.baseId !== operation.expectedBase) return false
	if (binding.change.id !== operation.changeId || binding.operation.id !== operation.id || binding.operation.revisionId !== operation.revisionId
		|| binding.operation.expectedSource !== operation.expectedSource || binding.operation.expectedBase !== operation.expectedBase
		|| Object.hasOwn(binding.operation.metadata, 'approvalCheckpoint') || binding.operation.updatedAt > displayReceipt.createdAt) return false
	if (checkpointDigest(binding) !== digest) return false
	const checkpointOperation = { ...binding.operation, metadata: { ...binding.operation.metadata } }
	const currentOperation = { ...operation, metadata: { ...operation.metadata }, updatedAt: binding.operation.updatedAt }
	delete currentOperation.metadata.approvalCheckpoint
	return isDeepStrictEqual(checkpointOperation, currentOperation)
}

function isExactStoredRecord<S extends typeof receiptSchema | typeof decisionSchema>(schema: S, record: unknown): boolean {
	try { return isDeepStrictEqual(validateStoredRecord(schema, record), record) } catch { return false }
}

const checkpointBindingShapeValidator = v.compile(v.merge(
	v.record(v.in(['change', 'revision', 'operation', 'candidate', 'candidateReceipt', 'resources', 'gates'] as const), v.any()),
	v.object({
		change: v.any(), revision: v.any(), operation: v.any(), candidate: v.any(), candidateReceipt: v.any(),
		resources: v.array(v.any()), gates: v.array(v.object({ gate: v.any(), execution: v.any(), terminalReceipt: v.any() })),
	}),
), { allErrors: true })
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
		gates: Object.freeze(shape.gates.map(({ gate, execution, terminalReceipt }) => Object.freeze({
			gate: validateStoredRecord(gateSchema, gate),
			execution: validateStoredRecord(executionSchema, execution),
			terminalReceipt: validateStoredRecord(receiptSchema, terminalReceipt),
		}))),
	}
	if (!isDeepStrictEqual(binding, value)) throw new Error('Checkpoint binding is not an exact persisted schema record.')
	return Object.freeze(binding)
}
function stableValue(value: unknown): unknown { return Array.isArray(value) ? value.map(stableValue) : isRecord(value) ? Object.fromEntries(Object.keys(value).sort().map((key) => [key, stableValue(value[key])])) : value }
function operationBusinessUpdatedAt(operation: OperationRecord): string {
	const checkpoint = operation.metadata.approvalCheckpoint
	if (isRecord(checkpoint) && checkpoint.displayedAt === operation.updatedAt && typeof checkpoint.priorUpdatedAt === 'string') return checkpoint.priorUpdatedAt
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
	return createHash('sha256').update(JSON.stringify(canonicalCheckpointBinding(binding)), 'utf8').digest('hex')
}
function operationReceipt(changeId: string, operation: OperationRecord, kind: string, payload: Record<string, unknown>, createdAt: string): ReceiptRecord {
	return { id: randomUUID(), changeId, operationId: operation.id, kind, sourceId: operation.expectedSource, baseId: operation.expectedBase, payload, createdAt }
}

async function readOperationCheckpointBinding(store: WorkflowStore, changeId: string, operationId: string, candidateId: string): Promise<OperationCheckpointBinding> {
	const [change, operation, candidate, candidates, revisions, receipts, resources, gates, executions] = await Promise.all([
		store.read(changeSchema, changeId), store.read(operationSchema, operationId), store.read(candidateSchema, candidateId), store.list(candidateSchema),
		store.list(revisionSchema), store.readHistory(receiptSchema), store.list(resourceSchema), store.list(gateSchema), store.readHistory(executionSchema),
	])
	if (!change || !operation || !candidate || operation.changeId !== changeId || candidate.changeId !== changeId || candidate.operationId !== operationId) throw new Error('Checkpoint Change/Operation/Candidate is missing or foreign.')
	if (change.activeRevisionId === null || change.activeRevisionId !== operation.revisionId || candidate.revisionId !== operation.revisionId) throw new Error('Checkpoint is not bound to the exact active Revision.')
	const revision = revisions.find((row) => row.id === operation.revisionId && row.changeId === changeId)
	if (!revision) throw new Error('Checkpoint active Revision is missing or foreign.')
	const operationCandidates = candidates.filter((row) => row.changeId === changeId && row.operationId === operationId)
	const newestAt = operationCandidates.reduce((latest, row) => row.createdAt > latest ? row.createdAt : latest, '')
	const newest = operationCandidates.filter((row) => row.createdAt === newestAt)
	if (newest.length !== 1 || newest[0]!.id !== candidateId) throw new Error('Candidate is not the unique latest persisted Candidate.')
	const candidateRows = receipts.filter((row) => row.kind === 'candidate-admitted' && row.changeId === changeId && row.operationId === operationId && row.payload.candidateId === candidateId)
	if (candidateRows.length !== 1 || candidateRows[0]!.sourceId !== operation.expectedSource || candidateRows[0]!.baseId !== operation.expectedBase || candidate.baseSha !== operation.expectedBase) throw new Error('Candidate admission source/base binding is stale or ambiguous.')
	const candidateReceipt = candidateRows[0]!
	const executionId = candidateReceipt.payload.executionId
	const resourceId = candidateReceipt.payload.resourceId
	if (typeof executionId !== 'string' || typeof resourceId !== 'string') throw new Error('Candidate admission lacks execution/resource IDs.')
	const producerExecutions = executions.filter((row) => row.id === executionId && row.changeId === changeId && row.operationId === operationId)
	const resource = resources.find((row) => row.id === resourceId && row.changeId === changeId && row.operationId === operationId)
	const terminalRows = receipts.filter((row) => row.kind === 'execution-terminal' && row.changeId === changeId && row.operationId === operationId && row.payload.executionId === executionId)
	if (producerExecutions.length !== 1 || !resource || resource.executionId !== executionId || resource.state !== 'released' || terminalRows.length !== 1
		|| terminalRows[0]!.sourceId !== operation.expectedSource || terminalRows[0]!.baseId !== operation.expectedBase || terminalRows[0]!.payload.candidateId !== candidateId
		|| terminalRows[0]!.payload.stdoutClosed !== true || terminalRows[0]!.payload.stderrClosed !== true) throw new Error('Candidate lacks exact producer stop/resource terminal evidence.')
	const gateRows = gates.filter((gate) => gate.changeId === changeId && gate.candidateId === candidateId)
	const latestByStep = new Map<string, GateRecord[]>()
	for (const gate of gateRows) { const rows = latestByStep.get(gate.step) ?? []; if (!rows.length || gate.createdAt > rows[0]!.createdAt) latestByStep.set(gate.step, [gate]); else if (gate.createdAt === rows[0]!.createdAt) rows.push(gate) }
	const evidence = [...latestByStep.values()].flat().map((gate) => {
		if (gate.baseSha !== candidate.baseSha) throw new Error(`Gate '${gate.id}' base differs from Candidate.`)
		const matches = executions.filter((row) => row.metadata.gateId === gate.id && row.changeId === changeId && row.operationId === operationId)
		if (matches.length !== 1) throw new Error(`Gate '${gate.id}' has ambiguous Execution.`)
		const execution = matches[0]!
		const admission = execution.metadata.finalAdmission
		if (execution.revisionId !== candidate.revisionId || execution.outcome !== gate.status || execution.metadata.outcomeSnapshot !== gate.status || execution.metadata.gateKind !== 'verification'
			|| execution.metadata.candidateId !== candidateId || execution.contextSnapshot.sourceKey !== gate.sourceKey || execution.contextSnapshot.baseSha !== gate.baseSha
			|| execution.contextSnapshot.inputKey !== gate.inputKey || JSON.stringify(execution.contextSnapshot.policy) !== JSON.stringify(gate.policy)
			|| !isRecord(admission) || (gate.status === 'passed' || gate.status === 'empty') && (admission.admissible !== true || admission.reason !== null)) throw new Error(`Gate '${gate.id}' evidence is stale.`)
		const terminal = receipts.filter((row) => row.kind === 'verification-gate-terminal' && row.changeId === changeId && row.operationId === operationId && row.payload.gateId === gate.id && row.payload.executionId === execution.id)
		if (terminal.length !== 1 || terminal[0]!.sourceId !== operation.expectedSource || terminal[0]!.baseId !== operation.expectedBase || terminal[0]!.payload.candidateId !== candidateId
			|| terminal[0]!.payload.stdoutClosed !== true || terminal[0]!.payload.stderrClosed !== true || terminal[0]!.payload.outputPersistenceComplete !== true) throw new Error(`Gate '${gate.id}' lacks terminal receipt.`)
		return { gate, execution, terminalReceipt: terminal[0]! }
	})
	return Object.freeze({ change, revision, operation, candidate, candidateReceipt, resources: Object.freeze(resources.filter((row) => row.changeId === changeId && row.operationId === operationId).sort((a, b) => a.id.localeCompare(b.id))), gates: Object.freeze(evidence) })
}

export async function createOperationCheckpoint(args: { store: WorkflowStore; changeId: string; operationId: string; candidateId: string }): Promise<OperationCheckpointResult> {
	return args.store.withSession(async () => {
		const binding = await readOperationCheckpointBinding(args.store, args.changeId, args.operationId, args.candidateId)
		if (binding.operation.desiredControl !== 'running' || binding.operation.status !== 'pending') throw new Error('Operation is not awaiting human authorization.')
		const approvable = binding.gates.length > 0 && binding.gates.every(({ gate }) => gate.status === 'passed')
		const createdAt = new Date().toISOString(), id = randomUUID()
		const priorUpdatedAt = operationBusinessUpdatedAt(binding.operation)
		const digestBinding = { ...binding, operation: { ...binding.operation, metadata: { ...binding.operation.metadata, approvalCheckpoint: { checkpointId: id, digest: '', disposition: 'pending', displayedAt: createdAt, priorUpdatedAt } }, updatedAt: createdAt } }
		const digest = checkpointDigest(digestBinding)
		await args.store.insertImmutable(receiptSchema, { id, changeId: args.changeId, operationId: args.operationId, kind: 'operation-checkpoint', sourceId: binding.operation.expectedSource, baseId: binding.operation.expectedBase, payload: { digest, binding }, createdAt })
		const operation = await args.store.appendReceiptAndTransition(operationSchema, args.operationId, binding.operation,
			operationReceipt(args.changeId, binding.operation, 'operation-checkpoint-displayed', { checkpointId: id, digest }, createdAt),
			(current) => ({ ...current, metadata: { ...current.metadata, approvalCheckpoint: { checkpointId: id, digest, disposition: 'pending', displayedAt: createdAt, priorUpdatedAt } }, updatedAt: createdAt }))
		return Object.freeze({ checkpoint: Object.freeze({ id, changeId: args.changeId, operationId: args.operationId, candidateId: args.candidateId, digest, createdAt, approvable, binding }), operation })
	})
}

export function approveOperationCheckpoint(args: { store: WorkflowStore; changeId: string; operationId: string; checkpointId: string; decidedBy: string }): Promise<OperationRecord> { return decideOperationCheckpoint({ ...args, disposition: 'approved' }) }
export function rejectOperationCheckpoint(args: { store: WorkflowStore; changeId: string; operationId: string; checkpointId: string; decidedBy: string; feedback?: string }): Promise<OperationRecord> { return decideOperationCheckpoint({ ...args, disposition: 'rejected', feedback: args.feedback }) }

async function decideOperationCheckpoint(args: { store: WorkflowStore; changeId: string; operationId: string; checkpointId: string; decidedBy: string; disposition: 'approved' | 'rejected'; feedback?: string }): Promise<OperationRecord> {
	return args.store.withSession(async () => {
		const operation = await args.store.read(operationSchema, args.operationId), token = await args.store.read(receiptSchema, args.checkpointId)
		if (!operation || operation.changeId !== args.changeId || !token || token.kind !== 'operation-checkpoint' || token.changeId !== args.changeId || token.operationId !== args.operationId) throw new Error('Checkpoint is missing or foreign.')
		const hold = operation.metadata.approvalCheckpoint
		if (!isRecord(hold) || hold.checkpointId !== token.id || hold.digest !== token.payload.digest || hold.disposition !== 'pending') throw new Error('Checkpoint is stale or already decided.')
		if (operation.desiredControl !== 'running' || operation.status !== 'pending' || token.sourceId !== operation.expectedSource || token.baseId !== operation.expectedBase) throw new Error('Operation source/base/control/status changed after display.')
		const tokenBinding = validateCheckpointBinding(token.payload.binding)
		if (tokenBinding.change.id !== args.changeId || tokenBinding.operation.id !== args.operationId || tokenBinding.candidate.changeId !== args.changeId || tokenBinding.candidate.operationId !== args.operationId)
			throw new Error('Checkpoint binding is foreign.')
		const storedDigest = checkpointDigest(tokenBinding)
		if (storedDigest !== token.payload.digest) throw new Error('Stored checkpoint binding digest is invalid.')
		const latest = await readOperationCheckpointBinding(args.store, args.changeId, args.operationId, tokenBinding.candidate.id)
		const currentHold = latest.operation.metadata.approvalCheckpoint
		if (!isRecord(currentHold) || currentHold.checkpointId !== token.id || currentHold.digest !== token.payload.digest || currentHold.disposition !== 'pending') throw new Error('Checkpoint is stale or already decided.')
		const digest = checkpointDigest(latest)
		if (digest !== token.payload.digest) throw new Error('Checkpoint binding changed; refresh the token.')
		if (args.disposition === 'approved' && (!latest.gates.length || latest.gates.some(({ gate }) => gate.status !== 'passed'))) throw new Error('Current verification evidence is absent or held.')
		const now = new Date().toISOString(), decisionId = randomUUID()
		const decision: DecisionRecord = { id: decisionId, changeId: args.changeId, kind: `operation-${args.disposition}`, checkpointId: token.id, digest, disposition: args.disposition, decidedBy: args.decidedBy, createdAt: now }
		await args.store.insertImmutable(decisionSchema, decision)
		const currentOperation = latest.operation
		const receipt = operationReceipt(args.changeId, currentOperation, `operation-checkpoint-${args.disposition}`, { checkpointId: token.id, digest, decisionId, feedback: args.feedback ?? null }, now)
		const updated = await args.store.appendReceiptAndTransition(operationSchema, currentOperation.id, currentOperation, receipt,
			(current) => ({ ...current, metadata: { ...current.metadata, approvalCheckpoint: { checkpointId: token.id, digest, disposition: args.disposition, decisionId, ...(args.feedback === undefined ? {} : { feedback: args.feedback }) } }, updatedAt: now }))
		return updated
	})
}

function proposalSliceIds(proposal: ProposalRecord, knownSliceIds: Set<string> | null): Set<string> | null {
	const ids = proposal.impact.sliceIds
	if (knownSliceIds === null || !Array.isArray(ids) || ids.some((id) => typeof id !== 'string' || !knownSliceIds.has(id))) return null
	return new Set(ids as string[])
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const timestamp = '2026-01-01T00:00:00.000Z'
	const operation = (overrides: Partial<OperationRecord> = {}): OperationRecord => ({
		id: '10000000-0000-4000-8000-000000000001', changeId: '1', revisionId: '10000000-0000-4000-8000-000000000002',
		kind: 'sliceImplement', sliceIds: ['2'], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null,
		expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp, ...overrides,
	})
	const proposal = (overrides: Partial<ProposalRecord> = {}): ProposalRecord => ({
		id: '10000000-0000-4000-8000-000000000003', changeId: '1', expectedRevisionId: '10000000-0000-4000-8000-000000000002',
		diff: '[]', digest: 'digest', impact: { directlyAffected: ['2'], crossAffected: [], sliceIds: ['2'] },
		existingWorkDisposition: 'preserve', decision: 'pending', createdAt: timestamp, decidedAt: null, ...overrides,
	})
	const resource = (overrides: Partial<ResourceRecord> = {}): ResourceRecord => ({
		id: '10000000-0000-4000-8000-000000000004', changeId: '1', operationId: operation().id, executionId: null,
		kind: 'slice', path: '/workspace', branch: null, ownerInvocationId: null, state: 'held', inventory: [], metadata: {}, updatedAt: timestamp, ...overrides,
	})

	describe('selectCurrentOperationHolds', () => {
		test('retains unrelated pending proposal holds only for intersecting scope', () => {
			const proposalId = '10000000-0000-4000-8000-000000000003'
			const held = selectCurrentOperationHolds({ changeId: '1', activeRevisionId: proposal().expectedRevisionId,
				operations: [operation({ id: 'operation-2' }), operation({ id: 'other-op', sliceIds: ['9'] })],
				proposals: [proposal({ id: proposalId }), proposal({ id: 'other-proposal', impact: { directlyAffected: ['9'], crossAffected: [], sliceIds: ['9'] } })], resources: [],
			sliceScope: { changeId: '1', revisionId: operation().revisionId, graph: [{ id: '2', blockedBy: [] }, { id: '9', blockedBy: [] }] } })
			expect(held.filter((item) => item.reason === 'pending-revision-proposal').map((item) => [item.operationId, item.proposalId]))
				.toEqual([['operation-2', proposalId], ['other-op', 'other-proposal']])
		})

		test('holds an unknown proposal scope rather than treating it as unrelated', () => {
			const held = selectCurrentOperationHolds({ changeId: '1', activeRevisionId: operation().revisionId,
				operations: [operation()], proposals: [proposal({ impact: { sliceIds: ['999'] } })], resources: [],
				sliceScope: { changeId: '1', revisionId: operation().revisionId, graph: [{ id: '2', blockedBy: [] }] } })
			expect(held).toMatchObject([{ reason: 'pending-revision-proposal', proposalId: proposal().id }])
		})

		test('refuses an operation scoped to an unknown Slice even with no proposal', () => {
			const op = operation({ sliceIds: ['999'] })
			const args = { changeId: '1', activeRevisionId: op.revisionId, operations: [op], proposals: [], resources: [],
				operationId: op.id, expectedRevisionId: op.revisionId, expectedOperation: op,
				sliceScope: { changeId: '1', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] } }
			expect(selectActionableOperation(args)).toMatchObject({ operation: null, holds: [{ reason: 'invalid-scope' }] })
		})

		test('requires a revision-and-Change bound graph for nonempty operation scopes, but preserves empty change-wide scope', () => {
			const op = operation()
			const args = { changeId: '1', activeRevisionId: op.revisionId, operations: [op], proposals: [], resources: [], operationId: op.id, expectedRevisionId: op.revisionId, expectedOperation: op }
			expect(selectActionableOperation(args)).toMatchObject({ operation: null })
			expect(selectActionableOperation({ ...args, sliceScope: { changeId: '9', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] } })).toMatchObject({ operation: null })
			const wholeChange = operation({ sliceIds: [] })
			expect(selectActionableOperation({ ...args, operations: [wholeChange], expectedOperation: wholeChange }).operation?.id).toBe(op.id)
		})

		test('retains actual control, status and unreleased resource holds', () => {
			const op = operation({ desiredControl: 'stopping', status: 'running' })
			const held = selectCurrentOperationHolds({ changeId: '1', activeRevisionId: op.revisionId, operations: [op], proposals: [],
				resources: [resource({ operationId: op.id, state: 'held' }), resource({ id: 'released', operationId: op.id, state: 'released' })],
			sliceScope: { changeId: '1', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] } })
			expect(held.map(({ reason, resourceId }) => [reason, resourceId])).toEqual([
				['operation-control', null], ['operation-status', null], ['active-resource', resource().id],
			])
		})

		test('treats an unscoped proposal as a conservative change-wide hold', () => {
			const held = selectCurrentOperationHolds({ changeId: '1', activeRevisionId: 'new-revision',
				operations: [operation({ sliceIds: ['9'] })], proposals: [proposal({ impact: {} })], resources: [] })
			expect(held.map((item) => item.reason)).toEqual(['stale-revision', 'invalid-scope', 'stale-revision'])
		})

		test('selects host-scoped current operation only when the exact current proposal binding matches', async () => {
			const { createRevisionSnapshot, createRevisionProposalBinding } = await import('./revisions.ts')
			const op = operation()
			const proposalOperation = operation({ id: '10000000-0000-4000-8000-000000000009', expectedVersion: '2', expectedSource: 'old-source', expectedBase: 'old-base' })
		const change = { id: '1', title: 'change', body: 'body', targetBranch: 'main', changeBranch: null,
			createdAt: timestamp, closedAt: null, activeRevisionId: op.revisionId, materialization: {} }
			const slice = { id: '2', changeId: '1', title: 'slice', body: 'body', blockedBy: [], readyForAgent: true,
				sliceBranch: null, createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} }
			const snapshot = createRevisionSnapshot(change, [slice])
			const expected = createRevisionSnapshot(change, [{ ...slice, title: 'revised slice' }])
			const revisionToken = createRevisionProposalBinding({ id: op.revisionId, changeId: op.changeId }, snapshot, expected, ['2'], [], 'preserve')
			const currentProposal = proposal({ diff: revisionToken.diff, digest: revisionToken.digest, impact: revisionToken.impact })
			const args = { changeId: '1', activeRevisionId: op.revisionId, operations: [op, proposalOperation], proposals: [currentProposal], resources: [],
			sliceScope: { changeId: '1', revisionId: op.revisionId, graph: [{ id: '2', blockedBy: [] }] },
				operationId: op.id, expectedRevisionId: op.revisionId, currentSnapshot: snapshot, expectedSnapshot: expected, expectedOperation: op,
				directlyAffected: ['2'], crossAffected: [] }
			expect(selectActionableOperation(args)).toMatchObject({ operation: null, holds: [{ proposalId: currentProposal.id, reason: 'pending-revision-proposal' }] })
			expect(selectActionableOperation({ ...args, proposals: [proposal({ ...currentProposal, digest: 'stale' })] })).toMatchObject({ operation: null })
			expect(selectActionableOperation({ ...args, proposals: [proposal({ ...currentProposal, id: proposalOperation.id })] })).toMatchObject({ operation: null })
			expect(() => selectActionableOperation({ ...args, expectedOperation: proposalOperation })).toThrow(/operation source expectation/i)
			expect(() => selectActionableOperation({ ...args, proposals: [], expectedOperation: proposalOperation })).toThrow(/operation source expectation/i)
			expect(selectActionableOperation({ ...args, proposals: [] }).operation?.id).toBe(op.id)
		})
	})
}
