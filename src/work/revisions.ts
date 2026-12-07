import { createHash, randomUUID } from 'node:crypto'

import { PipeError, v } from 'valleyed'

import {
	attemptSchema,
	candidateSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	validateStoredRecord,
	type ChangeRecord,
	type DecisionRecord,
	type OperationRecord,
	type ProposalRecord,
	type ReceiptRecord,
	type RevisionRecord,
	type SliceRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'

/** A graph-shaped projection of real Slice records. */
export type BlockerGraphInput = readonly Pick<SliceRecord, 'id' | 'blockedBy'>[]

/** A detached, immutable and validated blocker graph. */
export type ValidatedBlockerGraph = readonly Readonly<{
	id: string
	blockedBy: readonly string[]
}>[]

export type RevisionImpactInput = {
	before: BlockerGraphInput
	after: BlockerGraphInput
	directlyAffected: readonly string[]
	crossAffected: readonly string[]
}

const blockerGraphPipe = v.array(
	v.object({
		id: sliceSchema.fields.id.pipe,
		blockedBy: sliceSchema.fields.blockedBy.pipe,
	}),
)
const compiledBlockerGraphPipe = v.compile(blockerGraphPipe, { allErrors: true })
const compiledSliceIdsPipe = v.compile(v.array(sliceSchema.fields.id.pipe), { allErrors: true })
export type BlockerGraphNode<T extends string | number> = {
	id: T
	blockedBy: readonly T[]
}

export type BlockerGraphIssue<T extends string | number> =
	| { kind: 'duplicate-id'; id: T }
	| { kind: 'unknown-reference'; id: T; reference: T }
	| { kind: 'self-reference'; id: T }
	| { kind: 'cycle'; path: T[] }

/** Validate duplicate IDs, references, self-edges and cycles on admitted graph nodes. */
export function validateBlockerGraphDomain<T extends string | number>(
	nodes: readonly BlockerGraphNode<T>[],
): BlockerGraphIssue<T> | null {
	const entries = new Map<T, BlockerGraphNode<T>>()
	for (const node of nodes) {
		if (entries.has(node.id)) return { kind: 'duplicate-id', id: node.id }
		entries.set(node.id, node)
	}

	for (const { id, blockedBy } of nodes) {
		for (const reference of blockedBy) {
			if (!entries.has(reference)) return { kind: 'unknown-reference', id, reference }
			if (reference === id) return { kind: 'self-reference', id }
		}
	}

	const visited = new Map<T, 0 | 1 | 2>()
	const path: T[] = []
	for (const root of entries.keys()) {
		if (visited.get(root)) continue
		const frames: { id: T; nextReference: number }[] = [{ id: root, nextReference: 0 }]
		visited.set(root, 1)
		path.push(root)
		while (frames.length) {
			const frame = frames[frames.length - 1]
			const blockedBy = entries.get(frame.id)!.blockedBy
			if (frame.nextReference === blockedBy.length) {
				frames.pop()
				path.pop()
				visited.set(frame.id, 2)
				continue
			}
			const reference = blockedBy[frame.nextReference++]
			const state = visited.get(reference)
			if (state === 1) return { kind: 'cycle', path: path.slice(path.indexOf(reference)).concat(reference) }
			if (state === 2) continue
			visited.set(reference, 1)
			path.push(reference)
			frames.push({ id: reference, nextReference: 0 })
		}
	}
	return null
}

/**
 * Validate a blocker graph using the stored Slice id and blocker pipes, then
 * return a sorted, detached snapshot. Reference, self-reference, duplicate-id,
 * and cycle checks are graph-domain checks performed after schema admission.
 */
export function validateBlockerGraph(value: unknown): ValidatedBlockerGraph {
	const admitted = compiledBlockerGraphPipe(value)
	if (admitted instanceof PipeError) {
		throw new Error(`Invalid blocker graph: ${formatPipeErrors(admitted)}`)
	}

	const issue = validateBlockerGraphDomain(admitted)
	if (issue) {
		switch (issue.kind) {
			case 'duplicate-id':
				throw new Error(`Invalid blocker graph: duplicate Slice id '${issue.id}'.`)
			case 'unknown-reference':
				throw new Error(
					`Invalid blocker graph: Slice '${issue.id}' blockedBy references unknown Slice '${issue.reference}'.`,
				)
			case 'self-reference':
				throw new Error(`Invalid blocker graph: Slice '${issue.id}' blockedBy contains a self-reference.`)
			case 'cycle':
				throw new Error(`Invalid blocker graph: blockedBy cycle detected: ${issue.path.join(' → ')}.`)
		}
	}
	const entries = new Map(admitted.map((entry) => [entry.id, entry]))

	return Object.freeze(
		[...entries.values()]
			.sort((left, right) => compareIds(left.id, right.id))
			.map(({ id, blockedBy }) =>
				Object.freeze({
					id,
					blockedBy: Object.freeze([...blockedBy].sort(compareIds)),
				}),
			),
	)
}

/**
 * Return directly and cross-affected Slices plus all dependents reachable in
 * either valid graph. IDs are exact strings and output order is binary
 * lexicographic (not locale-dependent). Removed nodes and edges remain visible
 * through `before`; traversal tolerates cycles that exist only in the graph
 * union because each revision is validated independently.
 */
export function expandRevisionImpact({
	before,
	after,
	directlyAffected,
	crossAffected,
}: RevisionImpactInput): string[] {
	const previous = validateBlockerGraph(before)
	const next = validateBlockerGraph(after)
	const directIds = validateSliceIds(directlyAffected, 'directlyAffected')
	const crossIds = validateSliceIds(crossAffected, 'crossAffected')

	const ids = new Set<string>()
	const dependents = new Map<string, Set<string>>()
	for (const graph of [previous, next]) {
		for (const { id, blockedBy } of graph) {
			ids.add(id)
			if (!dependents.has(id)) dependents.set(id, new Set())
			for (const blockerId of blockedBy) {
				ids.add(blockerId)
				let downstream = dependents.get(blockerId)
				if (!downstream) dependents.set(blockerId, (downstream = new Set()))
				downstream.add(id)
			}
		}
	}

	const seeds = [...directIds, ...crossIds]
	for (const id of seeds) {
		if (!ids.has(id))
			throw new Error(`Invalid revision impact: affected Slice '${id}' is not present in either blocker graph.`)
	}

	const affected = new Set<string>(seeds)
	const queue = [...affected]
	for (let index = 0; index < queue.length; index++) {
		for (const dependentId of dependents.get(queue[index]) ?? []) {
			if (affected.has(dependentId)) continue
			affected.add(dependentId)
			queue.push(dependentId)
		}
	}
	return [...affected].sort(compareIds)
}

function validateSliceIds(value: readonly string[], label: string): string[] {
	const admitted = compiledSliceIdsPipe(value)
	if (admitted instanceof PipeError) {
		throw new Error(`Invalid revision impact ${label}: ${formatPipeErrors(admitted)}`)
	}
	return admitted
}

function formatPipeErrors(error: PipeError): string {
	return error.messages.map(({ message, path }) => (path ? `${path}: ${message}` : message)).join('; ')
}

function compareIds(left: string, right: string): number {
	return left < right ? -1 : left > right ? 1 : 0
}

export type RevisionSnapshot = Readonly<{
	contract: Readonly<{
		change: Readonly<Record<string, unknown>>
		slices: Readonly<Record<string, Readonly<Record<string, unknown>>>>
	}>
	blockerGraph: Readonly<Record<string, readonly string[]>>
}>

export type RevisionProposalBinding = Readonly<{
	expectedRevisionId: string
	existingWorkDisposition: string
	diff: string
	digest: string
	impact: Readonly<{
		directlyAffected: readonly string[]
		crossAffected: readonly string[]
		sliceIds: readonly string[]
	}>
}>

export type RevisionCurrentBindingInput = Readonly<{
	currentRevisionId: string
	revisionChangeId: string
	expectedDisposition: string
	proposal: Pick<ProposalRecord, 'expectedRevisionId' | 'diff' | 'digest' | 'impact' | 'existingWorkDisposition'>
	currentOperation: Pick<
		OperationRecord,
		'id' | 'changeId' | 'revisionId' | 'expectedVersion' | 'expectedSource' | 'expectedBase'
	>
	proposalOperation: Pick<
		OperationRecord,
		'id' | 'changeId' | 'revisionId' | 'expectedVersion' | 'expectedSource' | 'expectedBase'
	>
	before: RevisionSnapshot
	after: RevisionSnapshot
	directlyAffected: readonly string[]
	crossAffected: readonly string[]
}>

/** Build a complete detached, stable-field snapshot from real Change and Slice records. */
export function createRevisionSnapshot(
	change: ChangeRecord,
	slices: readonly SliceRecord[],
	activeRevision?: RevisionRecord,
): RevisionSnapshot {
	const activeIds = activeRevision
		? new Set(Object.keys(revisionRecordSnapshot(activeRevision).contract.slices))
		: null
	const selected = slices.filter(
		(slice) => slice.changeId === change.id && (activeIds === null || activeIds.has(slice.id)),
	)
	const graph = validateBlockerGraph(selected)
	const byId = new Map(selected.map((slice) => [slice.id, slice]))
	const sliceContracts = Object.fromEntries(
		graph.map(({ id }) => {
			const slice = byId.get(id)!
			return [
				id,
				Object.freeze({
					id: slice.id,
					title: slice.title,
					body: slice.body,
					blockedBy: Object.freeze([...slice.blockedBy].sort(compareIds)),
					readyForAgent: slice.readyForAgent,
				}),
			]
		}),
	)
	const blockerGraph = Object.freeze(Object.fromEntries(graph.map(({ id, blockedBy }) => [id, blockedBy])))
	const contract = Object.freeze({
		change: Object.freeze({
			id: change.id,
			title: change.title,
			body: change.body,
			targetBranch: change.targetBranch,
		}),
		slices: Object.freeze(sliceContracts),
	}) as RevisionSnapshot['contract']
	return Object.freeze({ contract, blockerGraph })
}

/** Create deterministic diff and SHA-256 approval binding without changing either snapshot. */
export function createRevisionProposalBinding(
	revision: Pick<RevisionRecord, 'id' | 'changeId'>,
	before: RevisionSnapshot,
	after: RevisionSnapshot,
	directlyAffected: readonly string[],
	crossAffected: readonly string[],
	existingWorkDisposition: string,
): RevisionProposalBinding {
	const disposition = v.compile(proposalSchema.fields.existingWorkDisposition.pipe, { allErrors: true })(
		existingWorkDisposition,
	)
	if (disposition instanceof PipeError)
		throw new Error(`Invalid proposal disposition: ${formatPipeErrors(disposition)}`)
	const oldSnapshot = canonicalSnapshot(before)
	const newSnapshot = canonicalSnapshot(after)
	if (oldSnapshot.contract.change.id !== revision.changeId || newSnapshot.contract.change.id !== revision.changeId)
		throw new Error('Revision snapshot Change identity differs from its owning Revision.')
	const changedSliceIds = new Set([
		...Object.keys(oldSnapshot.contract.slices),
		...Object.keys(newSnapshot.contract.slices),
	])
	const changed = [...changedSliceIds].filter(
		(id) =>
			!deepEqual(oldSnapshot.contract.slices[id], newSnapshot.contract.slices[id]) ||
			!deepEqual(oldSnapshot.blockerGraph[id], newSnapshot.blockerGraph[id]) ||
			!deepEqual(oldSnapshot.contract.change, newSnapshot.contract.change),
	)
	const impact = canonicalImpact(
		[...directlyAffected, ...changed],
		crossAffected,
		Object.entries(oldSnapshot.blockerGraph).map(([id, blockedBy]) => ({ id, blockedBy: [...blockedBy] })),
		Object.entries(newSnapshot.blockerGraph).map(([id, blockedBy]) => ({ id, blockedBy: [...blockedBy] })),
	)
	const diff = JSON.stringify(jsonPatch(oldSnapshot, newSnapshot))
	const digest = sha256(
		JSON.stringify({
			expectedRevisionId: revision.id,
			changeId: revision.changeId,
			diff,
			impact,
			existingWorkDisposition: disposition,
		}),
	)
	return Object.freeze({
		expectedRevisionId: revision.id,
		diff,
		digest,
		impact,
		existingWorkDisposition: disposition,
	})
}

/** Recompute and exactly compare immutable proposal bytes against current revision and requested input. */
export function assertCurrentRevisionProposalBinding(args: RevisionCurrentBindingInput): RevisionProposalBinding {
	if (args.proposal.expectedRevisionId !== args.currentRevisionId)
		throw new Error('Revision proposal is bound to a stale current revision.')
	if (
		args.currentOperation.revisionId !== args.currentRevisionId ||
		args.proposalOperation.revisionId !== args.currentRevisionId
	)
		throw new Error('Revision proposal Operation revision differs from its current Revision.')
	const before = canonicalSnapshot(args.before)
	const after = canonicalSnapshot(args.after)
	if (
		args.revisionChangeId !== args.currentOperation.changeId ||
		before.contract.change.id !== args.revisionChangeId ||
		after.contract.change.id !== args.revisionChangeId
	)
		throw new Error('Revision snapshot Change identity differs from its bound Operation and Revision.')
	if (
		args.currentOperation.changeId !== args.proposalOperation.changeId ||
		args.currentOperation.id !== args.proposalOperation.id ||
		args.currentOperation.expectedVersion !== args.proposalOperation.expectedVersion ||
		args.currentOperation.expectedSource !== args.proposalOperation.expectedSource ||
		args.currentOperation.expectedBase !== args.proposalOperation.expectedBase
	)
		throw new Error('Revision proposal operation source expectation differs from the current Operation binding.')
	if (args.proposal.existingWorkDisposition !== args.expectedDisposition)
		throw new Error('Revision proposal existing-work disposition differs from the expected human decision.')
	const expected = createRevisionProposalBinding(
		{ id: args.currentRevisionId, changeId: args.revisionChangeId },
		before,
		after,
		args.directlyAffected,
		args.crossAffected,
		args.expectedDisposition,
	)
	if (args.proposal.diff !== expected.diff)
		throw new Error('Revision proposal diff differs from the exact current snapshot diff.')
	if (args.proposal.digest !== expected.digest)
		throw new Error('Revision proposal digest differs from the exact current revision/diff/impact token.')
	if (JSON.stringify(args.proposal.impact) !== JSON.stringify(expected.impact))
		throw new Error('Revision proposal impact differs from the recomputed direct/cross/dependent closure.')
	return expected
}

const changeContractPipe = v.merge(
	v.record(v.in(['id', 'title', 'body', 'targetBranch'] as const), v.any()),
	v.object({
		id: changeSchema.fields.id.pipe,
		title: changeSchema.fields.title.pipe,
		body: changeSchema.fields.body.pipe,
		targetBranch: changeSchema.fields.targetBranch.pipe,
	}),
)
const sliceContractPipe = v.merge(
	v.record(v.in(['id', 'title', 'body', 'blockedBy', 'readyForAgent'] as const), v.any()),
	v.object({
		id: sliceSchema.fields.id.pipe,
		title: sliceSchema.fields.title.pipe,
		body: sliceSchema.fields.body.pipe,
		blockedBy: sliceSchema.fields.blockedBy.pipe,
		readyForAgent: sliceSchema.fields.readyForAgent.pipe,
	}),
)
function revisionSnapshotPipe() {
	return v.merge(
		v.record(v.in(['contract', 'blockerGraph'] as const), v.any()),
		v.object({
			contract: v.merge(
				v.record(v.in(['change', 'slices'] as const), v.any()),
				v.object({
					change: changeContractPipe,
					slices: v.record(sliceSchema.fields.id.pipe, sliceContractPipe),
				}),
			),
			blockerGraph: v.record(sliceSchema.fields.id.pipe, sliceSchema.fields.blockedBy.pipe),
		}),
	)
}
const readRevisionSnapshot = v.compile(revisionSnapshotPipe(), { allErrors: true })

function canonicalSnapshot(snapshot: RevisionSnapshot): RevisionSnapshot {
	const admitted = readRevisionSnapshot(snapshot)
	if (admitted instanceof PipeError) throw new Error(`Invalid revision snapshot: ${formatPipeErrors(admitted)}`)
	const graphIds = Object.keys(admitted.blockerGraph).sort(compareIds)
	if (!deepEqual(graphIds, Object.keys(admitted.contract.slices).sort(compareIds)))
		throw new Error('Revision snapshot graph and contract Slice IDs do not correspond.')
	for (const id of graphIds) {
		const slice = admitted.contract.slices[id]
		if (
			slice.id !== id ||
			!deepEqual([...slice.blockedBy].sort(compareIds), [...admitted.blockerGraph[id]].sort(compareIds))
		)
			throw new Error('Revision snapshot Slice identity or blockers do not correspond to its graph.')
	}
	const rawGraph = Object.entries(admitted.blockerGraph).map(([id, blockedBy]) => ({ id, blockedBy }))
	const validated = validateBlockerGraph(rawGraph)
	const blockerGraph = Object.freeze(Object.fromEntries(validated.map(({ id, blockedBy }) => [id, blockedBy])))
	const contract = sortJsonObject(admitted.contract) as RevisionSnapshot['contract']
	return Object.freeze({ contract, blockerGraph })
}

const revisionSnapshotValuePipe = () =>
	v.define<unknown, RevisionSnapshot>((value) => {
		const admitted = readRevisionSnapshot(value)
		if (admitted instanceof PipeError) return admitted
		return value as RevisionSnapshot
	})
const sliceIdsValuePipe = () =>
	v.define<unknown, string>((value) => {
		const result = compiledSliceIdsPipe([value])
		return result instanceof PipeError ? result : (value as string)
	})

const proposalAdmissionPayloadPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'proposalId',
				'requestId',
				'expectedRevisionId',
				'before',
				'after',
				'directlyAffected',
				'crossAffected',
				'existingWorkDisposition',
				'diff',
				'digest',
				'impact',
			] as const),
			v.any(),
		),
		v.object({
			proposalId: proposalSchema.pkField.pipe,
			requestId: receiptSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			before: revisionSnapshotValuePipe(),
			after: revisionSnapshotValuePipe(),
			directlyAffected: v.array(sliceIdsValuePipe()),
			crossAffected: v.array(sliceIdsValuePipe()),
			existingWorkDisposition: proposalSchema.fields.existingWorkDisposition.pipe,
			diff: proposalSchema.fields.diff.pipe,
			digest: proposalSchema.fields.digest.pipe,
			impact: v.merge(
				v.record(v.in(['directlyAffected', 'crossAffected', 'sliceIds'] as const), v.any()),
				v.object({
					directlyAffected: v.array(sliceIdsValuePipe()),
					crossAffected: v.array(sliceIdsValuePipe()),
					sliceIds: v.array(sliceIdsValuePipe()),
				}),
			),
		}),
	),
	{ allErrors: true },
)
const proposalRejectionPayloadPipe = v.compile(
	v.merge(
		v.record(v.in(['proposalId', 'decisionId', 'digest'] as const), v.any()),
		v.object({
			proposalId: proposalSchema.pkField.pipe,
			decisionId: decisionSchema.pkField.pipe,
			digest: proposalSchema.fields.digest.pipe,
		}),
	),
	{ allErrors: true },
)

const pendingActivationImpactPipe = v.merge(
	v.record(v.in(['directlyAffected', 'crossAffected', 'sliceIds'] as const), v.any()),
	v.object({
		directlyAffected: v.array(sliceIdsValuePipe()),
		crossAffected: v.array(sliceIdsValuePipe()),
		sliceIds: v.array(sliceIdsValuePipe()),
	}),
)
const proposalApprovalPayloadPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'proposalId',
				'admissionId',
				'expectedRevisionId',
				'diff',
				'digest',
				'impact',
				'existingWorkDisposition',
				'decisionId',
			] as const),
			v.any(),
		),
		v.object({
			proposalId: proposalSchema.pkField.pipe,
			admissionId: receiptSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			diff: proposalSchema.fields.diff.pipe,
			digest: proposalSchema.fields.digest.pipe,
			impact: pendingActivationImpactPipe,
			existingWorkDisposition: v.in(['reuse', 'reassess', 'replace'] as const),
			decisionId: decisionSchema.pkField.pipe,
		}),
	),
	{ allErrors: true },
)

const nonblankDeciderPipe = () =>
	v
		.string()
		.pipe(
			v.define((value: string) => (value.trim().length > 0 ? value : PipeError.root('must not be blank', value))),
		)
const revisionProposalArgsPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'store',
				'changeId',
				'expectedRevisionId',
				'requestId',
				'after',
				'directlyAffected',
				'crossAffected',
				'existingWorkDisposition',
			] as const),
			v.any(),
		),
		v.object({
			store: v.define((value: unknown) => value),
			changeId: changeSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			requestId: receiptSchema.pkField.pipe,
			after: revisionSnapshotValuePipe(),
			directlyAffected: v.array(sliceIdsValuePipe()),
			crossAffected: v.array(sliceIdsValuePipe()),
			existingWorkDisposition: proposalSchema.fields.existingWorkDisposition.pipe,
		}),
	),
	{ allErrors: true },
)
const revisionRejectionArgsPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'store',
				'changeId',
				'proposalId',
				'expectedRevisionId',
				'digest',
				'decisionId',
				'decidedBy',
			] as const),
			v.any(),
		),
		v.object({
			store: v.define((value: unknown) => value),
			changeId: changeSchema.pkField.pipe,
			proposalId: proposalSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			digest: proposalSchema.fields.digest.pipe,
			decisionId: decisionSchema.pkField.pipe,
			decidedBy: nonblankDeciderPipe(),
		}),
	),
	{ allErrors: true },
)

type RevisionProposalAdmission = Readonly<{
	proposalId: string
	requestId: string
	expectedRevisionId: string
	before: RevisionSnapshot
	after: RevisionSnapshot
	directlyAffected: readonly string[]
	crossAffected: readonly string[]
	existingWorkDisposition: string
	diff: string
	digest: string
	impact: ProposalRecord['impact']
}>

export type RevisionProposalAuthority = Readonly<{
	state: 'pending' | 'rejected' | 'historical-rejected' | 'approved-pending-activation' | 'activated' | 'invalid'
	impact: RevisionProposalBinding['impact'] | null
	bindingKey: string | null
	reason: string | null
	pendingActivation: PendingRevisionActivation | null
	activation: Readonly<{ revisionId: string; receiptId: string }> | null
}>

/** Exact authenticated approval waiting for the separate activation service. */
export type PendingRevisionActivation = Readonly<{
	changeId: string
	proposalId: string
	admissionId: string
	decisionId: string
	expectedRevisionId: string
	digest: string
	existingWorkDisposition: 'reuse' | 'reassess' | 'replace'
	diff: string
	before: RevisionSnapshot
	after: RevisionSnapshot
	impact: RevisionProposalBinding['impact']
	approvedBy: string
	approvedAt: string
}>

function revisionRecordSnapshot(revision: RevisionRecord): RevisionSnapshot {
	const record = validateStoredRecord(revisionSchema, revision)
	if (!deepEqual(record, revision)) throw new Error('Stored Revision is not an exact schema record.')
	return canonicalSnapshot({
		contract: record.contract as RevisionSnapshot['contract'],
		blockerGraph: record.blockerGraph as RevisionSnapshot['blockerGraph'],
	})
}

function readProposalAdmission(receipt: ReceiptRecord): RevisionProposalAdmission {
	const admitted = proposalAdmissionPayloadPipe(receipt.payload)
	if (admitted instanceof PipeError) throw new Error('Revision proposal admission receipt binding is malformed.')
	const binding = {
		proposalId: admitted.proposalId,
		requestId: admitted.requestId,
		expectedRevisionId: admitted.expectedRevisionId,
		before: canonicalSnapshot(admitted.before as RevisionSnapshot),
		after: canonicalSnapshot(admitted.after as RevisionSnapshot),
		directlyAffected: admitted.directlyAffected,
		crossAffected: admitted.crossAffected,
		existingWorkDisposition: admitted.existingWorkDisposition,
		diff: admitted.diff,
		digest: admitted.digest,
		impact: admitted.impact as ProposalRecord['impact'],
	} satisfies RevisionProposalAdmission
	return Object.freeze(binding)
}

function authenticateHistoricalRejection(
	proposal: ProposalRecord,
	admission: RevisionProposalAdmission,
	admissionReceipt: ReceiptRecord,
	receipts: readonly ReceiptRecord[],
	decisions: readonly DecisionRecord[],
): RevisionProposalAuthority | null {
	const decisionsForProposal = decisions.filter((row) => row.checkpointId === proposal.id)
	const relatedReceipts = receipts.filter(
		(row) =>
			row.id !== admissionReceipt.id &&
			row.kind !== 'revision-proposal-admitted' &&
			(row.payload.proposalId === proposal.id ||
				(typeof row.payload.decisionId === 'string' &&
					decisionsForProposal.some((decision) => row.payload.decisionId === decision.id))),
	)
	if (decisionsForProposal.length !== 1 || relatedReceipts.length !== 1) return null
	const decision = decisionsForProposal[0]!
	const receipt = relatedReceipts[0]!
	if (receipt.kind === 'revision-activated') return null
	const decisioner = v.compile(nonblankDeciderPipe(), { allErrors: true })(decision.decidedBy)
	const payload = proposalRejectionPayloadPipe(receipt.payload)
	if (
		decisioner instanceof PipeError ||
		payload instanceof PipeError ||
		!deepEqual(validateStoredRecord(decisionSchema, decision), decision) ||
		!deepEqual(validateStoredRecord(receiptSchema, receipt), receipt) ||
		decision.kind !== 'revision-rejected' ||
		decision.disposition !== 'rejected' ||
		decision.changeId !== proposal.changeId ||
		decision.checkpointId !== proposal.id ||
		decision.digest !== proposal.digest ||
		receipt.kind !== 'revision-proposal-rejected' ||
		receipt.changeId !== proposal.changeId ||
		receipt.operationId !== null ||
		receipt.sourceId !== null ||
		receipt.baseId !== null ||
		receipt.createdAt !== decision.createdAt ||
		payload.proposalId !== proposal.id ||
		payload.decisionId !== decision.id ||
		payload.digest !== proposal.digest ||
		proposal.decision !== 'pending' ||
		proposal.decidedAt !== null
	)
		return null
	const oldBinding = createRevisionProposalBinding(
		{ id: admission.expectedRevisionId, changeId: proposal.changeId },
		admission.before,
		admission.after,
		admission.directlyAffected,
		admission.crossAffected,
		admission.existingWorkDisposition,
	)
	if (
		proposal.expectedRevisionId !== admission.expectedRevisionId ||
		proposal.digest !== oldBinding.digest ||
		proposal.diff !== oldBinding.diff ||
		proposal.existingWorkDisposition !== oldBinding.existingWorkDisposition ||
		!deepEqual(proposal.impact, oldBinding.impact) ||
		admission.diff !== oldBinding.diff ||
		admission.digest !== oldBinding.digest ||
		!deepEqual(admission.impact, oldBinding.impact)
	)
		return null
	return Object.freeze({
		state: 'historical-rejected',
		impact: oldBinding.impact,
		bindingKey: admissionReceipt.id,
		reason: null,
		pendingActivation: null,
		activation: null,
	})
}

/** Authenticate a pending proposal only from its unique immutable admission and rejection history. */
export function authenticateRevisionProposal(args: {
	proposal: ProposalRecord
	currentRevision: RevisionRecord | null
	revisions?: readonly RevisionRecord[]
	proposals?: readonly ProposalRecord[]
	currentRevisionId: string | null
	currentSnapshot: RevisionSnapshot | null
	receipts: readonly ReceiptRecord[]
	decisions: readonly DecisionRecord[]
}): RevisionProposalAuthority {
	const invalid = (reason: string): RevisionProposalAuthority =>
		Object.freeze({
			state: 'invalid',
			impact: null,
			bindingKey: null,
			reason,
			pendingActivation: null,
			activation: null,
		})
	let proposal: ProposalRecord
	try {
		proposal = validateStoredRecord(proposalSchema, args.proposal)
		if (!deepEqual(proposal, args.proposal)) return invalid('Proposal is not an exact schema record.')
	} catch {
		return invalid('Proposal schema is invalid.')
	}
	const admissionRows = args.receipts.filter(
		(row) => row.kind === 'revision-proposal-admitted' && row.payload.proposalId === proposal.id,
	)
	if (admissionRows.length !== 1) return invalid('Proposal has no unique immutable admission receipt.')
	const receipt = admissionRows[0]!
	try {
		if (
			!deepEqual(validateStoredRecord(receiptSchema, receipt), receipt) ||
			receipt.changeId !== proposal.changeId ||
			receipt.operationId !== null ||
			receipt.sourceId !== null ||
			receipt.baseId !== null
		)
			return invalid('Proposal admission receipt identity is foreign or malformed.')
		const admitted = readProposalAdmission(receipt)
		if (
			admitted.proposalId !== proposal.id ||
			admitted.requestId !== receipt.id ||
			admitted.expectedRevisionId !== proposal.expectedRevisionId ||
			receipt.createdAt !== proposal.createdAt
		)
			return invalid('Proposal is not bound to the unique current Change Revision.')
		const activationRows = args.receipts.filter(
			(row) => row.kind === 'revision-activated' && row.payload.proposalId === proposal.id,
		)
		const competingActivation = args.receipts.some(
			(row) =>
				row.kind === 'revision-activated' &&
				row.changeId === proposal.changeId &&
				row.payload.expectedRevisionId === proposal.expectedRevisionId &&
				row.payload.proposalId !== proposal.id,
		)
		if (activationRows.length > 1 || (activationRows.length > 0 && competingActivation))
			return invalid('Proposal has duplicate or competing activation history.')
		if (activationRows.length === 1) {
			const activated = activationRows[0]!
			const activationPayloadPipe = v.compile(
				v.merge(
					v.record(
						v.in([
							'proposalId',
							'admissionId',
							'decisionId',
							'approvalReceiptId',
							'expectedRevisionId',
							'revisionId',
							'digest',
							'requestId',
							'cessation',
						] as const),
						v.any(),
					),
					v.object({
						proposalId: proposalSchema.pkField.pipe,
						admissionId: receiptSchema.pkField.pipe,
						decisionId: decisionSchema.pkField.pipe,
						approvalReceiptId: receiptSchema.pkField.pipe,
						expectedRevisionId: revisionSchema.pkField.pipe,
						revisionId: revisionSchema.pkField.pipe,
						digest: proposalSchema.fields.digest.pipe,
						requestId: receiptSchema.pkField.pipe,
						cessation: v.optional(revisionCessationValuePipe),
					}),
				),
				{ allErrors: true },
			)(activated.payload)
			if (
				activationPayloadPipe instanceof PipeError ||
				!deepEqual(validateStoredRecord(receiptSchema, activated), activated) ||
				activated.id !== activationPayloadPipe.requestId ||
				activated.changeId !== proposal.changeId ||
				activated.operationId !== null ||
				activated.sourceId !== null ||
				activated.baseId !== null ||
				activationPayloadPipe.proposalId !== proposal.id ||
				activationPayloadPipe.admissionId !== receipt.id ||
				activationPayloadPipe.expectedRevisionId !== proposal.expectedRevisionId ||
				activationPayloadPipe.digest !== proposal.digest
			)
				return invalid('Proposal activation receipt is malformed or not bound to its admission.')
			const revisions = args.revisions ?? (args.currentRevision ? [args.currentRevision] : [])
			const activatedRows = revisions.filter((row) => row.id === activationPayloadPipe.revisionId)
			const activatedRevision =
				activatedRows.length === 1 && activatedRows[0]!.changeId === proposal.changeId
					? activatedRows[0]!
					: null
			const originalRows = revisions.filter((row) => row.id === proposal.expectedRevisionId)
			const originalRevision =
				originalRows.length === 1 && originalRows[0]!.changeId === proposal.changeId ? originalRows[0]! : null
			const decisionRows = args.decisions.filter(
				(row) => row.checkpointId === proposal.id || row.id === activationPayloadPipe.decisionId,
			)
			const decisionsById = decisionRows.filter((row) => row.id === activationPayloadPipe.decisionId)
			const approvalRows = args.receipts.filter(
				(row) => row.kind === 'revision-proposal-approved' && row.payload.proposalId === proposal.id,
			)
			const relatedReceipts = args.receipts.filter(
				(row) =>
					row.payload.proposalId === proposal.id ||
					row.payload.decisionId === activationPayloadPipe.decisionId,
			)
			const activationCompanions = relatedReceipts.filter(
				(row) => row.id !== receipt.id && row.id !== activated.id,
			)
			const scopedStop = args.receipts.filter(
				(row) =>
					row.kind === 'revision-stop-requested' &&
					row.changeId === proposal.changeId &&
					row.payload.revisionProposalId === proposal.id,
			)
			if (scopedStop.length > 1) return invalid('Activated proposal has competing scoped stop intents.')
			if (scopedStop.length === 1) {
				const stop = revisionStopPayloadPipe(scopedStop[0]!.payload)
				if (stop instanceof PipeError) return invalid('Activated scoped stop payload is malformed.')
				const stoppedOperationIds = new Set(stop.targets.map((target) => target.after.id))
				const writerHistory = args.receipts.some(
					(row) =>
						row.operationId !== null &&
						stoppedOperationIds.has(row.operationId) &&
						(row.kind === 'execution-launch-claimed' || row.kind === 'execution-resource-reserved'),
				)
				if (writerHistory && !activationPayloadPipe.cessation)
					return invalid('Activated writer history lacks its cessation proof binding.')
			}
			if (
				activationPayloadPipe.cessation &&
				!validateRevisionCessationHistory(
					activationPayloadPipe.cessation,
					proposal,
					activationPayloadPipe.decisionId,
					args.receipts,
					activated.createdAt,
				)
			)
				return invalid(
					'Activated writer cessation history differs from its exact scoped stop and terminal ACKs.',
				)
			if (
				!activatedRevision ||
				!originalRevision ||
				originalRevision.id !== proposal.expectedRevisionId ||
				!deepEqual(revisionRecordSnapshot(originalRevision), admitted.before) ||
				activatedRevision.parentRevisionId !== proposal.expectedRevisionId ||
				!deepEqual(revisionRecordSnapshot(activatedRevision), admitted.after) ||
				decisionRows.length !== 1 ||
				decisionsById.length !== 1 ||
				approvalRows.length !== 1 ||
				activationCompanions.length !== 1 ||
				activationCompanions[0]!.id !== approvalRows[0]!.id
			)
				return invalid(
					'Activation is not backed by one immutable child Revision and exact approval Decision/receipt.',
				)
			const decision = decisionsById[0]!
			const approvalReceipt = approvalRows[0]!
			const approvalPayload = proposalApprovalPayloadPipe(approvalReceipt.payload)
			const recomputed = createRevisionProposalBinding(
				{ id: originalRevision.id, changeId: originalRevision.changeId },
				admitted.before,
				admitted.after,
				admitted.directlyAffected,
				admitted.crossAffected,
				admitted.existingWorkDisposition,
			)
			const decider = v.compile(nonblankDeciderPipe(), { allErrors: true })(decision.decidedBy)
			const approvalsByDecision = new Map<string, ReceiptRecord[]>()
			for (const row of args.receipts.filter((entry) => entry.kind === 'revision-proposal-approved')) {
				const payload = proposalApprovalPayloadPipe(row.payload)
				if (!(payload instanceof PipeError))
					approvalsByDecision.set(payload.decisionId, [
						...(approvalsByDecision.get(payload.decisionId) ?? []),
						row,
					])
			}
			const decisionsByProposal = args.decisions.filter((row) => row.checkpointId === proposal.id)
			const uniqueApprovals = approvalsByDecision.get(decision.id) ?? []
			if (
				!deepEqual(validateStoredRecord(decisionSchema, decision), decision) ||
				decider instanceof PipeError ||
				decision.kind !== 'revision-approved' ||
				decision.changeId !== proposal.changeId ||
				decision.checkpointId !== proposal.id ||
				decision.disposition !== recomputed.existingWorkDisposition ||
				decision.digest !== recomputed.digest ||
				decisionsByProposal.length !== 1 ||
				uniqueApprovals.length !== 1 ||
				uniqueApprovals[0]!.id !== approvalReceipt.id ||
				proposal.decision !== 'pending' ||
				proposal.decidedAt !== null ||
				proposal.expectedRevisionId !== originalRevision.id ||
				proposal.diff !== recomputed.diff ||
				proposal.digest !== recomputed.digest ||
				proposal.existingWorkDisposition !== recomputed.existingWorkDisposition ||
				!deepEqual(proposal.impact, recomputed.impact) ||
				admitted.diff !== recomputed.diff ||
				admitted.digest !== recomputed.digest ||
				!deepEqual(admitted.impact, recomputed.impact) ||
				!deepEqual(validateStoredRecord(receiptSchema, approvalReceipt), approvalReceipt) ||
				approvalPayload instanceof PipeError ||
				approvalReceipt.id !== activationPayloadPipe.approvalReceiptId ||
				approvalReceipt.kind !== 'revision-proposal-approved' ||
				approvalReceipt.changeId !== proposal.changeId ||
				approvalReceipt.operationId !== null ||
				approvalReceipt.sourceId !== null ||
				approvalReceipt.baseId !== null ||
				approvalReceipt.createdAt !== decision.createdAt ||
				decision.createdAt > activated.createdAt ||
				approvalPayload.proposalId !== proposal.id ||
				approvalPayload.admissionId !== receipt.id ||
				approvalPayload.expectedRevisionId !== proposal.expectedRevisionId ||
				approvalPayload.diff !== recomputed.diff ||
				approvalPayload.digest !== recomputed.digest ||
				!deepEqual(approvalPayload.impact, recomputed.impact) ||
				approvalPayload.existingWorkDisposition !== recomputed.existingWorkDisposition ||
				approvalPayload.decisionId !== decision.id ||
				activatedRevision.approvedBy !== decision.decidedBy ||
				activatedRevision.approvedAt !== decision.createdAt
			)
				return invalid('Activation approval history is malformed or conflicts with its immutable Decision.')
			const lineageById = new Map(
				revisions.filter((row) => row.changeId === proposal.changeId).map((row) => [row.id, row]),
			)
			const currentRows = args.currentRevision
				? revisions.filter((row) => row.id === args.currentRevision!.id)
				: []
			let cursor: RevisionRecord | undefined = args.currentRevision ?? undefined
			const seen = new Set<string>()
			while (cursor && cursor.id !== activatedRevision.id && !seen.has(cursor.id)) {
				seen.add(cursor.id)
				const successorRows = args.receipts.filter(
					(row) =>
						row.kind === 'revision-activated' &&
						row.changeId === proposal.changeId &&
						row.payload.revisionId === cursor!.id,
				)
				const successor = successorRows.length === 1 ? successorRows[0]! : null
				const successorAdmission = successor
					? args.receipts.filter(
							(row) =>
								row.kind === 'revision-proposal-admitted' &&
								row.payload.proposalId === successor.payload.proposalId,
						)
					: []
				if (
					!successor ||
					successor.payload.expectedRevisionId !== cursor.parentRevisionId ||
					successorAdmission.length !== 1
				)
					return invalid('Revision lineage lacks unique successor activation authority.')
				const successorProposal = args.proposals?.find(
					(row) => row.id === successor.payload.proposalId && row.changeId === proposal.changeId,
				)
				if (!successorProposal) return invalid('Revision successor Proposal is missing.')
				const successorAuthority = authenticateRevisionProposal({
					proposal: successorProposal,
					currentRevision: cursor,
					revisions,
					proposals: args.proposals,
					currentRevisionId: cursor.id,
					currentSnapshot: revisionRecordSnapshot(cursor),
					receipts: args.receipts,
					decisions: args.decisions,
				})
				if (
					successorAuthority.state !== 'activated' ||
					successorAuthority.activation?.receiptId !== successor.id
				)
					return invalid('Revision successor authority is invalid.')
				cursor = cursor.parentRevisionId ? lineageById.get(cursor.parentRevisionId) : undefined
			}
			const lineage = cursor?.id === activatedRevision.id
			if (
				!lineage ||
				!args.currentRevision ||
				args.currentRevision.id !== args.currentRevisionId ||
				args.currentRevision.changeId !== proposal.changeId ||
				currentRows.length !== 1 ||
				!deepEqual(currentRows[0], args.currentRevision) ||
				!args.currentSnapshot ||
				!deepEqual(revisionRecordSnapshot(args.currentRevision), canonicalSnapshot(args.currentSnapshot))
			)
				return invalid(
					'Activated proposal is not on the exact current active Revision ancestry and projection.',
				)
			return Object.freeze({
				state: 'activated',
				impact: recomputed.impact,
				bindingKey: receipt.id,
				reason: null,
				pendingActivation: null,
				activation: Object.freeze({ revisionId: activatedRevision.id, receiptId: activated.id }),
			})
		}
		if (
			proposal.decision !== 'pending' ||
			proposal.decidedAt !== null ||
			proposal.expectedRevisionId !== args.currentRevisionId ||
			!args.currentRevision ||
			args.currentRevision.id !== args.currentRevisionId ||
			args.currentRevision.changeId !== proposal.changeId ||
			!args.currentSnapshot
		) {
			const historicalRejection = authenticateHistoricalRejection(
				proposal,
				admitted,
				receipt,
				args.receipts,
				args.decisions,
			)
			return historicalRejection ?? invalid('Proposal is not bound to the unique current Change Revision.')
		}
		const before = revisionRecordSnapshot(args.currentRevision)
		if (!deepEqual(before, admitted.before) || !deepEqual(canonicalSnapshot(args.currentSnapshot), before)) {
			const historicalRejection = authenticateHistoricalRejection(
				proposal,
				admitted,
				receipt,
				args.receipts,
				args.decisions,
			)
			return (
				historicalRejection ??
				invalid('Proposal before-snapshot differs from the current approved Revision/Change/Slices.')
			)
		}
		const expected = createRevisionProposalBinding(
			args.currentRevision,
			before,
			admitted.after,
			admitted.directlyAffected,
			admitted.crossAffected,
			admitted.existingWorkDisposition,
		)
		if (
			proposal.diff !== expected.diff ||
			proposal.digest !== expected.digest ||
			!deepEqual(proposal.impact, expected.impact) ||
			proposal.existingWorkDisposition !== expected.existingWorkDisposition ||
			admitted.diff !== expected.diff ||
			admitted.digest !== expected.digest ||
			!deepEqual(admitted.impact, expected.impact)
		)
			return invalid('Proposal bytes or impact do not match the immutable recomputed revision binding.')
		const decisions = args.decisions.filter((row) => row.checkpointId === proposal.id)
		const decisionReceipts = args.receipts.filter(
			(row) =>
				row.id !== admissionRows[0]!.id &&
				row.kind !== 'revision-proposal-admitted' &&
				(row.payload.proposalId === proposal.id ||
					(typeof row.payload.decisionId === 'string' &&
						decisions.some((decision) => row.payload.decisionId === decision.id))),
		)
		if (decisions.length === 0 && decisionReceipts.length === 0)
			return Object.freeze({
				state: 'pending',
				impact: expected.impact,
				bindingKey: admissionRows[0]!.id,
				reason: null,
				pendingActivation: null,
				activation: null,
			})
		if (decisions.length !== 1 || decisionReceipts.length !== 1)
			return invalid('Proposal has missing, duplicate, or competing decision history.')
		const decision = decisions[0]!
		const decisionReceipt = decisionReceipts[0]!
		const decider = v.compile(nonblankDeciderPipe(), { allErrors: true })(decision.decidedBy)
		if (decider instanceof PipeError) return invalid('Proposal decision decider identity is malformed.')
		if (
			!deepEqual(validateStoredRecord(decisionSchema, decision), decision) ||
			decision.changeId !== proposal.changeId ||
			decision.checkpointId !== proposal.id ||
			decision.digest !== expected.digest ||
			!deepEqual(validateStoredRecord(receiptSchema, decisionReceipt), decisionReceipt) ||
			decisionReceipt.changeId !== proposal.changeId ||
			decisionReceipt.operationId !== null ||
			decisionReceipt.sourceId !== null ||
			decisionReceipt.baseId !== null ||
			decisionReceipt.createdAt !== decision.createdAt
		)
			return invalid('Proposal Decision/receipt pair is not an exact immutable authority chain.')
		if (decision.kind === 'revision-rejected' && decision.disposition === 'rejected') {
			const rejectionPayload = proposalRejectionPayloadPipe(decisionReceipt.payload)
			if (
				rejectionPayload instanceof PipeError ||
				decisionReceipt.kind !== 'revision-proposal-rejected' ||
				rejectionPayload.proposalId !== proposal.id ||
				rejectionPayload.decisionId !== decision.id ||
				rejectionPayload.digest !== expected.digest
			)
				return invalid('Proposal rejection Decision/receipt pair is malformed or does not exactly match.')
			return Object.freeze({
				state: 'rejected',
				impact: expected.impact,
				bindingKey: admissionRows[0]!.id,
				reason: null,
				pendingActivation: null,
				activation: null,
			})
		}
		const approvalPayload = proposalApprovalPayloadPipe(decisionReceipt.payload)
		if (
			decision.kind !== 'revision-approved' ||
			decision.disposition !== expected.existingWorkDisposition ||
			approvalPayload instanceof PipeError ||
			decisionReceipt.kind !== 'revision-proposal-approved' ||
			(expected.existingWorkDisposition !== 'reuse' &&
				expected.existingWorkDisposition !== 'reassess' &&
				expected.existingWorkDisposition !== 'replace') ||
			approvalPayload.proposalId !== proposal.id ||
			approvalPayload.admissionId !== admissionRows[0]!.id ||
			approvalPayload.expectedRevisionId !== proposal.expectedRevisionId ||
			approvalPayload.diff !== expected.diff ||
			approvalPayload.digest !== expected.digest ||
			!deepEqual(approvalPayload.impact, expected.impact) ||
			approvalPayload.existingWorkDisposition !== expected.existingWorkDisposition ||
			approvalPayload.decisionId !== decision.id
		)
			return invalid(
				'Proposal approval Decision/receipt pair is not an exact supported pending-activation binding.',
			)
		const pendingActivation: PendingRevisionActivation = Object.freeze({
			changeId: proposal.changeId,
			proposalId: proposal.id,
			admissionId: admissionRows[0]!.id,
			decisionId: decision.id,
			expectedRevisionId: proposal.expectedRevisionId,
			digest: expected.digest,
			existingWorkDisposition: approvalPayload.existingWorkDisposition,
			diff: expected.diff,
			before: admitted.before,
			after: admitted.after,
			impact: expected.impact,
			approvedBy: decision.decidedBy,
			approvedAt: decision.createdAt,
		})
		return Object.freeze({
			state: 'approved-pending-activation',
			impact: expected.impact,
			bindingKey: admissionRows[0]!.id,
			reason: null,
			pendingActivation,
			activation: null,
		})
	} catch (error) {
		return invalid(error instanceof Error ? error.message : 'Proposal authority is malformed.')
	}
}

export type AdmitRevisionProposalArgs = Readonly<{
	store: WorkflowStore
	changeId: string
	expectedRevisionId: string
	requestId: string
	after: RevisionSnapshot
	directlyAffected: readonly string[]
	crossAffected: readonly string[]
	existingWorkDisposition: string
}>

export type AdmittedRevisionProposal = Readonly<{
	proposal: ProposalRecord
	receipt: ReceiptRecord
	binding: RevisionProposalBinding
	replayed: boolean
}>

/** Admit a literal proposal against the actual current JSON Change/Revision/Slice records. */
export async function admitRevisionProposal(args: AdmitRevisionProposalArgs): Promise<AdmittedRevisionProposal> {
	const admittedArgs = revisionProposalArgsPipe(args)
	if (admittedArgs instanceof PipeError)
		throw new Error(`Invalid revision proposal request: ${formatPipeErrors(admittedArgs)}`)
	return args.store.withSession(async () => {
		await args.store.readMarker()
		const priorRequest = await args.store.read(receiptSchema, args.requestId)
		if (priorRequest) {
			if (
				!deepEqual(validateStoredRecord(receiptSchema, priorRequest), priorRequest) ||
				priorRequest.kind !== 'revision-proposal-admitted' ||
				priorRequest.operationId !== null ||
				priorRequest.sourceId !== null ||
				priorRequest.baseId !== null
			)
				throw new Error('Revision proposal request ID is bound to a malformed or foreign receipt.')
			const admitted = readProposalAdmission(priorRequest)
			const existing = await args.store.read(proposalSchema, admitted.proposalId)
			const after = canonicalSnapshot(args.after)
			const [change, revisions, slices, receipts, decisions] = await Promise.all([
				args.store.read(changeSchema, args.changeId),
				args.store.list(revisionSchema),
				args.store.list(sliceSchema),
				args.store.readHistory(receiptSchema),
				args.store.readHistory(decisionSchema),
			])
			const matches = change?.activeRevisionId
				? revisions.filter((row) => row.id === change.activeRevisionId && row.changeId === args.changeId)
				: []
			let currentSnapshot: RevisionSnapshot | null = null
			try {
				if (change && change.closedAt === null)
					currentSnapshot = createRevisionSnapshot(
						change,
						slices.filter((row) => row.changeId === args.changeId),
						matches[0],
					)
			} catch {
				/* stale or malformed current state refuses replay */
			}
			const authority =
				existing && change?.activeRevisionId === args.expectedRevisionId
					? authenticateRevisionProposal({
							proposal: existing,
							currentRevision: matches.length === 1 ? matches[0]! : null,
							revisions,
							currentRevisionId: change.activeRevisionId,
							currentSnapshot,
							receipts,
							decisions,
						})
					: null
			if (
				!existing ||
				!change ||
				change.closedAt !== null ||
				priorRequest.changeId !== args.changeId ||
				admitted.requestId !== args.requestId ||
				admitted.expectedRevisionId !== args.expectedRevisionId ||
				!deepEqual(admitted.after, after) ||
				!deepEqual(admitted.directlyAffected, args.directlyAffected) ||
				!deepEqual(admitted.crossAffected, args.crossAffected) ||
				admitted.existingWorkDisposition !== args.existingWorkDisposition ||
				existing.changeId !== args.changeId ||
				existing.expectedRevisionId !== args.expectedRevisionId ||
				existing.decision !== 'pending' ||
				existing.decidedAt !== null ||
				existing.diff !== admitted.diff ||
				existing.digest !== admitted.digest ||
				!deepEqual(existing.impact, admitted.impact) ||
				authority?.state !== 'pending' ||
				authority.bindingKey !== priorRequest.id
			)
				throw new Error(
					'Revision proposal request ID conflicts with its original body or is no longer currently authorized.',
				)
			return Object.freeze({
				proposal: existing,
				receipt: priorRequest,
				binding: Object.freeze({
					expectedRevisionId: existing.expectedRevisionId,
					existingWorkDisposition: existing.existingWorkDisposition,
					diff: existing.diff,
					digest: existing.digest,
					impact: existing.impact as RevisionProposalBinding['impact'],
				}),
				replayed: true,
			})
		}
		const change = await args.store.read(changeSchema, args.changeId)
		if (!change || change.closedAt !== null || change.activeRevisionId !== args.expectedRevisionId)
			throw new Error(
				'Revision proposal Change is missing, closed, or no longer on the expected active Revision.',
			)
		const revision = await args.store.read(revisionSchema, args.expectedRevisionId)
		if (!revision || revision.changeId !== change.id)
			throw new Error('Expected active Revision is missing or foreign.')
		const slices = (await args.store.list(sliceSchema)).filter((slice) => slice.changeId === change.id)
		const before = createRevisionSnapshot(change, slices, revision)
		if (!deepEqual(revisionRecordSnapshot(revision), before))
			throw new Error(
				'Active Revision contract does not match the actual current Change/Slices; refusing implicit migration.',
			)
		const after = canonicalSnapshot(args.after)
		const binding = createRevisionProposalBinding(
			revision,
			before,
			after,
			args.directlyAffected,
			args.crossAffected,
			args.existingWorkDisposition,
		)
		const proposalId = randomUUID()
		const createdAt = new Date().toISOString()
		const proposal = validateStoredRecord(proposalSchema, {
			id: proposalId,
			changeId: change.id,
			expectedRevisionId: revision.id,
			diff: binding.diff,
			digest: binding.digest,
			impact: binding.impact,
			existingWorkDisposition: binding.existingWorkDisposition,
			decision: 'pending',
			createdAt,
			decidedAt: null,
		})
		const admission: RevisionProposalAdmission = Object.freeze({
			proposalId,
			requestId: args.requestId,
			expectedRevisionId: revision.id,
			before,
			after,
			directlyAffected: Object.freeze([...args.directlyAffected]),
			crossAffected: Object.freeze([...args.crossAffected]),
			existingWorkDisposition: binding.existingWorkDisposition,
			diff: binding.diff,
			digest: binding.digest,
			impact: binding.impact,
		})
		const receipt = validateStoredRecord(receiptSchema, {
			id: args.requestId,
			changeId: change.id,
			operationId: null,
			kind: 'revision-proposal-admitted',
			sourceId: null,
			baseId: null,
			payload: admission,
			createdAt,
		})
		await args.store.insertImmutable(proposalSchema, proposal)
		await args.store.insertImmutable(receiptSchema, receipt)
		const storedProposal = await args.store.read(proposalSchema, proposal.id)
		const storedReceipt = await args.store.read(receiptSchema, receipt.id)
		if (
			!storedProposal ||
			!deepEqual(storedProposal, proposal) ||
			!storedReceipt ||
			!deepEqual(storedReceipt, receipt)
		)
			throw new Error('Revision proposal admission readback differs from the exact transaction payload.')
		return Object.freeze({ proposal: storedProposal, receipt: storedReceipt, binding, replayed: false })
	})
}

export type RejectRevisionProposalArgs = Readonly<{
	store: WorkflowStore
	changeId: string
	proposalId: string
	expectedRevisionId: string
	digest: string
	decisionId: string
	decidedBy: string
}>

export type ApproveRevisionProposalArgs = Readonly<{
	store: WorkflowStore
	changeId: string
	proposalId: string
	expectedRevisionId: string
	digest: string
	existingWorkDisposition: string
	decisionId: string
	decidedBy: string
}>

export type ApprovedRevisionProposal = Readonly<{
	proposal: ProposalRecord
	decision: DecisionRecord
	receipt: ReceiptRecord
	pendingActivation: PendingRevisionActivation
	replayed: boolean
}>

const revisionApprovalArgsPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'store',
				'changeId',
				'proposalId',
				'expectedRevisionId',
				'digest',
				'existingWorkDisposition',
				'decisionId',
				'decidedBy',
			] as const),
			v.any(),
		),
		v.object({
			store: v.define((value: unknown) => value),
			changeId: changeSchema.pkField.pipe,
			proposalId: proposalSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			digest: proposalSchema.fields.digest.pipe,
			existingWorkDisposition: proposalSchema.fields.existingWorkDisposition.pipe,
			decisionId: decisionSchema.pkField.pipe,
			decidedBy: nonblankDeciderPipe(),
		}),
	),
	{ allErrors: true },
)

/** Append exact human approval and its immutable pending-activation binding. */
export async function approveRevisionProposal(args: ApproveRevisionProposalArgs): Promise<ApprovedRevisionProposal> {
	const admittedArgs = revisionApprovalArgsPipe(args)
	if (admittedArgs instanceof PipeError)
		throw new Error(`Invalid revision approval request: ${formatPipeErrors(admittedArgs)}`)
	if (
		args.existingWorkDisposition !== 'reuse' &&
		args.existingWorkDisposition !== 'reassess' &&
		args.existingWorkDisposition !== 'replace'
	)
		throw new Error(
			'Unsupported revision approval disposition; submit a new proposal with exact reuse, reassess, or replace disposition.',
		)
	return args.store.withSession(async () => {
		await args.store.readMarker()
		const [change, proposal, revisions, slices, receipts, decisions] = await Promise.all([
			args.store.read(changeSchema, args.changeId),
			args.store.read(proposalSchema, args.proposalId),
			args.store.list(revisionSchema),
			args.store.list(sliceSchema),
			args.store.readHistory(receiptSchema),
			args.store.readHistory(decisionSchema),
		])
		if (!change || change.closedAt !== null || change.activeRevisionId !== args.expectedRevisionId)
			throw new Error(
				'Revision approval Change is missing, closed, or no longer on the expected active Revision.',
			)
		if (
			!proposal ||
			proposal.changeId !== change.id ||
			proposal.expectedRevisionId !== args.expectedRevisionId ||
			proposal.digest !== args.digest
		)
			throw new Error('Revision approval proposal, revision, or exact digest token is missing or stale.')
		if (proposal.existingWorkDisposition !== args.existingWorkDisposition)
			throw new Error(
				'Revision approval disposition differs from the proposal literal; submit a new proposal with the exact disposition.',
			)
		const revisionsAtProposal = revisions.filter(
			(row) => row.id === args.expectedRevisionId && row.changeId === change.id,
		)
		const revision = revisionsAtProposal.length === 1 ? revisionsAtProposal[0]! : null
		const currentSlices = slices.filter((row) => row.changeId === change.id)
		const currentSnapshot = createRevisionSnapshot(change, currentSlices, revision ?? undefined)
		const authority = authenticateRevisionProposal({
			proposal,
			currentRevision: revision,
			revisions,
			currentRevisionId: change.activeRevisionId,
			currentSnapshot,
			receipts,
			decisions,
		})
		const existingDecisions = decisions.filter((row) => row.checkpointId === proposal.id)
		const relatedReceipts = receipts.filter(
			(row) =>
				row.kind !== 'revision-proposal-admitted' &&
				(row.payload.proposalId === proposal.id ||
					existingDecisions.some((decision) => row.payload.decisionId === decision.id)),
		)
		if (existingDecisions.length > 0 || relatedReceipts.length > 0) {
			const exact =
				existingDecisions.length === 1 &&
				existingDecisions[0]!.id === args.decisionId &&
				existingDecisions[0]!.kind === 'revision-approved' &&
				existingDecisions[0]!.changeId === change.id &&
				existingDecisions[0]!.checkpointId === proposal.id &&
				existingDecisions[0]!.digest === args.digest &&
				existingDecisions[0]!.disposition === args.existingWorkDisposition &&
				existingDecisions[0]!.decidedBy === args.decidedBy &&
				relatedReceipts.length === 1 &&
				relatedReceipts[0]!.kind === 'revision-proposal-approved' &&
				relatedReceipts[0]!.payload.decisionId === args.decisionId &&
				relatedReceipts[0]!.createdAt === existingDecisions[0]!.createdAt
			if (exact && authority.state === 'approved-pending-activation' && authority.pendingActivation)
				return Object.freeze({
					proposal,
					decision: existingDecisions[0]!,
					receipt: relatedReceipts[0]!,
					pendingActivation: authority.pendingActivation,
					replayed: true,
				})
			throw new Error('Revision proposal already has conflicting or ambiguous decision history.')
		}
		if (authority.state !== 'pending' || !authority.impact || !authority.bindingKey)
			throw new Error(
				`Revision proposal is not an authenticated pending proposal: ${authority.reason ?? authority.state}.`,
			)
		if (args.decisionId === proposal.id) throw new Error('Revision approval Decision ID is invalid.')
		const createdAt = new Date().toISOString()
		const decision = validateStoredRecord(decisionSchema, {
			id: args.decisionId,
			changeId: change.id,
			kind: 'revision-approved',
			checkpointId: proposal.id,
			digest: args.digest,
			disposition: args.existingWorkDisposition,
			decidedBy: args.decidedBy,
			createdAt,
		})
		const payload = {
			proposalId: proposal.id,
			admissionId: authority.bindingKey,
			expectedRevisionId: proposal.expectedRevisionId,
			diff: proposal.diff,
			digest: proposal.digest,
			impact: authority.impact,
			existingWorkDisposition: args.existingWorkDisposition,
			decisionId: decision.id,
		}
		const receipt = validateStoredRecord(receiptSchema, {
			id: randomUUID(),
			changeId: change.id,
			operationId: null,
			kind: 'revision-proposal-approved',
			sourceId: null,
			baseId: null,
			payload,
			createdAt,
		})
		await args.store.insertImmutable(decisionSchema, decision)
		await args.store.insertImmutable(receiptSchema, receipt)
		const [storedDecision, storedReceipt, storedProposal] = await Promise.all([
			args.store.read(decisionSchema, decision.id),
			args.store.read(receiptSchema, receipt.id),
			args.store.read(proposalSchema, proposal.id),
		])
		const persistedReceipts = await args.store.readHistory(receiptSchema)
		const persistedDecisions = await args.store.readHistory(decisionSchema)
		const persistedAuthority = storedProposal
			? authenticateRevisionProposal({
					proposal: storedProposal,
					currentRevision: revision,
					currentRevisionId: change.activeRevisionId,
					currentSnapshot,
					receipts: persistedReceipts,
					decisions: persistedDecisions,
				})
			: null
		if (
			!storedProposal ||
			!deepEqual(storedProposal, proposal) ||
			!storedDecision ||
			!deepEqual(storedDecision, decision) ||
			!storedReceipt ||
			!deepEqual(storedReceipt, receipt) ||
			persistedAuthority?.state !== 'approved-pending-activation' ||
			!persistedAuthority.pendingActivation
		)
			throw new Error(
				'Revision approval transaction readback differs from its exact immutable pending-activation binding.',
			)
		return Object.freeze({
			proposal: storedProposal,
			decision: storedDecision,
			receipt: storedReceipt,
			pendingActivation: persistedAuthority.pendingActivation,
			replayed: false,
		})
	})
}

/** Append an exact rejection Decision/receipt. The immutable Proposal remains byte-for-byte pending. */
export async function rejectRevisionProposal(
	args: RejectRevisionProposalArgs,
): Promise<
	Readonly<{ proposal: ProposalRecord; decision: DecisionRecord; receipt: ReceiptRecord; replayed: boolean }>
> {
	const admittedArgs = revisionRejectionArgsPipe(args)
	if (admittedArgs instanceof PipeError)
		throw new Error(`Invalid revision rejection request: ${formatPipeErrors(admittedArgs)}`)
	return args.store.withSession(async () => {
		await args.store.readMarker()
		const change = await args.store.read(changeSchema, args.changeId)
		if (!change || change.closedAt !== null || change.activeRevisionId !== args.expectedRevisionId)
			throw new Error(
				'Revision rejection Change is missing, closed, or no longer on the expected active Revision.',
			)
		const proposal = await args.store.read(proposalSchema, args.proposalId)
		if (
			!proposal ||
			proposal.changeId !== change.id ||
			proposal.expectedRevisionId !== args.expectedRevisionId ||
			proposal.digest !== args.digest
		)
			throw new Error('Revision rejection proposal, revision, or exact digest token is missing or stale.')
		const revision = await args.store.read(revisionSchema, args.expectedRevisionId)
		const slices = (await args.store.list(sliceSchema)).filter((slice) => slice.changeId === change.id)
		const currentSnapshot = createRevisionSnapshot(change, slices, revision ?? undefined)
		const receipts = await args.store.readHistory(receiptSchema)
		const decisions = await args.store.readHistory(decisionSchema)
		const revisions = await args.store.list(revisionSchema)
		const authority = authenticateRevisionProposal({
			proposal,
			currentRevision: revision,
			revisions,
			currentRevisionId: change.activeRevisionId,
			currentSnapshot,
			receipts,
			decisions,
		})
		const existingDecision = decisions.filter((row) => row.checkpointId === proposal.id)
		const decisionReceipts = receipts.filter(
			(row) =>
				row.kind !== 'revision-proposal-admitted' &&
				(row.payload.proposalId === proposal.id ||
					existingDecision.some((decision) => row.payload.decisionId === decision.id)),
		)
		if (existingDecision.length > 0 || decisionReceipts.length > 0) {
			const exact =
				existingDecision.length === 1 &&
				existingDecision[0]!.id === args.decisionId &&
				existingDecision[0]!.kind === 'revision-rejected' &&
				existingDecision[0]!.changeId === change.id &&
				existingDecision[0]!.checkpointId === proposal.id &&
				existingDecision[0]!.digest === args.digest &&
				existingDecision[0]!.disposition === 'rejected' &&
				existingDecision[0]!.decidedBy === args.decidedBy &&
				existingDecision[0]!.createdAt ===
					decisionReceipts.find((row) => row.payload.decisionId === args.decisionId)?.createdAt
			const existingReceipts = decisionReceipts.filter(
				(row) =>
					row.kind === 'revision-proposal-rejected' &&
					row.payload.proposalId === proposal.id &&
					row.payload.decisionId === args.decisionId,
			)
			if (exact && existingReceipts.length === 1 && authority.state === 'rejected')
				return Object.freeze({
					proposal,
					decision: existingDecision[0]!,
					receipt: existingReceipts[0]!,
					replayed: true,
				})
			if (authority.state === 'historical-rejected')
				throw new Error(
					'Revision proposal was already rejected under a prior Revision; stale rejection is not actionable.',
				)
			throw new Error('Revision proposal already has conflicting or ambiguous decision history.')
		}
		if (authority.state !== 'pending' || !authority.impact)
			throw new Error(
				`Revision proposal is not an authenticated pending proposal: ${authority.reason ?? authority.state}.`,
			)
		if (args.decisionId === proposal.id) throw new Error('Revision rejection Decision ID is invalid.')
		const createdAt = new Date().toISOString()
		const decision = validateStoredRecord(decisionSchema, {
			id: args.decisionId,
			changeId: change.id,
			kind: 'revision-rejected',
			checkpointId: proposal.id,
			digest: args.digest,
			disposition: 'rejected',
			decidedBy: args.decidedBy,
			createdAt,
		})
		const receipt = validateStoredRecord(receiptSchema, {
			id: randomUUID(),
			changeId: change.id,
			operationId: null,
			kind: 'revision-proposal-rejected',
			sourceId: null,
			baseId: null,
			payload: { proposalId: proposal.id, decisionId: decision.id, digest: args.digest },
			createdAt,
		})
		await args.store.insertImmutable(decisionSchema, decision)
		await args.store.insertImmutable(receiptSchema, receipt)
		const [storedProposal, storedDecision, storedReceipt] = await Promise.all([
			args.store.read(proposalSchema, proposal.id),
			args.store.read(decisionSchema, decision.id),
			args.store.read(receiptSchema, receipt.id),
		])
		if (
			!storedProposal ||
			!deepEqual(storedProposal, proposal) ||
			!storedDecision ||
			!deepEqual(storedDecision, decision) ||
			!storedReceipt ||
			!deepEqual(storedReceipt, receipt)
		)
			throw new Error('Revision rejection transaction readback differs from its exact immutable history.')
		return Object.freeze({
			proposal: storedProposal,
			decision: storedDecision,
			receipt: storedReceipt,
			replayed: false,
		})
	})
}

export type RevisionProposalView = Readonly<{
	proposal: ProposalRecord
	state: 'pending' | 'rejected' | 'approved-pending-activation' | 'activated' | 'held'
	validity: 'current' | 'stale-or-invalid'
	impact: RevisionProposalBinding['impact'] | null
	pendingActivation: PendingRevisionActivation | null
	ownedHoldSliceIds: readonly string[] | null
	reason: string | null
}>

export type ActivateRevisionProposalArgs = Readonly<{
	store: WorkflowStore
	changeId: string
	proposalId: string
	expectedRevisionId: string
	digest: string
	decisionId: string
	activationRequestId: string
	newRevisionId: string
}>

const revisionActivationArgsPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'store',
				'changeId',
				'proposalId',
				'expectedRevisionId',
				'digest',
				'decisionId',
				'activationRequestId',
				'newRevisionId',
			] as const),
			v.any(),
		),
		v.object({
			store: v.define((value: unknown) => value),
			changeId: changeSchema.pkField.pipe,
			proposalId: proposalSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			digest: proposalSchema.fields.digest.pipe,
			decisionId: decisionSchema.pkField.pipe,
			activationRequestId: receiptSchema.pkField.pipe,
			newRevisionId: revisionSchema.pkField.pipe,
		}),
	),
	{ allErrors: true },
)

export type RevisionStopRequest = Readonly<{
	store: WorkflowStore
	changeId: string
	proposalId: string
	expectedRevisionId: string
	digest: string
	decisionId: string
	requestId: string
}>

export type RevisionCessation = Readonly<{
	stopRequestId: string
	resources: Array<{
		resourceId: string
		operationId: string
		executionIds: string[]
		attemptIds: string[]
		terminalReceiptIds: string[]
		stoppedReceiptIds: string[]
	}>
}>

const unchangedOperationPayloadPipe = v.compile(
	v.merge(
		v.record(
			v.in(['activationId', 'revisionProposalId', 'fromRevisionId', 'toRevisionId', 'operation'] as const),
			v.any(),
		),
		v.object({
			activationId: receiptSchema.pkField.pipe,
			revisionProposalId: proposalSchema.pkField.pipe,
			fromRevisionId: revisionSchema.pkField.pipe,
			toRevisionId: revisionSchema.pkField.pipe,
			operation: v.define((value: unknown) => {
				try {
					return validateStoredRecord(operationSchema, value)
				} catch {
					return PipeError.root('Invalid unchanged Operation', value)
				}
			}),
		}),
	),
	{ allErrors: true },
)

/** Admit only an explicit immutable, human-approved unchanged-contract mapping. */
export async function isCurrentOperationRevision(
	store: WorkflowStore,
	operation: OperationRecord,
	activeRevisionId: string | null,
): Promise<boolean> {
	if (activeRevisionId === operation.revisionId) return true
	if (activeRevisionId === null) return false
	return store.withSession(async () => {
		const [receipts, decisions, revisions, proposals] = await Promise.all([
			store.readHistory(receiptSchema),
			store.readHistory(decisionSchema),
			store.list(revisionSchema),
			store.list(proposalSchema),
		])
		const { readOperationCheckpointProducer } = await import('./operations.ts')
		const operationProducer =
			readOperationCheckpointProducer({
				currentOperation: operation,
				receipts,
				decisions,
				revisions,
				proposals,
			}) ?? operation
		return hasUnchangedOperationRevision({
			operation,
			operationProducer,
			activeRevisionId,
			receipts,
			decisions,
			revisions,
			proposals,
		})
	})
}

export function hasUnchangedOperationRevision(args: {
	operation: OperationRecord
	operationProducer?: OperationRecord
	activeRevisionId: string | null
	receipts: readonly ReceiptRecord[]
	decisions: readonly DecisionRecord[]
	revisions: readonly RevisionRecord[]
	proposals: readonly ProposalRecord[]
}): boolean {
	const { operation, activeRevisionId, receipts, decisions, revisions, proposals } = args
	if (activeRevisionId === operation.revisionId) return true
	if (activeRevisionId === null) return false
	const current = revisions.find((row) => row.id === activeRevisionId && row.changeId === operation.changeId)
	if (!current) return false
	let cursor = operation.revisionId
	const seen = new Set<string>()
	while (cursor !== activeRevisionId && !seen.has(cursor)) {
		seen.add(cursor)
		const mappings = receipts.filter(
			(row) =>
				row.kind === 'revision-operation-unchanged' &&
				row.operationId === operation.id &&
				row.payload.fromRevisionId === cursor,
		)
		if (mappings.length !== 1) return false
		const mapping = mappings[0]!,
			payload = unchangedOperationPayloadPipe(mapping.payload)
		if (
			payload instanceof PipeError ||
			mapping.changeId !== operation.changeId ||
			mapping.sourceId !== operation.expectedSource ||
			mapping.baseId !== operation.expectedBase ||
			(!deepEqual(payload.operation, operation) &&
				!deepEqual(payload.operation, args.operationProducer ?? operation))
		)
			return false
		const proposal = proposals.find(
			(row) => row.id === payload.revisionProposalId && row.changeId === operation.changeId,
		)
		const activation = receipts.find((row) => row.id === payload.activationId)
		if (
			!proposal ||
			!activation ||
			activation.kind !== 'revision-activated' ||
			activation.createdAt !== mapping.createdAt ||
			activation.payload.expectedRevisionId !== cursor ||
			activation.payload.revisionId !== payload.toRevisionId
		)
			return false
		const authority = authenticateRevisionProposal({
			proposal,
			currentRevision: current,
			currentRevisionId: activeRevisionId,
			currentSnapshot: revisionRecordSnapshot(current),
			revisions,
			proposals,
			receipts,
			decisions,
		})
		const admission = receipts.find((row) => row.id === authority.bindingKey)
		if (authority.state !== 'activated' || authority.activation?.receiptId !== activation.id || !admission)
			return false
		const bound = readProposalAdmission(admission)
		const oldRevision = revisions.find((row) => row.id === cursor && row.changeId === operation.changeId)
		if (
			!oldRevision ||
			!deepEqual(revisionRecordSnapshot(oldRevision), bound.before) ||
			!deepEqual(bound.before.contract.change, bound.after.contract.change) ||
			operation.sliceIds.length === 0 ||
			operation.sliceIds.some(
				(id) =>
					authority.impact?.sliceIds.includes(id) ||
					!deepEqual(bound.before.contract.slices[id], bound.after.contract.slices[id]),
			)
		)
			return false
		cursor = payload.toRevisionId
	}
	return cursor === activeRevisionId
}
const revisionCessationValuePipe = v.object({
	stopRequestId: receiptSchema.pkField.pipe,
	resources: v.array(
		v.object({
			resourceId: resourceSchema.pkField.pipe,
			operationId: operationSchema.pkField.pipe,
			executionIds: v.array(executionSchema.pkField.pipe),
			attemptIds: v.array(attemptSchema.pkField.pipe),
			terminalReceiptIds: v.array(receiptSchema.pkField.pipe),
			stoppedReceiptIds: v.array(receiptSchema.pkField.pipe),
		}),
	),
})

function validateRevisionCessationHistory(
	proof: RevisionCessation,
	proposal: ProposalRecord,
	decisionId: string,
	receipts: readonly ReceiptRecord[],
	activatedAt: string,
): boolean {
	const intent = receipts.find((row) => row.id === proof.stopRequestId)
	if (
		!intent ||
		intent.kind !== 'revision-stop-requested' ||
		intent.changeId !== proposal.changeId ||
		intent.operationId !== null ||
		intent.sourceId !== null ||
		intent.baseId !== null
	)
		return false
	const payload = revisionStopPayloadPipe(intent.payload)
	if (
		payload instanceof PipeError ||
		payload.revisionProposalId !== proposal.id ||
		payload.digest !== proposal.digest ||
		payload.approvalDecisionId !== decisionId ||
		payload.expectedRevisionId !== proposal.expectedRevisionId
	)
		return false
	const operationIds = new Set(payload.targets.map((target) => target.after.id))
	const expectedExecutions = receipts.filter(
		(row) =>
			row.createdAt <= activatedAt &&
			row.operationId !== null &&
			operationIds.has(row.operationId) &&
			(row.kind === 'execution-resource-reserved' ||
				row.kind === 'execution-resource-continuation-reserved' ||
				row.kind === 'verification-gate-resource-reserved'),
	)
	const coveredExecutions = proof.resources.flatMap((resource) => resource.executionIds)
	if (
		new Set(coveredExecutions).size !== coveredExecutions.length ||
		new Set(proof.resources.map((resource) => resource.resourceId)).size !== proof.resources.length ||
		expectedExecutions.some((row) => !coveredExecutions.includes(row.payload.executionId as string)) ||
		coveredExecutions.some((id) => !expectedExecutions.some((row) => row.payload.executionId === id))
	)
		return false
	for (const resource of proof.resources) {
		const target = payload.targets.find((row) => row.after.id === resource.operationId)
		if (
			!target ||
			resource.executionIds.length !== resource.terminalReceiptIds.length ||
			resource.executionIds.length !== resource.stoppedReceiptIds.length
		)
			return false
		for (const [index, executionId] of resource.executionIds.entries()) {
			if (
				!expectedExecutions.some(
					(row) =>
						row.payload.executionId === executionId &&
						row.payload.resourceId === resource.resourceId &&
						row.operationId === target.after.id &&
						row.changeId === proposal.changeId &&
						row.sourceId === target.after.expectedSource &&
						row.baseId === target.after.expectedBase,
				)
			)
				return false
			const confirmations = receipts.filter(
				(row) => row.id === resource.stoppedReceiptIds[index] && row.kind === 'human-stopped-writer-confirmed',
			)
			if (confirmations.length === 1) {
				const confirmation = confirmations[0]!,
					checkpoint = receipts.find((row) => row.id === resource.terminalReceiptIds[index])
				if (
					!checkpoint ||
					checkpoint.kind !== 'execution-writer-unknown' ||
					checkpoint.payload.executionId !== executionId ||
					checkpoint.payload.resourceId !== resource.resourceId ||
					confirmation.payload.checkpointId !== checkpoint.id ||
					confirmation.changeId !== proposal.changeId ||
					confirmation.operationId !== target.after.id ||
					checkpoint.changeId !== confirmation.changeId ||
					checkpoint.operationId !== confirmation.operationId ||
					checkpoint.sourceId !== target.after.expectedSource ||
					checkpoint.baseId !== target.after.expectedBase ||
					confirmation.sourceId !== checkpoint.sourceId ||
					confirmation.baseId !== checkpoint.baseId ||
					confirmation.payload.executionId !== executionId ||
					confirmation.payload.resourceId !== resource.resourceId ||
					confirmation.payload.invocationId !== checkpoint.payload.invocationId ||
					confirmation.payload.revisionId !== checkpoint.payload.revisionId ||
					confirmation.payload.attemptId !== checkpoint.payload.attemptId ||
					!resource.attemptIds.includes(checkpoint.payload.attemptId as string) ||
					confirmation.payload.workspacePath !== checkpoint.payload.workspacePath ||
					confirmation.payload.destinationKey !== checkpoint.payload.destinationKey
				)
					return false
				continue
			}
			const gateTerminals = receipts.filter(
				(row) => row.kind === 'verification-gate-terminal' && row.payload.executionId === executionId,
			)
			if (gateTerminals.length > 0) {
				const terminal = gateTerminals[0]!
				if (
					gateTerminals.length !== 1 ||
					terminal.id !== resource.terminalReceiptIds[index] ||
					terminal.id !== resource.stoppedReceiptIds[index] ||
					terminal.changeId !== proposal.changeId ||
					terminal.operationId !== target.after.id ||
					terminal.sourceId !== target.after.expectedSource ||
					terminal.baseId !== target.after.expectedBase ||
					terminal.payload.resourceId !== resource.resourceId ||
					terminal.payload.stdoutClosed !== true ||
					terminal.payload.stderrClosed !== true ||
					terminal.payload.outputPersistenceComplete !== true ||
					!resource.attemptIds.includes(terminal.payload.attemptId as string)
				)
					return false
				continue
			}
			const terminals = receipts.filter(
				(row) => row.kind === 'execution-terminal' && row.payload.executionId === executionId,
			)
			const stops = receipts.filter(
				(row) => row.kind === 'execution-resource-stopped' && row.payload.executionId === executionId,
			)
			if (terminals.length !== 1 || stops.length !== 1) return false
			const terminal = terminals[0]!,
				stopped = stops[0]!
			if (
				terminal.id !== resource.terminalReceiptIds[index] ||
				stopped.id !== resource.stoppedReceiptIds[index] ||
				terminal.changeId !== proposal.changeId ||
				stopped.changeId !== proposal.changeId ||
				terminal.operationId !== target.after.id ||
				stopped.operationId !== target.after.id ||
				terminal.sourceId !== target.after.expectedSource ||
				terminal.baseId !== target.after.expectedBase ||
				stopped.sourceId !== terminal.sourceId ||
				stopped.baseId !== terminal.baseId ||
				terminal.payload.resourceId !== resource.resourceId ||
				stopped.payload.resourceId !== resource.resourceId ||
				stopped.payload.stopReceiptId !== terminal.id ||
				terminal.payload.stdoutClosed !== true ||
				terminal.payload.stderrClosed !== true ||
				!resource.attemptIds.includes(terminal.payload.attemptId as string) ||
				terminal.createdAt !== stopped.createdAt
			)
				return false
		}
	}
	return true
}

const revisionStopArgsPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'store',
				'changeId',
				'proposalId',
				'expectedRevisionId',
				'digest',
				'decisionId',
				'requestId',
			] as const),
			v.any(),
		),
		v.object({
			store: v.define((value: unknown) => value),
			changeId: changeSchema.pkField.pipe,
			proposalId: proposalSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			digest: proposalSchema.fields.digest.pipe,
			decisionId: decisionSchema.pkField.pipe,
			requestId: receiptSchema.pkField.pipe,
		}),
	),
	{ allErrors: true },
)

const stopOperationPipe = v.define((value: unknown) => {
	try {
		return validateStoredRecord(operationSchema, value)
	} catch {
		return PipeError.root('Invalid stop target Operation', value)
	}
})
const revisionStopPayloadPipe = v.compile(
	v.merge(
		v.record(
			v.in([
				'revisionProposalId',
				'expectedRevisionId',
				'digest',
				'approvalDecisionId',
				'admissionId',
				'approvalReceiptId',
				'targets',
			] as const),
			v.any(),
		),
		v.object({
			revisionProposalId: proposalSchema.pkField.pipe,
			expectedRevisionId: revisionSchema.pkField.pipe,
			digest: proposalSchema.fields.digest.pipe,
			approvalDecisionId: decisionSchema.pkField.pipe,
			admissionId: receiptSchema.pkField.pipe,
			approvalReceiptId: receiptSchema.pkField.pipe,
			targets: v.array(
				v.object({
					before: stopOperationPipe,
					after: stopOperationPipe,
					receiptId: receiptSchema.pkField.pipe,
				}),
			),
		}),
	),
	{ allErrors: true },
)

/** Record scoped control intent. The existing owner stops its child outside this session. */
export async function requestRevisionStop(
	args: RevisionStopRequest,
): Promise<{ receipt: ReceiptRecord; operations: OperationRecord[]; replayed: boolean }> {
	const input = revisionStopArgsPipe(args)
	if (input instanceof PipeError) throw new Error(`Invalid revision stop request: ${formatPipeErrors(input)}`)
	return args.store.withSession(async () => {
		const [change, proposal, revisions, slices, receipts, decisions, operations] = await Promise.all([
			args.store.read(changeSchema, args.changeId),
			args.store.read(proposalSchema, args.proposalId),
			args.store.list(revisionSchema),
			args.store.list(sliceSchema),
			args.store.readHistory(receiptSchema),
			args.store.readHistory(decisionSchema),
			args.store.list(operationSchema),
		])
		if (
			!change ||
			change.closedAt !== null ||
			change.activeRevisionId !== args.expectedRevisionId ||
			!proposal ||
			proposal.changeId !== change.id ||
			proposal.digest !== args.digest
		)
			throw new Error('Revision stop proposal or current Change differs.')
		const revision = revisions.find((row) => row.id === change.activeRevisionId && row.changeId === change.id)
		const authority = authenticateRevisionProposal({
			proposal,
			currentRevision: revision ?? null,
			revisions,
			currentRevisionId: change.activeRevisionId,
			currentSnapshot: createRevisionSnapshot(
				change,
				slices.filter((row) => row.changeId === change.id),
				revision,
			),
			receipts,
			decisions,
		})
		if (
			authority.state !== 'approved-pending-activation' ||
			authority.pendingActivation?.decisionId !== args.decisionId
		)
			throw new Error('Revision stop requires the exact current human-approved pending binding.')
		const pending = authority.pendingActivation
		const approval = receipts.find(
			(row) =>
				row.kind === 'revision-proposal-approved' &&
				row.payload.decisionId === pending.decisionId &&
				row.payload.proposalId === proposal.id,
		)!
		const affected = new Set(pending.impact.sliceIds)
		const targets = operations.filter(
			(row) =>
				row.changeId === change.id &&
				(affected.size === 0 || row.sliceIds.length === 0 || row.sliceIds.some((id) => affected.has(id))),
		)
		const prior = receipts.find((row) => row.id === args.requestId)
		if (prior) {
			const payload = revisionStopPayloadPipe(prior.payload)
			if (
				payload instanceof PipeError ||
				prior.kind !== 'revision-stop-requested' ||
				prior.changeId !== change.id ||
				prior.operationId !== null ||
				prior.sourceId !== null ||
				prior.baseId !== null ||
				payload.revisionProposalId !== proposal.id ||
				payload.expectedRevisionId !== args.expectedRevisionId ||
				payload.digest !== args.digest ||
				payload.approvalDecisionId !== args.decisionId ||
				payload.admissionId !== pending.admissionId ||
				payload.approvalReceiptId !== approval.id ||
				!deepEqual(
					payload.targets.map((target) => target.after.id),
					targets.map((row) => row.id),
				)
			)
				throw new Error('Revision stop request conflicts with stored intent.')
			for (const target of payload.targets) {
				const current = targets.find((row) => row.id === target.after.id)
				const transition = receipts.find((row) => row.id === target.receiptId)
				if (
					!deepEqual(current, target.after) ||
					!deepEqual(target.after, {
						...target.before,
						desiredControl: 'stopping',
						updatedAt: prior.createdAt,
					}) ||
					!transition ||
					transition.kind !== 'revision-operation-stop-requested' ||
					transition.changeId !== change.id ||
					transition.operationId !== target.before.id ||
					transition.sourceId !== target.before.expectedSource ||
					transition.baseId !== target.before.expectedBase ||
					transition.createdAt !== prior.createdAt ||
					!deepEqual(transition.payload, {
						requestId: prior.id,
						revisionProposalId: proposal.id,
						digest: args.digest,
					})
				)
					throw new Error('Revision stop target or transition authority changed.')
			}
			return { receipt: prior, operations: targets, replayed: true }
		}
		const competing = receipts.some(
			(row) =>
				row.kind === 'revision-stop-requested' &&
				row.changeId === change.id &&
				row.payload.revisionProposalId === proposal.id,
		)
		if (competing) throw new Error('Revision proposal already has a different stop request.')
		const createdAt = new Date().toISOString()
		const stoppedTargets = targets.map((before) => ({
			before,
			after: { ...before, desiredControl: 'stopping' as const, updatedAt: createdAt },
			receiptId: randomUUID(),
		}))
		for (const target of stoppedTargets) {
			await args.store.appendReceiptAndTransition(
				operationSchema,
				target.before.id,
				target.before,
				{
					id: target.receiptId,
					changeId: change.id,
					operationId: target.before.id,
					kind: 'revision-operation-stop-requested',
					sourceId: target.before.expectedSource,
					baseId: target.before.expectedBase,
					payload: { requestId: args.requestId, revisionProposalId: proposal.id, digest: args.digest },
					createdAt,
				},
				() => target.after,
			)
		}
		const receipt = validateStoredRecord(receiptSchema, {
			id: args.requestId,
			changeId: change.id,
			operationId: null,
			kind: 'revision-stop-requested',
			sourceId: null,
			baseId: null,
			createdAt,
			payload: {
				revisionProposalId: proposal.id,
				expectedRevisionId: args.expectedRevisionId,
				digest: args.digest,
				approvalDecisionId: args.decisionId,
				admissionId: pending.admissionId,
				approvalReceiptId: approval.id,
				targets: stoppedTargets,
			},
		})
		await args.store.insertImmutable(receiptSchema, receipt)
		if (!deepEqual(await args.store.read(receiptSchema, receipt.id), receipt))
			throw new Error('Revision stop receipt readback differs.')
		return { receipt, operations: stoppedTargets.map((target) => target.after), replayed: false }
	})
}

/** Fresh original-controller history and physical transport proof, never a caller-provided ACK. */
export async function readRevisionCessation(args: Omit<RevisionStopRequest, 'requestId'>): Promise<RevisionCessation> {
	const { readProducerTransportChain, readStoppedAttemptContinuation } = await import('./execution-transports.ts')
	const { readStoppedGateResource } = await import('./gates.ts')
	const { readWriterClaim } = await import('./ownership.ts')
	return args.store.withSession(async () => {
		const receipts = await args.store.readHistory(receiptSchema)
		const intents = receipts.filter(
			(row) =>
				row.kind === 'revision-stop-requested' &&
				row.changeId === args.changeId &&
				row.payload.revisionProposalId === args.proposalId,
		)
		if (intents.length !== 1) throw new Error('Affected writer cessation requires one exact scoped stop intent.')
		const intent = await requestRevisionStop({ ...args, requestId: intents[0]!.id })
		const [resources, executions, attempts] = await Promise.all([
			args.store.list(resourceSchema),
			args.store.list(executionSchema),
			args.store.list(attemptSchema),
		])
		const proof: RevisionCessation = { stopRequestId: intent.receipt.id, resources: [] }
		for (const operation of intent.operations) {
			const owned = resources.filter(
				(row) => row.changeId === operation.changeId && row.operationId === operation.id,
			)
			const coveredExecutions = new Set<string>(),
				coveredAttempts = new Set<string>()
			for (const resource of owned) {
				const claim = readWriterClaim(resource)
				if (resource.kind === 'verification-gate') {
					const terminal = await readStoppedGateResource(args.store, resource)
					const execution = executions.find(
						(row) =>
							row.id === claim?.executionId &&
							row.operationId === operation.id &&
							row.changeId === operation.changeId,
					)
					const attempt = attempts.find(
						(row) =>
							row.id === claim?.attemptId &&
							row.operationId === operation.id &&
							row.changeId === operation.changeId,
					)
					if (!execution || !attempt)
						throw new Error('Revision Gate cessation Execution/Attempt is missing or foreign.')
					coveredExecutions.add(execution.id)
					coveredAttempts.add(attempt.id)
					proof.resources.push({
						resourceId: resource.id,
						operationId: operation.id,
						executionIds: [execution.id],
						attemptIds: [attempt.id],
						terminalReceiptIds: [terminal.id],
						stoppedReceiptIds: [terminal.id],
					})
					continue
				}
				if (
					!claim ||
					claim.phase !== 'stopped' ||
					(resource.state !== 'held' && resource.state !== 'released') ||
					!resource.executionId ||
					!resource.branch
				)
					throw new Error(
						`Revision writer cessation is not acknowledged by the original controller: ${resource.kind}/${resource.state}/${claim?.phase ?? 'missing claim'}/${resource.executionId ?? 'missing execution'}/${resource.branch ?? 'missing branch'}.`,
					)
				const attempt = attempts.find((row) => row.id === claim.attemptId)
				if (!attempt) throw new Error('Revision cessation Attempt is missing.')
				const binding = {
					projectRoot: args.store.identity.projectRoot,
					projectId: args.store.identity.projectId,
					storeFilePath: args.store.identity.filePath,
					workspacePath: resource.path,
					branch: resource.branch,
				}

				let executionIds: string[]
				if (resource.state === 'released') {
					const candidates = (await args.store.list(candidateSchema)).filter(
						(row) =>
							row.operationId === operation.id &&
							receipts.some(
								(receipt) =>
									receipt.kind === 'candidate-admitted' &&
									receipt.payload.candidateId === row.id &&
									receipt.payload.executionId === resource.executionId,
							),
					)
					if (candidates.length !== 1)
						throw new Error('Released revision writer lacks its unique completed Candidate provenance.')
					const chain = await readProducerTransportChain({
						store: args.store,
						operation,
						candidate: candidates[0]!,
						workspaceBinding: binding,
					})
					const node = chain.nodes.find(
						(row) => row.resource.id === resource.id && row.execution.id === resource.executionId,
					)
					if (!node) throw new Error('Released revision writer does not select its exact stopped Resource.')
					executionIds = [
						...new Set([
							...node.priorTransports.map((transport) => transport.executionId),
							node.execution.id,
						]),
					]
				} else {
					const history = await readStoppedAttemptContinuation({
						store: args.store,
						operation,
						attempt,
						resource,
						binding,
					})
					executionIds = [...new Set(history.reservations.map((row) => row.payload.executionId as string))]
				}
				const terminals = executionIds.map((id) => {
					if (
						id === claim.executionId &&
						claim.humanStoppedConfirmed === true &&
						!executions.some((row) => row.id === id)
					) {
						const checkpoint = receipts.find(
							(row) => row.id === claim.checkpointId && row.kind === 'execution-writer-unknown',
						)
						if (!checkpoint) throw new Error('Revision cessation exact human checkpoint is missing.')
						return checkpoint
					}
					const rows = receipts.filter(
						(row) => row.kind === 'execution-terminal' && row.payload.executionId === id,
					)
					if (rows.length !== 1) throw new Error('Revision cessation terminal is missing or competing.')
					return rows[0]!
				})
				const stops = terminals.map((terminal) => {
					if (terminal.kind === 'execution-writer-unknown') {
						const confirmation = receipts.find(
							(row) =>
								row.id === claim.humanConfirmationReceiptId &&
								row.kind === 'human-stopped-writer-confirmed' &&
								row.payload.checkpointId === terminal.id,
						)
						if (!confirmation) throw new Error('Revision cessation exact human confirmation is missing.')
						return confirmation
					}
					const rows = receipts.filter(
						(row) => row.kind === 'execution-resource-stopped' && row.payload.stopReceiptId === terminal.id,
					)
					if (rows.length !== 1) throw new Error('Revision cessation resource ACK is missing or competing.')
					return rows[0]!
				})
				for (const id of executionIds) coveredExecutions.add(id)
				coveredAttempts.add(attempt.id)
				proof.resources.push({
					resourceId: resource.id,
					operationId: operation.id,
					executionIds,
					attemptIds: [attempt.id],
					terminalReceiptIds: terminals.map((row) => row.id),
					stoppedReceiptIds: stops.map((row) => row.id),
				})
			}
			if (
				executions.some((row) => row.operationId === operation.id && !coveredExecutions.has(row.id)) ||
				attempts.some((row) => row.operationId === operation.id && !coveredAttempts.has(row.id))
			)
				throw new Error('Revision cessation has unaccounted Execution or Attempt history.')
		}
		const proposal = await args.store.read(proposalSchema, args.proposalId)
		if (
			!proposal ||
			!validateRevisionCessationHistory(proof, proposal, args.decisionId, receipts, new Date().toISOString())
		)
			throw new Error('Revision cessation does not cover exact immutable reservation and terminal history.')
		return proof
	})
}

/** Explicitly activate the exact human-approved current proposal; never dispatch work. */
export async function activateRevisionProposal(args: ActivateRevisionProposalArgs) {
	const admitted = revisionActivationArgsPipe(args)
	if (admitted instanceof PipeError)
		throw new Error(`Invalid revision activation request: ${formatPipeErrors(admitted)}`)
	return args.store.withSession(async () => {
		await args.store.readMarker()
		const [change, proposal, revisions, slices, receipts, decisions] = await Promise.all([
			args.store.read(changeSchema, args.changeId),
			args.store.read(proposalSchema, args.proposalId),
			args.store.list(revisionSchema),
			args.store.list(sliceSchema),
			args.store.readHistory(receiptSchema),
			args.store.readHistory(decisionSchema),
		])
		if (!change || change.closedAt !== null) throw new Error('Revision activation Change is missing or closed.')
		if (
			!proposal ||
			proposal.changeId !== args.changeId ||
			proposal.expectedRevisionId !== args.expectedRevisionId ||
			proposal.digest !== args.digest
		)
			throw new Error(
				'Revision activation proposal, current Revision, or exact digest token is missing or stale.',
			)
		const currentRevision = revisions.filter(
			(row) => row.id === change.activeRevisionId && row.changeId === args.changeId,
		)
		if (currentRevision.length !== 1) throw new Error('Current Revision is missing or ambiguous.')
		const currentSlices = slices.filter((row) => row.changeId === args.changeId)
		const authority = authenticateRevisionProposal({
			proposal,
			currentRevision: currentRevision[0]!,
			revisions,
			proposals: await args.store.list(proposalSchema),
			currentRevisionId: change.activeRevisionId,
			currentSnapshot: createRevisionSnapshot(change, currentSlices, currentRevision[0]!),
			receipts,
			decisions,
		})
		const exactPending =
			authority.state === 'approved-pending-activation' &&
			authority.pendingActivation &&
			authority.pendingActivation.decisionId === args.decisionId &&
			authority.pendingActivation.expectedRevisionId === args.expectedRevisionId &&
			authority.pendingActivation.digest === args.digest
		const exactActivated =
			authority.state === 'activated' &&
			authority.activation?.receiptId === args.activationRequestId &&
			authority.activation.revisionId === args.newRevisionId
		if (!exactPending && !exactActivated) {
			if (authority.state === 'activated')
				throw new Error(
					'Revision activation request ID is already bound to a different activation or revision.',
				)
			throw new Error(
				`Revision proposal is not the exact authenticated pending human approval: ${authority.reason ?? authority.state}.`,
			)
		}
		return args.store.activateApprovedRevision({
			changeId: args.changeId,
			expectedRevisionId: args.expectedRevisionId,
			proposalId: args.proposalId,
			digest: args.digest,
			decisionId: args.decisionId,
			activationRequestId: args.activationRequestId,
			newRevisionId: args.newRevisionId,
		})
	})
}

/** Read/display the stored proposal and its freshly authenticated current owned-hold projection. */
export async function readRevisionProposal(
	store: WorkflowStore,
	changeId: string,
	proposalId: string,
): Promise<RevisionProposalView | null> {
	return store.withSession(async () => {
		const [change, proposal, revisions, slices, receipts, decisions] = await Promise.all([
			store.read(changeSchema, changeId),
			store.read(proposalSchema, proposalId),
			store.list(revisionSchema),
			store.list(sliceSchema),
			store.readHistory(receiptSchema),
			store.readHistory(decisionSchema),
		])
		if (!proposal || proposal.changeId !== changeId) return null
		const matches = change?.activeRevisionId
			? revisions.filter((row) => row.id === change.activeRevisionId && row.changeId === changeId)
			: []
		let currentSnapshot: RevisionSnapshot | null = null
		try {
			if (change)
				currentSnapshot = createRevisionSnapshot(
					change,
					slices.filter((row) => row.changeId === changeId),
					matches[0],
				)
		} catch {
			/* malformed current state remains held */
		}
		const authority = authenticateRevisionProposal({
			proposal,
			currentRevision: matches.length === 1 ? matches[0]! : null,
			revisions,
			proposals: await store.list(proposalSchema),
			currentRevisionId: change?.activeRevisionId ?? null,
			currentSnapshot,
			receipts,
			decisions,
		})
		if (change !== null && change.closedAt !== null) {
			if (authority.state === 'activated' && change.activeRevisionId === authority.activation?.revisionId)
				return Object.freeze({
					proposal,
					state: 'activated',
					validity: 'stale-or-invalid',
					impact: authority.impact,
					pendingActivation: null,
					ownedHoldSliceIds: Object.freeze([]),
					reason: null,
				})
			return Object.freeze({
				proposal,
				state: 'held',
				validity: 'stale-or-invalid',
				impact: null,
				pendingActivation: null,
				ownedHoldSliceIds: null,
				reason: 'Change is closed; proposal authority is not actionable.',
			})
		}
		if (!change)
			return Object.freeze({
				proposal,
				state: 'held',
				validity: 'stale-or-invalid',
				impact: null,
				pendingActivation: null,
				ownedHoldSliceIds: null,
				reason: authority.reason,
			})
		if (authority.state === 'pending' || authority.state === 'approved-pending-activation')
			return Object.freeze({
				proposal,
				state: authority.state,
				validity: 'current',
				impact: authority.impact,
				pendingActivation: authority.pendingActivation,
				ownedHoldSliceIds: authority.impact?.sliceIds ?? null,
				reason: null,
			})
		if (authority.state === 'activated')
			return Object.freeze({
				proposal,
				state: 'activated',
				validity:
					change?.closedAt === null && change.activeRevisionId === authority.activation?.revisionId
						? 'current'
						: 'stale-or-invalid',
				impact: authority.impact,
				pendingActivation: null,
				ownedHoldSliceIds: Object.freeze([]),
				reason: null,
			})
		if (authority.state === 'rejected')
			return Object.freeze({
				proposal,
				state: 'rejected',
				validity: 'current',
				impact: authority.impact,
				pendingActivation: null,
				ownedHoldSliceIds: Object.freeze([]),
				reason: null,
			})
		if (authority.state === 'historical-rejected')
			return Object.freeze({
				proposal,
				state: 'rejected',
				validity: 'stale-or-invalid',
				impact: authority.impact,
				pendingActivation: null,
				ownedHoldSliceIds: Object.freeze([]),
				reason: null,
			})
		return Object.freeze({
			proposal,
			state: 'held',
			validity: 'stale-or-invalid',
			impact: null,
			ownedHoldSliceIds: null,
			pendingActivation: null,
			reason: authority.reason,
		})
	})
}

function canonicalImpact(
	directlyAffected: readonly string[],
	crossAffected: readonly string[],
	before: BlockerGraphInput,
	after: BlockerGraphInput,
): RevisionProposalBinding['impact'] {
	const direct = [...new Set(validateSliceIds(directlyAffected, 'directlyAffected'))].sort(compareIds)
	const cross = [...new Set(validateSliceIds(crossAffected, 'crossAffected'))].sort(compareIds)
	const sliceIds = expandRevisionImpact({ before, after, directlyAffected: direct, crossAffected: cross })
	return Object.freeze({
		directlyAffected: Object.freeze(direct),
		crossAffected: Object.freeze(cross),
		sliceIds: Object.freeze(sliceIds),
	})
}

function jsonPatch(
	before: unknown,
	after: unknown,
	pointer = '',
): Array<{ op: 'add' | 'remove' | 'replace'; path: string; value?: unknown }> {
	if (deepEqual(before, after)) return []
	if (isPlainObject(before) && isPlainObject(after)) {
		const ops: Array<{ op: 'add' | 'remove' | 'replace'; path: string; value?: unknown }> = []
		const keys = [...new Set([...Object.keys(before), ...Object.keys(after)])].sort(compareIds)
		for (const key of keys) {
			const path = `${pointer}/${escapePointer(key)}`
			if (!Object.hasOwn(before, key)) ops.push({ op: 'add', path, value: after[key] })
			else if (!Object.hasOwn(after, key)) ops.push({ op: 'remove', path })
			else ops.push(...jsonPatch(before[key], after[key], path))
		}
		return ops
	}
	return [
		{
			op: before === undefined ? 'add' : after === undefined ? 'remove' : 'replace',
			path: pointer,
			...(after === undefined ? {} : { value: after }),
		},
	]
}

function escapePointer(value: string): string {
	return value.replace(/~/g, '~0').replace(/\//g, '~1')
}
function isPlainObject(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value)
}
function deepEqual(left: unknown, right: unknown): boolean {
	return JSON.stringify(sortJsonObject(left)) === JSON.stringify(sortJsonObject(right))
}
function sha256(value: string): string {
	return createHash('sha256').update(value, 'utf8').digest('hex')
}

function sortJsonObject(value: unknown): unknown {
	if (Array.isArray(value)) return Object.freeze(value.map(sortJsonObject))
	if (!isPlainObject(value)) return value
	return Object.freeze(
		Object.fromEntries(
			Object.keys(value)
				.sort(compareIds)
				.map((key) => [key, sortJsonObject(value[key])]),
		),
	)
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const slice = (id: string, blockedBy: string[] = []) => ({ id, blockedBy })

	describe('validateBlockerGraph', () => {
		test('admits forward references and returns a detached, frozen canonical snapshot', () => {
			const input = [slice('2', ['1']), slice('1')]
			const original = JSON.stringify(input)

			const graph = validateBlockerGraph(input)

			expect(graph).toEqual([slice('1'), slice('2', ['1'])])
			expect(graph).not.toBe(input)
			expect(graph[0]).not.toBe(input[1])
			expect(JSON.stringify(input)).toBe(original)
			expect(Object.isFrozen(graph)).toBe(true)
			expect(Object.isFrozen(graph[0])).toBe(true)
			expect(Object.isFrozen(graph[1].blockedBy)).toBe(true)
		})

		test.each([
			{ name: 'duplicate IDs', graph: [slice('1'), slice('1')], error: /duplicate Slice id/ },
			{ name: 'dangling references', graph: [slice('1', ['2'])], error: /references unknown Slice/ },
			{ name: 'self references', graph: [slice('1', ['1'])], error: /self-reference/ },
			{ name: 'cycles', graph: [slice('1', ['2']), slice('2', ['1'])], error: /cycle/ },
			{
				name: 'noncanonical IDs rejected by Slice schema',
				graph: [slice('01')],
				error: /positive decimal identifier/,
			},
			{
				name: 'malformed blocker lists rejected by Slice schema',
				graph: [{ id: '1', blockedBy: [2] }],
				error: /string/,
			},
		])('rejects $name', ({ graph, error }) => {
			expect(() => validateBlockerGraph(graph)).toThrow(error)
		})
	})

	describe('validateBlockerGraphDomain', () => {
		test.each([
			{ name: 'duplicate IDs', nodes: [slice('x'), slice('x')], kind: 'duplicate-id' },
			{ name: 'unknown references', nodes: [slice('x', ['missing'])], kind: 'unknown-reference' },
			{ name: 'self references', nodes: [slice('x', ['x'])], kind: 'self-reference' },
			{ name: 'cycles', nodes: [slice('x', ['y']), slice('y', ['x'])], kind: 'cycle' },
			{
				name: 'numeric cycles',
				nodes: [
					{ id: 0, blockedBy: [1] },
					{ id: 1, blockedBy: [0] },
				],
				kind: 'cycle',
			},
		])('reports $name with literal IDs', ({ nodes, kind }) => {
			const original = JSON.stringify(nodes)
			const issue = validateBlockerGraphDomain<string | number>(nodes)
			expect(issue?.kind).toBe(kind)
			if (issue?.kind === 'cycle') expect(issue.path).toEqual(nodes[0].id === 0 ? [0, 1, 0] : ['x', 'y', 'x'])
			if (issue?.kind === 'unknown-reference') expect(issue.reference).toBe('missing')
			expect(JSON.stringify(nodes)).toBe(original)
		})
	})

	describe('expandRevisionImpact', () => {
		test.each([
			{
				name: 'both graphs, diamonds, cross-effects, and disconnected slices',
				before: [
					slice('1'),
					slice('2', ['1']),
					slice('3', ['1', '2']),
					slice('4', ['1']),
					slice('5', ['4']),
					slice('6'),
				],
				after: [slice('1'), slice('2', ['1']), slice('3', ['2']), slice('4'), slice('5', ['4']), slice('6')],
				direct: ['1'],
				cross: ['6'],
				expected: ['1', '2', '3', '4', '5', '6'],
			},
			{
				name: 'a removed Slice and its old dependents',
				before: [slice('1'), slice('2', ['1']), slice('3', ['2'])],
				after: [],
				direct: ['1'],
				cross: [],
				expected: ['1', '2', '3'],
			},
			{
				name: 'an edge removed by the revision',
				before: [slice('1'), slice('2', ['1']), slice('3', ['2'])],
				after: [slice('1'), slice('2'), slice('3', ['2'])],
				direct: ['1'],
				cross: [],
				expected: ['1', '2', '3'],
			},
			{
				name: 'an affected Slice that is removed from the new graph',
				before: [slice('1'), slice('2', ['1'])],
				after: [slice('1')],
				direct: ['2'],
				cross: [],
				expected: ['2'],
			},
			{
				name: 'a reverse-edge union cycle without rejecting either valid revision',
				before: [slice('1'), slice('2', ['1'])],
				after: [slice('1', ['2']), slice('2')],
				direct: ['1'],
				cross: [],
				expected: ['1', '2'],
			},
		])('returns $name', ({ before, after, direct, cross, expected }) => {
			expect(expandRevisionImpact({ before, after, directlyAffected: direct, crossAffected: cross })).toEqual(
				expected,
			)
		})

		test('preserves empty graph and seed behavior', () => {
			expect(expandRevisionImpact({ before: [], after: [], directlyAffected: [], crossAffected: [] })).toEqual([])
		})

		test.each([
			{ label: 'direct', directlyAffected: ['2'], crossAffected: [] },
			{ label: 'cross', directlyAffected: [], crossAffected: ['2'] },
		])('rejects unknown $label seed IDs', ({ directlyAffected, crossAffected }) => {
			expect(() =>
				expandRevisionImpact({ before: [slice('1')], after: [], directlyAffected, crossAffected }),
			).toThrow(/not present in either blocker graph/)
		})

		test('does not mutate either input graph or seed arrays', () => {
			const before = [slice('1'), slice('2', ['1'])]
			const after = [slice('1'), slice('2')]
			const direct = ['1']
			const cross: string[] = []
			const original = [
				JSON.stringify(before),
				JSON.stringify(after),
				JSON.stringify(direct),
				JSON.stringify(cross),
			]

			expect(expandRevisionImpact({ before, after, directlyAffected: direct, crossAffected: cross })).toEqual([
				'1',
				'2',
			])
			expect([
				JSON.stringify(before),
				JSON.stringify(after),
				JSON.stringify(direct),
				JSON.stringify(cross),
			]).toEqual(original)
		})
	})

	describe('immutable revision proposal binding', () => {
		const currentRevisionId = '10000000-0000-4000-8000-000000000001'
		const change = {
			id: '1',
			title: ' Change\n',
			body: 'body\u00a0',
			targetBranch: 'refs/heads/main',
			changeBranch: null,
			createdAt: '2026-01-01T00:00:00.000Z',
			closedAt: null,
			activeRevisionId: currentRevisionId,
			materialization: {},
		}
		const sliceRecord = (id: string, title: string, blockedBy: string[] = []) => ({
			id,
			changeId: '1',
			title,
			body: `body-${id}`,
			blockedBy,
			readyForAgent: true,
			sliceBranch: null,
			createdAt: '2026-01-01T00:00:00.000Z',
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			materialization: {},
		})
		const before = createRevisionSnapshot(change, [
			sliceRecord('2', ' literal title	'),
			sliceRecord('1', 'unchanged'),
		])
		const after = createRevisionSnapshot(change, [
			sliceRecord('2', ' literal title	 changed', ['1']),
			sliceRecord('1', 'unchanged'),
		])
		const revision = { id: change.activeRevisionId, changeId: change.id }
		const operationRecord = (
			id = '10000000-0000-4000-8000-000000000010',
			overrides: Partial<OperationRecord> = {},
		): OperationRecord => ({
			id,
			changeId: '1',
			revisionId: currentRevisionId,
			kind: 'sliceImplement',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: 'source-sha',
			expectedBase: 'base-sha',
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: '2026-01-01T00:00:00.000Z',
			...overrides,
		})
		const currentOperation = operationRecord()
		const proposal = createRevisionProposalBinding(revision, before, after, ['2'], ['1'], 'preserve')

		test('captures detached canonical snapshots and deterministic literal-preserving diff/token', () => {
			expect(before.contract.slices['2']?.title).toBe(' literal title	')
			const titleChange = JSON.parse(proposal.diff).find(
				(operation: { path: string }) => operation.path === '/contract/slices/2/title',
			)
			expect(titleChange.value).toBe(' literal title	 changed')
			expect(proposal.diff).toContain('/blockerGraph')
			expect(proposal.impact).toEqual({ directlyAffected: ['2'], crossAffected: ['1'], sliceIds: ['1', '2'] })
			expect(proposal.digest).toMatch(/^[0-9a-f]{64}$/)
			expect(createRevisionProposalBinding(revision, before, after, ['2'], ['1'], 'preserve')).toEqual(proposal)
			expect(Object.isFrozen(before)).toBe(true)
			expect(Object.isFrozen(before.contract.slices)).toBe(true)
		})

		test('rejects stale revision, changed diff, changed digest, or changed impact at admission', () => {
			const admit = (
				currentRevisionId: string,
				candidate = proposal,
				current = currentOperation,
				expected = currentOperation,
			) =>
				assertCurrentRevisionProposalBinding({
					currentRevisionId,
					revisionChangeId: '1',
					expectedDisposition: 'preserve',
					proposal: candidate,
					currentOperation: current,
					proposalOperation: expected,
					before,
					after,
					directlyAffected: ['2'],
					crossAffected: ['1'],
				})
			expect(() => admit('10000000-0000-4000-8000-000000000002')).toThrow(/stale.*revision/i)
			expect(() => admit(revision.id, { ...proposal, diff: `${proposal.diff} ` })).toThrow(/diff/i)
			expect(() => admit(revision.id, { ...proposal, digest: '0'.repeat(64) })).toThrow(/digest/i)
			expect(() => admit(revision.id, { ...proposal, existingWorkDisposition: 'replace' })).toThrow(
				/disposition/i,
			)
			expect(() => admit(revision.id, { ...proposal, impact: { ...proposal.impact, sliceIds: ['2'] } })).toThrow(
				/impact/i,
			)
			expect(() =>
				admit(revision.id, proposal, { ...currentOperation, expectedSource: 'changed-source' }),
			).toThrow(/operation source expectation/i)
			expect(admit(revision.id)).toEqual(proposal)
		})

		test('derives changed Slice impact even when the proposal omits the seed', () => {
			const derived = createRevisionProposalBinding(revision, before, after, [], [], 'preserve')
			expect(derived.impact).toEqual({ directlyAffected: ['2'], crossAffected: [], sliceIds: ['2'] })
		})

		test('binds existing-work disposition into the approval token', () => {
			const preserve = createRevisionProposalBinding(revision, before, after, ['2'], [], 'preserve')
			const replace = createRevisionProposalBinding(revision, before, after, ['2'], [], 'replace')
			expect(preserve.digest).not.toBe(replace.digest)
		})
		test('rejects graph-only nodes omitted from the contract before deriving impact', () => {
			const inconsistent = { ...before, blockerGraph: { ...before.blockerGraph, '3': [], '4': [] } }
			expect(() =>
				createRevisionProposalBinding(
					revision,
					inconsistent,
					{ ...inconsistent, blockerGraph: { ...inconsistent.blockerGraph, '3': ['4'] } },
					['1'],
					[],
					'preserve',
				),
			).toThrow(/correspond|contract|snapshot/)
		})

		test.each([
			{
				name: 'unknown change field',
				snapshot: {
					...before,
					contract: { ...before.contract, change: { ...before.contract.change, invented: true } },
				},
			},
			{
				name: 'slice identity mismatch',
				snapshot: {
					...before,
					contract: {
						...before.contract,
						slices: { ...before.contract.slices, '2': { ...before.contract.slices['2'], id: '1' } },
					},
				},
			},
			{ name: 'blocker mismatch', snapshot: { ...before, blockerGraph: { ...before.blockerGraph, '2': ['1'] } } },
		])('rejects $name at the snapshot boundary', ({ snapshot }) => {
			expect(() => createRevisionProposalBinding(revision, snapshot, after, ['2'], [], 'preserve')).toThrow(
				/snapshot|correspond/,
			)
		})

		test('rejects snapshots for a different Change than the revision and Operation', () => {
			const foreign = {
				...before,
				contract: { ...before.contract, change: { ...before.contract.change, id: '9' } },
			}
			expect(() =>
				createRevisionProposalBinding({ id: revision.id, changeId: '1' }, foreign, foreign, [], [], 'preserve'),
			).toThrow(/Change identity/)
			expect(() =>
				assertCurrentRevisionProposalBinding({
					currentRevisionId: revision.id,
					revisionChangeId: '1',
					expectedDisposition: 'preserve',
					proposal,
					currentOperation,
					proposalOperation: currentOperation,
					before: foreign,
					after: foreign,
					directlyAffected: [],
					crossAffected: [],
				}),
			).toThrow(/Change identity/)
		})

		test('does not mutate caller-owned Change or Slice snapshots', () => {
			const slices = [sliceRecord('2', 'x', ['1']), sliceRecord('1', 'y')]
			const original = JSON.stringify([change, slices])
			const snapshot = createRevisionSnapshot(change, slices)
			expect(JSON.stringify([change, slices])).toBe(original)
			expect(snapshot).not.toBe(slices)
			expect(() => {
				;(snapshot.contract.slices['1']!.title as string) = 'mutated'
			}).toThrow()
			expect(slices[1]!.title).toBe('y')
		})
	})
}
