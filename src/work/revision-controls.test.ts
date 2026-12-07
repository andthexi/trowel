import { randomUUID } from 'node:crypto'

import { InMemoryAdapter } from 'equipped/orm/adapters/in-memory'
import { afterEach, describe, expect, test } from 'vitest'

import {
	changeSchema,
	decisionSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	storageSchemas,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	type ChangeRecord,
	type OperationRecord,
	type RevisionRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { selectCurrentOperationHolds } from './operations.ts'
import {
	admitRevisionProposal,
	approveRevisionProposal,
	createRevisionSnapshot,
	readRevisionProposal,
	rejectRevisionProposal,
	type RevisionSnapshot,
} from './revisions.ts'

const timestamp = '2026-01-01T00:00:00.000Z'
const changeId = '30'
const sliceIds = ['31', '32', '33']
const stores: WorkflowStore[] = []

afterEach(async () => {
	await Promise.all(stores.splice(0).map((store) => store.close().catch(() => undefined)))
})

type Fixture = {
	root: string
	filePath: string
	store: WorkflowStore
	change: ChangeRecord
	revision: RevisionRecord
	slices: SliceRecord[]
	before: RevisionSnapshot
	operations: OperationRecord[]
}

async function fixture(): Promise<Fixture> {
	const root = `memory-revision-controls-${randomUUID()}`
	const filePath = `${root}/workflow.json`
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: root,
		projectId: 'revision-controls-test',
		initialize: true,
		adapter: InMemoryAdapter.create({}),
	})
	stores.push(store)
	const revisionId = randomUUID()
	const change: ChangeRecord = {
		id: changeId,
		title: 'Revision proposal',
		body: 'Original body',
		targetBranch: 'main',
		changeBranch: 'change-30',
		createdAt: timestamp,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const slices: SliceRecord[] = [
		{
			id: sliceIds[0]!,
			changeId,
			title: 'Direct',
			body: 'direct body',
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
			id: sliceIds[1]!,
			changeId,
			title: 'Dependent',
			body: 'dependent body',
			blockedBy: [sliceIds[0]!],
			readyForAgent: true,
			sliceBranch: null,
			createdAt: timestamp,
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			materialization: {},
		},
		{
			id: sliceIds[2]!,
			changeId,
			title: 'Unrelated',
			body: 'unrelated body',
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
	const revision: RevisionRecord = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: before.contract,
		blockerGraph: before.blockerGraph,
		approvedAt: timestamp,
		approvedBy: 'human',
	}
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	for (const slice of slices) await store.insertInitialSlice(slice)
	await store.insertImmutable(revisionSchema, revision)
	const operations: OperationRecord[] = []
	for (const [index, sliceId] of sliceIds.entries()) {
		const id = randomUUID()
		const operation: OperationRecord = {
			id,
			changeId,
			revisionId,
			kind: 'sliceImplement',
			sliceIds: [sliceId],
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
		}
		await store.admitOperation(operation, {
			id: randomUUID(),
			changeId,
			operationId: id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		operations[index] = operation
	}
	return { root, filePath, store, change, revision, slices, before, operations }
}

function proposedSnapshot(f: Fixture, sliceId = sliceIds[0]!): RevisionSnapshot {
	return createRevisionSnapshot(
		f.change,
		f.slices.map((slice) => (slice.id === sliceId ? { ...slice, body: `${slice.body} revised` } : slice)),
	)
}

async function proposalHolds(f: Fixture) {
	const [proposals, receipts, decisions, change, revisions, slices, resources] = await Promise.all([
		f.store.list(proposalSchema),
		f.store.readHistory(receiptSchema),
		f.store.readHistory(decisionSchema),
		f.store.read(changeSchema, changeId),
		f.store.list(revisionSchema),
		f.store.list(sliceSchema),
		f.store.list(resourceSchema),
	])
	const currentChange = change!
	const active = revisions.filter((row) => row.id === currentChange.activeRevisionId && row.changeId === changeId)
	const currentSlices = slices.filter((row) => row.changeId === changeId)
	const graph = currentSlices.map(({ id, blockedBy }) => ({ id, blockedBy }))
	return selectCurrentOperationHolds({
		changeId,
		activeRevisionId: currentChange.activeRevisionId,
		operations: f.operations,
		proposals,
		resources,
		authorizationEvidence: { receipts, decisions },
		revisionContext: {
			change: currentChange,
			currentRevision: active.length === 1 ? active[0]! : null,
			currentSlices,
		},
		sliceScope: { changeId, revisionId: currentChange.activeRevisionId!, graph },
	})
}

async function repositorySnapshot(store: WorkflowStore) {
	return JSON.stringify(
		await store.withSession(() => Promise.all(storageSchemas.map((schema) => store.list(schema)))),
	)
}

describe('durable revision proposal admission and rejection', () => {
	test('wrong or unsupported exact approval tokens refuse without writes and preserve literal proposal disposition', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		})
		const before = await repositorySnapshot(f.store)
		const receiptsBefore = await f.store.readHistory(receiptSchema)
		const base = {
			store: f.store,
			changeId,
			proposalId: admitted.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest,
			decisionId: randomUUID(),
			decidedBy: 'human',
		}
		await expect(
			approveRevisionProposal({
				...base,
				digest: `${admitted.proposal.digest} `,
				existingWorkDisposition: 'reuse',
			}),
		).rejects.toThrow(/exact digest/i)
		await expect(approveRevisionProposal({ ...base, existingWorkDisposition: 'preserve' })).rejects.toThrow(
			/unsupported|reuse|reassess|replace/i,
		)
		await expect(approveRevisionProposal({ ...base, existingWorkDisposition: 'reuse' })).rejects.toThrow(
			/disposition/i,
		)
		expect(await f.store.read(proposalSchema, admitted.proposal.id)).toEqual(admitted.proposal)
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await f.store.readHistory(receiptSchema)).toEqual(receiptsBefore)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test.each(['reuse', 'reassess', 'replace'] as const)(
		'records the literal %s approval as pending activation',
		async (disposition) => {
			const f = await fixture()
			const admitted = await admitRevisionProposal({
				store: f.store,
				changeId,
				expectedRevisionId: f.revision.id,
				requestId: randomUUID(),
				after: proposedSnapshot(f),
				directlyAffected: [sliceIds[0]!],
				crossAffected: [],
				existingWorkDisposition: disposition,
			})
			const approved = await approveRevisionProposal({
				store: f.store,
				changeId,
				proposalId: admitted.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admitted.proposal.digest,
				existingWorkDisposition: disposition,
				decisionId: randomUUID(),
				decidedBy: 'human',
			})
			expect(approved.decision.disposition).toBe(disposition)
			expect(approved.receipt.payload.existingWorkDisposition).toBe(disposition)
			expect(approved.pendingActivation.existingWorkDisposition).toBe(disposition)
			expect((await readRevisionProposal(f.store, changeId, admitted.proposal.id))?.state).toBe(
				'approved-pending-activation',
			)
		},
	)

	test('refuses conflicting approval replay identities without altering immutable history', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'reassess',
		})
		const args = {
			store: f.store,
			changeId,
			proposalId: admitted.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest,
			existingWorkDisposition: 'reassess',
			decisionId: randomUUID(),
			decidedBy: 'human',
		}
		const approved = await approveRevisionProposal(args)
		const before = await repositorySnapshot(f.store)
		await expect(approveRevisionProposal({ ...args, decidedBy: 'other human' })).rejects.toThrow(
			/conflicting|ambiguous/i,
		)
		await expect(approveRevisionProposal({ ...args, decisionId: randomUUID() })).rejects.toThrow(
			/conflicting|ambiguous/i,
		)
		await expect(approveRevisionProposal({ ...args, digest: `${args.digest} ` })).rejects.toThrow(/exact digest/i)
		expect(await f.store.read(decisionSchema, approved.decision.id)).toEqual(approved.decision)
		expect(await f.store.read(receiptSchema, approved.receipt.id)).toEqual(approved.receipt)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('approval and rejection are mutually exclusive immutable decisions', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'reuse',
		})
		const args = {
			store: f.store,
			changeId,
			proposalId: admitted.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest,
		}
		const rejected = await rejectRevisionProposal({ ...args, decisionId: randomUUID(), decidedBy: 'human' })
		const beforeRejectConflict = await repositorySnapshot(f.store)
		await expect(
			approveRevisionProposal({
				...args,
				existingWorkDisposition: 'reuse',
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await repositorySnapshot(f.store)).toEqual(beforeRejectConflict)
		expect(await f.store.read(decisionSchema, rejected.decision.id)).toEqual(rejected.decision)

		const second = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f, sliceIds[2]!),
			directlyAffected: [sliceIds[2]!],
			crossAffected: [],
			existingWorkDisposition: 'replace',
		})
		const secondArgs = {
			store: f.store,
			changeId,
			proposalId: second.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: second.proposal.digest,
			existingWorkDisposition: 'replace',
			decisionId: randomUUID(),
			decidedBy: 'human',
		}
		const approved = await approveRevisionProposal(secondArgs)
		const beforeApproveConflict = await repositorySnapshot(f.store)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: second.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: second.proposal.digest,
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await repositorySnapshot(f.store)).toEqual(beforeApproveConflict)
		expect(await f.store.read(decisionSchema, approved.decision.id)).toEqual(approved.decision)
		expect(
			(await proposalHolds(f)).filter(
				(hold) => hold.proposalId === second.proposal.id && hold.reason === 'pending-revision-proposal',
			),
		).toHaveLength(1)
	})

	test('closed or changed current Change refuses approval without durable effects', async () => {
		const closed = await fixture()
		const closedProposal = await admitRevisionProposal({
			store: closed.store,
			changeId,
			expectedRevisionId: closed.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(closed),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'reassess',
		})
		await closed.store.appendReceiptAndTransition(
			changeSchema,
			changeId,
			{ closedAt: null },
			{
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'test-change-closed',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: '2026-01-02T00:00:00.000Z',
			},
			(current) => ({ ...current, closedAt: '2026-01-02T00:00:00.000Z' }),
		)
		const closedBytes = await repositorySnapshot(closed.store)
		await expect(
			approveRevisionProposal({
				store: closed.store,
				changeId,
				proposalId: closedProposal.proposal.id,
				expectedRevisionId: closed.revision.id,
				digest: closedProposal.proposal.digest,
				existingWorkDisposition: 'reassess',
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/missing, closed/i)
		expect(await repositorySnapshot(closed.store)).toEqual(closedBytes)

		const changed = await fixture()
		const changedProposal = await admitRevisionProposal({
			store: changed.store,
			changeId,
			expectedRevisionId: changed.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(changed),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'replace',
		})
		const changedSlice = { ...changed.slices[2]!, title: 'changed current Slice' }
		await changed.store.appendReceiptAndTransition(
			sliceSchema,
			changedSlice.id,
			changed.slices[2]!,
			{
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'test-slice-update',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: '2026-01-02T00:00:00.000Z',
			},
			() => changedSlice,
		)
		const changedBytes = await repositorySnapshot(changed.store)
		await expect(
			approveRevisionProposal({
				store: changed.store,
				changeId,
				proposalId: changedProposal.proposal.id,
				expectedRevisionId: changed.revision.id,
				digest: changedProposal.proposal.digest,
				existingWorkDisposition: 'replace',
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/authenticated pending/i)
		expect(await repositorySnapshot(changed.store)).toEqual(changedBytes)
		expect(await changed.store.readHistory(decisionSchema)).toEqual([])
	})

	test('unrelated revision movement never resurrects an old authenticated rejection', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'replace',
		})
		await rejectRevisionProposal({
			store: f.store,
			changeId,
			proposalId: admitted.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest,
			decisionId: randomUUID(),
			decidedBy: 'human',
		})
		const changed = { ...f.slices[2]!, title: 'unrelated accepted update' }
		await f.store.appendReceiptAndTransition(
			sliceSchema,
			changed.id,
			f.slices[2]!,
			{
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'test-slice-update',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: '2026-01-02T00:00:00.000Z',
			},
			() => changed,
		)
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({
			state: 'rejected',
			validity: 'stale-or-invalid',
			ownedHoldSliceIds: [],
		})
		const holds = await proposalHolds({ ...f, store: f.store })
		expect(holds.filter((hold) => hold.proposalId === admitted.proposal.id)).toEqual([])
		const before = await repositorySnapshot(f.store)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: admitted.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admitted.proposal.digest,
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/expected active Revision|prior Revision/i)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('competing rejection Decisions preserve a conservative hold and refuse another append', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		})
		const rejected = await rejectRevisionProposal({
			store: f.store,
			changeId,
			proposalId: admitted.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest,
			decisionId: randomUUID(),
			decidedBy: 'human',
		})
		await f.store.insertImmutable(decisionSchema, { ...rejected.decision, id: randomUUID() })
		const before = await repositorySnapshot(f.store)
		expect((await readRevisionProposal(f.store, changeId, admitted.proposal.id))?.state).toBe('held')
		expect(
			(await proposalHolds(f)).filter(
				(hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'stale-revision',
			),
		).toHaveLength(3)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: admitted.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admitted.proposal.digest,
				decisionId: rejected.decision.id,
				decidedBy: 'human',
			}),
		).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('proposal admission and rejection entrypoints schema-reject malformed IDs, unknown keys, and literal payloads before writes', async () => {
		const f = await fixture()
		const before = await repositorySnapshot(f.store)
		const validRequest = {
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		}
		await expect(admitRevisionProposal({ ...validRequest, invented: true } as typeof validRequest)).rejects.toThrow(
			/Invalid revision proposal request/,
		)
		await expect(admitRevisionProposal({ ...validRequest, changeId: '030' })).rejects.toThrow(
			/Invalid revision proposal request/,
		)
		await expect(admitRevisionProposal({ ...validRequest, directlyAffected: ['031'] })).rejects.toThrow(
			/Invalid revision proposal request/,
		)
		await expect(
			admitRevisionProposal({
				...validRequest,
				after: { ...validRequest.after, invented: true } as typeof validRequest.after,
			}),
		).rejects.toThrow(/Invalid revision proposal request/)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: 'proposal',
				expectedRevisionId: f.revision.id,
				digest: 'literal',
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/Invalid revision rejection request/)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: randomUUID(),
				expectedRevisionId: f.revision.id,
				digest: 'literal',
				decisionId: randomUUID(),
				decidedBy: '',
			}),
		).rejects.toThrow(/Invalid revision rejection request/)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('rejecting one proposal preserves other proposal, resource, decision, and receipt history', async () => {
		const f = await fixture()
		const first = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f, sliceIds[0]!),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		})
		const second = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f, sliceIds[1]!),
			directlyAffected: [sliceIds[1]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		})
		const resourceId = randomUUID()
		await f.store.admitResource(
			{
				id: resourceId,
				changeId,
				operationId: f.operations[2]!.id,
				executionId: null,
				kind: 'workspace',
				path: '/tmp/workspace',
				branch: null,
				ownerInvocationId: null,
				state: 'active',
				inventory: [],
				metadata: {},
				updatedAt: timestamp,
			},
			{
				id: randomUUID(),
				changeId,
				operationId: f.operations[2]!.id,
				kind: 'test-resource-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		)
		const beforeDecisions = await f.store.readHistory(decisionSchema)
		const beforeReceipts = await f.store.readHistory(receiptSchema)
		const beforeOperations = await f.store.list(operationSchema)
		const beforeRevisions = await f.store.list(revisionSchema)
		const beforeSlices = await f.store.list(sliceSchema)
		const firstRejected = await rejectRevisionProposal({
			store: f.store,
			changeId,
			proposalId: first.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: first.proposal.digest,
			decisionId: randomUUID(),
			decidedBy: 'human',
		})
		const holds = await proposalHolds(f)
		expect(
			holds.filter(
				(hold) => hold.proposalId === first.proposal.id && hold.reason === 'pending-revision-proposal',
			),
		).toEqual([])
		expect(
			holds
				.filter((hold) => hold.proposalId === second.proposal.id && hold.reason === 'pending-revision-proposal')
				.map((hold) => hold.operationId),
		).toEqual([f.operations[1]!.id])
		expect(holds.filter((hold) => hold.resourceId === resourceId)).toHaveLength(1)
		expect(await f.store.readHistory(decisionSchema)).toEqual([...beforeDecisions, firstRejected.decision])
		expect(await f.store.readHistory(receiptSchema)).toEqual([...beforeReceipts, firstRejected.receipt])
		expect(await f.store.list(operationSchema)).toEqual(beforeOperations)
		expect(await f.store.list(revisionSchema)).toEqual(beforeRevisions)
		expect(await f.store.list(sliceSchema)).toEqual(beforeSlices)
	})

	test('changed current and stale rejection tokens refuse without decision or receipt writes', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		})
		const before = await repositorySnapshot(f.store)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: admitted.proposal.id,
				expectedRevisionId: randomUUID(),
				digest: admitted.proposal.digest,
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/no longer on the expected active Revision/i)
		await expect(
			rejectRevisionProposal({
				store: f.store,
				changeId,
				proposalId: admitted.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: `${admitted.proposal.digest} `,
				decisionId: randomUUID(),
				decidedBy: 'human',
			}),
		).rejects.toThrow(/exact digest token/i)
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('closing the Change makes a formerly valid pending proposal held and blocks replay', async () => {
		const f = await fixture()
		const args = {
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		}
		const admitted = await admitRevisionProposal(args)
		await f.store.appendReceiptAndTransition(
			changeSchema,
			changeId,
			{ closedAt: null },
			{
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'test-change-closed',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: '2026-01-02T00:00:00.000Z',
			},
			(current) => ({ ...current, closedAt: '2026-01-02T00:00:00.000Z' }),
		)
		const closedBytes = await repositorySnapshot(f.store)
		await expect(admitRevisionProposal(args)).rejects.toThrow(/no longer currently authorized/i)
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({
			state: 'held',
			validity: 'stale-or-invalid',
		})
		expect(await repositorySnapshot(f.store)).toEqual(closedBytes)
	})
})
