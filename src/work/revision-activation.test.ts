import { randomUUID } from 'node:crypto'

import { InMemoryAdapter } from 'equipped/orm/adapters/in-memory'
import { afterEach, describe, expect, test } from 'vitest'

import {
	attemptSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	storageSchemas,
	revisionSchema,
	sliceSchema,
	type ChangeRecord,
	type OperationRecord,
	type RevisionRecord,
	type ShippingRequestRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import * as revisionControls from './revisions.ts'
import {
	admitRevisionProposal,
	approveRevisionProposal,
	createRevisionSnapshot,
	isCurrentOperationRevision,
	readRevisionProposal,
	type RevisionSnapshot,
} from './revisions.ts'

const timestamp = '2026-01-01T00:00:00.000Z'
const changeId = '60'
const sliceIds = ['61', '62']
const stores: WorkflowStore[] = []
const activate = revisionControls.activateRevisionProposal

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
	shippingRequest: ShippingRequestRecord
}

async function fixture(): Promise<Fixture> {
	const root = `memory-revision-activation-${randomUUID()}`
	const filePath = `${root}/workflow.json`
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: root,
		projectId: 'revision-activation-test',
		initialize: true,
		adapter: InMemoryAdapter.create({}),
	})
	stores.push(store)
	const revisionId = randomUUID()
	const change: ChangeRecord = {
		id: changeId,
		title: 'Before',
		body: 'Original',
		targetBranch: 'main',
		changeBranch: 'change-60',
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
			body: 'before direct',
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
	const shippingRequest: ShippingRequestRecord = {
		id: randomUUID(),
		changeId,
		revisionId,
		scope: { kind: 'change' },
		state: 'active',
		createdAt: timestamp,
		updatedAt: timestamp,
	}
	await store.insertShippingRequest(shippingRequest)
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
	return { root, filePath, store, change, revision, slices, before, operations, shippingRequest }
}

function proposedSnapshot(f: Fixture): RevisionSnapshot {
	return createRevisionSnapshot(
		{ ...f.change, title: 'After', body: 'Approved body' },
		f.slices.map((slice) => (slice.id === sliceIds[0] ? { ...slice, body: 'approved direct' } : slice)),
	)
}

async function approved(f: Fixture) {
	const admission = await admitRevisionProposal({
		store: f.store,
		changeId,
		expectedRevisionId: f.revision.id,
		requestId: randomUUID(),
		after: proposedSnapshot(f),
		directlyAffected: [sliceIds[0]!],
		crossAffected: [],
		existingWorkDisposition: 'reuse',
	})
	const approval = await approveRevisionProposal({
		store: f.store,
		changeId,
		proposalId: admission.proposal.id,
		expectedRevisionId: f.revision.id,
		digest: admission.proposal.digest,
		existingWorkDisposition: 'reuse',
		decisionId: randomUUID(),
		decidedBy: 'reviewer',
	})
	return { admission, approval }
}

async function repositorySnapshot(store: WorkflowStore) {
	return JSON.stringify(
		await store.withSession(() => Promise.all(storageSchemas.map((schema) => store.list(schema)))),
	)
}

describe('guarded no-writer revision activation', () => {
	test('an unchanged Operation keeps exact mapping through successive unrelated revisions', async () => {
		const f = await fixture()
		const operation = (await f.store.read(operationSchema, f.operations[0]!.id))!
		for (const body of ['First unrelated revision', 'Second unrelated revision']) {
			const change = (await f.store.read(changeSchema, changeId))!
			const slices = (await f.store.list(sliceSchema)).filter((row) => row.changeId === changeId)
			const admission = await admitRevisionProposal({
				store: f.store,
				changeId,
				expectedRevisionId: change.activeRevisionId!,
				requestId: randomUUID(),
				after: createRevisionSnapshot(
					change,
					slices.map((row) => (row.id === sliceIds[1] ? { ...row, body } : row)),
				),
				directlyAffected: [sliceIds[1]!],
				crossAffected: [],
				existingWorkDisposition: 'reuse',
			})
			const approval = await approveRevisionProposal({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: randomUUID(),
				decidedBy: 'human',
				existingWorkDisposition: 'reuse',
			})
			const activated = await activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			})
			expect(await isCurrentOperationRevision(f.store, operation, activated.revision.id), body).toBe(true)
			expect(await f.store.read(operationSchema, operation.id)).toEqual(operation)
			expect(
				await isCurrentOperationRevision(
					f.store,
					{ ...operation, expectedVersion: 'foreign-version' },
					activated.revision.id,
				),
			).toBe(false)
			expect(
				await isCurrentOperationRevision(
					f.store,
					{ ...operation, sliceIds: [sliceIds[1]!] },
					activated.revision.id,
				),
			).toBe(false)
			const readHistory = f.store.readHistory.bind(f.store)
			const bytes = await repositorySnapshot(f.store)
			f.store.readHistory = (async (schema) => {
				const rows = await readHistory(schema)
				return schema === receiptSchema
					? rows.filter((row) => (row as { kind?: string }).kind !== 'revision-operation-unchanged')
					: rows
			}) as typeof f.store.readHistory
			try {
				expect(await isCurrentOperationRevision(f.store, operation, activated.revision.id)).toBe(false)
			} finally {
				f.store.readHistory = readHistory
			}
			expect(await repositorySnapshot(f.store)).toEqual(bytes)
		}
	})

	test('approved scope addition and retirement preserve old Slice rows and support later revisions', async () => {
		const f = await fixture()
		const retired = await f.store.read(sliceSchema, sliceIds[0]!)
		const added: SliceRecord = { ...f.slices[0]!, id: '63', title: 'New Slice' }
		const after = createRevisionSnapshot(f.change, [{ ...f.slices[1]!, blockedBy: [] }, added])
		const admission = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after,
			directlyAffected: [sliceIds[0]!],
			crossAffected: [],
			existingWorkDisposition: 'replace',
		})
		const approval = await approveRevisionProposal({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: randomUUID(),
			decidedBy: 'human',
			existingWorkDisposition: 'replace',
		})
		const args = {
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId: randomUUID(),
			newRevisionId: randomUUID(),
		}
		const activated = await activate(args)
		expect(await f.store.read(sliceSchema, retired!.id)).toEqual(retired)
		expect(await f.store.read(sliceSchema, added.id)).toMatchObject({
			id: added.id,
			title: added.title,
			closedAt: null,
			sliceBranch: null,
		})
		expect(createRevisionSnapshot(activated.change, await f.store.list(sliceSchema), activated.revision)).toEqual(
			after,
		)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({
			state: 'activated',
		})
		const bytes = await repositorySnapshot(f.store)
		expect((await activate(args)).replayed).toBe(true)
		expect(await repositorySnapshot(f.store)).toEqual(bytes)
		const next = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: activated.revision.id,
			requestId: randomUUID(),
			after: createRevisionSnapshot(
				{ ...activated.change, body: 'Next' },
				activated.slices.filter((row) => row.id !== retired!.id),
			),
			directlyAffected: [],
			crossAffected: [],
			existingWorkDisposition: 'reassess',
		})
		expect(next.proposal.expectedRevisionId).toBe(activated.revision.id)
	})

	test('successive approved revisions preserve earlier exact activation history', async () => {
		const f = await fixture()
		const first = await approved(f)
		const firstRequest = {
			store: f.store,
			changeId,
			proposalId: first.admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: first.admission.proposal.digest,
			decisionId: first.approval.decision.id,
			activationRequestId: randomUUID(),
			newRevisionId: randomUUID(),
		}
		const one = await activate(firstRequest)
		const admission = await admitRevisionProposal({
			store: f.store,
			changeId,
			expectedRevisionId: one.revision.id,
			requestId: randomUUID(),
			after: createRevisionSnapshot({ ...one.change, body: 'Second approved body' }, one.slices),
			directlyAffected: [],
			crossAffected: [],
			existingWorkDisposition: 'reuse',
		})
		const approval = await approveRevisionProposal({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: one.revision.id,
			digest: admission.proposal.digest,
			decisionId: randomUUID(),
			decidedBy: 'human',
			existingWorkDisposition: 'reuse',
		})
		const two = await activate({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: one.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId: randomUUID(),
			newRevisionId: randomUUID(),
		})
		expect(two.revision.parentRevisionId).toBe(one.revision.id)
		expect(await readRevisionProposal(f.store, changeId, first.admission.proposal.id)).toMatchObject({
			state: 'activated',
			ownedHoldSliceIds: [],
		})
		const bytes = await repositorySnapshot(f.store)
		expect((await activate(firstRequest)).replayed).toBe(true)
		expect(await repositorySnapshot(f.store)).toEqual(bytes)
	})

	test('named store activation validates arguments and authenticates pending approval when called directly', async () => {
		const f = await fixture()
		const activateDirect = f.store.activateApprovedRevision.bind(f.store) as (args: unknown) => Promise<unknown>
		const beforeInvalid = await repositorySnapshot(f.store)
		await expect(
			activateDirect({
				changeId,
				expectedRevisionId: f.revision.id,
				proposalId: randomUUID(),
				digest: 'x',
				decisionId: randomUUID(),
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
				unapproved: true,
			}),
		).rejects.toMatchObject({ code: 'invalid-record' })
		await expect(
			activateDirect({
				changeId: 'invalid',
				expectedRevisionId: f.revision.id,
				proposalId: randomUUID(),
				digest: 'x',
				decisionId: randomUUID(),
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}),
		).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await repositorySnapshot(f.store)).toEqual(beforeInvalid)
		const { admission, approval } = await approved(f)
		const validShapeWrongDecision = {
			changeId,
			expectedRevisionId: f.revision.id,
			proposalId: admission.proposal.id,
			digest: admission.proposal.digest,
			decisionId: randomUUID(),
			activationRequestId: randomUUID(),
			newRevisionId: randomUUID(),
		}
		await expect(activateDirect(validShapeWrongDecision)).rejects.toMatchObject({ code: 'stale-transition' })
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await f.store.read(decisionSchema, approval.decision.id)).toEqual(approval.decision)
		expect(await repositorySnapshot(f.store)).not.toEqual(beforeInvalid)
	})

	test('generic Change transition still refuses activeRevisionId identity changes', async () => {
		const f = await fixture()
		const before = await repositorySnapshot(f.store)
		await expect(
			f.store.appendReceiptAndTransition(
				changeSchema,
				changeId,
				{ activeRevisionId: f.revision.id },
				{
					id: randomUUID(),
					changeId,
					operationId: null,
					kind: 'test-generic-activation',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: timestamp,
				},
				(current) => ({ ...current, activeRevisionId: randomUUID() }),
			),
		).rejects.toMatchObject({ code: 'identity-change' })
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test.each(['resource', 'execution', 'attempt'] as const)(
		'holds approved activation when native %s writer evidence exists',
		async (kind) => {
			const f = await fixture()
			const op = f.operations[0]!
			if (kind === 'resource') {
				await f.store.admitResource(
					{
						id: randomUUID(),
						changeId,
						operationId: op.id,
						executionId: null,
						kind: 'worktree',
						path: f.root,
						branch: null,
						ownerInvocationId: null,
						state: 'held',
						inventory: [],
						metadata: {},
						updatedAt: timestamp,
					},
					{
						id: randomUUID(),
						changeId,
						operationId: op.id,
						kind: 'execution-resource-reserved',
						sourceId: null,
						baseId: null,
						payload: {},
						createdAt: timestamp,
					},
				)
			} else if (kind === 'execution') {
				await f.store.insertImmutable(executionSchema, {
					id: randomUUID(),
					changeId,
					operationId: op.id,
					revisionId: f.revision.id,
					attempt: '1',
					harness: {},
					instructions: '',
					contextSnapshot: {},
					startedAt: timestamp,
					stoppedAt: null,
					outcome: null,
					metadata: {},
				})
			} else {
				await f.store.insertImmutable(attemptSchema, {
					id: randomUUID(),
					changeId,
					operationId: op.id,
					ordinal: '1',
					budget: '0',
					consumedAt: timestamp,
					recoveryEpisodeId: null,
					reworkEpisodeId: null,
					grantId: null,
				})
			}
			const { admission, approval } = await approved(f)
			const before = await repositorySnapshot(f.store)
			await expect(
				activate({
					store: f.store,
					changeId,
					proposalId: admission.proposal.id,
					expectedRevisionId: f.revision.id,
					digest: admission.proposal.digest,
					decisionId: approval.decision.id,
					activationRequestId: randomUUID(),
					newRevisionId: randomUUID(),
				}),
			).rejects.toThrow(/writer|Resource|Execution|Attempt|history/i)
			expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
			expect(await f.store.list(revisionSchema)).toEqual([f.revision])
			expect(await f.store.readHistory(decisionSchema)).toEqual([approval.decision])
			expect(await repositorySnapshot(f.store)).toEqual(before)
		},
	)

	test('holds when only an unknown-writer receipt remains, without trusting missing projection state', async () => {
		const f = await fixture()
		const operation = f.operations[0]!
		await f.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId,
			operationId: operation.id,
			kind: 'execution-writer-unknown',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				resourceId: randomUUID(),
				executionId: randomUUID(),
				invocationId: randomUUID(),
				revisionId: f.revision.id,
				attemptId: randomUUID(),
				workspacePath: f.root,
				destinationKey: 'main',
				checkpointId: randomUUID(),
			},
			createdAt: timestamp,
		})
		const { admission, approval } = await approved(f)
		const before = await repositorySnapshot(f.store)
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}),
		).rejects.toThrow(/writer|Execution|Attempt|history/i)
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('permits a genuine change-wide no-writer Operation with empty Slice scope', async () => {
		const f = await fixture()
		const id = randomUUID()
		const changeWide: OperationRecord = {
			id,
			changeId,
			revisionId: f.revision.id,
			kind: 'changeReview',
			sliceIds: [],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'stopped',
			status: 'cancelled',
			attemptCount: '0',
			metadata: {},
			updatedAt: timestamp,
		}
		await f.store.admitOperation(changeWide, {
			id: randomUUID(),
			changeId,
			operationId: id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		const { admission, approval } = await approved(f)
		const activated = await activate({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId: randomUUID(),
			newRevisionId: randomUUID(),
		})
		expect(activated.replayed).toBe(false)
		expect(await f.store.read(operationSchema, id)).toEqual(changeWide)
	})

	test('a same-Change human receipt for another execution cannot release unknown writer history', async () => {
		const f = await fixture()
		const unknownExecutionId = randomUUID()
		const operation = f.operations[0]!
		await f.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId,
			operationId: operation.id,
			kind: 'execution-writer-unknown',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				resourceId: randomUUID(),
				executionId: unknownExecutionId,
				invocationId: randomUUID(),
				revisionId: f.revision.id,
				attemptId: randomUUID(),
				workspacePath: f.root,
				destinationKey: 'main',
				checkpointId: randomUUID(),
			},
			createdAt: timestamp,
		})
		const otherExecutionId = randomUUID()
		expect(otherExecutionId).not.toBe(unknownExecutionId)
		await f.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId,
			operationId: f.operations[1]!.id,
			kind: 'human-stopped-writer-confirmed',
			sourceId: null,
			baseId: null,
			payload: { executionId: otherExecutionId, stoppedBy: 'reviewer' },
			createdAt: timestamp,
		})
		const { admission, approval } = await approved(f)
		const before = await repositorySnapshot(f.store)
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}),
		).rejects.toThrow(/writer|history/i)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('activation leaves unrelated stale operations and their history untouched when there is no live writer', async () => {
		const f = await fixture()
		const unrelated = f.operations[1]!
		const staleOperation = {
			...unrelated,
			desiredControl: 'stopped' as const,
			status: 'interrupted',
			updatedAt: '2026-01-02T00:00:00.000Z',
		}
		await f.store.appendReceiptAndTransition(
			operationSchema,
			unrelated.id,
			{ desiredControl: 'running', status: 'pending' },
			{
				id: randomUUID(),
				changeId,
				operationId: unrelated.id,
				kind: 'fixture-stale-unrelated',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: staleOperation.updatedAt,
			},
			() => staleOperation,
		)
		const { admission, approval } = await approved(f)
		const staleBefore = await f.store.read(operationSchema, unrelated.id)
		const activation = await activate({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId: randomUUID(),
			newRevisionId: randomUUID(),
		})
		expect(activation.replayed).toBe(false)
		expect(await f.store.read(operationSchema, unrelated.id)).toEqual(staleBefore)
	})

	test('rolls back every activated projection and immutable Revision when the activation receipt write fails', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const before = await repositorySnapshot(f.store)
		const storeWithInsert = f.store as unknown as {
			insertImmutable: (schema: unknown, record: unknown) => Promise<unknown>
		}
		const insert = storeWithInsert.insertImmutable.bind(f.store)
		storeWithInsert.insertImmutable = async (schema, record) => {
			if (schema === receiptSchema && (record as { kind?: string }).kind === 'revision-activated')
				throw new Error('Injected activation receipt failure.')
			return insert(schema, record)
		}
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}),
		).rejects.toThrow(/Injected activation receipt failure/)
		storeWithInsert.insertImmutable = insert
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await f.store.readHistory(decisionSchema)).toEqual([approval.decision])
		expect(await repositorySnapshot(f.store)).toEqual(before)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({
			state: 'approved-pending-activation',
			validity: 'current',
		})
	})

	test('rejects stale approval and conflicting replay identities without writes', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const before = await repositorySnapshot(f.store)
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: randomUUID(),
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}),
		).rejects.toThrow(/expected active Revision|stale/i)
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: `${admission.proposal.digest} `,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}),
		).rejects.toThrow(/exact digest|missing or stale/i)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('a terminal Change cannot replay activation as a mutating success', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const activationRequestId = randomUUID()
		const newRevisionId = randomUUID()
		await activate({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId,
			newRevisionId,
		})
		const closed = { ...(await f.store.read(changeSchema, changeId))!, closedAt: timestamp }
		await f.store.appendReceiptAndTransition(
			changeSchema,
			changeId,
			{ closedAt: null },
			{
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'test-close-after-activation',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			() => closed,
		)
		const before = await repositorySnapshot(f.store)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({
			state: 'activated',
			validity: 'stale-or-invalid',
			ownedHoldSliceIds: [],
		})
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId,
				newRevisionId,
			}),
		).rejects.toThrow(/closed/i)
		expect(await repositorySnapshot(f.store)).toEqual(before)
	})

	test('a conflicting activation request ID refuses without altering active or immutable state', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const activationRequestId = randomUUID()
		const result = await activate({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId,
			newRevisionId: randomUUID(),
		})
		const beforeConflict = await repositorySnapshot(f.store)
		await expect(
			activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId,
				newRevisionId: randomUUID(),
			}),
		).rejects.toThrow(/conflicting|request ID/i)
		expect(await f.store.read(changeSchema, changeId)).toMatchObject({ activeRevisionId: result.revision.id })
		expect(await f.store.readHistory(receiptSchema)).toContainEqual(result.receipt)
		expect(await repositorySnapshot(f.store)).toEqual(beforeConflict)
	})
})
