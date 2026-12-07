import { afterEach, expect, test } from 'vitest'

import { setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'
import type { FailureEpisodeRecord } from './models.ts'
import {
	candidateSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	failureEpisodeSchema,
	grantSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	storageSchemas,
} from './models.ts'
import type { WorkflowStore } from './workflow-store.ts'

const fixtures: Awaited<ReturnType<typeof setupWorkflowStore>>[] = []
const timestamp = '2026-11-24T00:00:00.000Z'
async function storeFixture() {
	const fixture = await setupWorkflowStore()
	fixtures.push(fixture)
	return fixture
}
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})

async function repositorySnapshot(store: WorkflowStore) {
	return JSON.stringify(
		await store.withSession(() => Promise.all(storageSchemas.map((schema) => store.list(schema)))),
	)
}

const changeRecord = (id: string, overrides: Record<string, unknown> = {}) => ({
	id,
	title: `Change ${id}`,
	body: 'change contract',
	targetBranch: 'main',
	changeBranch: null,
	createdAt: timestamp,
	closedAt: null,
	activeRevisionId: null,
	materialization: {},
	...overrides,
})
const sliceRecord = (id: string, overrides: Record<string, unknown> = {}) => ({
	id,
	changeId: '1',
	title: `Slice ${id}`,
	body: 'slice contract',
	blockedBy: [],
	readyForAgent: true,
	sliceBranch: null,
	createdAt: timestamp,
	closedAt: null,
	implementedAt: null,
	auditedAt: null,
	materialization: {},
	...overrides,
})

test('one session allocates Change/Slice and separate Lane counters monotonically', async () => {
	const { store } = await storeFixture()
	expect(await store.allocateEntityId()).toBe('1')
	expect(await store.allocateEntityId()).toBe('2')
	expect(await store.allocateLaneId()).toBe('1')
	expect((await store.readMarker()).nextEntityId).toBe('3')
	expect((await store.readMarker()).nextLaneId).toBe('2')
})

test('insert-only APIs reject backend PK replacement and preserve original value', async () => {
	const { store } = await storeFixture()
	await store.admitChange(changeRecord('1'), {
		id: '10000000-0000-4000-8000-000000000088',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await expect(
		store.admitChange(changeRecord('1', { title: 'replacement' }), {
			id: '10000000-0000-4000-8000-000000000089',
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		}),
	).rejects.toMatchObject({ code: 'record-conflict' })
	expect(await store.read(changeSchema, '1')).toMatchObject({ title: 'Change 1' })
})

test('immutable revision, receipt and decision records cannot be rewritten via exposed APIs', async () => {
	const { store } = await storeFixture()
	const revision = {
		id: '10000000-0000-4000-8000-000000000001',
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: { title: 'v1' },
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	}
	const receipt = {
		id: '10000000-0000-4000-8000-000000000002',
		changeId: '1',
		operationId: null,
		kind: 'candidate-admitted',
		sourceId: 'sha1',
		baseId: null,
		payload: { candidateId: 'candidate-1' },
		createdAt: timestamp,
	}
	const decision = {
		id: '10000000-0000-4000-8000-000000000003',
		changeId: '1',
		kind: 'revision',
		checkpointId: '10000000-0000-4000-8000-000000000004',
		digest: 'digest-1',
		disposition: 'approved',
		decidedBy: 'human',
		createdAt: timestamp,
	}
	await store.insertImmutable(revisionSchema, revision)
	await store.insertImmutable(receiptSchema, receipt)
	await store.insertImmutable(decisionSchema, decision)
	for (const [schema, _recordId, replacement] of [
		[revisionSchema, revision.id, { ...revision, contract: { title: 'rewritten' } }],
		[receiptSchema, receipt.id, { ...receipt, payload: { changed: true } }],
		[decisionSchema, decision.id, { ...decision, disposition: 'rejected' }],
	] as const) {
		await expect(store.insertImmutable(schema as never, replacement as never)).rejects.toMatchObject({
			code: 'record-conflict',
		})
	}
	expect(await store.read(revisionSchema, revision.id)).toEqual(revision)
	expect(await store.read(receiptSchema, receipt.id)).toEqual(receipt)
	expect(await store.read(decisionSchema, decision.id)).toEqual(decision)
})

test('transition rejects primary-key changes and accepts zero-valued budgets', async () => {
	const { store } = await storeFixture()
	const budgetRevisionId = '10000000-0000-4000-8000-000000000006'
	const budgetOperationId = '10000000-0000-4000-8000-000000000009'
	await store.admitChange(changeRecord('1', { activeRevisionId: budgetRevisionId }), {
		id: '10000000-0000-4000-8000-000000000093',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: budgetRevisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	await store.admitOperation(
		{
			id: budgetOperationId,
			changeId: '1',
			revisionId: budgetRevisionId,
			kind: 'fixture',
			sliceIds: [],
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
		},
		{
			id: '10000000-0000-4000-8000-000000000004',
			changeId: '1',
			operationId: budgetOperationId,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.insertInitialSlice(sliceRecord('2'))
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'2',
			{ readyForAgent: true },
			{
				id: '10000000-0000-4000-8000-000000000086',
				changeId: '1',
				operationId: null,
				kind: 'slice-identity-probe',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, id: '3', readyForAgent: false }),
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true })
	await store.admitFailureEpisode(
		{
			id: '10000000-0000-4000-8000-000000000008',
			changeId: '1',
			operationId: budgetOperationId,
			kind: 'recovery',
			used: '0',
			limit: '0',
			open: true,
			createdAt: timestamp,
			closedAt: null,
		},
		{
			id: '10000000-0000-4000-8000-000000000099',
			changeId: '1',
			operationId: budgetOperationId,
			kind: 'episode-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	expect(await store.read(failureEpisodeSchema, '10000000-0000-4000-8000-000000000008')).toMatchObject({
		used: '0',
		limit: '0',
	})
})

test('opaque history IDs are schema-validated before write and generated defaults are unique UUIDs', async () => {
	const { store } = await storeFixture()
	const operation = {
		id: 'operation',
		changeId: '1',
		revisionId: '10000000-0000-4000-8000-000000000021',
		kind: 'implement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: null,
		destinationRef: null,
		expectedSource: null,
		expectedBase: null,
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: timestamp,
	}
	await expect(
		store.admitOperation(operation as never, {
			id: '10000000-0000-4000-8000-000000000087',
			changeId: '1',
			operationId: operation.id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		}),
	).rejects.toMatchObject({ code: 'invalid-record' })
	const generated = operationSchema.pkField.onCreate?.()
	expect(generated).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
	await store.insertImmutable(grantSchema, {
		id: '10000000-0000-4000-8000-000000000022',
		changeId: '1',
		operationId: '10000000-0000-4000-8000-000000000021',
		episodeId: '10000000-0000-4000-8000-000000000023',
		kind: 'retry',
		count: '0',
		grantedBy: 'human',
		createdAt: timestamp,
	})
	expect(await store.read(grantSchema, '10000000-0000-4000-8000-000000000022')).toMatchObject({ count: '0' })
})

test('resource transitions and execution links retain exact operation ownership', async () => {
	const { root, store } = await storeFixture()
	const revisionId = '10000000-0000-4000-8000-000000000120'
	const firstOperationId = '10000000-0000-4000-8000-000000000121'
	const secondOperationId = '10000000-0000-4000-8000-000000000122'
	const firstExecutionId = '10000000-0000-4000-8000-000000000123'
	const secondExecutionId = '10000000-0000-4000-8000-000000000124'
	await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), {
		id: '10000000-0000-4000-8000-000000000125',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	for (const operationId of [firstOperationId, secondOperationId]) {
		await store.admitOperation(
			{
				id: operationId,
				changeId: '1',
				revisionId,
				kind: 'fixture',
				sliceIds: [],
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
			},
			{
				id:
					operationId === firstOperationId
						? '10000000-0000-4000-8000-000000000126'
						: '10000000-0000-4000-8000-000000000127',
				changeId: '1',
				operationId,
				kind: 'operation-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		)
	}
	for (const [executionId, operationId] of [
		[firstExecutionId, firstOperationId],
		[secondExecutionId, secondOperationId],
	]) {
		await store.insertImmutable(executionSchema, {
			id: executionId,
			changeId: '1',
			operationId,
			revisionId,
			attempt: '1',
			harness: {},
			instructions: 'fixture',
			contextSnapshot: {},
			startedAt: timestamp,
			stoppedAt: null,
			outcome: null,
			metadata: {},
		})
	}
	const resourceId = '10000000-0000-4000-8000-000000000128'
	await store.admitResource(
		{
			id: resourceId,
			changeId: '1',
			operationId: firstOperationId,
			executionId: firstExecutionId,
			kind: 'worktree',
			path: root,
			branch: 'topic',
			ownerInvocationId: null,
			state: 'reserved',
			inventory: [],
			metadata: {},
			updatedAt: timestamp,
		},
		{
			id: '10000000-0000-4000-8000-000000000129',
			changeId: '1',
			operationId: firstOperationId,
			kind: 'resource-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.appendReceiptAndTransition(
		resourceSchema,
		resourceId,
		{ state: 'reserved' },
		{
			id: '10000000-0000-4000-8000-000000000130',
			changeId: '1',
			operationId: firstOperationId,
			kind: 'resource-held',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
		(current) => ({ ...current, state: 'held' as const }),
	)
	expect(await store.read(resourceSchema, resourceId)).toMatchObject({ state: 'held', operationId: firstOperationId })
	for (const [receiptId, operationId] of [
		['10000000-0000-4000-8000-000000000131', null],
		['10000000-0000-4000-8000-000000000132', secondOperationId],
	] as const) {
		await expect(
			store.appendReceiptAndTransition(
				resourceSchema,
				resourceId,
				{ state: 'held' },
				{
					id: receiptId,
					changeId: '1',
					operationId,
					kind: 'resource-reassigned',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: timestamp,
				},
				(current) => ({ ...current, state: 'active' as const }),
			),
		).rejects.toMatchObject({ code: 'identity-change' })
		expect(await store.read(receiptSchema, receiptId)).toBeNull()
	}
	await expect(
		store.appendReceiptAndTransition(
			resourceSchema,
			resourceId,
			{ state: 'held' },
			{
				id: '10000000-0000-4000-8000-000000000135',
				changeId: '1',
				operationId: null,
				kind: 'resource-unbound',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, state: 'active' as const }),
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000135')).toBeNull()
	const mismatchedResourceId = '10000000-0000-4000-8000-000000000133'
	await expect(
		store.admitResource(
			{
				id: mismatchedResourceId,
				changeId: '1',
				operationId: firstOperationId,
				executionId: secondExecutionId,
				kind: 'worktree',
				path: root,
				branch: 'topic',
				ownerInvocationId: null,
				state: 'reserved',
				inventory: [],
				metadata: {},
				updatedAt: timestamp,
			},
			{
				id: '10000000-0000-4000-8000-000000000134',
				changeId: '1',
				operationId: firstOperationId,
				kind: 'resource-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(resourceSchema, mismatchedResourceId)).toBeNull()
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000134')).toBeNull()
})

test('failure grant and attempt receipts atomically update budget before an effect is permitted', async () => {
	const { store } = await storeFixture()
	const episode = {
		id: '10000000-0000-4000-8000-000000000031',
		changeId: '1',
		operationId: '10000000-0000-4000-8000-000000000032',
		kind: 'recovery' as const,
		used: '0',
		limit: '0',
		open: true,
		createdAt: timestamp,
		closedAt: null,
	}
	const revisionId = '10000000-0000-4000-8000-000000000030'
	await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), {
		id: '10000000-0000-4000-8000-000000000106',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	await store.admitOperation(
		{
			id: episode.operationId,
			changeId: '1',
			revisionId,
			kind: 'fixture',
			sliceIds: [],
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
		},
		{
			id: '10000000-0000-4000-8000-000000000107',
			changeId: '1',
			operationId: episode.operationId,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.admitFailureEpisode(episode, {
		id: '10000000-0000-4000-8000-000000000100',
		changeId: episode.changeId,
		operationId: episode.operationId,
		kind: 'episode-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.recordFailureGrant(
		{
			id: '10000000-0000-4000-8000-000000000033',
			changeId: '1',
			operationId: episode.operationId,
			episodeId: episode.id,
			kind: 'retry',
			count: '1',
			grantedBy: 'human',
			createdAt: timestamp,
		},
		'0',
	)
	expect(await store.read(failureEpisodeSchema, episode.id)).toMatchObject({ used: '0', limit: '1' })
	await store.admitFailureAttempt(episode.id, '0', {
		id: '10000000-0000-4000-8000-000000000034',
		changeId: '1',
		operationId: episode.operationId,
		kind: 'attempt-consumed',
		sourceId: null,
		baseId: null,
		payload: { ordinal: 1 },
		createdAt: timestamp,
	})
	expect(await store.read(failureEpisodeSchema, episode.id)).toMatchObject({ used: '1', limit: '1' })
	await expect(
		store.admitFailureAttempt(episode.id, '1', {
			id: '10000000-0000-4000-8000-000000000035',
			changeId: '1',
			operationId: episode.operationId,
			kind: 'attempt-consumed',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		}),
	).rejects.toMatchObject({ code: 'stale-transition' })
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000035')).toBeNull()
})

test('failure episodes only change counters through grant, consumption and close paths', async () => {
	const { store } = await storeFixture()
	const revisionId = '10000000-0000-4000-8000-000000000140'
	const operationId = '10000000-0000-4000-8000-000000000141'
	const episodeId = '10000000-0000-4000-8000-000000000142'
	await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), {
		id: '10000000-0000-4000-8000-000000000143',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	await store.admitOperation(
		{
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'fixture',
			sliceIds: [],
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
		},
		{
			id: '10000000-0000-4000-8000-000000000144',
			changeId: '1',
			operationId,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.admitFailureEpisode(
		{
			id: episodeId,
			changeId: '1',
			operationId,
			kind: 'recovery',
			used: '0',
			limit: '0',
			open: true,
			createdAt: timestamp,
			closedAt: null,
		},
		{
			id: '10000000-0000-4000-8000-000000000145',
			changeId: '1',
			operationId,
			kind: 'episode-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	const changed = (current: FailureEpisodeRecord) => ({
		...current,
		changeId: '2',
		operationId: '10000000-0000-4000-8000-000000000147',
	})
	await expect(
		store.appendReceiptAndTransition(
			failureEpisodeSchema,
			episodeId,
			{ used: '0', limit: '0', open: true },
			{
				id: '10000000-0000-4000-8000-000000000146',
				changeId: '1',
				operationId,
				kind: 'episode-tamper',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			changed as never,
		),
	).rejects.toMatchObject({ code: 'immutable-record' })
	await expect(
		store.appendReceiptAndTransition(
			failureEpisodeSchema,
			episodeId,
			{ used: '0', limit: '0', open: true },
			{
				id: '10000000-0000-4000-8000-000000000148',
				changeId: '1',
				operationId,
				kind: 'episode-topup',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, limit: '1' }),
		),
	).rejects.toMatchObject({ code: 'immutable-record' })
	await expect(
		store.appendReceiptAndTransition(
			failureEpisodeSchema,
			episodeId,
			{ used: '0', limit: '0', open: true },
			{
				id: '10000000-0000-4000-8000-000000000149',
				changeId: '1',
				operationId,
				kind: 'episode-refund',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, used: '0', open: false, closedAt: timestamp }),
		),
	).rejects.toMatchObject({ code: 'immutable-record' })
	expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({
		changeId: '1',
		operationId,
		used: '0',
		limit: '0',
		open: true,
	})
	for (const id of [
		'10000000-0000-4000-8000-000000000146',
		'10000000-0000-4000-8000-000000000148',
		'10000000-0000-4000-8000-000000000149',
	])
		expect(await store.read(receiptSchema, id)).toBeNull()
	await store.recordFailureGrant(
		{
			id: '10000000-0000-4000-8000-000000000150',
			changeId: '1',
			operationId,
			episodeId,
			kind: 'recovery',
			count: '1',
			grantedBy: 'human',
			createdAt: timestamp,
		},
		'0',
	)
	await expect(
		store.appendReceiptAndTransition(
			failureEpisodeSchema,
			episodeId,
			{ used: '0', limit: '1', open: true },
			{
				id: '10000000-0000-4000-8000-000000000155',
				changeId: '1',
				operationId,
				kind: 'episode-topup',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, limit: '2' }),
		),
	).rejects.toMatchObject({ code: 'immutable-record' })
	expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ used: '0', limit: '1', open: true })
	await store.admitFailureAttempt(episodeId, '0', {
		id: '10000000-0000-4000-8000-000000000151',
		changeId: '1',
		operationId,
		kind: 'attempt-consumed',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.closeFailureEpisode(episodeId, '1', timestamp, {
		id: '10000000-0000-4000-8000-000000000152',
		changeId: '1',
		operationId,
		kind: 'episode-closed',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({
		used: '1',
		limit: '1',
		open: false,
		closedAt: timestamp,
	})
	await expect(
		store.appendReceiptAndTransition(
			failureEpisodeSchema,
			episodeId,
			{ used: '1', limit: '1', open: false, closedAt: timestamp },
			{
				id: '10000000-0000-4000-8000-000000000153',
				changeId: '1',
				operationId,
				kind: 'episode-reopened',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, open: true, closedAt: null }),
		),
	).rejects.toMatchObject({ code: 'immutable-record' })
	await expect(
		store.recordFailureGrant(
			{
				id: '10000000-0000-4000-8000-000000000154',
				changeId: '1',
				operationId,
				episodeId,
				kind: 'recovery',
				count: '1',
				grantedBy: 'human',
				createdAt: timestamp,
			},
			'1',
		),
	).rejects.toMatchObject({ code: 'stale-transition' })
	expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ used: '1', limit: '1', open: false })
})

test('expected transition observations reject unknown and malformed fields before lookup', async () => {
	const { store } = await storeFixture()
	await store.admitChange(changeRecord('1'), {
		id: '10000000-0000-4000-8000-000000000160',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertInitialSlice(sliceRecord('2'))
	const before = await store.readHistory(receiptSchema)
	const invalidExpected = [
		[{ invented: undefined }, '10000000-0000-4000-8000-000000000161'],
		[{ invented: 'value' }, '10000000-0000-4000-8000-000000000162'],
		[{ title: 42 }, '10000000-0000-4000-8000-000000000163'],
		[{ title: undefined }, '10000000-0000-4000-8000-000000000164'],
	] as const
	for (const [expected, receiptId] of invalidExpected) {
		await expect(
			store.appendReceiptAndTransition(
				sliceSchema,
				'2',
				expected as never,
				{
					id: receiptId,
					changeId: '1',
					operationId: null,
					kind: 'invalid-expected',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: timestamp,
				},
				(current) => ({ ...current, readyForAgent: false }),
			),
		).rejects.toMatchObject({ code: 'invalid-record' })
	}
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'0',
			{ title: 42 } as never,
			{
				id: '10000000-0000-4000-8000-000000000162',
				changeId: '1',
				operationId: null,
				kind: 'invalid-id',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => current,
		),
	).rejects.toMatchObject({ code: 'invalid-record' })
	expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true, title: 'Slice 2' })
	expect(await store.readHistory(receiptSchema)).toEqual(before)
	await store.appendReceiptAndTransition(
		sliceSchema,
		'2',
		{ title: 'Slice 2' },
		{
			id: '10000000-0000-4000-8000-000000000163',
			changeId: '1',
			operationId: null,
			kind: 'valid-expected',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
		(current) => ({ ...current, readyForAgent: false }),
	)
	expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: false })
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'2',
			{ id: '3', readyForAgent: true },
			{
				id: '10000000-0000-4000-8000-000000000164',
				changeId: '1',
				operationId: null,
				kind: 'mismatched-pk-observation',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, readyForAgent: true }),
		),
	).rejects.toMatchObject({ code: 'identity-change' })
})

test('stale expected observations reject and receipt-plus-projection transitions commit in one session', async () => {
	const { store } = await storeFixture()
	await store.admitChange(changeRecord('1'), {
		id: '10000000-0000-4000-8000-000000000094',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertInitialSlice(sliceRecord('2'))
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'2',
			{ readyForAgent: false },
			{
				id: '10000000-0000-4000-8000-000000000085',
				changeId: '1',
				operationId: null,
				kind: 'candidate-admitted',
				sourceId: 'sha1',
				baseId: null,
				payload: { candidateId: 'candidate-1' },
				createdAt: timestamp,
			},
			(current) => ({ ...current, readyForAgent: false }),
		),
	).rejects.toMatchObject({ code: 'stale-transition' })
	await store.appendReceiptAndTransition(
		sliceSchema,
		'2',
		{ readyForAgent: true },
		{
			id: '10000000-0000-4000-8000-000000000010',
			changeId: '1',
			operationId: null,
			kind: 'candidate-admitted',
			sourceId: 'sha1',
			baseId: null,
			payload: { candidateId: 'candidate-1' },
			createdAt: timestamp,
		},
		(current) => ({ ...current, readyForAgent: false }),
	)
	expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: false })
	expect(await store.readHistory(receiptSchema)).toHaveLength(2)
})

test('Operation transitions bind receipt IDs to the Operation row and reject mismatches atomically', async () => {
	const { store } = await storeFixture()
	const revisionId = '10000000-0000-4000-8000-000000000200'
	const operationId = '10000000-0000-4000-8000-000000000201'
	const otherOperationId = '10000000-0000-4000-8000-000000000202'
	await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), {
		id: '10000000-0000-4000-8000-000000000203',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	const operation = (id: string) => ({
		id,
		changeId: '1',
		revisionId,
		kind: 'control-binding',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: 'refs/heads/topic',
		destinationRef: 'refs/heads/main',
		expectedSource: 'source-sha',
		expectedBase: 'base-sha',
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: timestamp,
	})
	const operationReceipt = (id: string, receiptId: string) => ({
		id: receiptId,
		changeId: '1',
		operationId: id,
		kind: 'control',
		sourceId: 'source-sha',
		baseId: 'base-sha',
		payload: {},
		createdAt: timestamp,
	})
	await store.admitOperation(
		operation(operationId),
		operationReceipt(operationId, '10000000-0000-4000-8000-000000000204'),
	)
	await store.admitOperation(
		operation(otherOperationId),
		operationReceipt(otherOperationId, '10000000-0000-4000-8000-000000000205'),
	)

	const currentBeforePositive = await store.read(operationSchema, operationId)
	if (!currentBeforePositive) throw new Error('Operation fixture was not admitted')
	const receiptsBeforePositive = await store.readHistory(receiptSchema)
	const bytesBeforePositive = await repositorySnapshot(store)
	await store.appendReceiptAndTransition(
		operationSchema,
		operationId,
		{ desiredControl: currentBeforePositive.desiredControl },
		operationReceipt(operationId, '10000000-0000-4000-8000-000000000206'),
		(current) => ({ ...current, desiredControl: 'stopping' as const }),
	)
	expect(await store.read(operationSchema, operationId)).toMatchObject({ desiredControl: 'stopping' })
	expect(await store.readHistory(receiptSchema)).toHaveLength(receiptsBeforePositive.length + 1)
	expect(await repositorySnapshot(store)).not.toEqual(bytesBeforePositive)
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000206')).toMatchObject({ operationId })

	for (const [receiptId, receiptOperationId] of [
		['10000000-0000-4000-8000-000000000207', null],
		['10000000-0000-4000-8000-000000000208', otherOperationId],
	] as const) {
		const current = await store.read(operationSchema, operationId)
		if (!current) throw new Error('Operation fixture disappeared')
		const beforeBytes = await repositorySnapshot(store)
		const beforeOperation = await store.read(operationSchema, operationId)
		const beforeReceipts = await store.readHistory(receiptSchema)
		const transitionReceipt = {
			id: receiptId,
			changeId: '1',
			operationId: receiptOperationId,
			kind: 'control',
			sourceId: 'source-sha',
			baseId: 'base-sha',
			payload: {},
			createdAt: timestamp,
		}
		await expect(
			store.appendReceiptAndTransition(
				operationSchema,
				operationId,
				{ desiredControl: current.desiredControl },
				transitionReceipt,
				(row) => ({ ...row, desiredControl: 'stopped' as const }),
			),
		).rejects.toMatchObject({ code: 'identity-change' })
		expect(await repositorySnapshot(store)).toEqual(beforeBytes)
		expect(await store.read(operationSchema, operationId)).toEqual(beforeOperation)
		expect(await store.readHistory(receiptSchema)).toEqual(beforeReceipts)
		expect(await store.read(receiptSchema, receiptId)).toBeNull()
	}
})

test('operation source/base receipt mismatch is rejected without a projection or receipt write', async () => {
	const { store } = await storeFixture()
	const revisionId = '10000000-0000-4000-8000-000000000115'
	await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), {
		id: '10000000-0000-4000-8000-000000000116',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	const operationId = '10000000-0000-4000-8000-000000000117'
	const operation = {
		id: operationId,
		changeId: '1',
		revisionId,
		kind: 'fixture',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: 'source-ref',
		destinationRef: 'target-ref',
		expectedSource: 'source-sha',
		expectedBase: 'base-sha',
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: timestamp,
	}
	await expect(
		store.admitOperation(operation, {
			id: '10000000-0000-4000-8000-000000000118',
			changeId: '1',
			operationId,
			kind: 'operation-admitted',
			sourceId: 'wrong-source',
			baseId: 'base-sha',
			payload: {},
			createdAt: timestamp,
		}),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(operationSchema, operationId)).toBeNull()
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000118')).toBeNull()
})

test('output chunks remain immutable and limited to bounded text payloads', async () => {
	const { store } = await storeFixture()
	const chunk = {
		id: '10000000-0000-4000-8000-000000000012',
		changeId: '1',
		executionId: '10000000-0000-4000-8000-000000000013',
		stream: 'stdout' as const,
		sequence: '1',
		payload: 'hello',
		encodedBytes: 5,
		createdAt: timestamp,
	}
	await store.appendOutputChunk(chunk)
	await expect(
		store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000012', sequence: '1' }),
	).rejects.toMatchObject({
		code: 'record-conflict',
	})
	await expect(
		store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000017', sequence: '3' }),
	).rejects.toMatchObject({
		code: 'stale-transition',
	})
	expect(await store.readOutputChunks(chunk.executionId)).toEqual([chunk])
	await expect(
		store.appendOutputChunk({
			...chunk,
			id: '10000000-0000-4000-8000-000000000014',
			payload: 'x'.repeat(65_537),
			encodedBytes: 65_537,
		}),
	).rejects.toMatchObject({ code: 'invalid-record' })
	await expect(
		store.appendOutputChunk({
			...chunk,
			id: '10000000-0000-4000-8000-000000000015',
			payload: 42 as never,
			encodedBytes: 0,
		}),
	).rejects.toMatchObject({ code: 'invalid-record' })
	await expect(
		store.appendOutputChunk({
			...chunk,
			id: '10000000-0000-4000-8000-000000000016',
			payload: 'hello',
			encodedBytes: 1,
		}),
	).rejects.toMatchObject({ code: 'invalid-record' })
})

test('receipt-bound projection admission requires current expectations and matching change-operation identity', async () => {
	const { store } = await storeFixture()
	await store.admitChange(changeRecord('1'), {
		id: '10000000-0000-4000-8000-000000000080',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.admitSlice(sliceRecord('2'), {
		id: '10000000-0000-4000-8000-000000000079',
		changeId: '1',
		operationId: null,
		kind: 'slice-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'2',
			{},
			{
				id: '10000000-0000-4000-8000-000000000084',
				changeId: '1',
				operationId: null,
				kind: 'slice-updated',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, readyForAgent: false }),
		),
	).rejects.toMatchObject({ code: 'stale-transition' })
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'2',
			{ readyForAgent: true },
			{
				id: '10000000-0000-4000-8000-000000000071',
				changeId: '3',
				operationId: null,
				kind: 'slice-updated',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, readyForAgent: false }),
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	await expect(
		store.appendReceiptAndTransition(
			sliceSchema,
			'2',
			{ readyForAgent: true },
			{
				id: '10000000-0000-4000-8000-000000000081',
				changeId: '1',
				operationId: null,
				kind: 'slice-updated',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, changeId: '3', readyForAgent: false }),
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true, changeId: '1' })
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000071')).toBeNull()
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000081')).toBeNull()
})

test('Change branch metadata update binds an expected current value and exact receipt context', async () => {
	const { store } = await storeFixture()
	await store.admitChange(changeRecord('1', { changeBranch: null }), {
		id: '10000000-0000-4000-8000-000000000110',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await expect(
		store.updateChangeBranch(
			changeRecord('1', { changeBranch: 'topic' }),
			{ changeBranch: 'stale' },
			{
				id: '10000000-0000-4000-8000-000000000111',
				changeId: '1',
				operationId: null,
				kind: 'branch-updated',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		),
	).rejects.toMatchObject({ code: 'stale-transition' })
	await expect(
		store.updateChangeBranch(
			changeRecord('1', { changeBranch: 'different' }),
			{ changeBranch: 'stale' },
			{
				id: '10000000-0000-4000-8000-000000000112',
				changeId: '2',
				operationId: null,
				kind: 'branch-updated',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	await store.updateChangeBranch(
		changeRecord('1', { changeBranch: 'topic' }),
		{ changeBranch: null },
		{
			id: '10000000-0000-4000-8000-000000000113',
			changeId: '1',
			operationId: null,
			kind: 'branch-updated',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	expect(await store.read(changeSchema, '1')).toMatchObject({ changeBranch: 'topic', targetBranch: 'main' })
	await expect(
		store.appendReceiptAndTransition(
			changeSchema,
			'1',
			{ changeBranch: 'topic' },
			{
				id: '10000000-0000-4000-8000-000000000114',
				changeId: '1',
				operationId: null,
				kind: 'bad-target-change',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
			(current) => ({ ...current, targetBranch: 'other' }),
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000114')).toBeNull()
})

test('failure grants and consumption receipts cannot cross change-operation episode bindings', async () => {
	const { store } = await storeFixture()
	const episode = {
		id: '10000000-0000-4000-8000-000000000072',
		changeId: '1',
		operationId: '10000000-0000-4000-8000-000000000073',
		kind: 'recovery' as const,
		used: '0',
		limit: '0',
		open: true,
		createdAt: timestamp,
		closedAt: null,
	}
	await store.admitChange(changeRecord('1', { activeRevisionId: '10000000-0000-4000-8000-000000000071' }), {
		id: '10000000-0000-4000-8000-000000000108',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, {
		id: '10000000-0000-4000-8000-000000000071',
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	await store.admitOperation(
		{
			id: episode.operationId,
			changeId: '1',
			revisionId: '10000000-0000-4000-8000-000000000071',
			kind: 'fixture',
			sliceIds: [],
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
		},
		{
			id: '10000000-0000-4000-8000-000000000109',
			changeId: '1',
			operationId: episode.operationId,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.admitFailureEpisode(episode, {
		id: '10000000-0000-4000-8000-000000000101',
		changeId: episode.changeId,
		operationId: episode.operationId,
		kind: 'episode-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await expect(
		store.recordFailureGrant(
			{
				id: '10000000-0000-4000-8000-000000000074',
				changeId: '2',
				operationId: episode.operationId,
				episodeId: episode.id,
				kind: 'retry',
				count: '1',
				grantedBy: 'human',
				createdAt: timestamp,
			},
			'0',
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	await expect(
		store.recordFailureGrant(
			{
				id: '10000000-0000-4000-8000-000000000075',
				changeId: '1',
				operationId: '10000000-0000-4000-8000-000000000076',
				episodeId: episode.id,
				kind: 'retry',
				count: '1',
				grantedBy: 'human',
				createdAt: timestamp,
			},
			'0',
		),
	).rejects.toMatchObject({ code: 'identity-change' })
	await expect(
		store.admitFailureAttempt(episode.id, '0', {
			id: '10000000-0000-4000-8000-000000000077',
			changeId: '2',
			operationId: episode.operationId,
			kind: 'attempt-consumed',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		}),
	).rejects.toMatchObject({ code: 'identity-change' })
	expect(await store.read(failureEpisodeSchema, episode.id)).toMatchObject({ used: '0', limit: '0', open: true })
})

test('typed project/change/operation views compose admitted linked records without writes', async () => {
	const { root, store } = await storeFixture()
	const operationId = '10000000-0000-4000-8000-000000000061'
	const revisionId = '10000000-0000-4000-8000-000000000062'
	const executionId = '10000000-0000-4000-8000-000000000063'
	const candidateId = '10000000-0000-4000-8000-000000000064'
	const resourceId = '10000000-0000-4000-8000-000000000065'
	const receiptId = '10000000-0000-4000-8000-000000000066'
	await store.admitChange(changeRecord('1', { activeRevisionId: revisionId, materialization: { status: 'ready' } }), {
		id: '10000000-0000-4000-8000-000000000067',
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertInitialSlice(sliceRecord('2', { changeId: '1' }))
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: { title: 'Change 1' },
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'human',
	})
	await store.admitOperation(
		{
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'implement',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: 'refs/heads/topic',
			destinationRef: 'refs/heads/main',
			expectedSource: 'source',
			expectedBase: 'base',
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: timestamp,
		},
		{
			id: '10000000-0000-4000-8000-000000000069',
			changeId: '1',
			operationId,
			kind: 'operation-admitted',
			sourceId: 'source',
			baseId: 'base',
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.insertImmutable(executionSchema, {
		id: executionId,
		changeId: '1',
		operationId,
		revisionId,
		attempt: '1',
		harness: { type: 'codex' },
		instructions: 'snapshot',
		contextSnapshot: {},
		startedAt: timestamp,
		stoppedAt: null,
		outcome: null,
		metadata: {},
	})
	await store.admitResource(
		{
			id: resourceId,
			changeId: '1',
			operationId,
			executionId,
			kind: 'worktree',
			path: root,
			branch: 'topic',
			ownerInvocationId: null,
			state: 'active',
			inventory: ['src'],
			metadata: {},
			updatedAt: timestamp,
		},
		{
			id: '10000000-0000-4000-8000-000000000070',
			changeId: '1',
			operationId,
			kind: 'resource-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		},
	)
	await store.insertImmutable(candidateSchema, {
		id: candidateId,
		changeId: '1',
		operationId,
		revisionId,
		sourceSha: 'source',
		baseSha: 'base',
		treeSha: 'tree',
		assembledTreeSha: null,
		createdAt: timestamp,
		evidenceRefs: [],
	})
	await store.insertImmutable(receiptSchema, {
		id: receiptId,
		changeId: '1',
		operationId,
		kind: 'operation-admitted',
		sourceId: 'source',
		baseId: 'base',
		payload: { operationId },
		createdAt: timestamp,
	})
	const before = await repositorySnapshot(store)
	const project = await store.readProjectView()
	const change = await store.readChangeView('1')
	const operation = await store.readOperationView(operationId)
	expect(project.changes.map((record) => record.id)).toEqual(['1'])
	expect(change).toMatchObject({
		change: { id: '1', materialization: { status: 'ready' } },
		slices: [{ id: '2' }],
		activeRevision: { id: revisionId },
		operations: [{ id: operationId }],
	})
	expect(operation).toMatchObject({
		operation: { id: operationId, expectedSource: 'source', expectedBase: 'base' },
		resources: [{ id: resourceId }],
		candidates: [{ id: candidateId }],
		executions: [{ id: executionId }],
	})
	expect(operation?.receipts.map((receipt) => receipt.id).sort()).toEqual(
		['10000000-0000-4000-8000-000000000069', '10000000-0000-4000-8000-000000000070', receiptId].sort(),
	)
	expect(await store.readChangeView('999')).toBeNull()
	await expect(store.readChangeView('0')).rejects.toMatchObject({ code: 'invalid-record' })
	await expect(store.readOperationView('not-a-uuid')).rejects.toMatchObject({ code: 'invalid-record' })
	expect(await repositorySnapshot(store)).toBe(before)
})
