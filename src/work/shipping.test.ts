import { randomUUID } from 'node:crypto'

import { afterEach, beforeEach, expect, test } from 'vitest'

import {
	changeSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	shippingRequestSchema,
	sliceSchema,
	storageSchemas,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { admitWorkflowChange, setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'
import { withPublicationFence } from './publication-fence.ts'
import { runWorkflow } from './runner.ts'
import { createWorkflowRuntime } from './runtime.ts'
import { cancelShippingRequest, requestShipping, transitionShippingWait, readShippingRequest } from './shipping.ts'

let store: WorkflowStore
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		const fixture = await setupWorkflowStore()
		lifetime.cleanup(fixture.cleanup)
		store = fixture.store
		await admitWorkflowChange(store)
	})
})
afterEach(() => lifetime.drain())

async function repositorySnapshot() {
	return store.withSession(() => Promise.all(storageSchemas.map((schema) => store.list(schema))))
}

test('wait persists intent, current request read is read-only, no hidden next runner or completion', async () => {
	const request = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
	const waited = await transitionShippingWait({
		store,
		requestId: request.id,
		changeId: '1',
		reasons: ['native approval pending'],
	})
	expect(waited.state).toBe('waiting')
	const bytes = await repositorySnapshot()
	expect((await readShippingRequest({ store, changeId: '1', requestId: request.id }))?.state).toBe('waiting')
	expect(await repositorySnapshot()).toEqual(bytes)
	expect(await store.list(operationSchema)).toEqual([])
	expect((await store.readHistory(receiptSchema)).some((r) => r.kind === 'shipping-wait')).toBe(true)
})

test('cancel uses ordinary Repo control access, stops only request-bound operations, and never abandons a Change', async () => {
	const request = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
	const now = new Date().toISOString()
	const makeOperation = (linked: boolean) => ({
		id: randomUUID(),
		changeId: '1',
		revisionId: request.revisionId,
		kind: 'sliceImplement',
		sliceIds: ['2'],
		expectedVersion: '1',
		sourceRef: 'refs/heads/change-1/slice-2-slice',
		destinationRef: 'refs/heads/change-1-ship',
		expectedSource: null,
		expectedBase: null,
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: linked ? { shippingRequestId: request.id } : {},
		updatedAt: now,
	})
	const linked = makeOperation(true),
		unrelated = makeOperation(false)
	for (const op of [linked, unrelated])
		await store.admitOperation(op, {
			id: randomUUID(),
			changeId: '1',
			operationId: op.id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		})
	const cancelId = randomUUID()
	await store.withRunnerLock(async () => {
		const cancelled = await cancelShippingRequest({
			store,
			changeId: '1',
			requestId: request.id,
			controlId: cancelId,
		})
		expect(cancelled.state).toBe('cancelled')
	})
	expect((await store.read(operationSchema, linked.id))?.desiredControl).toBe('stopping')
	expect((await store.read(operationSchema, unrelated.id))?.desiredControl).toBe('running')
	const bytes = await repositorySnapshot()
	expect(
		(await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId: cancelId })).state,
	).toBe('cancelled')
	expect(await repositorySnapshot()).toEqual(bytes)
})

test('invalid explicit request id refuses before record or counter mutations', async () => {
	const bytes = await repositorySnapshot()
	await expect(requestShipping({ store, changeId: '1', requestId: 'NOT-A-UUID' })).rejects.toThrow(/Shipping request/)
	expect(await repositorySnapshot()).toEqual(bytes)
})

test('mutable Slice drift cannot become implicit shipping scope or a new approved contract', async () => {
	const request = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
	const slice = (await store.read(sliceSchema, '2'))!
	await store.appendReceiptAndTransition(
		sliceSchema,
		slice.id,
		slice,
		{
			id: randomUUID(),
			changeId: '1',
			operationId: null,
			kind: 'fixture-source-drift',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: new Date().toISOString(),
		},
		(s) => ({ ...s, title: 'Unapproved title' }),
	)
	const bytes = await repositorySnapshot()
	await expect(requestShipping({ store, changeId: '1' })).rejects.toThrow(/approved Revision/)
	expect(await repositorySnapshot()).toEqual(bytes)
	expect(await store.read(shippingRequestSchema, request.id)).toEqual(request)
})

for (const terminal of ['done', 'aborted'] as const)
	test(`terminal ${terminal} Change with stale open PR never fetches provider or writes feedback`, async () => {
		const change = (await store.read(changeSchema, '1'))!,
			now = new Date().toISOString()
		await store.appendReceiptAndTransition(
			changeSchema,
			change.id,
			change,
			{
				id: randomUUID(),
				changeId: '1',
				operationId: null,
				kind: terminal === 'done' ? 'change-accepted' : 'change-abandoned',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: now,
			},
			(c) => ({ ...c, closedAt: now }),
		)
		await store.insertProjection(pullRequestSchema, {
			id: randomUUID(),
			changeId: '1',
			sliceId: '2',
			providerRepo: 'fixture/project',
			number: '11',
			sourceBranch: 'source',
			destinationBranch: 'main',
			observedHead: '1111111111111111111111111111111111111111',
			observedBase: '2222222222222222222222222222222222222222',
			state: 'open',
			draft: true,
			updatedAt: now,
		})
		const bytes = await repositorySnapshot(),
			runtime = createWorkflowRuntime(store, () => {}, {
				provider: {
					readPr: async () => {
						throw new Error('Terminal PR fetched')
					},
					readFeedback: async () => {
						throw new Error('Terminal feedback fetched')
					},
				} as never,
			})
		await runWorkflow(
			{
				...runtime,
				step: async () => {
					throw new Error('Terminal Change dispatched')
				},
			},
			{ mode: 'work', changeId: '1' },
		)
		expect(
			(
				await runtime.step(
					{
						kind: 'feedback',
						changeId: '1',
						sliceIds: ['2'],
						operationId: (await store.list(pullRequestSchema))[0]!.id,
					},
					{ shippingRequest: null, stopped: () => false },
				)
			).progress,
		).toBe(false)
		expect(await repositorySnapshot()).toEqual(bytes)
	})

for (const kind of ['integration-publication-planned', 'provider-merge-planned'])
	test(`cancel admitted ${kind} prevents the final effect and retains unsettled state until refusal readback`, async () => {
		const request = await requestShipping({ store, changeId: '1' }),
			now = new Date().toISOString()
		const op = {
			id: randomUUID(),
			changeId: '1',
			revisionId: request.revisionId,
			kind: 'changeMerge',
			sliceIds: [],
			expectedVersion: '1',
			sourceRef: 'refs/heads/source',
			destinationRef: 'refs/heads/main',
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'running' as const,
			status: 'pending',
			attemptCount: '0',
			metadata: { shippingRequestId: request.id },
			updatedAt: now,
		}
		await store.admitOperation(op, {
			id: randomUUID(),
			changeId: '1',
			operationId: op.id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		})
		const plan = {
			id: randomUUID(),
			changeId: '1',
			operationId: op.id,
			kind,
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		}
		await store.insertImmutable(receiptSchema, plan)
		const controlId = randomUUID(),
			cancellation = await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId })
		expect(cancellation.state).toBe('cancelling')
		let effects = 0
		await expect(
			withPublicationFence({
				store,
				operation: op,
				plan,
				planId: plan.id,
				shippingRequestId: request.id,
				effect: async () => {
					effects++
					return { outcome: 'completed' as const, value: true }
				},
			}),
		).rejects.toThrow(/cancelled|stopped/)
		expect(effects).toBe(0)
		expect(
			(await store.readHistory(receiptSchema)).filter(
				(r) => r.kind === 'publication-effect-refused' && r.payload.planId === plan.id,
			),
		).toHaveLength(1)
		expect((await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId })).state).toBe(
			'cancelled',
		)
	})

for (const field of ['kind', 'sliceIds'] as const)
	test(`operation transition cannot change immutable ${field}`, async () => {
		const request = await requestShipping({ store, changeId: '1' }),
			now = new Date().toISOString()
		const op = {
			id: randomUUID(),
			changeId: '1',
			revisionId: request.revisionId,
			kind: 'sliceMerge',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'running' as const,
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: now,
		}
		await store.admitOperation(op, {
			id: randomUUID(),
			changeId: '1',
			operationId: op.id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		})
		const bytes = await repositorySnapshot()
		await expect(
			store.appendReceiptAndTransition(
				operationSchema,
				op.id,
				op,
				{
					id: randomUUID(),
					changeId: '1',
					operationId: op.id,
					kind: 'fixture-scope-mutation',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: now,
				},
				(current) => ({ ...current, ...(field === 'kind' ? { kind: 'changeMerge' } : { sliceIds: [] }) }),
			),
		).rejects.toThrow('immutable')
		expect(await repositorySnapshot()).toEqual(bytes)
	})
