import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, beforeEach, expect, test } from 'vitest'

import {
	changeSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	shippingRequestSchema,
	sliceSchema,
} from '../storages/models.ts'
import { WorkflowStore, type WorkflowStoreIdentity } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { admitWorkflowChange } from '../test-utils/workflow-store-fixture.ts'
import type { GhDeliveryOps } from '../utils/gh-ops.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { withPublicationFence } from './publication-fence.ts'
import { runWorkflow } from './runner.ts'
import { createWorkflowRuntime } from './runtime.ts'
import { cancelShippingRequest, readShippingRequest, requestShipping, transitionShippingWait } from './shipping.ts'

let store: WorkflowStore, fixture: Awaited<ReturnType<typeof createJsonFixture>>
const lifetime = new FixtureLifetime()

async function createJsonFixture() {
	const directory = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-shipping-json-'))
	const stores = new Set<WorkflowStore>()
	lifetime.cleanup(async () => {
		for (const owned of stores) await owned.close()
		await rm(directory, { recursive: true, force: true })
	})
	const identity: WorkflowStoreIdentity = {
		filePath: path.join(directory, '.trowel/workflow.json'),
		projectRoot: directory,
		projectId: directory,
	}
	const open = async (initialize = false) => {
		const opened = await WorkflowStore.open({ ...identity, ...(initialize ? { initialize: true } : {}) })
		stores.add(opened)
		return opened
	}
	await mkdir(path.dirname(identity.filePath))
	await writeFile(
		path.join(directory, '.trowel/config.json'),
		JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	)
	const repository = await open(true)
	await admitWorkflowChange(repository)
	return { root: directory, store: repository, open }
}

beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		fixture = await createJsonFixture()
		store = fixture.store
	})
})
afterEach(() => lifetime.drain())

async function fileBytes() {
	return readFile(store.identity.filePath)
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
	const bytes = await fileBytes(),
		marker = await store.readMarker(),
		history = await store.readHistory(receiptSchema)
	expect(await readShippingRequest({ store, changeId: '1', requestId: request.id })).toEqual(waited)
	expect(await fileBytes()).toEqual(bytes)
	expect(await store.readMarker()).toEqual(marker)
	expect(await store.list(shippingRequestSchema)).toEqual([waited])
	expect(await store.list(operationSchema)).toEqual([])
	expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'shipping-wait')).toEqual(
		history.filter((r) => r.kind === 'shipping-wait'),
	)
	expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'shipping-wait')).toHaveLength(1)
})

test('explicit Ship records exact scope and resumes same active request after reopen without new intent', async () => {
	const request = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
	expect(request.state).toBe('active')
	expect(request.scope).toMatchObject({
		blockerGraph: { '2': [] },
		contract: { change: { title: 'Ship', body: 'Approved contract' } },
	})
	await store.close()
	store = await fixture.open()
	const bytes = await fileBytes()
	expect(await requestShipping({ store, changeId: '1' })).toEqual(request)
	expect(await fileBytes()).toEqual(bytes)
	expect(await store.list(shippingRequestSchema)).toEqual([request])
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
	const bytes = await fileBytes(),
		marker = await store.readMarker(),
		row = await store.read(shippingRequestSchema, request.id),
		history = await store.readHistory(receiptSchema)
	expect(row?.state).toBe('cancelled')
	expect((await store.read(changeSchema, '1'))?.closedAt).toBeNull()
	expect(
		(await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId: cancelId })).state,
	).toBe('cancelled')
	expect(await fileBytes()).toEqual(bytes)
	expect(await store.readMarker()).toEqual(marker)
	expect(await store.read(shippingRequestSchema, request.id)).toEqual(row)
	expect((await store.list(operationSchema)).find((op) => op.id === linked.id)?.desiredControl).toBe('stopping')
	expect((await store.list(operationSchema)).find((op) => op.id === unrelated.id)?.desiredControl).toBe('running')
	expect((await store.readHistory(receiptSchema)).filter((r) => r.payload.controlId === cancelId)).toEqual(
		history.filter((r) => r.payload.controlId === cancelId),
	)
})

test('invalid explicit request id refuses before record or counter mutations', async () => {
	const bytes = await fileBytes(),
		marker = await store.readMarker(),
		requests = await store.list(shippingRequestSchema),
		requestReceipts = (await store.readHistory(receiptSchema)).filter((r) => r.kind === 'shipping-requested')
	await expect(requestShipping({ store, changeId: '1', requestId: 'NOT-A-UUID' })).rejects.toThrow(/Shipping request/)
	expect(await fileBytes()).toEqual(bytes)
	expect(await store.readMarker()).toEqual(marker)
	expect(await store.list(shippingRequestSchema)).toEqual(requests)
	expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'shipping-requested')).toEqual(
		requestReceipts,
	)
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
		(current) => ({ ...current, title: 'Unapproved title' }),
	)
	const bytes = await fileBytes(),
		marker = await store.readMarker(),
		requestRow = await store.read(shippingRequestSchema, request.id),
		history = await store.readHistory(receiptSchema)
	await expect(requestShipping({ store, changeId: '1' })).rejects.toThrow(/approved Revision/)
	expect(await fileBytes()).toEqual(bytes)
	expect(await store.readMarker()).toEqual(marker)
	expect(await store.read(shippingRequestSchema, request.id)).toEqual(requestRow)
	expect(await store.list(shippingRequestSchema)).toEqual([request])
	expect(await store.readHistory(receiptSchema)).toEqual(history)
})

for (const state of ['active', 'waiting', 'suspended', 'cancelling'] as const)
	test(`reopened ${state} Ship rejects competing explicit ID without a second intent`, () =>
		lifetime.run(async () => {
			const request = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
			if (state === 'waiting')
				await transitionShippingWait({
					store,
					changeId: '1',
					requestId: request.id,
					reasons: ['current checkpoint'],
				})
			if (state === 'suspended')
				await store.appendReceiptAndTransition(
					shippingRequestSchema,
					request.id,
					request,
					{
						id: randomUUID(),
						changeId: '1',
						operationId: null,
						kind: 'fixture-shipping-suspended',
						sourceId: null,
						baseId: null,
						payload: { requestId: request.id },
						createdAt: new Date().toISOString(),
					},
					(r) => ({ ...r, state: 'suspended' as const }),
				)
			if (state === 'cancelling') {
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
					updatedAt: new Date().toISOString(),
				}
				await store.admitOperation(op, {
					id: randomUUID(),
					changeId: '1',
					operationId: op.id,
					kind: 'operation-admitted',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: op.updatedAt,
				})
				await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: '1',
					operationId: op.id,
					kind: 'provider-merge-planned',
					sourceId: null,
					baseId: null,
					payload: { shippingRequestId: request.id },
					createdAt: op.updatedAt,
				})
				expect(
					(
						await cancelShippingRequest({
							store,
							changeId: '1',
							requestId: request.id,
							controlId: randomUUID(),
						})
					).state,
				).toBe('cancelling')
			}
			await store.close()
			store = await fixture.open()
			const prior = (await store.read(shippingRequestSchema, request.id))!,
				bytes = await fileBytes(),
				competingId = randomUUID()
			expect(prior.state).toBe(state)
			await expect(requestShipping({ store, changeId: '1', requestId: competingId })).rejects.toThrow(
				'A pending shipping intent already exists',
			)
			expect(await store.read(shippingRequestSchema, competingId)).toBeNull()
			expect(await store.list(shippingRequestSchema)).toEqual([prior])
			expect(
				(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'shipping-requested'),
			).toHaveLength(1)
			expect(await fileBytes()).toEqual(bytes)
			if (state === 'cancelling')
				await expect(requestShipping({ store, changeId: '1', requestId: request.id })).rejects.toThrow(
					'reconciliation',
				)
			else expect(await requestShipping({ store, changeId: '1', requestId: request.id })).toEqual(prior)
			expect(await fileBytes()).toEqual(bytes)
		}))

test('terminal cancelled Ship permits one fresh explicit ID but never restarts terminal ID', () =>
	lifetime.run(async () => {
		const request = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
		await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId: randomUUID() })
		await store.close()
		store = await fixture.open()
		const bytes = await fileBytes()
		await expect(requestShipping({ store, changeId: '1', requestId: request.id })).rejects.toThrow(
			'Terminal shipping intent cannot be restarted',
		)
		expect(await fileBytes()).toEqual(bytes)
		const fresh = await requestShipping({ store, changeId: '1', requestId: randomUUID() })
		expect(fresh.id).not.toBe(request.id)
		expect(fresh.state).toBe('active')
		expect((await store.list(shippingRequestSchema)).filter((r) => r.state === 'active')).toEqual([fresh])
		expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'shipping-requested')).toHaveLength(2)
	}))
for (const kind of ['integration-publication-planned', 'workflow-source-publication-planned', 'pr-create-planned'])
	for (const lost of [false, true])
		test(`separate Repo cancellation during admitted ${kind} effect ${lost ? 'retains uncertainty' : 'observes exact completion'} without a second dispatch`, async (context) => {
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
			const controls = await WorkflowStore.open({ ...store.identity })
			lifetime.cleanup(() => controls.close())
			let effects = 0,
				release!: () => void,
				entered!: () => void,
				controlSettled = false
			const active = new Promise<void>((resolve) => {
					entered = resolve
				}),
				barrier = new Promise<void>((resolve) => {
					release = resolve
				})
			context.signal.addEventListener('abort', () => release(), { once: true })
			const effect = lifetime.retain(
				withPublicationFence({
					store,
					operation: op,
					plan,
					planId: plan.id,
					shippingRequestId: request.id,
					effect: async () => {
						effects++
						entered()
						await barrier
						if (lost) throw new Error('Effect response lost')
						await store.insertImmutable(receiptSchema, {
							...plan,
							id: randomUUID(),
							kind: 'integration-published',
							payload: { requestId: plan.id },
						})
						return { outcome: 'completed' as const, value: true }
					},
				}),
			)
			// Install rejection observer before releasing an intentionally lost response.
			const observed = effect.then(
				() => null,
				(error: unknown) => error,
			)
			await active
			const controlId = randomUUID(),
				cancellation = lifetime.retain(
					cancelShippingRequest({ store: controls, changeId: '1', requestId: request.id, controlId }).finally(
						() => {
							controlSettled = true
						},
					),
				)
			const pendingCancellation = await cancellation
			expect(controlSettled).toBe(true)
			expect(pendingCancellation.state).toBe('cancelling')
			expect((await controls.read(operationSchema, op.id))!.desiredControl).toBe('stopping')
			expect((await controls.read(shippingRequestSchema, request.id))!.state).toBe('cancelling')
			await expect(
				withPublicationFence({
					store: controls,
					operation: op,
					plan,
					planId: plan.id,
					shippingRequestId: request.id,
					effect: async () => {
						effects++
						return { outcome: 'completed' as const, value: true }
					},
				}),
			).rejects.toThrow(/already admitted/)
			release()
			const error = await observed,
				cancelled = await cancelShippingRequest({
					store: controls,
					changeId: '1',
					requestId: request.id,
					controlId,
				})
			expect(error === null).toBe(!lost)
			expect(effects).toBe(1)
			expect(cancelled.state).toBe(lost ? 'cancelling' : 'cancelled')
			const history = await controls.readHistory(receiptSchema)
			expect(
				history.filter((r) => r.kind === (lost ? 'publication-effect-uncertain' : 'integration-published')),
			).toHaveLength(1)
			if (lost) {
				expect(
					(await cancelShippingRequest({ store: controls, changeId: '1', requestId: request.id, controlId }))
						.state,
				).toBe('cancelling')
				await expect(requestShipping({ store: controls, changeId: '1' })).rejects.toThrow('reconciliation')
			}
		})

test.each(['integration-publication-planned', 'provider-merge-planned'] as const)(
	'cancel admitted %s preserves exact JSON bytes after refusal and cancellation replay',
	async (kind) => {
		const request = await requestShipping({ store, changeId: '1' }),
			now = new Date().toISOString(),
			operation = {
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
		await store.admitOperation(operation, {
			id: randomUUID(),
			changeId: '1',
			operationId: operation.id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		})
		const plan = {
			id: randomUUID(),
			changeId: '1',
			operationId: operation.id,
			kind,
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		}
		await store.insertImmutable(receiptSchema, plan)
		const controlId = randomUUID()
		expect((await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId })).state).toBe(
			'cancelling',
		)
		let effects = 0
		await expect(
			withPublicationFence({
				store,
				operation,
				plan,
				planId: plan.id,
				shippingRequestId: request.id,
				effect: async () => {
					effects++
					return { outcome: 'completed', value: true }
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
		const bytes = await fileBytes(),
			marker = await store.readMarker(),
			history = await store.readHistory(receiptSchema)
		expect((await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId })).state).toBe(
			'cancelled',
		)
		expect(await fileBytes()).toEqual(bytes)
		expect(await store.readMarker()).toEqual(marker)
		expect(await store.readHistory(receiptSchema)).toEqual(history)
		expect((await store.read(changeSchema, '1'))?.closedAt).toBeNull()
	},
)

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
			(current) => ({ ...current, closedAt: now }),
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
		const bytes = await fileBytes(),
			marker = await store.readMarker(),
			requests = await store.list(shippingRequestSchema),
			beforeReceipts = await store.readHistory(receiptSchema),
			reads = { pr: 0, feedback: 0 },
			provider: GhDeliveryOps = {
				readPr: async () => {
					reads.pr++
					throw new Error('Terminal PR fetched')
				},
				readFeedback: async () => {
					reads.feedback++
					throw new Error('Terminal feedback fetched')
				},
				createDraftPr: async () => {
					throw new Error('Unexpected draft creation')
				},
				setPrDraft: async () => {
					throw new Error('Unexpected PR update')
				},
				readRules: async () => {
					throw new Error('Unexpected rules read')
				},
				readChecks: async () => {
					throw new Error('Unexpected checks read')
				},
				mergeExactPr: async () => {
					throw new Error('Unexpected PR merge')
				},
				postReply: async () => {
					throw new Error('Unexpected feedback post')
				},
				readReply: async () => {
					throw new Error('Unexpected reply read')
				},
			},
			runtime = createWorkflowRuntime(store, () => {}, { provider })
		await runWorkflow(runtime, { mode: 'work', changeId: '1' })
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
		expect((await readChangeLifecycle(store, '1')).state).toBe(terminal)
		expect(reads).toEqual({ pr: 0, feedback: 0 })
		expect(await fileBytes()).toEqual(bytes)
		expect(await store.readMarker()).toEqual(marker)
		expect(await store.list(shippingRequestSchema)).toEqual(requests)
		expect(await store.list(operationSchema)).toEqual([])
		expect(await store.readHistory(receiptSchema)).toEqual(beforeReceipts)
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
		const bytes = await fileBytes(),
			marker = await store.readMarker(),
			operation = await store.read(operationSchema, op.id),
			history = await store.readHistory(receiptSchema)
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
		expect(await fileBytes()).toEqual(bytes)
		expect(await store.readMarker()).toEqual(marker)
		expect(await store.read(operationSchema, op.id)).toEqual(operation)
		expect(await store.readHistory(receiptSchema)).toEqual(history)
	})
