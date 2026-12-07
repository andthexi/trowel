import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'

import { expect, test } from 'vitest'

import { admitWorkflowChange, setupWorkflowStore, workflowReceipt } from '../test-utils/workflow-store-fixture.ts'
import { requestShipping, readShippingRequest, transitionShippingWait } from '../work/shipping.ts'
import { changeSchema, receiptSchema, shippingRequestSchema } from './models.ts'

test('memory repository admission and receipt transition roll back together', async () => {
	const fixture = await setupWorkflowStore()
	const { store } = fixture
	try {
		const { change } = await admitWorkflowChange(store)
		const receipt = workflowReceipt(change.id, 'contract-title-changed')
		await expect(
			store.withSession(async () => {
				await store.appendReceiptAndTransition(changeSchema, change.id, change, receipt, (current) => ({
					...current,
					title: 'Uncommitted title',
				}))
				throw new Error('abort transaction')
			}),
		).rejects.toThrow('abort transaction')
		expect(await store.read(changeSchema, change.id)).toEqual(change)
		expect(await store.read(receiptSchema, receipt.id)).toBeNull()
		await store.appendReceiptAndTransition(changeSchema, change.id, change, receipt, (current) => ({
			...current,
			title: 'Committed title',
		}))
		expect(await store.read(changeSchema, change.id)).toEqual({ ...change, title: 'Committed title' })
		expect(await store.read(receiptSchema, receipt.id)).toEqual(receipt)
	} finally {
		await fixture.cleanup()
	}
})

test('native-memory repository admits exact Ship scope and replays without persistence or new intent', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const { change, snapshot } = await admitWorkflowChange(fixture.store)
		const request = await requestShipping({ store: fixture.store, changeId: change.id, requestId: randomUUID() })
		expect(request).toMatchObject({
			changeId: change.id,
			revisionId: change.activeRevisionId,
			scope: snapshot,
			state: 'active',
		})
		const history = await fixture.store.readHistory(receiptSchema)
		expect(await requestShipping({ store: fixture.store, changeId: change.id, requestId: request.id })).toEqual(
			request,
		)
		expect(await fixture.store.readHistory(receiptSchema)).toEqual(history)
		const waited = await transitionShippingWait({
			store: fixture.store,
			changeId: change.id,
			requestId: request.id,
			reasons: ['native approval pending'],
		})
		expect(await readShippingRequest({ store: fixture.store, changeId: change.id, requestId: request.id })).toEqual(
			waited,
		)
		expect(waited.state).toBe('waiting')
		expect(await fixture.store.list(shippingRequestSchema)).toEqual([waited])
		expect(await readFile(fixture.store.identity.filePath, 'utf8')).toBe('')
	} finally {
		await fixture.cleanup()
	}
})

test('native-memory admission rejects malformed rows without a partial projection or receipt', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const { change } = await admitWorkflowChange(fixture.store)
		const history = await fixture.store.readHistory(receiptSchema)
		await expect(
			fixture.store.admitChange(
				{ ...change, id: '3', title: 7 } as never,
				workflowReceipt('3', 'invalid-change'),
			),
		).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await fixture.store.read(changeSchema, '3')).toBeNull()
		expect(await fixture.store.readHistory(receiptSchema)).toEqual(history)
	} finally {
		await fixture.cleanup()
	}
})

test('independent native-memory repositories never share rows or allocation counters', async () => {
	const left = await setupWorkflowStore()
	let right: Awaited<ReturnType<typeof setupWorkflowStore>> | undefined
	try {
		right = await setupWorkflowStore()
		const { change } = await admitWorkflowChange(left.store)
		expect(await right.store.read(changeSchema, change.id)).toBeNull()
		expect(await right.store.readHistory(receiptSchema)).toEqual([])
		expect(await right.store.allocateEntityId()).toBe('1')
		expect(await left.store.allocateEntityId()).toBe('3')
	} finally {
		await right?.cleanup()
		await left.cleanup()
	}
})

test('receipt-kind reads preserve order, detached values and current transaction visibility', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const { change } = await admitWorkflowChange(fixture.store)
		const first = workflowReceipt(change.id, 'selected'),
			other = workflowReceipt(change.id, 'other'),
			last = workflowReceipt(change.id, 'selected')
		await fixture.store.insertImmutable(receiptSchema, first)
		await fixture.store.insertImmutable(receiptSchema, other)
		await fixture.store.withSession(async () => {
			await fixture.store.insertImmutable(receiptSchema, last)
			const selected = await fixture.store.readReceiptKinds(['selected'])
			expect(selected).toEqual([first, last])
			selected[0]!.payload.modified = true
			expect(await fixture.store.readReceiptKinds(['selected'])).toEqual([first, last])
		})
		expect(await fixture.store.readReceiptKinds([])).toEqual([])
		expect(await fixture.store.readReceiptKinds(['selected', 'other'])).toEqual([first, other, last])
	} finally {
		await fixture.cleanup()
	}
})

test('native-memory sessions refuse escaped authority and closing refuses later reads', async () => {
	const fixture = await setupWorkflowStore()
	try {
		let release!: () => void
		const released = new Promise<void>((resolve) => {
			release = resolve
		})
		let escaped!: Promise<unknown>
		await fixture.store.withSession(async () => {
			escaped = released.then(() => fixture.store.readMarker()).catch((error: unknown) => error)
		})
		release()
		expect(await escaped).toMatchObject({ code: 'stale-transition' })
		await fixture.store.close()
		await expect(fixture.store.readMarker()).rejects.toMatchObject({ code: 'closed' })
	} finally {
		await fixture.cleanup()
	}
})
