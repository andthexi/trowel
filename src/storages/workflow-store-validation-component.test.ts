import { randomUUID } from 'node:crypto'

import { expect, test } from 'vitest'

import { setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'
import { laneSchema, receiptSchema, storageSchemas } from './models.ts'
import type { WorkflowStore } from './workflow-store.ts'

async function fixture() {
	const f = await setupWorkflowStore()
	return {
		...f,
		lane: {
			id: '1',
			title: 'Lane',
			targetBranch: 'main',
			branch: 'lane-1',
			worktreePath: f.root,
			createdAt: '2026-11-24T00:00:00.000Z',
			closedAt: null,
			mergedAt: null,
			metadata: {},
		},
	}
}
function receipt() {
	return {
		id: randomUUID(),
		changeId: '1',
		operationId: null,
		kind: 'validation-test',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: '2026-11-24T00:00:00.000Z',
	}
}
async function snapshot(store: WorkflowStore) {
	return store.withSession(() => Promise.all(storageSchemas.map((schema) => store.list(schema))))
}

test('cached validators preserve immutable conflict, CAS and rollback boundaries', async () => {
	const f = await fixture()
	try {
		await f.store.insertLane(f.lane)
		const immutable = receipt()
		await f.store.insertImmutable(receiptSchema, immutable)
		const transition = receipt()
		await f.store.appendReceiptAndTransition(laneSchema, '1', { title: 'Lane' }, transition, (current) => ({
			...current,
			title: 'Updated',
		}))
		const bytes = await snapshot(f.store)
		await expect(f.store.insertImmutable(receiptSchema, immutable)).rejects.toMatchObject({
			code: 'record-conflict',
		})
		await expect(
			f.store.appendReceiptAndTransition(laneSchema, '1', { title: 'Lane' }, receipt(), (current) => ({
				...current,
				title: 'Stale',
			})),
		).rejects.toMatchObject({ code: 'stale-transition' })
		await expect(
			f.store.appendReceiptAndTransition(laneSchema, '1', { title: 'Updated' }, receipt(), (current) => ({
				...current,
				invented: true,
			})),
		).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await snapshot(f.store)).toEqual(bytes)
		await expect(f.store.read(receiptSchema, immutable.id)).resolves.toEqual(immutable)
		await expect(f.store.read(laneSchema, '1')).resolves.toEqual({ ...f.lane, title: 'Updated' })
		await expect(f.store.list(receiptSchema)).resolves.toEqual([immutable, transition])
	} finally {
		await f.cleanup()
	}
})
