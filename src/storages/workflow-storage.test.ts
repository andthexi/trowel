import { readFile } from 'node:fs/promises'

import { expect, test } from 'vitest'

import { admitWorkflowChange, setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'
import { changeSchema, receiptSchema, sliceSchema } from './models.ts'

test('caller Storage uses the same native-memory repository for admission, projection and updates', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const change = await fixture.storage.createChange({ title: 'Caller', body: 'contract' })
		await fixture.storage.updateChangeMetadata(change.id, { changeBranch: 'change-1-caller' })
		const slice = await fixture.storage.createSlice(change.id, { title: 'Slice', body: 'body' })
		await fixture.storage.setSliceReadyForAgent(change.id, slice.id, true)
		expect(await fixture.store.read(changeSchema, change.id)).toMatchObject({
			title: 'Caller',
			changeBranch: 'change-1-caller',
		})
		expect(await fixture.storage.findSlices(change.id)).toMatchObject([{ id: '2', readyForAgent: true }])
		const history = await fixture.store.readHistory(receiptSchema)
		expect(await fixture.storage.findChange(change.id)).toMatchObject({
			id: change.id,
			title: 'Caller',
			targetBranch: 'main',
		})
		expect(await fixture.store.readHistory(receiptSchema)).toEqual(history)
	} finally {
		await fixture.cleanup()
	}
})

test('unapproved readiness and blocker facade mutations persist exact replacement state and receipts', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const change = await fixture.storage.createChange({ title: 'Caller', body: 'contract' })
		const first = await fixture.storage.createSlice(change.id, { title: 'First', body: 'one' })
		const second = await fixture.storage.createSlice(change.id, { title: 'Second', body: 'two' })
		await fixture.storage.setSliceBlockers(change.id, first.id, [second.id])
		await fixture.storage.setSliceReadyForAgent(change.id, first.id, false)
		await fixture.storage.setSliceReadyForAgent(change.id, first.id, false)
		let rows = await fixture.store.list(sliceSchema)
		expect(rows.map(({ id, readyForAgent, blockedBy }) => ({ id, readyForAgent, blockedBy }))).toEqual([
			{ id: first.id, readyForAgent: false, blockedBy: [second.id] },
			{ id: second.id, readyForAgent: false, blockedBy: [] },
		])
		await fixture.storage.setSliceBlockers(change.id, first.id, [])
		rows = await fixture.store.list(sliceSchema)
		expect(rows.find((row) => row.id === first.id)?.blockedBy).toEqual([])
		const history = await fixture.store.readHistory(receiptSchema)
		expect(
			history.filter((row) => row.kind === 'slice-readiness-recorded' && row.changeId === change.id),
		).toHaveLength(2)
		expect(
			history.filter((row) => row.kind === 'slice-blockers-recorded' && row.changeId === change.id),
		).toHaveLength(2)
		await expect(fixture.storage.setSliceReadyForAgent(change.id, '99', false)).rejects.toThrow(
			/Slice '99' not found in Change/,
		)
	} finally {
		await fixture.cleanup()
	}
})

test('approved JSON facade refuses retained readiness and blocker setters without changing bytes', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const { change, slice } = await admitWorkflowChange(fixture.store)
		const before = await readFile(fixture.store.identity.filePath)
		await expect(fixture.storage.setSliceReadyForAgent(change.id, slice.id, false)).rejects.toThrow(
			/human-approved revision/,
		)
		await expect(fixture.storage.setSliceBlockers(change.id, slice.id, [])).rejects.toThrow(
			/human-approved revision/,
		)
		expect(await readFile(fixture.store.identity.filePath)).toEqual(before)
	} finally {
		await fixture.cleanup()
	}
})

test('caller close records terminal history while preserving Change identity', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const change = await fixture.storage.createChange({ title: 'Caller', body: 'contract' })
		await fixture.storage.updateChangeMetadata(change.id, { changeBranch: 'change-1-caller' })
		await fixture.storage.finalizeChange(change.id)
		const closed = await fixture.store.read(changeSchema, change.id)
		const history = await fixture.store.readHistory(receiptSchema)
		expect(closed).toMatchObject({ id: change.id, title: 'Caller' })
		expect(closed?.closedAt).toBeTruthy()
		expect(history.filter((row) => row.changeId === change.id && row.kind === 'change-finalized')).toHaveLength(1)
		expect(await fixture.storage.findChange(change.id)).toMatchObject({ id: change.id, title: 'Caller' })
	} finally {
		await fixture.cleanup()
	}
})
