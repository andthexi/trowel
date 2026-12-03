import { expect, test } from 'vitest'

import { changeSchema, receiptSchema } from './models.ts'
import { setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'

test('caller Storage uses the same native-memory repository for admission, projection and updates', async () => {
	const fixture = await setupWorkflowStore()
	try {
		const change = await fixture.storage.createChange({ title: 'Caller', body: 'contract' })
		await fixture.storage.updateChangeMetadata(change.id, { changeBranch: 'change-1-caller' })
		const slice = await fixture.storage.createSlice(change.id, { title: 'Slice', body: 'body' })
		await fixture.storage.setSliceReadyForAgent(change.id, slice.id, true)
		expect(await fixture.store.read(changeSchema, change.id)).toMatchObject({ title: 'Caller', changeBranch: 'change-1-caller' })
		expect(await fixture.storage.findSlices(change.id)).toMatchObject([{ id: '2', readyForAgent: true }])
		const history = await fixture.store.readHistory(receiptSchema)
		expect(await fixture.storage.findChange(change.id)).toMatchObject({ id: change.id, title: 'Caller', targetBranch: 'main' })
		expect(await fixture.store.readHistory(receiptSchema)).toEqual(history)
	} finally {
		await fixture.cleanup()
	}
})
