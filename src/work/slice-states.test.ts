import { afterEach, describe, expect, test } from 'vitest'

import { admitWorkflowSlices, setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'
import { classifySlicesForChange } from './slice-states.ts'

const fixtures: Awaited<ReturnType<typeof setupWorkflowStore>>[] = []
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})

const { recordingGhOps } = await import('../test-utils/gh-ops-recorder.ts')
const { fakeClassifiedSlice } = await import('../test-utils/storage-fixtures.ts')

describe('classifySlicesForChange', () => {
	async function storageWithSlice() {
		const fixture = await setupWorkflowStore()
		fixtures.push(fixture)
		await admitWorkflowSlices(fixture.store, '123', [
			fakeClassifiedSlice({
				id: '124',
				title: 'Read Query Shape',
				sliceBranch: 'change-123/slice-124-read-query-shape',
				prState: null,
			}),
		])
		return fixture.storage
	}

	test('pr:false classifies raw storage slices without gh enrichment', async () => {
		const { gh, calls } = recordingGhOps()
		const out = await classifySlicesForChange({ storage: await storageWithSlice(), gh, changeId: '123', pr: false })
		expect(out[0]!.state).toBe('open')
		expect(calls).toEqual([])
	})

	test('pr:true classifies a slice with an open non-draft PR as awaiting-review', async () => {
		const { gh } = recordingGhOps({
			listOpenPrs: async () => [
				{ number: 130, headRefName: 'change-123/slice-124-read-query-shape', isDraft: false },
			],
		})
		const out = await classifySlicesForChange({ storage: await storageWithSlice(), gh, changeId: '123', pr: true })
		expect(out[0]!.state).toBe('awaiting-review')
	})

	test('pr:true surfaces gh enrichment errors', async () => {
		const { gh } = recordingGhOps({
			listOpenPrs: async () => {
				throw new Error('gh unavailable')
			},
		})
		await expect(
			classifySlicesForChange({ storage: await storageWithSlice(), gh, changeId: '123', pr: true }),
		).rejects.toThrow(/gh unavailable/)
	})
})
