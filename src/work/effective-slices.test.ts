import { afterEach, describe, expect, test } from 'vitest'

import { createEffectiveSliceReader } from './effective-slices.ts'
import type { Slice } from '../storages/types.ts'
import { admitWorkflowSlices, setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'

const fixtures: Awaited<ReturnType<typeof setupWorkflowStore>>[] = []
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})
async function storageFor(slice: Slice) {
	const fixture = await setupWorkflowStore()
	fixtures.push(fixture)
	await admitWorkflowSlices(fixture.store, '123', [slice])
	return fixture.storage
}

const { fakeClassifiedSlice } = await import('../test-utils/storage-fixtures.ts')
const { recordingGhOps } = await import('../test-utils/gh-ops-recorder.ts')

describe('createEffectiveSliceReader', () => {
	test('returns raw storage slices when pr is false', async () => {
		const slice = fakeClassifiedSlice({ id: '125', prState: null, needsRevision: false })
		const { gh, calls } = recordingGhOps({
			listOpenPrs: async () => [
				{
					number: 1,
					headRefName: 'change-123/slice-125-filter-only-count-terminal',
					isDraft: false,
					labels: [{ name: 'needs-revision' }],
				},
			],
		})
		const reader = createEffectiveSliceReader({ storage: await storageFor(slice), gh, pr: false })
		expect(await reader.findSlices('123')).toEqual([slice])
		expect(calls.find((c) => c[0] === 'listOpenPrs')).toBeUndefined()
	})

	test('enriches open PR state and needs-revision PR labels when pr is true', async () => {
		const slice = fakeClassifiedSlice({
			id: '125',
			title: 'Filter-only count terminal',
			sliceBranch: 'change-123/slice-125-filter-only-count-terminal',
			prState: null,
			needsRevision: false,
		})
		const { gh } = recordingGhOps({
			listOpenPrs: async () => [
				{
					number: 1,
					headRefName: 'change-123/slice-125-filter-only-count-terminal',
					isDraft: false,
					labels: [{ name: 'needs-revision' }],
				},
			],
		})
		const reader = createEffectiveSliceReader({ storage: await storageFor(slice), gh, pr: true })
		expect(await reader.findSlice('123', '125')).toMatchObject({
			id: '125',
			prState: 'ready',
			needsRevision: true,
			state: 'needs-revision',
		})
	})

	test('surfaces gh enrichment failures when pr is true', async () => {
		const slice = fakeClassifiedSlice({ id: '125' })
		const { gh } = recordingGhOps({
			listOpenPrs: async () => {
				throw new Error('gh unavailable')
			},
		})
		const reader = createEffectiveSliceReader({ storage: await storageFor(slice), gh, pr: true })
		await expect(reader.findSlices('123')).rejects.toThrow(/gh unavailable/)
	})
})
