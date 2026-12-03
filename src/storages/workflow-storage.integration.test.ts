import { randomUUID } from 'node:crypto'

import { describe, test, expect } from 'vitest'

import { workflowStorage } from './workflow-storage.ts'

describe('workflow caller projection', () => {
	test('public caller projection uses the actual Repo, reopens records, and refuses approved contract edits', async () => {
		const { mkdtemp, readFile, rm } = await import('node:fs/promises')
		const path = await import('node:path')
		const { getStorage } = await import('./registry.ts')
		const { revisionSchema } = await import('./models.ts')
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? '/home/hermes/.hermes/cache/scratch', 'trowel-caller-store-'))
		const config = { type: 'json' as const, path: 'state.json' }
		const facade = workflowStorage(config, root, { currentBranch: async () => 'develop' })
		try {
			expect(await facade.listChanges()).toEqual([])
			await expect(readFile(path.join(root, 'state.json'))).rejects.toMatchObject({ code: 'ENOENT' })
			const change = await facade.createChange({ title: 'One', body: 'contract' })
			await facade.updateChangeMetadata(change.id, { targetBranch: 'develop', changeBranch: 'change-1-one' })
			const slice = await facade.createSlice(change.id, { title: 'Slice', body: 'body' })
			await facade.setSliceBlockers(change.id, slice.id, [])
			await facade.setSliceReadyForAgent(change.id, slice.id, true)
			expect(await facade.findChange(change.id)).toMatchObject({ id: '1', targetBranch: 'develop', changeBranch: 'change-1-one' })
			expect(await facade.findSlices(change.id)).toMatchObject([{ id: '2', readyForAgent: true }])
			const before = await readFile(path.join(root, 'state.json'))
			await facade.listChanges()
			await facade.findChange(change.id)
			await facade.findSlices(change.id)
			expect(await readFile(path.join(root, 'state.json'))).toEqual(before)
			const store = await getStorage(config, root, root)
			try {
				const revisionId = randomUUID()
				await store.insertImmutable(revisionSchema, {
					id: revisionId,
					changeId: '3',
					revision: '1',
					parentRevisionId: null,
					contract: {},
					blockerGraph: {},
					approvedAt: new Date().toISOString(),
					approvedBy: 'human',
				})
				await store.admitChange(
					{
						id: '3',
						title: 'Approved',
						body: '',
						targetBranch: 'develop',
						changeBranch: 'approved',
						createdAt: new Date().toISOString(),
						closedAt: null,
						activeRevisionId: revisionId,
						materialization: {},
					},
					{
						id: randomUUID(),
						changeId: '3',
						operationId: null,
						kind: 'change-created',
						sourceId: null,
						baseId: null,
						payload: {},
						createdAt: new Date().toISOString(),
					},
				)
			} finally {
				await store.close()
			}
			const approvedBefore = await readFile(path.join(root, 'state.json'))
			await expect(facade.createSlice('3', { title: 'Unapproved', body: '' })).rejects.toThrow(/human-approved revision/)
			expect(await readFile(path.join(root, 'state.json'))).toEqual(approvedBefore)
		} finally {
			await rm(root, { recursive: true, force: true })
		}
	})
})
