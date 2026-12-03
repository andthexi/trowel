import { stat } from 'node:fs/promises'
import path from 'node:path'

import { describe, expect, test } from 'vitest'

import { allocateNextId, loadChanges, loadNode, writeNode } from './tree.ts'

async function fileExists(file: string) {
	return stat(file).then(
		(value) => value.isFile(),
		() => false,
	)
}

const { mkdtemp, rm } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')

describe('file storage tree', () => {
	test('writes and loads Change and Slice stores and bodies', async () => {
		const work = await mkdtemp(path.join(tmpdir(), 'trowel-file-tree-'))
		try {
			const changesDir = path.join(work, 'docs', 'changes')
			await writeNode(
				changesDir,
				{ type: 'change', id: 4 },
				{
					body: 'change body',
					store: {
						id: 4,
						title: 'Change',
						createdAt: '2026-05-11T00:00:00.000Z',
						closedAt: null,
						targetBranch: 'main',
						changeBranch: '4-change',
					},
				},
			)
			await writeNode(
				changesDir,
				{ type: 'slice', changeId: 4, id: 5 },
				{
					body: 'slice body',
					store: {
						id: 5,
						title: 'Slice',
						createdAt: '2026-05-11T00:00:00.000Z',
						closedAt: null,
						implementedAt: null,
						auditedAt: null,
						sliceBranch: null,
						readyForAgent: false,
						blockedBy: [],
					},
				},
			)
			expect(await fileExists(path.join(changesDir, '4', 'README.md'))).toBe(true)
			expect(await fileExists(path.join(changesDir, '4', 'store.json'))).toBe(true)
			expect(await fileExists(path.join(changesDir, '4', 'slices', '5', 'README.md'))).toBe(true)
			expect(await fileExists(path.join(changesDir, '4', 'slices', '5', 'store.json'))).toBe(true)

			const changes = await loadChanges(changesDir)
			expect(changes.length).toBe(1)
			expect(changes[0].store.id).toBe(4)

			const changeNode = await loadNode(changesDir, { type: 'change', id: 4 })
			expect(changeNode).toMatchObject({
				body: 'change body',
				store: {
					id: 4,
					title: 'Change',
					createdAt: '2026-05-11T00:00:00.000Z',
					closedAt: null,
					targetBranch: 'main',
					changeBranch: '4-change',
				},
			})

			const slices = changeNode.slices
			expect(slices.length).toBe(1)
			expect(slices[0].store.id).toBe(5)

			const sliceNode = await loadNode(changesDir, { type: 'slice', changeId: 4, id: 5 })
			expect(sliceNode).toMatchObject({
				body: 'slice body',
				store: {
					id: 5,
					title: 'Slice',
					createdAt: '2026-05-11T00:00:00.000Z',
					closedAt: null,
					implementedAt: null,
					auditedAt: null,
					sliceBranch: null,
					readyForAgent: false,
					blockedBy: [],
				},
			})

			expect(await allocateNextId(changesDir)).toBe(6)
		} finally {
			await rm(work, { recursive: true, force: true })
		}
	})
})
