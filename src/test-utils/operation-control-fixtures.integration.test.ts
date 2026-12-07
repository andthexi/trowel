import { mkdtemp, readdir, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { expect, test, vi } from 'vitest'

import { WorkflowStore } from '../storages/workflow-store.ts'
import { createOperationControlFixture } from './operation-control-fixtures.ts'

test.each(['before-store', 'after-store'] as const)(
	'convenience fixture releases allocations when native setup fails %s',
	async (boundary) => {
		const directory = await mkdtemp(path.join(tmpdir(), 'trowel-fixture-failure-'))
		const previous = process.env.TMPDIR
		process.env.TMPDIR = directory
		let acquired: WorkflowStore | undefined
		const insert = WorkflowStore.prototype.insertInitialSlice
		const captureStore = (store: WorkflowStore) => {
			acquired = store
		}
		const spy =
			boundary === 'after-store'
				? vi.spyOn(WorkflowStore.prototype, 'insertInitialSlice').mockImplementation(async function (
						this: WorkflowStore,
						record,
					) {
						captureStore(this)
						await insert.call(this, record)
						throw new Error('native Slice admission response lost')
					})
				: undefined
		try {
			const options =
				boundary === 'before-store'
					? {
							get gate(): boolean {
								throw new Error('fixture options failed after allocation')
							},
						}
					: {}
			await expect(createOperationControlFixture(options)).rejects.toThrow(
				boundary === 'before-store' ? /options failed after allocation/ : /Slice admission response lost/,
			)
			if (acquired) {
				await expect(acquired.readMarker()).rejects.toMatchObject({ code: 'closed' })
				await expect(stat(acquired.identity.projectRoot)).rejects.toMatchObject({ code: 'ENOENT' })
				await expect(stat(path.dirname(acquired.identity.filePath))).rejects.toMatchObject({ code: 'ENOENT' })
			}
			expect(await readdir(directory)).toEqual([])
		} finally {
			spy?.mockRestore()
			if (previous === undefined) delete process.env.TMPDIR
			else process.env.TMPDIR = previous
			await acquired?.close()
			await rm(directory, { recursive: true, force: true })
		}
	},
)
