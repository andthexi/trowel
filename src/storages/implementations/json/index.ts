import { mkdir, stat } from 'node:fs/promises'
import path from 'node:path'

import { Repo, Schema } from 'equipped/orm'
import { JsonAdapter } from 'equipped/orm/adapters/json'
import { v } from 'valleyed'

import { resolveStoragePath } from '../../../config'
import type { Config } from '../../../config/schema.ts'
import { WorkflowStore } from '../../workflow-store.ts'

export type JsonStorageConfig = Extract<Config['storage'], { type: 'json' }>

export function workflowStorePath(config: JsonStorageConfig, projectRoot: string): string {
	return resolveStoragePath({ storage: config } as Config, projectRoot)
}

export async function createWorkflowStore(config: JsonStorageConfig, projectRoot: string, projectId: string, initialize = false): Promise<WorkflowStore> {
	const filePath = workflowStorePath(config, projectRoot)
	if (initialize) await mkdir(path.dirname(filePath), { recursive: true })
	else await stat(path.dirname(filePath))
	return WorkflowStore.open({ filePath, projectRoot, projectId, initialize })
}

const runtimeProbeSchema = Schema.from('s2QualificationProbe')
	.pk('id', v.string(), () => 'generated')
	.field('version', v.number())
	.field('payload', v.string())
	.build()

function makeQualificationRepo(adapter: JsonAdapter) {
	return Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const { mkdtemp, mkdir, readdir, rm, stat } = await import('node:fs/promises')
	const os = await import('node:os')

	type Fixture = { root: string; storePath: string }
	async function fixture(): Promise<Fixture> {
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-storage-json-'))
		const storePath = path.join(root, 'nested', 'workflow.json')
		await mkdir(path.dirname(storePath), { recursive: true })
		return { root, storePath }
	}

	describe('Equipped JSON adapter capability', () => {
		test('public 5.3.8 imports initialize, session rollback, native lock and reopened readback', async () => {
			const { root, storePath } = await fixture()
			const adapter = JsonAdapter.create({ filePath: storePath })
			const repo = makeQualificationRepo(adapter)
			try {
				await adapter.connect()
				const first = await repo.on(runtimeProbeSchema).one().create({ id: 'probe', version: 1, payload: 'before' })
				expect(first).toMatchObject({ id: 'probe', payload: 'before' })
				await expect(repo.session(async () => {
					await repo.on(runtimeProbeSchema).one().id('probe').update({ payload: 'rolled-back' })
					throw new Error('rollback sentinel')
				})).rejects.toThrow('rollback sentinel')
				expect(await repo.on(runtimeProbeSchema).one().id('probe').find()).toMatchObject({ payload: 'before' })
				await repo.lock('trowelRunner', 'exclusive', async () => {
					expect(await repo.on(runtimeProbeSchema).one().id('probe').find()).toMatchObject({ version: 1 })
				})
			} finally {
				await adapter.disconnect()
			}

			const reopened = JsonAdapter.create({ filePath: storePath })
			const reopenedRepo = makeQualificationRepo(reopened)
			try {
				await reopened.connect()
				expect(await reopenedRepo.on(runtimeProbeSchema).one().id('probe').find()).toMatchObject({ payload: 'before' })
			} finally {
				await reopened.disconnect()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('same-store independent adapters serialize cooperating concurrent updates and preserve both', async () => {
			const { root, storePath } = await fixture()
			const left = JsonAdapter.create({ filePath: storePath })
			const right = JsonAdapter.create({ filePath: storePath })
			const leftRepo = makeQualificationRepo(left)
			const rightRepo = makeQualificationRepo(right)
			try {
				await Promise.all([left.connect(), right.connect()])
				await leftRepo.on(runtimeProbeSchema).one().create({ id: 'probe', version: 1, payload: 'seed' })
				await Promise.all([
					leftRepo.session(async () => {
						const row = await leftRepo.on(runtimeProbeSchema).one().id('probe').required().find()
						await leftRepo.on(runtimeProbeSchema).one().id('probe').update({ payload: `${row.payload}:left` })
					}),
					rightRepo.session(async () => {
						const row = await rightRepo.on(runtimeProbeSchema).one().id('probe').required().find()
						await rightRepo.on(runtimeProbeSchema).one().id('probe').update({ payload: `${row.payload}:right` })
					}),
				])
				const readback = await leftRepo.on(runtimeProbeSchema).one().id('probe').required().find()
				expect(readback.payload).toContain(':left')
				expect(readback.payload).toContain(':right')
			} finally {
				await Promise.all([left.disconnect(), right.disconnect()])
				await rm(root, { recursive: true, force: true })
			}
		})

		test('store initialization creates the configured JSON file, not a directory store', async () => {
			const { root, storePath } = await fixture()
			const store = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'p1', initialize: true })
			try {
				expect((await store.readMarker()).id).toBe('singleton')
				expect((await stat(storePath)).isFile()).toBe(true)
				expect((await readdir(root)).sort()).toEqual(['nested'])
			} finally {
				await store.close()
				await rm(root, { recursive: true, force: true })
			}
		})
	})

	describe('workflow storage binding', () => {
		test('resolves relative path from project root and preserves absolute paths', () => {
			expect(workflowStorePath({ type: 'json', path: '.trowel/workflow.json' }, '/project')).toBe('/project/.trowel/workflow.json')
			expect(workflowStorePath({ type: 'json', path: '/external/store.data' }, '/project')).toBe('/external/store.data')
		})
	})
}
