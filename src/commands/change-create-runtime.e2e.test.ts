import { execFile } from 'node:child_process'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { promisify } from 'node:util'

import { expect, test } from 'vitest'

import { parseConfigJson } from '../config/index.ts'
import { changeSchema } from '../storages/models.ts'
import { getStorage } from '../storages/registry.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'

const run = promisify(execFile)

test.each(['.trowel/state.json', 'custom-state.json'])(
	'command uses selected Equipped JSON path %s without a harness runtime',
	async (storagePath) => {
		const f = await setupTestRepoWithBare({ prefix: 'trowel-create-runtime-' })
		try {
			await mkdir(path.join(f.work, '.trowel'), { recursive: true })
			const config = parseConfigJson(
				JSON.stringify({ storage: { type: 'json', path: storagePath }, harness: { type: 'claude' } }),
				'Create fixture config',
			)
			await writeFile(path.join(f.work, '.trowel/config.json'), JSON.stringify(config))
			const input = '{"outcome":"create-change","change":{"title":"entry","body":"body"},"slices":[]}'
			const entry = path.resolve('src/main.ts')
			const child = run(
				process.execPath,
				['--import', import.meta.resolve('tsx'), entry, 'change', 'create', input],
				{
					cwd: f.work,
					env: process.env,
				},
			)
			child.child.stdin?.end()
			await child
			const store = await getStorage(config.storage, f.work, f.work)
			try {
				expect(await store.read(changeSchema, '1')).toMatchObject({
					title: 'entry',
					activeRevisionId: expect.any(String),
				})
			} finally {
				await store.close()
			}
			expect(await readFile(path.resolve(f.work, storagePath), 'utf8')).toContain('creation-completed')
		} finally {
			await f.cleanup()
		}
	},
)
