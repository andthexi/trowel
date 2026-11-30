import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, expect, test, vi } from 'vitest'

import { parseConfigJson } from '../config/index.ts'
import { changeSchema } from '../storages/models.ts'
import { getStorage } from '../storages/registry.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'

const mocks = vi.hoisted(() => ({ load: vi.fn() }))
vi.mock('./runtime', async (importOriginal) => ({
	...await importOriginal<typeof import('./runtime')>(), loadCommandBase: mocks.load,
}))
afterEach(() => vi.restoreAllMocks())

test.each(['.trowel/state.json', 'custom-state.json'])('command uses selected Equipped JSON path %s without a harness runtime', async (storagePath) => {
	const f = await setupTestRepoWithBare({ prefix: 'trowel-create-runtime-' })
	try {
		await mkdir(path.join(f.work, '.trowel'), { recursive: true })
		const config = parseConfigJson(JSON.stringify({ storage: { type: 'json', path: storagePath }, harness: { type: 'claude' } }), 'Create fixture config')
		await writeFile(path.join(f.work, '.trowel/config.json'), JSON.stringify(config))
		mocks.load.mockResolvedValue({ config, projectRoot: f.work, git: createRepoGit(f.work), gh: {} })
		vi.spyOn(process.stdout, 'write').mockReturnValue(true)
		const { changeCreate } = await import('./change-create.ts')
		await changeCreate('{"outcome":"create-change","change":{"title":"entry","body":"body"},"slices":[]}')
		expect(mocks.load).toHaveBeenCalledWith('change create')
		const store = await getStorage(config.storage, f.work, f.work)
		try { expect(await store.read(changeSchema, '1')).toMatchObject({ title: 'entry', activeRevisionId: expect.any(String) }) }
		finally { await store.close() }
		expect(await readFile(path.resolve(f.work, storagePath), 'utf8')).toContain('creation-completed')
	} finally { await f.cleanup() }
})
