import { spawnSync } from 'node:child_process'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { expect, test } from 'vitest'

const cli = path.resolve(import.meta.dirname, '../main.ts')
const tsxLoader = import.meta.resolve('tsx')

test('invalid input is rejected before project config loading (integration)', async () => {
	const root = await mkdtemp(path.join(tmpdir(), 'trowel-create-validation-order-'))
	try {
		const projectRoot = path.join(root, 'project')
		const home = path.join(root, 'home')
		await mkdir(path.join(projectRoot, '.trowel'), { recursive: true })
		await mkdir(home)
		const configPath = path.join(projectRoot, '.trowel', 'config.json')
		const invalidConfig = '{invalid config bytes'
		await writeFile(configPath, invalidConfig)

		// Valid JSON, invalid creation schema. The parser unit suite covers this case.
		const raw = JSON.stringify({ outcome: 'create-change', slices: [] })
		const result = spawnSync(process.execPath, ['--import', tsxLoader, cli, 'change', 'create', raw], {
			cwd: projectRoot,
			env: { ...process.env, HOME: home },
			input: '',
			encoding: 'utf8',
			timeout: 15_000,
		})

		expect(result.status, result.stderr).toBe(1)
		expect(result.stderr).toMatch(/trowel change create: Invalid change create JSON/i)
		expect(result.stderr).not.toMatch(/Invalid config at/i)
		expect(await readFile(configPath, 'utf8')).toBe(invalidConfig)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})
