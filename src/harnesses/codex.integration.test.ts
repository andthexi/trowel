import { readFile, stat, writeFile, rm, mkdtemp } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

import { expect, test } from 'vitest'

import { codexHarness } from './codex.ts'

test('never changes an existing project AGENTS.md when held', async () => {
	const cwd = await mkdtemp(path.join(os.tmpdir(), 'trowel-codex-hold-'))
	const agentsPath = path.join(cwd, 'AGENTS.md')
	try {
		await writeFile(agentsPath, 'manual', 'utf8')
		await expect(codexHarness.spawnInteractive({ model: null, systemPrompt: 'system', cwd })).rejects.toThrow(
			/interactive launch held/,
		)
		expect(await readFile(agentsPath, 'utf8')).toBe('manual')
	} finally {
		await rm(cwd, { recursive: true, force: true })
	}
})

test('preserves an initially absent project AGENTS.md when held', async () => {
	const cwd = await mkdtemp(path.join(os.tmpdir(), 'trowel-codex-absent-'))
	const agentsPath = path.join(cwd, 'AGENTS.md')
	try {
		await expect(codexHarness.spawnInteractive({ model: null, systemPrompt: 'system', cwd })).rejects.toThrow(
			/interactive launch held/,
		)
		await expect(stat(agentsPath)).rejects.toMatchObject({ code: 'ENOENT' })
	} finally {
		await rm(cwd, { recursive: true, force: true })
	}
})
