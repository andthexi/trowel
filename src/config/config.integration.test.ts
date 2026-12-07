import { readFile } from 'node:fs/promises'
import path from 'node:path'

import { describe, test, expect, beforeEach, afterEach } from 'vitest'

import { loadConfig, pathForProject } from './config.ts'

const { mkdtemp, mkdir, rm, writeFile } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')

describe('project-only config resolution', () => {
	let root: string
	let home: string
	let project: string
	beforeEach(async () => {
		root = await mkdtemp(path.join(tmpdir(), 'trowel-config-'))
		home = path.join(root, 'home')
		project = path.join(root, 'project')
		await mkdir(home)
		await mkdir(path.join(project, '.git'), { recursive: true })
	})
	afterEach(async () => rm(root, { recursive: true, force: true }))

	test('requires project config without reading or changing invalid home config', async () => {
		const homeConfig = path.join(home, '.trowel', 'config.json')
		await mkdir(path.dirname(homeConfig), { recursive: true })
		await writeFile(homeConfig, '{invalid home bytes', 'utf8')
		const bytes = await readFile(homeConfig, 'utf8')
		await expect(loadConfig(project)).rejects.toThrow(/Project config is required at/)
		expect(await readFile(homeConfig, 'utf8')).toBe(bytes)
	})

	test('rejects nested overrides from project JSON loading', async () => {
		const configPath = pathForProject(project)
		await mkdir(path.dirname(configPath), { recursive: true })
		for (const override of [{}, { model: 'x' }, { type: 'unknown' }, { type: 'codex', model: 1 }]) {
			await writeFile(
				configPath,
				JSON.stringify({
					storage: { type: 'json', path: '' },
					harness: { type: 'claude' },
					harnessOverrides: { sliceImplement: override },
				}),
				'utf8',
			)
			await expect(loadConfig(project)).rejects.toThrow(/Invalid config/)
		}
	})

	test('binds invalid home config fixture to HOME and leaves its bytes unchanged', async () => {
		const previousHome = process.env.HOME
		const homeConfig = path.join(home, '.trowel', 'config.json')
		await mkdir(path.dirname(homeConfig), { recursive: true })
		await writeFile(homeConfig, '{invalid home bytes', 'utf8')
		const bytes = await readFile(homeConfig, 'utf8')
		process.env.HOME = home
		try {
			await expect(loadConfig(project)).rejects.toThrow(/Project config is required at/)
			expect(await readFile(homeConfig, 'utf8')).toBe(bytes)
		} finally {
			if (previousHome === undefined) delete process.env.HOME
			else process.env.HOME = previousHome
		}
	})

	test('keeps explicit false values and defaults other independent fields and labels', async () => {
		const configPath = pathForProject(project)
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(
			configPath,
			JSON.stringify({
				storage: { type: 'json', path: '' },
				harness: { type: 'claude' },
				ship: { pr: { change: false, slice: true }, review: { change: true, slice: false } },
				work: { audit: { change: false, slice: true }, recovery: { maxAttempts: 0 } },
			}),
			'utf8',
		)
		const loaded = await loadConfig(project)
		expect(loaded.config.ship).toMatchObject({
			pr: { change: false, slice: true },
			review: { change: true, slice: false },
		})
		expect(loaded.config.work.audit).toEqual({ change: false, slice: true })
		expect(loaded.config.labels).toEqual({
			readyForAgent: 'ready-for-agent',
			needsRevision: 'needs-revision',
			change: 'change',
		})
		for (const bad of [
			{ work: { recovery: { maxAttempts: -1 } } },
			{ work: { gate: 42 } },
			{ ship: { pr: { change: 'false' } } },
		]) {
			await writeFile(
				configPath,
				JSON.stringify({ storage: { type: 'json', path: '' }, harness: { type: 'claude' }, ...bad }),
				'utf8',
			)
			await expect(loadConfig(project)).rejects.toThrow(/Invalid config/)
		}
	})
})
