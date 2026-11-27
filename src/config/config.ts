import { access, readFile } from 'node:fs/promises'
import path from 'node:path'

import { parseConfigJson, parsePartialConfigJson, type Config, type PartialConfig } from './schema.ts'
import { resolveProjectRoot } from '../utils/project.ts'

export type ConfigResolution = { config: Config; projectRoot: string; loaded: Array<{ layer: 'project'; path: string; content: Config }> }

export async function loadPartialConfig(filePath: string): Promise<PartialConfig | null> {
	let raw: string
	try {
		raw = await readFile(filePath, 'utf8')
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT') return null
		throw new Error(`Failed to read ${filePath}: ${(error as Error).message}`)
	}
	return parsePartialConfigJson(raw, `Invalid config at ${filePath}`)
}

export async function loadConfig(cwd: string = process.cwd()): Promise<ConfigResolution> {
	const projectRoot = await resolveProjectRoot(cwd)
	if (!projectRoot) throw new Error(`No project root found walking up from ${cwd}; run inside a project repository.`)
	const configPath = pathForProject(projectRoot)
	try {
		await access(configPath)
	} catch (error) {
		if ((error as { code?: string }).code !== 'ENOENT') throw error
		throw new Error(`Project config is required at ${configPath}; run 'trowel init' to create it.`)
	}
	const config = parseConfigJson(await readFile(configPath, 'utf8'), `Invalid config at ${configPath}`)
	return { config, projectRoot, loaded: [{ layer: 'project', path: configPath, content: config }] }
}

export function pathForProject(projectRoot: string): string {
	return path.join(projectRoot, '.trowel', 'config.json')
}

export function resolveStoragePath(config: Config, projectRoot: string): string {
	return path.resolve(projectRoot, config.storage.path)
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterEach } = import.meta.vitest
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
				await writeFile(configPath, JSON.stringify({
					storage: { type: 'json', path: '' }, harness: { type: 'claude' },
					harnessOverrides: { sliceImplement: override },
				}), 'utf8')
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
			await writeFile(configPath, JSON.stringify({
				storage: { type: 'json', path: '' }, harness: { type: 'claude' },
				ship: { pr: { change: false, slice: true }, review: { change: true, slice: false } },
				work: { audit: { change: false, slice: true }, recovery: { maxAttempts: 0 } },
			}), 'utf8')
			const loaded = await loadConfig(project)
			expect(loaded.config.ship).toMatchObject({ pr: { change: false, slice: true }, review: { change: true, slice: false } })
			expect(loaded.config.work.audit).toEqual({ change: false, slice: true })
			expect(loaded.config.labels).toEqual({ readyForAgent: 'ready-for-agent', needsRevision: 'needs-revision', change: 'change' })
			for (const bad of [{ work: { recovery: { maxAttempts: -1 } } }, { work: { gate: 42 } }, { ship: { pr: { change: 'false' } } }]) {
				await writeFile(configPath, JSON.stringify({ storage: { type: 'json', path: '' }, harness: { type: 'claude' }, ...bad }), 'utf8')
				await expect(loadConfig(project)).rejects.toThrow(/Invalid config/)
			}
		})
	})
}
