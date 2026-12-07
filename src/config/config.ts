import { access, readFile } from 'node:fs/promises'
import path from 'node:path'

import { resolveProjectRoot } from '../utils/project.ts'
import { parseConfigJson, parsePartialConfigJson, type Config, type PartialConfig } from './schema.ts'

export type ConfigResolution = {
	config: Config
	projectRoot: string
	loaded: Array<{ layer: 'project'; path: string; content: Config }>
}

export async function loadPartialConfig(filePath: string): Promise<PartialConfig | null> {
	let raw: string
	try {
		raw = await readFile(filePath, 'utf8')
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT') return null
		throw new Error(`Failed to read ${filePath}: ${(error as Error).message}`, { cause: error })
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
		throw new Error(`Project config is required at ${configPath}; run 'trowel init' to create it.`, {
			cause: error,
		})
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
