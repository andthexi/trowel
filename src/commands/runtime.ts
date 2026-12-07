import { loadConfig } from '../config'
import type { Config } from '../config'
import { getStorage } from '../storages/registry.ts'
import type { Storage } from '../storages/types.ts'
import { workflowStorage } from '../storages/workflow-storage.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createGh } from '../utils/gh-ops.ts'
import type { GhOps } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import type { GitOps } from '../utils/git-ops.ts'

export type CommandBase = {
	config: Config
	projectRoot: string
	git: GitOps
	gh: GhOps
}

export type WorkflowRepo = { config: Config; projectRoot: string; store: WorkflowStore }

export async function openWorkflowRepo(commandName: string): Promise<WorkflowRepo> {
	const { config, projectRoot } = await loadConfig()
	if (!projectRoot)
		throw new Error(`trowel ${commandName}: no project root found; run inside an initialized project.`)
	const store = await getStorage(config.storage, projectRoot, projectRoot, false)
	return { config, projectRoot, store }
}

export async function withWorkflowRepo<T>(commandName: string, fn: (repo: WorkflowRepo) => Promise<T>): Promise<T> {
	const repo = await openWorkflowRepo(commandName)
	try {
		return await fn(repo)
	} finally {
		await repo.store.close()
	}
}

export async function loadCommandBase(commandName: string): Promise<CommandBase> {
	const { config, projectRoot } = await loadConfig()
	if (!projectRoot) {
		process.stderr.write(`trowel ${commandName}: no project root found\n`)
		process.exit(1)
	}
	return { config, projectRoot, git: createRepoGit(projectRoot), gh: createGh() }
}

export function buildStorage(base: CommandBase): Storage {
	return workflowStorage(base.config.storage, base.projectRoot, base.git)
}

export async function exitOnCommandError(commandName: string, fn: () => Promise<void>): Promise<void> {
	try {
		await fn()
	} catch (error) {
		process.stderr.write(`trowel ${commandName}: ${(error as Error).message}\n`)
		process.exit(1)
	}
}
