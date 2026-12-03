import { mkdir, stat } from 'node:fs/promises'
import path from 'node:path'

import { resolveStoragePath } from '../../../config'
import type { Config } from '../../../config/schema.ts'
import { WorkflowStore } from '../../workflow-store.ts'

export type JsonStorageConfig = Extract<Config['storage'], { type: 'json' }>

export function workflowStorePath(config: JsonStorageConfig, projectRoot: string): string {
	return resolveStoragePath({ storage: config } as Config, projectRoot)
}

export async function createWorkflowStore(
	config: JsonStorageConfig,
	projectRoot: string,
	projectId: string,
	initialize = false,
): Promise<WorkflowStore> {
	const filePath = workflowStorePath(config, projectRoot)
	if (initialize) await mkdir(path.dirname(filePath), { recursive: true })
	else await stat(path.dirname(filePath))
	return WorkflowStore.open({ filePath, projectRoot, projectId, initialize })
}
