import { createWorkflowStore, workflowStorePath } from './implementations/json/index.ts'
import type { WorkflowStore } from './workflow-store.ts'

export type WorkflowStoreFactory = typeof createWorkflowStore
export type StorageRegistry = { json: WorkflowStoreFactory }

function createStorageRegistry(factory: WorkflowStoreFactory = createWorkflowStore): StorageRegistry {
	return { json: factory }
}

export const storageFactories = createStorageRegistry()

export function getStorage(
	config: { type: 'json'; path: string },
	projectRoot: string,
	projectId: string,
	initialize = false,
): Promise<WorkflowStore> {
	return storageFactories[config.type](config, projectRoot, projectId, initialize)
}

export function storagePathFromConfig(config: { type: 'json'; path: string }, projectRoot: string): string {
	return workflowStorePath(config, projectRoot)
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	describe('getStorage', () => {
		test('registers the authoritative Equipped JSON repository', () => {
			expect(Object.keys(storageFactories)).toEqual(['json'])
		})
	})
}
