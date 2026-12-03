import {
	allocateNextId,
	loadChanges,
	loadNode,
	writeNode,
	type ChangeStore,
	type ChangeStoreDraft,
	type Node,
	type SliceStore,
	type SliceStoreDraft,
} from './tree'
import type { Change, Slice, StorageFactory } from '../../types'
type SlicePatch = Partial<Pick<Slice, 'readyForAgent' | 'closedAt' | 'implementedAt' | 'auditedAt' | 'blockedBy'>>

function applyValuePatch<T, K extends keyof T>(store: T, key: K, value: T[K] | undefined): void {
	if (value !== undefined) store[key] = value
}

function validateChangeStore(store: ChangeStoreDraft): ChangeStore {
	if (!store.changeBranch || typeof store.changeBranch !== 'string') throw new Error(`${store.id} is missing required change branch`)
	if (!store.targetBranch || typeof store.targetBranch !== 'string') throw new Error(`${store.id} is missing required target branch`)
	return store as ChangeStore
}

function validateSliceStore(store: SliceStoreDraft): SliceStore {
	if (store.sliceBranch !== null && typeof store.sliceBranch !== 'string') throw new Error(`${store.id} is missing required slice branch`)
	return store as SliceStore
}

const entityIdToNodeId = (id: string): number => Number(id)

export const createFileStorage: StorageFactory = (deps) => {
	async function closeChangeStore(changeId: string): Promise<void> {
		const node = await loadNode(deps.changesDir, { type: 'change', id: entityIdToNodeId(changeId) })
		if (node.store.closedAt !== null) return
		node.store.closedAt = new Date().toISOString()
		await writeNode(deps.changesDir, { type: 'change', id: entityIdToNodeId(changeId) }, { store: node.store })
	}

	async function updateSliceStore(changeId: string, sliceId: string, patch: SlicePatch): Promise<void> {
		const node = await loadNode(deps.changesDir, { type: 'slice', changeId: entityIdToNodeId(changeId), id: entityIdToNodeId(sliceId) })
		applyValuePatch(node.store, 'readyForAgent', patch.readyForAgent)
		applyValuePatch(node.store, 'closedAt', patch.closedAt)
		applyValuePatch(node.store, 'implementedAt', patch.implementedAt)
		applyValuePatch(node.store, 'auditedAt', patch.auditedAt)
		if (patch.blockedBy !== undefined) node.store.blockedBy = [...patch.blockedBy]
		await writeNode(
			deps.changesDir,
			{ type: 'slice', changeId: entityIdToNodeId(changeId), id: entityIdToNodeId(sliceId) },
			{ store: node.store },
		)
	}

	function changeFromNode(node: Node<ChangeStoreDraft>): Change {
		const store = validateChangeStore(node.store)
		return {
			id: String(store.id),
			title: store.title,
			body: node.body,
			createdAt: store.createdAt,
			closedAt: store.closedAt,
			targetBranch: store.targetBranch,
			changeBranch: store.changeBranch,
		}
	}

	function sliceFromNode(node: Node<SliceStoreDraft>): Slice {
		const store = validateSliceStore(node.store)
		return {
			id: String(store.id),
			title: store.title,
			body: node.body,
			closedAt: store.closedAt,
			implementedAt: store.implementedAt,
			auditedAt: store.auditedAt,
			readyForAgent: store.readyForAgent,
			blockedBy: store.blockedBy,
			sliceBranch: store.sliceBranch,
		}
	}

	return {
		createChange: async (spec) => {
			const id = await allocateNextId(deps.changesDir)
			await writeNode(
				deps.changesDir,
				{ type: 'change', id },
				{
					body: spec.body,
					store: { id, title: spec.title, createdAt: new Date().toISOString(), closedAt: null },
				},
			)

			return { id: String(id), title: spec.title }
		},
		findChange: async (id) => {
			try {
				const node = await loadNode(deps.changesDir, { type: 'change', id: entityIdToNodeId(id) })
				return changeFromNode(node)
			} catch (error) {
				if (error instanceof Error && /no node found for/.test(error.message)) return null
				throw error
			}
		},
		listChanges: async () => Promise.all((await loadChanges(deps.changesDir)).map(changeFromNode)),
		finalizeChange: async (id) => closeChangeStore(id),
		abortChange: async (id) => closeChangeStore(id),
		updateChangeMetadata: async (changeId, patch) => {
			const node = await loadNode(deps.changesDir, { type: 'change', id: entityIdToNodeId(changeId) })
			applyValuePatch(node.store, 'targetBranch', patch.targetBranch)
			applyValuePatch(node.store, 'changeBranch', patch.changeBranch)
			await writeNode(deps.changesDir, { type: 'change', id: entityIdToNodeId(changeId) }, { store: node.store })
		},
		createSlice: async (changeId, spec) => {
			const id = await allocateNextId(deps.changesDir)
			await writeNode(
				deps.changesDir,
				{ type: 'slice', changeId: entityIdToNodeId(changeId), id },
				{
					body: spec.body,
					store: {
						id,
						title: spec.title,
						createdAt: new Date().toISOString(),
						closedAt: null,
						implementedAt: null,
						auditedAt: null,
						sliceBranch: null,
						readyForAgent: false,
						blockedBy: [],
					},
				},
			)

			return { id: String(id), title: spec.title }
		},
		findSlices: async (changeId) => {
			const node = await loadNode(deps.changesDir, { type: 'change', id: entityIdToNodeId(changeId) })
			return node.slices.map(sliceFromNode)
		},
		setSliceReadyForAgent: async (changeId, sliceId, ready) => updateSliceStore(changeId, sliceId, { readyForAgent: ready }),
		setSliceBlockers: async (changeId, sliceId, blockedBy) => updateSliceStore(changeId, sliceId, { blockedBy }),
		markSliceImplemented: async (changeId, sliceId, at) => updateSliceStore(changeId, sliceId, { implementedAt: at }),
		markSliceAudited: async (changeId, sliceId, at) => updateSliceStore(changeId, sliceId, { auditedAt: at }),
		finalizeSlice: async (changeId, sliceId) => updateSliceStore(changeId, sliceId, { closedAt: new Date().toISOString() }),
		abortSlice: async (changeId, sliceId) => updateSliceStore(changeId, sliceId, { closedAt: new Date().toISOString() }),
		updateSliceMetadata: async (changeId, sliceId, patch) => {
			const node = await loadNode(deps.changesDir, {
				type: 'slice',
				changeId: entityIdToNodeId(changeId),
				id: entityIdToNodeId(sliceId),
			})
			applyValuePatch(node.store, 'sliceBranch', patch.sliceBranch)
			await writeNode(
				deps.changesDir,
				{ type: 'slice', changeId: entityIdToNodeId(changeId), id: entityIdToNodeId(sliceId) },
				{ store: node.store },
			)
		},
	}
}
