import { randomUUID } from 'node:crypto'
import { stat } from 'node:fs/promises'

import { changeSchema, sliceSchema, type ChangeRecord, type ReceiptRecord, type SliceRecord } from './models.ts'
import { getStorage, storagePathFromConfig } from './registry.ts'
import type { Change, ChangeMetadataPatch, CreateChange, CreateSlice, Slice, SliceMetadataPatch, Storage } from './types.ts'
import type { WorkflowStore } from './workflow-store.ts'
import type { GitOps } from '../utils/git-ops.ts'

/** Legacy caller projection over the authoritative Repo, pending full lifecycle composition.
 * Creation stays nondispatchable until the approved initial revision is materialized.
 * Contract setters cannot revise an already approved breakdown.
 */
export function workflowStorage(config: { type: 'json'; path: string }, projectRoot: string, git: Pick<GitOps, 'currentBranch'>): Storage {
	const receipt = (changeId: string, kind: string): ReceiptRecord => ({
		id: randomUUID(), changeId, operationId: null, kind, sourceId: null, baseId: null,
		payload: {}, createdAt: new Date().toISOString(),
	})
	const withStore = async <T>(initialize: boolean, run: (store: WorkflowStore) => Promise<T>): Promise<T> => {
		const store = await getStorage(config, projectRoot, projectRoot, initialize)
		try { return await run(store) } finally { await store.close() }
	}
	const read = async <T>(empty: T, run: (store: WorkflowStore) => Promise<T>): Promise<T> => {
		try { await stat(storagePathFromConfig(config, projectRoot)) }
		catch (error) { if ((error as { code?: string }).code === 'ENOENT') return empty; throw error }
		return withStore(false, run)
	}
	const requireChange = async (store: WorkflowStore, id: string): Promise<ChangeRecord> => {
		const current = await store.read(changeSchema, id)
		if (!current) throw new Error(`Change '${id}' not found`)
		return current
	}
	const unapproved = async (store: WorkflowStore, id: string): Promise<void> => {
		if ((await requireChange(store, id)).activeRevisionId !== null) throw new Error('Approved breakdown changes require a human-approved revision proposal.')
	}
	const updateSlice = async (changeId: string, sliceId: string, kind: string, update: (current: SliceRecord) => SliceRecord): Promise<void> => {
		await withStore(false, (store) => store.withSession(async () => {
			await unapproved(store, changeId)
			const current = await store.read(sliceSchema, sliceId)
			if (!current || current.changeId !== changeId) throw new Error(`Slice '${sliceId}' not found in Change '${changeId}'`)
			await store.appendReceiptAndTransition(sliceSchema, sliceId, current, receipt(changeId, kind), update)
		}))
	}
	const updateChange = async (id: string, kind: string, update: (current: ChangeRecord) => ChangeRecord): Promise<void> => {
		await withStore(false, (store) => store.withSession(async () => {
			await unapproved(store, id)
			const current = await requireChange(store, id)
			await store.appendReceiptAndTransition(changeSchema, id, current, receipt(id, kind), update)
		}))
	}
	return {
		async createChange(spec: CreateChange) {
			const targetBranch = spec.targetBranch ?? await git.currentBranch()
			return withStore(true, (store) => store.withSession(async () => {
				const id = await store.allocateEntityId()
				await store.admitChange({ id, title: spec.title, body: spec.body, targetBranch, changeBranch: null,
					createdAt: new Date().toISOString(), closedAt: null, activeRevisionId: null, materialization: {} }, receipt(id, 'change-created'))
				return { id, title: spec.title }
			}))
		},
		findChange: (id) => read<Change | null>(null, async (store) => {
			const row = await store.read(changeSchema, id)
			return row === null ? null : projectChange(row)
		}),
		listChanges: () => read<Change[]>([], async (store) => (await store.list(changeSchema)).map(projectChange)),
		finalizeChange: (id) => updateChange(id, 'change-finalized', (current) => ({ ...current, closedAt: new Date().toISOString() })),
		abortChange: (id) => updateChange(id, 'change-aborted', (current) => ({ ...current, closedAt: new Date().toISOString() })),
		async updateChangeMetadata(id: string, patch: ChangeMetadataPatch) {
			await updateChange(id, 'change-branch-recorded', (current) => {
				if (patch.targetBranch !== undefined && patch.targetBranch !== current.targetBranch) throw new Error('Recorded Target branch cannot change.')
				return { ...current, changeBranch: patch.changeBranch ?? current.changeBranch }
			})
		},
		async createSlice(changeId: string, spec: CreateSlice) {
			return withStore(false, (store) => store.withSession(async () => {
				await unapproved(store, changeId)
				const id = await store.allocateEntityId()
				await store.admitSlice({ id, changeId, title: spec.title, body: spec.body, blockedBy: [], readyForAgent: false,
					sliceBranch: null, createdAt: new Date().toISOString(), closedAt: null, implementedAt: null, auditedAt: null,
					materialization: {} }, receipt(changeId, 'slice-created'))
				return { id, title: spec.title }
			}))
		},
		findSlices: (changeId) => read<Slice[]>([], async (store) => (await store.list(sliceSchema)).filter((row) => row.changeId === changeId).map(projectSlice)),
		setSliceReadyForAgent: (changeId, sliceId, ready) => updateSlice(changeId, sliceId, 'slice-readiness-recorded', (current) => ({ ...current, readyForAgent: ready })),
		setSliceBlockers: (changeId, sliceId, blockedBy) => updateSlice(changeId, sliceId, 'slice-blockers-recorded', (current) => ({ ...current, blockedBy })),
		markSliceImplemented: (changeId, sliceId, at) => updateSlice(changeId, sliceId, 'slice-implemented', (current) => ({ ...current, implementedAt: at })),
		markSliceAudited: (changeId, sliceId, at) => updateSlice(changeId, sliceId, 'slice-audited', (current) => ({ ...current, auditedAt: at })),
		finalizeSlice: (changeId, sliceId) => updateSlice(changeId, sliceId, 'slice-finalized', (current) => ({ ...current, closedAt: new Date().toISOString() })),
		abortSlice: (changeId, sliceId) => updateSlice(changeId, sliceId, 'slice-aborted', (current) => ({ ...current, closedAt: new Date().toISOString() })),
		updateSliceMetadata: (changeId, sliceId, patch: SliceMetadataPatch) => updateSlice(changeId, sliceId, 'slice-branch-recorded', (current) => ({ ...current, ...patch })),
	}
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	describe('workflow caller projection', () => {
		test('public caller projection uses the actual Repo, reopens records, and refuses approved contract edits', async () => {
			const { mkdtemp, readFile, rm } = await import('node:fs/promises')
			const path = await import('node:path')
			const { getStorage } = await import('./registry.ts')
			const { revisionSchema } = await import('./models.ts')
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? '/home/hermes/.hermes/cache/scratch', 'trowel-caller-store-'))
			const config = { type: 'json' as const, path: 'state.json' }
			const facade = workflowStorage(config, root, { currentBranch: async () => 'develop' })
			try {
				expect(await facade.listChanges()).toEqual([])
				await expect(readFile(path.join(root, 'state.json'))).rejects.toMatchObject({ code: 'ENOENT' })
				const change = await facade.createChange({ title: 'One', body: 'contract' })
				await facade.updateChangeMetadata(change.id, { targetBranch: 'develop', changeBranch: 'change-1-one' })
				const slice = await facade.createSlice(change.id, { title: 'Slice', body: 'body' })
				await facade.setSliceBlockers(change.id, slice.id, [])
				await facade.setSliceReadyForAgent(change.id, slice.id, true)
				expect(await facade.findChange(change.id)).toMatchObject({ id: '1', targetBranch: 'develop', changeBranch: 'change-1-one' })
				expect(await facade.findSlices(change.id)).toMatchObject([{ id: '2', readyForAgent: true }])
				const before = await readFile(path.join(root, 'state.json'))
				await facade.listChanges(); await facade.findChange(change.id); await facade.findSlices(change.id)
				expect(await readFile(path.join(root, 'state.json'))).toEqual(before)
				const store = await getStorage(config, root, root)
				try {
					const revisionId = randomUUID()
					await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '3', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: new Date().toISOString(), approvedBy: 'human' })
					await store.admitChange({ id: '3', title: 'Approved', body: '', targetBranch: 'develop', changeBranch: 'approved', createdAt: new Date().toISOString(), closedAt: null, activeRevisionId: revisionId, materialization: {} }, { id: randomUUID(), changeId: '3', operationId: null, kind: 'change-created', sourceId: null, baseId: null, payload: {}, createdAt: new Date().toISOString() })
				} finally { await store.close() }
				const approvedBefore = await readFile(path.join(root, 'state.json'))
				await expect(facade.createSlice('3', { title: 'Unapproved', body: '' })).rejects.toThrow(/human-approved revision/)
				expect(await readFile(path.join(root, 'state.json'))).toEqual(approvedBefore)
			} finally { await rm(root, { recursive: true, force: true }) }
		})
	})
}

function projectChange(row: ChangeRecord): Change {
	if (row.changeBranch === null) throw new Error(`Change '${row.id}' materialization is incomplete; inspect its preserved records before continuing.`)
	return { id: row.id, title: row.title, body: row.body, createdAt: row.createdAt, closedAt: row.closedAt,
		targetBranch: row.targetBranch, changeBranch: row.changeBranch }
}
function projectSlice(row: SliceRecord): Slice {
	return { id: row.id, title: row.title, body: row.body, closedAt: row.closedAt, implementedAt: row.implementedAt,
		auditedAt: row.auditedAt, readyForAgent: row.readyForAgent, blockedBy: row.blockedBy, sliceBranch: row.sliceBranch }
}
