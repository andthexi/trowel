import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, realpath, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { InMemoryAdapter } from 'equipped/orm/adapters/in-memory'

import { revisionSchema, type ChangeRecord, type ReceiptRecord, type SliceRecord } from '../storages/models.ts'
import type { Change, Slice } from '../storages/types.ts'
import { workflowStorage } from '../storages/workflow-storage.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { createRevisionSnapshot } from '../work/revisions.ts'

export async function setupWorkflowStore() {
	const root = await realpath(await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-memory-store-')))
	const filePath = path.join(root, '.trowel/workflow.json')
	const adapter = InMemoryAdapter.create({})
	let store: WorkflowStore | undefined
	try {
		await mkdir(path.dirname(filePath))
		await writeFile(
			path.join(root, '.trowel/config.json'),
			JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
		)
		await writeFile(filePath, '')
		store = await WorkflowStore.open({
			projectRoot: root,
			projectId: root,
			filePath,
			initialize: true,
			adapter,
		})
		const repository = store
		return {
			root,
			store: repository,
			storage: workflowStorage(
				{ type: 'json', path: filePath },
				root,
				{ currentBranch: async () => 'main' },
				async (_config, projectRoot, projectId, initialize) =>
					WorkflowStore.open({ projectRoot, projectId, filePath, initialize, adapter }),
			),
			cleanup: async () => {
				await repository.close()
				await rm(root, { recursive: true, force: true })
			},
		}
	} catch (error) {
		await store?.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

export function workflowReceipt(changeId: string, kind: string): ReceiptRecord {
	return {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind,
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: new Date().toISOString(),
	}
}

export async function admitWorkflowSlices(store: WorkflowStore, changeId: string, slices: Slice[]) {
	const createdAt = new Date().toISOString()
	await store.admitChange(
		{
			id: changeId,
			title: 'Change',
			body: '',
			targetBranch: 'main',
			changeBranch: `change-${changeId}`,
			createdAt,
			closedAt: null,
			activeRevisionId: null,
			materialization: {},
		},
		workflowReceipt(changeId, 'change-admitted'),
	)
	for (const slice of slices) {
		const { id, title, body, blockedBy, readyForAgent, sliceBranch, closedAt, implementedAt, auditedAt } = slice
		await store.admitSlice(
			{
				id,
				changeId,
				title,
				body,
				blockedBy,
				readyForAgent,
				sliceBranch,
				closedAt,
				implementedAt,
				auditedAt,
				createdAt,
				materialization: {},
			},
			workflowReceipt(changeId, 'slice-admitted'),
		)
	}
}

export async function admitWorkflowCallerChange(store: WorkflowStore, change: Change, slices: Slice[] = []) {
	await store.withSession(async () => {
		await store.admitChange(
			{ ...change, activeRevisionId: null, materialization: {} },
			workflowReceipt(change.id, 'change-admitted'),
		)
		for (const slice of slices) {
			const { id, title, body, blockedBy, readyForAgent, sliceBranch, closedAt, implementedAt, auditedAt } = slice
			await store.admitSlice(
				{
					id,
					changeId: change.id,
					title,
					body,
					blockedBy,
					readyForAgent,
					sliceBranch,
					closedAt,
					implementedAt,
					auditedAt,
					createdAt: change.createdAt,
					materialization: {},
				},
				workflowReceipt(change.id, 'slice-admitted'),
			)
		}
	})
}

export async function admitWorkflowChange(store: WorkflowStore) {
	const createdAt = new Date().toISOString()
	const revisionId = randomUUID()
	const change: ChangeRecord = {
		id: await store.allocateEntityId(),
		title: 'Ship',
		body: 'Approved contract',
		targetBranch: 'main',
		changeBranch: 'change-1-ship',
		createdAt,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: { state: 'complete' },
	}
	const slice: SliceRecord = {
		id: await store.allocateEntityId(),
		changeId: change.id,
		title: 'Slice',
		body: 'Approved Slice',
		blockedBy: [],
		readyForAgent: true,
		sliceBranch: null,
		createdAt,
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		materialization: {},
	}
	const snapshot = createRevisionSnapshot(change, [slice])
	await store.withSession(async () => {
		await store.insertImmutable(revisionSchema, {
			id: revisionId,
			changeId: change.id,
			revision: '1',
			parentRevisionId: null,
			...snapshot,
			approvedAt: createdAt,
			approvedBy: 'human',
		})
		await store.admitChange(change, workflowReceipt(change.id, 'change-admitted'))
		await store.admitSlice(slice, workflowReceipt(change.id, 'slice-admitted'))
	})
	return { change, slice, snapshot }
}
