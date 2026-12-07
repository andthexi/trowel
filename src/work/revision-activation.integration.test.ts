import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

import { afterEach, describe, expect, test } from 'vitest'

import {
	changeSchema,
	decisionSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	revisionSchema,
	shippingRequestSchema,
	sliceSchema,
	type ChangeRecord,
	type OperationRecord,
	type RevisionRecord,
	type ShippingRequestRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import * as revisionControls from './revisions.ts'
import {
	authenticateRevisionProposal,
	admitRevisionProposal,
	approveRevisionProposal,
	createRevisionSnapshot,
	readRevisionProposal,
	type RevisionSnapshot,
} from './revisions.ts'

const timestamp = '2026-01-01T00:00:00.000Z'
const changeId = '60'
const sliceIds = ['61', '62']
const roots: string[] = []
const stores: WorkflowStore[] = []
const activate = revisionControls.activateRevisionProposal

afterEach(async () => {
	await Promise.all(stores.splice(0).map((store) => store.close().catch(() => undefined)))
	await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
})

type Fixture = {
	root: string
	filePath: string
	store: WorkflowStore
	change: ChangeRecord
	revision: RevisionRecord
	slices: SliceRecord[]
	before: RevisionSnapshot
	operations: OperationRecord[]
	shippingRequest: ShippingRequestRecord
}

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-revision-activation-'))
	roots.push(root)
	const filePath = path.join(root, 'workflow.json')
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: root,
		projectId: 'revision-activation-test',
		initialize: true,
	})
	stores.push(store)
	const revisionId = randomUUID()
	const change: ChangeRecord = {
		id: changeId,
		title: 'Before',
		body: 'Original',
		targetBranch: 'main',
		changeBranch: 'change-60',
		createdAt: timestamp,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const slices: SliceRecord[] = [
		{
			id: sliceIds[0]!,
			changeId,
			title: 'Direct',
			body: 'before direct',
			blockedBy: [],
			readyForAgent: true,
			sliceBranch: null,
			createdAt: timestamp,
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			materialization: {},
		},
		{
			id: sliceIds[1]!,
			changeId,
			title: 'Dependent',
			body: 'dependent body',
			blockedBy: [sliceIds[0]!],
			readyForAgent: true,
			sliceBranch: null,
			createdAt: timestamp,
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			materialization: {},
		},
	]
	const before = createRevisionSnapshot(change, slices)
	const revision: RevisionRecord = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: before.contract,
		blockerGraph: before.blockerGraph,
		approvedAt: timestamp,
		approvedBy: 'human',
	}
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	for (const slice of slices) await store.insertInitialSlice(slice)
	await store.insertImmutable(revisionSchema, revision)
	const shippingRequest: ShippingRequestRecord = {
		id: randomUUID(),
		changeId,
		revisionId,
		scope: { kind: 'change' },
		state: 'active',
		createdAt: timestamp,
		updatedAt: timestamp,
	}
	await store.insertShippingRequest(shippingRequest)
	const operations: OperationRecord[] = []
	for (const [index, sliceId] of sliceIds.entries()) {
		const id = randomUUID()
		const operation: OperationRecord = {
			id,
			changeId,
			revisionId,
			kind: 'sliceImplement',
			sliceIds: [sliceId],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: timestamp,
		}
		await store.admitOperation(operation, {
			id: randomUUID(),
			changeId,
			operationId: id,
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		operations[index] = operation
	}
	return { root, filePath, store, change, revision, slices, before, operations, shippingRequest }
}

function proposedSnapshot(f: Fixture): RevisionSnapshot {
	return createRevisionSnapshot(
		{ ...f.change, title: 'After', body: 'Approved body' },
		f.slices.map((slice) => (slice.id === sliceIds[0] ? { ...slice, body: 'approved direct' } : slice)),
	)
}

async function approved(f: Fixture) {
	const admission = await admitRevisionProposal({
		store: f.store,
		changeId,
		expectedRevisionId: f.revision.id,
		requestId: randomUUID(),
		after: proposedSnapshot(f),
		directlyAffected: [sliceIds[0]!],
		crossAffected: [],
		existingWorkDisposition: 'reuse',
	})
	const approval = await approveRevisionProposal({
		store: f.store,
		changeId,
		proposalId: admission.proposal.id,
		expectedRevisionId: f.revision.id,
		digest: admission.proposal.digest,
		existingWorkDisposition: 'reuse',
		decisionId: randomUUID(),
		decidedBy: 'reviewer',
	})
	return { admission, approval }
}

describe('guarded no-writer revision activation', () => {
	test('activates exact approved proposal atomically, preserves history, reopens, and replays without writes', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		const beforeOldRevision = await f.store.read(revisionSchema, f.revision.id)
		const beforeProposal = await f.store.read(proposalSchema, admission.proposal.id)
		const beforeDecision = await f.store.readHistory(decisionSchema)
		const activationRequestId = randomUUID()
		const newRevisionId = randomUUID()

		const result = await activate({
			store: f.store,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId,
			newRevisionId,
		})

		expect(result.replayed).toBe(false)
		expect(result.revision).toMatchObject({
			id: newRevisionId,
			changeId,
			revision: '2',
			parentRevisionId: f.revision.id,
			contract: proposedSnapshot(f).contract,
			blockerGraph: proposedSnapshot(f).blockerGraph,
			approvedBy: approval.decision.decidedBy,
			approvedAt: approval.decision.createdAt,
		})
		expect(await f.store.read(changeSchema, changeId)).toMatchObject({
			activeRevisionId: newRevisionId,
			title: 'After',
			body: 'Approved body',
		})
		expect(await f.store.read(sliceSchema, sliceIds[0]!)).toMatchObject({
			body: 'approved direct',
			closedAt: null,
			implementedAt: null,
		})
		expect((await f.store.list(sliceSchema)).map(({ id }) => id)).toEqual(sliceIds)
		expect(await f.store.read(shippingRequestSchema, f.shippingRequest.id)).toMatchObject({
			state: 'suspended',
			revisionId: f.revision.id,
			scope: f.shippingRequest.scope,
		})
		expect(await f.store.read(revisionSchema, f.revision.id)).toEqual(beforeOldRevision)
		expect(await f.store.read(proposalSchema, admission.proposal.id)).toEqual(beforeProposal)
		expect(await f.store.readHistory(decisionSchema)).toEqual(beforeDecision)
		expect((await f.store.list(revisionSchema)).map(({ id }) => id)).toEqual([f.revision.id, newRevisionId])
		expect(await f.store.readHistory(receiptSchema)).toContainEqual(
			expect.objectContaining({
				id: activationRequestId,
				kind: 'revision-activated',
				changeId,
				operationId: null,
				payload: expect.objectContaining({
					proposalId: admission.proposal.id,
					admissionId: admission.receipt.id,
					decisionId: approval.decision.id,
					approvalReceiptId: approval.receipt.id,
					expectedRevisionId: f.revision.id,
					revisionId: newRevisionId,
					digest: admission.proposal.digest,
				}),
			}),
		)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({
			state: 'activated',
			validity: 'current',
			ownedHoldSliceIds: [],
		})
		const authority = authenticateRevisionProposal({
			proposal: admission.proposal,
			currentRevision: result.revision,
			currentRevisionId: newRevisionId,
			revisions: await f.store.list(revisionSchema),
			currentSnapshot: createRevisionSnapshot(
				(await f.store.read(changeSchema, changeId))!,
				await f.store.list(sliceSchema),
			),
			receipts: await f.store.readHistory(receiptSchema),
			decisions: await f.store.readHistory(decisionSchema),
		})
		expect(authority.state).toBe('activated')
		expect(
			authenticateRevisionProposal({
				proposal: admission.proposal,
				currentRevision: result.revision,
				revisions: await f.store.list(revisionSchema),
				currentRevisionId: f.revision.id,
				currentSnapshot: createRevisionSnapshot(
					(await f.store.read(changeSchema, changeId))!,
					await f.store.list(sliceSchema),
				),
				receipts: await f.store.readHistory(receiptSchema),
				decisions: await f.store.readHistory(decisionSchema),
			}),
		).toMatchObject({ state: 'invalid', activation: null })
		const beforeReplay = await readFile(f.filePath)
		await f.store.close()
		const reopened = await WorkflowStore.open({
			filePath: f.filePath,
			projectRoot: f.root,
			projectId: 'revision-activation-test',
		})
		stores.push(reopened)
		const replay = await activate({
			store: reopened,
			changeId,
			proposalId: admission.proposal.id,
			expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			activationRequestId,
			newRevisionId,
		})
		expect(replay.replayed).toBe(true)
		expect(replay.revision).toEqual(result.revision)
		expect(await readFile(f.filePath)).toEqual(beforeReplay)
		expect(await reopened.list(operationSchema)).toEqual(f.operations)
	})

	test.each(['foreign-decision-change', 'revision-approval-time', 'proposal-state', 'admission-digest'] as const)(
		'holds activated history with tampered %s linkage after reopen',
		async (tamper) => {
			const f = await fixture()
			const { admission, approval } = await approved(f)
			const activationRequestId = randomUUID()
			const newRevisionId = randomUUID()
			await activate({
				store: f.store,
				changeId,
				proposalId: admission.proposal.id,
				expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId,
				newRevisionId,
			})
			await f.store.close()
			const document = JSON.parse(await readFile(f.filePath, 'utf8')) as Record<string, Record<string, unknown>>
			if (tamper === 'foreign-decision-change') {
				const row = document.trowelDecision![approval.decision.id] as Record<string, unknown>
				document.trowelDecision![approval.decision.id] = { ...row, changeId: '999' }
			} else if (tamper === 'revision-approval-time') {
				const row = document.trowelRevision![newRevisionId] as Record<string, unknown>
				document.trowelRevision![newRevisionId] = { ...row, approvedAt: '2026-01-02T00:00:00.000Z' }
			} else if (tamper === 'proposal-state') {
				const row = document.trowelProposal![admission.proposal.id] as Record<string, unknown>
				document.trowelProposal![admission.proposal.id] = { ...row, decision: 'approved', decidedAt: timestamp }
			} else {
				const row = document.trowelReceipt![admission.receipt.id] as Record<string, unknown>
				const payload = row.payload as Record<string, unknown>
				document.trowelReceipt![admission.receipt.id] = {
					...row,
					payload: { ...payload, digest: '0'.repeat(64) },
				}
			}
			await writeFile(f.filePath, JSON.stringify(document))
			const reopened = await WorkflowStore.open({
				filePath: f.filePath,
				projectRoot: f.root,
				projectId: 'revision-activation-test',
			})
			stores.push(reopened)
			const view = await readRevisionProposal(reopened, changeId, admission.proposal.id)
			if (
				tamper === 'foreign-decision-change' ||
				tamper === 'revision-approval-time' ||
				tamper === 'proposal-state' ||
				tamper === 'admission-digest'
			) {
				expect(view?.state).toBe('held')
				expect(view?.ownedHoldSliceIds).toBeNull()
				const beforeReplay = await readFile(f.filePath)
				await expect(
					activate({
						store: reopened,
						changeId,
						proposalId: admission.proposal.id,
						expectedRevisionId: f.revision.id,
						digest: admission.proposal.digest,
						decisionId: approval.decision.id,
						activationRequestId,
						newRevisionId,
					}),
				).rejects.toThrow(/authenticated|approval|history/i)
				expect(await readFile(f.filePath)).toEqual(beforeReplay)
			}
		},
	)
})
