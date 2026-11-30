import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

import { afterEach, describe, expect, test } from 'vitest'

import * as revisionControls from './revisions.ts'
import { authenticateRevisionProposal, admitRevisionProposal, approveRevisionProposal, createRevisionSnapshot, isCurrentOperationRevision, readRevisionProposal, type RevisionSnapshot } from './revisions.ts'
import { attemptSchema, changeSchema, decisionSchema, executionSchema, operationSchema, proposalSchema, receiptSchema, revisionSchema, shippingRequestSchema, sliceSchema, type ChangeRecord, type OperationRecord, type RevisionRecord, type ShippingRequestRecord, type SliceRecord } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'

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
	const store = await WorkflowStore.open({ filePath, projectRoot: root, projectId: 'revision-activation-test', initialize: true })
	stores.push(store)
	const revisionId = randomUUID()
	const change: ChangeRecord = { id: changeId, title: 'Before', body: 'Original', targetBranch: 'main', changeBranch: 'change-60',
		createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} }
	const slices: SliceRecord[] = [
		{ id: sliceIds[0]!, changeId, title: 'Direct', body: 'before direct', blockedBy: [], readyForAgent: true, sliceBranch: null,
			createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} },
		{ id: sliceIds[1]!, changeId, title: 'Dependent', body: 'dependent body', blockedBy: [sliceIds[0]!], readyForAgent: true, sliceBranch: null,
			createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} },
	]
	const before = createRevisionSnapshot(change, slices)
	const revision: RevisionRecord = { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: before.contract,
		blockerGraph: before.blockerGraph, approvedAt: timestamp, approvedBy: 'human' }
	await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
	for (const slice of slices) await store.insertInitialSlice(slice)
	await store.insertImmutable(revisionSchema, revision)
	const shippingRequest: ShippingRequestRecord = { id: randomUUID(), changeId, revisionId, scope: { kind: 'change' }, state: 'active', createdAt: timestamp, updatedAt: timestamp }
	await store.insertShippingRequest(shippingRequest)
	const operations: OperationRecord[] = []
	for (const [index, sliceId] of sliceIds.entries()) {
		const id = randomUUID()
		const operation: OperationRecord = { id, changeId, revisionId, kind: 'sliceImplement', sliceIds: [sliceId], expectedVersion: '1', sourceRef: null,
			destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
		await store.admitOperation(operation, { id: randomUUID(), changeId, operationId: id, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		operations[index] = operation
	}
	return { root, filePath, store, change, revision, slices, before, operations, shippingRequest }
}

function proposedSnapshot(f: Fixture): RevisionSnapshot {
	return createRevisionSnapshot({ ...f.change, title: 'After', body: 'Approved body' }, f.slices.map((slice) => slice.id === sliceIds[0]
		? { ...slice, body: 'approved direct' } : slice))
}

async function approved(f: Fixture) {
	const admission = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
		after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'reuse' })
	const approval = await approveRevisionProposal({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
		digest: admission.proposal.digest, existingWorkDisposition: 'reuse', decisionId: randomUUID(), decidedBy: 'reviewer' })
	return { admission, approval }
}

describe('guarded no-writer revision activation', () => {
	test('an unchanged Operation keeps exact mapping through successive unrelated revisions', async () => {
		const f = await fixture()
		const operation = (await f.store.read(operationSchema, f.operations[0]!.id))!
		for (const body of ['First unrelated revision', 'Second unrelated revision']) {
			const change = (await f.store.read(changeSchema, changeId))!
			const slices = (await f.store.list(sliceSchema)).filter((row) => row.changeId === changeId)
			const admission = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: change.activeRevisionId!, requestId: randomUUID(),
				after: createRevisionSnapshot(change, slices.map((row) => row.id === sliceIds[1] ? { ...row, body } : row)),
				directlyAffected: [sliceIds[1]!], crossAffected: [], existingWorkDisposition: 'reuse' })
			const approval = await approveRevisionProposal({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest, decisionId: randomUUID(), decidedBy: 'human', existingWorkDisposition: 'reuse' })
			const activated = await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() })
			expect(await isCurrentOperationRevision(f.store, operation, activated.revision.id), body).toBe(true)
			expect(await f.store.read(operationSchema, operation.id)).toEqual(operation)
			expect(await isCurrentOperationRevision(f.store, { ...operation, expectedVersion: 'foreign-version' }, activated.revision.id)).toBe(false)
			expect(await isCurrentOperationRevision(f.store, { ...operation, sliceIds: [sliceIds[1]!] }, activated.revision.id)).toBe(false)
			const readHistory = f.store.readHistory.bind(f.store)
			const bytes = await readFile(f.filePath)
			f.store.readHistory = (async (schema) => {
				const rows = await readHistory(schema)
				return schema === receiptSchema ? rows.filter((row) => (row as { kind?: string }).kind !== 'revision-operation-unchanged') : rows
			}) as typeof f.store.readHistory
			try { expect(await isCurrentOperationRevision(f.store, operation, activated.revision.id)).toBe(false) }
			finally { f.store.readHistory = readHistory }
			expect(await readFile(f.filePath)).toEqual(bytes)
		}
	})

	test('approved scope addition and retirement preserve old Slice rows and support later revisions', async () => {
		const f = await fixture()
		const retired = await f.store.read(sliceSchema, sliceIds[0]!)
		const added: SliceRecord = { ...f.slices[0]!, id: '63', title: 'New Slice' }
		const after = createRevisionSnapshot(f.change, [{ ...f.slices[1]!, blockedBy: [] }, added])
		const admission = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after, directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'replace' })
		const approval = await approveRevisionProposal({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: randomUUID(), decidedBy: 'human', existingWorkDisposition: 'replace' })
		const args = { store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }
		const activated = await activate(args)
		expect(await f.store.read(sliceSchema, retired!.id)).toEqual(retired)
		expect(await f.store.read(sliceSchema, added.id)).toMatchObject({ id: added.id, title: added.title, closedAt: null, sliceBranch: null })
		expect(createRevisionSnapshot(activated.change, await f.store.list(sliceSchema), activated.revision)).toEqual(after)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({ state: 'activated' })
		const bytes = await readFile(f.filePath)
		expect((await activate(args)).replayed).toBe(true)
		expect(await readFile(f.filePath)).toEqual(bytes)
		const next = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: activated.revision.id, requestId: randomUUID(),
			after: createRevisionSnapshot({ ...activated.change, body: 'Next' }, activated.slices.filter((row) => row.id !== retired!.id)),
			directlyAffected: [], crossAffected: [], existingWorkDisposition: 'reassess' })
		expect(next.proposal.expectedRevisionId).toBe(activated.revision.id)
	})

	test('successive approved revisions preserve earlier exact activation history', async () => {
		const f = await fixture()
		const first = await approved(f)
		const firstRequest = { store: f.store, changeId, proposalId: first.admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: first.admission.proposal.digest, decisionId: first.approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }
		const one = await activate(firstRequest)
		const admission = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: one.revision.id, requestId: randomUUID(),
			after: createRevisionSnapshot({ ...one.change, body: 'Second approved body' }, one.slices), directlyAffected: [], crossAffected: [], existingWorkDisposition: 'reuse' })
		const approval = await approveRevisionProposal({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: one.revision.id,
			digest: admission.proposal.digest, decisionId: randomUUID(), decidedBy: 'human', existingWorkDisposition: 'reuse' })
		const two = await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: one.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() })
		expect(two.revision.parentRevisionId).toBe(one.revision.id)
		expect(await readRevisionProposal(f.store, changeId, first.admission.proposal.id)).toMatchObject({ state: 'activated', ownedHoldSliceIds: [] })
		const bytes = await readFile(f.filePath)
		expect((await activate(firstRequest)).replayed).toBe(true)
		expect(await readFile(f.filePath)).toEqual(bytes)
	})

	test('activates exact approved proposal atomically, preserves history, reopens, and replays without writes', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		const beforeOldRevision = await f.store.read(revisionSchema, f.revision.id)
		const beforeProposal = await f.store.read(proposalSchema, admission.proposal.id)
		const beforeDecision = await f.store.readHistory(decisionSchema)
		const activationRequestId = randomUUID()
		const newRevisionId = randomUUID()

		const result = await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId })

		expect(result.replayed).toBe(false)
		expect(result.revision).toMatchObject({ id: newRevisionId, changeId, revision: '2', parentRevisionId: f.revision.id,
			contract: proposedSnapshot(f).contract, blockerGraph: proposedSnapshot(f).blockerGraph,
			approvedBy: approval.decision.decidedBy, approvedAt: approval.decision.createdAt })
		expect(await f.store.read(changeSchema, changeId)).toMatchObject({ activeRevisionId: newRevisionId, title: 'After', body: 'Approved body' })
		expect(await f.store.read(sliceSchema, sliceIds[0]!)).toMatchObject({ body: 'approved direct', closedAt: null, implementedAt: null })
		expect((await f.store.list(sliceSchema)).map(({ id }) => id)).toEqual(sliceIds)
		expect(await f.store.read(shippingRequestSchema, f.shippingRequest.id)).toMatchObject({ state: 'suspended', revisionId: f.revision.id, scope: f.shippingRequest.scope })
		expect(await f.store.read(revisionSchema, f.revision.id)).toEqual(beforeOldRevision)
		expect(await f.store.read(proposalSchema, admission.proposal.id)).toEqual(beforeProposal)
		expect(await f.store.readHistory(decisionSchema)).toEqual(beforeDecision)
		expect((await f.store.list(revisionSchema)).map(({ id }) => id)).toEqual([f.revision.id, newRevisionId])
		expect(await f.store.readHistory(receiptSchema)).toContainEqual(expect.objectContaining({ id: activationRequestId,
			kind: 'revision-activated', changeId, operationId: null, payload: expect.objectContaining({ proposalId: admission.proposal.id,
				admissionId: admission.receipt.id, decisionId: approval.decision.id, approvalReceiptId: approval.receipt.id,
				expectedRevisionId: f.revision.id, revisionId: newRevisionId, digest: admission.proposal.digest }) }))
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({ state: 'activated', validity: 'current', ownedHoldSliceIds: [] })
		const authority = authenticateRevisionProposal({ proposal: admission.proposal, currentRevision: result.revision,
			currentRevisionId: newRevisionId, revisions: await f.store.list(revisionSchema),
			currentSnapshot: createRevisionSnapshot((await f.store.read(changeSchema, changeId))!, await f.store.list(sliceSchema)),
			receipts: await f.store.readHistory(receiptSchema), decisions: await f.store.readHistory(decisionSchema) })
		expect(authority.state).toBe('activated')
		expect(authenticateRevisionProposal({ proposal: admission.proposal, currentRevision: result.revision, revisions: await f.store.list(revisionSchema),
			currentRevisionId: f.revision.id, currentSnapshot: createRevisionSnapshot((await f.store.read(changeSchema, changeId))!, await f.store.list(sliceSchema)),
			receipts: await f.store.readHistory(receiptSchema), decisions: await f.store.readHistory(decisionSchema) })).toMatchObject({ state: 'invalid', activation: null })
		const beforeReplay = await readFile(f.filePath)
		await f.store.close()
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-activation-test' })
		stores.push(reopened)
		const replay = await activate({ store: reopened, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId })
		expect(replay.replayed).toBe(true)
		expect(replay.revision).toEqual(result.revision)
		expect(await readFile(f.filePath)).toEqual(beforeReplay)
		expect(await reopened.list(operationSchema)).toEqual(f.operations)
	})

	test.each(['foreign-decision-change', 'revision-approval-time', 'proposal-state', 'admission-digest'] as const)(
		'holds activated history with tampered %s linkage after reopen', async (tamper) => {
			const f = await fixture()
			const { admission, approval } = await approved(f)
			const activationRequestId = randomUUID()
			const newRevisionId = randomUUID()
			await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
				digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId })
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
				document.trowelReceipt![admission.receipt.id] = { ...row, payload: { ...payload, digest: '0'.repeat(64) } }
			}
			await writeFile(f.filePath, JSON.stringify(document))
			const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-activation-test' })
			stores.push(reopened)
			const view = await readRevisionProposal(reopened, changeId, admission.proposal.id)
			if (tamper === 'foreign-decision-change' || tamper === 'revision-approval-time' || tamper === 'proposal-state' || tamper === 'admission-digest') {
				expect(view?.state).toBe('held')
				expect(view?.ownedHoldSliceIds).toBeNull()
				const beforeReplay = await readFile(f.filePath)
				await expect(activate({ store: reopened, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
					digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId }))
					.rejects.toThrow(/authenticated|approval|history/i)
				expect(await readFile(f.filePath)).toEqual(beforeReplay)
			}
		},
	)

	test('named store activation validates arguments and authenticates pending approval when called directly', async () => {
		const f = await fixture()
		const activateDirect = f.store.activateApprovedRevision.bind(f.store) as (args: unknown) => Promise<unknown>
		const beforeInvalid = await readFile(f.filePath)
		await expect(activateDirect({ changeId, expectedRevisionId: f.revision.id, proposalId: randomUUID(), digest: 'x', decisionId: randomUUID(),
			activationRequestId: randomUUID(), newRevisionId: randomUUID(), unapproved: true })).rejects.toMatchObject({ code: 'invalid-record' })
		await expect(activateDirect({ changeId: 'invalid', expectedRevisionId: f.revision.id, proposalId: randomUUID(), digest: 'x', decisionId: randomUUID(),
			activationRequestId: randomUUID(), newRevisionId: randomUUID() })).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await readFile(f.filePath)).toEqual(beforeInvalid)
		const { admission, approval } = await approved(f)
		const validShapeWrongDecision = { changeId, expectedRevisionId: f.revision.id, proposalId: admission.proposal.id, digest: admission.proposal.digest,
			decisionId: randomUUID(), activationRequestId: randomUUID(), newRevisionId: randomUUID() }
		await expect(activateDirect(validShapeWrongDecision)).rejects.toMatchObject({ code: 'stale-transition' })
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await f.store.read(decisionSchema, approval.decision.id)).toEqual(approval.decision)
		expect(await readFile(f.filePath)).not.toEqual(beforeInvalid)
	})

	test('generic Change transition still refuses activeRevisionId identity changes', async () => {
		const f = await fixture()
		const before = await readFile(f.filePath)
		await expect(f.store.appendReceiptAndTransition(changeSchema, changeId, { activeRevisionId: f.revision.id },
			{ id: randomUUID(), changeId, operationId: null, kind: 'test-generic-activation', sourceId: null, baseId: null, payload: {}, createdAt: timestamp },
			(current) => ({ ...current, activeRevisionId: randomUUID() }))).rejects.toMatchObject({ code: 'identity-change' })
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test.each(['resource', 'execution', 'attempt'] as const)('holds approved activation when native %s writer evidence exists', async (kind) => {
		const f = await fixture()
		const op = f.operations[0]!
		if (kind === 'resource') {
			await f.store.admitResource({ id: randomUUID(), changeId, operationId: op.id, executionId: null, kind: 'worktree', path: f.root,
				branch: null, ownerInvocationId: null, state: 'held', inventory: [], metadata: {}, updatedAt: timestamp },
			{ id: randomUUID(), changeId, operationId: op.id, kind: 'execution-resource-reserved', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		} else if (kind === 'execution') {
			await f.store.insertImmutable(executionSchema, { id: randomUUID(), changeId, operationId: op.id, revisionId: f.revision.id, attempt: '1',
				harness: {}, instructions: '', contextSnapshot: {}, startedAt: timestamp, stoppedAt: null, outcome: null, metadata: {} })
		} else {
			await f.store.insertImmutable(attemptSchema, { id: randomUUID(), changeId, operationId: op.id, ordinal: '1', budget: '0', consumedAt: timestamp,
				recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null })
		}
		const { admission, approval } = await approved(f)
		const before = await readFile(f.filePath)
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }))
			.rejects.toThrow(/writer|Resource|Execution|Attempt|history/i)
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await f.store.readHistory(decisionSchema)).toEqual([approval.decision])
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('holds when only an unknown-writer receipt remains, without trusting missing projection state', async () => {
		const f = await fixture()
		const operation = f.operations[0]!
		await f.store.insertImmutable(receiptSchema, { id: randomUUID(), changeId, operationId: operation.id, kind: 'execution-writer-unknown',
			sourceId: operation.expectedSource, baseId: operation.expectedBase,
			payload: { resourceId: randomUUID(), executionId: randomUUID(), invocationId: randomUUID(), revisionId: f.revision.id,
				attemptId: randomUUID(), workspacePath: f.root, destinationKey: 'main', checkpointId: randomUUID() }, createdAt: timestamp })
		const { admission, approval } = await approved(f)
		const before = await readFile(f.filePath)
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }))
			.rejects.toThrow(/writer|Execution|Attempt|history/i)
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('permits a genuine change-wide no-writer Operation with empty Slice scope', async () => {
		const f = await fixture()
		const id = randomUUID()
		const changeWide: OperationRecord = { id, changeId, revisionId: f.revision.id, kind: 'changeReview', sliceIds: [], expectedVersion: '1',
			sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'stopped', status: 'cancelled',
			attemptCount: '0', metadata: {}, updatedAt: timestamp }
		await f.store.admitOperation(changeWide, { id: randomUUID(), changeId, operationId: id, kind: 'operation-admitted', sourceId: null, baseId: null,
			payload: {}, createdAt: timestamp })
		const { admission, approval } = await approved(f)
		const activated = await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() })
		expect(activated.replayed).toBe(false)
		expect(await f.store.read(operationSchema, id)).toEqual(changeWide)
	})

	test('a same-Change human receipt for another execution cannot release unknown writer history', async () => {
		const f = await fixture()
		const unknownExecutionId = randomUUID()
		const operation = f.operations[0]!
		await f.store.insertImmutable(receiptSchema, { id: randomUUID(), changeId, operationId: operation.id, kind: 'execution-writer-unknown',
			sourceId: operation.expectedSource, baseId: operation.expectedBase,
			payload: { resourceId: randomUUID(), executionId: unknownExecutionId, invocationId: randomUUID(), revisionId: f.revision.id,
				attemptId: randomUUID(), workspacePath: f.root, destinationKey: 'main', checkpointId: randomUUID() }, createdAt: timestamp })
		const otherExecutionId = randomUUID()
		expect(otherExecutionId).not.toBe(unknownExecutionId)
		await f.store.insertImmutable(receiptSchema, { id: randomUUID(), changeId, operationId: f.operations[1]!.id, kind: 'human-stopped-writer-confirmed',
			sourceId: null, baseId: null, payload: { executionId: otherExecutionId, stoppedBy: 'reviewer' }, createdAt: timestamp })
		const { admission, approval } = await approved(f)
		const before = await readFile(f.filePath)
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }))
			.rejects.toThrow(/writer|history/i)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('activation leaves unrelated stale operations and their history untouched when there is no live writer', async () => {
		const f = await fixture()
		const unrelated = f.operations[1]!
		const staleOperation = { ...unrelated, desiredControl: 'stopped' as const, status: 'interrupted', updatedAt: '2026-01-02T00:00:00.000Z' }
		await f.store.appendReceiptAndTransition(operationSchema, unrelated.id, { desiredControl: 'running', status: 'pending' },
			{ id: randomUUID(), changeId, operationId: unrelated.id, kind: 'fixture-stale-unrelated', sourceId: null, baseId: null, payload: {}, createdAt: staleOperation.updatedAt },
			() => staleOperation)
		const { admission, approval } = await approved(f)
		const staleBefore = await f.store.read(operationSchema, unrelated.id)
		const activation = await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() })
		expect(activation.replayed).toBe(false)
		expect(await f.store.read(operationSchema, unrelated.id)).toEqual(staleBefore)
	})

	test('rolls back every activated projection and immutable Revision when the activation receipt write fails', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const before = await readFile(f.filePath)
		const storeWithInsert = f.store as unknown as { insertImmutable: (schema: unknown, record: unknown) => Promise<unknown> }
		const insert = storeWithInsert.insertImmutable.bind(f.store)
		storeWithInsert.insertImmutable = async (schema, record) => {
			if (schema === receiptSchema && (record as { kind?: string }).kind === 'revision-activated') throw new Error('Injected activation receipt failure.')
			return insert(schema, record)
		}
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }))
			.rejects.toThrow(/Injected activation receipt failure/)
		storeWithInsert.insertImmutable = insert
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(revisionSchema)).toEqual([f.revision])
		expect(await f.store.readHistory(decisionSchema)).toEqual([approval.decision])
		expect(await readFile(f.filePath)).toEqual(before)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({ state: 'approved-pending-activation', validity: 'current' })
	})

	test('rejects stale approval and conflicting replay identities without writes', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const before = await readFile(f.filePath)
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: randomUUID(),
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }))
			.rejects.toThrow(/expected active Revision|stale/i)
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: `${admission.proposal.digest} `, decisionId: approval.decision.id, activationRequestId: randomUUID(), newRevisionId: randomUUID() }))
			.rejects.toThrow(/exact digest|missing or stale/i)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('a terminal Change cannot replay activation as a mutating success', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const activationRequestId = randomUUID()
		const newRevisionId = randomUUID()
		await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId })
		const closed = { ...(await f.store.read(changeSchema, changeId))!, closedAt: timestamp }
		await f.store.appendReceiptAndTransition(changeSchema, changeId, { closedAt: null },
			{ id: randomUUID(), changeId, operationId: null, kind: 'test-close-after-activation', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, () => closed)
		const before = await readFile(f.filePath)
		expect(await readRevisionProposal(f.store, changeId, admission.proposal.id)).toMatchObject({ state: 'activated', validity: 'stale-or-invalid', ownedHoldSliceIds: [] })
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId })).rejects.toThrow(/closed/i)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('a conflicting activation request ID refuses without altering active or immutable state', async () => {
		const f = await fixture()
		const { admission, approval } = await approved(f)
		const activationRequestId = randomUUID()
		const result = await activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId: randomUUID() })
		const beforeConflict = await readFile(f.filePath)
		await expect(activate({ store: f.store, changeId, proposalId: admission.proposal.id, expectedRevisionId: f.revision.id,
			digest: admission.proposal.digest, decisionId: approval.decision.id, activationRequestId, newRevisionId: randomUUID() }))
			.rejects.toThrow(/conflicting|request ID/i)
		expect(await f.store.read(changeSchema, changeId)).toMatchObject({ activeRevisionId: result.revision.id })
		expect(await f.store.readHistory(receiptSchema)).toContainEqual(result.receipt)
		expect(await readFile(f.filePath)).toEqual(beforeConflict)
	})
})
