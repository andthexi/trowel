import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

import { afterEach, describe, expect, test } from 'vitest'

import { selectCurrentOperationHolds } from './operations.ts'
import { authenticateRevisionProposal, admitRevisionProposal, approveRevisionProposal, createRevisionSnapshot, readRevisionProposal, rejectRevisionProposal, type RevisionSnapshot } from './revisions.ts'
import { changeSchema, decisionSchema, operationSchema, proposalSchema, receiptSchema, resourceSchema, revisionSchema, sliceSchema, type ChangeRecord, type OperationRecord, type ProposalRecord, type RevisionRecord, type SliceRecord } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'

const timestamp = '2026-01-01T00:00:00.000Z'
const changeId = '30'
const sliceIds = ['31', '32', '33']
const roots: string[] = []
const stores: WorkflowStore[] = []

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
}

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-revision-controls-'))
	roots.push(root)
	const filePath = path.join(root, 'workflow.json')
	const store = await WorkflowStore.open({ filePath, projectRoot: root, projectId: 'revision-controls-test', initialize: true })
	stores.push(store)
	const revisionId = randomUUID()
	const change: ChangeRecord = { id: changeId, title: 'Revision proposal', body: 'Original body', targetBranch: 'main', changeBranch: 'change-30',
		createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} }
	const slices: SliceRecord[] = [
		{ id: sliceIds[0]!, changeId, title: 'Direct', body: 'direct body', blockedBy: [], readyForAgent: true, sliceBranch: null,
			createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} },
		{ id: sliceIds[1]!, changeId, title: 'Dependent', body: 'dependent body', blockedBy: [sliceIds[0]!], readyForAgent: true, sliceBranch: null,
			createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} },
		{ id: sliceIds[2]!, changeId, title: 'Unrelated', body: 'unrelated body', blockedBy: [], readyForAgent: true, sliceBranch: null,
			createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null, materialization: {} },
	]
	const before = createRevisionSnapshot(change, slices)
	const revision: RevisionRecord = { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: before.contract,
		blockerGraph: before.blockerGraph, approvedAt: timestamp, approvedBy: 'human' }
	await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
	for (const slice of slices) await store.insertInitialSlice(slice)
	await store.insertImmutable(revisionSchema, revision)
	const operations: OperationRecord[] = []
	for (const [index, sliceId] of sliceIds.entries()) {
		const id = randomUUID()
		const operation: OperationRecord = { id, changeId, revisionId, kind: 'sliceImplement', sliceIds: [sliceId], expectedVersion: '1', sourceRef: null,
			destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
		await store.admitOperation(operation, { id: randomUUID(), changeId, operationId: id, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		operations[index] = operation
	}
	return { root, filePath, store, change, revision, slices, before, operations }
}

function proposedSnapshot(f: Fixture, sliceId = sliceIds[0]!): RevisionSnapshot {
	return createRevisionSnapshot(f.change, f.slices.map((slice) => slice.id === sliceId ? { ...slice, body: `${slice.body} revised` } : slice))
}

async function proposalHolds(f: Fixture) {
	const [proposals, receipts, decisions, change, revisions, slices, resources] = await Promise.all([
		f.store.list(proposalSchema), f.store.readHistory(receiptSchema), f.store.readHistory(decisionSchema),
		f.store.read(changeSchema, changeId), f.store.list(revisionSchema), f.store.list(sliceSchema), f.store.list(resourceSchema),
	])
	const currentChange = change!
	const active = revisions.filter((row) => row.id === currentChange.activeRevisionId && row.changeId === changeId)
	const currentSlices = slices.filter((row) => row.changeId === changeId)
	const graph = currentSlices.map(({ id, blockedBy }) => ({ id, blockedBy }))
	return selectCurrentOperationHolds({ changeId, activeRevisionId: currentChange.activeRevisionId, operations: f.operations, proposals,
		resources,
		authorizationEvidence: { receipts, decisions }, revisionContext: { change: currentChange, currentRevision: active.length === 1 ? active[0]! : null, currentSlices },
		sliceScope: { changeId, revisionId: currentChange.activeRevisionId!, graph },
	})
}

describe('durable revision proposal admission and rejection', () => {
	test('approves exact proposal into durable pending activation, replays exactly, and preserves affected holds after reopen', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'reuse' })
		const proposalBytes = JSON.stringify(await f.store.read(proposalSchema, admitted.proposal.id))
		const revisionBytes = JSON.stringify(await f.store.read(revisionSchema, f.revision.id))
		const slicesBefore = await f.store.list(sliceSchema)
		const operationsBefore = await f.store.list(operationSchema)
		const decisionId = randomUUID()
		const args = { store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, existingWorkDisposition: 'reuse', decisionId, decidedBy: ' human	' }
		const approved = await approveRevisionProposal(args)
		expect(approved.replayed).toBe(false)
		expect(approved.decision).toMatchObject({ kind: 'revision-approved', checkpointId: admitted.proposal.id,
			digest: admitted.proposal.digest, disposition: 'reuse', decidedBy: ' human	' })
		expect(approved.receipt).toMatchObject({ kind: 'revision-proposal-approved', payload: {
			proposalId: admitted.proposal.id, admissionId: admitted.receipt.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, existingWorkDisposition: 'reuse', decisionId,
		} })
		expect(approved.pendingActivation).toMatchObject({ proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, existingWorkDisposition: 'reuse' })
		expect(JSON.stringify(await f.store.read(proposalSchema, admitted.proposal.id))).toBe(proposalBytes)
		expect(JSON.stringify(await f.store.read(revisionSchema, f.revision.id))).toBe(revisionBytes)
		expect(await f.store.read(changeSchema, changeId)).toEqual(f.change)
		expect(await f.store.list(sliceSchema)).toEqual(slicesBefore)
		expect(await f.store.list(operationSchema)).toEqual(operationsBefore)
		expect((await f.store.readHistory(decisionSchema))).toEqual([approved.decision])
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({
			state: 'approved-pending-activation', validity: 'current', pendingActivation: approved.pendingActivation,
			ownedHoldSliceIds: [sliceIds[0], sliceIds[1]],
		})
		expect((await proposalHolds(f)).filter((hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'pending-revision-proposal')
			.map((hold) => hold.operationId)).toEqual([f.operations[0]!.id, f.operations[1]!.id])
		const beforeReplay = await readFile(f.filePath)
		expect(await approveRevisionProposal(args)).toMatchObject({ replayed: true, decision: approved.decision, receipt: approved.receipt,
			pendingActivation: approved.pendingActivation })
		expect(await readFile(f.filePath)).toEqual(beforeReplay)
		await f.store.close()
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({
			state: 'approved-pending-activation', pendingActivation: approved.pendingActivation,
		})
		expect(await approveRevisionProposal({ ...args, store: reopened })).toMatchObject({ replayed: true, pendingActivation: approved.pendingActivation })
		expect((await proposalHolds({ ...f, store: reopened })).filter((hold) => hold.reason === 'pending-revision-proposal'))
			.toHaveLength(2)
	})

	test('wrong or unsupported exact approval tokens refuse without writes and preserve literal proposal disposition', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const before = await readFile(f.filePath)
		const receiptsBefore = await f.store.readHistory(receiptSchema)
		const base = { store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' }
		await expect(approveRevisionProposal({ ...base, digest: `${admitted.proposal.digest} `, existingWorkDisposition: 'reuse' }))
			.rejects.toThrow(/exact digest/i)
		await expect(approveRevisionProposal({ ...base, existingWorkDisposition: 'preserve' }))
			.rejects.toThrow(/unsupported|reuse|reassess|replace/i)
		await expect(approveRevisionProposal({ ...base, existingWorkDisposition: 'reuse' }))
			.rejects.toThrow(/disposition/i)
		expect(await f.store.read(proposalSchema, admitted.proposal.id)).toEqual(admitted.proposal)
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await f.store.readHistory(receiptSchema)).toEqual(receiptsBefore)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test.each(['reuse', 'reassess', 'replace'] as const)('records the literal %s approval as pending activation', async (disposition) => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: disposition })
		const approved = await approveRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id,
			expectedRevisionId: f.revision.id, digest: admitted.proposal.digest, existingWorkDisposition: disposition,
			decisionId: randomUUID(), decidedBy: 'human' })
		expect(approved.decision.disposition).toBe(disposition)
		expect(approved.receipt.payload.existingWorkDisposition).toBe(disposition)
		expect(approved.pendingActivation.existingWorkDisposition).toBe(disposition)
		expect((await readRevisionProposal(f.store, changeId, admitted.proposal.id))?.state).toBe('approved-pending-activation')
	})

	test('refuses conflicting approval replay identities without altering immutable history', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'reassess' })
		const args = { store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, existingWorkDisposition: 'reassess', decisionId: randomUUID(), decidedBy: 'human' }
		const approved = await approveRevisionProposal(args)
		const before = await readFile(f.filePath)
		await expect(approveRevisionProposal({ ...args, decidedBy: 'other human' })).rejects.toThrow(/conflicting|ambiguous/i)
		await expect(approveRevisionProposal({ ...args, decisionId: randomUUID() })).rejects.toThrow(/conflicting|ambiguous/i)
		await expect(approveRevisionProposal({ ...args, digest: `${args.digest} ` })).rejects.toThrow(/exact digest/i)
		expect(await f.store.read(decisionSchema, approved.decision.id)).toEqual(approved.decision)
		expect(await f.store.read(receiptSchema, approved.receipt.id)).toEqual(approved.receipt)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('approval and rejection are mutually exclusive immutable decisions', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'reuse' })
		const args = { store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest }
		const rejected = await rejectRevisionProposal({ ...args, decisionId: randomUUID(), decidedBy: 'human' })
		const beforeRejectConflict = await readFile(f.filePath)
		await expect(approveRevisionProposal({ ...args, existingWorkDisposition: 'reuse', decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await readFile(f.filePath)).toEqual(beforeRejectConflict)
		expect(await f.store.read(decisionSchema, rejected.decision.id)).toEqual(rejected.decision)

		const second = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f, sliceIds[2]!), directlyAffected: [sliceIds[2]!], crossAffected: [], existingWorkDisposition: 'replace' })
		const secondArgs = { store: f.store, changeId, proposalId: second.proposal.id, expectedRevisionId: f.revision.id,
			digest: second.proposal.digest, existingWorkDisposition: 'replace', decisionId: randomUUID(), decidedBy: 'human' }
		const approved = await approveRevisionProposal(secondArgs)
		const beforeApproveConflict = await readFile(f.filePath)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: second.proposal.id, expectedRevisionId: f.revision.id,
			digest: second.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await readFile(f.filePath)).toEqual(beforeApproveConflict)
		expect(await f.store.read(decisionSchema, approved.decision.id)).toEqual(approved.decision)
		expect((await proposalHolds(f)).filter((hold) => hold.proposalId === second.proposal.id && hold.reason === 'pending-revision-proposal')).toHaveLength(1)
	})

	test('closed or changed current Change refuses approval without durable effects', async () => {
		const closed = await fixture()
		const closedProposal = await admitRevisionProposal({ store: closed.store, changeId, expectedRevisionId: closed.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(closed), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'reassess' })
		await closed.store.appendReceiptAndTransition(changeSchema, changeId, { closedAt: null }, { id: randomUUID(), changeId, operationId: null,
			kind: 'test-change-closed', sourceId: null, baseId: null, payload: {}, createdAt: '2026-01-02T00:00:00.000Z' },
		(current) => ({ ...current, closedAt: '2026-01-02T00:00:00.000Z' }))
		const closedBytes = await readFile(closed.filePath)
		await expect(approveRevisionProposal({ store: closed.store, changeId, proposalId: closedProposal.proposal.id,
			expectedRevisionId: closed.revision.id, digest: closedProposal.proposal.digest, existingWorkDisposition: 'reassess',
			decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/missing, closed/i)
		expect(await readFile(closed.filePath)).toEqual(closedBytes)

		const changed = await fixture()
		const changedProposal = await admitRevisionProposal({ store: changed.store, changeId, expectedRevisionId: changed.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(changed), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'replace' })
		const changedSlice = { ...changed.slices[2]!, title: 'changed current Slice' }
		await changed.store.appendReceiptAndTransition(sliceSchema, changedSlice.id, changed.slices[2]!, { id: randomUUID(), changeId, operationId: null,
			kind: 'test-slice-update', sourceId: null, baseId: null, payload: {}, createdAt: '2026-01-02T00:00:00.000Z' }, () => changedSlice)
		const changedBytes = await readFile(changed.filePath)
		await expect(approveRevisionProposal({ store: changed.store, changeId, proposalId: changedProposal.proposal.id,
			expectedRevisionId: changed.revision.id, digest: changedProposal.proposal.digest, existingWorkDisposition: 'replace',
			decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/authenticated pending/i)
		expect(await readFile(changed.filePath)).toEqual(changedBytes)
		expect(await changed.store.readHistory(decisionSchema)).toEqual([])
	})

	test.each(['missing-decision', 'orphan-receipt', 'extra-receipt', 'competing-decision', 'malformed-decider'] as const)(
		'approval %s evidence is held after JSON reopen', async (tamper) => {
			const f = await fixture()
			const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
				after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'reassess' })
			const approved = await approveRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
				digest: admitted.proposal.digest, existingWorkDisposition: 'reassess', decisionId: randomUUID(), decidedBy: 'human' })
			const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
			const receiptTable = raw.trowelReceipt!
			const decisionTable = raw.trowelDecision!
			if (tamper === 'missing-decision') delete decisionTable[approved.decision.id]
			if (tamper === 'orphan-receipt') delete decisionTable[approved.decision.id]
			if (tamper === 'extra-receipt') {
				const id = randomUUID()
				receiptTable[id] = { ...approved.receipt, id }
			}
			if (tamper === 'competing-decision') {
				const id = randomUUID()
				decisionTable[id] = { ...approved.decision, id }
			}
			if (tamper === 'malformed-decider') decisionTable[approved.decision.id] = { ...approved.decision, decidedBy: '' }
			await f.store.close()
			await writeFile(f.filePath, JSON.stringify(raw))
			const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
			stores.push(reopened)
			expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({
				state: 'held', validity: 'stale-or-invalid', pendingActivation: null, ownedHoldSliceIds: null,
			})
			const holds = await proposalHolds({ ...f, store: reopened })
			expect(holds.filter((row) => row.proposalId === admitted.proposal.id && row.reason === 'stale-revision')).toHaveLength(3)
		}),

	test.each(['sourceId', 'baseId', 'foreign-change', 'timestamp', 'extra-payload', 'missing-digest', 'impact'] as const)(
		'tampered approval receipt %s stays held after JSON reopen', async (tamper) => {
			const f = await fixture()
			const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
				after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'replace' })
			const approved = await approveRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
				digest: admitted.proposal.digest, existingWorkDisposition: 'replace', decisionId: randomUUID(), decidedBy: 'human' })
			const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
			const table = raw.trowelReceipt!
			const receipt = { ...approved.receipt, payload: { ...approved.receipt.payload } }
			if (tamper === 'sourceId' || tamper === 'baseId') Object.assign(receipt, { [tamper]: 'foreign-authority' })
			if (tamper === 'foreign-change') receipt.changeId = '32'
			if (tamper === 'timestamp') receipt.createdAt = '2026-01-02T00:00:00.000Z'
			if (tamper === 'extra-payload') receipt.payload.invented = true
			if (tamper === 'missing-digest') delete receipt.payload.digest
			if (tamper === 'impact') receipt.payload.impact = { ...approved.receipt.payload.impact as Record<string, unknown>, sliceIds: [sliceIds[0]!] }
			table[approved.receipt.id] = receipt
			await f.store.close()
			await writeFile(f.filePath, JSON.stringify(raw))
			const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
			stores.push(reopened)
			expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({
				state: 'held', validity: 'stale-or-invalid', ownedHoldSliceIds: null, pendingActivation: null,
			})
			const held = await proposalHolds({ ...f, store: reopened })
			expect(held.filter((row) => row.proposalId === admitted.proposal.id && row.reason === 'stale-revision')).toHaveLength(3)
			const before = await readFile(f.filePath)
			await expect(approveRevisionProposal({ store: reopened, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
				digest: admitted.proposal.digest, existingWorkDisposition: 'replace', decisionId: approved.decision.id, decidedBy: 'human' }))
				.rejects.toThrow(/conflicting|ambiguous|authenticated/i)
			expect(await readFile(f.filePath)).toEqual(before)
		})

	test('failed pending-activation receipt append rolls back approval Decision on real JSON store', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'replace' })
		const before = await readFile(f.filePath)
		const receiptsBefore = await f.store.readHistory(receiptSchema)
		const insertStore = f.store as unknown as { insertImmutable: (schema: unknown, record: unknown) => Promise<unknown> }
		const originalInsert = insertStore.insertImmutable.bind(f.store)
		insertStore.insertImmutable = async (schema, record) => {
			if (schema === receiptSchema && (record as { kind?: string }).kind === 'revision-proposal-approved') throw new Error('Injected approval receipt write failure.')
			return originalInsert(schema, record)
		}
		await expect(approveRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, existingWorkDisposition: 'replace', decisionId: randomUUID(), decidedBy: 'human' }))
			.rejects.toThrow(/Injected approval receipt write failure/)
		insertStore.insertImmutable = originalInsert
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await f.store.readHistory(receiptSchema)).toEqual(receiptsBefore)
		expect(await readFile(f.filePath)).toEqual(before)
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({ state: 'pending' })
	})

	test('unrelated revision movement never resurrects an old authenticated rejection', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'replace' })
		await rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })
		const changed = { ...f.slices[2]!, title: 'unrelated accepted update' }
		await f.store.appendReceiptAndTransition(sliceSchema, changed.id, f.slices[2]!, { id: randomUUID(), changeId, operationId: null,
			kind: 'test-slice-update', sourceId: null, baseId: null, payload: {}, createdAt: '2026-01-02T00:00:00.000Z' }, () => changed)
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({ state: 'rejected', validity: 'stale-or-invalid', ownedHoldSliceIds: [] })
		const holds = await proposalHolds({ ...f, store: f.store })
		expect(holds.filter((hold) => hold.proposalId === admitted.proposal.id)).toEqual([])
		const before = await readFile(f.filePath)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/expected active Revision|prior Revision/i)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('propose -> durable exact display -> reject only owned holds after real JSON reopen', async () => {
		const f = await fixture()
		const after = proposedSnapshot(f)
		const requestId = randomUUID()
		const first = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId, after,
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		expect(first.replayed).toBe(false)
		expect(first.binding.impact.sliceIds).toEqual([sliceIds[0], sliceIds[1]])
		expect(await f.store.read(proposalSchema, first.proposal.id)).toEqual(first.proposal)
		const firstRequestReceipt = await f.store.read(receiptSchema, requestId)
		expect(firstRequestReceipt?.payload.proposalId).toBe(first.proposal.id)
		expect(JSON.stringify(firstRequestReceipt?.payload)).toContain('"after"')
		expect(await readRevisionProposal(f.store, changeId, first.proposal.id)).toMatchObject({
			proposal: first.proposal, state: 'pending', validity: 'current', ownedHoldSliceIds: [sliceIds[0], sliceIds[1]],
		})
		const replay = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId, after,
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		expect(replay).toMatchObject({ proposal: first.proposal, replayed: true })
		const foreignStore = await fixture()
		const foreignStoreBefore = await readFile(foreignStore.filePath)
		await expect(admitRevisionProposal({ store: foreignStore.store, changeId, expectedRevisionId: f.revision.id, requestId, after,
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })).rejects.toThrow(/missing, closed, or no longer on the expected active Revision/i)
		expect(await readFile(foreignStore.filePath)).toEqual(foreignStoreBefore)
		const beforeConflict = await readFile(f.filePath)
		await expect(admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId,
			after: proposedSnapshot(f, sliceIds[2]!), directlyAffected: [sliceIds[2]!], crossAffected: [], existingWorkDisposition: 'preserve' })).rejects.toThrow(/conflicts/i)
		expect(await readFile(f.filePath)).toEqual(beforeConflict)
		const isolated = await fixture()
		const isolatedBefore = await readFile(isolated.filePath)
		const insertStore = isolated.store as unknown as { insertImmutable: (schema: unknown, record: unknown) => Promise<unknown> }
		const originalInsert = insertStore.insertImmutable.bind(isolated.store)
		insertStore.insertImmutable = async (schema, record) => {
			if (schema === receiptSchema && (record as { kind?: string }).kind === 'revision-proposal-admitted') throw new Error('Injected admission receipt write failure.')
			return originalInsert(schema, record)
		}
		await expect(admitRevisionProposal({ store: isolated.store, changeId, expectedRevisionId: isolated.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(isolated), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })).rejects.toThrow(/Injected admission receipt write failure/)
		insertStore.insertImmutable = originalInsert
		expect(await isolated.store.list(proposalSchema)).toEqual([])
		expect((await isolated.store.readHistory(receiptSchema)).filter((item) => item.kind === 'revision-proposal-admitted')).toEqual([])
		expect(await readFile(isolated.filePath)).toEqual(isolatedBefore)

		const second = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(), after,
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const pendingHolds = await proposalHolds(f)
		const [firstPendingHolds] = [pendingHolds.filter((hold) => hold.proposalId === first.proposal.id && hold.reason === 'pending-revision-proposal')]
		expect(firstPendingHolds.map((hold) => hold.operationId)).toEqual([f.operations[0]!.id, f.operations[1]!.id])
		expect(pendingHolds.filter((hold) => hold.proposalId === second.proposal.id && hold.reason === 'pending-revision-proposal')
			.map((hold) => hold.operationId)).toEqual([f.operations[0]!.id, f.operations[1]!.id])
		expect(pendingHolds.some((hold) => hold.operationId === f.operations[2]!.id && hold.reason === 'pending-revision-proposal')).toBe(false)

		const originalProposalBytes = JSON.stringify(first.proposal)
		const oldRevisionBytes = JSON.stringify(await f.store.read(revisionSchema, f.revision.id))
		const firstDecisionId = randomUUID()
		const rejected = await rejectRevisionProposal({ store: f.store, changeId, proposalId: first.proposal.id, expectedRevisionId: f.revision.id,
			digest: first.proposal.digest, decisionId: firstDecisionId, decidedBy: ' human	' })
		expect(rejected.proposal).toEqual(first.proposal)
		expect(JSON.stringify(rejected.proposal)).toBe(originalProposalBytes)
		expect(rejected.decision).toMatchObject({ kind: 'revision-rejected', checkpointId: first.proposal.id, digest: first.proposal.digest, disposition: 'rejected', decidedBy: ' human	' })
		expect(rejected.receipt).toMatchObject({ kind: 'revision-proposal-rejected', payload: { proposalId: first.proposal.id, decisionId: firstDecisionId, digest: first.proposal.digest } })
		expect((await proposalHolds(f)).filter((hold) => hold.proposalId === second.proposal.id && hold.reason === 'pending-revision-proposal')
			.map((hold) => hold.operationId)).toEqual([f.operations[0]!.id, f.operations[1]!.id])
		const replayReject = await rejectRevisionProposal({ store: f.store, changeId, proposalId: first.proposal.id, expectedRevisionId: f.revision.id,
			digest: first.proposal.digest, decisionId: firstDecisionId, decidedBy: ' human	' })
		expect(replayReject.replayed).toBe(true)
		const replayedHistory = await f.store.readHistory(decisionSchema)
		expect(await rejectRevisionProposal({ store: f.store, changeId, proposalId: first.proposal.id, expectedRevisionId: f.revision.id,
			digest: first.proposal.digest, decisionId: firstDecisionId, decidedBy: ' human	' })).toMatchObject({ replayed: true, decision: rejected.decision, receipt: rejected.receipt })
		expect((await f.store.readHistory(decisionSchema)).filter((row) => row.id === firstDecisionId)).toEqual(replayedHistory.filter((row) => row.id === firstDecisionId))
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: first.proposal.id, expectedRevisionId: f.revision.id,
			digest: first.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/conflicting|ambiguous/i)
		const secondRejected = await rejectRevisionProposal({ store: f.store, changeId, proposalId: second.proposal.id, expectedRevisionId: f.revision.id,
			digest: second.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })
		expect(secondRejected.proposal).toEqual(second.proposal)
		expect((await proposalHolds(f)).filter((hold) => hold.reason === 'pending-revision-proposal')).toEqual([])
		expect(await f.store.read(revisionSchema, f.revision.id)).toEqual(f.revision)
		expect(JSON.stringify(await f.store.read(revisionSchema, f.revision.id))).toBe(oldRevisionBytes)
		expect(await f.store.readHistory(decisionSchema)).toHaveLength(2)
		expect(await f.store.readHistory(receiptSchema)).toContainEqual(rejected.receipt)

		await f.store.close()
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		const persistedProposal = await reopened.read(proposalSchema, first.proposal.id)
		expect(persistedProposal).toEqual(first.proposal)
		expect(await readRevisionProposal(reopened, changeId, first.proposal.id)).toMatchObject({ state: 'rejected', ownedHoldSliceIds: [] })
		expect(await reopened.read(decisionSchema, rejected.decision.id)).toEqual(rejected.decision)
		expect(await reopened.read(receiptSchema, rejected.receipt.id)).toEqual(rejected.receipt)
		expect((await proposalHolds({ ...f, store: reopened })).filter((hold) => hold.reason === 'pending-revision-proposal')).toEqual([])
	})

	test.each(['sourceId', 'baseId', 'foreign-change', 'extra-payload', 'missing-digest', 'malformed-decider'] as const)('tampered rejection %s keeps the proposal held after reopen', async (tamper) => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const rejected = await rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })
		const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
		const receiptTable = raw.trowelReceipt!
		const persistedReceipt = { ...rejected.receipt }
		if (tamper === 'sourceId' || tamper === 'baseId') Object.assign(persistedReceipt, { [tamper]: 'foreign-authority' })
		if (tamper === 'foreign-change') persistedReceipt.changeId = '32'
		if (tamper === 'extra-payload') persistedReceipt.payload = { ...rejected.receipt.payload, invented: true }
		if (tamper === 'missing-digest') {
			const { digest: _digest, ...payload } = rejected.receipt.payload
			persistedReceipt.payload = payload
		}
		receiptTable[rejected.receipt.id] = persistedReceipt
		if (tamper === 'malformed-decider') {
			const decisionTable = raw.trowelDecision!
			decisionTable[rejected.decision.id] = { ...rejected.decision, decidedBy: '' }
		}
		await f.store.close()
		await writeFile(f.filePath, JSON.stringify(raw))
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		const persisted = (await reopened.readHistory(receiptSchema)).find((row) => row.id === rejected.receipt.id)!
		const authority = authenticateRevisionProposal({ proposal: admitted.proposal, currentRevision: f.revision, currentRevisionId: f.revision.id,
			currentSnapshot: f.before, receipts: await reopened.readHistory(receiptSchema), decisions: await reopened.readHistory(decisionSchema) })
		expect(authority.state).toBe('invalid')
		expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', validity: 'stale-or-invalid', ownedHoldSliceIds: null })
		const holds = await proposalHolds({ ...f, store: reopened })
		expect(holds.filter((hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'stale-revision')).toHaveLength(3)
		const before = await readFile(f.filePath)
		await expect(rejectRevisionProposal({ store: reopened, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await reopened.read(receiptSchema, rejected.receipt.id)).toEqual(persisted)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('competing rejection Decisions preserve a conservative hold and refuse another append', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const rejected = await rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })
		await f.store.insertImmutable(decisionSchema, { ...rejected.decision, id: randomUUID() })
		const before = await readFile(f.filePath)
		expect((await readRevisionProposal(f.store, changeId, admitted.proposal.id))?.state).toBe('held')
		expect((await proposalHolds(f)).filter((hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'stale-revision')).toHaveLength(3)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: rejected.decision.id, decidedBy: 'human' })).rejects.toThrow(/conflicting|ambiguous/i)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('proposal admission and rejection entrypoints schema-reject malformed IDs, unknown keys, and literal payloads before writes', async () => {
		const f = await fixture()
		const before = await readFile(f.filePath)
		const validRequest = { store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(), after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' }
		await expect(admitRevisionProposal({ ...validRequest, invented: true } as typeof validRequest)).rejects.toThrow(/Invalid revision proposal request/)
		await expect(admitRevisionProposal({ ...validRequest, changeId: '030' })).rejects.toThrow(/Invalid revision proposal request/)
		await expect(admitRevisionProposal({ ...validRequest, directlyAffected: ['031'] })).rejects.toThrow(/Invalid revision proposal request/)
		await expect(admitRevisionProposal({ ...validRequest, after: { ...validRequest.after, invented: true } as typeof validRequest.after })).rejects.toThrow(/Invalid revision proposal request/)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: 'proposal', expectedRevisionId: f.revision.id,
			digest: 'literal', decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/Invalid revision rejection request/)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: randomUUID(), expectedRevisionId: f.revision.id,
			digest: 'literal', decisionId: randomUUID(), decidedBy: '' })).rejects.toThrow(/Invalid revision rejection request/)
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('admission receipt schema rejects unknown payload fields and preserves conservative holds', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
		const receiptTable = raw.trowelReceipt!
		const receipt = admitted.receipt
		receiptTable[receipt.id] = { ...receipt, payload: { ...receipt.payload, invented: true } }
		await f.store.close()
		await writeFile(f.filePath, JSON.stringify(raw))
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		const currentReceipts = await reopened.readHistory(receiptSchema)
		expect(authenticateRevisionProposal({ proposal: admitted.proposal, currentRevision: f.revision, currentRevisionId: f.revision.id,
			currentSnapshot: f.before, receipts: currentReceipts, decisions: [] }).state).toBe('invalid')
		expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', ownedHoldSliceIds: null })
		expect((await proposalHolds({ ...f, store: reopened })).filter((hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'stale-revision')).toHaveLength(3)
	})

	test('a changed current snapshot refuses admission-request replay without reporting a pending proposal', async () => {
		const f = await fixture()
		const args = { store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(), after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' }
		const admitted = await admitRevisionProposal(args)
		const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
		const sliceTable = raw.trowelSlice!
		const currentSlice = sliceTable[sliceIds[0]!]!
		sliceTable[sliceIds[0]!] = { ...currentSlice, body: 'externally changed after admission' }
		await f.store.close()
		await writeFile(f.filePath, JSON.stringify(raw))
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		const before = await readFile(f.filePath)
		await expect(admitRevisionProposal({ ...args, store: reopened })).rejects.toThrow(/no longer currently authorized/i)
		expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', validity: 'stale-or-invalid' })
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('failed rejection-receipt append rolls back the Decision on the real JSON store', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const before = await readFile(f.filePath)
		const insertStore = f.store as unknown as { insertImmutable: (schema: unknown, record: unknown) => Promise<unknown> }
		const originalInsert = insertStore.insertImmutable.bind(f.store)
		insertStore.insertImmutable = async (schema, record) => {
			if (schema === receiptSchema && (record as { kind?: string }).kind === 'revision-proposal-rejected') throw new Error('Injected rejection receipt write failure.')
			return originalInsert(schema, record)
		}
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/Injected rejection receipt write failure/)
		insertStore.insertImmutable = originalInsert
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await f.store.readHistory(receiptSchema)).toContainEqual(admitted.receipt)
		expect(await readFile(f.filePath)).toEqual(before)
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({ state: 'pending', ownedHoldSliceIds: [sliceIds[0], sliceIds[1]] })
	})

	test('rejecting one proposal preserves other proposal, resource, decision, and receipt history', async () => {
		const f = await fixture()
		const first = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f, sliceIds[0]!), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const second = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f, sliceIds[1]!), directlyAffected: [sliceIds[1]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const resourceId = randomUUID()
		await f.store.admitResource({ id: resourceId, changeId, operationId: f.operations[2]!.id, executionId: null, kind: 'workspace', path: '/tmp/workspace', branch: null, ownerInvocationId: null,
			state: 'active', inventory: [], metadata: {}, updatedAt: timestamp }, { id: randomUUID(), changeId, operationId: f.operations[2]!.id,
			kind: 'test-resource-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		const beforeDecisions = await f.store.readHistory(decisionSchema)
		const beforeReceipts = await f.store.readHistory(receiptSchema)
		const beforeOperations = await f.store.list(operationSchema)
		const beforeRevisions = await f.store.list(revisionSchema)
		const beforeSlices = await f.store.list(sliceSchema)
		const firstRejected = await rejectRevisionProposal({ store: f.store, changeId, proposalId: first.proposal.id, expectedRevisionId: f.revision.id,
			digest: first.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })
		const holds = await proposalHolds(f)
		expect(holds.filter((hold) => hold.proposalId === first.proposal.id && hold.reason === 'pending-revision-proposal')).toEqual([])
		expect(holds.filter((hold) => hold.proposalId === second.proposal.id && hold.reason === 'pending-revision-proposal')
			.map((hold) => hold.operationId)).toEqual([f.operations[1]!.id])
		expect(holds.filter((hold) => hold.resourceId === resourceId)).toHaveLength(1)
		expect(await f.store.readHistory(decisionSchema)).toEqual([...beforeDecisions, firstRejected.decision])
		expect(await f.store.readHistory(receiptSchema)).toEqual([...beforeReceipts, firstRejected.receipt])
		expect(await f.store.list(operationSchema)).toEqual(beforeOperations)
		expect(await f.store.list(revisionSchema)).toEqual(beforeRevisions)
		expect(await f.store.list(sliceSchema)).toEqual(beforeSlices)
	})

	test('tampered stored impact cannot suppress a dependent operation after reopen', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
		const receiptTable = raw.trowelReceipt!
		const admission = admitted.receipt
		receiptTable[admission.id] = { ...admission, payload: { ...admission.payload, impact: { ...admission.payload.impact as Record<string, unknown>, sliceIds: [sliceIds[0]!] } } }
		const proposalTable = raw.trowelProposal!
		proposalTable[admitted.proposal.id] = { ...admitted.proposal, impact: { ...admitted.proposal.impact, sliceIds: [sliceIds[0]!] } }
		await f.store.close()
		await writeFile(f.filePath, JSON.stringify(raw))
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		const current = (await reopened.read(proposalSchema, admitted.proposal.id))!
		expect(authenticateRevisionProposal({ proposal: current, currentRevision: f.revision, currentRevisionId: f.revision.id,
			currentSnapshot: f.before, receipts: await reopened.readHistory(receiptSchema), decisions: [] }).state).toBe('invalid')
		const holds = await proposalHolds({ ...f, store: reopened })
		expect(holds.filter((hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'stale-revision')).toHaveLength(3)
		expect(holds.some((hold) => hold.operationId === f.operations[1]!.id && hold.reason === 'pending-revision-proposal')).toBe(false)
		expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', ownedHoldSliceIds: null })
	})

	test('changed current and stale rejection tokens refuse without decision or receipt writes', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const before = await readFile(f.filePath)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: randomUUID(),
			digest: admitted.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/no longer on the expected active Revision/i)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: admitted.proposal.id, expectedRevisionId: f.revision.id,
			digest: `${admitted.proposal.digest} `, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/exact digest token/i)
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await readFile(f.filePath)).toEqual(before)
	})

	test('closing the Change makes a formerly valid pending proposal held and blocks replay', async () => {
		const f = await fixture()
		const args = { store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(), after: proposedSnapshot(f),
			directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' }
		const admitted = await admitRevisionProposal(args)
		await f.store.appendReceiptAndTransition(changeSchema, changeId, { closedAt: null }, { id: randomUUID(), changeId, operationId: null,
			kind: 'test-change-closed', sourceId: null, baseId: null, payload: {}, createdAt: '2026-01-02T00:00:00.000Z' },
		(current) => ({ ...current, closedAt: '2026-01-02T00:00:00.000Z' }))
		const closedBytes = await readFile(f.filePath)
		await expect(admitRevisionProposal(args)).rejects.toThrow(/no longer currently authorized/i)
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', validity: 'stale-or-invalid' })
		expect(await readFile(f.filePath)).toEqual(closedBytes)
	})

	test('legacy, tampered, stale, or foreign proposal authority holds conservatively and cannot be rejected', async () => {
		const f = await fixture()
		const legacy: ProposalRecord = { id: randomUUID(), changeId, expectedRevisionId: f.revision.id, diff: '[]', digest: 'legacy',
			impact: { directlyAffected: [sliceIds[0]!], crossAffected: [], sliceIds: [sliceIds[0]!] }, existingWorkDisposition: 'preserve',
			decision: 'pending', createdAt: timestamp, decidedAt: null }
		await f.store.insertImmutable(proposalSchema, legacy)
		let holds = await proposalHolds(f)
		expect(holds.filter((hold) => hold.proposalId === legacy.id && hold.reason === 'stale-revision')).toHaveLength(3)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: legacy.id, expectedRevisionId: f.revision.id,
			digest: legacy.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/authenticated pending/i)
		const before = await readFile(f.filePath)
		await expect(rejectRevisionProposal({ store: f.store, changeId, proposalId: legacy.id, expectedRevisionId: f.revision.id,
			digest: legacy.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/authenticated pending/i)
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await readFile(f.filePath)).toEqual(before)

		const foreign = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		await expect(rejectRevisionProposal({ store: f.store, changeId: '31', proposalId: foreign.proposal.id, expectedRevisionId: f.revision.id,
			digest: foreign.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/Change is missing|foreign/i)
		expect(await readRevisionProposal(f.store, changeId, foreign.proposal.id)).toMatchObject({ state: 'pending', ownedHoldSliceIds: [sliceIds[0], sliceIds[1]] })
		const foreignSafeBytes = await readFile(f.filePath)
		expect(await f.store.readHistory(decisionSchema)).toEqual([])
		expect(await readFile(f.filePath)).toEqual(foreignSafeBytes)

		const changedProposal = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		const admission = await f.store.read(receiptSchema, changedProposal.receipt.id)
		const changedPayload = { ...admission!.payload, digest: 'tampered' }
		const raw = JSON.parse((await readFile(f.filePath)).toString()) as Record<string, Record<string, Record<string, unknown>>>
		const receiptTable = raw.trowelReceipt!
		receiptTable[admission!.id] = { ...admission!, payload: changedPayload }
		await f.store.close()
		await writeFile(f.filePath, JSON.stringify(raw))
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		const currentProposal = (await reopened.read(proposalSchema, changedProposal.proposal.id))!
		const currentReceipts = await reopened.readHistory(receiptSchema)
		const authority = authenticateRevisionProposal({ proposal: currentProposal, currentRevision: f.revision, currentRevisionId: f.revision.id,
			currentSnapshot: f.before, receipts: currentReceipts, decisions: [] })
		expect(authority.state).toBe('invalid')
		holds = await proposalHolds({ ...f, store: reopened })
		expect(holds.filter((hold) => hold.proposalId === changedProposal.proposal.id && hold.reason === 'stale-revision')).toHaveLength(3)
		expect(await readRevisionProposal(reopened, changeId, changedProposal.proposal.id)).toMatchObject({ state: 'held', validity: 'stale-or-invalid' })
		const unchanged = await readFile(f.filePath)
		await expect(rejectRevisionProposal({ store: reopened, changeId, proposalId: changedProposal.proposal.id, expectedRevisionId: f.revision.id,
			digest: changedProposal.proposal.digest, decisionId: randomUUID(), decidedBy: 'human' })).rejects.toThrow(/authenticated pending/i)
		expect(await readFile(f.filePath)).toEqual(unchanged)
	})

	test('an approval-shaped Decision without an authenticated activation receipt never releases holds', async () => {
		const f = await fixture()
		const admitted = await admitRevisionProposal({ store: f.store, changeId, expectedRevisionId: f.revision.id, requestId: randomUUID(),
			after: proposedSnapshot(f), directlyAffected: [sliceIds[0]!], crossAffected: [], existingWorkDisposition: 'preserve' })
		await f.store.insertImmutable(decisionSchema, { id: randomUUID(), changeId, kind: 'revision-approved', checkpointId: admitted.proposal.id,
			digest: admitted.proposal.digest, disposition: 'approved', decidedBy: 'human', createdAt: timestamp })
		expect(await readRevisionProposal(f.store, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', validity: 'stale-or-invalid', ownedHoldSliceIds: null })
		const holds = await proposalHolds(f)
		expect(holds.filter((hold) => hold.proposalId === admitted.proposal.id && hold.reason === 'stale-revision')).toHaveLength(3)
		const before = await readFile(f.filePath)
		await f.store.close()
		const reopened = await WorkflowStore.open({ filePath: f.filePath, projectRoot: f.root, projectId: 'revision-controls-test' })
		stores.push(reopened)
		expect(await readRevisionProposal(reopened, changeId, admitted.proposal.id)).toMatchObject({ state: 'held', ownedHoldSliceIds: null })
		expect(await readFile(f.filePath)).toEqual(before)
	})
})