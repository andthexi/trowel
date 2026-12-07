import { randomUUID } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import {
	candidateSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	type CandidateRecord,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import type { OperationControlFixture } from '../test-utils/operation-control-fixtures.ts'
import { operationControlFixture, operationControlTest } from '../test-utils/operation-control-test.ts'
import {
	approveOperationCheckpoint,
	createOperationCheckpoint,
	rejectOperationCheckpoint,
	selectCurrentOperationHolds,
	selectStoredActionableOperation,
	type OperationGateContext,
} from './operations.ts'
import { admitRevisionProposal, createRevisionSnapshot } from './revisions.ts'

const timestamp = '2026-01-01T00:00:00.000Z'
const revisionId = '10000000-0000-4000-8000-000000000001'
const operationId = '10000000-0000-4000-8000-000000000002'

const stores: WorkflowStore[] = []
const pending = new Set<Promise<unknown>>()
async function prerequisite<T>(label: string, fn: () => Promise<T>): Promise<T> {
	const started = performance.now(),
		work = fn()
	pending.add(work)
	try {
		const result = await work
		expect(performance.now() - started, `${label} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
		return result
	} finally {
		pending.delete(work)
	}
}

afterEach(async () => {
	await Promise.allSettled([...pending])
	await Promise.all(stores.splice(0).map((store) => store.close().catch(() => undefined)))
})

type Fixture = {
	root: string
	filePath: string
	store: WorkflowStore
	operation: OperationRecord
	candidate: CandidateRecord
	gateContext: OperationGateContext
	resourceId: string
}

async function prepareControl(
	native: OperationControlFixture,
	options: { gate?: boolean; proposal?: boolean },
): Promise<void> {
	const operation = await native.store.read(operationSchema, native.operation.id)
	if (!operation) throw new Error('Native operation fixture is missing its admitted Operation.')
	if (options.proposal !== false)
		await native.store.insertImmutable(proposalSchema, {
			id: '10000000-0000-4000-8000-000000000008',
			changeId: '1',
			expectedRevisionId: revisionId,
			diff: '[]',
			digest: 'proposal-digest',
			impact: { directlyAffected: ['3'], crossAffected: [], sliceIds: ['3'] },
			existingWorkDisposition: 'preserve',
			decision: 'pending',
			createdAt: timestamp,
			decidedAt: null,
		})
}

function controlTest(
	name: string,
	options: { gate?: boolean; proposal?: boolean },
	body: (fixture: Fixture) => Promise<void>,
	preparations: Array<(fixture: Fixture) => Promise<void>> = [],
): void {
	operationControlTest(name, { gate: options.gate, emptyGate: false }, body, [
		async (native) => prepareControl(native, options),
		...preparations,
	])
}

function receipt(
	fixture: Fixture,
	kind: string,
	operation: string | null,
	payload: Record<string, unknown>,
	source: string | null = operation ? fixture.operation.expectedSource : null,
	base: string | null = operation ? fixture.operation.expectedBase : null,
): ReceiptRecord {
	return {
		id: randomUUID(),
		changeId: '1',
		operationId: operation,
		kind,
		sourceId: source,
		baseId: base,
		payload,
		createdAt: timestamp,
	}
}

function phasedControlTest(name: string, body: (fixture: Fixture) => AsyncGenerator<string, void>): void {
	describe(name, () => {
		const fixture = operationControlFixture(name, { gate: true, emptyGate: false }, [
			async (native) => prepareControl(native, { proposal: false }),
		])
		let phases: ReturnType<typeof body>
		beforeEach(() => {
			phases = body(fixture.get())
		})
		for (const phase of ['checkpoint display', 'human approval'])
			beforeEach(() =>
				prerequisite(phase, () =>
					fixture.run(async () => {
						expect(await phases.next()).toMatchObject({ done: false, value: phase })
					}),
				),
			)
		test(name, () =>
			fixture.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}),
		)
	})
}

function selection(store: WorkflowStore, operation: OperationRecord, context: OperationGateContext) {
	return selectStoredActionableOperation({
		store,
		changeId: '1',
		activeRevisionId: revisionId,
		operationId,
		expectedRevisionId: revisionId,
		expectedOperation: operation,
		sliceScope: { changeId: '1', revisionId, graph: [{ id: '2', blockedBy: [] }] },
		gateContext: context,
	})
}

async function holds(store: WorkflowStore, operation: OperationRecord) {
	const [proposals, resources, receipts, decisions, change, revisions, slices] = await Promise.all([
		store.list(proposalSchema),
		store.list(resourceSchema),
		store.readHistory(receiptSchema),
		store.readHistory(decisionSchema),
		store.read(changeSchema, operation.changeId),
		store.list(revisionSchema),
		store.list(sliceSchema),
	])
	const currentSlices = slices.filter((slice) => slice.changeId === operation.changeId)
	const activeRevisions = revisions.filter(
		(revision) => revision.changeId === operation.changeId && revision.id === change?.activeRevisionId,
	)
	return selectCurrentOperationHolds({
		changeId: '1',
		activeRevisionId: revisionId,
		operations: [operation],
		proposals,
		resources,
		authorizationEvidence: { receipts, decisions },
		revisionContext: {
			change: change!,
			currentRevision: activeRevisions.length === 1 ? activeRevisions[0]! : null,
			currentSlices,
		},
		sliceScope: { changeId: '1', revisionId, graph: [{ id: '2', blockedBy: [] }] },
	})
}

function tamperCheckpointBinding(value: unknown, checkpointId: string, malformed: boolean): boolean {
	let tampered = false
	const visit = (node: unknown): void => {
		if (Array.isArray(node)) {
			for (const item of node) visit(item)
			return
		}
		if (typeof node !== 'object' || node === null) return
		const record = node as Record<string, unknown>
		if (
			record.id === checkpointId &&
			record.kind === 'operation-checkpoint' &&
			typeof record.payload === 'object' &&
			record.payload !== null
		) {
			const payload = record.payload as Record<string, unknown>
			if (typeof payload.binding === 'object' && payload.binding !== null) {
				const binding = payload.binding as Record<string, unknown>
				if (typeof binding.candidate === 'object' && binding.candidate !== null) {
					const candidate = binding.candidate as Record<string, unknown>
					if (malformed) delete candidate.treeSha
					else candidate.treeSha = 'corrupted-persisted-tree'
					tampered = true
				}
			}
		}
		for (const child of Object.values(record)) visit(child)
	}
	visit(value)
	return tampered
}

describe('authorization marker and persisted checkpoint integrity', () => {
	describe('tampered persisted binding', () => {
		const tamperedFixture = operationControlFixture('tampered checkpoint', { gate: true })
		test.each([
			{ disposition: 'approve' as const, malformed: false },
			{ disposition: 'reject' as const, malformed: false },
			{ disposition: 'approve' as const, malformed: true },
		])(
			'refuses a tampered persisted binding on reopen before $disposition writes (malformed=$malformed)',
			({ disposition, malformed }) =>
				tamperedFixture.run(async (f) => {
					try {
						const displayed = await createOperationCheckpoint({
							store: f.store,
							changeId: '1',
							operationId,
							candidateId: f.candidate.id,
							gateContext: f.gateContext,
						})
						await f.store.close()
						const persisted: unknown = JSON.parse(await readFile(f.filePath, 'utf8'))
						expect(tamperCheckpointBinding(persisted, displayed.checkpoint.id, malformed)).toBe(true)
						const token = (() => {
							const find = (node: unknown): Record<string, unknown> | null => {
								if (Array.isArray(node)) {
									for (const item of node) {
										const found = find(item)
										if (found) return found
									}
									return null
								}
								if (typeof node !== 'object' || node === null) return null
								const row = node as Record<string, unknown>
								if (row.id === displayed.checkpoint.id && row.kind === 'operation-checkpoint')
									return row
								for (const child of Object.values(row)) {
									const found = find(child)
									if (found) return found
								}
								return null
							}
							return find(persisted)
						})()
						expect(token?.payload).toMatchObject({ digest: displayed.checkpoint.digest })
						await writeFile(f.filePath, JSON.stringify(persisted))
						const reopened = await WorkflowStore.open({
							filePath: f.filePath,
							projectRoot: f.root,
							projectId: 'operation-admission-test',
						})
						stores.push(reopened)
						const tamperedBytes = await readFile(f.filePath)
						const persistedToken = await reopened.read(receiptSchema, displayed.checkpoint.id)
						expect(persistedToken?.payload.digest).toBe(displayed.checkpoint.digest)
						if (malformed)
							expect(
								(persistedToken?.payload.binding as { candidate: Record<string, unknown> }).candidate,
							).not.toHaveProperty('treeSha')
						else
							expect(
								(persistedToken?.payload.binding as { candidate: Record<string, unknown> }).candidate
									.treeSha,
							).toBe('corrupted-persisted-tree')
						const decide =
							disposition === 'approve'
								? approveOperationCheckpoint({
										store: reopened,
										changeId: '1',
										operationId,
										checkpointId: displayed.checkpoint.id,
										decidedBy: 'human',
									})
								: rejectOperationCheckpoint({
										store: reopened,
										changeId: '1',
										operationId,
										checkpointId: displayed.checkpoint.id,
										decidedBy: 'human',
									})
						await expect(decide).rejects.toThrow(/binding|malformed|candidate/i)
						expect(await readFile(f.filePath)).toEqual(tamperedBytes)
						expect(await reopened.readHistory(decisionSchema)).toEqual([])
						expect(await reopened.readHistory(receiptSchema)).not.toContainEqual(
							expect.objectContaining({
								kind: `operation-checkpoint-${disposition === 'approve' ? 'approved' : 'rejected'}`,
							}),
						)
						expect(await reopened.read(operationSchema, operationId)).toMatchObject({
							metadata: {
								approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' },
							},
							attemptCount: '1',
						})
					} finally {
						await f.store.close().catch(() => undefined)
					}
				}),
		)
	})

	controlTest(
		'real stored orphan approved marker remains held after reopen without changing bytes',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const orphan = {
					checkpointId: '10000000-0000-4000-8000-000000000099',
					digest: 'a'.repeat(64),
					disposition: 'approved',
					decisionId: '10000000-0000-4000-8000-000000000098',
				}
				const current = await f.store.read(operationSchema, operationId)
				await f.store.appendReceiptAndTransition(
					operationSchema,
					operationId,
					current!,
					receipt(f, 'operation-marker-tampered', operationId, {}),
					(operation) => ({ ...operation, metadata: { ...operation.metadata, approvalCheckpoint: orphan } }),
				)
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const before = await readFile(f.filePath)
				const selected = await selectStoredActionableOperation({
					store: reopened,
					changeId: '1',
					activeRevisionId: revisionId,
					operationId,
					expectedRevisionId: revisionId,
					expectedOperation: (await reopened.read(operationSchema, operationId))!,
					gateContext: { ...f.gateContext, gateId: '10000000-0000-4000-8000-000000000099' },
				})
				expect(selected.operation).toBeNull()
				expect(
					(await holds(reopened, (await reopened.read(operationSchema, operationId))!)).map(
						({ reason }) => reason,
					),
				).toContain('operation-approval')
				expect(await readFile(f.filePath)).toEqual(before)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	controlTest(
		'real display -> approve -> reopen clears only the exact backed hold and preserves unrelated holds',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const change = await f.store.read(changeSchema, '1')
				const slices = (await f.store.list(sliceSchema)).filter((slice) => slice.changeId === '1')
				const after = createRevisionSnapshot(
					change!,
					slices.map((slice) => (slice.id === '2' ? { ...slice, body: `${slice.body} revised` } : slice)),
				)
				const proposal = await admitRevisionProposal({
					store: f.store,
					changeId: '1',
					expectedRevisionId: revisionId,
					requestId: randomUUID(),
					after,
					directlyAffected: ['2'],
					crossAffected: [],
					existingWorkDisposition: 'preserve',
				})
				const initialHolds = await selection(f.store, f.operation, f.gateContext)
				expect(initialHolds).toMatchObject({
					operation: null,
					holds: [{ proposalId: proposal.proposal.id, reason: 'pending-revision-proposal' }],
				})
				expect((await holds(f.store, f.operation)).map(({ reason }) => reason)).toEqual([
					'pending-revision-proposal',
				])
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				expect(await f.store.read(receiptSchema, displayed.checkpoint.id)).toMatchObject({
					kind: 'operation-checkpoint',
					operationId,
					sourceId: f.operation.expectedSource,
					baseId: f.operation.expectedBase,
					payload: { digest: displayed.checkpoint.digest },
				})
				expect(await f.store.readHistory(receiptSchema)).toContainEqual(
					expect.objectContaining({
						kind: 'operation-checkpoint-displayed',
						payload: { checkpointId: displayed.checkpoint.id, digest: displayed.checkpoint.digest },
					}),
				)
				expect(displayed.operation.attemptCount).toBe('1')
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const beforeApproval = await reopened.read(operationSchema, operationId)
				expect((await holds(reopened, beforeApproval!)).map(({ reason }) => reason)).toEqual([
					'pending-revision-proposal',
					'operation-approval',
				])
				const approved = await approveOperationCheckpoint({
					store: reopened,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				const decisions = await reopened.readHistory(decisionSchema)
				expect(decisions).toMatchObject([
					{
						kind: 'operation-approved',
						checkpointId: displayed.checkpoint.id,
						digest: displayed.checkpoint.digest,
						disposition: 'approved',
						decidedBy: 'human',
						createdAt: approved.updatedAt,
					},
				])
				expect(await reopened.readHistory(receiptSchema)).toContainEqual(
					expect.objectContaining({
						kind: 'operation-checkpoint-approved',
						payload: {
							checkpointId: displayed.checkpoint.id,
							digest: displayed.checkpoint.digest,
							decisionId: decisions[0]!.id,
							feedback: null,
						},
					}),
				)
				expect(await reopened.read(operationSchema, operationId)).toEqual(approved)
				expect(approved.attemptCount).toBe('1')
				await reopened.close()
				const selectedStore = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(selectedStore)
				const current = await selectedStore.read(operationSchema, operationId)
				expect(current).toEqual(approved)
				expect(await selection(selectedStore, current!, f.gateContext)).toMatchObject({
					operation: null,
					holds: [{ reason: 'pending-revision-proposal' }],
				})
				expect((await holds(selectedStore, current!)).map(({ reason }) => reason)).toEqual([
					'pending-revision-proposal',
				])
				expect(current?.attemptCount).toBe('1')
				expect(await selectedStore.list(proposalSchema)).toEqual([proposal.proposal])
				expect(await selectedStore.readHistory(decisionSchema)).toEqual(decisions)
				expect(
					(await selectedStore.readHistory(receiptSchema)).filter(
						(row) => row.kind === 'operation-checkpoint-approved',
					),
				).toHaveLength(1)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	describe.each([
		'missing-checkpoint',
		'missing-decision',
		'missing-display-receipt',
		'missing-decision-receipt',
		'foreign-decision-receipt',
		'wrong-source-receipt',
		'wrong-decision-checkpoint',
		'wrong-decision-digest',
		'foreign-checkpoint-operation',
		'foreign-checkpoint-revision',
		'tampered-checkpoint-binding',
		'extra-foreign-decision-receipt',
	] as const)('approved marker %s persisted checkpoint integrity', (corruption) => {
		let f: Fixture, displayed: Awaited<ReturnType<typeof createOperationCheckpoint>>, approved: OperationRecord
		const native = operationControlFixture('native producer/Gate', { gate: true })
		beforeEach(async () => {
			f = native.get()
		})
		beforeEach(async () => {
			displayed = await prerequisite('exact checkpoint display', () =>
				createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				}),
			)
		})
		beforeEach(async () => {
			approved = await prerequisite('exact human checkpoint approval', () =>
				approveOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			)
		})
		test('holds after real-store reopen and produces zero effects', async () => {
			try {
				await f.store.close()
				const persisted: unknown = JSON.parse(await readFile(f.filePath, 'utf8'))
				const locate = (
					node: unknown,
					predicate: (record: Record<string, unknown>) => boolean,
				): Record<string, unknown> | null => {
					if (Array.isArray(node)) {
						for (const item of node) {
							const found = locate(item, predicate)
							if (found) return found
						}
						return null
					}
					if (!isPlainRecord(node)) return null
					if (predicate(node)) return node
					for (const child of Object.values(node)) {
						const found = locate(child, predicate)
						if (found) return found
					}
					return null
				}
				const approvedMarker = approved.metadata.approvalCheckpoint as { decisionId: string }
				const decision = locate(persisted, (row) => row.id === approvedMarker.decisionId)
				const decisionReceipt = locate(
					persisted,
					(row) => row.kind === 'operation-checkpoint-approved' && row.operationId === operationId,
				)
				const checkpoint = locate(
					persisted,
					(row) => row.id === displayed.checkpoint.id && row.kind === 'operation-checkpoint',
				)
				const displayReceipt = locate(
					persisted,
					(row) => row.kind === 'operation-checkpoint-displayed' && row.operationId === operationId,
				)
				expect(decision).not.toBeNull()
				expect(decisionReceipt).not.toBeNull()
				expect(checkpoint).not.toBeNull()
				expect(displayReceipt).not.toBeNull()
				if (corruption === 'missing-checkpoint') removeRecord(persisted, checkpoint!)
				if (corruption === 'missing-decision') removeRecord(persisted, decision!)
				if (corruption === 'missing-display-receipt') removeRecord(persisted, displayReceipt!)
				if (corruption === 'missing-decision-receipt') removeRecord(persisted, decisionReceipt!)
				if (corruption === 'foreign-decision-receipt') decisionReceipt!.changeId = '9'
				if (corruption === 'wrong-source-receipt') decisionReceipt!.sourceId = 'foreign-source'
				if (corruption === 'wrong-decision-checkpoint')
					decision!.checkpointId = '10000000-0000-4000-8000-000000000099'
				if (corruption === 'wrong-decision-digest') decision!.digest = 'f'.repeat(64)
				if (corruption === 'foreign-checkpoint-operation')
					((checkpoint!.payload as Record<string, unknown>).binding as Record<string, unknown>).operation = {
						...(((checkpoint!.payload as Record<string, unknown>).binding as Record<string, unknown>)
							.operation as Record<string, unknown>),
						id: '10000000-0000-4000-8000-000000000099',
					}
				if (corruption === 'foreign-checkpoint-revision')
					((checkpoint!.payload as Record<string, unknown>).binding as Record<string, unknown>).operation = {
						...(((checkpoint!.payload as Record<string, unknown>).binding as Record<string, unknown>)
							.operation as Record<string, unknown>),
						revisionId: '10000000-0000-4000-8000-000000000099',
					}
				if (corruption === 'tampered-checkpoint-binding')
					((checkpoint!.payload as Record<string, unknown>).binding as Record<string, unknown>).operation = {
						...(((checkpoint!.payload as Record<string, unknown>).binding as Record<string, unknown>)
							.operation as Record<string, unknown>),
						expectedBase: 'foreign-base',
					}
				if (corruption === 'extra-foreign-decision-receipt') {
					const storeTables = persisted as Record<string, unknown>
					const receiptTable = storeTables.trowelReceipt as Record<string, unknown>
					expect(receiptTable).toBeDefined()
					const foreignReceiptId = randomUUID()
					receiptTable[foreignReceiptId] = { ...decisionReceipt!, id: foreignReceiptId, changeId: '9' }
				}
				await writeFile(f.filePath, JSON.stringify(persisted))
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const before = await readFile(f.filePath)
				const actual = await reopened.read(operationSchema, operationId)
				expect(actual).toMatchObject({
					metadata: { approvalCheckpoint: { disposition: 'approved' } },
					attemptCount: '1',
				})
				const selected = await selectStoredActionableOperation({
					store: reopened,
					changeId: '1',
					activeRevisionId: revisionId,
					operationId,
					expectedRevisionId: revisionId,
					expectedOperation: actual!,
					gateContext: f.gateContext,
				})
				expect(selected.operation).toBeNull()
				expect((await holds(reopened, actual!)).map(({ reason }) => reason)).toContain('operation-approval')
				expect(await readFile(f.filePath)).toEqual(before)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		})
	})

	controlTest(
		'a mixed approved/rejected decision chain cannot clear a real approved marker',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const approved = await approveOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				const rejectedDecision = {
					id: randomUUID(),
					changeId: '1',
					kind: 'operation-rejected',
					checkpointId: displayed.checkpoint.id,
					digest: displayed.checkpoint.digest,
					disposition: 'rejected',
					decidedBy: 'human',
					createdAt: '2026-01-02T00:00:00.000Z',
				}
				await f.store.insertImmutable(decisionSchema, rejectedDecision)
				await f.store.insertImmutable(
					receiptSchema,
					receipt(f, 'operation-checkpoint-rejected', operationId, {
						checkpointId: displayed.checkpoint.id,
						digest: displayed.checkpoint.digest,
						decisionId: rejectedDecision.id,
						feedback: null,
					}),
				)
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const before = await readFile(f.filePath)
				const current = await reopened.read(operationSchema, operationId)
				expect(current).toEqual(approved)
				expect((await selection(reopened, current!, f.gateContext)).operation).toBeNull()
				expect((await holds(reopened, current!)).map(({ reason }) => reason)).toContain('operation-approval')
				expect(await readFile(f.filePath)).toEqual(before)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	phasedControlTest(
		'a foreign-Change Decision for the same checkpoint holds the approved marker after reopen',
		async function* (f) {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				yield 'checkpoint display'
				await approveOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				yield 'human approval'
				await f.store.insertImmutable(decisionSchema, {
					id: randomUUID(),
					changeId: '9',
					kind: 'operation-rejected',
					checkpointId: displayed.checkpoint.id,
					digest: displayed.checkpoint.digest,
					disposition: 'rejected',
					decidedBy: 'human',
					createdAt: '2026-01-02T00:00:00.000Z',
				})
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const before = await readFile(f.filePath)
				const current = await reopened.read(operationSchema, operationId)
				expect(await reopened.readHistory(decisionSchema)).toHaveLength(2)
				expect((await selection(reopened, current!, f.gateContext)).operation).toBeNull()
				expect((await holds(reopened, current!)).map(({ reason }) => reason)).toContain('operation-approval')
				expect(await readFile(f.filePath)).toEqual(before)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	phasedControlTest('an unrelated foreign Decision does not block the exact approved chain', async function* (f) {
		try {
			const displayed = await createOperationCheckpoint({
				store: f.store,
				changeId: '1',
				operationId,
				candidateId: f.candidate.id,
				gateContext: f.gateContext,
			})
			yield 'checkpoint display'
			await approveOperationCheckpoint({
				store: f.store,
				changeId: '1',
				operationId,
				checkpointId: displayed.checkpoint.id,
				decidedBy: 'human',
			})
			yield 'human approval'
			await f.store.insertImmutable(decisionSchema, {
				id: randomUUID(),
				changeId: '9',
				kind: 'operation-rejected',
				checkpointId: '10000000-0000-4000-8000-000000000099',
				digest: 'f'.repeat(64),
				disposition: 'rejected',
				decidedBy: 'human',
				createdAt: '2026-01-02T00:00:00.000Z',
			})
			await f.store.close()
			const reopened = await WorkflowStore.open({
				filePath: f.filePath,
				projectRoot: f.root,
				projectId: 'operation-admission-test',
			})
			stores.push(reopened)
			const before = await readFile(f.filePath)
			const current = await reopened.read(operationSchema, operationId)
			expect(await reopened.readHistory(decisionSchema)).toHaveLength(2)
			expect(await selection(reopened, current!, f.gateContext)).toMatchObject({ operation: current, holds: [] })
			expect(await readFile(f.filePath)).toEqual(before)
		} finally {
			await f.store.close().catch(() => undefined)
		}
	})

	controlTest(
		'a receipt that pairs the approved decision id with a foreign checkpoint cannot clear a real approved marker',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const approved = await approveOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				const marker = approved.metadata.approvalCheckpoint as { decisionId: string }
				const decisionReceipt = (await f.store.readHistory(receiptSchema)).find(
					(row) => row.kind === 'operation-checkpoint-approved',
				)!
				const beforeReceipt = await f.store.read(operationSchema, operationId)
				await f.store.appendReceiptAndTransition(
					operationSchema,
					operationId,
					beforeReceipt!,
					receipt(f, 'foreign-decision-receipt', operationId, {
						checkpointId: '10000000-0000-4000-8000-000000000099',
						digest: displayed.checkpoint.digest,
						decisionId: marker.decisionId,
						feedback: null,
					}),
					(operation) => ({ ...operation, metadata: { ...operation.metadata, unrelated: 'preserve' } }),
				)
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const before = await readFile(f.filePath)
				const current = await reopened.read(operationSchema, operationId)
				expect(decisionReceipt.payload.decisionId).toBe(marker.decisionId)
				expect(current).toMatchObject({
					metadata: { unrelated: 'preserve', approvalCheckpoint: { disposition: 'approved' } },
				})
				expect((await selection(reopened, current!, f.gateContext)).operation).toBeNull()
				expect((await holds(reopened, current!)).map(({ reason }) => reason)).toContain('operation-approval')
				expect(await readFile(f.filePath)).toEqual(before)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)
})

function isPlainRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value)
}
function removeRecord(root: unknown, target: Record<string, unknown>): void {
	if (Array.isArray(root)) {
		const index = root.indexOf(target)
		if (index >= 0) {
			root.splice(index, 1)
			return
		}
		for (const item of root) removeRecord(item, target)
		return
	}
	if (!isPlainRecord(root)) return
	for (const [key, child] of Object.entries(root))
		if (child === target) {
			delete root[key]
			return
		} else removeRecord(child, target)
}

describe('durable operation checkpoints and human controls', () => {
	controlTest(
		'checkpoint and decision survive close/reopen, preserve unrelated proposal/resource holds, and never consume attempts',
		{ gate: true, proposal: true },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				expect(displayed.checkpoint).toMatchObject({
					id: expect.any(String),
					digest: expect.stringMatching(/^[0-9a-f]{64}$/),
					approvable: true,
					candidateId: f.candidate.id,
				})
				expect(await f.store.read(receiptSchema, displayed.checkpoint.id)).toMatchObject({
					kind: 'operation-checkpoint',
					operationId,
					sourceId: f.operation.expectedSource,
					baseId: f.operation.expectedBase,
					payload: { digest: displayed.checkpoint.digest },
				})
				expect((await holds(f.store, displayed.operation)).map((row) => row.reason)).toContain(
					'operation-approval',
				)
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				try {
					const approved = await approveOperationCheckpoint({
						store: reopened,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					})
					expect(approved).toMatchObject({
						attemptCount: '1',
						desiredControl: 'running',
						metadata: { approvalCheckpoint: { disposition: 'approved' } },
					})
					expect(await reopened.readHistory(decisionSchema)).toEqual([
						expect.objectContaining({
							kind: 'operation-approved',
							checkpointId: displayed.checkpoint.id,
							digest: displayed.checkpoint.digest,
							decidedBy: 'human',
						}),
					])
					expect(await reopened.readHistory(receiptSchema)).toContainEqual(
						expect.objectContaining({
							kind: 'operation-checkpoint-approved',
							payload: expect.objectContaining({
								checkpointId: displayed.checkpoint.id,
								digest: displayed.checkpoint.digest,
								feedback: null,
							}),
						}),
					)
					expect(await reopened.read(operationSchema, operationId)).toEqual(approved)
					expect((await holds(reopened, approved)).map((row) => row.reason)).not.toContain(
						'operation-approval',
					)
					expect(await reopened.read(resourceSchema, f.resourceId)).toMatchObject({ state: 'released' })
					expect(await reopened.list(proposalSchema)).toHaveLength(1)
					await expect(
						approveOperationCheckpoint({
							store: reopened,
							changeId: '1',
							operationId,
							checkpointId: displayed.checkpoint.id,
							decidedBy: 'human',
						}),
					).rejects.toThrow()
					expect(await reopened.readHistory(decisionSchema)).toHaveLength(1)
				} finally {
					await reopened.close()
				}
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	controlTest(
		'reject records optional feedback exactly and leaves operation held without proposing repair',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const feedback = 'Please address this exact issue.'
				const rejected = await rejectOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
					feedback,
				})
				expect(rejected.metadata.approvalCheckpoint).toMatchObject({ disposition: 'rejected', feedback })
				expect((await holds(f.store, rejected)).map((row) => row.reason)).toContain('operation-approval')
				expect(await f.store.readHistory(decisionSchema)).toMatchObject([
					{ kind: 'operation-rejected', disposition: 'rejected' },
				])
				expect(await f.store.readHistory(receiptSchema)).toContainEqual(
					expect.objectContaining({
						kind: 'operation-checkpoint-rejected',
						payload: expect.objectContaining({
							checkpointId: displayed.checkpoint.id,
							digest: displayed.checkpoint.digest,
							feedback,
						}),
					}),
				)
				expect(await f.store.list(executionSchema)).toHaveLength(2)
			} finally {
				await f.store.close()
			}
		},
	)

	controlTest(
		'stale foreign checkpoint, changed candidate, or absent gate evidence makes zero decision writes',
		{ gate: false, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				expect(displayed.checkpoint.approvable).toBe(false)
				const before = await readFile(f.filePath)
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '9',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow()
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: '10000000-0000-4000-8000-000000000099',
						decidedBy: 'human',
					}),
				).rejects.toThrow()
				expect(await readFile(f.filePath)).toEqual(before)
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/verification evidence/i)
				expect(await f.store.readHistory(decisionSchema)).toEqual([])
				expect(await readFile(f.filePath)).toEqual(before)
			} finally {
				await f.store.close()
			}
		},
	)

	controlTest(
		'newer Candidate and changed durable control invalidate the displayed checkpoint without control effects',
		{ gate: true, proposal: true },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const newer = {
					...f.candidate,
					id: randomUUID(),
					createdAt: new Date(Date.parse(f.candidate.createdAt) + 2_000).toISOString(),
				}
				await f.store.insertImmutable(candidateSchema, newer)
				const producerReceipt = (await f.store.readHistory(receiptSchema)).find(
					(row) => row.kind === 'candidate-admitted',
				)
				expect(producerReceipt).toBeDefined()
				const newCandidateReceipt = {
					...producerReceipt!,
					id: randomUUID(),
					createdAt: new Date(Date.parse(producerReceipt!.createdAt) + 2_000).toISOString(),
					payload: { ...producerReceipt!.payload, candidateId: newer.id },
				}
				await f.store.insertImmutable(receiptSchema, newCandidateReceipt)
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/latest persisted Candidate/)
				expect(await f.store.readHistory(decisionSchema)).toEqual([])
			} finally {
				await f.store.close()
			}
		},
	)

	describe('redisplay persists a fresh token and makes the prior token stale', () => {
		let f: Fixture,
			first: Awaited<ReturnType<typeof createOperationCheckpoint>>,
			second: Awaited<ReturnType<typeof createOperationCheckpoint>>
		const native = operationControlFixture('redisplay native producer/Gate', { gate: true })
		beforeEach(async () => {
			f = native.get()
		})
		beforeEach(async () => {
			first = await prerequisite('first checkpoint display', () =>
				createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				}),
			)
		})
		beforeEach(async () => {
			second = await prerequisite('fresh checkpoint redisplay', () =>
				createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				}),
			)
		})
		beforeEach(async () => {
			expect(second.checkpoint.id).not.toBe(first.checkpoint.id)
			expect(second.checkpoint.digest).toBe(first.checkpoint.digest)
			expect(await f.store.read(receiptSchema, first.checkpoint.id)).not.toBeNull()
			expect(await f.store.read(receiptSchema, second.checkpoint.id)).not.toBeNull()
			await prerequisite('prior checkpoint refusal', async () => {
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: first.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/stale/i)
			})
			expect(await f.store.readHistory(decisionSchema)).toEqual([])
		})
		test('only the current exact token authorizes a decision', async () => {
			const approved = await prerequisite('redisplayed checkpoint approval', () =>
				approveOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					checkpointId: second.checkpoint.id,
					decidedBy: 'human',
				}),
			)
			expect(approved.metadata.approvalCheckpoint).toMatchObject({
				checkpointId: second.checkpoint.id,
				disposition: 'approved',
			})
			expect(await f.store.readHistory(decisionSchema)).toHaveLength(1)
		})
	})

	controlTest(
		'changed foreign operation metadata invalidates the checkpoint digest',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const current = await f.store.read(operationSchema, operationId)
				expect(current).not.toBeNull()
				await f.store.appendReceiptAndTransition(
					operationSchema,
					operationId,
					current!,
					receipt(f, 'operation-metadata-changed', operationId, {}),
					(operation) => ({
						...operation,
						metadata: { ...operation.metadata, ownerPolicy: 'changed' },
						updatedAt: '2026-01-02T00:00:00.000Z',
					}),
				)
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/differs|binding changed/i)
				expect(await f.store.readHistory(decisionSchema)).toEqual([])
				const saved = await f.store.read(operationSchema, operationId)
				expect(saved).toMatchObject({
					metadata: { ownerPolicy: 'changed', approvalCheckpoint: { disposition: 'pending' } },
				})
			} finally {
				await f.store.close()
			}
		},
	)

	controlTest(
		'changed durable control invalidates the displayed checkpoint without decision writes',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const current = await f.store.read(operationSchema, operationId)
				expect(current).not.toBeNull()
				await f.store.appendReceiptAndTransition(
					operationSchema,
					operationId,
					current!,
					receipt(f, 'operation-control-changed', operationId, {}),
					(operation) => ({ ...operation, desiredControl: 'stopping' as const }),
				)
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/control\/status changed|differs/i)
				expect(await f.store.readHistory(decisionSchema)).toEqual([])
				expect(await f.store.read(operationSchema, operationId)).toMatchObject({
					desiredControl: 'stopping',
					attemptCount: '1',
				})
			} finally {
				await f.store.close()
			}
		},
	)

	controlTest(
		'tampered persisted checkpoint digest is rejected after reopen',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				await f.store.close()
				const persisted: unknown = JSON.parse(await readFile(f.filePath, 'utf8'))
				let tampered = false
				const visit = (value: unknown): void => {
					if (Array.isArray(value)) {
						for (const item of value) visit(item)
						return
					}
					if (typeof value !== 'object' || value === null) return
					const row = value as Record<string, unknown>
					if (
						row.id === displayed.checkpoint.id &&
						row.kind === 'operation-checkpoint' &&
						typeof row.payload === 'object' &&
						row.payload !== null
					) {
						;(row.payload as Record<string, unknown>).digest = '0'.repeat(64)
						tampered = true
					}
					for (const child of Object.values(row)) visit(child)
				}
				visit(persisted)
				expect(tampered).toBe(true)
				await writeFile(f.filePath, JSON.stringify(persisted))
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const tamperedBytes = await readFile(f.filePath)
				await expect(
					approveOperationCheckpoint({
						store: reopened,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/stale/i)
				expect(await readFile(f.filePath)).toEqual(tamperedBytes)
				expect(await reopened.readHistory(decisionSchema)).toEqual([])
				expect(await reopened.readHistory(receiptSchema)).not.toContainEqual(
					expect.objectContaining({ kind: 'operation-checkpoint-approved' }),
				)
				expect(await reopened.read(operationSchema, operationId)).toMatchObject({
					metadata: { approvalCheckpoint: { digest: displayed.checkpoint.digest, disposition: 'pending' } },
				})
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	controlTest(
		'reject without feedback survives close/reopen and preserves its hold',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				await f.store.close()
				const reopened = await WorkflowStore.open({
					filePath: f.filePath,
					projectRoot: f.root,
					projectId: 'operation-admission-test',
				})
				stores.push(reopened)
				const rejected = await rejectOperationCheckpoint({
					store: reopened,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				expect(rejected.metadata.approvalCheckpoint).toMatchObject({
					checkpointId: displayed.checkpoint.id,
					disposition: 'rejected',
				})
				expect(rejected.metadata.approvalCheckpoint).not.toHaveProperty('feedback')
				expect((await holds(reopened, rejected)).map((row) => row.reason)).toContain('operation-approval')
				expect(await reopened.readHistory(receiptSchema)).toContainEqual(
					expect.objectContaining({
						kind: 'operation-checkpoint-rejected',
						payload: expect.objectContaining({
							checkpointId: displayed.checkpoint.id,
							digest: displayed.checkpoint.digest,
							decisionId: expect.any(String),
							feedback: null,
						}),
					}),
				)
			} finally {
				await f.store.close().catch(() => undefined)
			}
		},
	)

	controlTest(
		'failed decision transition rolls back decision, receipt, and operation writes',
		{ gate: true, proposal: false },
		async (f) => {
			try {
				const displayed = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId,
					candidateId: f.candidate.id,
					gateContext: f.gateContext,
				})
				const before = await readFile(f.filePath)
				const originalTransition = f.store.appendReceiptAndTransition.bind(f.store) as unknown as (
					schema: typeof operationSchema,
					id: string,
					expected: OperationRecord,
					receiptRecord: ReceiptRecord,
					admit: (current: OperationRecord) => OperationRecord,
				) => Promise<OperationRecord>
				const injectable = f.store as unknown as { appendReceiptAndTransition: typeof originalTransition }
				injectable.appendReceiptAndTransition = (schema, id, expected, receiptRecord, _admit) =>
					originalTransition(schema, id, expected, receiptRecord, () => {
						throw new Error('injected transition callback failure')
					})
				await expect(
					approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/injected transition callback failure/)
				expect(await readFile(f.filePath)).toEqual(before)
				expect(await f.store.readHistory(decisionSchema)).toEqual([])
				expect(await f.store.readHistory(receiptSchema)).not.toContainEqual(
					expect.objectContaining({ kind: 'operation-checkpoint-approved' }),
				)
				expect(await f.store.read(operationSchema, operationId)).toMatchObject({
					metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
				})
				expect(await f.store.readHistory(receiptSchema)).toContainEqual(
					expect.objectContaining({
						kind: 'operation-checkpoint-displayed',
						payload: { checkpointId: displayed.checkpoint.id, digest: displayed.checkpoint.digest },
					}),
				)
			} finally {
				await f.store.close()
			}
		},
	)
})
