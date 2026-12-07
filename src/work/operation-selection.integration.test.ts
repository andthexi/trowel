import { randomUUID } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import {
	changeSchema,
	decisionSchema,
	findingSchema,
	gateSchema,
	receiptSchema,
	resourceSchema,
} from '../storages/models.ts'
import type { createOperationControlFixture } from '../test-utils/operation-control-fixtures.ts'
import { operationControlFixture, operationControlTest } from '../test-utils/operation-control-test.ts'
import { exec } from '../utils/shell.ts'
import { runCandidateGates } from './gates.ts'
import {
	approveOperationCheckpoint,
	createOperationCheckpoint,
	selectAcceptedSliceIds,
	selectStoredActionableOperation,
} from './operations.ts'

describe('authoritative current Operation selection', () => {
	const fixtures: Awaited<ReturnType<typeof createOperationControlFixture>>[] = []
	afterEach(async () => {
		await Promise.all(fixtures.splice(0).map((fixture) => fixture.close().catch(() => undefined)))
	})

	async function approve(fixture: Awaited<ReturnType<typeof createOperationControlFixture>>) {
		const displayed = await createOperationCheckpoint({
			store: fixture.store,
			changeId: '1',
			operationId: fixture.operation.id,
			candidateId: fixture.candidate.id,
			gateContext: fixture.gateContext,
		})
		expect(displayed.checkpoint.approvable).toBe(true)
		return approveOperationCheckpoint({
			store: fixture.store,
			changeId: '1',
			operationId: fixture.operation.id,
			checkpointId: displayed.checkpoint.id,
			decidedBy: 'human',
		})
	}

	function selection(
		fixture: Awaited<ReturnType<typeof createOperationControlFixture>>,
		expectedOperation: Awaited<ReturnType<typeof approve>>,
	) {
		return selectStoredActionableOperation({
			store: fixture.store,
			changeId: '1',
			activeRevisionId: fixture.operation.revisionId,
			operationId: fixture.operation.id,
			expectedRevisionId: fixture.operation.revisionId,
			expectedOperation,
			sliceScope: {
				changeId: '1',
				revisionId: fixture.operation.revisionId,
				graph: [{ id: '2', blockedBy: [] }],
			},
			gateContext: fixture.gateContext,
		})
	}

	describe('current approved selection read-only contract', () => {
		let preparationStarted: number
		beforeEach(() => {
			preparationStarted = performance.now()
		})
		const native = operationControlFixture('current approved selection', { gate: true })
		let fixture: Awaited<ReturnType<typeof createOperationControlFixture>>
		let approved: Awaited<ReturnType<typeof approve>>
		beforeEach(() =>
			native.run(async () => {
				fixture = native.get()
				expect(
					performance.now() - preparationStarted,
					'Native selector prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
				const started = performance.now()
				approved = await approve(fixture)
				expect(
					performance.now() - started,
					'Checkpoint/approval prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		test('selects a current approved Operation without changing authoritative store bytes', () =>
			native.run(async () => {
				const bytes = await readFile(fixture.filePath)
				const selected = await selection(fixture, approved)
				expect(selected).toEqual({ operation: approved, holds: [] })
				expect(await readFile(fixture.filePath)).toEqual(bytes)
			}))
	})

	operationControlTest(
		'holds a genuinely approved Operation after an authentic Change close transition',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const change = await fixture.store.read(changeSchema, '1')
			expect(change?.closedAt).toBeNull()
			const closedAt = new Date().toISOString()
			await fixture.store.appendReceiptAndTransition(
				changeSchema,
				'1',
				change!,
				{
					id: randomUUID(),
					changeId: '1',
					operationId: null,
					kind: 'change-closed',
					sourceId: null,
					baseId: null,
					payload: { closedAt },
					createdAt: closedAt,
				},
				(current) => ({ ...current, closedAt }),
			)
			const bytes = await readFile(fixture.filePath)

			const selected = await selection(fixture, approved)

			expect(selected.operation).toBeNull()
			expect(selected.holds).toContainEqual(
				expect.objectContaining({ operationId: fixture.operation.id, reason: 'operation-status' }),
			)
			expect(await fixture.store.read(changeSchema, '1')).toMatchObject({ closedAt })
			expect(await fixture.store.readHistory(decisionSchema)).toHaveLength(1)
			expect(await readFile(fixture.filePath)).toEqual(bytes)
			expect(await fixture.store.readHistory(receiptSchema)).toContainEqual(
				expect.objectContaining({ kind: 'change-closed', payload: { closedAt } }),
			)
		},
	)

	let laterGateApproved: Awaited<ReturnType<typeof approve>>
	operationControlTest(
		'holds an approved Operation after a later real failed Gate for its Candidate phase',
		{ gate: true },
		async (fixture) => {
			const configPath = path.join(fixture.root, '.trowel', 'config.json')
			const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
			config.work.gate = ['exit 9']
			await writeFile(configPath, JSON.stringify(config))
			const laterGate = await runCandidateGates({
				store: fixture.store,
				projectRoot: fixture.root,
				workspace: fixture.gateContext.workspace,
				candidateId: fixture.candidate.id,
				attemptId: fixture.gateContext.attemptId,
				step: fixture.gateContext.step,
			})
			expect(laterGate.gate.status).toBe('failed')
			const failed = (await fixture.store.list(gateSchema)).find((gate) => gate.id === laterGate.gate.id)
			expect(failed).toMatchObject({
				candidateId: fixture.candidate.id,
				step: fixture.gateContext.step,
				status: 'failed',
				policy: ['exit 9'],
			})
			const bytes = await readFile(fixture.filePath)

			const selected = await selection(fixture, laterGateApproved)

			expect(selected.operation).toBeNull()
			expect(selected.holds).toContainEqual(
				expect.objectContaining({ operationId: fixture.operation.id, reason: 'operation-approval' }),
			)
			expect(await fixture.store.readHistory(decisionSchema)).toHaveLength(1)
			expect(await readFile(fixture.filePath)).toEqual(bytes)
		},
		[
			async (fixture) => {
				laterGateApproved = await approve(fixture)
			},
		],
	)

	for (const { name, copiedInput, drift } of [
		{
			name: 'workspace source',
			copiedInput: false,
			drift: async (fixture: Awaited<ReturnType<typeof createOperationControlFixture>>) =>
				writeFile(path.join(fixture.gateContext.workspace, 'README.md'), 'selector source drift\n'),
		},
		{
			name: 'copied input',
			copiedInput: true,
			drift: async (fixture: Awaited<ReturnType<typeof createOperationControlFixture>>) =>
				writeFile(path.join(fixture.gateContext.workspace, 'verification-input.txt'), 'selector input drift\n'),
		},
	])
		operationControlTest(
			`holds an approved Operation after current ${name} drift`,
			{ gate: true, copiedInput },
			async (fixture) => {
				const approved = await approve(fixture)
				await drift(fixture)
				const bytes = await readFile(fixture.filePath)

				const selected = await selection(fixture, approved)

				expect(selected.operation).toBeNull()
				expect(selected.holds).toContainEqual(
					expect.objectContaining({ operationId: fixture.operation.id, reason: 'operation-approval' }),
				)
				expect(await fixture.store.readHistory(decisionSchema)).toHaveLength(1)
				expect(await readFile(fixture.filePath)).toEqual(bytes)
			},
		)

	operationControlTest(
		'holds an approved Operation after workspace HEAD advances',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const previousHead = await exec('git', ['-C', fixture.gateContext.workspace, 'rev-parse', 'HEAD'])
			await writeFile(
				path.join(fixture.gateContext.workspace, 'README.md'),
				'committed source drift after approval\n',
			)
			await exec('git', ['-C', fixture.gateContext.workspace, 'add', 'README.md'])
			await exec('git', [
				'-C',
				fixture.gateContext.workspace,
				'commit',
				'-q',
				'-m',
				'selector fixture source drift',
			])
			const currentHead = await exec('git', ['-C', fixture.gateContext.workspace, 'rev-parse', 'HEAD'])
			expect(currentHead.stdout.trim()).not.toBe(previousHead.stdout.trim())
			const bytes = await readFile(fixture.filePath)
			const selected = await selection(fixture, approved)
			expect(selected.operation).toBeNull()
			expect(selected.holds).toContainEqual(expect.objectContaining({ reason: 'operation-approval' }))
			expect(await readFile(fixture.filePath)).toEqual(bytes)
		},
	)

	operationControlTest(
		'holds when project selection switches only the authoritative store path',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const configPath = path.join(fixture.root, '.trowel', 'config.json')
			const config = JSON.parse(await readFile(configPath, 'utf8')) as { storage: { path: string } }
			config.storage.path = path.join(fixture.storageRoot, 'replacement.json')
			await writeFile(configPath, JSON.stringify(config))
			const bytes = await readFile(fixture.filePath)

			const selected = await selection(fixture, approved)

			expect(selected.operation).toBeNull()
			expect(selected.holds).toContainEqual(expect.objectContaining({ reason: 'operation-approval' }))
			expect(await fixture.store.readHistory(decisionSchema)).toHaveLength(1)
			expect(await readFile(fixture.filePath)).toEqual(bytes)
		},
	)

	operationControlTest(
		'wrong host-selected Candidate, Gate, Attempt, project or workspace never selects',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const cases = [
				{ label: 'Candidate', context: { ...fixture.gateContext, candidateId: randomUUID() } },
				{ label: 'Gate', context: { ...fixture.gateContext, gateId: randomUUID() } },
				{ label: 'Attempt', context: { ...fixture.gateContext, attemptId: randomUUID() } },
				{ label: 'phase', context: { ...fixture.gateContext, step: 'repair' as const } },
				{ label: 'project', context: { ...fixture.gateContext, projectRoot: fixture.storageRoot } },
				{ label: 'workspace', context: { ...fixture.gateContext, workspace: fixture.root } },
			]
			for (const { label, context } of cases) {
				const result = await selectStoredActionableOperation({
					store: fixture.store,
					changeId: '1',
					activeRevisionId: fixture.operation.revisionId,
					operationId: fixture.operation.id,
					expectedRevisionId: fixture.operation.revisionId,
					expectedOperation: approved,
					sliceScope: {
						changeId: '1',
						revisionId: fixture.operation.revisionId,
						graph: [{ id: '2', blockedBy: [] }],
					},
					gateContext: context,
				})
				expect(result.operation, `${label} context`).toBeNull()
			}
			const wrongRevisionId = randomUUID()
			const wrongRevision = await selectStoredActionableOperation({
				store: fixture.store,
				changeId: '1',
				activeRevisionId: wrongRevisionId,
				operationId: fixture.operation.id,
				expectedRevisionId: wrongRevisionId,
				expectedOperation: approved,
				sliceScope: {
					changeId: '1',
					revisionId: fixture.operation.revisionId,
					graph: [{ id: '2', blockedBy: [] }],
				},
				gateContext: fixture.gateContext,
			})
			expect(wrongRevision.operation).toBeNull()
			expect(wrongRevision.holds).toEqual(
				expect.arrayContaining([expect.objectContaining({ reason: 'stale-revision' })]),
			)
		},
	)

	operationControlTest(
		'holds rather than throwing when current blocker graph is malformed',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const graph = {
				changeId: '1',
				revisionId: fixture.operation.revisionId,
				graph: [{ id: '2', blockedBy: ['missing'] }],
			}
			const before = await readFile(fixture.filePath)
			await expect(
				selectStoredActionableOperation({
					store: fixture.store,
					changeId: '1',
					activeRevisionId: fixture.operation.revisionId,
					operationId: fixture.operation.id,
					expectedRevisionId: fixture.operation.revisionId,
					expectedOperation: approved,
					sliceScope: graph,
					gateContext: fixture.gateContext,
				}),
			).resolves.toMatchObject({
				operation: null,
				holds: expect.arrayContaining([expect.objectContaining({ reason: 'invalid-scope' })]),
			})
			expect(await readFile(fixture.filePath)).toEqual(before)
		},
	)

	operationControlTest(
		'holds authority drift injected during the final selector Gate read',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const bytes = await readFile(fixture.filePath)
			const originalRead = fixture.store.read.bind(fixture.store)
			let finalGateRead = false
			let selectorGateReads = 0
			fixture.store.read = (async (schema, id) => {
				if (schema === gateSchema && id === fixture.gateContext.gateId) {
					if (new Error().stack?.includes('operations.ts')) selectorGateReads += 1
					if (selectorGateReads === 3) {
						finalGateRead = true
						const configPath = path.join(fixture.root, '.trowel', 'config.json')
						const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
						config.work.gate = ['exit 9']
						await writeFile(configPath, JSON.stringify(config))
					}
				}
				return originalRead(schema, id)
			}) as typeof fixture.store.read
			try {
				const selected = await selection(fixture, approved)
				expect(finalGateRead).toBe(true)
				expect(selected.operation).toBeNull()
				expect(selected.holds).toContainEqual(expect.objectContaining({ reason: 'operation-approval' }))
			} finally {
				fixture.store.read = originalRead
			}
			expect(await readFile(fixture.filePath)).toEqual(bytes)
			expect(await fixture.store.readHistory(decisionSchema)).toHaveLength(1)
		},
	)

	operationControlTest(
		'returns a current Gate failure as holds without throwing',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const bytes = await readFile(fixture.filePath)
			const originalRead = fixture.store.read.bind(fixture.store)
			fixture.store.read = (async (schema, id) => {
				if (schema === gateSchema && id === fixture.gateContext.gateId)
					throw new Error('Injected current Gate read failure')
				return originalRead(schema, id)
			}) as typeof fixture.store.read
			try {
				const selected = await selection(fixture, approved)
				expect(selected.operation).toBeNull()
				expect(selected.holds).toContainEqual(expect.objectContaining({ reason: 'operation-approval' }))
			} finally {
				fixture.store.read = originalRead
			}
			expect(await readFile(fixture.filePath)).toEqual(bytes)
			expect(approved.metadata.approvalCheckpoint).toMatchObject({ disposition: 'approved' })
		},
	)

	operationControlTest(
		'preserves existing unrelated operation/resource holds when current authority is closed',
		{ gate: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const resource = await fixture.store.read(resourceSchema, fixture.resourceId)
			expect(resource).toBeTruthy()
			const heldAt = new Date().toISOString()
			await fixture.store.appendReceiptAndTransition(
				resourceSchema,
				fixture.resourceId,
				resource!,
				{
					id: randomUUID(),
					changeId: '1',
					operationId: fixture.operation.id,
					kind: 'resource-held',
					sourceId: fixture.operation.expectedSource,
					baseId: fixture.operation.expectedBase,
					payload: {},
					createdAt: heldAt,
				},
				(current) => ({ ...current, state: 'held' as const, updatedAt: heldAt }),
			)
			const change = await fixture.store.read(changeSchema, '1')
			const closedAt = new Date().toISOString()
			await fixture.store.appendReceiptAndTransition(
				changeSchema,
				'1',
				change!,
				{
					id: randomUUID(),
					changeId: '1',
					operationId: null,
					kind: 'change-closed',
					sourceId: null,
					baseId: null,
					payload: { closedAt },
					createdAt: closedAt,
				},
				(current) => ({ ...current, closedAt }),
			)
			const bytes = await readFile(fixture.filePath)
			const selected = await selection(fixture, approved)
			expect(selected.operation).toBeNull()
			expect(selected.holds).toContainEqual(
				expect.objectContaining({ reason: 'active-resource', resourceId: fixture.resourceId }),
			)
			expect(selected.holds).toContainEqual(expect.objectContaining({ reason: 'operation-status' }))
			expect(await readFile(fixture.filePath)).toEqual(bytes)
		},
	)

	operationControlTest(
		'an orphan unresolved Finding cannot be ignored by a valid approved selector',
		{},
		async (fixture) => {
			const approved = await approve(fixture)
			await fixture.store.insertFinding({
				id: randomUUID(),
				changeId: '1',
				operationId: fixture.operation.id,
				feedbackId: null,
				version: 'missing-original',
				disposition: 'unresolved',
				verificationRefs: [],
				createdAt: new Date().toISOString(),
			})
			const bytes = await readFile(fixture.filePath)
			expect((await selection(fixture, approved)).operation).toBeNull()
			expect(await fixture.store.list(findingSchema)).toHaveLength(1)
			expect(await readFile(fixture.filePath)).toEqual(bytes)
		},
	)

	operationControlTest(
		'a real closed blocker without immutable acceptance keeps its dependent held',
		{ closedBlocker: true },
		async (fixture) => {
			const approved = await approve(fixture)
			const bytes = await readFile(fixture.filePath)
			const selected = await selectStoredActionableOperation({
				store: fixture.store,
				changeId: '1',
				activeRevisionId: approved.revisionId,
				operationId: approved.id,
				expectedRevisionId: approved.revisionId,
				expectedOperation: approved,
				gateContext: fixture.gateContext,
				sliceScope: {
					changeId: '1',
					revisionId: approved.revisionId,
					graph: [
						{ id: '2', blockedBy: ['3'] },
						{ id: '3', blockedBy: [] },
					],
				},
			})
			expect(selected.operation).toBeNull()
			expect(selected.holds).toContainEqual(
				expect.objectContaining({
					reason: 'invalid-scope',
					detail: 'Current Operation Slice/blocker scope is incomplete or held.',
				}),
			)
			expect(await readFile(fixture.filePath)).toEqual(bytes)
		},
	)

	operationControlTest(
		'accepted Slice projection requires exact candidate, checkpoint, Decision and receipt joins',
		{},
		async (fixture) => {
			const approved = await approve(fixture)
			const checkpoint = (await fixture.store.readHistory(receiptSchema)).find(
				(row) => row.kind === 'operation-checkpoint',
			)!
			const decision = (await fixture.store.readHistory(decisionSchema))[0]!
			const receipt = {
				id: randomUUID(),
				changeId: '1',
				operationId: approved.id,
				kind: 'slice-accepted',
				sourceId: approved.expectedSource,
				baseId: approved.expectedBase,
				createdAt: new Date().toISOString(),
				payload: {
					sliceId: '2',
					revisionId: approved.revisionId,
					operationId: approved.id,
					candidateId: fixture.candidate.id,
					checkpointId: checkpoint.id,
					decisionId: decision.id,
				},
			}
			await fixture.store.insertImmutable(receiptSchema, receipt)
			const receipts = await fixture.store.readHistory(receiptSchema)
			const args = {
				changeId: '1',
				revisionId: approved.revisionId,
				operations: [approved],
				receipts,
				decisions: [decision],
			}
			expect([...selectAcceptedSliceIds(args)]).toEqual(['2'])
			for (const changed of [
				{ ...receipt, sourceId: 'foreign-source' },
				{ ...receipt, payload: { ...receipt.payload, candidateId: randomUUID() } },
				{ ...receipt, payload: { ...receipt.payload, checkpointId: randomUUID() } },
			])
				expect([
					...selectAcceptedSliceIds({
						...args,
						receipts: receipts.map((row) => (row.id === receipt.id ? changed : row)),
					}),
				]).toEqual([])
			expect([...selectAcceptedSliceIds({ ...args, decisions: [] })]).toEqual([])
			expect([
				...selectAcceptedSliceIds({ ...args, receipts: [...receipts, { ...receipt, id: randomUUID() }] }),
			]).toEqual([])
		},
	)
})
