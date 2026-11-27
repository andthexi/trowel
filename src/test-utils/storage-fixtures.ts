import type { Change, Slice, Storage } from '../storages/types.ts'
import type { ClassifiedSlice } from '../work/slice-types.ts'

export function fakeClassifiedSlice(overrides: Partial<ClassifiedSlice> = {}): ClassifiedSlice {
	return {
		id: 's1',
		title: 'Implement A',
		body: 'spec',
		state: 'open',
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		readyForAgent: true,
		needsRevision: false,
		blockedBy: [],
		sliceBranch: `change-p1/slice-${overrides.id ?? 's1'}-implement-a`,
		prState: null,
		...overrides,
	}
}

const noop = async (): Promise<void> => {}
const noopSetReadyForAgent = async (): Promise<void> => {}
const noopSetBlockers = async (): Promise<void> => {}
const noopMarkImplemented = async (): Promise<void> => {}
const noopMarkAudited = async (): Promise<void> => {}
const noopFinalizeSlice = async (): Promise<void> => {}
const noopAbortSlice = async (): Promise<void> => {}
const defaultCreatedEntity = async (): Promise<{ id: string; title: string }> => ({ id: 'x', title: 'x' })
const emptyChangeSummaries = async (): Promise<Awaited<ReturnType<Storage['listChanges']>>> => []

export function fakeSliceStorage(slices: Slice[], _changeId: string | null = 'p1', overrides: Partial<Storage> = {}): Storage {
	return {
		createChange: defaultCreatedEntity,
		findChange: defaultFindChange,
		listChanges: emptyChangeSummaries,
		finalizeChange: noop,
		abortChange: noop,
		createSlice: unusedCreateSlice,
		findSlices: async () => slices,
		updateChangeMetadata: noop,
		setSliceReadyForAgent: noopSetReadyForAgent,
		setSliceBlockers: noopSetBlockers,
		markSliceImplemented: noopMarkImplemented,
		markSliceAudited: noopMarkAudited,
		finalizeSlice: noopFinalizeSlice,
		abortSlice: noopAbortSlice,
		updateSliceMetadata: noop,
		...overrides,
	}
}

async function defaultFindChange(id: string): Promise<Change> {
	return { id, title: 't', body: '', createdAt: '2026-01-01T00:00:00.000Z', closedAt: null, targetBranch: 'main', changeBranch: 'b' }
}

async function unusedCreateSlice(): Promise<Slice> {
	throw new Error('not used')
}

if (import.meta.vitest) {
	const { describe, test, expect, afterEach } = import.meta.vitest
	const { mkdtemp, mkdir, readFile, readdir, rm, stat, writeFile } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')
	const path = await import('node:path')
	const { JsonAdapter } = await import('equipped/orm/adapters/json')
	const { Repo } = await import('equipped/orm')
	const { createWorkflowStore, workflowStorePath } = await import('../storages/implementations/json/index.ts')
	const { WorkflowStore } = await import('../storages/workflow-store.ts')
	const { assessmentSchema, attemptSchema, candidateSchema, changeSchema, decisionSchema, executionSchema, failureEpisodeSchema, feedbackSchema, findingSchema, gateSchema, grantSchema, grillSchema, laneSchema, operationSchema, proposalSchema, pullRequestSchema, receiptSchema, replySchema, resourceSchema, revisionSchema, shippingRequestSchema, sliceSchema, storageSchemas } = await import('../storages/models.ts')

	const roots: string[] = []
	const timestamp = '2026-11-24T00:00:00.000Z'
	async function fixture(): Promise<{ root: string; storePath: string }> {
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-workflow-store-'))
		roots.push(root)
		const storePath = path.join(root, 'nested', 'workflow.db')
		await mkdir(path.dirname(storePath), { recursive: true })
		return { root, storePath }
	}
	async function storeFixture() {
		const { root, storePath } = await fixture()
		const store = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true })
		return { root, storePath, store }
	}
	const changeRecord = (id: string, overrides: Record<string, unknown> = {}) => ({
		id, title: `Change ${id}`, body: 'change contract', targetBranch: 'main', changeBranch: null,
		createdAt: timestamp, closedAt: null, activeRevisionId: null, materialization: {}, ...overrides,
	})
	const sliceRecord = (id: string, overrides: Record<string, unknown> = {}) => ({
		id, changeId: '1', title: `Slice ${id}`, body: 'slice contract', blockedBy: [], readyForAgent: true,
		sliceBranch: null, createdAt: timestamp, closedAt: null, implementedAt: null, auditedAt: null,
		materialization: {}, ...overrides,
	})
	afterEach(async () => {
		await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
	})

	describe('WorkflowStore fixtures', () => {
		test('runtime family records create, read and reopen through typed immutable/projection admission', async () => {
			const { root, storePath, store } = await storeFixture()
			const { randomUUID } = await import('node:crypto')
			const id = () => randomUUID()
			const revisionId = id()
			const operationId = id()
			const candidateId = id()
			const executionId = id()
			const lane = { id: '1', title: 'Lane', targetBranch: 'main', branch: 'lane/topic', worktreePath: root, createdAt: timestamp, closedAt: null, mergedAt: null, metadata: {} }
			const grill = { id: id(), initialRequest: 'Add feature', acceptedOutcome: 'create-change', resumeDisposition: 'accepted' as const, materializedChangeId: '1', createdAt: timestamp, updatedAt: timestamp, snapshot: { answer: true } }
			const revision = { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: { title: 'Change 1' }, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' }
			const proposal = { id: id(), changeId: '1', expectedRevisionId: revisionId, diff: 'diff', digest: 'sha256', impact: { sliceIds: ['2'] }, existingWorkDisposition: 'preserve', decision: 'approved' as const, createdAt: timestamp, decidedAt: timestamp }
			const operation = { id: operationId, changeId: '1', revisionId, kind: 'implement', sliceIds: ['2'], expectedVersion: '1', sourceRef: 'refs/heads/topic', destinationRef: 'refs/heads/main', expectedSource: 'sha1', expectedBase: 'sha0', desiredControl: 'running' as const, status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
			const resource = { id: id(), changeId: '1', operationId, executionId: null, kind: 'worktree', path: root, branch: 'lane/topic', ownerInvocationId: id(), state: 'reserved' as const, inventory: ['src'], metadata: {}, updatedAt: timestamp }
			const execution = { id: executionId, changeId: '1', operationId, revisionId, attempt: '1', harness: { type: 'codex' }, instructions: 'snapshot', contextSnapshot: {}, startedAt: timestamp, stoppedAt: null, outcome: null, metadata: {} }
			const attempt = { id: id(), changeId: '1', operationId, ordinal: '1', budget: '0', consumedAt: timestamp, recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
			const episode = { id: id(), changeId: '1', operationId, kind: 'recovery' as const, used: '0', limit: '0', open: true, createdAt: timestamp, closedAt: null }
			const grant = { id: id(), changeId: '1', operationId, episodeId: episode.id, kind: 'retry' as const, count: '0', grantedBy: 'human', createdAt: timestamp }
			const candidate = { id: candidateId, changeId: '1', operationId, revisionId, sourceSha: 'sha1', baseSha: 'sha0', treeSha: 'tree1', assembledTreeSha: null, createdAt: timestamp, evidenceRefs: [] }
			const gate = { id: id(), changeId: '1', candidateId, step: 'implement', policy: ['pnpm test'], status: 'passed' as const, commands: [{ command: 'pnpm test', exitCode: 0 }], sourceKey: 'source', baseSha: 'sha0', inputKey: 'input', createdAt: timestamp }
			const assessment = { id: id(), changeId: '1', operationId, candidateId, role: 'audit' as const, report: { result: 'pass' }, sourceKey: 'source', createdAt: timestamp }
			const finding = { id: id(), changeId: '1', operationId, feedbackId: null, version: 'v1', disposition: 'verified', verificationRefs: ['gate'], createdAt: timestamp }
			const feedback = { id: id(), changeId: '1', providerRepo: 'o/r', pullRequest: '1', kind: 'comment', externalId: 'comment-1', version: 'v1', state: 'open', content: 'Please fix', updatedAt: timestamp, processedAt: null }
			const reply = { id: id(), changeId: '1', findingId: finding.id, providerRepo: 'o/r', pullRequest: '1', externalId: 'reply-1', contentDigest: 'sha256', createdAt: timestamp }
			const pullRequest = { id: id(), changeId: '1', sliceId: '2', providerRepo: 'o/r', number: '1', sourceBranch: 'topic', destinationBranch: 'main', draft: true, state: 'open', observedHead: 'sha1', observedBase: 'sha0', updatedAt: timestamp }
			const receipt = { id: id(), changeId: '1', operationId, kind: 'candidate-admitted', sourceId: 'sha1', baseId: 'sha0', payload: { candidateId }, createdAt: timestamp }
			const decision = { id: id(), changeId: '1', kind: 'approve', checkpointId: id(), digest: 'sha256', disposition: 'approved', decidedBy: 'human', createdAt: timestamp }
			const shipping = { id: id(), changeId: '1', revisionId, scope: { sliceIds: ['2'] }, state: 'active' as const, createdAt: timestamp, updatedAt: timestamp }
			const output = { id: id(), changeId: '1', executionId, stream: 'stderr' as const, sequence: '1', payload: 'warning', encodedBytes: 7, createdAt: timestamp }
			await store.insertLane(lane)
			await store.insertGrill(grill)
			await store.insertImmutable(revisionSchema, revision)
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), { id: id(), changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(proposalSchema, proposal)
			await store.admitOperation(operation, { id: id(), changeId: '1', operationId, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: {}, createdAt: timestamp })
			await store.admitResource(resource, { id: id(), changeId: '1', operationId, kind: 'resource-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(executionSchema, execution)
			await store.insertImmutable(attemptSchema, attempt)
			await store.admitFailureEpisode(episode, { id: id(), changeId: episode.changeId, operationId: episode.operationId, kind: 'episode-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(grantSchema, grant)
			await store.insertImmutable(candidateSchema, candidate)
			await store.insertImmutable(gateSchema, gate)
			await store.insertImmutable(assessmentSchema, assessment)
			await store.insertFinding(finding)
			await store.insertImmutable(feedbackSchema, feedback)
			await store.insertImmutable(replySchema, reply)
			await store.insertProjection(pullRequestSchema, pullRequest)
			await store.insertImmutable(receiptSchema, receipt)
			await store.insertImmutable(decisionSchema, decision)
			await store.insertShippingRequest(shipping)
			await store.appendOutputChunk(output)
			await store.close()
			const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
			expect(await reopened.read(laneSchema, lane.id)).toEqual(lane)
			expect(await reopened.read(grillSchema, grill.id)).toEqual(grill)
			expect(await reopened.read(revisionSchema, revision.id)).toEqual(revision)
			expect(await reopened.read(proposalSchema, proposal.id)).toEqual(proposal)
			expect(await reopened.read(operationSchema, operation.id)).toEqual(operation)
			expect(await reopened.read(resourceSchema, resource.id)).toEqual(resource)
			expect(await reopened.read(executionSchema, execution.id)).toEqual(execution)
			expect(await reopened.read(attemptSchema, attempt.id)).toEqual(attempt)
			expect(await reopened.read(failureEpisodeSchema, episode.id)).toEqual(episode)
			expect(await reopened.read(grantSchema, grant.id)).toEqual(grant)
			expect(await reopened.read(candidateSchema, candidate.id)).toEqual(candidate)
			expect(await reopened.read(gateSchema, gate.id)).toEqual(gate)
			expect(await reopened.read(assessmentSchema, assessment.id)).toEqual(assessment)
			expect(await reopened.read(findingSchema, finding.id)).toEqual(finding)
			expect(await reopened.read(feedbackSchema, feedback.id)).toEqual(feedback)
			expect(await reopened.read(replySchema, reply.id)).toEqual(reply)
			expect(await reopened.read(pullRequestSchema, pullRequest.id)).toEqual(pullRequest)
			expect(await reopened.read(receiptSchema, receipt.id)).toEqual(receipt)
			expect(await reopened.read(decisionSchema, decision.id)).toEqual(decision)
			expect(await reopened.read(shippingRequestSchema, shipping.id)).toEqual(shipping)
			expect(await reopened.readOutputChunks(executionId)).toEqual([output])
			await reopened.close()
		})

		test('public read-only opening does not create absent parent directories', async () => {
			const { root } = await fixture()
			const missingPath = path.join(root, 'not-created', 'store.json')
			await expect(createWorkflowStore({ type: 'json', path: 'not-created/store.json' }, root, 'project-1')).rejects.toMatchObject({ code: 'ENOENT' })
			await expect(stat(path.dirname(missingPath))).rejects.toMatchObject({ code: 'ENOENT' })
		})

		test('missing-store reads do not initialize records or create the data JSON', async () => {
			const { root, storePath } = await fixture()
			const store = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
			try {
				await expect(store.readMarker()).rejects.toMatchObject({ code: 'not-initialized' })
				expect((await readdir(path.dirname(storePath))).sort()).toContain('workflow.db.transaction-lock')
				await expect(stat(storePath)).rejects.toMatchObject({ code: 'ENOENT' })
			} finally { await store.close() }
		})

		test('fresh store initializes and reopen preserves identity; foreign identity and corrupt JSON refuse', async () => {
			const fresh = await storeFixture()
			expect(await fresh.store.readMarker()).toMatchObject({ projectId: 'project-1', nextEntityId: '1', nextLaneId: '1' })
			await fresh.store.close()
			const reopened = await WorkflowStore.open({ filePath: fresh.storePath, projectRoot: fresh.root, projectId: 'project-1' })
			await reopened.close()
			await expect(WorkflowStore.open({ filePath: fresh.storePath, projectRoot: fresh.root, projectId: 'different' })).rejects.toMatchObject({ code: 'foreign-store' })
			const corrupt = await fixture()
			await writeFile(corrupt.storePath, '{broken', 'utf8')
			await expect(WorkflowStore.open({ filePath: corrupt.storePath, projectRoot: corrupt.root, projectId: 'project-1', initialize: true })).rejects.toThrow()
		})

		test('one session allocates Change/Slice and separate Lane counters monotonically', async () => {
			const { store } = await storeFixture()
			expect(await store.allocateEntityId()).toBe('1')
			expect(await store.allocateEntityId()).toBe('2')
			expect(await store.allocateLaneId()).toBe('1')
			expect((await store.readMarker()).nextEntityId).toBe('3')
			expect((await store.readMarker()).nextLaneId).toBe('2')
		})

		test('insert-only APIs reject backend PK replacement and preserve original value', async () => {
			const { store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000088', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await expect(store.admitChange(changeRecord('1', { title: 'replacement' }), { id: '10000000-0000-4000-8000-000000000089', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'record-conflict' })
			expect(await store.read(changeSchema, '1')).toMatchObject({ title: 'Change 1' })
		})

		test('immutable revision, receipt and decision records cannot be rewritten via exposed APIs', async () => {
			const { store } = await storeFixture()
			const revision = { id: '10000000-0000-4000-8000-000000000001', changeId: '1', revision: '1', parentRevisionId: null, contract: { title: 'v1' }, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' }
			const receipt = { id: '10000000-0000-4000-8000-000000000002', changeId: '1', operationId: null, kind: 'candidate-admitted', sourceId: 'sha1', baseId: null, payload: { candidateId: 'candidate-1' }, createdAt: timestamp }
			const decision = { id: '10000000-0000-4000-8000-000000000003', changeId: '1', kind: 'revision', checkpointId: '10000000-0000-4000-8000-000000000004', digest: 'digest-1', disposition: 'approved', decidedBy: 'human', createdAt: timestamp }
			await store.insertImmutable(revisionSchema, revision)
			await store.insertImmutable(receiptSchema, receipt)
			await store.insertImmutable(decisionSchema, decision)
			for (const [schema, _recordId, replacement] of [
				[revisionSchema, revision.id, { ...revision, contract: { title: 'rewritten' } }],
				[receiptSchema, receipt.id, { ...receipt, payload: { changed: true } }],
				[decisionSchema, decision.id, { ...decision, disposition: 'rejected' }],
			] as const) {
				await expect(store.insertImmutable(schema as never, replacement as never)).rejects.toMatchObject({ code: 'record-conflict' })
			}
			expect(await store.read(revisionSchema, revision.id)).toEqual(revision)
			expect(await store.read(receiptSchema, receipt.id)).toEqual(receipt)
			expect(await store.read(decisionSchema, decision.id)).toEqual(decision)
		})

		test('transition rejects primary-key changes and accepts zero-valued budgets', async () => {
		const { store } = await storeFixture()
		const budgetRevisionId = '10000000-0000-4000-8000-000000000006'
		const budgetOperationId = '10000000-0000-4000-8000-000000000009'
		await store.admitChange(changeRecord('1', { activeRevisionId: budgetRevisionId }), { id: '10000000-0000-4000-8000-000000000093', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		await store.insertImmutable(revisionSchema, { id: budgetRevisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
		await store.admitOperation({ id: budgetOperationId, changeId: '1', revisionId: budgetRevisionId, kind: 'fixture', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000004', changeId: '1', operationId: budgetOperationId, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		await store.insertInitialSlice(sliceRecord('2'))
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000086', changeId: '1', operationId: null, kind: 'slice-identity-probe', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, id: '3', readyForAgent: false }))).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true })
			await store.admitFailureEpisode({ id: '10000000-0000-4000-8000-000000000008', changeId: '1', operationId: budgetOperationId, kind: 'recovery', used: '0', limit: '0', open: true, createdAt: timestamp, closedAt: null }, { id: '10000000-0000-4000-8000-000000000099', changeId: '1', operationId: budgetOperationId, kind: 'episode-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			expect(await store.read(failureEpisodeSchema, '10000000-0000-4000-8000-000000000008')).toMatchObject({ used: '0', limit: '0' })
		})

		test('opaque history IDs are schema-validated before write and generated defaults are unique UUIDs', async () => {
			const { store } = await storeFixture()
			const operation = { id: 'operation', changeId: '1', revisionId: '10000000-0000-4000-8000-000000000021', kind: 'implement', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running' as const, status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
			await expect(store.admitOperation(operation as never, { id: '10000000-0000-4000-8000-000000000087', changeId: '1', operationId: operation.id, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'invalid-record' })
			const generated = operationSchema.pkField.onCreate?.()
			expect(generated).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
			await store.insertImmutable(grantSchema, { id: '10000000-0000-4000-8000-000000000022', changeId: '1', operationId: '10000000-0000-4000-8000-000000000021', episodeId: '10000000-0000-4000-8000-000000000023', kind: 'retry', count: '0', grantedBy: 'human', createdAt: timestamp })
			expect(await store.read(grantSchema, '10000000-0000-4000-8000-000000000022')).toMatchObject({ count: '0' })
		})

		test('resource transitions and execution links retain exact operation ownership', async () => {
			const { root, store } = await storeFixture()
			const revisionId = '10000000-0000-4000-8000-000000000120'
			const firstOperationId = '10000000-0000-4000-8000-000000000121'
			const secondOperationId = '10000000-0000-4000-8000-000000000122'
			const firstExecutionId = '10000000-0000-4000-8000-000000000123'
			const secondExecutionId = '10000000-0000-4000-8000-000000000124'
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), { id: '10000000-0000-4000-8000-000000000125', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			for (const operationId of [firstOperationId, secondOperationId]) {
				await store.admitOperation({ id: operationId, changeId: '1', revisionId, kind: 'fixture', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: operationId === firstOperationId ? '10000000-0000-4000-8000-000000000126' : '10000000-0000-4000-8000-000000000127', changeId: '1', operationId, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			}
			for (const [executionId, operationId] of [[firstExecutionId, firstOperationId], [secondExecutionId, secondOperationId]]) {
				await store.insertImmutable(executionSchema, { id: executionId, changeId: '1', operationId, revisionId, attempt: '1', harness: {}, instructions: 'fixture', contextSnapshot: {}, startedAt: timestamp, stoppedAt: null, outcome: null, metadata: {} })
			}
			const resourceId = '10000000-0000-4000-8000-000000000128'
			await store.admitResource({ id: resourceId, changeId: '1', operationId: firstOperationId, executionId: firstExecutionId, kind: 'worktree', path: root, branch: 'topic', ownerInvocationId: null, state: 'reserved', inventory: [], metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000129', changeId: '1', operationId: firstOperationId, kind: 'resource-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.appendReceiptAndTransition(resourceSchema, resourceId, { state: 'reserved' }, { id: '10000000-0000-4000-8000-000000000130', changeId: '1', operationId: firstOperationId, kind: 'resource-held', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, state: 'held' as const }))
			expect(await store.read(resourceSchema, resourceId)).toMatchObject({ state: 'held', operationId: firstOperationId })
			for (const [receiptId, operationId] of [['10000000-0000-4000-8000-000000000131', null], ['10000000-0000-4000-8000-000000000132', secondOperationId]] as const) {
				await expect(store.appendReceiptAndTransition(resourceSchema, resourceId, { state: 'held' }, { id: receiptId, changeId: '1', operationId, kind: 'resource-reassigned', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, state: 'active' as const }))).rejects.toMatchObject({ code: 'identity-change' })
				expect(await store.read(receiptSchema, receiptId)).toBeNull()
			}
			await expect(store.appendReceiptAndTransition(resourceSchema, resourceId, { state: 'held' }, { id: '10000000-0000-4000-8000-000000000135', changeId: '1', operationId: null, kind: 'resource-unbound', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, state: 'active' as const }))).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000135')).toBeNull()
			const mismatchedResourceId = '10000000-0000-4000-8000-000000000133'
			await expect(store.admitResource({ id: mismatchedResourceId, changeId: '1', operationId: firstOperationId, executionId: secondExecutionId, kind: 'worktree', path: root, branch: 'topic', ownerInvocationId: null, state: 'reserved', inventory: [], metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000134', changeId: '1', operationId: firstOperationId, kind: 'resource-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(resourceSchema, mismatchedResourceId)).toBeNull()
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000134')).toBeNull()
		})

		test('failure grant and attempt receipts atomically update budget before an effect is permitted', async () => {
			const { store } = await storeFixture()
			const episode = { id: '10000000-0000-4000-8000-000000000031', changeId: '1', operationId: '10000000-0000-4000-8000-000000000032', kind: 'recovery' as const, used: '0', limit: '0', open: true, createdAt: timestamp, closedAt: null }
			const revisionId = '10000000-0000-4000-8000-000000000030'
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), { id: '10000000-0000-4000-8000-000000000106', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			await store.admitOperation({ id: episode.operationId, changeId: '1', revisionId, kind: 'fixture', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000107', changeId: '1', operationId: episode.operationId, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.admitFailureEpisode(episode, { id: '10000000-0000-4000-8000-000000000100', changeId: episode.changeId, operationId: episode.operationId, kind: 'episode-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.recordFailureGrant({ id: '10000000-0000-4000-8000-000000000033', changeId: '1', operationId: episode.operationId, episodeId: episode.id, kind: 'retry', count: '1', grantedBy: 'human', createdAt: timestamp }, '0')
			expect(await store.read(failureEpisodeSchema, episode.id)).toMatchObject({ used: '0', limit: '1' })
			await store.admitFailureAttempt(episode.id, '0', { id: '10000000-0000-4000-8000-000000000034', changeId: '1', operationId: episode.operationId, kind: 'attempt-consumed', sourceId: null, baseId: null, payload: { ordinal: 1 }, createdAt: timestamp })
			expect(await store.read(failureEpisodeSchema, episode.id)).toMatchObject({ used: '1', limit: '1' })
			await expect(store.admitFailureAttempt(episode.id, '1', { id: '10000000-0000-4000-8000-000000000035', changeId: '1', operationId: episode.operationId, kind: 'attempt-consumed', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'stale-transition' })
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000035')).toBeNull()
		})

		test('failure episodes only change counters through grant, consumption and close paths', async () => {
			const { store } = await storeFixture()
			const revisionId = '10000000-0000-4000-8000-000000000140'
			const operationId = '10000000-0000-4000-8000-000000000141'
			const episodeId = '10000000-0000-4000-8000-000000000142'
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), { id: '10000000-0000-4000-8000-000000000143', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			await store.admitOperation({ id: operationId, changeId: '1', revisionId, kind: 'fixture', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000144', changeId: '1', operationId, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.admitFailureEpisode({ id: episodeId, changeId: '1', operationId, kind: 'recovery', used: '0', limit: '0', open: true, createdAt: timestamp, closedAt: null }, { id: '10000000-0000-4000-8000-000000000145', changeId: '1', operationId, kind: 'episode-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			const changed = (current) => ({ ...current, changeId: '2', operationId: '10000000-0000-4000-8000-000000000147' })
			await expect(store.appendReceiptAndTransition(failureEpisodeSchema, episodeId, { used: '0', limit: '0', open: true }, { id: '10000000-0000-4000-8000-000000000146', changeId: '1', operationId, kind: 'episode-tamper', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, changed as never)).rejects.toMatchObject({ code: 'immutable-record' })
			await expect(store.appendReceiptAndTransition(failureEpisodeSchema, episodeId, { used: '0', limit: '0', open: true }, { id: '10000000-0000-4000-8000-000000000148', changeId: '1', operationId, kind: 'episode-topup', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, limit: '1' }))).rejects.toMatchObject({ code: 'immutable-record' })
			await expect(store.appendReceiptAndTransition(failureEpisodeSchema, episodeId, { used: '0', limit: '0', open: true }, { id: '10000000-0000-4000-8000-000000000149', changeId: '1', operationId, kind: 'episode-refund', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, used: '0', open: false, closedAt: timestamp }))).rejects.toMatchObject({ code: 'immutable-record' })
			expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ changeId: '1', operationId, used: '0', limit: '0', open: true })
			for (const id of ['10000000-0000-4000-8000-000000000146', '10000000-0000-4000-8000-000000000148', '10000000-0000-4000-8000-000000000149']) expect(await store.read(receiptSchema, id)).toBeNull()
			await store.recordFailureGrant({ id: '10000000-0000-4000-8000-000000000150', changeId: '1', operationId, episodeId, kind: 'recovery', count: '1', grantedBy: 'human', createdAt: timestamp }, '0')
			await expect(store.appendReceiptAndTransition(failureEpisodeSchema, episodeId, { used: '0', limit: '1', open: true }, { id: '10000000-0000-4000-8000-000000000155', changeId: '1', operationId, kind: 'episode-topup', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, limit: '2' }))).rejects.toMatchObject({ code: 'immutable-record' })
			expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ used: '0', limit: '1', open: true })
			await store.admitFailureAttempt(episodeId, '0', { id: '10000000-0000-4000-8000-000000000151', changeId: '1', operationId, kind: 'attempt-consumed', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.closeFailureEpisode(episodeId, '1', timestamp, { id: '10000000-0000-4000-8000-000000000152', changeId: '1', operationId, kind: 'episode-closed', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ used: '1', limit: '1', open: false, closedAt: timestamp })
			await expect(store.appendReceiptAndTransition(failureEpisodeSchema, episodeId, { used: '1', limit: '1', open: false, closedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000153', changeId: '1', operationId, kind: 'episode-reopened', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, open: true, closedAt: null }))).rejects.toMatchObject({ code: 'immutable-record' })
			await expect(store.recordFailureGrant({ id: '10000000-0000-4000-8000-000000000154', changeId: '1', operationId, episodeId, kind: 'recovery', count: '1', grantedBy: 'human', createdAt: timestamp }, '1')).rejects.toMatchObject({ code: 'stale-transition' })
			expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ used: '1', limit: '1', open: false })
		})

		test('expected transition observations reject unknown and malformed fields before lookup', async () => {
			const { store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000160', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertInitialSlice(sliceRecord('2'))
			const before = await store.readHistory(receiptSchema)
			const invalidExpected = [
				[{ invented: undefined }, '10000000-0000-4000-8000-000000000161'],
				[{ invented: 'value' }, '10000000-0000-4000-8000-000000000162'],
				[{ title: 42 }, '10000000-0000-4000-8000-000000000163'],
				[{ title: undefined }, '10000000-0000-4000-8000-000000000164'],
			] as const
			for (const [expected, receiptId] of invalidExpected) {
				await expect(store.appendReceiptAndTransition(sliceSchema, '2', expected as never, { id: receiptId, changeId: '1', operationId: null, kind: 'invalid-expected', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))).rejects.toMatchObject({ code: 'invalid-record' })
			}
			await expect(store.appendReceiptAndTransition(sliceSchema, '0', { title: 42 } as never, { id: '10000000-0000-4000-8000-000000000162', changeId: '1', operationId: null, kind: 'invalid-id', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => current)).rejects.toMatchObject({ code: 'invalid-record' })
			expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true, title: 'Slice 2' })
			expect(await store.readHistory(receiptSchema)).toEqual(before)
			await store.appendReceiptAndTransition(sliceSchema, '2', { title: 'Slice 2' }, { id: '10000000-0000-4000-8000-000000000163', changeId: '1', operationId: null, kind: 'valid-expected', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))
			expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: false })
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', { id: '3', readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000164', changeId: '1', operationId: null, kind: 'mismatched-pk-observation', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: true }))).rejects.toMatchObject({ code: 'identity-change' })
		})

		test('stale expected observations reject and receipt-plus-projection transitions commit in one session', async () => {
			const { store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000094', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertInitialSlice(sliceRecord('2'))
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: false }, { id: '10000000-0000-4000-8000-000000000085', changeId: '1', operationId: null, kind: 'candidate-admitted', sourceId: 'sha1', baseId: null, payload: { candidateId: 'candidate-1' }, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))).rejects.toMatchObject({ code: 'stale-transition' })
			await store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000010', changeId: '1', operationId: null, kind: 'candidate-admitted', sourceId: 'sha1', baseId: null, payload: { candidateId: 'candidate-1' }, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))
			expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: false })
			expect(await store.readHistory(receiptSchema)).toHaveLength(2)
		})

		test('Operation transitions bind receipt IDs to the Operation row and reject mismatches atomically', async () => {
			const { store, storePath } = await storeFixture()
			const revisionId = '10000000-0000-4000-8000-000000000200'
			const operationId = '10000000-0000-4000-8000-000000000201'
			const otherOperationId = '10000000-0000-4000-8000-000000000202'
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), { id: '10000000-0000-4000-8000-000000000203', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			const operation = (id: string) => ({ id, changeId: '1', revisionId, kind: 'control-binding', sliceIds: [], expectedVersion: '1', sourceRef: 'refs/heads/topic', destinationRef: 'refs/heads/main', expectedSource: 'source-sha', expectedBase: 'base-sha', desiredControl: 'running' as const, status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp })
			const operationReceipt = (id: string, receiptId: string) => ({ id: receiptId, changeId: '1', operationId: id, kind: 'control', sourceId: 'source-sha', baseId: 'base-sha', payload: {}, createdAt: timestamp })
			await store.admitOperation(operation(operationId), operationReceipt(operationId, '10000000-0000-4000-8000-000000000204'))
			await store.admitOperation(operation(otherOperationId), operationReceipt(otherOperationId, '10000000-0000-4000-8000-000000000205'))

			const currentBeforePositive = await store.read(operationSchema, operationId)
			if (!currentBeforePositive) throw new Error('Operation fixture was not admitted')
			const receiptsBeforePositive = await store.readHistory(receiptSchema)
			const bytesBeforePositive = await readFile(storePath)
			await store.appendReceiptAndTransition(operationSchema, operationId, { desiredControl: currentBeforePositive.desiredControl }, operationReceipt(operationId, '10000000-0000-4000-8000-000000000206'), (current) => ({ ...current, desiredControl: 'stopping' as const }))
			expect(await store.read(operationSchema, operationId)).toMatchObject({ desiredControl: 'stopping' })
			expect(await store.readHistory(receiptSchema)).toHaveLength(receiptsBeforePositive.length + 1)
			expect(await readFile(storePath)).not.toEqual(bytesBeforePositive)
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000206')).toMatchObject({ operationId })

			for (const [receiptId, receiptOperationId] of [
				['10000000-0000-4000-8000-000000000207', null],
				['10000000-0000-4000-8000-000000000208', otherOperationId],
			] as const) {
				const current = await store.read(operationSchema, operationId)
				if (!current) throw new Error('Operation fixture disappeared')
				const beforeBytes = await readFile(storePath)
				const beforeOperation = await store.read(operationSchema, operationId)
				const beforeReceipts = await store.readHistory(receiptSchema)
				const transitionReceipt = { id: receiptId, changeId: '1', operationId: receiptOperationId, kind: 'control', sourceId: 'source-sha', baseId: 'base-sha', payload: {}, createdAt: timestamp }
				await expect(store.appendReceiptAndTransition(operationSchema, operationId, { desiredControl: current.desiredControl }, transitionReceipt, (row) => ({ ...row, desiredControl: 'stopped' as const }))).rejects.toMatchObject({ code: 'identity-change' })
				expect(await readFile(storePath)).toEqual(beforeBytes)
				expect(await store.read(operationSchema, operationId)).toEqual(beforeOperation)
				expect(await store.readHistory(receiptSchema)).toEqual(beforeReceipts)
				expect(await store.read(receiptSchema, receiptId)).toBeNull()
			}
		})

		test('operation source/base receipt mismatch is rejected without a projection or receipt write', async () => {
			const { store } = await storeFixture()
			const revisionId = '10000000-0000-4000-8000-000000000115'
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), { id: '10000000-0000-4000-8000-000000000116', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			const operationId = '10000000-0000-4000-8000-000000000117'
			const operation = { id: operationId, changeId: '1', revisionId, kind: 'fixture', sliceIds: [], expectedVersion: '1', sourceRef: 'source-ref', destinationRef: 'target-ref', expectedSource: 'source-sha', expectedBase: 'base-sha', desiredControl: 'running' as const, status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
			await expect(store.admitOperation(operation, { id: '10000000-0000-4000-8000-000000000118', changeId: '1', operationId, kind: 'operation-admitted', sourceId: 'wrong-source', baseId: 'base-sha', payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(operationSchema, operationId)).toBeNull()
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000118')).toBeNull()
		})

		test('session rollback restores file and reverses projection with appended receipt', async () => {
			const { store, storePath } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000095', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertInitialSlice(sliceRecord('2'))
			const bytes = await readFile(storePath, 'utf8')
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000011', changeId: '1', operationId: null, kind: 'uncertain', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, () => { throw new Error('session rollback') })).rejects.toThrow('session rollback')
			expect(await readFile(storePath, 'utf8')).toBe(bytes)
			expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true })
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000011')).toBeNull()
		})

		test('malformed persisted fields fail read admission through workflow schemas', async () => {
			const { root, storePath } = await fixture()
			const adapter = JsonAdapter.create({ filePath: storePath })
			const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
			try {
				await adapter.connect()
				await repo.on(storageSchemas[0]).one().create({ id: 'singleton', formatVersion: 1, projectRoot: root, projectId: 'project-1', nextEntityId: '1', nextLaneId: '1', createdAt: timestamp })
				await repo.on(changeSchema).one().create(changeRecord('01'))
			} finally { await adapter.disconnect() }
			await expect(WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })).rejects.toMatchObject({ code: 'invalid-record' })
		})

		test('workflow record key rules reject unknown persisted fields through schema admission', async () => {
			const { root, storePath, store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000170', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.close()
			const persisted = JSON.parse(await readFile(storePath, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
			persisted.trowelChange['1'].invented = null
			await writeFile(storePath, JSON.stringify(persisted), 'utf8')
			await expect(WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })).rejects.toMatchObject({ code: 'invalid-record' })
		})

		test('configured paths resolve against owning project root and keep absolute paths', async () => {
			const { root, storePath } = await fixture()
			const relative = await createWorkflowStore({ type: 'json', path: '.trowel/workflow.json' }, root, 'p2', true)
			expect(relative.identity.filePath).toBe(path.resolve(root, '.trowel/workflow.json'))
			await relative.close()
			const absolutePath = path.join(root, 'custom.data')
			const absolute = await createWorkflowStore({ type: 'json', path: absolutePath }, root, 'p3', true)
			expect(absolute.identity.filePath).toBe(absolutePath)
			await absolute.close()
			expect(workflowStorePath({ type: 'json', path: '/tmp/external.data' }, root)).toBe('/tmp/external.data')
			expect(storePath).toContain('workflow.db')
		})

		test('output chunks remain immutable and limited to bounded text payloads', async () => {
			const { store } = await storeFixture()
			const chunk = { id: '10000000-0000-4000-8000-000000000012', changeId: '1', executionId: '10000000-0000-4000-8000-000000000013', stream: 'stdout' as const, sequence: '1', payload: 'hello', encodedBytes: 5, createdAt: timestamp }
			await store.appendOutputChunk(chunk)
			await expect(store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000012', sequence: '1' })).rejects.toMatchObject({ code: 'record-conflict' })
			await expect(store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000017', sequence: '3' })).rejects.toMatchObject({ code: 'stale-transition' })
			expect(await store.readOutputChunks(chunk.executionId)).toEqual([chunk])
			await expect(store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000014', payload: 'x'.repeat(65_537), encodedBytes: 65_537 })).rejects.toMatchObject({ code: 'invalid-record' })
			await expect(store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000015', payload: 42 as never, encodedBytes: 0 })).rejects.toMatchObject({ code: 'invalid-record' })
			await expect(store.appendOutputChunk({ ...chunk, id: '10000000-0000-4000-8000-000000000016', payload: 'hello', encodedBytes: 1 })).rejects.toMatchObject({ code: 'invalid-record' })
		})

		test('foreign top-level tables are rejected without modifying original bytes', async () => {
			const { root, storePath } = await fixture()
			const foreign = '{"foreign":{"row":{"id":"row","value":1}}}'
			await writeFile(storePath, foreign, 'utf8')
			await expect(WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true })).rejects.toMatchObject({ code: 'foreign-store' })
			expect(await readFile(storePath, 'utf8')).toBe(foreign)
		})

		test('foreign empty schema metadata is rejected without changing file bytes', async () => {
			const { root, storePath } = await fixture()
			const foreign = JSON.stringify({ __tables: { unrelated: { pk: 'id', fields: { id: { type: 'string' } } } } })
			await writeFile(storePath, foreign, 'utf8')
			await expect(WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true })).rejects.toMatchObject({ code: 'foreign-store' })
			expect(await readFile(storePath, 'utf8')).toBe(foreign)
		})

		test('a marker table under the wrong key is rejected before initialization', async () => {
			const { root, storePath } = await fixture()
			const wrongMarker = JSON.stringify({ trowelStore: { other: { id: 'other' } } })
			await writeFile(storePath, wrongMarker, 'utf8')
			await expect(WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true })).rejects.toMatchObject({ code: 'invalid-record' })
			expect(await readFile(storePath, 'utf8')).toBe(wrongMarker)
		})

		test('cooperating subprocess sessions allocate distinct contiguous IDs in one store', async () => {
			const { root, storePath, store } = await storeFixture()
			await store.close()
			const { spawn } = await import('node:child_process')
			const source = `import { WorkflowStore } from './src/storages/workflow-store.ts'; const [filePath, projectRoot] = process.argv.slice(1); const store = await WorkflowStore.open({ filePath, projectRoot, projectId: 'project-1' }); const ids = []; for (let i = 0; i < 20; i++) ids.push(await store.allocateEntityId()); await store.close(); console.log(JSON.stringify(ids));`
			const run = () => new Promise<string>((resolve, reject) => {
				const child = spawn(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', source, storePath, root], { cwd: process.cwd(), stdio: ['ignore', 'pipe', 'pipe'] })
				let stdout = ''
				let stderr = ''
				child.stdout.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk })
				child.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
				child.once('error', reject)
				child.once('close', (code) => code === 0 ? resolve(stdout) : reject(new Error(`allocation subprocess failed (${code}): ${stderr}`)))
			})
			const outputs = await Promise.all([run(), run()])
			const allocated = outputs.flatMap((output) => JSON.parse(output) as string[]).sort((left, right) => Number(left) - Number(right))
			expect(allocated).toEqual(Array.from({ length: 40 }, (_, index) => String(index + 1)))
			const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
			expect((await reopened.readMarker()).nextEntityId).toBe('41')
			await reopened.close()
		})

		test('receipt-bound projection admission requires current expectations and matching change-operation identity', async () => {
			const { store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000080', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.admitSlice(sliceRecord('2'), { id: '10000000-0000-4000-8000-000000000079', changeId: '1', operationId: null, kind: 'slice-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', {}, { id: '10000000-0000-4000-8000-000000000084', changeId: '1', operationId: null, kind: 'slice-updated', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))).rejects.toMatchObject({ code: 'stale-transition' })
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000071', changeId: '3', operationId: null, kind: 'slice-updated', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))).rejects.toMatchObject({ code: 'identity-change' })
			await expect(store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000081', changeId: '1', operationId: null, kind: 'slice-updated', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, changeId: '3', readyForAgent: false }))).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true, changeId: '1' })
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000071')).toBeNull()
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000081')).toBeNull()
		})

		test('Change branch metadata update binds an expected current value and exact receipt context', async () => {
			const { store } = await storeFixture()
			await store.admitChange(changeRecord('1', { changeBranch: null }), { id: '10000000-0000-4000-8000-000000000110', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await expect(store.updateChangeBranch(changeRecord('1', { changeBranch: 'topic' }), { changeBranch: 'stale' }, { id: '10000000-0000-4000-8000-000000000111', changeId: '1', operationId: null, kind: 'branch-updated', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'stale-transition' })
			await expect(store.updateChangeBranch(changeRecord('1', { changeBranch: 'different' }), { changeBranch: 'stale' }, { id: '10000000-0000-4000-8000-000000000112', changeId: '2', operationId: null, kind: 'branch-updated', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'identity-change' })
			await store.updateChangeBranch(changeRecord('1', { changeBranch: 'topic' }), { changeBranch: null }, { id: '10000000-0000-4000-8000-000000000113', changeId: '1', operationId: null, kind: 'branch-updated', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			expect(await store.read(changeSchema, '1')).toMatchObject({ changeBranch: 'topic', targetBranch: 'main' })
			await expect(store.appendReceiptAndTransition(changeSchema, '1', { changeBranch: 'topic' }, { id: '10000000-0000-4000-8000-000000000114', changeId: '1', operationId: null, kind: 'bad-target-change', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, targetBranch: 'other' }))).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000114')).toBeNull()
		})

		test('failure grants and consumption receipts cannot cross change-operation episode bindings', async () => {
			const { store } = await storeFixture()
			const episode = { id: '10000000-0000-4000-8000-000000000072', changeId: '1', operationId: '10000000-0000-4000-8000-000000000073', kind: 'recovery' as const, used: '0', limit: '0', open: true, createdAt: timestamp, closedAt: null }
			await store.admitChange(changeRecord('1', { activeRevisionId: '10000000-0000-4000-8000-000000000071' }), { id: '10000000-0000-4000-8000-000000000108', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(revisionSchema, { id: '10000000-0000-4000-8000-000000000071', changeId: '1', revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			await store.admitOperation({ id: episode.operationId, changeId: '1', revisionId: '10000000-0000-4000-8000-000000000071', kind: 'fixture', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000109', changeId: '1', operationId: episode.operationId, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.admitFailureEpisode(episode, { id: '10000000-0000-4000-8000-000000000101', changeId: episode.changeId, operationId: episode.operationId, kind: 'episode-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await expect(store.recordFailureGrant({ id: '10000000-0000-4000-8000-000000000074', changeId: '2', operationId: episode.operationId, episodeId: episode.id, kind: 'retry', count: '1', grantedBy: 'human', createdAt: timestamp }, '0')).rejects.toMatchObject({ code: 'identity-change' })
			await expect(store.recordFailureGrant({ id: '10000000-0000-4000-8000-000000000075', changeId: '1', operationId: '10000000-0000-4000-8000-000000000076', episodeId: episode.id, kind: 'retry', count: '1', grantedBy: 'human', createdAt: timestamp }, '0')).rejects.toMatchObject({ code: 'identity-change' })
			await expect(store.admitFailureAttempt(episode.id, '0', { id: '10000000-0000-4000-8000-000000000077', changeId: '2', operationId: episode.operationId, kind: 'attempt-consumed', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })).rejects.toMatchObject({ code: 'identity-change' })
			expect(await store.read(failureEpisodeSchema, episode.id)).toMatchObject({ used: '0', limit: '0', open: true })
		})

		test('typed project/change/operation views compose admitted linked records without writes', async () => {
			const { root, storePath, store } = await storeFixture()
			const operationId = '10000000-0000-4000-8000-000000000061'
			const revisionId = '10000000-0000-4000-8000-000000000062'
			const executionId = '10000000-0000-4000-8000-000000000063'
			const candidateId = '10000000-0000-4000-8000-000000000064'
			const resourceId = '10000000-0000-4000-8000-000000000065'
			const receiptId = '10000000-0000-4000-8000-000000000066'
			await store.admitChange(changeRecord('1', { activeRevisionId: revisionId, materialization: { status: 'ready' } }), { id: '10000000-0000-4000-8000-000000000067', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertInitialSlice(sliceRecord('2', { changeId: '1' }))
			await store.insertImmutable(revisionSchema, { id: revisionId, changeId: '1', revision: '1', parentRevisionId: null, contract: { title: 'Change 1' }, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
			await store.admitOperation({ id: operationId, changeId: '1', revisionId, kind: 'implement', sliceIds: ['2'], expectedVersion: '1', sourceRef: 'refs/heads/topic', destinationRef: 'refs/heads/main', expectedSource: 'source', expectedBase: 'base', desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000069', changeId: '1', operationId, kind: 'operation-admitted', sourceId: 'source', baseId: 'base', payload: {}, createdAt: timestamp })
			await store.insertImmutable(executionSchema, { id: executionId, changeId: '1', operationId, revisionId, attempt: '1', harness: { type: 'codex' }, instructions: 'snapshot', contextSnapshot: {}, startedAt: timestamp, stoppedAt: null, outcome: null, metadata: {} })
			await store.admitResource({ id: resourceId, changeId: '1', operationId, executionId, kind: 'worktree', path: root, branch: 'topic', ownerInvocationId: null, state: 'active', inventory: ['src'], metadata: {}, updatedAt: timestamp }, { id: '10000000-0000-4000-8000-000000000070', changeId: '1', operationId, kind: 'resource-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertImmutable(candidateSchema, { id: candidateId, changeId: '1', operationId, revisionId, sourceSha: 'source', baseSha: 'base', treeSha: 'tree', assembledTreeSha: null, createdAt: timestamp, evidenceRefs: [] })
			await store.insertImmutable(receiptSchema, { id: receiptId, changeId: '1', operationId, kind: 'operation-admitted', sourceId: 'source', baseId: 'base', payload: { operationId }, createdAt: timestamp })
			const before = await readFile(storePath, 'utf8')
			const project = await store.readProjectView()
			const change = await store.readChangeView('1')
			const operation = await store.readOperationView(operationId)
			expect(project.changes.map((record) => record.id)).toEqual(['1'])
			expect(change).toMatchObject({ change: { id: '1', materialization: { status: 'ready' } }, slices: [{ id: '2' }], activeRevision: { id: revisionId }, operations: [{ id: operationId }] })
			expect(operation).toMatchObject({ operation: { id: operationId, expectedSource: 'source', expectedBase: 'base' }, resources: [{ id: resourceId }], candidates: [{ id: candidateId }], executions: [{ id: executionId }] })
			expect(operation?.receipts.map((receipt) => receipt.id).sort()).toEqual(['10000000-0000-4000-8000-000000000069', '10000000-0000-4000-8000-000000000070', receiptId].sort())
			expect(await store.readChangeView('999')).toBeNull()
			await expect(store.readChangeView('0')).rejects.toMatchObject({ code: 'invalid-record' })
			await expect(store.readOperationView('not-a-uuid')).rejects.toMatchObject({ code: 'invalid-record' })
			expect(await readFile(storePath, 'utf8')).toBe(before)
		})

		test('output workload retains every bounded chunk and reports actual file size', async () => {
			const { store, storePath } = await storeFixture()
			const { randomUUID } = await import('node:crypto')
			const startedAt = performance.now()
			const executionId = randomUUID()
			const expected = Array.from({ length: 64 }, (_, index) => ({
				id: randomUUID(), changeId: '1', executionId, stream: 'stdout' as const, sequence: String(index + 1),
				payload: `chunk-${index + 1}:` + 'x'.repeat(256), encodedBytes: Buffer.byteLength(`chunk-${index + 1}:` + 'x'.repeat(256)), createdAt: timestamp,
			}))
			for (const chunk of expected) await store.appendOutputChunk(chunk)
			const actual = await store.readOutputChunks(executionId)
			const elapsedMs = performance.now() - startedAt
			const fileBytes = (await stat(storePath)).size
			expect(actual).toEqual(expected)
			expect(fileBytes).toBeGreaterThan(expected.reduce((total, chunk) => total + chunk.encodedBytes, 0))
			expect(elapsedMs).toBeGreaterThan(0)
			expect(fileBytes).toBeGreaterThan(expected.reduce((total, chunk) => total + chunk.encodedBytes, 0))
			process.stdout.write(`[workflow-output-workload] chunks=${actual.length} payloadBytes=${actual.reduce((total, chunk) => total + chunk.encodedBytes, 0)} fileBytes=${fileBytes} elapsedMs=${elapsedMs.toFixed(1)}\n`)
		})

		test('failed adapter publication preserves prior bytes and publishes neither receipt nor projection', async () => {
			const { root, storePath, store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000090', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertInitialSlice(sliceRecord('2'))
			const before = await readFile(storePath)
			const directoryMode = (await stat(path.dirname(storePath))).mode & 0o777
			await import('node:fs/promises').then(({ chmod }) => chmod(path.dirname(storePath), 0o555))
			let failure: unknown
			try {
				await store.appendReceiptAndTransition(sliceSchema, '2', { readyForAgent: true }, { id: '10000000-0000-4000-8000-000000000091', changeId: '1', operationId: null, kind: 'write-failure-probe', sourceId: null, baseId: null, payload: {}, createdAt: timestamp }, (current) => ({ ...current, readyForAgent: false }))
			} catch (error) { failure = error }
			finally { await import('node:fs/promises').then(({ chmod }) => chmod(path.dirname(storePath), directoryMode)) }
			expect(failure).toMatchObject({ code: 'EACCES' })
			expect(await readFile(storePath)).toEqual(before)
			await store.close()
			const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
			expect(await reopened.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true })
			expect(await reopened.read(receiptSchema, '10000000-0000-4000-8000-000000000091')).toBeNull()
			await reopened.close()
		})

		test('two child processes preserve linked execution output, receipts and allocated counter values', async () => {
		const { root, storePath, store } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const changeId = '1'
		await store.admitChange(changeRecord(changeId), { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		const revisionId = '10000000-0000-4000-8000-000000000092'
		await store.insertImmutable(revisionSchema, { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'human' })
		const operationId = randomUUID()
		await store.admitOperation({ id: operationId, changeId, revisionId, kind: 'parallel-output', sliceIds: [], expectedVersion: '1', sourceRef: null, destinationRef: null, expectedSource: null, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.close()
			const { spawn } = await import('node:child_process')
			const startedAt = performance.now()
			const source = `import { randomUUID } from 'node:crypto'; import { WorkflowStore } from './src/storages/workflow-store.ts'; const [filePath, projectRoot, operationId, changeId, worker] = process.argv.slice(1); const store = await WorkflowStore.open({ filePath, projectRoot, projectId: 'project-1' }); const executionId = randomUUID(); const entityId = await store.allocateEntityId(); await store.insertImmutable((await import('./src/storages/models.ts')).executionSchema, { id: executionId, changeId, operationId, revisionId: '10000000-0000-4000-8000-000000000092', attempt: '1', harness: { type: 'fixture' }, instructions: 'parallel-output', contextSnapshot: {}, startedAt: '2026-11-24T00:00:00.000Z', stoppedAt: null, outcome: null, metadata: {} }); await store.insertImmutable((await import('./src/storages/models.ts')).receiptSchema, { id: randomUUID(), changeId, operationId, kind: 'parallel-output-counter', sourceId: null, baseId: null, payload: { worker, entityId, executionId }, createdAt: '2026-11-24T00:00:00.000Z' }); for (const stream of ['stdout', 'stderr']) for (let i = 1; i <= 8; i++) { const payload = worker + ':' + stream + ':' + i + ':λ🙂' + 'x'.repeat(96); await store.appendOutputChunk({ id: randomUUID(), changeId, executionId, stream, sequence: String(i), payload, encodedBytes: Buffer.byteLength(payload), createdAt: '2026-11-24T00:00:00.000Z' }); } await store.close(); console.log(JSON.stringify({ worker, entityId, executionId }));`
			const run = (worker: string) => new Promise<{ worker: string; entityId: string; executionId: string }>((resolve, reject) => {
				const child = spawn(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', source, storePath, root, operationId, changeId, worker], { cwd: process.cwd(), env: { ...process.env, TMPDIR: root }, stdio: ['ignore', 'pipe', 'pipe'] })
				let stdout = ''
				let stderr = ''
				child.stdout.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk })
				child.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
				child.once('error', reject)
				child.once('close', (code) => {
					if (code !== 0) return reject(new Error(`output subprocess ${worker} failed (${code}): ${stderr}`))
					try { resolve(JSON.parse(stdout) as { worker: string; entityId: string; executionId: string }) }
					catch (error) { reject(new Error(`output subprocess ${worker} returned invalid result: ${String(error)}; ${stderr}`)) }
				})
			})
			const workers = await Promise.all([run('A'), run('B')])
			const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
			const view = await reopened.readOperationView(operationId)
			const chunks = workers.flatMap((worker) => view?.output.filter((chunk) => chunk.executionId === worker.executionId) ?? [])
			const counts = workers.map((worker) => chunks.filter((chunk) => chunk.executionId === worker.executionId).length)
			const entityIds = workers.map((worker) => worker.entityId).sort((a, b) => Number(a) - Number(b))
			const receipts = view?.receipts.filter((receipt) => receipt.kind === 'parallel-output-counter') ?? []
			const payloadBytes = chunks.reduce((total, chunk) => total + chunk.encodedBytes, 0)
			const fileBytes = (await stat(storePath)).size
			const elapsedMs = performance.now() - startedAt
			expect(workers.map((worker) => worker.worker).sort()).toEqual(['A', 'B'])
			expect(entityIds).toEqual(['1', '2'])
			expect(counts).toEqual([16, 16])
			expect(chunks.every((chunk) => chunk.payload.includes('λ🙂') && chunk.encodedBytes === Buffer.byteLength(chunk.payload))).toBe(true)
			expect(receipts.map((receipt) => receipt.payload.entityId).sort((a, b) => Number(a) - Number(b))).toEqual(['1', '2'])
			expect((await reopened.readMarker()).nextEntityId).toBe('3')
			process.stdout.write(`[workflow-parallel-output] children=${workers.length} chunks=${chunks.length} receipts=${receipts.length} payloadBytes=${payloadBytes} fileBytes=${fileBytes} elapsedMs=${elapsedMs.toFixed(1)}\n`)
			await reopened.close()
		})

		test('stored reads reject malformed nested typed fields instead of silently accepting them', async () => {
			const { root, storePath, store } = await storeFixture()
			await store.admitChange(changeRecord('1'), { id: '10000000-0000-4000-8000-000000000102', changeId: '1', operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
			await store.insertInitialSlice(sliceRecord('2'))
			await store.close()
			const persisted = JSON.parse(await readFile(storePath, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
			persisted.trowelSlice['2'].blockedBy = ['1', 42]
			await writeFile(storePath, JSON.stringify(persisted), 'utf8')
			await expect(WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })).rejects.toMatchObject({ code: 'invalid-record' })
		})
	})
}
