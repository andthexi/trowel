import { v } from 'valleyed'

import {
	decisionSchema,
	proposalSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type ChangeRecord,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { validateJson } from '../utils/parse-json.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { listCurrentFindings } from './findings.ts'
import { selectAcceptedSliceIds, selectCurrentOperationHolds } from './operations.ts'
import { createRevisionSnapshot, validateBlockerGraph } from './revisions.ts'
import { readWorkflowSliceAcceptance } from './workflow-acceptance.ts'
import { readWorkflowAssessmentEvidence } from './workflow-readiness.ts'

export type LifecycleHold = { sliceIds: string[]; reason: string; detail: string }
export type ChangeLifecycleView = {
	changeId: string
	revisionId: string | null
	state: 'open' | 'ready-to-assess' | 'ready-to-ship' | 'done' | 'aborted' | 'held'
	acceptedSliceIds: string[]
	actionableSliceIds: string[]
	operations: OperationRecord[]
	holds: LifecycleHold[]
}

export function readChangeTerminalEvidence(change: ChangeRecord, history: ReceiptRecord[]): ReceiptRecord | null {
	const terminal = history.filter(
		(r) => r.changeId === change.id && (r.kind === 'change-accepted' || r.kind === 'change-abandoned'),
	)
	if (change.closedAt === null) {
		if (terminal.length)
			throw new Error('Terminal Change evidence conflicts with open projection; preserve and hold.')
		return null
	}
	if (terminal.length !== 1 || terminal[0]!.operationId !== null || terminal[0]!.createdAt !== change.closedAt)
		throw new Error('Terminal Change evidence missing, competing or mismatched; preserve and hold.')
	return terminal[0]!
}

export async function readChangeLifecycle(store: WorkflowStore, changeId: string): Promise<ChangeLifecycleView> {
	const { id } = validateJson(
		v.object({ id: receiptSchema.fields.changeId.pipe }),
		JSON.stringify({ id: changeId }),
		'Change lifecycle input',
	)
	await assertOwningExecutionConfig(store)
	const { view, receipts } = await store.withSession(async () => ({
		view: await store.readChangeView(id),
		receipts: await store.readHistory(receiptSchema),
	}))
	if (!view) throw new Error(`Change '${id}' not found`)
	const empty = {
		changeId: id,
		revisionId: view.change.activeRevisionId,
		acceptedSliceIds: [],
		actionableSliceIds: [],
		operations: [],
		holds: [],
	}
	try {
		const terminal = readChangeTerminalEvidence(view.change, receipts)
		if (terminal) return { ...empty, state: terminal.kind === 'change-accepted' ? 'done' : 'aborted' }
	} catch (error) {
		return {
			...empty,
			state: 'held',
			holds: [
				{
					sliceIds: [],
					reason: 'terminal-evidence',
					detail: error instanceof Error ? error.message : String(error),
				},
			],
		}
	}
	if (!view.activeRevision || view.change.materialization.state !== 'complete')
		return {
			...empty,
			state: 'held',
			holds: [
				{
					sliceIds: [],
					reason: 'incomplete-creation',
					detail: 'Approved complete initial Revision is missing.',
				},
			],
		}
	const { revisions, proposals, resources, decisions } = await store.withSession(async () => ({
		revisions: await store.list(revisionSchema),
		proposals: await store.list(proposalSchema),
		resources: await store.list(resourceSchema),
		decisions: await store.list(decisionSchema),
	}))
	const holds: LifecycleHold[] = []
	let graph: ReturnType<typeof validateBlockerGraph>
	try {
		graph = validateBlockerGraph(view.slices)
		const snapshot = createRevisionSnapshot(view.change, view.slices, view.activeRevision)
		if (
			JSON.stringify(snapshot.contract) !== JSON.stringify(view.activeRevision.contract) ||
			JSON.stringify(snapshot.blockerGraph) !== JSON.stringify(view.activeRevision.blockerGraph)
		)
			throw new Error('Mutable projections differ from approved contract.')
	} catch (error) {
		return {
			...empty,
			state: 'held',
			holds: [
				{
					sliceIds: [],
					reason: 'invalid-approved-scope',
					detail: error instanceof Error ? error.message : String(error),
				},
			],
		}
	}
	const accepted = new Set(
		selectAcceptedSliceIds({
			changeId: id,
			revisionId: view.activeRevision.id,
			operations: view.operations,
			receipts,
			decisions,
		}),
	)
	const completedOperations = new Set<string>()
	for (const receipt of receipts.filter(
		(r) =>
			r.kind === 'workflow-slices-accepted' &&
			r.changeId === id &&
			r.payload.revisionId === view.activeRevision!.id,
	)) {
		try {
			const proof = await readWorkflowSliceAcceptance(store, receipt)
			for (const sliceId of proof.operation.sliceIds) accepted.add(sliceId)
			completedOperations.add(proof.operation.id)
			completedOperations.add(proof.implementationOperationId)
			if ('postOperationId' in proof && proof.postOperationId) completedOperations.add(proof.postOperationId)
			let source = view.operations.find((op) => op.id === proof.implementationOperationId)
			const seen = new Set<string>()
			while (source?.metadata.originalOperationId) {
				if (seen.has(source.id)) throw new Error('Observer ancestry cycle cannot establish completion.')
				seen.add(source.id)
				completedOperations.add(String(source.metadata.originalOperationId))
				source = view.operations.find((op) => op.id === source!.metadata.originalOperationId)
			}
		} catch {
			continue
		}
	}
	let changeAssessed = false
	const changeHead = view.change.changeBranch
		? await createRepoGit(store.identity.projectRoot).readRemoteBranch(view.change.changeBranch)
		: null
	const targetHead = await createRepoGit(store.identity.projectRoot).readRemoteBranch(view.change.targetBranch)
	for (const proof of receipts.filter((r) => r.kind === 'workflow-change-assessed' && r.changeId === id)) {
		const operation = view.operations.find((op) => op.id === proof.operationId)
		const resource = resources.find((r) => r.id === proof.payload.resourceId)
		if (
			!operation ||
			!resource ||
			operation.revisionId !== view.activeRevision.id ||
			operation.expectedSource !== changeHead ||
			operation.expectedBase !== targetHead
		)
			continue
		try {
			await readWorkflowAssessmentEvidence(store, proof, 'change-assess')
			changeAssessed = true
			completedOperations.add(operation.id)
		} catch {
			continue
		}
	}
	const pendingOperations = view.operations.filter(
		(op) => !completedOperations.has(op.id) && !op.metadata.workflowAssessment,
	)
	for (const repair of pendingOperations.filter((op) => op.metadata.integratedRepair === true)) {
		for (const sliceId of repair.sliceIds) accepted.delete(sliceId)
		holds.push({
			sliceIds: repair.sliceIds,
			reason: 'integrated-repair',
			detail: `Repair ${repair.id} awaits exact verified integration.`,
		})
	}
	const current = selectCurrentOperationHolds({
		changeId: id,
		activeRevisionId: view.activeRevision.id,
		operations: pendingOperations,
		proposals,
		resources,
		authorizationEvidence: { receipts, decisions },
		revisionContext: {
			change: view.change,
			currentRevision: view.activeRevision,
			currentSlices: view.slices,
			revisions,
		},
		sliceScope: { changeId: id, revisionId: view.activeRevision.id, graph: view.slices },
	})
	for (const hold of current) {
		if (hold.reason === 'operation-status') continue
		const operation = view.operations.find((op) => op.id === hold.operationId)!
		holds.push({ sliceIds: [...operation.sliceIds], reason: hold.reason, detail: hold.detail })
	}
	const findings = await listCurrentFindings({ store, changeId: id })
	for (const finding of findings.filter((f) => f.finding.disposition === 'unresolved')) {
		const operation = view.operations.find((op) => op.id === finding.finding.operationId)
		holds.push({
			sliceIds: operation?.sliceIds ?? [],
			reason: 'unresolved-finding',
			detail: `Finding ${finding.finding.id} remains unresolved.`,
		})
	}
	const held = (sliceId: string) =>
		holds.some((hold) => hold.sliceIds.length === 0 || hold.sliceIds.includes(sliceId))
	const ready = graph
		.filter(
			(node) =>
				!accepted.has(node.id) &&
				!held(node.id) &&
				node.blockedBy.every((blocker) => accepted.has(blocker)) &&
				view.slices.find((s) => s.id === node.id)?.readyForAgent === true &&
				!pendingOperations.some(
					(op) =>
						op.sliceIds.includes(node.id) &&
						op.desiredControl !== 'stopped' &&
						op.status !== 'accepted' &&
						op.status !== 'abandoned',
				),
		)
		.map((s) => s.id)
	return {
		changeId: id,
		revisionId: view.activeRevision.id,
		state:
			graph.every((s) => accepted.has(s.id)) && holds.length === 0
				? changeAssessed
					? 'ready-to-ship'
					: 'ready-to-assess'
				: holds.length
					? 'held'
					: 'open',
		acceptedSliceIds: [...accepted],
		actionableSliceIds: ready,
		operations: view.operations.filter(
			(op) =>
				!completedOperations.has(op.id) &&
				(!op.metadata.workflowAssessment ||
					(op.expectedSource === changeHead && op.expectedBase === targetHead)),
		),
		holds,
	}
}
