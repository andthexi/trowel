import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import {
	candidateSchema,
	changeSchema,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	type ReceiptRecord,
	type ShippingRequestRecord,
} from '../storages/models.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { verifyOperationCandidate } from './assessment-policy.ts'
import { assessWorkflowChange } from './change-assessment.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { withInvocationClaim } from './ownership.ts'
import { createRevisionSnapshot } from './revisions.ts'
import { ensureWorkflowDraft, readyWorkflowDraft } from './workflow-draft.ts'
import { prepareWorkflowIntegration, publishWorkflowHostIntegration } from './workflow-integration.ts'
import { observeWorkflowCandidate } from './workflow-observer.ts'
import type { WorkflowPhaseRuntime } from './workflow-phases.ts'
import { publishWorkflowProviderIntegration } from './workflow-provider.ts'

/** Only explicit current Ship intent may publish/finalize the Change. Work
 * assessment is prerequisite evidence, not shipping intent or native approval. */
export async function shipWorkflowHostChange(runtime: WorkflowPhaseRuntime, request: ShippingRequestRecord) {
	return withGitReadController(() => shipWorkflowHostChangeWithinReader(runtime, request))
}

async function shipWorkflowHostChangeWithinReader(runtime: WorkflowPhaseRuntime, request: ShippingRequestRecord) {
	await assertShippingScope(runtime, request)
	const { view, history } = await runtime.store.withSession(async () => ({
		view: (await runtime.store.readChangeView(request.changeId))!,
		history: await runtime.store.readReceiptKinds([
			'workflow-shipment-selected',
			'workflow-change-draft-selected',
			'workflow-slices-accepted',
			'workflow-observation-planned',
			'workflow-change-assessed',
		]),
	}))
	const changeHead = await createRepoGit(runtime.store.identity.projectRoot).readRemoteBranch(
		view.change.changeBranch!,
	)
	const currentSelections = (kind: string) => {
		const rows = history.filter((r) => r.kind === kind && r.payload.shippingRequestId === request.id)
		const current = rows.filter((r) => r.sourceId === changeHead)
		if (
			rows.length &&
			!current.length &&
			!history.some(
				(r) =>
					r.kind === 'workflow-slices-accepted' &&
					r.payload.landed === changeHead &&
					view.operations.some(
						(op) => op.metadata.integratedRepair === true && op.expectedSource === rows.at(-1)!.sourceId,
					),
			)
		)
			throw new Error('Shipment source changed without an accepted in-contract repair; preserve intent.')
		return current
	}
	const retained = currentSelections('workflow-shipment-selected')
	if (retained.length > 1) throw new Error('Competing shipment selections; preserve exact unknown intent.')
	if (retained[0]) {
		const operation = await runtime.store.read(operationSchema, String(retained[0].payload.operationId))
		if (!operation) throw new Error('Recorded shipment source missing; no replacement.')
		const hadAssembly = (await runtime.store.readReceiptKinds(['workflow-integration-requested'])).some(
			(r) => r.kind === 'workflow-integration-requested' && r.operationId === operation.id,
		)
		const prepared = await prepareWorkflowIntegration(runtime, operation)
		if (!hadAssembly) return { progress: true, reasons: [] }
		const config = await assertOwningExecutionConfig(runtime.store)
		const result =
			config.config.ship.pr.change &&
			(prepared.receipt.payload.assembly as { outcome: string }).outcome !== 'no-diff'
				? await publishWorkflowProviderIntegration(
						{ ...runtime, provider: runtime.provider!, providerRepo: await runtime.providerRepo!() },
						prepared,
						request,
					)
				: await publishWorkflowHostIntegration(runtime, prepared, request.id)
		if (result.integration) await finalizeWorkflowShipping(runtime, request, result.integration)
		return { progress: result.progress, reasons: result.reasons }
	}
	const drafts = currentSelections('workflow-change-draft-selected')
	if (drafts.length > 1) throw new Error('Competing Change draft selections; preserve without replacement.')
	if (drafts[0]) {
		const original = (await runtime.store.read(operationSchema, String(drafts[0].payload.operationId)))!
		const candidate = (await runtime.store.read(candidateSchema, String(drafts[0].payload.candidateId)))!
		const observing = history.some(
			(r) =>
				r.kind === 'workflow-observation-planned' &&
				r.payload.originalCandidateId === candidate.id &&
				r.payload.reason === 'change-draft-publication',
		)
		const observed = await observeWorkflowCandidate(runtime.store, original, candidate, 'change-draft-publication')
		if (!observing)
			return { progress: true, reasons: ['Exact drafted Change observation recorded; checks/readiness follow.'] }
		const verified = await verifyOperationCandidate({
			...runtime,
			git: createRepoGit(runtime.store.identity.projectRoot),
			projectRoot: runtime.store.identity.projectRoot,
			operation: observed.operation,
			candidate: observed.candidate,
			resource: observed.resource,
			attemptId: observed.attemptId,
			phase: 'change-assess',
		})
		if (!verified.accepted) return { progress: false, reasons: ['Current drafted Change Gate/audit remains held.'] }
		const readiness = await readyWorkflowDraft(
			runtime,
			{
				store: runtime.store,
				projectRoot: runtime.store.identity.projectRoot,
				workspace: observed.resource.path,
				candidateId: observed.candidate.id,
				attemptId: observed.attemptId,
				step: 'change-assess',
				gateId: verified.gate.gate.id,
			},
			verified.audit?.assessment.id,
			request,
		)
		if (readiness) return readiness
		await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: request.changeId,
			operationId: observed.operation.id,
			kind: 'workflow-implementation-verified',
			sourceId: observed.operation.expectedSource,
			baseId: observed.operation.expectedBase,
			payload: {
				candidateId: observed.candidate.id,
				resourceId: observed.resource.id,
				attemptId: observed.attemptId,
				gateId: verified.gate.gate.id,
				auditAssessmentId: verified.audit?.assessment.id ?? null,
				phase: 'change-assess',
			},
			createdAt: new Date().toISOString(),
		})
		await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: request.changeId,
			operationId: observed.operation.id,
			kind: 'workflow-shipment-selected',
			sourceId: observed.operation.expectedSource,
			baseId: observed.operation.expectedBase,
			payload: { shippingRequestId: request.id, operationId: observed.operation.id },
			createdAt: new Date().toISOString(),
		})
		return { progress: true, reasons: [] }
	}
	const before = await readChangeLifecycle(runtime.store, request.changeId)
	const ready =
		before.state === 'ready-to-ship'
			? history
					.filter(
						(r) =>
							r.kind === 'workflow-change-assessed' &&
							r.changeId === request.changeId &&
							r.sourceId === changeHead,
					)
					.at(-1)
			: null
	const readyOperation = ready?.operationId ? await runtime.store.read(operationSchema, ready.operationId) : null
	const assessed = readyOperation
		? { operation: readyOperation, progress: false, reasons: [] }
		: await assessWorkflowChange(runtime, request.changeId, request)
	if (!assessed.operation) return { progress: false, reasons: assessed.reasons }
	const lifecycle = readyOperation ? before : await readChangeLifecycle(runtime.store, request.changeId)

	if (lifecycle.state !== 'ready-to-ship')
		return { progress: assessed.progress, reasons: ['Current assembled Change assessment is incomplete.'] }
	const config = await assertOwningExecutionConfig(runtime.store)
	await assertShippingScope(runtime, request)
	const source = assessed.operation
	if (config.config.ship.pr.change) {
		const proof = (await runtime.store.readReceiptKinds(['workflow-change-assessed'])).find(
			(r) => r.kind === 'workflow-change-assessed' && r.operationId === source.id,
		)!
		const draft = await ensureWorkflowDraft(
			runtime,
			{
				store: runtime.store,
				projectRoot: runtime.store.identity.projectRoot,
				workspace: String(
					(await runtime.store.readReceiptKinds(['candidate-admitted'])).find(
						(r) => r.kind === 'candidate-admitted' && r.payload.candidateId === proof.payload.candidateId,
					)!.payload.workspacePath,
				),
				candidateId: String(proof.payload.candidateId),
				attemptId: String(proof.payload.attemptId),
				step: 'change-assess',
				gateId: String(proof.payload.gateId),
			},
			request.id,
		)
		if (draft && 'sourcePublished' in draft)
			return { progress: true, reasons: ['Change source published; exact draft follows.'] }
		const candidate = (await runtime.store.read(candidateSchema, String(proof.payload.candidateId)))!
		await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: request.changeId,
			operationId: source.id,
			kind: 'workflow-change-draft-selected',
			sourceId: source.expectedSource,
			baseId: source.expectedBase,
			payload: { shippingRequestId: request.id, operationId: source.id, candidateId: candidate.id },
			createdAt: new Date().toISOString(),
		})
		return { progress: true, reasons: [] }
	}
	await runtime.store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId: request.changeId,
		operationId: source.id,
		kind: 'workflow-shipment-selected',
		sourceId: source.expectedSource,
		baseId: source.expectedBase,
		payload: { shippingRequestId: request.id, operationId: source.id },
		createdAt: new Date().toISOString(),
	})
	const existing = (await runtime.store.readReceiptKinds(['workflow-integration-requested'])).some(
		(r) => r.kind === 'workflow-integration-requested' && r.operationId === assessed.operation!.id,
	)
	const prepared = await prepareWorkflowIntegration(runtime, source)
	if (!existing) return { progress: true, reasons: [] }
	await assertShippingScope(runtime, request)
	const result = await publishWorkflowHostIntegration(runtime, prepared, request.id)
	if (!result.integration) return result
	await finalizeWorkflowShipping(runtime, request, result.integration)
	return { progress: true, reasons: [] }
}

export async function assertShippingScope(
	runtime: Pick<WorkflowPhaseRuntime, 'store'>,
	request: ShippingRequestRecord,
) {
	const { current, view } = await runtime.store.withSession(async () => ({
		current: await runtime.store.read(shippingRequestSchema, request.id),
		view: await runtime.store.readChangeView(request.changeId),
	}))
	if (
		!current ||
		current.changeId !== request.changeId ||
		(current.state !== 'active' && current.state !== 'waiting') ||
		!view?.activeRevision ||
		current.revisionId !== view.activeRevision.id ||
		!isDeepStrictEqual(current.scope, request.scope) ||
		!isDeepStrictEqual(current.scope, createRevisionSnapshot(view.change, view.slices, view.activeRevision))
	)
		throw new Error('Explicit current shipping scope changed; no dispatch/publication/finalization.')
	return { current, view }
}

export async function finalizeWorkflowShipping(
	runtime: Pick<WorkflowPhaseRuntime, 'store'>,
	request: ShippingRequestRecord,
	integration: ReceiptRecord,
) {
	return withInvocationClaim(runtime.store, async () => {
		const { current, view } = await assertShippingScope(runtime, request)
		const saved = await runtime.store.read(receiptSchema, integration.id)
		if (
			!isDeepStrictEqual(saved, integration) ||
			integration.changeId !== request.changeId ||
			(integration.kind !== 'integration-published' && integration.kind !== 'provider-integration-accepted')
		)
			throw new Error('Shipment requires exact verified integration, not provider merge timestamp.')
		const lifecycle = await readChangeLifecycle(runtime.store, request.changeId)
		if (lifecycle.holds.length || view.slices.some((s) => !lifecycle.acceptedSliceIds.includes(s.id)))
			throw new Error(
				'Current Slice/repair/revision/verification holds prevent final acceptance; landed history retained.',
			)
		const operation = integration.operationId
			? await runtime.store.read(operationSchema, integration.operationId)
			: null
		if (!operation || operation.desiredControl !== 'running')
			throw new Error('Shipment Operation stopped before final acceptance.')
		const landed =
			integration.kind === 'integration-published' ? integration.payload.landedCommit : integration.payload.landed
		if (
			(await createRepoGit(runtime.store.identity.projectRoot).readRemoteBranch(view.change.targetBranch)) !==
			landed
		)
			throw new Error('Target advanced before final acceptance; preserve intent/integration and hold.')
		return runtime.store.withSession(async () => {
			const now = new Date().toISOString(),
				receipt: ReceiptRecord = {
					id: randomUUID(),
					changeId: request.changeId,
					operationId: null,
					kind: 'change-accepted',
					sourceId: String(landed),
					baseId: integration.baseId,
					payload: {
						shippingRequestId: request.id,
						revisionId: current.revisionId,
						integrationId: integration.id,
						landed,
					},
					createdAt: now,
				}
			await runtime.store.appendReceiptAndTransition(
				changeSchema,
				request.changeId,
				view.change,
				receipt,
				(c) => ({
					...c,
					closedAt: now,
				}),
			)
			await runtime.store.appendReceiptAndTransition(
				shippingRequestSchema,
				current.id,
				current,
				{ ...receipt, id: randomUUID(), kind: 'shipping-complete' },
				(r) => ({ ...r, state: 'complete' as const, updatedAt: now }),
			)
			return receipt
		})
	})
}
