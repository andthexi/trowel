import { randomUUID } from 'node:crypto'

import {
	assessmentSchema,
	candidateSchema,
	failureEpisodeSchema,
	gateSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
	type OperationRecord,
} from '../storages/models.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { verifyOperationCandidate } from './assessment-policy.ts'
import { listCurrentFindings } from './findings.ts'
import { assertCurrentCandidateGate, runCandidateGates } from './gates.ts'
import { withPublicationFence } from './publication-fence.ts'
import { readyWorkflowDraft } from './workflow-draft.ts'
import { prepareWorkflowIntegration } from './workflow-integration.ts'
import { observeWorkflowCandidate } from './workflow-observer.ts'
import type { WorkflowPhaseRuntime } from './workflow-phases.ts'
import { recoverWorkflowOperation } from './workflow-recovery.ts'

/** Correct only the exact independently bound feedback Finding. The original
 * PR, merge preparation and spent allowance remain; push uses an old-head lease. */
export async function repairWorkflowFeedback(runtime: WorkflowPhaseRuntime, operation: OperationRecord) {
	return withGitReadController(() => repairWorkflowFeedbackWithinReader(runtime, operation))
}

async function repairWorkflowFeedbackWithinReader(runtime: WorkflowPhaseRuntime, operation: OperationRecord) {
	const store = runtime.store
	const { current, history } = await store.withSession(async () => ({
		current: await store.read(operationSchema, operation.id),
		history: await store.readReceiptKinds([
			'workflow-feedback-correction-requested',
			'workflow-feedback-repair-complete',
			'workflow-feedback-source-published',
			'workflow-feedback-source-publication-planned',
			'workflow-observation-planned',
			'workflow-implementation-verified',
			'workflow-integration-requested',
		]),
	}))
	if (!current || current.desiredControl !== 'running')
		return { progress: false, reasons: ['Feedback correction owner is missing or stopped.'] }
	operation = current
	const requests = history.filter(
		(r) => r.kind === 'workflow-feedback-correction-requested' && r.operationId === operation.id,
	)
	if (requests.length !== 1 || operation.desiredControl !== 'running')
		return { progress: false, reasons: ['Feedback correction owner is missing, competing or stopped.'] }
	const request = requests[0]!
	const shippingRequestId =
		typeof request.payload.shippingRequestId === 'string' ? request.payload.shippingRequestId : undefined
	if (history.some((r) => r.kind === 'workflow-feedback-repair-complete' && r.payload.requestId === request.id))
		return { progress: false, reasons: [] }
	const { unresolved, pendingRework } = await store.withSession(async () => ({
		unresolved: (
			await listCurrentFindings({ store, changeId: operation.changeId, operationId: operation.id })
		).filter((f) => f.finding.disposition === 'unresolved'),
		pendingRework: (await store.list(failureEpisodeSchema)).some(
			(episode) => episode.operationId === operation.id && episode.kind === 'rework' && episode.open,
		),
	}))
	if (unresolved.length || pendingRework) return recoverWorkflowOperation(runtime, operation)
	const { candidate, pr, producer, resource } = await store.withSession(async () => {
		const candidate = (await store.readOperationRecords(candidateSchema, operation.id)).at(-1),
			pr = await store.read(pullRequestSchema, String(request.payload.pullRequestId))
		const producer = candidate ? (await store.readCandidateExecutions(candidate.id))[0] : null
		return {
			candidate,
			pr,
			producer,
			resource: producer ? await store.read(resourceSchema, String(producer.metadata.resourceId)) : null,
		}
	})
	if (!candidate || !pr || !runtime.provider || pr.state !== 'open')
		return { progress: false, reasons: ['Correction source/provider/recorded open PR missing; no replacement.'] }
	if (!resource || !producer) throw new Error('Feedback correction producer missing.')
	const git = createRepoGit(store.identity.projectRoot)
	const publication = history.filter(
		(r) => r.kind === 'workflow-feedback-source-published' && r.payload.requestId === request.id,
	)
	if (!publication.length) {
		const gate = await runCandidateGates({
			store,
			projectRoot: store.identity.projectRoot,
			workspace: resource.path,
			candidateId: candidate.id,
			attemptId: String(producer.metadata.attemptId),
			step: 'repair',
		})
		if (gate.gate.status !== 'passed' && gate.gate.status !== 'empty')
			return { progress: false, reasons: ['Corrected feedback source Gate failed; preserve without push.'] }
		const plans = history.filter(
			(r) => r.kind === 'workflow-feedback-source-publication-planned' && r.payload.requestId === request.id,
		)
		if (plans.length)
			return {
				progress: false,
				reasons: ['Feedback source push outcome unknown; exact reconciliation required, no repeated push.'],
			}
		const previous = String(request.payload.candidateId),
			old = await store.read(candidateSchema, previous)
		if (!old || (await git.readRemoteBranch(pr.sourceBranch)) !== old.sourceSha)
			throw new Error('Feedback PR source advanced; preserve without overwrite.')
		const plan = await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'workflow-feedback-source-publication-planned',
			sourceId: candidate.sourceSha,
			baseId: candidate.baseSha,
			payload: {
				requestId: request.id,
				pullRequestId: pr.id,
				previousHead: old.sourceSha,
				candidateId: candidate.id,
				shippingRequestId: shippingRequestId ?? null,
			},
			createdAt: new Date().toISOString(),
		})
		await withPublicationFence({
			store,
			operation,
			plan,
			planId: plan.id,
			shippingRequestId,
			verify: () =>
				assertCurrentCandidateGate({
					store,
					projectRoot: store.identity.projectRoot,
					workspace: resource.path,
					candidateId: candidate.id,
					attemptId: String(producer.metadata.attemptId),
					step: 'repair',
					gateId: gate.gate.id,
				}),
			effect: async () => {
				await git.pushExactWithLease({
					commit: candidate.sourceSha,
					expectedBase: old.sourceSha,
					destinationBranch: pr.sourceBranch,
					worktreePath: resource.path,
				})
				if ((await git.readRemoteBranch(pr.sourceBranch)) !== candidate.sourceSha)
					throw new Error('Feedback source exact readback differs; retain unknown intent.')
				await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: operation.changeId,
					operationId: operation.id,
					kind: 'workflow-feedback-source-published',
					sourceId: candidate.sourceSha,
					baseId: candidate.baseSha,
					payload: {
						requestId: request.id,
						planId: plan.id,
						candidateId: candidate.id,
						pullRequestId: pr.id,
					},
					createdAt: new Date().toISOString(),
				})
				return { outcome: 'completed' as const, value: undefined }
			},
		})
		await (
			await import('./pr-flow.ts')
		).observeManagedPr({ store, provider: runtime.provider, pullRequestId: pr.id })
		return {
			progress: true,
			reasons: ['Exact feedback correction published/redrafted; current observation checks follow.'],
		}
	}
	const hadObservation = history.some(
		(r) =>
			r.kind === 'workflow-observation-planned' &&
			r.payload.originalCandidateId === candidate.id &&
			r.payload.reason === `feedback-correction:${request.id}`,
	)
	const observed = await observeWorkflowCandidate(store, operation, candidate, `feedback-correction:${request.id}`)
	if (!hadObservation)
		return { progress: true, reasons: ['Exact corrected source observer admitted; current checks follow.'] }
	const proof = history.find(
		(r) => r.kind === 'workflow-implementation-verified' && r.operationId === observed.operation.id,
	)
	if (!proof) {
		const phase = operation.sliceIds.length ? ('implement' as const) : ('change-assess' as const)
		const { hadAudit, reuseGateId } = await store.withSession(async () => ({
			hadAudit: (await store.list(assessmentSchema)).some(
				(a) =>
					a.operationId === observed.operation.id &&
					a.candidateId === observed.candidate.id &&
					a.role === 'audit',
			),
			reuseGateId: (await store.list(gateSchema))
				.filter((g) => g.candidateId === observed.candidate.id && g.step === phase)
				.sort((a, b) => a.createdAt.localeCompare(b.createdAt))
				.at(-1)?.id,
		}))
		const verified = await verifyOperationCandidate({
			...runtime,
			git,
			projectRoot: store.identity.projectRoot,
			...observed,
			phase,
			reuseGateId,
		})
		if (!verified.accepted)
			return { progress: false, reasons: ['Corrected feedback source fresh Gate/audit held.'] }
		if (!hadAudit && verified.audit)
			return { progress: true, reasons: ['Exact corrected source Audit admitted; PR readiness follows.'] }
		const ready = await readyWorkflowDraft(
			runtime,
			{
				store,
				projectRoot: store.identity.projectRoot,
				workspace: observed.resource.path,
				candidateId: observed.candidate.id,
				attemptId: observed.attemptId,
				step: operation.sliceIds.length ? 'implement' : 'change-assess',
				gateId: verified.gate.gate.id,
			},
			verified.audit?.assessment.id,
			shippingRequestId ? await store.read(shippingRequestSchema, shippingRequestId) : null,
		)
		if (ready) return ready
		await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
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
			},
			createdAt: new Date().toISOString(),
		})
		return { progress: true, reasons: ['Current feedback correction verified; separate assembly follows.'] }
	}
	const next = await prepareWorkflowIntegration(runtime, observed.operation)
	const original = await store.read(operationSchema, String(request.payload.originalOperationId))
	const plans = history.filter((r) => r.kind === 'workflow-integration-requested' && r.operationId === original?.id)
	if (plans.length !== 1) throw new Error('Original PR integration intent missing or competing.')
	await store.withSession(async () => {
		await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'workflow-feedback-integration-selected',
			sourceId: observed.candidate.sourceSha,
			baseId: observed.candidate.baseSha,
			payload: {
				originalIntegrationId: plans[0]!.payload.integrationOperationId,
				sourceOperationId: observed.operation.id,
				integrationOperationId: next.operation.id,
			},
			createdAt: new Date().toISOString(),
		})
		await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'workflow-feedback-repair-complete',
			sourceId: observed.candidate.sourceSha,
			baseId: observed.candidate.baseSha,
			payload: { requestId: request.id, integrationOperationId: next.operation.id },
			createdAt: new Date().toISOString(),
		})
	})
	return {
		progress: true,
		reasons: ['Bounded correction preserved original PR and selected fresh exact integration.'],
	}
}
