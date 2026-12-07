import { randomUUID } from 'node:crypto'

import {
	candidateSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GhDeliveryOps } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import type { ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { assertCurrentCandidateGate, type GateRunRequest } from './gates.ts'
import { createManagedDraft, observeManagedPr, readyManagedPr } from './pr-flow.ts'
import { publicationPlanSettled, withPublicationFence } from './publication-fence.ts'
import { triageWorkflowFeedback } from './workflow-feedback.ts'

export type WorkflowDraftRuntime = {
	store: WorkflowStore
	provider?: GhDeliveryOps
	providerRepo?: () => Promise<string>
}

/** One exact source-ref effect with durable intent and current cancellation admission. */
export async function publishWorkflowSource(args: {
	store: WorkflowStore
	operation: import('../storages/models.ts').OperationRecord
	candidate: import('../storages/models.ts').CandidateRecord
	gate: GateRunRequest & { gateId: string }
	sourceBranch: string
	expectedRemote: string | null
	shippingRequestId?: string
}) {
	const { store, operation, candidate } = args,
		git = createRepoGit(store.identity.projectRoot)
	const history = await store.readReceiptKinds([
		'workflow-source-publication-planned',
		'publication-effect-response',
		'publication-effect-refused',
	])
	const plans = history.filter(
		(r) =>
			r.kind === 'workflow-source-publication-planned' &&
			r.operationId === operation.id &&
			r.payload.candidateId === candidate.id &&
			r.payload.sourceBranch === args.sourceBranch,
	)
	if (plans.length > 1) throw new Error('Competing exact source publication intents; preserve without retry.')
	if (plans[0]) {
		if (
			!publicationPlanSettled(history, plans[0].id) ||
			history.some((r) => r.kind === 'publication-effect-refused' && r.payload.planId === plans[0]!.id) ||
			(await git.readRemoteBranch(args.sourceBranch)) !== candidate.sourceSha
		)
			throw new Error('Source publication outcome unresolved or refused; no repeated effect.')
		return
	}
	await assertCurrentCandidateGate(args.gate)
	if ((await git.readRemoteBranch(args.sourceBranch)) !== args.expectedRemote)
		throw new Error('Source publication base changed before intent; no overwrite.')
	const plan = await store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId: operation.changeId,
		operationId: operation.id,
		kind: 'workflow-source-publication-planned',
		sourceId: candidate.sourceSha,
		baseId: candidate.baseSha,
		payload: {
			candidateId: candidate.id,
			sourceBranch: args.sourceBranch,
			expectedRemote: args.expectedRemote,
			shippingRequestId: args.shippingRequestId ?? null,
		},
		createdAt: new Date().toISOString(),
	})
	await withPublicationFence({
		store,
		operation,
		plan,
		planId: plan.id,
		shippingRequestId: args.shippingRequestId,
		verify: () => assertCurrentCandidateGate(args.gate),
		effect: async () => {
			if (args.expectedRemote === null) await git.publishNewBranch(args.sourceBranch, candidate.sourceSha)
			else
				await git.pushExactWithLease({
					commit: candidate.sourceSha,
					expectedBase: args.expectedRemote,
					destinationBranch: args.sourceBranch,
					worktreePath: args.gate.workspace,
				})
			if ((await git.readRemoteBranch(args.sourceBranch)) !== candidate.sourceSha)
				throw new Error('Source publication readback unknown; preserve exact intent without retry.')
			return { outcome: 'completed' as const, value: undefined }
		},
	})
}

/** Draft exactly after the implementation Gate, before optional broad audit.
 * No-diff is explicit no-integration, never a fake empty PR. */
export async function ensureWorkflowDraft(
	runtime: WorkflowDraftRuntime,
	gate: GateRunRequest & { gateId: string },
	shippingRequestId?: string,
) {
	return withGitReadController(() => ensureWorkflowDraftWithinReader(runtime, gate, shippingRequestId))
}

async function ensureWorkflowDraftWithinReader(
	runtime: WorkflowDraftRuntime,
	gate: GateRunRequest & { gateId: string },
	shippingRequestId?: string,
) {
	const config = await assertOwningExecutionConfig(runtime.store)
	const { candidate, operation } = await runtime.store.withSession(async () => {
		const candidate = await runtime.store.read(candidateSchema, gate.candidateId)
		return {
			candidate,
			operation: candidate ? await runtime.store.read(operationSchema, candidate.operationId) : null,
		}
	})
	if (!candidate || !operation || !operation.sourceRef || !operation.destinationRef || !candidate.baseSha)
		throw new Error('Draft source/base/Operation missing.')
	const scope = operation.sliceIds.length ? 'slice' : 'change'
	if (!config.config.ship.pr[scope]) return null
	const git = createRepoGit(runtime.store.identity.projectRoot)
	if ((await git.readCommit(candidate.baseSha)).tree === candidate.treeSha) return null
	if (!runtime.provider || !runtime.providerRepo) throw new Error('Configured PR integration provider unavailable.')
	const sourceBranch = String(operation.metadata.publicationSourceRef ?? operation.sourceRef).slice(
		'refs/heads/'.length,
	)
	const destinationBranch = operation.destinationRef.slice('refs/heads/'.length)
	const records = (await runtime.store.list(pullRequestSchema)).filter(
		(p) =>
			p.changeId === operation.changeId &&
			p.sourceBranch === sourceBranch &&
			p.destinationBranch === destinationBranch,
	)
	if (records.length > 1) throw new Error('Competing managed PR records; no replacement.')
	if (records[0])
		return observeManagedPr({ store: runtime.store, provider: runtime.provider, pullRequestId: records[0].id })
	const remote = await git.readRemoteBranch(sourceBranch)
	if (remote !== candidate.sourceSha) {
		if (remote !== operation.expectedSource && !(remote === null && operation.metadata.integratedRepair === true))
			throw new Error('Source remote diverged from admitted base; preserve without overwrite.')
		await publishWorkflowSource({
			store: runtime.store,
			operation,
			candidate,
			gate,
			sourceBranch,
			expectedRemote: remote,
			shippingRequestId,
		})
		return { sourcePublished: true as const }
	}
	const publicationHistory = await runtime.store.readReceiptKinds([
		'workflow-source-publication-planned',
		'publication-effect-response',
		'publication-effect-refused',
	])
	const sourcePlans = publicationHistory.filter(
		(r) =>
			r.kind === 'workflow-source-publication-planned' &&
			r.operationId === operation.id &&
			r.payload.candidateId === candidate.id &&
			r.payload.sourceBranch === sourceBranch,
	)
	if (sourcePlans.some((p) => !publicationPlanSettled(publicationHistory, p.id)))
		throw new Error('Source publication outcome unknown; no draft creation or repeated push.')
	return createManagedDraft({
		store: runtime.store,
		provider: runtime.provider,
		requestId: randomUUID(),
		shippingRequestId,
		implementation: gate,
		record: {
			id: randomUUID(),
			changeId: operation.changeId,
			sliceId: operation.sliceIds[0] ?? null,
			providerRepo: await runtime.providerRepo(),
			number: '1',
			sourceBranch,
			destinationBranch,
			observedHead: candidate.sourceSha,
			observedBase: candidate.baseSha,
			draft: true,
			state: 'open',
			updatedAt: new Date().toISOString(),
		},
		title: `Trowel Change ${operation.changeId}${scope === 'slice' ? ` Slices ${operation.sliceIds.join(', ')}` : ''}`,
		body: 'Approved contract and exact source/base verification recorded in the owning Trowel Repo.',
	})
}

export async function readyWorkflowDraft(
	runtime: WorkflowDraftRuntime & { runRole: ConfiguredAssessmentRunner },
	gate: GateRunRequest & { gateId: string },
	auditAssessmentId?: string,
	shippingRequest?: import('../storages/models.ts').ShippingRequestRecord | null,
) {
	return withGitReadController(() =>
		readyWorkflowDraftWithinReader(runtime, gate, auditAssessmentId, shippingRequest),
	)
}

async function readyWorkflowDraftWithinReader(
	runtime: WorkflowDraftRuntime & { runRole: ConfiguredAssessmentRunner },
	gate: GateRunRequest & { gateId: string },
	auditAssessmentId?: string,
	shippingRequest?: import('../storages/models.ts').ShippingRequestRecord | null,
) {
	const { candidate, operation } = await runtime.store.withSession(async () => {
		const candidate = await runtime.store.read(candidateSchema, gate.candidateId)
		return {
			candidate,
			operation: candidate ? await runtime.store.read(operationSchema, candidate.operationId) : null,
		}
	})
	if (!operation || !runtime.provider) return null
	const source = String(operation.metadata.publicationSourceRef ?? operation.sourceRef).slice('refs/heads/'.length)
	const destination = String(operation.destinationRef).slice('refs/heads/'.length)
	const records = (await runtime.store.list(pullRequestSchema)).filter(
		(p) => p.changeId === operation.changeId && p.sourceBranch === source && p.destinationBranch === destination,
	)
	if (records.length > 1) throw new Error('Competing managed PRs; no readiness effect.')
	if (records[0]?.draft && candidate) {
		const resource = (await runtime.store.readOperationRecords(resourceSchema, operation.id)).find(
			(r) => r.operationId === operation.id && r.path === gate.workspace && r.kind === 'worktree',
		)
		if (!resource) throw new Error('Feedback readiness exact source resource missing.')
		const triage = await triageWorkflowFeedback({
			...runtime,
			provider: runtime.provider,
			pr: records[0],
			operation,
			candidate,
			resource,
			shippingRequest,
		})
		if (triage.progress || triage.reasons.length) return triage
	}
	if (records[0]?.draft)
		await readyManagedPr({
			store: runtime.store,
			provider: runtime.provider,
			pullRequestId: records[0].id,
			gate,
			auditAssessmentId,
			shippingRequestId: shippingRequest?.id,
			requestId: randomUUID(),
		})
	return null
}
