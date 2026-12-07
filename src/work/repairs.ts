import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	attemptSchema,
	candidateSchema,
	executionSchema,
	failureEpisodeSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
	sliceSchema,
	type OperationRecord,
	type ShippingRequestRecord,
} from '../storages/models.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { runConfiguredAssessment, verifyOperationCandidate } from './assessment-policy.ts'
import { assertOwningExecutionConfig, prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { admitTargetedVerification, listCurrentFindings, readOriginalFindingEvidence } from './findings.ts'
import { assertCurrentCandidateGate, runCandidateGates } from './gates.ts'
import { runLocalEffect } from './local-effects.ts'
import { withInvocationClaim } from './ownership.ts'
import { closeFailureEpisodeWithEvidence, ensureFailureEpisode, prepareRecoveryAttempt } from './recovery.ts'
import { readRepairFindingBinding } from './repair-bindings.ts'
import { createRevisionSnapshot } from './revisions.ts'
import { resolveExecutionLaunchSelection } from './turn.ts'
import { ensureWorkflowDraft, readyWorkflowDraft } from './workflow-draft.ts'
import { observeWorkflowCandidate } from './workflow-observer.ts'
import type { WorkflowPhaseRuntime } from './workflow-phases.ts'

const repairInput = v.object({
	changeId: operationSchema.fields.changeId.pipe,
	findingIds: v
		.array(receiptSchema.pkField.pipe)
		.pipe(
			v.custom(
				(ids: string[]) => ids.length > 0 && new Set(ids).size === ids.length,
				'must select unique Findings',
			),
		),
	sliceIds: v
		.array(sliceSchema.pkField.pipe)
		.pipe(
			v.custom(
				(ids: string[]) => ids.length > 0 && new Set(ids).size === ids.length,
				'must select unique Slices',
			),
		),
})

/** Fresh branch from current accumulated Change, not a stacked original Slice
 * or a Target remediation branch. Original integration and PR stay intact. */
export async function requestIntegratedRepair(
	runtime: Pick<WorkflowPhaseRuntime, 'store'>,
	args: {
		changeId: string
		findingIds: string[]
		sliceIds: string[]
		shippingRequest?: ShippingRequestRecord | null
	},
) {
	const input = validateJson(repairInput, JSON.stringify(args), 'Integrated repair request')
	return withInvocationClaim(runtime.store, async () => {
		await runtime.store.assertChangeDispatchable(input.changeId)
		const store = runtime.store,
			view = await store.readChangeView(input.changeId)
		if (
			!view?.activeRevision ||
			view.change.closedAt ||
			!view.change.changeBranch ||
			input.sliceIds.some((id) => !view.slices.some((s) => s.id === id))
		)
			throw new Error('Repair requires exact open approved Slice scope.')
		await assertOwningExecutionConfig(store)
		const snapshot = createRevisionSnapshot(view.change, view.slices, view.activeRevision)
		if (
			!isDeepStrictEqual(snapshot.contract, view.activeRevision.contract) ||
			!isDeepStrictEqual(snapshot.blockerGraph, view.activeRevision.blockerGraph)
		)
			throw new Error('Repair cannot revise approved scope.')
		const history = await store.readReceiptKinds([
			'provider-integration-recorded',
			'integration-published',
			'repair-requested',
			'finding-recorded',
		])
		if (
			history.some(
				(r) =>
					r.changeId === input.changeId &&
					(r.kind === 'provider-integration-recorded' || r.kind === 'integration-published') &&
					(r.payload.destinationRef === `refs/heads/${view.change.targetBranch}` ||
						(r.kind === 'provider-integration-recorded' &&
							view.operations.some(
								(op) =>
									op.id === r.operationId &&
									op.destinationRef === `refs/heads/${view.change.targetBranch}`,
							))),
			)
		)
			throw new Error('Target has landed; remediation requires human authorization.')
		const findings = await listCurrentFindings({ store, changeId: input.changeId })
		const selected = input.findingIds.map((id: string) => findings.find((finding) => finding.finding.id === id))
		if (selected.some((finding) => !finding || finding.finding.disposition !== 'unresolved'))
			throw new Error('Repair requires exact unresolved Findings.')
		const git = createRepoGit(store.identity.projectRoot),
			head = await git.readRemoteBranch(view.change.changeBranch)
		if (!head) throw new Error('Repair Change destination missing.')
		for (const entry of selected) {
			const original = await readOriginalFindingEvidence({
				store,
				changeId: input.changeId,
				operationId: entry!.finding.operationId,
				findingId: entry!.finding.id,
			})
			const candidate = await store.read(candidateSchema, original.payload.candidateId),
				owner = await store.read(operationSchema, entry!.finding.operationId)
			if (
				!candidate ||
				candidate.sourceSha !== head ||
				candidate.revisionId !== view.activeRevision.id ||
				!owner ||
				owner.sliceIds.some((id) => !input.sliceIds.includes(id))
			)
				throw new Error(
					'Repair Finding is not bound to current integrated Change/scope; reassess before proposing repair.',
				)
			if (
				history.some(
					(r) =>
						r.kind === 'provider-integration-recorded' &&
						r.operationId === owner.id &&
						(r.payload.destinationRef === `refs/heads/${view.change.targetBranch}` ||
							(r.kind === 'provider-integration-recorded' &&
								view.operations.some(
									(op) =>
										op.id === r.operationId &&
										op.destinationRef === `refs/heads/${view.change.targetBranch}`,
								))),
				)
			)
				throw new Error('Target defect requires human remediation; no automatic repair.')
		}
		const prior = history.filter(
			(r) =>
				r.kind === 'repair-requested' &&
				r.changeId === input.changeId &&
				isDeepStrictEqual(r.payload.findingIds, input.findingIds),
		)
		if (prior.length > 1) throw new Error('Competing integrated repair requests.')
		if (prior[0]) {
			const operation = await store.read(operationSchema, prior[0].operationId!)
			if (!operation || !isDeepStrictEqual(operation.sliceIds, input.sliceIds))
				throw new Error('Retained repair scope differs; no replacement.')
			if (args.shippingRequest) {
				const current = await store.read(shippingRequestSchema, args.shippingRequest.id)
				if (
					!current ||
					current.revisionId !== operation.revisionId ||
					(current.state !== 'active' && current.state !== 'waiting')
				)
					throw new Error('Retained repair shipping request is inactive.')
				await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: input.changeId,
					operationId: operation.id,
					kind: 'workflow-repair-shipping-linked',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					payload: { shippingRequestId: current.id, operationId: operation.id },
					createdAt: new Date().toISOString(),
				})
			}
			return operation
		}
		if (args.shippingRequest) {
			const current = await store.read(shippingRequestSchema, args.shippingRequest.id)
			if (
				!current ||
				current.changeId !== input.changeId ||
				current.revisionId !== view.activeRevision.id ||
				(current.state !== 'active' && current.state !== 'waiting') ||
				!isDeepStrictEqual(current.scope, snapshot)
			)
				throw new Error('Repair shipping scope differs or was cancelled.')
		}
		const id = randomUUID(),
			branch = `trowel-repair-${id}`,
			now = new Date().toISOString()
		const originalReceipts = input.findingIds.map(
			(fid: string) =>
				history.find((receipt) => receipt.kind === 'finding-recorded' && receipt.payload.findingId === fid)!.id,
		)
		const operation: OperationRecord = {
			id,
			changeId: input.changeId,
			revisionId: view.activeRevision.id,
			kind: 'sliceImplement',
			sliceIds: input.sliceIds,
			expectedVersion: '1',
			sourceRef: `refs/heads/${branch}`,
			destinationRef: `refs/heads/${view.change.changeBranch}`,
			expectedSource: head,
			expectedBase: head,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {
				integratedRepair: true,
				findingIds: input.findingIds,
				originalReceipts,
				shippingRequestId: args.shippingRequest?.id ?? null,
			},
			updatedAt: now,
		}
		const plan = {
			id: randomUUID(),
			changeId: input.changeId,
			operationId: id,
			kind: 'repair-requested',
			sourceId: head,
			baseId: head,
			payload: {
				operationId: id,
				findingIds: input.findingIds,
				sliceIds: input.sliceIds,
				revisionId: view.activeRevision.id,
				source: head,
				originalReceipts,
				shippingRequestId: args.shippingRequest?.id ?? null,
			},
			createdAt: now,
		}
		await store.admitOperation(operation, plan)
		await git.fetchCommit(head)
		await store.assertChangeDispatchable(input.changeId)
		if ((await store.read(operationSchema, operation.id))?.desiredControl !== 'running')
			throw new Error('Repair stopped before branch creation; preserve admitted intent.')
		await runLocalEffect({
			store,
			operation,
			plan,
			effect: { kind: 'branch-create', branch, expected: head, path: null },
			run: async () => {
				await git.createBranchRef(branch, head)
				if ((await git.resolveRef(operation.sourceRef!)) !== head)
					throw new Error('Repair branch readback differs; preserve.')
			},
		})
		return operation
	})
}

export async function runIntegratedRepair(runtime: WorkflowPhaseRuntime, operation: OperationRecord) {
	return withGitReadController(() => runIntegratedRepairWithinReader(runtime, operation))
}

async function runIntegratedRepairWithinReader(runtime: WorkflowPhaseRuntime, operation: OperationRecord) {
	const store = runtime.store,
		binding = await readRepairFindingBinding(store, operation)
	if (!binding) throw new Error('Repair lacks exact host request.')
	const git = createRepoGit(store.identity.projectRoot),
		config = await assertOwningExecutionConfig(store)
	const history = await store.readReceiptKinds([
		'workflow-implementation-verified',
		'worktree-inputs-created',
		'repair-draft-observed',
	])
	const existingProof = history.find(
		(r) => r.kind === 'workflow-implementation-verified' && r.operationId === operation.id,
	)
	if (existingProof) return { progress: false, reasons: ['Repair verified; exact integration still required.'] }
	const candidate = (await store.list(candidateSchema)).filter((c) => c.operationId === operation.id).at(-1)
	if (!candidate) {
		if ((await store.list(executionSchema)).some((e) => e.operationId === operation.id))
			return {
				progress: false,
				reasons: ['Repair has retained incomplete execution; exact continuation required, no replacement.'],
			}
		const episode = await ensureFailureEpisode({
			store,
			changeId: operation.changeId,
			operationId: operation.id,
			revisionId: operation.revisionId,
			kind: 'rework',
			projectMaxAttempts: config.config.work.rework.maxAttempts,
			failure: { kind: 'finding', id: binding.binding.findingIds[0]! },
		})
		const preparations = history.filter(
			(r) => r.kind === 'worktree-inputs-created' && r.operationId === operation.id,
		)
		if (preparations.length > 1) throw new Error('Competing repair workspace preparations.')
		const prepared = preparations[0]
			? {
					worktreePath: String(
						(preparations[0].payload.workspaceBinding as { workspacePath: string }).workspacePath,
					),
					inputApplicationReceiptId: preparations[0].id,
				}
			: await prepareOwnedWorktree({ store, operation, copyToWorktree: config.config.turn.copyToWorktree })
		const plan = await prepareRecoveryAttempt({
			store,
			changeId: operation.changeId,
			operationId: operation.id,
			revisionId: operation.revisionId,
			kind: 'rework',
			episodeId: episode.id,
			expectedUsed: episode.used,
			planId: randomUUID(),
			attemptId: randomUUID(),
			failure: { kind: 'finding', id: binding.binding.findingIds[0]! },
		})
		const instructions = `Repair only approved Slices ${operation.sliceIds.join(', ')} for exact Findings ${JSON.stringify(binding.findings)}. Preserve original integration/PR/history. Commit normally; no Target remediation, publication or approved breakdown changes.`
		const produced = await runOwnedExecution({
			store,
			git,
			operation,
			workspacePath: prepared.worktreePath,
			inputApplicationReceiptId: prepared.inputApplicationReceiptId,
			recoveryPlanId: plan.planId,
			attempt: plan.attempt,
			destinationKey: operation.sourceRef!,
			instructions,
			contextSnapshot: { repairRequestId: binding.receipt.id },
			maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
			commitCount: runtime.commitCount,
			resolveSelection: () =>
				resolveExecutionLaunchSelection({
					owningProjectRoot: store.identity.projectRoot,
					operation: 'sliceImplement',
					instructions,
					contextSnapshot: { repairRequestId: binding.receipt.id },
					buildLaunch: runtime.buildLaunch,
				}),
		})
		return {
			progress: Boolean(produced.candidate),
			reasons: produced.candidate ? [] : ['Repair source preserved; no replacement allowance.'],
		}
	}
	const producer = (await store.list(executionSchema)).find((e) => e.metadata.candidateId === candidate!.id),
		resource = producer ? await store.read(resourceSchema, String(producer.metadata.resourceId)) : null
	if (!producer || !resource) throw new Error('Repair exact producer missing.')
	let currentCandidate = candidate,
		currentResource = resource,
		currentOperation = operation,
		attemptId = String(producer.metadata.attemptId)
	const draftPlans = history.filter((r) => r.kind === 'repair-draft-observed' && r.operationId === operation.id)
	if (
		config.config.ship.pr.slice &&
		candidate.treeSha !== (await git.readCommit(candidate.baseSha!)).tree &&
		!draftPlans.length
	) {
		const gate = await runCandidateGates({
			store,
			projectRoot: store.identity.projectRoot,
			workspace: resource.path,
			candidateId: candidate.id,
			attemptId,
			step: 'repair',
		})
		if (gate.gate.status !== 'passed' && gate.gate.status !== 'empty')
			return { progress: false, reasons: ['Repair draft Gate failed; classifier required.'] }
		const draft = await ensureWorkflowDraft(
			runtime,
			{
				store,
				projectRoot: store.identity.projectRoot,
				workspace: resource.path,
				candidateId: candidate.id,
				attemptId,
				step: 'repair',
				gateId: gate.gate.id,
			},
			operation.metadata.shippingRequestId ? String(operation.metadata.shippingRequestId) : undefined,
		)
		if (draft && 'sourcePublished' in draft)
			return { progress: true, reasons: ['Repair source published; exact draft follows.'] }
		await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'repair-draft-observed',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: { candidateId: candidate.id },
			createdAt: new Date().toISOString(),
		})
		return { progress: true, reasons: [] }
	}
	if (draftPlans.length) {
		const observed = await observeWorkflowCandidate(store, operation, candidate, 'repair-draft-publication')
		currentCandidate = observed.candidate
		currentResource = observed.resource
		currentOperation = observed.operation
		attemptId = observed.attemptId
	}
	const verified = await verifyOperationCandidate({
		...runtime,
		git,
		projectRoot: store.identity.projectRoot,
		operation: currentOperation,
		candidate: currentCandidate,
		resource: currentResource,
		attemptId,
		phase: 'repair',
	})
	if (!verified.accepted) return { progress: false, reasons: ['Repair Gate/audit remains held.'] }
	const reviews = (await store.readReceiptKinds(['assessment-admitted'])).filter(
		(r) =>
			r.kind === 'assessment-admitted' &&
			r.operationId === currentOperation.id &&
			r.payload.role === 'review' &&
			r.payload.candidateId === currentCandidate.id,
	)
	if (reviews.length > 1) throw new Error('Competing repair targeted reviews.')
	const reviewId = reviews[0]
		? String(reviews[0].payload.assessmentId)
		: (
				await runConfiguredAssessment({
					...runtime,
					git,
					projectRoot: store.identity.projectRoot,
					operation: currentOperation,
					candidate: currentCandidate,
					resource: currentResource,
					role: 'review',
				})
			).assessment.id
	await admitTargetedVerification({
		store,
		git,
		assessmentId: reviewId,
		verificationPlans: binding.binding.findingIds.map((findingId) => ({
			findingId,
			phase: 'repair',
			reuseGateId: verified.gate.gate.id,
		})),
		owningProjectRoot: store.identity.projectRoot,
		resume: reviews.length > 0,
	})
	const { attempt, episode } = await store.withSession(async () => {
		const attempt = await store.read(attemptSchema, String(producer.metadata.attemptId))
		if (!attempt || attempt.operationId !== operation.id || !attempt.reworkEpisodeId)
			throw new Error('Repair producer lacks its exact rework Attempt.')
		const episode = await store.read(failureEpisodeSchema, attempt.reworkEpisodeId)
		if (!episode || episode.operationId !== operation.id)
			throw new Error('Repair Attempt lacks its exact rework Episode.')
		return { attempt, episode }
	})
	if (episode.open) {
		if (currentOperation.id === operation.id)
			await closeFailureEpisodeWithEvidence({
				store,
				episodeId: episode.id,
				expectedUsed: episode.used,
				gateId: verified.gate.gate.id,
			})
		else {
			await assertCurrentCandidateGate({
				store,
				projectRoot: store.identity.projectRoot,
				workspace: currentResource.path,
				candidateId: currentCandidate.id,
				attemptId,
				step: 'repair',
				gateId: verified.gate.gate.id,
			})
			const bound = await readRepairFindingBinding(store, currentOperation)
			if (
				!bound ||
				bound.findings.some((f) => f.disposition !== 'verified') ||
				currentOperation.metadata.originalCandidateId !== candidate.id ||
				currentCandidate.sourceSha !== candidate.sourceSha ||
				attempt.reworkEpisodeId !== episode.id
			)
				throw new Error(
					'Repair observer cannot close original allowance without exact verified correction linkage.',
				)
			await store.withSession(async () => {
				const now = new Date().toISOString()
				await store.closeFailureEpisode(episode.id, episode.used, now, {
					id: randomUUID(),
					changeId: operation.changeId,
					operationId: operation.id,
					kind: 'integrated-repair-episode-closed',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					payload: {
						episodeId: episode.id,
						attemptId: attempt.id,
						candidateId: candidate.id,
						observerOperationId: currentOperation.id,
						observerCandidateId: currentCandidate.id,
						gateId: verified.gate.gate.id,
						findingIds: binding.binding.findingIds,
					},
					createdAt: now,
				})
			})
		}
	}
	const readiness = await readyWorkflowDraft(
		runtime,
		{
			store,
			projectRoot: store.identity.projectRoot,
			workspace: currentResource.path,
			candidateId: currentCandidate.id,
			attemptId,
			step: 'repair',
			gateId: verified.gate.gate.id,
		},
		verified.audit?.assessment.id,
		typeof operation.metadata.shippingRequestId === 'string'
			? await store.read(shippingRequestSchema, operation.metadata.shippingRequestId)
			: null,
	)
	if (readiness) return readiness
	await store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId: operation.changeId,
		operationId: currentOperation.id,
		kind: 'workflow-implementation-verified',
		sourceId: currentOperation.expectedSource,
		baseId: currentOperation.expectedBase,
		payload: {
			candidateId: currentCandidate.id,
			resourceId: currentResource.id,
			attemptId,
			gateId: verified.gate.gate.id,
			auditAssessmentId: verified.audit?.assessment.id ?? null,
			phase: 'repair',
			originalOperationId: operation.id,
		},
		createdAt: new Date().toISOString(),
	})
	return { progress: true, reasons: [] }
}
