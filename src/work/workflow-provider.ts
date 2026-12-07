import { randomUUID } from 'node:crypto'

import { v } from 'valleyed'

import {
	assessmentSchema,
	attemptSchema,
	candidateSchema,
	decisionSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
	type ShippingRequestRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { GhDeliveryOps } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { runConfiguredAssessment, verifyOperationCandidate } from './assessment-policy.ts'
import { observeCurrentAssessmentSource } from './assessment.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { assertCurrentCandidateGate, runCandidateGates } from './gates.ts'
import {
	mergeProviderIntegration,
	prepareLandedVerification,
	acceptLandedIntegration,
	displayLandedAcceptance,
	type PreparedIntegration,
} from './integration.ts'
import { createManagedDraft, managedFeedbackHolds, observeManagedPr, readyManagedPr } from './pr-flow.ts'
import { publishWorkflowSource, readyWorkflowDraft } from './workflow-draft.ts'
import { triageWorkflowFeedback } from './workflow-feedback.ts'
import {
	prepareWorkflowIntegration,
	verifyWorkflowIntegration,
	workflowIntegrationApproval,
	type WorkflowIntegrationRuntime,
} from './workflow-integration.ts'
import { readWorkflowAssessmentEvidence } from './workflow-readiness.ts'

const repoPipe = v
	.string()
	.pipe(v.custom((s) => /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(s), 'must be an exact provider owner/repository'))
export type WorkflowProviderRuntime = WorkflowIntegrationRuntime & { provider: GhDeliveryOps; providerRepo: string }

/** PR creation is a provider effect admitted only from the already gated source.
 * Recorded PRs are never replaced or reopened; original Slice PR survives repair.
 * Native approval and provider checks remain separate. */
export async function publishWorkflowProviderIntegration(
	runtime: WorkflowProviderRuntime,
	prepared: PreparedIntegration,
	shipping: ShippingRequestRecord | null,
): Promise<{ progress: boolean; reasons: string[]; integration?: ReceiptRecord }> {
	return withGitReadController(() => publishWorkflowProviderIntegrationWithinReader(runtime, prepared, shipping))
}

async function publishWorkflowProviderIntegrationWithinReader(
	runtime: WorkflowProviderRuntime,
	prepared: PreparedIntegration,
	shipping: ShippingRequestRecord | null,
): Promise<{ progress: boolean; reasons: string[]; integration?: ReceiptRecord }> {
	if (shipping) {
		const current = await runtime.store.read(shippingRequestSchema, shipping.id)
		if (
			!current ||
			current.revisionId !== prepared.operation.revisionId ||
			(current.state !== 'active' && current.state !== 'waiting')
		)
			return { progress: false, reasons: ['Shipping cancelled or suspended; no provider dispatch.'] }
	}
	const refreshed = (await runtime.store.readReceiptKinds(['workflow-feedback-integration-selected'])).filter(
		(r) =>
			r.kind === 'workflow-feedback-integration-selected' &&
			r.payload.originalIntegrationId === prepared.operation.id,
	)
	if (refreshed.length > 1) throw new Error('Competing refreshed feedback assemblies.')
	if (refreshed[0]) {
		const op = (await runtime.store.read(operationSchema, String(refreshed[0].payload.sourceOperationId)))!
		if (!op) throw new Error('Refreshed feedback source missing; no replacement.')
		const next = await prepareWorkflowIntegration(runtime, op)
		if (next.operation.id !== refreshed[0].payload.integrationOperationId)
			throw new Error('Refreshed feedback integration identity differs.')
		return publishWorkflowProviderIntegration(runtime, next, shipping)
	}
	const config = await assertOwningExecutionConfig(runtime.store)
	const repo = validateJson(repoPipe, JSON.stringify(runtime.providerRepo), 'Workflow provider repository')
	const assembly = validateJson(
		v.object({ source: v.object({ sha: v.string() }), base: v.object({ sha: v.string() }) }),
		JSON.stringify(prepared.receipt.payload.assembly),
		'Workflow assembly source',
	)
	const { source, sourceOperation, proof, resource, sourceBranch, destinationBranch, records } =
		await runtime.store.withSession(async () => {
			const source = await runtime.store.read(
					candidateSchema,
					String(prepared.receipt.payload.sourceCandidateId),
				),
				sourceOperation = source ? await runtime.store.read(operationSchema, source.operationId) : null
			if (!source || !sourceOperation || !sourceOperation.sourceRef || !prepared.operation.destinationRef)
				throw new Error('Provider integration source owner is missing.')
			const sourceProof = (await runtime.store.readReceiptKinds(['workflow-implementation-verified'])).filter(
				(r) =>
					r.kind === 'workflow-implementation-verified' &&
					r.operationId === sourceOperation.id &&
					r.payload.candidateId === source.id,
			)
			if (sourceProof.length !== 1)
				throw new Error('Provider integration source verification is missing or competing.')
			const proof = sourceProof[0]!,
				resource = await runtime.store.read(resourceSchema, String(proof.payload.resourceId))
			if (!resource) throw new Error('Provider source workspace proof missing.')
			const sourceBranch = String(
					sourceOperation.metadata.publicationSourceRef ?? sourceOperation.sourceRef,
				).slice('refs/heads/'.length),
				destinationBranch = prepared.operation.destinationRef.slice('refs/heads/'.length)
			const records = (await runtime.store.list(pullRequestSchema)).filter(
				(p) =>
					p.changeId === prepared.operation.changeId &&
					p.sourceBranch === sourceBranch &&
					p.destinationBranch === destinationBranch,
			)
			if (records.length > 1) throw new Error('Competing managed PR records; preserve unknown ownership.')
			return { source, sourceOperation, proof, resource, sourceBranch, destinationBranch, records }
		})
	let pr = records[0]
	if (!pr) {
		const git = createRepoGit(runtime.store.identity.projectRoot)
		const remote = await git.readRemoteBranch(sourceBranch)
		if (remote !== source.sourceSha) {
			if (remote !== sourceOperation.expectedSource)
				throw new Error('Slice remote source differs from admitted base; no unknown overwrite.')
			await publishWorkflowSource({
				store: runtime.store,
				operation: sourceOperation,
				candidate: source,
				gate: {
					store: runtime.store,
					projectRoot: runtime.store.identity.projectRoot,
					workspace: resource.path,
					candidateId: source.id,
					attemptId: String(proof.payload.attemptId),
					step:
						sourceOperation.metadata.integratedRepair === true
							? 'repair'
							: sourceOperation.sliceIds.length
								? 'implement'
								: 'change-assess',
					gateId: String(proof.payload.gateId),
				},
				sourceBranch,
				expectedRemote: remote,
				shippingRequestId: shipping?.id,
			})
		}
		pr = await createManagedDraft({
			store: runtime.store,
			provider: runtime.provider,
			requestId: randomUUID(),
			shippingRequestId: shipping?.id,
			implementation: {
				store: runtime.store,
				projectRoot: runtime.store.identity.projectRoot,
				workspace: resource.path,
				candidateId: source.id,
				attemptId: String(proof.payload.attemptId),
				step:
					sourceOperation.metadata.integratedRepair === true
						? 'repair'
						: sourceOperation.sliceIds.length
							? 'implement'
							: 'change-assess',
				gateId: String(proof.payload.gateId),
			},
			record: {
				id: randomUUID(),
				changeId: prepared.operation.changeId,
				sliceId: prepared.operation.sliceIds[0] ?? null,
				providerRepo: repo,
				number: '1',
				sourceBranch,
				destinationBranch,
				observedHead: assembly.source.sha,
				observedBase: assembly.base.sha,
				draft: true,
				state: 'open',
				updatedAt: new Date().toISOString(),
			},
			title: `Trowel Change ${prepared.operation.changeId}${prepared.operation.sliceIds.length ? ` Slice ${prepared.operation.sliceIds.join(', ')}` : ''}`,
			body: 'Approved Trowel operation; exact source/base and verification recorded in the owning Repo.',
		})
	}
	pr = await observeManagedPr({ store: runtime.store, provider: runtime.provider, pullRequestId: pr.id })
	let verified: Awaited<ReturnType<typeof verifyWorkflowIntegration>> | null = null
	if (pr.state !== 'merged') {
		const triage = await triageWorkflowFeedback({
			...runtime,
			shippingRequest: shipping,
			pr,
			operation: sourceOperation,
			candidate: source,
			resource,
		})
		if (triage.progress || triage.reasons.length) return triage
		const holds = await managedFeedbackHolds({
			store: runtime.store,
			provider: runtime.provider,
			pullRequestId: pr.id,
		})
		if (holds.length) return { progress: false, reasons: holds }
		const observers = (await runtime.store.readReceiptKinds(['workflow-feedback-audited'])).filter(
			(r) =>
				r.kind === 'workflow-feedback-audited' &&
				(r.payload.feedback as Array<{ id: string }> | undefined)?.length &&
				r.payload.originalCandidateId === source.id,
		)
		if (observers.length) {
			const row = observers.at(-1)!
			const { op, current, producer, owned, verifiedSource } = await runtime.store.withSession(async () => {
				const op = (await runtime.store.read(operationSchema, row.operationId!))!,
					current = (await runtime.store.read(candidateSchema, String(row.payload.candidateId)))!
				if (!op || !current) throw new Error('Current feedback observer owner missing.')
				const producer = (await runtime.store.readCandidateExecutions(current.id))[0],
					owned = producer
						? await runtime.store.read(resourceSchema, String(producer.metadata.resourceId))
						: null
				if (!owned || !producer) throw new Error('Current feedback observer producer missing.')
				const verifiedSource = (
					await runtime.store.readReceiptKinds(['workflow-implementation-verified'])
				).filter(
					(r) =>
						r.kind === 'workflow-implementation-verified' &&
						r.operationId === op.id &&
						r.payload.candidateId === current.id &&
						r.payload.feedbackOriginalOperationId === sourceOperation.id,
				)
				return { op, current, producer, owned, verifiedSource }
			})
			const phase = op.sliceIds.length ? ('implement' as const) : ('change-assess' as const)
			if (verifiedSource.length > 1)
				throw new Error('Competing feedback source verification; preserve without replacement.')
			if (!verifiedSource[0]) {
				const result = await verifyOperationCandidate({
					...runtime,
					git: createRepoGit(runtime.store.identity.projectRoot),
					projectRoot: runtime.store.identity.projectRoot,
					operation: op,
					candidate: current,
					resource: owned,
					attemptId: String(producer.metadata.attemptId),
					phase,
				})
				if (!result.accepted)
					return { progress: false, reasons: ['Current feedback source Gate/audit remains held.'] }
				await runtime.store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: op.changeId,
					operationId: op.id,
					kind: 'workflow-implementation-verified',
					sourceId: op.expectedSource,
					baseId: op.expectedBase,
					payload: {
						candidateId: current.id,
						resourceId: owned.id,
						attemptId: String(producer.metadata.attemptId),
						gateId: result.gate.gate.id,
						auditAssessmentId: result.audit?.assessment.id ?? null,
						phase,
						feedbackOriginalOperationId: sourceOperation.id,
					},
					createdAt: new Date().toISOString(),
				})
				return {
					progress: true,
					reasons: ['Current feedback source verification admitted; readiness/assembly follow.'],
				}
			}
			const sourceEvidence = await readWorkflowAssessmentEvidence(runtime.store, verifiedSource[0], phase)
			const ready = await readyWorkflowDraft(
				{ ...runtime, providerRepo: async () => runtime.providerRepo },
				{
					store: runtime.store,
					projectRoot: runtime.store.identity.projectRoot,
					workspace: owned.path,
					candidateId: current.id,
					attemptId: String(producer.metadata.attemptId),
					step: phase,
					gateId: sourceEvidence.gate.id,
				},
				verifiedSource[0].payload.auditAssessmentId
					? String(verifiedSource[0].payload.auditAssessmentId)
					: undefined,
				shipping,
			)
			if (ready) return ready
			if (pr.draft)
				return { progress: true, reasons: ['Exact feedback PR readiness recorded; assembly follows.'] }
			const next = await prepareWorkflowIntegration(runtime, op)
			await runtime.store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: op.changeId,
				operationId: prepared.operation.id,
				kind: 'workflow-feedback-integration-selected',
				sourceId: current.sourceSha,
				baseId: current.baseSha,
				payload: {
					originalIntegrationId: prepared.operation.id,
					sourceOperationId: op.id,
					integrationOperationId: next.operation.id,
					shippingRequestId: shipping?.id ?? null,
				},
				createdAt: new Date().toISOString(),
			})
			return {
				progress: true,
				reasons: ['Current feedback source verified and separately reassembled; prior assembly retained.'],
			}
		}
		const hadVerification = (await runtime.store.readReceiptKinds(['workflow-integration-verified'])).some(
			(r) =>
				r.kind === 'workflow-integration-verified' &&
				r.operationId === prepared.operation.id &&
				r.payload.candidateId === prepared.candidate.id,
		)
		verified = await verifyWorkflowIntegration(runtime, prepared)
		if (!hadVerification)
			return {
				progress: true,
				reasons: ['Exact provider assembly verification admitted; approval/publication follows.'],
			}
		const approval = await workflowIntegrationApproval(runtime, prepared, verified.gate)
		if (!approval.ready)
			return {
				progress: false,
				reasons: [
					`Operation ${prepared.operation.id} native approval checkpoint ${approval.checkpointId} pending.`,
				],
			}
		if (pr.draft) {
			const readinessContext = {
				store: runtime.store,
				projectRoot: runtime.store.identity.projectRoot,
				workspace: resource.path,
				candidateId: source.id,
				attemptId: String(proof.payload.attemptId),
				step:
					sourceOperation.metadata.integratedRepair === true
						? ('repair' as const)
						: sourceOperation.sliceIds.length
							? ('implement' as const)
							: ('change-assess' as const),
			}
			const readinessGate = await runCandidateGates(readinessContext)
			if (readinessGate.gate.status !== 'passed' && readinessGate.gate.status !== 'empty')
				return { progress: false, reasons: ['Redrafted PR current source Gate held; no readiness effect.'] }
			if (proof.payload.auditAssessmentId)
				await observeCurrentAssessmentSource({
					store: runtime.store,
					git: createRepoGit(runtime.store.identity.projectRoot),
					assessmentId: String(proof.payload.auditAssessmentId),
				})
			pr = await readyManagedPr({
				store: runtime.store,
				provider: runtime.provider,
				pullRequestId: pr.id,
				gate: { ...readinessContext, gateId: readinessGate.gate.id },
				auditAssessmentId: proof.payload.auditAssessmentId
					? String(proof.payload.auditAssessmentId)
					: undefined,
				shippingRequestId: shipping?.id,
				requestId: randomUUID(),
			})
			return { progress: true, reasons: ['Exact PR readiness recorded; separate merge follows.'] }
		}
	}
	const actual = await runtime.provider.readPr(repo, Number(pr.number))
	if (actual.state !== 'merged' && !actual.mergeCommit)
		return { progress: false, reasons: ['Provider exact current test merge is unavailable; preserve PR and wait.'] }
	const plans = (await runtime.store.readReceiptKinds(['provider-merge-planned'])).filter(
		(r) => r.kind === 'provider-merge-planned' && r.payload.pullRequestId === pr.id,
	)
	const landed = await mergeProviderIntegration({
		store: runtime.store,
		provider: runtime.provider,
		prepared,
		pullRequestId: pr.id,
		...(verified ?? {}),
		requestId: plans[0]?.id ?? randomUUID(),
		shippingRequestId: shipping?.id,
		providerTestCommit: actual.mergeCommit!,
		requireNativeApproval: config.config.ship.review[prepared.operation.sliceIds.length ? 'slice' : 'change'],
	})
	if (actual.state !== 'merged')
		return {
			progress: true,
			reasons: ['Provider integration recorded; distinct landed observation/checks follow.'],
		}
	const observations = (await runtime.store.readReceiptKinds(['workflow-landed-observed'])).filter(
		(r) => r.kind === 'workflow-landed-observed' && r.payload.integrationId === landed.receipt.id,
	)
	let post: Awaited<ReturnType<typeof prepareLandedVerification>>
	if (observations[0]) {
		const receipt = observations[0],
			operation = await runtime.store.read(operationSchema, String(receipt.payload.operationId)),
			candidate = await runtime.store.read(candidateSchema, String(receipt.payload.candidateId))
		if (!operation || !candidate) throw new Error('Landed observation incomplete; no repeated observer.')
		post = {
			operation,
			candidate,
			workspace: String(receipt.payload.workspace),
			attemptId: validateJson(
				attemptSchema.pkField.pipe,
				JSON.stringify(receipt.payload.attemptId),
				'Landed attempt',
			) as ReturnType<typeof randomUUID>,
		}
	} else {
		post = await prepareLandedVerification({
			store: runtime.store,
			integrationId: landed.receipt.id,
			operationId: randomUUID(),
		})
		await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: post.operation.changeId,
			operationId: post.operation.id,
			kind: 'workflow-landed-observed',
			sourceId: post.operation.expectedSource,
			baseId: post.operation.expectedBase,
			payload: {
				integrationId: landed.receipt.id,
				operationId: post.operation.id,
				candidateId: post.candidate.id,
				workspace: post.workspace,
				attemptId: post.attemptId,
			},
			createdAt: new Date().toISOString(),
		})
		return { progress: true, reasons: ['Exact landed observation recorded; Gate/audit admission follows.'] }
	}
	const postProofs = (await runtime.store.readReceiptKinds(['workflow-landed-verified'])).filter(
		(r) =>
			r.kind === 'workflow-landed-verified' &&
			r.payload.integrationId === landed.receipt.id &&
			r.payload.candidateId === post.candidate.id,
	)
	if (postProofs.length > 1) throw new Error('Competing landed verification proof.')
	const postContext = {
		store: runtime.store,
		projectRoot: runtime.store.identity.projectRoot,
		workspace: post.workspace,
		candidateId: post.candidate.id,
		attemptId: post.attemptId,
		step: 'post-merge' as const,
	}
	const gate = postProofs[0]
		? { gate: await assertCurrentCandidateGate({ ...postContext, gateId: String(postProofs[0].payload.gateId) }) }
		: await runCandidateGates(postContext)
	if (gate.gate.status !== 'passed' && gate.gate.status !== 'empty')
		return {
			progress: false,
			reasons: ['Exact landed code Gate failed; Target remediation requires human authorization.'],
		}
	const auditResource = (await runtime.store.readOperationRecords(resourceSchema, post.operation.id)).find(
		(r) => r.operationId === post.operation.id && r.kind === 'worktree' && r.state === 'released',
	)
	const auditId = postProofs[0]?.payload.auditAssessmentId
	if (auditId)
		await observeCurrentAssessmentSource({
			store: runtime.store,
			git: createRepoGit(runtime.store.identity.projectRoot),
			assessmentId: String(auditId),
		})
	const audit = auditId
		? { assessment: (await runtime.store.read(assessmentSchema, String(auditId)))! }
		: config.config.work.audit[prepared.operation.sliceIds.length ? 'slice' : 'change'] && auditResource
			? await runConfiguredAssessment({
					store: runtime.store,
					git: createRepoGit(runtime.store.identity.projectRoot),
					projectRoot: runtime.store.identity.projectRoot,
					operation: post.operation,
					candidate: post.candidate,
					resource: auditResource,
					runRole: runtime.runRole,
					role: 'audit',
				})
			: null
	if (!postProofs[0])
		await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: post.operation.changeId,
			operationId: post.operation.id,
			kind: 'workflow-landed-verified',
			sourceId: post.operation.expectedSource,
			baseId: post.operation.expectedBase,
			payload: {
				integrationId: landed.receipt.id,
				candidateId: post.candidate.id,
				gateId: gate.gate.id,
				auditAssessmentId: audit?.assessment.id ?? null,
			},
			createdAt: new Date().toISOString(),
		})
	let checkpointId: string | undefined, decisionId: string | undefined
	if (landed.acceptanceHeld) {
		const checkpoints = (await runtime.store.readReceiptKinds(['landed-acceptance-checkpoint'])).filter(
			(r) =>
				r.kind === 'landed-acceptance-checkpoint' &&
				r.payload.integrationId === landed.receipt.id &&
				r.payload.gateId === gate.gate.id,
		)
		const checkpoint =
			checkpoints.at(-1) ??
			(await displayLandedAcceptance({
				store: runtime.store,
				integrationId: landed.receipt.id,
				gateId: gate.gate.id,
			}))
		const decisions = (await runtime.store.readHistory(decisionSchema)).filter(
			(d) => d.checkpointId === checkpoint.id,
		)
		if (decisions.length !== 1 || decisions[0]!.disposition !== 'approved')
			return {
				progress: false,
				reasons: [
					`Owned landing ${landed.landed} requires exact landed-acceptance checkpoint ${checkpoint.id}.`,
				],
			}
		checkpointId = checkpoint.id
		decisionId = decisions[0]!.id
	}
	const accepted = await acceptLandedIntegration({
		store: runtime.store,
		provider: runtime.provider,
		integrationId: landed.receipt.id,
		checkpointId,
		decisionId,
		gate: {
			store: runtime.store,
			projectRoot: runtime.store.identity.projectRoot,
			workspace: post.workspace,
			candidateId: post.candidate.id,
			attemptId: post.attemptId,
			step: 'post-merge',
			gateId: gate.gate.id,
		},
		auditAssessmentId: audit?.assessment.id,
	})
	if (prepared.operation.sliceIds.length) {
		const prior = (await runtime.store.readReceiptKinds(['workflow-slices-accepted'])).filter(
			(r) => r.kind === 'workflow-slices-accepted' && r.operationId === prepared.operation.id,
		)
		if (!prior.length)
			await runtime.store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: prepared.operation.changeId,
				operationId: prepared.operation.id,
				kind: 'workflow-slices-accepted',
				sourceId: prepared.operation.expectedSource,
				baseId: prepared.operation.expectedBase,
				payload: {
					revisionId: prepared.operation.revisionId,
					sliceIds: prepared.operation.sliceIds,
					candidateId: prepared.candidate.id,
					integrationId: landed.receipt.id,
					providerAcceptanceId: accepted.id,
					postCandidateId: post.candidate.id,
					landed: landed.landed,
					nativeApproval: landed.external
						? 'bypassed'
						: config.config.ship.review.slice
							? 'human-backed'
							: 'not-required',
				},
				createdAt: new Date().toISOString(),
			})
	}
	return { progress: true, reasons: [], integration: accepted }
}
