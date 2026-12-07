import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import {
	assessmentSchema,
	changeSchema,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	type AssessmentRecord,
	type CandidateRecord,
	type OperationRecord,
	type PullRequestRecord,
	type ResourceRecord,
	type ShippingRequestRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GhDeliveryOps } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { runConfiguredAssessment, type ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { observeCurrentAssessmentSource, validatePersistedAssessmentContext } from './assessment.ts'
import { admitTargetedVerification, listCurrentFindings, persistAssessmentReportFindings } from './findings.ts'
import { bindManagedFeedbackFinding, collectManagedFeedback, disposeManagedFeedback } from './pr-flow.ts'
import { requestIntegratedRepair } from './repairs.ts'
import { observeWorkflowCandidate } from './workflow-observer.ts'

/** Exact immutable feedback-version batch. Broad-audit disablement cannot skip
 * independent triage; existing Findings, original reports and replies remain. */
export async function triageWorkflowFeedback(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	runRole: ConfiguredAssessmentRunner
	pr: PullRequestRecord
	operation: OperationRecord
	candidate: CandidateRecord
	resource: ResourceRecord
	shippingRequest?: ShippingRequestRecord | null
}) {
	const change = await args.store.read(changeSchema, args.pr.changeId)
	if (!change || change.closedAt !== null)
		return { progress: false, reasons: ['Terminal Change has no feedback collection.'] }
	const feedback = await collectManagedFeedback({
		store: args.store,
		provider: args.provider,
		pullRequestId: args.pr.id,
	})
	const history = await args.store.readReceiptKinds([
		'pr-feedback-disposed',
		'workflow-observation-planned',
		'workflow-feedback-audited',
		'assessment-admitted',
	])
	const fresh = feedback.filter(
		(f) =>
			!history.some(
				(r) =>
					r.kind === 'pr-feedback-disposed' &&
					r.payload.feedbackId === f.id &&
					r.payload.version === f.version,
			),
	)
	if (!fresh.length) return { progress: false, reasons: [] }
	const original = args.operation,
		originalCandidate = args.candidate
	const reason = `feedback:${JSON.stringify(fresh.map(({ id, version }) => ({ id, version })).sort((a, b) => a.id.localeCompare(b.id)))}`
	const plans = history.filter(
		(r) =>
			r.kind === 'workflow-observation-planned' &&
			r.payload.originalCandidateId === originalCandidate.id &&
			r.payload.reason === reason,
	)
	const observed = await observeWorkflowCandidate(args.store, original, originalCandidate, reason)
	if (!plans.length)
		return {
			progress: true,
			reasons: ['Exact current feedback source observer admitted; independent triage follows.'],
		}
	args = { ...args, operation: observed.operation, candidate: observed.candidate, resource: observed.resource }
	const selected = fresh.map(({ id, version }) => ({ id, version })).sort((a, b) => a.id.localeCompare(b.id))
	const common = {
		...args,
		projectRoot: args.store.identity.projectRoot,
		git: createRepoGit(args.store.identity.projectRoot),
		context: { kind: 'feedback' as const, feedback: selected },
	}
	const audits = history.filter(
		(r) =>
			r.kind === 'workflow-feedback-audited' &&
			r.operationId === args.operation.id &&
			r.payload.candidateId === args.candidate.id &&
			isDeepStrictEqual(r.payload.feedback, selected),
	)
	if (audits.length > 1) throw new Error('Competing exact feedback audit batches; preserve without retry.')
	const admissions = history.filter(
		(r) =>
			r.kind === 'assessment-admitted' &&
			r.operationId === args.operation.id &&
			r.payload.candidateId === args.candidate.id &&
			r.payload.role === 'audit',
	)
	const matching: AssessmentRecord[] = []
	for (const row of admissions) {
		const assessment = await args.store.read(assessmentSchema, String(row.payload.assessmentId))
		if (!assessment) throw new Error('Retained Audit admission has no Assessment; preserve without replacement.')
		const { context } = validatePersistedAssessmentContext(row.payload, assessment)
		if (
			context.scope.kind === 'feedback-audit' &&
			isDeepStrictEqual(
				context.scope.feedback.map(({ id, version }) => ({ id, version })),
				selected,
			)
		)
			matching.push(assessment)
	}
	if (matching.length > 1) throw new Error('Competing exact feedback Audit admissions.')
	const audit = audits[0]
		? await args.store.read(assessmentSchema, String(audits[0].payload.assessmentId))
		: (matching[0] ??
			(
				await runConfiguredAssessment({
					...common,
					context: { kind: 'feedback-audit', feedback: selected },
					role: 'audit',
				})
			).assessment)

	if (!audit) throw new Error('Recorded feedback Audit is missing; no replacement.')
	await observeCurrentAssessmentSource({ store: args.store, git: common.git, assessmentId: audit.id })
	if (!audits.length) {
		// Session makes the original Findings and batch receipt one replay boundary.
		await args.store.withSession(async () => {
			const recorded = (
				await listCurrentFindings({
					store: args.store,
					changeId: args.operation.changeId,
					operationId: args.operation.id,
				})
			).filter((f) => f.finding.version.startsWith(`${audit.id}:`))
			const findings = recorded.length
				? recorded
				: await persistAssessmentReportFindings({ store: args.store, assessmentId: audit.id })
			await args.store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				kind: 'workflow-feedback-audited',
				sourceId: args.candidate.sourceSha,
				baseId: args.candidate.baseSha,
				payload: {
					candidateId: args.candidate.id,
					assessmentId: audit.id,
					originalOperationId: original.id,
					originalCandidateId: originalCandidate.id,
					feedback: selected,
					findingIds: findings.map((f) => f.finding.id),
				},
				createdAt: new Date().toISOString(),
			})
		})
		return { progress: true, reasons: ['Exact feedback audited; independent version-bound Review follows.'] }
	}
	const findings = (
		await listCurrentFindings({
			store: args.store,
			changeId: args.operation.changeId,
			operationId: args.operation.id,
		})
	).filter((f) => (audits[0]!.payload.findingIds as string[]).includes(f.finding.id))
	const reviews: import('../storages/models.ts').ReceiptRecord[] = []
	for (const row of (await args.store.readReceiptKinds(['assessment-admitted'])).filter(
		(r) =>
			r.kind === 'assessment-admitted' &&
			r.operationId === args.operation.id &&
			r.payload.candidateId === args.candidate.id &&
			r.payload.role === 'review',
	)) {
		const assessment = await args.store.read(assessmentSchema, String(row.payload.assessmentId))
		if (!assessment) throw new Error('Retained Review admission has no Assessment; preserve without replacement.')
		const { context } = validatePersistedAssessmentContext(row.payload, assessment)
		if (
			context.scope.kind === 'feedback' &&
			isDeepStrictEqual(
				context.scope.feedback.map(({ id, version }) => ({ id, version })),
				selected,
			)
		)
			reviews.push(row)
	}
	if (reviews.length > 1) throw new Error('Competing exact feedback Reviews.')
	const reviewId = reviews[0]
		? String(reviews[0].payload.assessmentId)
		: (await runConfiguredAssessment({ ...common, role: 'review' })).assessment.id
	const current = await observeCurrentAssessmentSource({ store: args.store, git: common.git, assessmentId: reviewId })
	const report = current.assessment.report as import('./verdict.ts').ReviewReport
	const feedbackDispositions = report.feedbackDispositions ?? []
	if (
		feedbackDispositions.length !== fresh.length ||
		fresh.some(
			(f) => feedbackDispositions.filter((d) => d.feedbackId === f.id && d.version === f.version).length !== 1,
		) ||
		feedbackDispositions.some((d) => !fresh.some((f) => f.id === d.feedbackId && f.version === d.version))
	)
		return {
			progress: false,
			reasons: ['Independent Review has not explicitly disposed every exact feedback ID/version.'],
		}
	if (feedbackDispositions.some((d) => d.disposition === 'unresolved'))
		return { progress: false, reasons: ['Independent Review retains unresolved feedback; no acknowledgement.'] }
	if (
		findings.some((f) => !report.dispositions.some((d) => d.findingId === f.finding.id)) ||
		feedbackDispositions.some(
			(d) =>
				d.findingIds.some((id) => !findings.some((f) => f.finding.id === id)) ||
				(d.disposition === 'blocking' && d.findingIds.length === 0),
		) ||
		findings.some(
			(f) =>
				!feedbackDispositions.some((d) => d.disposition === 'blocking' && d.findingIds.includes(f.finding.id)),
		)
	)
		return { progress: false, reasons: ['Independent Review lacks exact feedback/Finding disposition coverage.'] }

	await args.store.withSession(async () => {
		for (const disposition of feedbackDispositions)
			for (const findingId of disposition.findingIds)
				await bindManagedFeedbackFinding({
					store: args.store,
					feedbackId: disposition.feedbackId,
					version: disposition.version,
					findingId,
					assessmentId: reviewId,
				})
	})
	if (report.targetedVerification.length)
		await admitTargetedVerification({
			store: args.store,
			git: common.git,
			assessmentId: reviewId,
			verificationPlans: report.targetedVerification.map((f) => ({ findingId: f.findingId, phase: 'repair' })),
			owningProjectRoot: args.store.identity.projectRoot,
			resume: reviews.length > 0,
		})
	await args.store.withSession(async () => {
		if (args.shippingRequest) {
			const shipping = await args.store.read(shippingRequestSchema, args.shippingRequest.id),
				owner = await args.store.read(operationSchema, args.operation.id)
			if (
				!shipping ||
				shipping.changeId !== args.operation.changeId ||
				shipping.revisionId !== args.operation.revisionId ||
				(shipping.state !== 'active' && shipping.state !== 'waiting') ||
				!owner ||
				owner.desiredControl !== 'running'
			)
				throw new Error('Feedback correction shipping owner cancelled or changed; no correction admission.')
		}
		for (const disposition of feedbackDispositions)
			await disposeManagedFeedback({
				store: args.store,
				feedbackId: disposition.feedbackId,
				version: disposition.version,
				disposition: disposition.disposition as 'blocking' | 'acknowledged',
				...(disposition.findingIds[0] ? { findingId: disposition.findingIds[0] } : {}),
				requestId: randomUUID(),
			})
		if (findings.some((f) => f.finding.disposition === 'unresolved')) {
			if (args.pr.sliceId === null) {
				const view = (await args.store.readChangeView(args.operation.changeId))!
				await requestIntegratedRepair(
					{ store: args.store },
					{
						changeId: args.operation.changeId,
						sliceIds: view.slices.map((s) => s.id),
						findingIds: findings
							.filter((f) => f.finding.disposition === 'unresolved')
							.map((f) => f.finding.id),
						shippingRequest: args.shippingRequest,
					},
				)
			} else {
				const op = (await args.store.read(operationSchema, args.operation.id))!
				if (
					args.shippingRequest &&
					op.metadata.shippingRequestId &&
					op.metadata.shippingRequestId !== args.shippingRequest.id
				)
					throw new Error(
						'Feedback correction competes with another shipping owner; preserve without rebinding.',
					)
				const correction = {
					id: randomUUID(),
					changeId: op.changeId,
					operationId: op.id,
					kind: 'workflow-feedback-correction-requested',
					sourceId: args.candidate.sourceSha,
					baseId: args.candidate.baseSha,
					payload: {
						candidateId: args.candidate.id,
						pullRequestId: args.pr.id,
						originalOperationId: original.id,
						findingIds: findings.map((f) => f.finding.id),
						shippingRequestId: args.shippingRequest?.id ?? null,
					},
					createdAt: new Date().toISOString(),
				}
				if (args.shippingRequest)
					await args.store.appendReceiptAndTransition(operationSchema, op.id, op, correction, (owner) => ({
						...owner,
						metadata: { ...owner.metadata, shippingRequestId: args.shippingRequest!.id },
						updatedAt: correction.createdAt,
					}))
				else await args.store.insertImmutable(receiptSchema, correction)
			}
		}
	})
	return {
		progress: true,
		reasons: findings.length
			? ['Version-bound feedback Findings retained for bounded implementation correction.']
			: [],
	}
}
