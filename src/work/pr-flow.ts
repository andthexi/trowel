import { createHash, randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	assessmentSchema,
	candidateSchema,
	changeSchema,
	feedbackSchema,
	findingSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	replySchema,
	revisionSchema,
	shippingRequestSchema,
	sliceSchema,
	type FeedbackRecord,
	type PullRequestRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { Slice } from '../storages/types.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { DeliveryFeedback, DeliveryPr, GhDeliveryOps, GhOps } from '../utils/gh-ops.ts'
import { createRepoGit, type GitOps } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { observeCurrentAssessmentSource, validatePersistedAssessmentContext } from './assessment.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { listCurrentFindings, readOriginalFindingEvidence } from './findings.ts'
import { assertCurrentCandidateGate, type GateRunRequest } from './gates.ts'
import { withPublicationFence } from './publication-fence.ts'
import { createRevisionSnapshot } from './revisions.ts'
import type { ClassifiedSlice, SlicePrState } from './slice-types.ts'
import type { FeedbackEntry } from './verdict.ts'

const digest = (value: unknown): string => createHash('sha256').update(JSON.stringify(value)).digest('hex')
function feedbackIdentity(repo: string, number: string, item: Pick<DeliveryFeedback, 'kind' | 'externalId'>) {
	return `${repo}:${number}:${item.kind}:${item.externalId}`
}
function prReceipt(
	pr: PullRequestRecord,
	kind: string,
	payload: Record<string, unknown>,
	id: string = randomUUID(),
): ReceiptRecord {
	return {
		id,
		changeId: pr.changeId,
		operationId: null,
		kind,
		sourceId: pr.observedHead,
		baseId: pr.observedBase,
		payload,
		createdAt: new Date().toISOString(),
	}
}
function assertPrTarget(record: PullRequestRecord, actual: DeliveryPr) {
	if (
		actual.repo !== record.providerRepo ||
		String(actual.number) !== record.number ||
		actual.sourceBranch !== record.sourceBranch ||
		actual.destinationBranch !== record.destinationBranch ||
		actual.destinationRepo !== record.providerRepo
	)
		throw new Error('Managed PR exact repo/number/source/destination differs.')
}

/** Draft creation occurs after implementation verification and before audit.
 * Unknown creation has durable intent, never a blind replacement/reopen. */
export async function createManagedDraft(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	record: PullRequestRecord
	implementation: GateRunRequest & { gateId: string }
	title: string
	body: string
	requestId: string
	shippingRequestId?: string
}) {
	return withGitReadController(() => createManagedDraftWithinReader(args))
}

async function createManagedDraftWithinReader(args: Parameters<typeof createManagedDraft>[0]) {
	const record = args.record
	const gate = await assertCurrentCandidateGate(args.implementation)
	if (args.implementation.store !== args.store) throw new Error('Draft store differs from Gate owner.')
	const candidate = await args.store.read(candidateSchema, gate.candidateId)
	if (
		!candidate ||
		gate.changeId !== record.changeId ||
		candidate.sourceSha !== record.observedHead ||
		gate.baseSha !== record.observedBase ||
		(args.implementation.step !== 'implement' &&
			args.implementation.step !== 'repair' &&
			!(record.sliceId === null && args.implementation.step === 'change-assess'))
	)
		throw new Error('Draft needs exact implementation/repair Gate source/base.')
	if (record.sliceId === null) {
		const ship = args.shippingRequestId
			? await args.store.read(shippingRequestSchema, args.shippingRequestId)
			: null
		const change = await args.store.read(changeSchema, record.changeId)
		const revision = change?.activeRevisionId
			? await args.store.read(revisionSchema, change.activeRevisionId)
			: null
		const slices = (await args.store.list(sliceSchema)).filter((s) => s.changeId === record.changeId)
		if (
			!ship ||
			!change ||
			change.closedAt !== null ||
			!revision ||
			ship.changeId !== record.changeId ||
			(ship.state !== 'active' && ship.state !== 'waiting') ||
			ship.revisionId !== change.activeRevisionId ||
			candidate.revisionId !== change.activeRevisionId ||
			!isDeepStrictEqual(ship.scope, createRevisionSnapshot(change, slices, revision))
		)
			throw new Error('Change PR creation requires exact current approved scope and active Ship intent.')
	}
	const existing = (await args.store.list(pullRequestSchema)).filter(
		(p) =>
			p.changeId === record.changeId &&
			p.sourceBranch === record.sourceBranch &&
			p.destinationBranch === record.destinationBranch,
	)
	if (existing.length) throw new Error('Managed PR already recorded; observe it, never create replacement or reopen.')
	const pending = (await args.store.readReceiptKinds(['pr-create-planned'])).filter(
		(r) =>
			r.kind === 'pr-create-planned' &&
			r.changeId === record.changeId &&
			(r.payload.record as Record<string, unknown> | undefined)?.sourceBranch === record.sourceBranch,
	)
	if (pending.some((r) => r.id !== args.requestId))
		throw new Error('Another draft creation intent is unresolved; no replacement request.')
	if (await args.store.read(receiptSchema, args.requestId))
		throw new Error('Draft creation outcome is retained; reconcile the exact intent, do not repeat creation.')
	const operation = (await args.store.read(operationSchema, candidate.operationId))!
	const plan = await args.store.insertImmutable(receiptSchema, {
		...prReceipt(
			record,
			'pr-create-planned',
			{ record, title: args.title, body: args.body, shippingRequestId: args.shippingRequestId ?? null },
			args.requestId,
		),
		operationId: operation.id,
	})
	return withPublicationFence({
		store: args.store,
		operation,
		plan,
		planId: args.requestId,
		shippingRequestId: args.shippingRequestId,
		verify: () => assertCurrentCandidateGate(args.implementation),
		effect: async () => {
			const actual = await args.provider.createDraftPr(record.providerRepo, {
				title: args.title,
				body: args.body,
				sourceBranch: record.sourceBranch,
				destinationBranch: record.destinationBranch,
			})
			const next = {
				...record,
				number: String(actual.number),
				state: actual.state,
				draft: actual.draft,
				observedHead: actual.head,
				observedBase: actual.base,
				updatedAt: actual.updatedAt,
			}
			assertPrTarget(next, actual)
			if (
				!actual.draft ||
				actual.state !== 'open' ||
				actual.head !== record.observedHead ||
				actual.base !== record.observedBase
			)
				throw new Error('Draft creation exact readback differs; preserve unknown intent.')
			await args.store.withSession(async () => {
				await args.store.insertProjection(pullRequestSchema, next)
				await args.store.insertImmutable(
					receiptSchema,
					prReceipt(next, 'pr-created', { requestId: args.requestId, pullRequestId: next.id, actual }),
				)
			})
			return { outcome: 'completed' as const, value: next }
		},
	})
}

export async function observeManagedPr(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	pullRequestId: string
}): Promise<PullRequestRecord> {
	const previous = await args.store.read(pullRequestSchema, args.pullRequestId)
	if (!previous) throw new Error('Managed PR is missing.')
	const actual = await args.provider.readPr(previous.providerRepo, Number(previous.number))
	assertPrTarget(previous, actual)
	if (actual.state === 'closed')
		throw new Error('Managed PR is closed unmerged; hold for user without replacement/reopen.')
	if (
		actual.state === 'open' &&
		!actual.draft &&
		(previous.observedHead !== actual.head || previous.observedBase !== actual.base)
	) {
		const pending = (await args.store.readReceiptKinds(['pr-redraft-planned'])).filter(
			(r) =>
				r.kind === 'pr-redraft-planned' &&
				r.payload.pullRequestId === previous.id &&
				r.payload.expectedHead === actual.head,
		)
		if (pending.length) throw new Error('Prior redraft outcome unresolved; preserve without repeat.')
		await args.store.insertImmutable(
			receiptSchema,
			prReceipt(previous, 'pr-redraft-planned', { pullRequestId: previous.id, expectedHead: actual.head }),
		)
		const redrafted = await args.provider.setPrDraft(previous.providerRepo, Number(previous.number), true)
		assertPrTarget(previous, redrafted)
		if (!redrafted.draft || redrafted.head !== actual.head)
			throw new Error('Changed candidate redraft is unknown; hold.')
		actual.draft = true
	}
	const next = {
		...previous,
		state: actual.state,
		draft: actual.draft,
		observedHead: actual.head,
		observedBase: actual.base,
		updatedAt: actual.updatedAt,
	}
	return args.store.appendReceiptAndTransition(
		pullRequestSchema,
		previous.id,
		previous,
		prReceipt(previous, 'pr-observed', { pullRequestId: previous.id, actual }),
		() => next,
	)
}

export async function readyManagedPr(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	pullRequestId: string
	gate: GateRunRequest & { gateId: string }
	auditAssessmentId?: string
	requestId: string
	shippingRequestId?: string
}) {
	return withGitReadController(() => readyManagedPrWithinReader(args))
}

async function readyManagedPrWithinReader(args: Parameters<typeof readyManagedPr>[0]) {
	const pr = await args.store.read(pullRequestSchema, args.pullRequestId)
	if (!pr || pr.state !== 'open') throw new Error('Only an exact open managed PR can become ready.')
	const gate = await assertCurrentCandidateGate(args.gate),
		config = await assertOwningExecutionConfig(args.store)
	if (args.gate.store !== args.store || pr.changeId !== gate.changeId) throw new Error('PR/Gate owner differs.')
	const scope = pr.sliceId === null ? 'change' : 'slice'
	if (config.config.work.audit[scope]) {
		if (!args.auditAssessmentId)
			throw new Error('Enabled audit requires current independent assessment before PR readiness.')
		const audit = await observeCurrentAssessmentSource({
			store: args.store,
			assessmentId: args.auditAssessmentId,
			git: createRepoGit(args.store.identity.projectRoot),
		})
		if (
			audit.assessment.role !== 'audit' ||
			audit.assessment.candidateId !== gate.candidateId ||
			audit.assessment.report.result !== 'pass'
		)
			throw new Error('PR audit is not the exact passing current Candidate.')
	}
	const feedback = await args.provider.readFeedback(pr.providerRepo, Number(pr.number))
	if (
		(await managedFeedbackHolds(args)).length ||
		(await listCurrentFindings({ store: args.store, changeId: pr.changeId })).some(
			(f) => f.finding.disposition === 'unresolved',
		)
	)
		throw new Error('Feedback/Findings hold PR readiness.')
	const actual = await args.provider.readPr(pr.providerRepo, Number(pr.number))
	assertPrTarget(pr, actual)
	const candidate = await args.store.read(candidateSchema, gate.candidateId)
	if (
		!candidate ||
		actual.head !== candidate.sourceSha ||
		actual.base !== candidate.baseSha ||
		actual.base !== gate.baseSha ||
		actual.state !== 'open'
	)
		throw new Error('PR current candidate/base differs or is terminal; stale base Gate cannot make PR ready.')
	if (await args.store.read(receiptSchema, args.requestId))
		throw new Error('Ready request retained; reconcile instead of repeating.')
	const operation = (await args.store.read(operationSchema, candidate.operationId))!
	const plan = await args.store.insertImmutable(receiptSchema, {
		...prReceipt(
			pr,
			'pr-ready-planned',
			{
				pullRequestId: pr.id,
				gateId: gate.id,
				candidateId: candidate.id,
				head: actual.head,
				base: actual.base,
				feedback,
				shippingRequestId: args.shippingRequestId ?? null,
			},
			args.requestId,
		),
		operationId: operation.id,
	})
	return withPublicationFence({
		store: args.store,
		operation,
		plan,
		planId: args.requestId,
		shippingRequestId: args.shippingRequestId,
		verify: () => assertCurrentCandidateGate(args.gate),
		effect: async () => {
			const holds = await managedFeedbackHolds(args),
				findings = await listCurrentFindings({ store: args.store, changeId: pr.changeId })
			const [finalPr, finalFeedback] = await Promise.all([
				args.provider.readPr(pr.providerRepo, Number(pr.number)),
				args.provider.readFeedback(pr.providerRepo, Number(pr.number)),
			])
			if (
				holds.length ||
				findings.some((f) => f.finding.disposition === 'unresolved') ||
				!isDeepStrictEqual(finalPr, actual) ||
				!isDeepStrictEqual(finalFeedback, feedback)
			)
				return {
					outcome: 'refused' as const,
					reason: 'PR readiness changed immediately before draft-status publication',
					evidence: {
						providerRepo: pr.providerRepo,
						number: pr.number,
						holds,
						expected: { pr: actual, feedback },
						actual: { pr: finalPr, feedback: finalFeedback },
					},
				}
			const ready = await args.provider.setPrDraft(pr.providerRepo, Number(pr.number), false)
			assertPrTarget(pr, ready)
			if (ready.draft || ready.state !== 'open' || ready.head !== actual.head || ready.base !== actual.base)
				throw new Error('PR readiness readback differs; preserve unknown action.')
			const next = await args.store.appendReceiptAndTransition(
				pullRequestSchema,
				pr.id,
				pr,
				prReceipt(pr, 'pr-ready', { requestId: args.requestId, actual: ready }),
				() => ({
					...pr,
					draft: false,
					observedHead: ready.head,
					observedBase: ready.base,
					updatedAt: ready.updatedAt,
				}),
			)
			return { outcome: 'completed' as const, value: next }
		},
	})
}

/** Feedback rows are immutable versions. Processed receipts bind the version,
 * not a push timestamp. Exact own reply IDs alone are excluded. */
export async function collectManagedFeedback(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	pullRequestId: string
	landedAcceptance?: boolean
}): Promise<FeedbackRecord[]> {
	const pr = await args.store.read(pullRequestSchema, args.pullRequestId)
	if (!pr || (pr.state !== 'open' && !(args.landedAcceptance && pr.state === 'merged')))
		throw new Error('Feedback collection requires recorded open PR; terminal PRs are not polled.')
	const items = await args.provider.readFeedback(pr.providerRepo, Number(pr.number))
	const { replies, receipts } = await args.store.withSession(async () => ({
		replies: await args.store.readHistory(replySchema),
		receipts: await args.store.readReceiptKinds(['pr-reply-posted']),
	}))
	const own = new Set(
		replies
			.filter(
				(r) =>
					r.providerRepo === pr.providerRepo &&
					r.pullRequest === pr.number &&
					receipts.some(
						(p) =>
							p.kind === 'pr-reply-posted' &&
							p.payload.replyId === r.id &&
							p.payload.externalId === r.externalId,
					),
			)
			.map((r) => r.externalId),
	)
	return args.store.withSession(async () => {
		const existing = await args.store.readHistory(feedbackSchema),
			selected: FeedbackRecord[] = []
		const seen = new Set<string>()
		for (const item of items) {
			if (item.kind === 'thread' && own.has(item.externalId)) continue
			const identity = feedbackIdentity(pr.providerRepo, pr.number, item),
				version = `${item.updatedAt ?? 'unknown'}:${digest(item)}`
			if (seen.has(identity)) throw new Error('Provider returned duplicate competing feedback identity.')
			seen.add(identity)
			const prior = existing.filter(
				(f) =>
					feedbackIdentity(f.providerRepo, f.pullRequest, {
						kind: f.kind as DeliveryFeedback['kind'],
						externalId: f.externalId,
					}) === identity && f.version === version,
			)
			if (prior.length > 1) throw new Error('Feedback version has competing rows.')
			if (prior.length === 1) {
				selected.push(prior[0]!)
				continue
			}
			const row: FeedbackRecord = {
				id: randomUUID(),
				changeId: pr.changeId,
				providerRepo: pr.providerRepo,
				pullRequest: pr.number,
				kind: item.kind,
				externalId: item.externalId,
				version,
				state: item.state,
				content: item.content,
				updatedAt: item.updatedAt,
				processedAt: null,
			}
			await args.store.insertImmutable(feedbackSchema, row)
			await args.store.insertImmutable(
				receiptSchema,
				prReceipt(pr, 'pr-feedback-observed', { feedbackId: row.id, identity, version, item }),
			)
			selected.push(row)
		}
		return selected
	})
}

async function assertFeedbackFinding(store: WorkflowStore, feedback: FeedbackRecord, findingId: string) {
	return store.withSession(() => assertFeedbackFindingInSession(store, feedback, findingId))
}

async function assertFeedbackFindingInSession(store: WorkflowStore, feedback: FeedbackRecord, findingId: string) {
	const finding = await store.read(findingSchema, findingId)
	if (!finding || finding.changeId !== feedback.changeId)
		throw new Error('Blocking feedback needs an admitted independent Finding.')
	const original = await readOriginalFindingEvidence({
		store,
		changeId: finding.changeId,
		operationId: finding.operationId,
		findingId,
	})
	const bindings = (await store.readReceiptKinds(['pr-feedback-finding-bound'])).filter(
		(r) =>
			r.kind === 'pr-feedback-finding-bound' &&
			r.payload.feedbackId === feedback.id &&
			r.payload.version === feedback.version &&
			r.payload.findingId === finding.id,
	)
	if (bindings.length !== 1 || bindings[0]!.payload.originalFindingReceiptId !== original.originalReceipt.id)
		throw new Error('Unrelated Finding cannot dispose feedback: exact feedback ID/version review binding required.')
	const assessmentId = validateJson(
		v.object({ assessmentId: assessmentSchema.pkField.pipe }),
		JSON.stringify(bindings[0]!.payload),
		'Finding feedback review identity',
	).assessmentId
	const audit = await store.read(assessmentSchema, assessmentId)
	const admissions = (await store.readReceiptKinds(['assessment-admitted'])).filter(
		(r) => r.kind === 'assessment-admitted' && r.payload.assessmentId === assessmentId,
	)
	if (!audit || audit.role !== 'review' || admissions.length !== 1)
		throw new Error('Feedback Finding lacks exact admitted review.')
	const context = validatePersistedAssessmentContext(admissions[0]!.payload, audit).context
	if (
		context.scope.kind !== 'feedback' ||
		!context.scope.feedback.some(
			(f) =>
				f.id === feedback.id &&
				f.version === feedback.version &&
				f.providerRepo === feedback.providerRepo &&
				f.pullRequest === feedback.pullRequest &&
				f.externalId === feedback.externalId,
		)
	)
		throw new Error('Unrelated Finding cannot dispose feedback: exact feedback ID/version review context required.')
	const dispositions = validateJson(
		v.object({ dispositions: v.array(v.object({ findingId: v.string(), disposition: v.string() })) }),
		JSON.stringify(audit.report),
		'Feedback review dispositions',
	).dispositions
	if (
		!dispositions.some((d) => d.findingId === findingId) ||
		!context.findings?.some((f) => f.id === findingId && f.originalReceiptId === original.originalReceipt.id)
	)
		throw new Error('Review does not bind exact original Finding.')
	return finding
}

/** Independent review relates a precise feedback version to original Audit
 * evidence. Existing same-Change Findings cannot be substituted by a caller. */
export async function bindManagedFeedbackFinding(args: {
	store: WorkflowStore
	feedbackId: string
	version: string
	findingId: string
	assessmentId: string
}) {
	const current = await observeCurrentAssessmentSource({
		store: args.store,
		assessmentId: args.assessmentId,
		git: createRepoGit(args.store.identity.projectRoot),
	})
	const feedback = await args.store.read(feedbackSchema, args.feedbackId)
	const original = await readOriginalFindingEvidence({
		store: args.store,
		changeId: current.assessment.changeId,
		operationId: current.assessment.operationId,
		findingId: args.findingId,
	})
	if (
		!feedback ||
		feedback.version !== args.version ||
		current.assessment.role !== 'review' ||
		current.context.scope.kind !== 'feedback' ||
		!current.context.scope.feedback.some((f) => f.id === feedback.id && f.version === feedback.version) ||
		!current.context.findings?.some(
			(f) => f.id === args.findingId && f.originalReceiptId === original.originalReceipt.id,
		) ||
		!validateJson(
			v.object({ dispositions: v.array(v.object({ findingId: v.string() })) }),
			JSON.stringify(current.assessment.report),
			'Feedback Finding review',
		).dispositions.some((d) => d.findingId === args.findingId)
	)
		throw new Error('Independent review does not bind exact feedback/Finding version.')
	const prior = (await args.store.readReceiptKinds(['pr-feedback-finding-bound'])).filter(
		(r) =>
			r.kind === 'pr-feedback-finding-bound' &&
			r.payload.feedbackId === feedback.id &&
			r.payload.version === feedback.version &&
			r.payload.findingId === args.findingId,
	)
	if (prior.length) {
		if (
			prior.length !== 1 ||
			prior[0]!.payload.assessmentId !== current.assessment.id ||
			prior[0]!.payload.originalFindingReceiptId !== original.originalReceipt.id
		)
			throw new Error('Competing exact feedback/Finding binding.')
		return prior[0]!
	}
	const row: ReceiptRecord = {
		id: randomUUID(),
		changeId: feedback.changeId,
		operationId: current.assessment.operationId,
		kind: 'pr-feedback-finding-bound',
		sourceId: current.assessment.sourceKey,
		baseId: null,
		payload: {
			feedbackId: feedback.id,
			version: feedback.version,
			findingId: args.findingId,
			assessmentId: current.assessment.id,
			originalFindingReceiptId: original.originalReceipt.id,
		},
		createdAt: new Date().toISOString(),
	}
	return args.store.insertImmutable(receiptSchema, row)
}

export async function disposeManagedFeedback(args: {
	store: WorkflowStore
	feedbackId: string
	version: string
	disposition: 'acknowledged' | 'blocking'
	findingId?: string
	requestId: string
}) {
	return args.store.withSession(async () => {
		const feedback = await args.store.read(feedbackSchema, args.feedbackId)
		if (!feedback || feedback.version !== args.version) throw new Error('Feedback disposition version is stale.')
		const history = await args.store.readReceiptKinds(['pr-feedback-observed'])
		const observed = history.filter(
			(r) =>
				r.kind === 'pr-feedback-observed' &&
				r.payload.feedbackId === feedback.id &&
				r.payload.version === feedback.version,
		)
		if (observed.length !== 1) throw new Error('Feedback lacks exact observation history.')
		if (args.disposition === 'blocking') {
			if (!args.findingId) throw new Error('Blocking disposition requires a feedback-bound Finding.')
			await assertFeedbackFinding(args.store, feedback, args.findingId)
		}
		const payload = {
			feedbackId: feedback.id,
			version: feedback.version,
			disposition: args.disposition,
			findingId: args.findingId ?? null,
		}
		const prior = await args.store.read(receiptSchema, args.requestId)
		if (prior) {
			if (prior.kind !== 'pr-feedback-disposed' || !isDeepStrictEqual(prior.payload, payload))
				throw new Error('Feedback disposition request conflict.')
			return prior
		}
		const row: ReceiptRecord = {
			id: args.requestId,
			changeId: feedback.changeId,
			operationId: null,
			kind: 'pr-feedback-disposed',
			sourceId: null,
			baseId: null,
			payload,
			createdAt: new Date().toISOString(),
		}
		return args.store.insertImmutable(receiptSchema, row)
	})
}

export async function managedFeedbackHolds(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	pullRequestId: string
	landedAcceptance?: boolean
}): Promise<string[]> {
	const feedback = await collectManagedFeedback(args),
		history = await args.store.readReceiptKinds(['pr-feedback-disposed', 'pr-feedback-finding-bound'])
	const findings = await listCurrentFindings({
		store: args.store,
		changeId: feedback[0]?.changeId ?? (await args.store.read(pullRequestSchema, args.pullRequestId))!.changeId,
	})
	const holds: string[] = []
	for (const item of feedback) {
		const decisions = history.filter(
			(r) =>
				r.kind === 'pr-feedback-disposed' &&
				r.payload.feedbackId === item.id &&
				r.payload.version === item.version,
		)
		if (decisions.length !== 1) {
			holds.push(`untriaged:${item.id}:${item.version}`)
			continue
		}
		const decision = validateJson(
			v.object({
				feedbackId: v.string(),
				version: v.string(),
				disposition: v.in(['acknowledged', 'blocking'] as const),
				findingId: v.nullable(v.string()),
			}),
			JSON.stringify(decisions[0]!.payload),
			'Feedback disposition authority',
		)
		if (decision.disposition === 'blocking') {
			if (!decision.findingId) throw new Error('Blocking feedback has no bound Finding.')
			await assertFeedbackFinding(args.store, item, decision.findingId)
			const related = history.filter(
				(r) =>
					r.kind === 'pr-feedback-finding-bound' &&
					r.payload.feedbackId === item.id &&
					r.payload.version === item.version,
			)
			for (const link of related) {
				await assertFeedbackFinding(args.store, item, String(link.payload.findingId))
				const finding = findings.find((f) => f.finding.id === link.payload.findingId)
				if (!finding || finding.finding.disposition === 'unresolved')
					holds.push(`blocking:${item.id}:${link.payload.findingId}`)
			}
		}
	}
	return holds
}

export async function postManagedReply(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	pullRequestId: string
	findingId: string
	feedbackId: string
	version: string
	body: string
	requestId: string
}) {
	const pr = await args.store.read(pullRequestSchema, args.pullRequestId)
	const finding = await args.store.read(findingSchema, args.findingId)
	if (!pr || pr.state !== 'open' || !finding || finding.changeId !== pr.changeId)
		throw new Error('Reply owner/finding/PR is invalid or terminal.')
	const feedback = await args.store.read(feedbackSchema, args.feedbackId)
	if (
		!feedback ||
		feedback.version !== args.version ||
		feedback.changeId !== pr.changeId ||
		feedback.providerRepo !== pr.providerRepo ||
		feedback.pullRequest !== pr.number
	)
		throw new Error('Reply feedback version/PR target differs.')
	await assertFeedbackFinding(args.store, feedback, finding.id)
	const payload = {
		pullRequestId: pr.id,
		providerRepo: pr.providerRepo,
		pullRequest: pr.number,
		findingId: finding.id,
		feedbackId: feedback.id,
		version: feedback.version,
		body: args.body,
		contentDigest: digest(args.body),
	}
	const prior = await args.store.read(receiptSchema, args.requestId)
	const planned = (await args.store.readReceiptKinds(['pr-reply-planned'])).filter(
		(r) =>
			r.kind === 'pr-reply-planned' &&
			r.payload.findingId === finding.id &&
			r.payload.feedbackId === feedback.id &&
			r.payload.version === feedback.version &&
			r.payload.contentDigest === payload.contentDigest,
	)
	if (planned.some((r) => r.id !== args.requestId))
		throw new Error('Another reply intent exists; reconcile exact correlation without reposting.')
	if (prior) {
		if (prior.kind !== 'pr-reply-planned' || !isDeepStrictEqual(prior.payload, payload))
			throw new Error('Reply request conflicts with immutable intent.')
		const posted = (await args.store.readReceiptKinds(['pr-reply-posted'])).filter(
			(r) => r.kind === 'pr-reply-posted' && r.payload.requestId === prior.id,
		)
		if (posted.length !== 1)
			throw new Error(
				'Reply outcome unknown; reconcile exact correlation without repeating or actor-only attribution.',
			)
		return posted[0]!
	}
	const current = await collectManagedFeedback(args)
	if (!current.some((f) => f.id === feedback.id && f.version === feedback.version))
		throw new Error('Reply feedback version is no longer current for this PR.')
	const actual = await args.provider.readPr(pr.providerRepo, Number(pr.number))
	assertPrTarget(pr, actual)
	if (actual.state !== 'open') throw new Error('Reply PR is terminal.')
	await args.store.insertImmutable(receiptSchema, prReceipt(pr, 'pr-reply-planned', payload, args.requestId))
	const posted = await args.provider.postReply(pr.providerRepo, Number(pr.number), args.body)
	const readback = await args.provider.readReply(pr.providerRepo, posted.externalId)
	if (
		!isDeepStrictEqual(posted, readback) ||
		readback.body !== args.body ||
		readback.repo !== pr.providerRepo ||
		String(readback.pullRequest) !== pr.number
	)
		throw new Error('Reply readback mismatch; preserve unknown intent.')
	const reply = {
		id: randomUUID(),
		changeId: pr.changeId,
		findingId: finding.id,
		providerRepo: pr.providerRepo,
		pullRequest: pr.number,
		externalId: posted.externalId,
		contentDigest: digest(args.body),
		createdAt: new Date().toISOString(),
	}
	return args.store.withSession(async () => {
		await args.store.insertImmutable(replySchema, reply)
		return args.store.insertImmutable(
			receiptSchema,
			prReceipt(pr, 'pr-reply-posted', {
				requestId: args.requestId,
				replyId: reply.id,
				externalId: posted.externalId,
				contentDigest: reply.contentDigest,
			}),
		)
	})
}

type EnrichedSlice = Slice & Pick<ClassifiedSlice, 'prState' | 'needsRevision'>

/**
 * PR-flow orchestration that sits above `GhOps`. Single-call `gh` primitives
 * (`createPr`, `findPrNumber`) used to live here; they now live as
 * typed methods on `GhOps` and callers invoke them directly. What remains is
 * multi-step orchestration: PR-state enrichment, slice-branch naming, and feedback merging.
 */

/** Canonical per-slice branch name (storage-agnostic), once assigned. */
function sliceBranchFor(_changeId: string, slice: Slice): string | null {
	return slice.sliceBranch
}

function assignedBranches(slices: Slice[], changeId: string): string[] {
	return slices.map((s) => sliceBranchFor(changeId, s)).filter((branch): branch is string => branch !== null)
}

/**
 * Enrich non-finalized slices with their `prState`. Open PRs are fetched in one bulk call;
 * branches without an open PR are checked for a merged PR so the Slice can enter `landed`.
 */
export async function enrichSlicesFromOpenPrs(
	gh: GhOps,
	changeId: string,
	slices: Slice[],
	opts: { needsRevisionLabel?: string } = {},
): Promise<EnrichedSlice[]> {
	const activeSlices = slices.filter((s) => s.closedAt === null)
	if (activeSlices.length === 0) return slices.map(defaultPrFacts)
	const branches = assignedBranches(activeSlices, changeId)
	const openPrsByBranch = await getOpenPrsByBranch(gh, branches)
	return Promise.all(slices.map(async (s) => enrichSliceFromPrs(gh, changeId, s, openPrsByBranch, opts)))
}

async function enrichSliceFromPrs(
	gh: GhOps,
	changeId: string,
	slice: Slice,
	openPrsByBranch: Map<string, OpenPrForState>,
	opts: { needsRevisionLabel?: string },
): Promise<EnrichedSlice> {
	if (slice.closedAt !== null) return defaultPrFacts(slice)
	const branch = sliceBranchFor(changeId, slice)
	if (branch === null) return { ...slice, prState: null, needsRevision: false }
	const openPr = openPrsByBranch.get(branch)
	if (openPr !== undefined) return enrichSliceFromOpenPr(slice, openPr, opts)
	return { ...slice, prState: await mergedPrState(gh, branch), needsRevision: false }
}

/**
 * Bulk-query open PRs and map each requested branch to its `SlicePrState`. One `gh pr list`
 * regardless of branch count.
 */
async function getPrStates(gh: GhOps, branches: string[]): Promise<Map<string, SlicePrState>> {
	const result = initialPrStateMap(branches)
	for (const [branch, pr] of await getOpenPrsByBranch(gh, branches)) result.set(branch, prStateForOpenPr(pr))
	return result
}

async function getOpenPrsByBranch(gh: GhOps, branches: string[]): Promise<Map<string, OpenPrForState>> {
	const result = new Map<string, OpenPrForState>()
	if (branches.length === 0) return result
	const requested = new Set(branches)
	for (const pr of await gh.listOpenPrs()) if (requested.has(pr.headRefName)) result.set(pr.headRefName, pr)
	return result
}

async function mergedPrState(gh: GhOps, branch: string): Promise<SlicePrState> {
	const pr = await gh.findAnyPrByHead(branch)
	return pr?.state === 'MERGED' ? 'merged' : null
}

function initialPrStateMap(branches: string[]): Map<string, SlicePrState> {
	return new Map(branches.map((b) => [b, null]))
}

type OpenPrForState = Awaited<ReturnType<GhOps['listOpenPrs']>>[number]

function enrichSliceFromOpenPr(slice: Slice, pr: OpenPrForState, opts: { needsRevisionLabel?: string }): EnrichedSlice {
	return {
		...slice,
		prState: prStateForOpenPr(pr),
		needsRevision: prNeedsRevision(pr, opts.needsRevisionLabel ?? 'needs-revision'),
	}
}

function defaultPrFacts(slice: Slice): EnrichedSlice {
	return { ...slice, prState: null, needsRevision: false }
}

function prStateForOpenPr(pr: OpenPrForState): SlicePrState {
	return pr.isDraft ? 'draft' : 'ready'
}

function prNeedsRevision(pr: OpenPrForState, label: string): boolean {
	return hasNeedsRevisionPrLabel(pr, label) || pr.reviewDecision === 'CHANGES_REQUESTED'
}

function hasNeedsRevisionPrLabel(pr: OpenPrForState, label: string): boolean {
	return pr.labels?.some((entry) => entry.name === label) ?? false
}

/**
 * Fetch a PR's reviewer feedback as a merged, time-sorted list. Combines line
 * comments, PR-level review summaries, and PR thread comments — three `gh`
 * round-trips, mapped to the shared `FeedbackEntry` shape.
 */
export type ReviewFeedback = {
	feedback: FeedbackEntry[]
	hasFreshFeedback: boolean
	headCommitTime: string
}

export async function fetchFreshnessMarkedPrFeedback(
	gh: GhOps,
	git: GitOps,
	prNumber: number,
	branch: string,
): Promise<ReviewFeedback> {
	const [feedback, headCommitTime] = await Promise.all([fetchPrFeedback(gh, prNumber), prHeadCommitTime(git, branch)])
	const headTime = parseTimestamp(headCommitTime, 'PR branch head commit time')
	const marked = feedback.map((entry) => ({ ...entry, fresh: parseOptionalTimestamp(entry.createdAt) >= headTime }))
	return { feedback: marked, hasFreshFeedback: marked.some((entry) => entry.fresh), headCommitTime }
}

function parseTimestamp(value: string, label: string): number {
	const time = Date.parse(value)
	if (!Number.isFinite(time)) throw new Error(`invalid ${label}: ${value}`)
	return time
}

function parseOptionalTimestamp(value: string): number {
	const time = Date.parse(value)
	return Number.isFinite(time) ? time : Number.NEGATIVE_INFINITY
}

async function prHeadCommitTime(git: GitOps, branch: string): Promise<string> {
	await git.fetch(branch)
	return git.commitDate(`origin/${branch}`)
}

export async function fetchPrFeedback(gh: GhOps, prNumber: number): Promise<FeedbackEntry[]> {
	const [lineRaw, reviewsRaw, threadRaw] = await Promise.all([
		gh.fetchPrLineComments(prNumber),
		gh.fetchPrReviews(prNumber),
		gh.fetchPrThread(prNumber),
	])

	const lineEntries: FeedbackEntry[] = lineRaw.map((c) => ({
		kind: 'line',
		author: c.user.login,
		createdAt: c.created_at,
		body: c.body,
		path: c.path,
		line: c.line,
		resolved: false,
		fresh: true,
	}))
	const reviewEntries: FeedbackEntry[] = reviewsRaw
		.filter((r) => r.body.length > 0)
		.map((r) => ({
			kind: 'review',
			author: r.author.login,
			createdAt: r.submittedAt,
			body: r.body,
			state: r.state,
			fresh: true,
		}))
	const threadEntries: FeedbackEntry[] = threadRaw.map((c) => ({
		kind: 'thread',
		author: c.author.login,
		createdAt: c.createdAt,
		body: c.body,
		fresh: true,
	}))
	return [...lineEntries, ...reviewEntries, ...threadEntries].sort((a, b) => a.createdAt.localeCompare(b.createdAt))
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const { recordingGhOps } = await import('../test-utils/gh-ops-recorder.ts')
	const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')

	describe('enrichSlicesFromOpenPrs', () => {
		const makeSlice = (overrides: Partial<Slice> = {}): Slice => ({
			id: '57',
			title: 'Implement Parser',
			body: 'b',
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			readyForAgent: true,
			blockedBy: [],
			sliceBranch: `change-42/slice-${overrides.id ?? '57'}-implement-parser`,
			...overrides,
		})

		test('populates prState=draft for slices whose slice branch has an open draft PR; leaves others null', async () => {
			const { gh } = recordingGhOps({
				listOpenPrs: async () => [
					{ number: 1, headRefName: 'change-42/slice-57-implement-parser', isDraft: true },
				],
			})
			const slices = [
				makeSlice({ id: '57', title: 'Implement Parser' }),
				makeSlice({ id: '58', title: 'Wire CLI' }),
			]
			const out = await enrichSlicesFromOpenPrs(gh, '42', slices)
			expect(out[0]!.prState).toBe('draft')
			expect(out[1]!.prState).toBeNull()
		})

		test('populates prState=ready for slices whose slice branch has an open non-draft PR', async () => {
			const { gh } = recordingGhOps({
				listOpenPrs: async () => [
					{ number: 1, headRefName: 'change-42/slice-57-implement-parser', isDraft: false },
				],
			})
			const out = await enrichSlicesFromOpenPrs(gh, '42', [makeSlice({ id: '57', title: 'Implement Parser' })])
			expect(out[0]!.prState).toBe('ready')
		})

		test('populates prState=merged for a merged slice PR with no open PR', async () => {
			const { gh } = recordingGhOps({
				listOpenPrs: async () => [],
				findAnyPrByHead: async () => ({ number: 1, state: 'MERGED' }),
			})
			const out = await enrichSlicesFromOpenPrs(gh, '42', [makeSlice()])
			expect(out[0]!.prState).toBe('merged')
		})

		test('derives needsRevision from an open PR needs-revision label', async () => {
			const { gh } = recordingGhOps({
				listOpenPrs: async () => [
					{
						number: 1,
						headRefName: 'change-42/slice-57-implement-parser',
						isDraft: false,
						labels: [{ name: 'needs-revision' }],
					},
				],
			})
			const out = await enrichSlicesFromOpenPrs(gh, '42', [makeSlice({ id: '57', title: 'Implement Parser' })])
			expect(out[0]!).toMatchObject({ prState: 'ready', needsRevision: true })
		})

		test('derives needsRevision from an open PR review decision', async () => {
			const { gh } = recordingGhOps({
				listOpenPrs: async () => [
					{
						number: 1,
						headRefName: 'change-42/slice-57-implement-parser',
						isDraft: false,
						reviewDecision: 'CHANGES_REQUESTED',
					},
				],
			})
			const out = await enrichSlicesFromOpenPrs(gh, '42', [makeSlice({ id: '57', title: 'Implement Parser' })])
			expect(out[0]!).toMatchObject({ prState: 'ready', needsRevision: true })
		})

		test('reports no needsRevision when no PR review signal exists', async () => {
			const { gh } = recordingGhOps({
				listOpenPrs: async () => [
					{ number: 1, headRefName: 'change-42/slice-57-implement-parser', isDraft: false, labels: [] },
				],
			})
			const out = await enrichSlicesFromOpenPrs(gh, '42', [makeSlice({ id: '57', title: 'Implement Parser' })])
			expect(out[0]!).toMatchObject({ prState: 'ready', needsRevision: false })
		})

		test('skips gh calls when no active slices exist', async () => {
			const { gh, calls } = recordingGhOps()
			const out = await enrichSlicesFromOpenPrs(gh, '42', [makeSlice({ closedAt: '2026-06-04T00:00:00.000Z' })])
			expect(calls).toEqual([])
			expect(out[0]!.prState).toBeNull()
		})
	})

	describe('getPrStates', () => {
		test('batches one listOpenPrs call and maps each branch to draft/ready/null', async () => {
			const { gh, calls } = recordingGhOps({
				listOpenPrs: async () => [
					{ number: 1, headRefName: 'change-142/slice-145-session-middleware', isDraft: true },
					{ number: 2, headRefName: 'change-142/slice-146-other', isDraft: false },
				],
			})
			const out = await getPrStates(gh, [
				'change-142/slice-145-session-middleware',
				'change-142/slice-146-other',
				'change-142/slice-147-missing',
			])
			expect(out.get('change-142/slice-145-session-middleware')).toBe('draft')
			expect(out.get('change-142/slice-146-other')).toBe('ready')
			expect(out.get('change-142/slice-147-missing')).toBeNull()
			expect(calls.filter((c) => c[0] === 'listOpenPrs')).toHaveLength(1)
		})

		test('empty branch list → no gh call, returns empty map', async () => {
			const { gh, calls } = recordingGhOps()
			const out = await getPrStates(gh, [])
			expect(out.size).toBe(0)
			expect(calls).toEqual([])
		})
	})

	describe('fetchPrFeedback', () => {
		test('returns all three kinds merged and sorted by createdAt ascending', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [
					{
						user: { login: 'a' },
						created_at: '2026-05-11T12:00:00Z',
						body: 'line late',
						path: 'a.ts',
						line: 1,
					},
				],
				fetchPrReviews: async () => [
					{
						author: { login: 'b' },
						submittedAt: '2026-05-11T10:00:00Z',
						body: 'review early',
						state: 'COMMENTED',
					},
				],
				fetchPrThread: async () => [
					{ author: { login: 'c' }, createdAt: '2026-05-11T11:00:00Z', body: 'thread middle' },
				],
			})
			const out = await fetchPrFeedback(gh, 168)
			expect(out).toHaveLength(3)
			expect(out.map((e) => e.body)).toEqual(['review early', 'thread middle', 'line late'])
		})

		test('returns thread comments as `thread` entries', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [],
				fetchPrReviews: async () => [],
				fetchPrThread: async () => [
					{
						author: { login: 'reviewer-c' },
						createdAt: '2026-05-11T12:00:00Z',
						body: 'free-form thread comment',
					},
				],
			})
			expect(await fetchPrFeedback(gh, 168)).toEqual([
				{
					kind: 'thread',
					author: 'reviewer-c',
					createdAt: '2026-05-11T12:00:00Z',
					body: 'free-form thread comment',
					fresh: true,
				},
			])
		})

		test('returns review summaries as `review` entries (with state)', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [],
				fetchPrReviews: async () => [
					{
						author: { login: 'reviewer-b' },
						submittedAt: '2026-05-11T11:00:00Z',
						body: 'overall approach is wrong',
						state: 'CHANGES_REQUESTED',
					},
				],
				fetchPrThread: async () => [],
			})
			expect(await fetchPrFeedback(gh, 168)).toEqual([
				{
					kind: 'review',
					author: 'reviewer-b',
					createdAt: '2026-05-11T11:00:00Z',
					body: 'overall approach is wrong',
					state: 'CHANGES_REQUESTED',
					fresh: true,
				},
			])
		})

		test('returns line comments as `line` entries', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [
					{
						user: { login: 'reviewer-a' },
						created_at: '2026-05-11T10:00:00Z',
						body: 'extract this into a helper',
						path: 'src/foo.ts',
						line: 42,
					},
				],
				fetchPrReviews: async () => [],
				fetchPrThread: async () => [],
			})
			expect(await fetchPrFeedback(gh, 168)).toMatchObject([
				{
					kind: 'line',
					author: 'reviewer-a',
					createdAt: '2026-05-11T10:00:00Z',
					body: 'extract this into a helper',
					path: 'src/foo.ts',
					line: 42,
				},
			])
		})

		test('marks feedback fresh when created at or after branch head commit time', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [],
				fetchPrReviews: async () => [],
				fetchPrThread: async () => [
					{ author: { login: 'old' }, createdAt: '2026-05-11T09:59:59Z', body: 'old' },
					{ author: { login: 'same' }, createdAt: '2026-05-11T10:00:00Z', body: 'same' },
					{ author: { login: 'new' }, createdAt: '2026-05-11T10:00:01Z', body: 'new' },
				],
			})
			const git = noopGitOps({ commitDate: async () => '2026-05-11T10:00:00Z' })
			const out = await fetchFreshnessMarkedPrFeedback(gh, git, 168, 'feature')
			expect(out.hasFreshFeedback).toBe(true)
			expect(out.feedback.map((entry) => [entry.body, entry.fresh])).toEqual([
				['old', false],
				['same', true],
				['new', true],
			])
		})

		test('compares feedback and head commit timestamps by instant, not ISO string order', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [],
				fetchPrReviews: async () => [],
				fetchPrThread: async () => [
					{ author: { login: 'reviewer' }, createdAt: '2026-06-10T10:30:00Z', body: 'new in UTC' },
				],
			})
			const git = noopGitOps({ commitDate: async () => '2026-06-10T12:00:00+02:00' })
			const out = await fetchFreshnessMarkedPrFeedback(gh, git, 168, 'feature')
			expect(out.feedback).toMatchObject([{ body: 'new in UTC', fresh: true }])
			expect(out.hasFreshFeedback).toBe(true)
		})

		test('drops review summaries with empty body', async () => {
			const { gh } = recordingGhOps({
				fetchPrLineComments: async () => [],
				fetchPrReviews: async () => [
					{ author: { login: 'r' }, submittedAt: 't', body: '', state: 'COMMENTED' },
				],
				fetchPrThread: async () => [],
			})
			expect(await fetchPrFeedback(gh, 1)).toEqual([])
		})
	})
}
