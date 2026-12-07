import { createHash, randomUUID } from 'node:crypto'

import { v } from 'valleyed'

import { loadConfig, pathForProject } from '../config/config.ts'
import {
	findingSchema,
	assessmentSchema,
	attemptSchema,
	changeSchema,
	candidateSchema,
	executionSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	type AssessmentRecord,
	type FindingRecord,
	type ReceiptRecord,
	type GateRecord,
	type ExecutionRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { observeCurrentAssessmentSource, validatePersistedAssessmentContext } from './assessment.ts'
import { assertGateCommandHistory } from './gate-command-history.ts'
import { runCandidateGates, type GatePhase } from './gates.ts'
import { readWriterClaim } from './ownership.ts'
import { readSuccessfulGateEvidence } from './recovery.ts'
import { parseWorkflowReport } from './verdict.ts'
import type { AuditReport, ReviewReport } from './verdict.ts'

export type FindingDisposition = 'unresolved' | 'verified' | 'not-applicable'
export type FindingPayload = {
	title: string
	detail: string
	severity: 'blocker' | 'issue' | 'note'
	paths: string[]
	sourceKey: string
	candidateId: string
	revisionId: string
}
export type FindingEntry = { finding: FindingRecord; receipt: ReceiptRecord; payload: FindingPayload }
export type VerificationAdmission = { finding: FindingRecord; receipt: ReceiptRecord }

type FindingAdmissionControl = { signal?: AbortSignal; stopped?: () => boolean }
// Reuse schema graphs only; each call still parses and validates current data.
const originalAuditIdentityPipe = v.object({ assessmentId: assessmentSchema.fields.id.pipe })
const verificationResumePipe = v.object({ resume: v.defaults(v.boolean(), false) })
const targetedReworkPlanPipe = v.object({
	kind: v.is('rework' as const),
	attemptId: attemptSchema.fields.id.pipe,
	failure: v.object({ kind: v.is('finding' as const), id: findingSchema.fields.id.pipe }),
})
const assessmentReceiptBindingPipe = v.object({
	candidateId: v.string(),
	revisionId: v.string(),
	sourceKey: v.string(),
	executionId: v.string(),
})
const candidateAttemptIdentityPipe = v.object({ attemptId: v.string() })
const gateAppendFailuresPipe = v.array(v.any())

export async function persistAssessmentReportFindings(
	args: { store: WorkflowStore; assessmentId: string; now?: () => string } & FindingAdmissionControl,
): Promise<FindingEntry[]> {
	const current = await args.store.read(assessmentSchema, args.assessmentId)
	if (!current || current.role !== 'audit')
		throw new Error('Persisted audit Findings require a current audit Assessment.')
	const report = parseWorkflowReport('audit', JSON.stringify(current.report)) as AuditReport
	return persistAssessmentFindings({ ...args, findings: report.findings })
}

export async function persistAssessmentFindings(
	args: {
		store: WorkflowStore
		assessmentId: string
		findings: Array<Omit<FindingPayload, 'sourceKey' | 'candidateId' | 'revisionId'>>
		now?: () => string
	} & FindingAdmissionControl,
): Promise<FindingEntry[]> {
	let stopping = args.signal?.aborted ?? false
	const stop = () => {
		stopping = true
	}
	const assertNotStopped = () => {
		if (stopping || args.signal?.aborted || args.stopped?.())
			throw new Error('Original Finding admission stopped or aborted; no new Finding persisted.')
	}
	process.once('SIGINT', stop)
	args.signal?.addEventListener('abort', stop, { once: true })
	try {
		return await withGitReadController(() =>
			args.store.withSession(() => persistAssessmentFindingsInSession(args, assertNotStopped)),
		)
	} finally {
		process.removeListener('SIGINT', stop)
		args.signal?.removeEventListener('abort', stop)
	}
}

async function persistAssessmentFindingsInSession(
	args: {
		store: WorkflowStore
		assessmentId: string
		findings: Array<Omit<FindingPayload, 'sourceKey' | 'candidateId' | 'revisionId'>>
		now?: () => string
	},
	assertNotStopped: () => void,
): Promise<FindingEntry[]> {
	assertNotStopped()
	const assessment = await args.store.read(assessmentSchema, args.assessmentId)
	if (!assessment) throw new Error(`Assessment '${args.assessmentId}' was not found.`)
	if (assessment.role === 'audit') {
		const report = parseWorkflowReport('audit', JSON.stringify(assessment.report)) as AuditReport
		if (JSON.stringify(args.findings) !== JSON.stringify(report.findings))
			throw new Error('Caller Findings differ from the exact admitted Audit report.')
		// No-write historical rejoin is not current acceptance. Policy owners
		// separately re-observe current source/context before accepting this pass.
		if (report.result === 'pass') {
			await readAssessmentReceipt(args.store, assessment)
			assertNotStopped()
			return []
		}
	}
	const git = createRepoGit(args.store.identity.projectRoot)
	const before = await observeCurrentAssessmentSource({ store: args.store, assessmentId: assessment.id, git })
	assertNotStopped()
	if (assessment.role !== 'audit') throw new Error('Original Findings require an admitted Audit report.')
	const report = parseWorkflowReport('audit', JSON.stringify(assessment.report)) as AuditReport
	if (JSON.stringify(args.findings) !== JSON.stringify(report.findings))
		throw new Error('Caller Findings differ from the exact admitted Audit report.')
	const { candidateId, revisionId, sourceKey } = await readAssessmentReceipt(args.store, assessment)
	if (before.sourceKey !== sourceKey)
		throw new Error('Finding admission source differs from its exact Audit evidence.')
	const createdAt = (args.now ?? (() => new Date().toISOString()))()
	const entries: FindingEntry[] = []
	for (const [index, item] of report.findings.entries()) {
		assertNotStopped()
		const id = randomUUID()
		const version = `${assessment.id}:${index + 1}`
		const payload: FindingPayload = { ...item, sourceKey, candidateId, revisionId }
		const finding: FindingRecord = {
			id,
			changeId: assessment.changeId,
			operationId: assessment.operationId,
			feedbackId: null,
			version,
			disposition: 'unresolved',
			verificationRefs: [],
			createdAt,
		}
		const receipt: ReceiptRecord = {
			id: randomUUID(),
			changeId: assessment.changeId,
			operationId: assessment.operationId,
			kind: 'finding-recorded',
			sourceId: sourceKey,
			baseId: null,
			payload: {
				findingId: id,
				assessmentId: assessment.id,
				candidateId,
				revisionId,
				finding: payload,
				disposition: 'unresolved',
				verificationRefs: [],
			},
			createdAt,
		}
		await args.store.withSession(async () => {
			await requireSameAssessment(args.store, assessment)
			const current = await observeCurrentAssessmentSource({
				store: args.store,
				assessmentId: assessment.id,
				git,
			})
			if (current.sourceKey !== before.sourceKey)
				throw new Error(`Assessment '${assessment.id}' source changed before finding admission.`)
			assertNotStopped()
			await args.store.insertFinding(finding)
			assertNotStopped()
			await args.store.insertImmutable(receiptSchema, receipt)
			assertNotStopped()
			const persistedFinding = await args.store.read(findingSchema, finding.id)
			const persistedReceipt = await args.store.read(receiptSchema, receipt.id)
			if (
				JSON.stringify(persistedFinding) !== JSON.stringify(finding) ||
				JSON.stringify(persistedReceipt) !== JSON.stringify(receipt)
			)
				throw new Error('Finding projection/receipt did not read back exactly.')
			assertNotStopped()
		})
		entries.push({ finding, receipt, payload })
	}
	assertNotStopped()
	return entries
}

export async function listCurrentFindings(args: {
	store: WorkflowStore
	changeId: string
	operationId?: string
}): Promise<FindingEntry[]> {
	return args.store.withSession(() => listCurrentFindingsInSession(args))
}

/** Historical producer ancestry rejoins original Audit identity, never today's
 * disposition or a Gate whose producer ancestry would recurse into this Finding. */
export async function readOriginalFindingEvidence(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	findingId: string
}) {
	return args.store.withSession(async () => {
		const finding = await args.store.read(findingSchema, args.findingId)
		if (!finding || finding.changeId !== args.changeId || finding.operationId !== args.operationId)
			throw new Error('Original Finding evidence is missing.')
		const receipts = await args.store.readReceiptKinds(['finding-recorded', 'assessment-admitted'])
		const originals = receipts.filter(
			(row) => row.kind === 'finding-recorded' && row.payload.findingId === finding.id,
		)
		if (originals.length !== 1) throw new Error('Original Finding receipt is missing or competing.')
		const { assessmentId } = validateJson(
			originalAuditIdentityPipe,
			JSON.stringify(originals[0]!.payload),
			'Original Finding Audit identity rejected',
		)
		const audit = await args.store.read(assessmentSchema, assessmentId)
		const entry = await listCurrentFindingsInSession(args, { finding, receipts, assessments: audit ? [audit] : [] })
		return { id: finding.id, version: finding.version, payload: entry[0]!.payload, originalReceipt: originals[0]! }
	})
}

async function listCurrentFindingsInSession(
	args: { store: WorkflowStore; changeId: string; operationId?: string },
	originalSnapshot?: { finding: FindingRecord; receipts: ReceiptRecord[]; assessments: AssessmentRecord[] },
): Promise<FindingEntry[]> {
	const [findings, receipts, assessments] = originalSnapshot
		? [[originalSnapshot.finding], originalSnapshot.receipts, originalSnapshot.assessments]
		: await Promise.all([
				args.store.readHistory(findingSchema),
				args.store.readReceiptKinds([
					'finding-recorded',
					'assessment-admitted',
					'finding-disposition',
					'finding-targeted-verification',
					'finding-projection-transition',
				]),
				args.store.readHistory(assessmentSchema),
			])
	const result: FindingEntry[] = []
	for (const finding of findings.filter(
		(row) =>
			row.changeId === args.changeId && (args.operationId === undefined || row.operationId === args.operationId),
	)) {
		const history = receipts.filter(
			(receipt) => receipt.kind === 'finding-recorded' && receipt.payload.findingId === finding.id,
		)
		if (
			history.length !== 1 ||
			history[0]!.changeId !== finding.changeId ||
			history[0]!.operationId !== finding.operationId
		)
			throw new Error(`Finding '${finding.id}' lacks a unique original source-bound receipt.`)
		const payload = parseFindingPayload(history[0]!.payload.finding)
		const original = history[0]!
		const audit = assessments.find(
			(row) =>
				row.id === original.payload.assessmentId &&
				row.role === 'audit' &&
				row.changeId === finding.changeId &&
				row.operationId === finding.operationId &&
				row.candidateId === payload.candidateId &&
				row.sourceKey === payload.sourceKey,
		)
		if (!audit) throw new Error(`Finding '${finding.id}' lacks its original Audit authority.`)
		const report = parseWorkflowReport('audit', JSON.stringify(audit.report)) as AuditReport
		const item = report.findings.find(
			(item, index) =>
				finding.version === `${audit.id}:${index + 1}` &&
				JSON.stringify({
					...item,
					sourceKey: audit.sourceKey,
					candidateId: audit.candidateId,
					revisionId: payload.revisionId,
				}) === JSON.stringify(payload),
		)
		const admissions = receipts.filter(
			(row) => row.kind === 'assessment-admitted' && row.payload.assessmentId === audit.id,
		)
		if (
			!item ||
			admissions.length !== 1 ||
			admissions[0]!.changeId !== audit.changeId ||
			admissions[0]!.operationId !== audit.operationId ||
			admissions[0]!.payload.revisionId !== payload.revisionId ||
			admissions[0]!.payload.role !== 'audit' ||
			admissions[0]!.payload.candidateId !== audit.candidateId ||
			admissions[0]!.payload.sourceKey !== audit.sourceKey ||
			original.sourceId !== payload.sourceKey ||
			original.payload.candidateId !== payload.candidateId ||
			original.payload.revisionId !== payload.revisionId ||
			JSON.stringify(admissions[0]!.payload.report) !== JSON.stringify(audit.report)
		)
			throw new Error(`Finding '${finding.id}' differs from its exact original admitted Audit report.`)
		if (originalSnapshot) {
			result.push({ finding, receipt: original, payload })
			continue
		}
		const dispositionReceipts = receipts.filter(
			(receipt) => receipt.kind === 'finding-disposition' && receipt.payload.findingId === finding.id,
		)
		if (dispositionReceipts.length > 1)
			throw new Error(`Finding '${finding.id}' has competing disposition receipts.`)
		const latest = dispositionReceipts[0] ?? null
		if (!latest) {
			if (
				finding.disposition !== 'unresolved' ||
				finding.verificationRefs.length !== 0 ||
				original.payload.disposition !== 'unresolved' ||
				JSON.stringify(original.payload.verificationRefs) !== '[]'
			)
				throw new Error(`Finding '${finding.id}' projection differs from its original unresolved disposition.`)
		} else await assertFindingDispositionProof(args.store, finding, original, latest, receipts, assessments)
		result.push({ finding, receipt: latest ?? history[0]!, payload })
	}
	return result.sort(
		(left, right) =>
			left.finding.createdAt.localeCompare(right.finding.createdAt) ||
			left.finding.id.localeCompare(right.finding.id),
	)
}

const dispositionProofPipe = v.object({
	findingId: findingSchema.fields.id.pipe,
	assessmentId: assessmentSchema.fields.id.pipe,
	candidateId: candidateSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	sourceKey: v.string(),
	disposition: v.is('verified' as const),
	verificationRefs: v.array(v.string()),
	gateId: gateSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
})
const targetedProofPipe = v.object({
	findingId: findingSchema.fields.id.pipe,
	assessmentId: assessmentSchema.fields.id.pipe,
	candidateId: candidateSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	sourceKey: v.string(),
	gateId: gateSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	phase: v.string(),
	rationale: v.string(),
	summary: v.string(),
})

async function assertFindingDispositionProof(
	store: WorkflowStore,
	finding: FindingRecord,
	original: ReceiptRecord,
	disposition: ReceiptRecord,
	history: ReceiptRecord[],
	assessments: AssessmentRecord[],
): Promise<void> {
	const p = validateJson(
		dispositionProofPipe,
		JSON.stringify(disposition.payload),
		'Finding disposition proof rejected',
	)
	const reject = () => {
		throw new Error(`Finding '${finding.id}' lacks exact durable verification/disposition authority.`)
	}
	const repairOperation = disposition.operationId ? await store.read(operationSchema, disposition.operationId) : null
	const repair =
		repairOperation?.metadata.integratedRepair === true
			? await (await import('./repair-bindings.ts')).readRepairFindingBinding(store, repairOperation, finding)
			: null
	const verificationOperationId = repair ? repairOperation!.id : finding.operationId
	const sameDomain = (row: ReceiptRecord) =>
		row.changeId === finding.changeId && row.operationId === verificationOperationId
	const review = assessments.find(
		(row) =>
			row.id === p.assessmentId &&
			row.role === 'review' &&
			row.changeId === finding.changeId &&
			row.operationId === verificationOperationId &&
			row.candidateId === p.candidateId &&
			row.sourceKey === p.sourceKey,
	)
	const admissions = history.filter(
		(row) => row.kind === 'assessment-admitted' && row.payload.assessmentId === p.assessmentId,
	)
	const verifications = history.filter(
		(row) => row.kind === 'finding-targeted-verification' && row.payload.findingId === finding.id,
	)
	const transitions = history.filter(
		(row) => row.kind === 'finding-projection-transition' && row.payload.dispositionReceiptId === disposition.id,
	)
	if (
		!sameDomain(disposition) ||
		!review ||
		admissions.length !== 1 ||
		verifications.length !== 1 ||
		transitions.length !== 1
	)
		return reject()
	const admission = admissions[0]!,
		verification = verifications[0]!,
		transition = transitions[0]!
	const { context } = validatePersistedAssessmentContext(admission.payload, review)
	const report = parseWorkflowReport('review', JSON.stringify(review.report)) as ReviewReport
	const requests = report.targetedVerification.filter((row) => row.findingId === finding.id)
	const decisions = report.dispositions.filter((row) => row.findingId === finding.id)
	const v = validateJson(targetedProofPipe, JSON.stringify(verification.payload), 'Finding targeted proof rejected')
	const proof = await readSuccessfulGateEvidence({ store, gateId: p.gateId, current: false })
	const refs = [proof.gate.id, proof.execution.id]
	if (
		p.findingId !== finding.id ||
		!sameDomain(admission) ||
		!sameDomain(verification) ||
		transition.changeId !== finding.changeId ||
		transition.operationId !== finding.operationId ||
		transition.payload.findingId !== finding.id ||
		finding.disposition !== p.disposition ||
		JSON.stringify(finding.verificationRefs) !== JSON.stringify(refs) ||
		JSON.stringify(p.verificationRefs) !== JSON.stringify(refs) ||
		JSON.stringify(admission.payload.report) !== JSON.stringify(review.report) ||
		requests.length !== 1 ||
		decisions.length !== 1 ||
		decisions[0]!.disposition !== 'verified' ||
		requests[0]!.evidenceRefs.some((ref) => !refs.includes(ref)) ||
		!context.findings?.some(
			(row) =>
				row.id === finding.id &&
				row.version === finding.version &&
				row.originalReceiptId === original.id &&
				JSON.stringify({
					title: row.title,
					detail: row.detail,
					severity: row.severity,
					paths: row.paths,
					sourceKey: row.sourceKey,
					candidateId: row.candidateId,
					revisionId: row.revisionId,
				}) === JSON.stringify(parseFindingPayload(original.payload.finding)),
		) ||
		v.findingId !== finding.id ||
		v.assessmentId !== review.id ||
		v.candidateId !== p.candidateId ||
		v.revisionId !== p.revisionId ||
		v.sourceKey !== p.sourceKey ||
		v.gateId !== p.gateId ||
		v.executionId !== p.executionId ||
		v.rationale !== requests[0]!.rationale ||
		proof.gate.candidateId !== p.candidateId ||
		proof.gate.sourceKey !== p.sourceKey ||
		proof.operation.id !== verificationOperationId ||
		proof.gate.changeId !== finding.changeId ||
		proof.candidate.revisionId !== p.revisionId ||
		proof.execution.id !== p.executionId ||
		proof.gate.step !== v.phase ||
		disposition.sourceId !== p.sourceKey ||
		verification.sourceId !== p.sourceKey ||
		disposition.baseId !== null ||
		verification.baseId !== null ||
		transition.sourceId !== p.sourceKey ||
		transition.baseId !== null ||
		disposition.createdAt !== verification.createdAt ||
		transition.createdAt !== disposition.createdAt ||
		finding.createdAt !== disposition.createdAt ||
		history.indexOf(original) >= history.indexOf(admission) ||
		history.indexOf(admission) >= history.indexOf(verification) ||
		history.indexOf(verification) >= history.indexOf(disposition) ||
		history.indexOf(disposition) >= history.indexOf(transition)
	)
		return reject()
}

const findingPayloadPipe = v.object({
	title: v.string(),
	detail: v.string(),
	severity: v.in(['blocker', 'issue', 'note'] as const),
	paths: v.array(v.string()),
	sourceKey: v.string(),
	candidateId: v.string(),
	revisionId: v.string(),
})
function parseFindingPayload(value: unknown): FindingPayload {
	return validateJson(findingPayloadPipe, JSON.stringify(value), 'Persisted Finding source payload is malformed')
}

type TargetedVerificationArgs = {
	store: WorkflowStore
	assessmentId: string
	git: import('../utils/git-ops.ts').GitOps
	/** Host-selected plan chooses the actual S4 Gate phase. */
	verificationPlans: Array<{ findingId: string; phase: GatePhase; reuseGateId?: string }>
	/** Legacy input may repeat, never replace, the persisted report. */
	report?: ReviewReport
	now?: () => string
	signal?: AbortSignal
	stopped?: () => boolean
	/** Explicit continuation authenticates completed targets and skips their Gates. */
	resume?: boolean
	/** Configured policy must preserve its explicit owner/selected store at effects. */
	owningProjectRoot?: string
}

export async function admitTargetedVerification(args: TargetedVerificationArgs): Promise<VerificationAdmission[]> {
	let stopping = args.signal?.aborted ?? false
	const stop = () => {
		stopping = true
	}
	const assertNotStopped = () => {
		if (stopping || args.signal?.aborted || args.stopped?.())
			throw new Error('Targeted verification stopped or aborted; no disposition admitted.')
	}
	process.once('SIGINT', stop)
	args.signal?.addEventListener('abort', stop, { once: true })
	try {
		return await withGitReadController(() => admitTargetedVerificationWithinStop(args, assertNotStopped))
	} finally {
		process.removeListener('SIGINT', stop)
		args.signal?.removeEventListener('abort', stop)
	}
}

async function admitTargetedVerificationWithinStop(
	args: TargetedVerificationArgs,
	assertNotStopped: () => void,
): Promise<VerificationAdmission[]> {
	assertNotStopped()
	const assertOwner = async () => {
		if (args.owningProjectRoot !== undefined)
			await (await import('./execution.ts')).assertOwningExecutionConfig(args.store, args.owningProjectRoot)
		assertNotStopped()
	}
	await assertOwner()
	const { resume } = validateJson(
		verificationResumePipe,
		JSON.stringify({ resume: args.resume }),
		'Targeted verification continuation rejected',
	)
	const { assessment, report, binding, entries, initialSource } = await args.store.withSession(async () => {
		const assessment = await args.store.read(assessmentSchema, args.assessmentId)
		if (!assessment || assessment.role !== 'review')
			throw new Error('Targeted verification requires a persisted current review Assessment.')
		const report = parseWorkflowReport('review', JSON.stringify(assessment.report)) as ReviewReport
		if (
			args.report !== undefined &&
			JSON.stringify(parseWorkflowReport('review', JSON.stringify(args.report))) !== JSON.stringify(report)
		)
			throw new Error('Detached review report differs from the exact persisted Assessment report.')
		const already = await args.store.list(findingSchema)
		if (
			!resume &&
			report.targetedVerification.some((request) =>
				already.some(
					(entry) =>
						entry.changeId === assessment.changeId &&
						entry.operationId === assessment.operationId &&
						entry.id === request.findingId &&
						entry.disposition === 'verified',
				),
			)
		)
			throw new Error('Targeted Finding is already verified; no repeated Gate or disposition admission.')
		const currentSource = await observeCurrentAssessmentSource({
			store: args.store,
			assessmentId: assessment.id,
			git: args.git,
		})
		const binding = {
			candidateId: currentSource.bindings.candidate.id,
			revisionId: currentSource.bindings.operation.revisionId,
			sourceKey: currentSource.sourceKey,
			attemptId: currentSource.bindings.producerAttemptId,
		}
		// Context freshness already rejoins the current Change/Operation/Revision/latest Candidate and source/base receipt.
		if (
			args.verificationPlans.length !== report.targetedVerification.length ||
			args.verificationPlans.some(
				(plan) => !report.targetedVerification.some((item) => item.findingId === plan.findingId),
			) ||
			new Set(args.verificationPlans.map((plan) => plan.findingId)).size !== args.verificationPlans.length
		)
			throw new Error('Host verification plans must exactly cover persisted targeted-verification requests.')
		const repair = await (
			await import('./repair-bindings.ts')
		).readRepairFindingBinding(args.store, currentSource.bindings.operation)
		const entries = repair
			? (await listCurrentFindings({ store: args.store, changeId: assessment.changeId })).filter((entry) =>
					repair.binding.findingIds.includes(entry.finding.id),
				)
			: await listCurrentFindings({
					store: args.store,
					changeId: assessment.changeId,
					operationId: assessment.operationId,
				})
		return { assessment, report, binding, entries, initialSource: currentSource }
	})
	const byId = new Map(entries.map((entry) => [entry.finding.id, entry]))
	for (const disposition of report.dispositions) {
		if (!byId.has(disposition.findingId))
			throw new Error(`Review disposition references foreign or missing Finding '${disposition.findingId}'.`)
		if (disposition.disposition === 'not-applicable')
			throw new Error(
				`Finding '${disposition.findingId}' cannot be cleared as not-applicable by an agent report alone.`,
			)
		if (
			disposition.disposition === 'verified' &&
			!report.targetedVerification.some((item) => item.findingId === disposition.findingId)
		)
			throw new Error(
				`Finding '${disposition.findingId}' cannot be marked verified without an independently bound targeted verification.`,
			)
	}
	for (const request of report.targetedVerification) {
		const dispositions = report.dispositions.filter((item) => item.findingId === request.findingId)
		if (dispositions.length !== 1 || dispositions[0]!.disposition !== 'verified')
			throw new Error(
				`Finding '${request.findingId}' requires one verified disposition; unresolved review cannot be cleared by a Gate.`,
			)
	}
	const createdAt = (args.now ?? (() => new Date().toISOString()))()
	const admissions: VerificationAdmission[] = []
	for (const [index, item] of report.targetedVerification.entries()) {
		assertNotStopped()
		await assertOwner()
		const entry = byId.get(item.findingId)
		if (!entry) throw new Error(`Targeted verification references foreign or missing Finding '${item.findingId}'.`)
		if (
			entry.payload.candidateId !== binding.candidateId ||
			entry.payload.revisionId !== binding.revisionId ||
			entry.payload.sourceKey !== assessment.sourceKey
		) {
			const owner = await args.store.read(operationSchema, assessment.operationId)
			const repair =
				owner?.metadata.integratedRepair === true
					? await (
							await import('./repair-bindings.ts')
						).readRepairFindingBinding(args.store, owner, entry.finding)
					: null
			if (!repair) {
				const history = await args.store.readHistory(receiptSchema)
				const retained = history.filter(
					(row) =>
						row.kind === 'execution-retained-candidate-bound' &&
						row.payload.attemptId === binding.attemptId &&
						row.payload.findingId === entry.finding.id,
				)
				if (
					retained.length !== 1 ||
					retained[0]!.changeId !== assessment.changeId ||
					retained[0]!.operationId !== assessment.operationId ||
					retained[0]!.payload.candidateId !== entry.payload.candidateId ||
					retained[0]!.payload.retainedSourceKey !== entry.payload.sourceKey ||
					entry.payload.revisionId !== binding.revisionId
				)
					throw new Error(
						`Targeted verification Finding '${item.findingId}' is stale or not bound to this Assessment source.`,
					)
				const plan = history.find((row) => row.id === retained[0]!.payload.planId)
				const proof = validateJson(
					targetedReworkPlanPipe,
					JSON.stringify(plan?.payload),
					'Targeted rework plan rejected',
				)
				if (
					!plan ||
					plan.changeId !== assessment.changeId ||
					plan.operationId !== assessment.operationId ||
					proof.attemptId !== binding.attemptId ||
					proof.failure.id !== entry.finding.id
				)
					throw new Error('Targeted rework verification lacks its exact consumed Finding plan.')
			}
		}
		const plan = args.verificationPlans.find((requested) => requested.findingId === item.findingId)!
		if (entry.finding.disposition === 'verified') {
			// listCurrentFindings authenticated the complete historical chain in this
			// invocation. Rejoin the exact original Review and host phase, not another
			// Review's projection or a caller-supplied success/ref list.
			const proof = validateJson(
				dispositionProofPipe,
				JSON.stringify(entry.receipt.payload),
				'Completed targeted continuation proof rejected',
			)
			const gate = await args.store.read(gateSchema, proof.gateId)
			const config = await loadConfig(args.store.identity.projectRoot)
			if (
				!resume ||
				proof.assessmentId !== assessment.id ||
				proof.candidateId !== binding.candidateId ||
				proof.revisionId !== binding.revisionId ||
				proof.sourceKey !== binding.sourceKey ||
				gate?.step !== plan.phase ||
				JSON.stringify(gate.policy) !== JSON.stringify(config.config.work.gate) ||
				(plan.reuseGateId !== undefined && plan.reuseGateId !== proof.gateId)
			)
				throw new Error(
					'Completed targeted continuation differs from exact Review/source/phase/policy authority.',
				)
			assertNotStopped()
			admissions.push({ finding: entry.finding, receipt: entry.receipt })
			continue
		}
		const before =
			index === 0
				? initialSource
				: await observeCurrentAssessmentSource({
						store: args.store,
						assessmentId: assessment.id,
						git: args.git,
					})
		if (before.sourceKey !== assessment.sourceKey)
			throw new Error(
				`Targeted verification Finding '${entry.finding.id}' does not match its exact Assessment source.`,
			)
		assertNotStopped()
		await assertOwner()
		const gateResult = await runCandidateGates({
			candidateId: binding.candidateId,
			attemptId: binding.attemptId,
			step: plan.phase,
			projectRoot: args.store.identity.projectRoot,
			workspace: before.workspacePath,
			store: args.store,
			reuseGateId: plan.reuseGateId,
			signal: args.signal,
		})
		if (
			gateResult.stopRequested ||
			gateResult.gate.status !== 'passed' ||
			gateResult.outputAppendFailures.length !== 0
		)
			throw new Error(`Independent targeted verification requires a passed Gate for Finding '${item.findingId}'.`)
		const after = await observeCurrentAssessmentSource({
			store: args.store,
			assessmentId: assessment.id,
			git: args.git,
		})
		assertNotStopped()
		if (after.sourceKey !== before.sourceKey)
			throw new Error('Candidate source changed during targeted verification; finding remains unresolved.')
		const admitted = await args.store.withSession(async () => {
			assertNotStopped()
			await assertOwner()
			await requireSameAssessment(args.store, assessment)
			// The source observer rejoins current Change/Operation/Revision/Candidate and its unique stopped producer proof in this session.
			const currentSource = await observeCurrentAssessmentSource({
				store: args.store,
				assessmentId: assessment.id,
				git: args.git,
			})
			assertNotStopped()
			if (currentSource.sourceKey !== before.sourceKey)
				throw new Error('Candidate source changed before targeted verification disposition persistence.')
			const gateEvidence = await readCurrentGateEvidence({
				store: args.store,
				assessment,
				candidateId: binding.candidateId,
				attemptId: binding.attemptId,
				revisionId: binding.revisionId,
				sourceKey: before.sourceKey,
				baseSha: currentSource.bindings.candidate.baseSha,
				gateId: gateResult.gate.id,
				phase: plan.phase,
			})
			if (
				gateEvidence.execution.id !== gateResult.executionId ||
				JSON.stringify(gateEvidence.gate) !== JSON.stringify(gateResult.gate)
			)
				throw new Error('Targeted verification Gate result differs from its exact persisted proof.')
			if (gateEvidence.gate.status !== 'passed')
				throw new Error(`Independent targeted verification did not pass for Finding '${entry.finding.id}'.`)
			const verificationIds = [
				...new Set([...entry.finding.verificationRefs, gateEvidence.gate.id, gateEvidence.execution.id]),
			]
			if (item.evidenceRefs.some((reference) => !verificationIds.includes(reference)))
				throw new Error('Targeted verification references evidence outside its exact host-admitted Gate proof.')
			const receiptHistory = await args.store.readHistory(receiptSchema)
			const existingVerification = receiptHistory.some(
				(receipt) =>
					receipt.kind === 'finding-targeted-verification' &&
					receipt.changeId === assessment.changeId &&
					receipt.operationId === assessment.operationId &&
					receipt.payload.findingId === entry.finding.id &&
					receipt.payload.assessmentId === args.assessmentId,
			)
			if (existingVerification)
				throw new Error(
					`Targeted verification for Finding '${entry.finding.id}' was already admitted for this Assessment.`,
				)
			const verificationReceipt: ReceiptRecord = {
				id: randomUUID(),
				changeId: assessment.changeId,
				operationId: assessment.operationId,
				kind: 'finding-targeted-verification',
				sourceId: assessment.sourceKey,
				baseId: null,
				payload: {
					findingId: entry.finding.id,
					assessmentId: assessment.id,
					candidateId: binding.candidateId,
					revisionId: binding.revisionId,
					sourceKey: assessment.sourceKey,
					gateId: gateEvidence.gate.id,
					executionId: gateEvidence.execution.id,
					phase: plan.phase,
					rationale: item.rationale,
					summary: `Gate ${gateEvidence.gate.id} passed.`,
				},
				createdAt,
			}
			const dispositionReceipt: ReceiptRecord = {
				id: randomUUID(),
				changeId: assessment.changeId,
				operationId: assessment.operationId,
				kind: 'finding-disposition',
				sourceId: assessment.sourceKey,
				baseId: null,
				payload: {
					findingId: entry.finding.id,
					assessmentId: assessment.id,
					candidateId: binding.candidateId,
					revisionId: binding.revisionId,
					sourceKey: assessment.sourceKey,
					disposition: 'verified',
					verificationRefs: verificationIds,
					gateId: gateEvidence.gate.id,
					executionId: gateEvidence.execution.id,
				},
				createdAt,
			}
			const current = await args.store.read(findingSchema, entry.finding.id)
			if (!current || JSON.stringify(current) !== JSON.stringify(entry.finding))
				throw new Error(`Finding '${entry.finding.id}' changed while targeted verification was being admitted.`)
			// Same JSON session: immutable receiptHistory remains the exact current replay snapshot.
			if (
				receiptHistory.some(
					(row) =>
						row.kind === 'finding-targeted-verification' &&
						row.changeId === assessment.changeId &&
						row.operationId === assessment.operationId &&
						row.payload.findingId === current.id &&
						row.payload.assessmentId === assessment.id,
				)
			)
				throw new Error('Targeted verification was already admitted before the final disposition fence.')
			assertNotStopped()
			await assertOwner()
			await args.store.insertImmutable(receiptSchema, verificationReceipt)
			assertNotStopped()
			await args.store.insertImmutable(receiptSchema, dispositionReceipt)
			assertNotStopped()
			await args.store.appendReceiptAndTransition(
				findingSchema,
				current.id,
				{ disposition: current.disposition, verificationRefs: current.verificationRefs },
				{
					id: randomUUID(),
					changeId: current.changeId,
					operationId: current.operationId,
					kind: 'finding-projection-transition',
					sourceId: assessment.sourceKey,
					baseId: null,
					payload: { findingId: current.id, dispositionReceiptId: dispositionReceipt.id },
					createdAt,
				},
				() => ({ ...current, disposition: 'verified', verificationRefs: verificationIds, createdAt }),
			)
			const persistedFinding = await args.store.read(findingSchema, current.id)
			const persistedVerification = await args.store.read(receiptSchema, verificationReceipt.id)
			const persistedDisposition = await args.store.read(receiptSchema, dispositionReceipt.id)
			if (
				JSON.stringify(persistedFinding) !==
					JSON.stringify({
						...current,
						disposition: 'verified',
						verificationRefs: verificationIds,
						createdAt,
					}) ||
				JSON.stringify(persistedVerification) !== JSON.stringify(verificationReceipt) ||
				JSON.stringify(persistedDisposition) !== JSON.stringify(dispositionReceipt)
			)
				throw new Error('Targeted verification admission failed exact persistence readback.')
			await assertOwner()
			assertNotStopped()
			return { finding: persistedFinding!, receipt: dispositionReceipt }
		})
		admissions.push(admitted)
	}
	for (const disposition of report.dispositions) {
		if (
			disposition.disposition === 'verified' &&
			(!admissions.some((admission) => admission.finding.id === disposition.findingId) ||
				!report.targetedVerification.some((verification) => verification.findingId === disposition.findingId))
		)
			throw new Error(
				`Finding '${disposition.findingId}' cannot be marked verified without an independently bound targeted verification.`,
			)
	}
	await assertOwner()
	return admissions
}

async function readAssessmentReceipt(
	store: WorkflowStore,
	assessment: AssessmentRecord,
): Promise<{ candidateId: string; revisionId: string; sourceKey: string; attemptId: string }> {
	return store.withSession(() => readAssessmentReceiptInSession(store, assessment))
}

async function readAssessmentReceiptInSession(
	store: WorkflowStore,
	assessment: AssessmentRecord,
): Promise<{ candidateId: string; revisionId: string; sourceKey: string; attemptId: string }> {
	const receipts = await store.readReceiptKinds(['assessment-admitted'])
	const matches = receipts.filter(
		(receipt) =>
			receipt.kind === 'assessment-admitted' &&
			receipt.changeId === assessment.changeId &&
			receipt.operationId === assessment.operationId &&
			receipt.payload.assessmentId === assessment.id &&
			receipt.sourceId === receipt.payload.candidateSha &&
			receipt.baseId === receipt.payload.baseSha &&
			receipt.payload.sourceKey !== undefined &&
			receipt.payload.candidateId === assessment.candidateId &&
			receipt.payload.role === assessment.role &&
			receipt.payload.sourceKey === assessment.sourceKey &&
			JSON.stringify(receipt.payload.report) === JSON.stringify(assessment.report),
	)
	if (matches.length !== 1)
		throw new Error(`Assessment '${assessment.id}' has no unique source-bound admission Receipt.`)
	const receipt = matches[0]!
	const { candidateId, revisionId, sourceKey, executionId } = validateJson(
		assessmentReceiptBindingPipe,
		JSON.stringify(receipt.payload),
		'Assessment Receipt lacks host source/attempt binding',
	)
	const operation = await store.read(operationSchema, assessment.operationId)
	const [candidateAdmission, attempts] = await Promise.all([
		store
			.readReceiptKinds(['candidate-admitted'])
			.then((rows) =>
				rows.filter(
					(row) =>
						row.kind === 'candidate-admitted' &&
						row.changeId === assessment.changeId &&
						row.operationId === assessment.operationId &&
						row.payload.candidateId === candidateId &&
						row.sourceId === operation?.expectedSource &&
						row.baseId === operation?.expectedBase,
				),
			),
		store.list(attemptSchema),
	])
	if (candidateAdmission.length !== 1)
		throw new Error(`Assessment '${assessment.id}' lacks unique producer Candidate admission.`)
	const { attemptId } = validateJson(
		candidateAttemptIdentityPipe,
		JSON.stringify(candidateAdmission[0]!.payload),
		'Candidate admission lacks producer Attempt identity',
	)
	const attempt = attempts.find(
		(row) =>
			row.id === attemptId && row.operationId === assessment.operationId && row.changeId === assessment.changeId,
	)
	const execution = await store.read(executionSchema, executionId)
	if (
		!attempt ||
		!operation ||
		operation.attemptCount !== attempt.ordinal ||
		!execution ||
		execution.changeId !== assessment.changeId ||
		execution.operationId !== operation.id ||
		execution.revisionId !== revisionId ||
		execution.attempt !== attempt.ordinal ||
		execution.metadata.attemptId !== attempt.id ||
		execution.metadata.candidateId !== candidateId
	)
		throw new Error(`Assessment '${assessment.id}' has no consumed current producer Attempt/Execution binding.`)
	if (
		receipt.payload.candidateSha !== (await store.read(candidateSchema, assessment.candidateId))?.sourceSha ||
		sourceKey !== assessment.sourceKey
	)
		throw new Error(`Assessment '${assessment.id}' Receipt lacks host source/attempt binding.`)
	return { candidateId, revisionId, sourceKey, attemptId }
}

const gateAdmissionPipe = v.object({ admissible: v.boolean(), reason: v.nullable(v.string()) })
const streamEvidencePipe = v.object({
	chunkCount: v.number().pipe(v.int()).pipe(v.gte(0)),
	firstSequence: v.nullable(v.string()),
	lastSequence: v.nullable(v.string()),
	totalBytes: v.number().pipe(v.int()).pipe(v.gte(0)),
	retainedBytes: v.number().pipe(v.int()).pipe(v.gte(0)),
	complete: v.boolean(),
})

async function readCurrentGateEvidence(args: {
	store: WorkflowStore
	assessment: AssessmentRecord
	candidateId: string
	attemptId: string
	revisionId: string
	sourceKey: string
	baseSha: string | null
	gateId: string
	phase: GatePhase
}): Promise<{ gate: GateRecord; execution: ExecutionRecord }> {
	return args.store.withSession(() => readCurrentGateEvidenceInSession(args))
}

async function readCurrentGateEvidenceInSession(args: {
	store: WorkflowStore
	assessment: AssessmentRecord
	candidateId: string
	attemptId: string
	revisionId: string
	sourceKey: string
	baseSha: string | null
	gateId: string
	phase: GatePhase
}): Promise<{ gate: GateRecord; execution: ExecutionRecord }> {
	const [gates, executions, attempts, receipts, resources, candidates] = await Promise.all([
		args.store.readRecordsById(gateSchema, args.gateId),
		args.store.readGateExecutions(args.gateId),
		args.store.readRecordsById(attemptSchema, args.attemptId),
		args.store.readHistory(receiptSchema),
		args.store.list(resourceSchema),
		args.store.list(candidateSchema),
	])
	const gateRows = gates.filter((row) => row.id === args.gateId)
	const candidate = await args.store.read(candidateSchema, args.candidateId)
	const operation = candidate ? await args.store.read(operationSchema, candidate.operationId) : null
	const change = candidate ? await args.store.read(changeSchema, candidate.changeId) : null
	const attemptRows = attempts.filter(
		(row) =>
			row.id === args.attemptId &&
			row.changeId === args.assessment.changeId &&
			row.operationId === args.assessment.operationId,
	)
	if (
		gateRows.length !== 1 ||
		!candidate ||
		!operation ||
		!change ||
		attemptRows.length !== 1 ||
		candidate.id !== args.candidateId ||
		candidate.changeId !== args.assessment.changeId ||
		candidate.operationId !== args.assessment.operationId ||
		candidate.revisionId !== args.revisionId ||
		candidate.baseSha !== args.baseSha ||
		operation.revisionId !== args.revisionId ||
		operation.desiredControl !== 'running' ||
		operation.attemptCount !== attemptRows[0]!.ordinal ||
		change.closedAt !== null ||
		change.activeRevisionId !== args.revisionId
	)
		throw new Error('Targeted verification current candidate/change/operation/attempt binding is stale.')
	const siblings = candidates.filter((row) => row.changeId === change.id && row.operationId === operation.id)
	const newestAt = siblings.reduce((latest, row) => (row.createdAt > latest ? row.createdAt : latest), '')
	const newest = siblings.filter((row) => row.createdAt === newestAt)
	if (newest.length !== 1 || newest[0]!.id !== candidate.id)
		throw new Error('Targeted verification candidate is no longer uniquely current.')
	const gate = gateRows[0]!
	if (
		gate.changeId !== change.id ||
		gate.candidateId !== candidate.id ||
		gate.step !== args.phase ||
		gate.sourceKey !== args.sourceKey ||
		gate.baseSha !== candidate.baseSha ||
		gate.status !== 'passed' ||
		gate.policy.length === 0 ||
		gate.commands.length !== gate.policy.length
	)
		throw new Error('Targeted verification requires a passed Gate for the exact current source/base/phase.')
	const config = await loadConfig(args.store.identity.projectRoot)
	if (
		config.loaded[0]?.path !== pathForProject(config.projectRoot) ||
		JSON.stringify(config.config.work.gate) !== JSON.stringify(gate.policy)
	)
		throw new Error('Targeted verification Gate policy no longer matches the owning-project policy.')
	const executionsForGate = executions.filter((row) => row.metadata.gateId === gate.id)
	if (executionsForGate.length !== 1)
		throw new Error('Targeted verification Gate must link exactly one persisted Execution.')
	const execution = executionsForGate[0]!
	if (
		execution.id !== gate.commands[0]?.executionId ||
		execution.changeId !== change.id ||
		execution.operationId !== operation.id ||
		execution.revisionId !== args.revisionId ||
		execution.attempt !== attemptRows[0]!.ordinal ||
		execution.outcome !== 'passed' ||
		execution.metadata.candidateId !== candidate.id ||
		execution.metadata.attemptId !== args.attemptId ||
		execution.metadata.outcomeSnapshot !== 'passed' ||
		execution.metadata.sourceKey !== args.sourceKey ||
		execution.metadata.policySha256 !== createHash('sha256').update(JSON.stringify(gate.policy)).digest('hex')
	)
		throw new Error('Targeted verification Execution is not the exact successful Gate execution.')
	const finalAdmission = validateJson(
		gateAdmissionPipe,
		JSON.stringify(execution.metadata.finalAdmission),
		'Persisted Gate final admission rejected',
	)
	if (!finalAdmission.admissible || finalAdmission.reason !== null)
		throw new Error('Targeted verification Gate lacks positive final admission proof.')
	for (let index = 0; index < gate.policy.length; index += 1) {
		const command = gate.commands[index]!
		const stdout = validateJson(
			streamEvidencePipe,
			JSON.stringify(command.stdout),
			'Persisted Gate stdout evidence rejected',
		)
		const stderr = validateJson(
			streamEvidencePipe,
			JSON.stringify(command.stderr),
			'Persisted Gate stderr evidence rejected',
		)
		if (
			command.command !== gate.policy[index] ||
			command.executionId !== execution.id ||
			command.status !== 'passed' ||
			command.exitCode !== 0 ||
			command.sourceReadOnlyAdmissible !== true ||
			command.sourceBeforeKey !== args.sourceKey ||
			command.sourceAfterKey !== args.sourceKey ||
			command.sourceRefOrIndexChanged !== false ||
			!stdout.complete ||
			!stderr.complete ||
			validateJson(
				gateAppendFailuresPipe,
				JSON.stringify(command.outputAppendFailures),
				'Persisted Gate output append evidence rejected',
			).length !== 0
		)
			throw new Error(
				'Targeted verification Gate command evidence is failed, stale, incomplete, or out of policy order.',
			)
	}
	const terminal = receipts.filter(
		(row) =>
			row.kind === 'verification-gate-terminal' &&
			row.changeId === change.id &&
			row.operationId === operation.id &&
			row.payload.gateId === gate.id &&
			row.payload.executionId === execution.id,
	)
	const gateResources = resources.filter((row) => row.kind === 'verification-gate' && row.metadata.gateId === gate.id)
	if (terminal.length !== 1 || gateResources.length !== 1)
		throw new Error('Targeted verification Gate lacks its unique terminal receipt/resource pair.')
	const stop = terminal[0]!
	const resource = gateResources[0]!
	const claim = readWriterClaim(resource)
	if (claim) assertGateCommandHistory({ history: receipts, resource, claim, operation, commands: gate.commands })
	if (
		stop.sourceId !== operation.expectedSource ||
		stop.baseId !== operation.expectedBase ||
		stop.payload.resourceId !== resource.id ||
		stop.payload.candidateId !== candidate.id ||
		stop.payload.attemptId !== args.attemptId ||
		stop.payload.outcome !== 'passed' ||
		stop.payload.stdoutClosed !== true ||
		stop.payload.stderrClosed !== true ||
		stop.payload.outputPersistenceComplete !== true ||
		stop.payload.noChildLaunched !== false ||
		stop.payload.originalExitObserved !== true ||
		resource.state !== 'released' ||
		resource.executionId !== null ||
		resource.metadata.executionId !== execution.id ||
		resource.changeId !== change.id ||
		resource.operationId !== operation.id ||
		!claim ||
		claim.executionId !== execution.id ||
		claim.attemptId !== args.attemptId ||
		claim.phase !== 'stopped' ||
		claim.originalExitObserved !== true ||
		claim.stdoutClosed !== true ||
		claim.stderrClosed !== true ||
		claim.stopReceiptId !== stop.id ||
		claim.invocationId !== execution.metadata.invocationId ||
		claim.resourceId !== resource.id ||
		claim.revisionId !== args.revisionId ||
		stop.payload.invocationId !== claim.invocationId ||
		stop.payload.workspacePath !== resource.path ||
		claim.workspacePath !== resource.path ||
		stop.payload.destinationKey !== claim.destinationKey
	)
		throw new Error('Targeted verification Gate lacks exact child-stop/resource proof.')
	const chunks = await args.store.readOutputChunks(execution.id)
	for (const stream of ['stdout', 'stderr'] as const) {
		const rows = chunks.filter((chunk) => chunk.stream === stream)
		const summaries = gate.commands.map((command) =>
			validateJson(
				streamEvidencePipe,
				JSON.stringify(command[stream]),
				`Persisted Gate ${stream} summary rejected`,
			),
		)
		let offset = 0
		for (const summary of summaries) {
			const segment = rows.slice(offset, offset + summary.chunkCount)
			if (
				summary.retainedBytes !== summary.totalBytes ||
				segment.length !== summary.chunkCount ||
				(segment[0]?.sequence ?? null) !== summary.firstSequence ||
				(segment.at(-1)?.sequence ?? null) !== summary.lastSequence ||
				segment.reduce((sum, row) => sum + row.encodedBytes, 0) !== summary.totalBytes
			)
				throw new Error(`Targeted verification persisted ${stream} output is missing or inconsistent.`)
			offset += summary.chunkCount
		}
		if (
			offset !== rows.length ||
			rows.some(
				(row, index) =>
					row.sequence !== String(index + 1) || row.encodedBytes !== Buffer.byteLength(row.payload, 'utf8'),
			)
		)
			throw new Error(`Targeted verification persisted ${stream} output does not match exact command ranges.`)
	}
	if (chunks.some((row) => row.changeId !== change.id || row.executionId !== execution.id || row.stream === 'system'))
		throw new Error('Targeted verification Gate has foreign or unclassified persisted output.')
	return { gate, execution }
}

async function requireSameAssessment(store: WorkflowStore, expected: AssessmentRecord): Promise<void> {
	const current = await store.read(assessmentSchema, expected.id)
	if (!current || JSON.stringify(current) !== JSON.stringify(expected))
		throw new Error(`Assessment '${expected.id}' changed or became stale.`)
}

if (import.meta.vitest) {
	const { test, expect } = import.meta.vitest
	test('Finding payload schema rejects malformed severity and source bindings', () => {
		expect(() =>
			parseFindingPayload({
				title: 'one',
				detail: 'd',
				severity: 'unknown',
				paths: [],
				sourceKey: 's',
				candidateId: 'c',
				revisionId: 'r',
			}),
		).toThrow(/malformed/)
		expect(() =>
			parseFindingPayload({
				title: 'one',
				detail: 'd',
				severity: 'issue',
				paths: [],
				sourceKey: null,
				candidateId: 'c',
				revisionId: 'r',
			}),
		).toThrow(/malformed/)
	})
}
