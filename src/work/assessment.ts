import { createHash, randomUUID } from 'node:crypto'
import { lstat, readFile } from 'node:fs/promises'
import path from 'node:path'

import { v } from 'valleyed'

import { compareSourceObservations, sourceStateKey } from './candidate-source.ts'
import { executionTransportOutputPipe, producerTransportExemptions, readProducerTransportChain, type ProducerTransportChain } from './execution-transports.ts'
import { resolveActualExecutionWorkspaceBinding } from './execution.ts'
import { assertGateCommandHistory } from './gate-command-history.ts'
import { gatePhases } from './gate-phase.ts'
import { readWriterClaim } from './ownership.ts'
import { parseWorkflowReport, type WorkflowRoleReport } from './verdict.ts'
import type { WorkflowPromptRole } from '../prompts/load.ts'
import { assessmentSchema, attemptSchema, candidateSchema, changeSchema, executionSchema, feedbackSchema, gateSchema, operationSchema, pullRequestPipe, pullRequestSchema, receiptSchema, resourceSchema, revisionSchema, type AssessmentRecord, type CandidateRecord, type ChangeRecord, type ExecutionRecord, type FeedbackRecord, type OperationRecord, type PullRequestRecord, type ReceiptRecord, type ResourceRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GitOps, SourceStateObservation, SourceTransportExemption } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'

export type ReadOnlyAssessmentRole = Extract<WorkflowPromptRole, 'audit' | 'review' | 'classifier'>
export type AssessmentFindingContext = { id: string; version: string; title: string; detail: string; severity: 'blocker' | 'issue' | 'note'; paths: string[];
	sourceKey: string; candidateId: string; revisionId: string; originalReceiptId: string }
export type AssessmentContextSelection =
	| { kind: 'candidate' }
	| { kind: 'gate'; gateId: string; phase: string }
	| { kind: 'feedback'; feedback: Array<{ id: string; version: string }> }

export type AssessmentContextSnapshot = {
	schema: 'trowel.assessment-context.v1'
	role: ReadOnlyAssessmentRole
	changeId: string
	operationId: string
	candidateId: string
	revisionId: string
	candidateSha: string
	baseSha: string | null
	sourceKey: string
	findings?: AssessmentFindingContext[]
	scope: { kind: 'candidate' }
		| { kind: 'gate'; gateId: string; phase: string; gate: { changeId: string; operationId: string; candidateId: string; revisionId: string; sourceKey: string; baseSha: string | null; phase: string; status: string; policy: string[]; policyKey: string; inputKey: string; gateCreatedAt: string; executionId: string; executionOutcome: string } }
		| { kind: 'feedback'; feedback: Array<{ id: string; version: string; providerRepo: string; pullRequest: string; kind: string; externalId: string; state: string; content: string; updatedAt: string | null; processedAt: string | null; pullRequestBinding: PullRequestRecord }> }
}

export type AssessmentRoleInvocation = Readonly<{
	role: ReadOnlyAssessmentRole
	change: ChangeRecord
	operation: OperationRecord
	candidate: CandidateRecord
	resource: ResourceRecord
	source: SourceStateObservation
	baseSha: string | null
	assessmentContext: AssessmentContextSnapshot
	findings: Array<AssessmentFindingContext & { disposition: string; verificationRefs: string[] }>
}>
export type AssessmentRoleResult = { exitCode: number; raw: string | null }
export type AssessmentAdmission = { assessment: AssessmentRecord; receipt: ReceiptRecord; report: WorkflowRoleReport; sourceKey: string; context: AssessmentContextSnapshot; contextKey: string }

type OwnedAssessmentTransport = SourceTransportExemption & { finalSha256: string }

const ownedTransportPipe = v.object({
	path: v.string(),
	identity: v.object({ dev: v.number().pipe(v.int()).pipe(v.gte(0)), ino: v.number().pipe(v.int()).pipe(v.gte(0)) }),
	finalSha256: v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest')),
})
const nonemptyContextString = v.string().pipe(v.custom((value) => value.length > 0, 'must not be empty'))
const contextSelectionPipe = v.or([
	v.merge(v.record(v.in(['kind'] as const), v.any()), v.object({ kind: v.in(['candidate'] as const) })),
	v.merge(v.record(v.in(['kind', 'gateId', 'phase'] as const), v.any()), v.object({
		kind: v.in(['gate'] as const), gateId: nonemptyContextString, phase: v.in(gatePhases),
	})),
	v.merge(v.record(v.in(['kind', 'feedback'] as const), v.any()), v.object({
		kind: v.in(['feedback'] as const), feedback: v.array(v.merge(v.record(v.in(['id', 'version'] as const), v.any()),
			v.object({ id: nonemptyContextString, version: nonemptyContextString }))).pipe(v.custom((entries) => entries.length > 0, 'must select feedback')),
	})),
])
const contextHashPipe = v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest'))
const legacyAssessmentBindingPipe = v.object({ revisionId: nonemptyContextString, candidateSha: nonemptyContextString, baseSha: v.nullable(v.string()),
	role: v.in(['audit', 'review', 'classifier'] as const), candidateId: nonemptyContextString })
const legacyCandidateContextPipe = v.object({ candidateId: nonemptyContextString, revisionId: nonemptyContextString,
	candidateSha: nonemptyContextString, baseSha: v.nullable(v.string()), sourceKey: nonemptyContextString })
const hostTransportPipe = v.object({ path: v.string(), identity: v.object({ dev: v.number().pipe(v.int()).pipe(v.gte(0)), ino: v.number().pipe(v.int()).pipe(v.gte(0)) }), initialSha256: contextHashPipe })
const contextScopePipe = v.or([
	v.object({ kind: v.in(['candidate'] as const) }),
	v.object({ kind: v.in(['gate'] as const), gateId: v.string(), phase: v.in(gatePhases), gate: v.object({
		changeId: v.string(), operationId: v.string(), candidateId: v.string(), revisionId: v.string(), sourceKey: v.string(), baseSha: v.nullable(v.string()),
		phase: v.in(gatePhases), status: v.string(), policy: v.array(v.string()), policyKey: contextHashPipe, inputKey: v.string(), gateCreatedAt: v.string(), executionId: v.string(), executionOutcome: v.string(),
	}) }),
	v.object({ kind: v.in(['feedback'] as const), feedback: v.array(v.object({
		id: v.string(), version: v.string(), providerRepo: v.string(), pullRequest: v.string(), kind: v.string(), externalId: v.string(),
		state: v.string(), content: v.string(), updatedAt: v.nullable(v.string()), processedAt: v.nullable(v.string()),
		pullRequestBinding: pullRequestPipe,
	})) }),
])
const assessmentContextPipe = v.object({
	schema: v.in(['trowel.assessment-context.v1'] as const), role: v.in(['audit', 'review', 'classifier'] as const),
	changeId: v.string(), operationId: v.string(), candidateId: v.string(), revisionId: v.string(),
	candidateSha: v.string(), baseSha: v.nullable(v.string()), sourceKey: v.string(), scope: contextScopePipe,
	findings: v.optional(v.array(v.object({ id: v.string(), version: v.string(), title: v.string(), detail: v.string(),
		severity: v.in(['blocker', 'issue', 'note'] as const), paths: v.array(v.string()), sourceKey: v.string(), candidateId: v.string(), revisionId: v.string(), originalReceiptId: v.string() }))),
})

type CanonicalSelection = AssessmentContextSelection

function normalizeContextSelection(selection: AssessmentContextSelection | undefined): CanonicalSelection {
	const selected = validateJson(contextSelectionPipe, JSON.stringify(selection === undefined ? { kind: 'candidate' } : selection), 'Assessment context selection rejected')
	if (selected.kind !== 'feedback') return selected
	if (new Set(selected.feedback.map((entry) => entry.id)).size !== selected.feedback.length) throw new Error('Feedback assessment context cannot repeat a feedback ID.')
	return { kind: selected.kind, feedback: selected.feedback.sort((left, right) => left.id.localeCompare(right.id) || left.version.localeCompare(right.version)) }
}

function validateContextRole(role: ReadOnlyAssessmentRole, selection: CanonicalSelection): void {
	if (selection.kind === 'gate' && role !== 'classifier') throw new Error('Gate target context is reserved for the host-selected classifier role.')
	if (selection.kind === 'feedback' && role !== 'review') throw new Error('Feedback target context is reserved for the host-selected review role.')
}

function freezeAssessmentContext(context: AssessmentContextSnapshot): AssessmentContextSnapshot {
	if (context.findings) {
		for (const finding of context.findings) { Object.freeze(finding.paths); Object.freeze(finding) }
		Object.freeze(context.findings)
	}
	if (context.scope.kind === 'feedback') for (const item of context.scope.feedback) { Object.freeze(item.pullRequestBinding); Object.freeze(item) }
	if (context.scope.kind === 'feedback') Object.freeze(context.scope.feedback)
	if (context.scope.kind === 'gate') {
		Object.freeze(context.scope.gate.policy)
		Object.freeze(context.scope.gate)
	}
	Object.freeze(context.scope)
	return Object.freeze(context)
}

function assessmentContextKey(context: AssessmentContextSnapshot): string {
	const validated = validateJson(assessmentContextPipe, JSON.stringify(context), 'Assessment context snapshot rejected')
	return createHash('sha256').update(JSON.stringify(validated)).digest('hex')
}

function contextSelectionFromSnapshot(context: AssessmentContextSnapshot): CanonicalSelection {
	if (context.scope.kind === 'candidate') return { kind: 'candidate' }
	if (context.scope.kind === 'gate') return { kind: 'gate', gateId: context.scope.gateId, phase: context.scope.phase }
	return { kind: 'feedback', feedback: context.scope.feedback.map(({ id, version }) => ({ id, version })) }
}

async function resolveAssessmentContext(args: {
	store: WorkflowStore; role: ReadOnlyAssessmentRole; selection: CanonicalSelection; bindings: AssessmentBindings; sourceKey: string
}): Promise<AssessmentContextSnapshot> {
	return args.store.withSession(async () => (await resolveAssessmentContextInSession(args)).context)
}

async function resolveAssessmentContextInSession(args: {
	store: WorkflowStore; role: ReadOnlyAssessmentRole; selection: CanonicalSelection; bindings: AssessmentBindings; sourceKey: string
}) {
	const { bindings, selection, role } = args
	let scope: AssessmentContextSnapshot['scope']
	if (selection.kind === 'candidate') {
		scope = { kind: 'candidate' }
	} else if (selection.kind === 'gate') {
		const gate = await args.store.read(gateSchema, selection.gateId)
		if (!gate || gate.id !== selection.gateId || gate.changeId !== bindings.change.id || gate.candidateId !== bindings.candidate.id
			|| gate.step !== selection.phase || gate.sourceKey !== args.sourceKey || gate.baseSha !== bindings.candidate.baseSha)
			throw new Error('Selected Gate is missing, foreign, stale, or not bound to the exact Candidate/source/base/phase.')
		const executions = (await args.store.readHistory(executionSchema)).filter((row) => row.metadata.gateId === gate.id)
		if (executions.length !== 1) throw new Error('Selected Gate lacks exactly one persisted host Execution.')
		const execution = executions[0]!
		const history = await args.store.readHistory(receiptSchema)
		const terminal = history.filter((row) => row.kind === 'verification-gate-terminal' && row.changeId === gate.changeId
			&& row.operationId === bindings.operation.id && row.payload.gateId === gate.id && row.payload.executionId === execution.id)
		const resources = (await args.store.list(resourceSchema)).filter((row) => row.kind === 'verification-gate' && row.metadata.gateId === gate.id)
		if (terminal.length !== 1 || resources.length !== 1 || resources[0]!.state !== 'released' || resources[0]!.metadata.executionId !== execution.id
			|| resources[0]!.metadata.candidateId !== gate.candidateId || resources[0]!.metadata.revisionId !== bindings.operation.revisionId
			|| resources[0]!.metadata.attemptId !== execution.metadata.attemptId || execution.metadata.resourceId !== resources[0]!.id)
			throw new Error('Selected Gate lacks its exact persisted stopped Execution/resource/terminal context.')
		const claim = readWriterClaim(resources[0]!)
		if (claim) assertGateCommandHistory({ history, resource: resources[0]!, claim, operation: bindings.operation, commands: gate.commands })
		if (!claim || claim.phase !== 'stopped' || claim.stopReceiptId !== terminal[0]!.id || terminal[0]!.payload.resourceId !== resources[0]!.id
			|| claim.executionId !== execution.id || claim.resourceId !== resources[0]!.id || claim.attemptId !== execution.metadata.attemptId
			|| claim.revisionId !== bindings.operation.revisionId || claim.invocationId !== execution.metadata.invocationId
			|| claim.stdoutClosed !== true || claim.stderrClosed !== true || claim.originalExitObserved !== true
			|| terminal[0]!.payload.invocationId !== claim.invocationId || terminal[0]!.payload.workspacePath !== claim.workspacePath
			|| terminal[0]!.payload.outcome !== gate.status || terminal[0]!.payload.stdoutClosed !== true || terminal[0]!.payload.stderrClosed !== true
			|| terminal[0]!.payload.outputPersistenceComplete !== true || terminal[0]!.sourceId !== bindings.operation.expectedSource || terminal[0]!.baseId !== bindings.operation.expectedBase)
			throw new Error('Selected Gate terminal record does not exactly bind its stopped resource and persisted outcome.')
		const policyKey = createHash('sha256').update(JSON.stringify(gate.policy)).digest('hex')
		if (execution.changeId !== bindings.change.id || execution.operationId !== bindings.operation.id || execution.revisionId !== bindings.operation.revisionId
			|| execution.metadata.candidateId !== bindings.candidate.id || execution.metadata.sourceKey !== args.sourceKey || execution.metadata.inputKey !== gate.inputKey
			|| execution.metadata.policySha256 !== policyKey || execution.outcome !== gate.status || execution.metadata.outcomeSnapshot !== gate.status)
			throw new Error('Selected Gate Execution does not bind its exact Candidate/Operation/Revision/source/phase/policy/input outcome.')
		scope = { kind: 'gate', gateId: gate.id, phase: selection.phase, gate: {
			changeId: gate.changeId, operationId: bindings.operation.id, candidateId: gate.candidateId, revisionId: bindings.operation.revisionId,
			sourceKey: gate.sourceKey, baseSha: gate.baseSha, phase: selection.phase, status: gate.status, policy: [...gate.policy],
			policyKey, inputKey: gate.inputKey, gateCreatedAt: gate.createdAt, executionId: execution.id, executionOutcome: execution.outcome,
		} }
	} else {
		const feedbackRows = await args.store.readHistory(feedbackSchema)
		const pullRequests = await args.store.list(pullRequestSchema)
		const selected: FeedbackRecord[] = []
		const seenExternal = new Set<string>()
		for (const requested of selection.feedback) {
			const matches = feedbackRows.filter((row) => row.id === requested.id && row.version === requested.version)
			if (matches.length !== 1) throw new Error(`Selected Feedback '${requested.id}' version '${requested.version}' is missing or ambiguous.`)
			const row = matches[0]!
			if (row.changeId !== bindings.change.id || row.externalId.length === 0 || row.providerRepo.length === 0 || row.pullRequest.length === 0 || row.kind.length === 0)
				throw new Error(`Selected Feedback '${row.id}' has foreign or incomplete owning Change/external identity.`)
			const externalKey = JSON.stringify([row.providerRepo, row.pullRequest, row.kind, row.externalId])
			if (seenExternal.has(externalKey)) throw new Error(`Assessment cannot bind multiple versions of one stable external Feedback identity.`)
			seenExternal.add(externalKey)
			const ownerPullRequests = pullRequests.filter((pr) => pr.changeId === bindings.change.id && pr.providerRepo === row.providerRepo && pr.number === row.pullRequest)
			if (ownerPullRequests.length !== 1) throw new Error(`Selected Feedback '${row.id}' does not join exactly one owning Change PullRequest.`)
			const pr = ownerPullRequests[0]!
			if (pr.sourceBranch !== bindings.operation.sourceRef?.replace(/^refs\/heads\//, '')
				|| pr.destinationBranch !== bindings.operation.destinationRef?.replace(/^refs\/heads\//, '')
				|| pr.observedHead !== bindings.candidate.sourceSha || pr.observedBase !== bindings.candidate.baseSha
				|| (bindings.operation.kind === 'sliceImplement' ? bindings.operation.sliceIds.length !== 1 || pr.sliceId !== bindings.operation.sliceIds[0]
					: pr.sliceId !== null))
				throw new Error('Feedback PullRequest does not bind the selected Operation/Candidate source/base/Slice scope.')
			const sameExternal = feedbackRows.filter((candidate) => candidate.changeId === row.changeId && candidate.providerRepo === row.providerRepo
				&& candidate.pullRequest === row.pullRequest && candidate.kind === row.kind && candidate.externalId === row.externalId)
			if (sameExternal.length > 1) {
				if (sameExternal.some((candidate) => candidate.updatedAt === null)) throw new Error(`Selected Feedback '${row.id}' has ambiguous version freshness.`)
				const latestAt = sameExternal.reduce((latest, candidate) => candidate.updatedAt! > latest ? candidate.updatedAt! : latest, '')
				const latest = sameExternal.filter((candidate) => candidate.updatedAt === latestAt)
				if (latest.length !== 1 || latest[0]!.id !== row.id || latest[0]!.version !== row.version)
					throw new Error(`Selected Feedback '${row.id}' version is stale or ambiguous for its stable external identity.`)
			}
			selected.push(row)
		}
		scope = { kind: 'feedback', feedback: selected.map((row) => ({ id: row.id, version: row.version, providerRepo: row.providerRepo,
			pullRequest: row.pullRequest, kind: row.kind, externalId: row.externalId, state: row.state, content: row.content,
			updatedAt: row.updatedAt, processedAt: row.processedAt,
			pullRequestBinding: pullRequests.find((pr) => pr.changeId === row.changeId && pr.providerRepo === row.providerRepo && pr.number === row.pullRequest)! })) }
	}
	let findings: AssessmentFindingContext[] | undefined
	let findingEntries: import('./findings.ts').FindingEntry[] = []
	if (role === 'review') {
		const { listCurrentFindings } = await import('./findings.ts')
		const entries = await listCurrentFindings({ store: args.store, changeId: bindings.change.id, operationId: bindings.operation.id })
		findingEntries = entries
		const receipts = await args.store.readHistory(receiptSchema)
		findings = entries.map(({ finding, payload }) => ({ id: finding.id, version: finding.version, ...payload,
			originalReceiptId: receipts.find((row) => row.kind === 'finding-recorded' && row.payload.findingId === finding.id)!.id }))
			.sort((left, right) => left.id.localeCompare(right.id))
	}
	const context: AssessmentContextSnapshot = {
		schema: 'trowel.assessment-context.v1', role, changeId: bindings.change.id, operationId: bindings.operation.id,
		candidateId: bindings.candidate.id, revisionId: bindings.operation.revisionId, candidateSha: bindings.candidate.sourceSha,
		baseSha: bindings.candidate.baseSha, sourceKey: args.sourceKey, scope, ...(findings ? { findings } : {}),
	}
	if (context.scope.kind === 'gate' && context.scope.phase !== context.scope.gate.phase) throw new Error('Persisted Gate phase differs from the selected phase.')
	if (context.scope.kind === 'feedback') context.scope.feedback.sort((left, right) => left.id.localeCompare(right.id) || left.version.localeCompare(right.version))
	return { context, findingEntries }
}

export function validatePersistedAssessmentContext(payload: ReceiptRecord['payload'], assessment: AssessmentRecord): { context: AssessmentContextSnapshot; contextKey: string } {
	if (payload.context === undefined && payload.contextKey === undefined) {
		// Receipts predating context binding remain candidate-wide only; never infer targeted authority.
		const fields = validateJson(legacyAssessmentBindingPipe, JSON.stringify(payload), `Assessment '${assessment.id}' has missing/foreign context binding; targeted context is never synthesized`)
		if (fields.role !== assessment.role || fields.candidateId !== assessment.candidateId)
			throw new Error(`Assessment '${assessment.id}' has foreign legacy candidate binding.`)
		const legacy = freezeAssessmentContext({ schema: 'trowel.assessment-context.v1', role: fields.role,
			changeId: assessment.changeId, operationId: assessment.operationId, candidateId: assessment.candidateId,
			revisionId: fields.revisionId, candidateSha: fields.candidateSha, baseSha: fields.baseSha,
			sourceKey: assessment.sourceKey, scope: { kind: 'candidate' } })
		return { context: legacy, contextKey: assessmentContextKey(legacy) }
	}
	if (payload.context === undefined || payload.contextKey === undefined)
		throw new Error(`Assessment '${assessment.id}' persisted context snapshot/key is incomplete; refusing downstream authority.`)
	const context = freezeAssessmentContext(validateJson(assessmentContextPipe, JSON.stringify(payload.context), 'Persisted Assessment context rejected'))
	const contextKey = validateJson(contextHashPipe, JSON.stringify(payload.contextKey), 'Persisted Assessment context key rejected')
	if (assessmentContextKey(context) !== contextKey || context.changeId !== assessment.changeId || context.operationId !== assessment.operationId
		|| context.candidateId !== assessment.candidateId || context.role !== assessment.role || context.sourceKey !== assessment.sourceKey
		|| context.candidateSha !== payload.candidateSha || context.baseSha !== payload.baseSha || context.revisionId !== payload.revisionId
		|| payload.candidateId !== assessment.candidateId || payload.role !== assessment.role || payload.sourceKey !== assessment.sourceKey)
		throw new Error(`Assessment '${assessment.id}' persisted context does not bind its exact host Assessment/Receipt.`)
	return { context, contextKey }
}

function hasAssessmentContext(receipts: ReceiptRecord[], args: { changeId: string; operationId: string; candidateId: string; role: ReadOnlyAssessmentRole; }, contextKey: string): boolean {
	return receipts.some((receipt) => {
		if (receipt.kind !== 'assessment-admitted' || receipt.changeId !== args.changeId || receipt.operationId !== args.operationId
			|| receipt.payload.candidateId !== args.candidateId || receipt.payload.role !== args.role) return false
		if (receipt.payload.contextKey === undefined) return contextKey === assessmentContextKeyForLegacyReceipt(receipt, args)
		try { return validateJson(contextHashPipe, JSON.stringify(receipt.payload.contextKey), 'Persisted Assessment context key rejected') === contextKey }
		catch { throw new Error('Persisted Assessment context key is malformed; refusing duplicate admission.') }
	})
}

function assessmentContextKeyForLegacyReceipt(receipt: ReceiptRecord, args: { role: ReadOnlyAssessmentRole }): string {
	if (receipt.payload.context !== undefined) throw new Error('Persisted Assessment context key is missing for a targeted context.')
	const fields = validateJson(legacyCandidateContextPipe, JSON.stringify(receipt.payload), 'Persisted legacy candidate-scope context rejected')
	if (receipt.operationId === null) throw new Error('Persisted Assessment has no owning Operation.')
	const legacy = freezeAssessmentContext({ schema: 'trowel.assessment-context.v1', role: args.role, changeId: receipt.changeId,
		operationId: receipt.operationId, ...fields, scope: { kind: 'candidate' } })
	return assessmentContextKey(legacy)
}


export async function runReadOnlyAssessment(args: {
	store: WorkflowStore
	git: GitOps
	changeId: string
	operationId: string
	candidateId: string
	resourceId: string
	role: ReadOnlyAssessmentRole
	workspacePath: string
	/** Select exact host-owned target records; omission is candidate-wide scope. */
	context?: AssessmentContextSelection
	runRole(invocation: AssessmentRoleInvocation): Promise<AssessmentRoleResult>
	now?: () => string
	signal?: AbortSignal
}): Promise<AssessmentAdmission> {
	const assertNotAborted = () => { if (args.signal?.aborted) throw new Error('Read-only assessment invocation aborted; report not admitted.') }
	assertNotAborted()
	const now = args.now ?? (() => new Date().toISOString())
	if (!args.git.observeSourceState) throw new Error('GitOps source observation is unavailable; refusing read-only assessment.')
	const requestedContext = normalizeContextSelection(args.context)
	validateContextRole(args.role, requestedContext)
	const { beforeRecords, transport, exemptions, before, context, contextKey, invocationFindings } = await args.store.withSession(async () => {
		const beforeRecords = await readCurrentBindings({ ...args, transport: undefined })
		const transport = beforeRecords.transport
		const exemptions = assessmentTransportExemptions(beforeRecords)
		const before = await args.git.observeSourceState!(args.workspacePath, exemptions)
		await assertCandidateSource(args.store, args.git, args.workspacePath, beforeRecords, before)
		// One live reader admission per locked boundary supplies immutable context
		// and detached current disposition. Nothing survives this boundary as authority.
		const resolved = await resolveAssessmentContextInSession({ store: args.store, role: args.role, selection: requestedContext, bindings: beforeRecords, sourceKey: sourceStateKey(before) })
		const context = freezeAssessmentContext(resolved.context)
		const contextKey = assessmentContextKey(context)
		const existingAssessmentReceipts = await args.store.readHistory(receiptSchema)
		if (hasAssessmentContext(existingAssessmentReceipts, args, contextKey))
			throw new Error(`An identical ${args.role} assessment already exists for the exact current context; refusing duplicate admission.`)
		const invocationFindings = resolved.findingEntries
		return { beforeRecords, transport, exemptions, before, context, contextKey,
			invocationFindings: (context.findings ?? []).map((item) => ({ ...item,
				disposition: invocationFindings.find((row) => row.finding.id === item.id)!.finding.disposition,
				verificationRefs: invocationFindings.find((row) => row.finding.id === item.id)!.finding.verificationRefs })) }
	})

	assertNotAborted()
	if (requestedContext.kind === 'gate') {
		await args.store.withSession(async () => {
			const current = await readCurrentBindings({ ...args, transport })
			assertSameBindings(beforeRecords, current)
			const resolved = freezeAssessmentContext((await resolveAssessmentContextInSession({ store: args.store, role: args.role,
				selection: requestedContext, bindings: current, sourceKey: sourceStateKey(before) })).context)
			if (assessmentContextKey(resolved) !== contextKey) throw new Error('Gate context advanced before role dispatch.')
		})
		assertNotAborted()
	}
	const response = await args.runRole({
		role: args.role,
		change: beforeRecords.change,
		operation: beforeRecords.operation,
		candidate: beforeRecords.candidate,
		resource: beforeRecords.resource,
		source: before,
		baseSha: beforeRecords.candidate.baseSha,
		assessmentContext: context,
		findings: structuredClone(invocationFindings),
	})
	assertNotAborted()
	if (!response || !Number.isInteger(response.exitCode) || response.exitCode !== 0) throw new Error(`Read-only ${args.role} execution did not exit successfully (${String(response?.exitCode)}); report not admitted.`)
	if (response.raw === null) throw new Error(`Read-only ${args.role} report is missing; report not admitted.`)
	const report = parseWorkflowReport(args.role, response.raw)

	const after = await args.git.observeSourceState(args.workspacePath, exemptions)
	const comparison = compareSourceObservations(before, after, 'readonly')
	if (!comparison.readOnlyAdmissible) throw new Error(`Read-only ${args.role} changed source, index, refs, or ignored files; report refused. Changed paths: ${comparison.changedPaths.join(', ') || '(index/ref/ignored state)'}. Source is preserved.`)
	if (comparison.beforeKey !== comparison.afterKey) throw new Error(`Read-only ${args.role} source observation changed; report refused. Source is preserved.`)
	const sourceKey = sourceStateKey(before)
	const assessmentId = randomUUID()
	const receiptId = randomUUID()
	const createdAt = now()
	const assessment: AssessmentRecord = {
		id: assessmentId,
		changeId: args.changeId,
		operationId: args.operationId,
		candidateId: args.candidateId,
		role: args.role,
		report,
		sourceKey,
		createdAt,
	}
	const receipt: ReceiptRecord = {
		id: receiptId,
		changeId: args.changeId,
		operationId: args.operationId,
		kind: 'assessment-admitted',
		sourceId: beforeRecords.candidate.sourceSha,
		baseId: beforeRecords.candidate.baseSha,
		payload: {
			assessmentId,
			candidateId: args.candidateId,
			candidateSha: beforeRecords.candidate.sourceSha,
			executionId: beforeRecords.execution.id,
			transport: beforeRecords.transport,
			...(beforeRecords.chain ? { transportChainKey: beforeRecords.chain.key, transports: beforeRecords.chain.transports } : {}),
			role: args.role,
			revisionId: beforeRecords.operation.revisionId,
			resourceId: args.resourceId,
			workspacePath: args.workspacePath,
			sourceKey,
			context,
			contextKey,
			sourceBefore: before,
			sourceAfter: after,
			baseSha: beforeRecords.candidate.baseSha,
			report,
		},
		createdAt,
	}

	await args.store.withSession(async () => {
		const persistedBindings = await readCurrentBindings({ ...args, transport })
		assertSameBindings(beforeRecords, persistedBindings)
		const persistedSource = await args.git.observeSourceState!(args.workspacePath, exemptions)
		if (sourceStateKey(persistedSource) !== sourceKey) throw new Error('Source or current workflow binding advanced before Assessment persistence; refusing admission.')
		await assertCandidateSource(args.store, args.git, args.workspacePath, persistedBindings, persistedSource)
		const resolved = await resolveAssessmentContextInSession({ store: args.store, role: args.role, selection: requestedContext, bindings: persistedBindings, sourceKey: sourceStateKey(persistedSource) })
		const persistedContext = freezeAssessmentContext(resolved.context)
		if (args.role === 'review' && invocationFindings.some((item) => !resolved.findingEntries.some(({ finding }) => finding.id === item.id
			&& finding.disposition === item.disposition && JSON.stringify(finding.verificationRefs) === JSON.stringify(item.verificationRefs))))
			throw new Error('Reviewer Finding disposition changed during execution; report not admitted.')
		if (assessmentContextKey(persistedContext) !== contextKey || JSON.stringify(persistedContext) !== JSON.stringify(context)) throw new Error('Assessment target context changed during read-only execution before final receipt insertion; report refused.')
		const persistedReceipts = await args.store.readHistory(receiptSchema)
		if (persistedReceipts.some((record) => record.id === receipt.id) || hasAssessmentContext(persistedReceipts, args, contextKey))
			throw new Error(`An identical ${args.role} assessment is already persisted for the exact current context.`)
		assertNotAborted()
		await args.store.insertImmutable(receiptSchema, receipt)
		await args.store.insertImmutable(assessmentSchema, assessment)
		const persistedAssessment = await args.store.read(assessmentSchema, assessment.id)
		const persistedReceipt = await args.store.read(receiptSchema, receipt.id)
		if (JSON.stringify(persistedAssessment) !== JSON.stringify(assessment) || JSON.stringify(persistedReceipt) !== JSON.stringify(receipt)) throw new Error('Assessment and receipt persistence did not read back exactly.')
		assertNotAborted()
	})
	return { assessment, receipt, report, sourceKey, context, contextKey }
}

export type AssessmentBindings = { change: ChangeRecord; operation: OperationRecord; candidate: CandidateRecord; resource: ResourceRecord; execution: ExecutionRecord; transport: OwnedAssessmentTransport | null; chain?: ProducerTransportChain; producerCandidateReceipt: ReceiptRecord; producerTerminalReceipt: ReceiptRecord; producerAttemptId: string; producerAttemptOrdinal: string }

export type CurrentAssessmentSource = { assessment: AssessmentRecord; bindings: AssessmentBindings; workspacePath: string; source: SourceStateObservation; sourceKey: string; context: AssessmentContextSnapshot; contextKey: string }

/** Re-read host-owned assessment bindings and the exact current Git Candidate source. */
/** Exact host-created launch exception; never changes the admitted assessment context. */
export type AssessmentHostLaunch = { resourceId: string; executionId: string; attemptId: string; planId: string; transport: SourceTransportExemption & { initialSha256: string } }
const hostLaunchPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe, executionId: executionSchema.fields.id.pipe,
	attemptId: executionSchema.fields.id.pipe, planId: receiptSchema.fields.id.pipe,
	transport: v.object({ path: v.string(), executionId: executionSchema.fields.id.pipe,
		identity: v.object({ dev: v.number().pipe(v.int()).pipe(v.gte(0)), ino: v.number().pipe(v.int()).pipe(v.gte(0)) }), initialSha256: contextHashPipe }),
})

export async function observeCurrentAssessmentSource(args: { store: WorkflowStore; assessmentId: string; git: GitOps; hostLaunch?: AssessmentHostLaunch }): Promise<CurrentAssessmentSource> {
	return withGitReadController(() => args.store.withSession(() => observeCurrentAssessmentSourceInSession(args)))
}

async function observeCurrentAssessmentSourceInSession(args: { store: WorkflowStore; assessmentId: string; git: GitOps; hostLaunch?: AssessmentHostLaunch }): Promise<CurrentAssessmentSource> {
	const assessment = await args.store.read(assessmentSchema, args.assessmentId)
	if (!assessment) throw new Error(`Assessment '${args.assessmentId}' is missing.`)
	const receipts = await args.store.readHistory(receiptSchema)
	const admissionRows = receipts.filter((receipt) => receipt.kind === 'assessment-admitted' && receipt.changeId === assessment.changeId
		&& receipt.operationId === assessment.operationId && receipt.payload.assessmentId === assessment.id && receipt.payload.role === assessment.role
		&& receipt.payload.candidateId === assessment.candidateId && receipt.payload.sourceKey === assessment.sourceKey
		&& receipt.sourceId === receipt.payload.candidateSha && receipt.baseId === receipt.payload.baseSha
		&& JSON.stringify(receipt.payload.report) === JSON.stringify(assessment.report))
	if (admissionRows.length !== 1) throw new Error(`Assessment '${assessment.id}' lacks its unique exact host admission receipt.`)
	const admission = admissionRows[0]!
	const { context, contextKey } = validatePersistedAssessmentContext(admission.payload, assessment)
	const workspacePath = admission.payload.workspacePath
	const resourceId = admission.payload.resourceId
	if (typeof workspacePath !== 'string' || typeof resourceId !== 'string') throw new Error(`Assessment '${assessment.id}' lacks host workspace/resource binding.`)
	if (context.schema !== 'trowel.assessment-context.v1' || context.candidateId !== assessment.candidateId || context.sourceKey !== assessment.sourceKey)
		throw new Error(`Assessment '${assessment.id}' context no longer binds its exact Candidate/source.`)
	const bindings = await readCurrentBindings({ store: args.store, changeId: assessment.changeId, operationId: assessment.operationId,
		candidateId: assessment.candidateId, resourceId, workspacePath, transport: undefined })
	if (bindings.candidate.sourceSha !== admission.sourceId || bindings.candidate.baseSha !== admission.baseId)
		throw new Error(`Assessment '${assessment.id}' Change/Operation/Candidate binding is stale.`)
	if (!args.git.observeSourceState) throw new Error('GitOps source observation is unavailable; refusing current assessment source binding.')
	if (bindings.chain && (admission.payload.transportChainKey !== undefined || admission.payload.transports !== undefined)
		&& (admission.payload.transportChainKey !== bindings.chain.key
		|| JSON.stringify(admission.payload.transports) !== JSON.stringify(bindings.chain.transports)))
		throw new Error('Assessment admission canonical producer chain no longer matches independently joined history.')
	const exemptions = assessmentTransportExemptions(bindings)
	const hostLaunch = args.hostLaunch === undefined ? null : validateJson(hostLaunchPipe, JSON.stringify(args.hostLaunch), 'Assessment host launch rejected')
	if (hostLaunch) await assertExactHostLaunch(args.store, hostLaunch, assessment, bindings, receipts)
	const observed = await args.git.observeSourceState(workspacePath, [...exemptions, ...(hostLaunch ? [hostLaunch.transport] : [])])
	// The added transport is not part of the historical Candidate observation. Its
	// claim and initial bytes were verified independently; remove only that entry.
	const source = hostLaunch ? { ...observed, transportExemptions: observed.transportExemptions.filter((item) => item.executionId !== hostLaunch.executionId) } : observed
	await assertCandidateSource(args.store, args.git, workspacePath, bindings, source)
	const sourceKey = sourceStateKey(source)
	if (sourceKey !== assessment.sourceKey) throw new Error(`Assessment '${assessment.id}' Candidate source advanced; current verification is refused.`)
	const currentContext = await resolveAssessmentContext({ store: args.store, role: assessment.role as ReadOnlyAssessmentRole,
		selection: contextSelectionFromSnapshot(context), bindings, sourceKey })
	if (assessmentContextKey(currentContext) !== contextKey || JSON.stringify(currentContext) !== JSON.stringify(context))
		throw new Error(`Assessment '${assessment.id}' target context is stale, foreign, or changed; downstream authority is refused.`)
	return { assessment, bindings, workspacePath, source, sourceKey, context: currentContext, contextKey }
}

const retainedHostEntryPipe = v.object({
	planId: receiptSchema.fields.id.pipe, attemptId: attemptSchema.fields.id.pipe, episodeId: receiptSchema.fields.id.pipe,
	assessmentId: assessmentSchema.fields.id.pipe, candidateId: candidateSchema.fields.id.pipe,
	producerResourceId: resourceSchema.fields.id.pipe, executionId: executionSchema.fields.id.pipe, resourceId: resourceSchema.fields.id.pipe,
	invocationId: resourceSchema.fields.id.pipe, retainedSourceSha: candidateSchema.fields.sourceSha.pipe, retainedSourceKey: contextHashPipe,
})
const hostClaimPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe, operationId: operationSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe, invocationId: resourceSchema.fields.id.pipe,
	attemptId: executionSchema.fields.id.pipe, revisionId: operationSchema.fields.revisionId.pipe,
	workspacePath: v.string(), destinationKey: v.string(), phase: v.in(['running'] as const),
})
async function assertExactHostLaunch(store: WorkflowStore, launch: AssessmentHostLaunch, assessment: AssessmentRecord, bindings: AssessmentBindings, receipts: ReceiptRecord[]): Promise<void> {
	const resource = await store.read(resourceSchema, launch.resourceId)
	const attempt = await store.read(attemptSchema, launch.attemptId)
	if (!resource || !attempt) throw new Error('Assessment host launch has no exact reserved Resource/Attempt.')
	const claim = validateJson(hostClaimPipe, JSON.stringify(resource.metadata.claim), 'Assessment host launch claim rejected')
	const transport = validateJson(hostTransportPipe, JSON.stringify(resource.metadata.transport), 'Assessment host transport rejected')
	const entries = receipts.filter((row) => row.kind === 'execution-retained-candidate-bound' && row.payload.planId === launch.planId && row.payload.attemptId === launch.attemptId)
	const launches = receipts.filter((row) => row.kind === 'execution-launch-claimed' && row.payload.resourceId === launch.resourceId && row.payload.executionId === launch.executionId)
	if (entries.length !== 1 || launches.length !== 1) throw new Error('Assessment host launch has ambiguous entry/launch receipts.')
	const entry = validateJson(retainedHostEntryPipe, JSON.stringify(entries[0]!.payload), 'Assessment retained host entry rejected')
	if (entry.retainedSourceSha !== bindings.candidate.sourceSha || entry.retainedSourceKey !== assessment.sourceKey
		|| entry.invocationId !== claim.invocationId || entries[0]!.changeId !== assessment.changeId || entries[0]!.operationId !== assessment.operationId
		|| entries[0]!.sourceId !== bindings.operation.expectedSource || entries[0]!.baseId !== bindings.operation.expectedBase
		|| launches[0]!.changeId !== assessment.changeId || launches[0]!.operationId !== assessment.operationId)
		throw new Error('Assessment host entry has foreign original admission/source bindings.')
	if (resource.state !== 'active' || resource.executionId !== launch.executionId
		|| resource.changeId !== assessment.changeId || resource.operationId !== assessment.operationId || resource.path !== bindings.resource.path
		|| resource.branch !== bindings.resource.branch || claim.resourceId !== resource.id || claim.executionId !== launch.executionId
		|| claim.operationId !== assessment.operationId || claim.attemptId !== attempt.id || claim.revisionId !== bindings.operation.revisionId
		|| claim.invocationId !== resource.ownerInvocationId || claim.workspacePath !== resource.path || claim.destinationKey !== resource.metadata.destinationKey
		|| entry.planId !== launch.planId || entry.attemptId !== attempt.id
		|| attempt.changeId !== assessment.changeId || attempt.operationId !== assessment.operationId
		|| attempt.ordinal !== bindings.operation.attemptCount || (attempt.recoveryEpisodeId ?? attempt.reworkEpisodeId) !== entry.episodeId
		|| entry.assessmentId !== assessment.id || entry.candidateId !== bindings.candidate.id
		|| entry.producerResourceId !== bindings.resource.id || entry.executionId !== launch.executionId
		|| entry.resourceId !== launch.resourceId || launches[0]!.payload.attemptId !== attempt.id
		|| launches[0]!.payload.invocationId !== claim.invocationId || launches[0]!.sourceId !== bindings.operation.expectedSource
		|| launches[0]!.baseId !== bindings.operation.expectedBase || launch.transport.executionId !== launch.executionId
		|| transport.initialSha256 !== launch.transport.initialSha256 || transport.path !== launch.transport.path || JSON.stringify(transport.identity) !== JSON.stringify(launch.transport.identity)
		|| path.dirname(transport.path) !== path.join(resource.path, '.trowel', 'executions', launch.executionId) || path.resolve(transport.path) !== transport.path)
		throw new Error('Assessment host launch differs from its exact retained entry, consumed Attempt, launch claim or owned transport.')
	const info = await lstat(transport.path)
	if (!info.isFile() || info.isSymbolicLink() || info.dev !== transport.identity.dev || info.ino !== transport.identity.ino
		|| createHash('sha256').update(await readFile(transport.path)).digest('hex') !== launch.transport.initialSha256)
		throw new Error('Assessment host launch transport identity or initial bytes changed.')
}

export async function validateAssessmentContextFreshness(args: { store: WorkflowStore; assessment: AssessmentRecord }): Promise<{ context: AssessmentContextSnapshot; contextKey: string }> {
	return args.store.withSession(async () => {
		const current = await args.store.read(assessmentSchema, args.assessment.id)
		if (!current || JSON.stringify(current) !== JSON.stringify(args.assessment)) throw new Error(`Assessment '${args.assessment.id}' changed before context validation.`)
		const rows = (await args.store.readHistory(receiptSchema)).filter((receipt) => receipt.kind === 'assessment-admitted' && receipt.changeId === current.changeId
			&& receipt.operationId === current.operationId && receipt.payload.assessmentId === current.id && receipt.payload.role === current.role
			&& receipt.payload.candidateId === current.candidateId && receipt.payload.sourceKey === current.sourceKey
			&& receipt.sourceId === receipt.payload.candidateSha && receipt.baseId === receipt.payload.baseSha
			&& JSON.stringify(receipt.payload.report) === JSON.stringify(current.report))
		if (rows.length !== 1) throw new Error(`Assessment '${current.id}' lacks one exact receipt before current target validation.`)
		const receipt = rows[0]!
		const { context, contextKey } = validatePersistedAssessmentContext(receipt.payload, current)
		const { workspacePath, resourceId } = receipt.payload
		if (typeof workspacePath !== 'string' || typeof resourceId !== 'string') throw new Error(`Assessment '${current.id}' lacks host workspace/resource binding.`)
		const bindings = await readCurrentBindings({ store: args.store, changeId: current.changeId, operationId: current.operationId,
			candidateId: current.candidateId, resourceId, workspacePath, transport: undefined })
		if (bindings.candidate.sourceSha !== receipt.sourceId || bindings.candidate.baseSha !== receipt.baseId)
			throw new Error(`Assessment '${current.id}' source/base binding is stale.`)
		const resolved = freezeAssessmentContext(await resolveAssessmentContext({ store: args.store, role: current.role as ReadOnlyAssessmentRole,
			selection: contextSelectionFromSnapshot(context), bindings, sourceKey: current.sourceKey }))
		if (assessmentContextKey(resolved) !== contextKey || JSON.stringify(resolved) !== JSON.stringify(context))
			throw new Error(`Assessment '${current.id}' target context is stale, foreign, or changed; downstream authority is refused.`)
		return { context, contextKey }
	})
}

async function readCurrentBindings(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	candidateId: string
	resourceId: string
	workspacePath: string
	transport: OwnedAssessmentTransport | null | undefined
}): Promise<AssessmentBindings> {
	return args.store.withSession(() => readCurrentBindingsInSession(args))
}

async function readCurrentBindingsInSession(args: {
	store: WorkflowStore
	changeId: string
	operationId: string
	candidateId: string
	resourceId: string
	workspacePath: string
	transport: OwnedAssessmentTransport | null | undefined
}): Promise<AssessmentBindings> {
	const [change, operation, candidate, resource, candidates, receipts, revisions, executions] = await Promise.all([
		args.store.read(changeSchema, args.changeId),
		args.store.read(operationSchema, args.operationId),
		args.store.read(candidateSchema, args.candidateId),
		args.store.read(resourceSchema, args.resourceId),
		args.store.list(candidateSchema),
		args.store.readHistory(receiptSchema),
		args.store.list(revisionSchema),
		args.store.readHistory(executionSchema),
	])
	if (!change || !operation || !candidate || !resource) throw new Error('Assessment binding is missing a current Change, Operation, Candidate, or Resource.')
	if (change.id !== args.changeId || change.closedAt !== null || change.activeRevisionId !== operation.revisionId || operation.changeId !== change.id || operation.id !== args.operationId || operation.desiredControl !== 'running')
		throw new Error('Assessment Change/Operation is stale, closed, stopped, or incorrectly bound.')
	if (candidate.id !== args.candidateId || candidate.changeId !== change.id || candidate.operationId !== operation.id || candidate.revisionId !== operation.revisionId || candidate.baseSha !== operation.expectedBase)
		throw new Error('Assessment Candidate does not match the host-selected Change, Operation, Revision, and Base.')
	const operationCandidates = candidates.filter((row) => row.changeId === change.id && row.operationId === operation.id)
	const newestAt = operationCandidates.reduce((latest, row) => row.createdAt > latest ? row.createdAt : latest, '')
	const newest = operationCandidates.filter((row) => row.createdAt === newestAt)
	if (newest.length !== 1 || newest[0]!.id !== candidate.id)
		throw new Error('Assessment Candidate is stale; it is not the unique latest candidate for its operation.')
	if (revisions.filter((row) => row.id === operation.revisionId && row.changeId === change.id).length !== 1)
		throw new Error('Assessment Operation is not bound to a unique current Change Revision.')
	if (resource.id !== args.resourceId || resource.changeId !== change.id || resource.operationId !== operation.id || resource.path !== args.workspacePath || resource.state !== 'released')
		throw new Error('Assessment Resource is foreign, stale, held, or does not name the exact selected workspace.')
	if (operation.sourceRef !== null && resource.branch !== operation.sourceRef.replace(/^refs\/heads\//, ''))
		throw new Error('Assessment Resource branch does not match the host-selected Operation source ref.')
	const proofs = receipts.filter((receipt) => receipt.kind === 'candidate-admitted' && receipt.changeId === change.id && receipt.operationId === operation.id && receipt.sourceId === operation.expectedSource && receipt.baseId === operation.expectedBase && receipt.payload.candidateId === candidate.id)
	if (proofs.length !== 1) throw new Error('Assessment Candidate lacks a unique source/base-bound admission receipt.')
	const candidateAdmission = proofs[0]!
	const payload = candidateAdmission.payload
	if (payload.workspacePath !== args.workspacePath || typeof payload.resourceId !== 'string' || typeof payload.executionId !== 'string' || typeof payload.attemptId !== 'string' || typeof payload.revisionId !== 'string')
		throw new Error('Assessment Candidate receipt lacks the S3 execution, attempt, revision, resource, or exact workspace binding.')
	if (resource.id !== payload.resourceId || resource.executionId !== payload.executionId || resource.branch === null || payload.branch !== resource.branch)
		throw new Error('Assessment Candidate resource does not match its producer execution and host-observed branch.')
	const proofExecution = executions.find((execution) => execution.id === payload.executionId && execution.changeId === change.id && execution.operationId === operation.id && execution.revisionId === operation.revisionId)
	if (!proofExecution || proofExecution.metadata.attemptId !== payload.attemptId || proofExecution.metadata.resourceId !== resource.id || proofExecution.outcome !== 'completed:ready')
		throw new Error('Assessment Candidate producer execution does not match its operation/revision/attempt/resource or was not ready.')
	if (proofExecution.metadata.candidateId !== undefined && proofExecution.metadata.candidateId !== candidate.id)
		throw new Error('Assessment Candidate execution is explicitly bound to a different admitted Candidate.')

	const retainedEntries = receipts.filter((row) => row.kind === 'execution-retained-candidate-bound' && row.payload.executionId === proofExecution.id)
	if (resource.metadata.transport !== null || payload.retainedCandidateId !== undefined || payload.retainedPlanId !== undefined || payload.retainedTransports !== undefined
		|| proofExecution.metadata.retainedCandidateId !== undefined || proofExecution.metadata.retainedPlanId !== undefined
		|| proofExecution.metadata.retainedTransports !== undefined || retainedEntries.length > 0) {
		const workspaceBinding = await resolveActualExecutionWorkspaceBinding({ store: args.store, workspacePath: args.workspacePath, sourceRef: operation.sourceRef })
		// All entry/current/final-persistence paths share the original assessment
		// diagnostics at the physical reader's initial checks, without catching it.
		const chain = await readProducerTransportChain({ store: args.store, candidate, operation, workspaceBinding, currentInputs: 'safe',
			initialTransportErrors: { initialIdentityError: 'transport identity changed; report not admitted.',
				initialDigestError: 'transport bytes do not match the producer final digest; report not admitted.' } })
		const producer = chain.nodes[chain.nodes.length - 1]!
		if (producer.resource.id !== resource.id || producer.execution.id !== proofExecution.id)
			throw new Error('Assessment canonical producer chain differs from the host-selected Resource/Execution.')
		if (args.transport !== undefined && JSON.stringify(args.transport) !== JSON.stringify(producer.transport))
			throw new Error('Assessment canonical producer transport binding changed.')
		return { change, operation, candidate, resource, execution: proofExecution, transport: producer.transport, chain,
			producerCandidateReceipt: producer.candidateReceipt, producerTerminalReceipt: producer.terminalReceipt,
			producerAttemptId: producer.attempt.id, producerAttemptOrdinal: producer.attempt.ordinal }
	}

	const terminalReceipts = receipts.filter((receipt) => receipt.kind === 'execution-terminal' && receipt.changeId === change.id && receipt.operationId === operation.id
		&& receipt.baseId === operation.expectedBase && receipt.payload.executionId === proofExecution.id
		&& receipt.payload.resourceId === resource.id && receipt.payload.attemptId === payload.attemptId)
	if (terminalReceipts.length !== 1) throw new Error('Assessment Candidate producer lacks a unique terminal receipt bound to its execution, attempt, and resource.')
	const terminal = terminalReceipts[0]!
	if (terminal.sourceId !== operation.expectedSource || terminal.payload.outcome !== proofExecution.outcome || terminal.payload.candidateId !== candidate.id || terminal.payload.candidateSourceKey !== payload.candidateSourceKey
		|| terminal.payload.stdoutClosed !== true || terminal.payload.stderrClosed !== true || terminal.payload.freshEvidenceRequired !== true)
		throw new Error('Assessment Candidate producer terminal receipt does not bind completed source and closed output streams.')
	const claim = resource.metadata.claim
	if (typeof claim !== 'object' || claim === null || Array.isArray(claim)
		|| !('executionId' in claim) || claim.executionId !== proofExecution.id
		|| !('attemptId' in claim) || claim.attemptId !== payload.attemptId
		|| !('phase' in claim) || claim.phase !== 'stopped'
		|| !('originalExitObserved' in claim) || claim.originalExitObserved !== true
		|| !('stdoutClosed' in claim) || claim.stdoutClosed !== true
		|| !('stderrClosed' in claim) || claim.stderrClosed !== true
		|| !('stopReceiptId' in claim) || claim.stopReceiptId !== terminal.id)
		throw new Error('Assessment Candidate Resource does not retain the exact stopped producer claim and terminal receipt.')
	const ownedTransport = parseOwnedTransport(resource.metadata.transport, resource.executionId, proofExecution.id, args.workspacePath)
	if (ownedTransport) {
		if (args.transport !== undefined && JSON.stringify(ownedTransport) !== JSON.stringify(args.transport))
			throw new Error('Assessment Candidate transport binding changed from the exact producer-owned execution transport.')
		if (terminal.payload.outputStatus !== 'ready' || proofExecution.metadata.outputStatus !== 'ready')
			throw new Error('Assessment Candidate execution transport was not admitted as a ready host output.')
		await assertTransportBytes(ownedTransport, operation, proofExecution, terminal)
	} else {
		if (args.transport !== undefined && args.transport !== null)
			throw new Error('Assessment Candidate lost its exact previously owned execution transport.')
		if (resource.metadata.transport !== null || proofExecution.metadata.outputStatus !== undefined && proofExecution.metadata.outputStatus !== 'not-owned'
			|| terminal.payload.outputStatus !== undefined && terminal.payload.outputStatus !== 'not-owned'
			|| terminal.payload.transportOwned !== undefined && terminal.payload.transportOwned !== false)
			throw new Error('Assessment Candidate has no explicit producer proof that no execution transport was owned.')
	}
	const writerSource = proofExecution.metadata.sourceAfter
	const writerComparison = proofExecution.metadata.sourceComparison
	if (typeof writerSource !== 'object' || writerSource === null || !('head' in writerSource) || writerSource.head !== candidate.sourceSha
		|| typeof writerComparison !== 'object' || writerComparison === null || !('afterKey' in writerComparison) || writerComparison.afterKey !== payload.sourceAfterKey
		|| terminal.payload.candidateSourceKey !== payload.candidateSourceKey)
		throw new Error('Assessment Candidate producer source observation does not bind the exact committed HEAD and snapshot key.')
	return { change, operation, candidate, resource, execution: proofExecution, transport: ownedTransport, producerCandidateReceipt: candidateAdmission,
		producerTerminalReceipt: terminal, producerAttemptId: payload.attemptId, producerAttemptOrdinal: proofExecution.attempt }
}

function parseOwnedTransport(value: unknown, resourceExecutionId: string | null, proofExecutionId: string, workspacePath: string): OwnedAssessmentTransport | null {
	if (value === null) return null
	if (resourceExecutionId !== proofExecutionId) throw new Error('Assessment Candidate transport Resource is not bound to its admitted producer execution.')
	const transport = validateJson(ownedTransportPipe, JSON.stringify(value), 'Assessment Candidate execution transport schema rejected')
	const expectedDirectory = path.join(workspacePath, '.trowel', 'executions', proofExecutionId)
	const pathFromDisk = path.resolve(transport.path)
	const fileName = path.basename(pathFromDisk)
	if (!path.isAbsolute(transport.path) || pathFromDisk !== transport.path || path.dirname(pathFromDisk) !== expectedDirectory
		|| !/^turn-out-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$/.test(fileName))
		throw new Error('Assessment Candidate transport path is not the exact host execution-owned output location.')
	return { path: transport.path, executionId: proofExecutionId, identity: transport.identity, finalSha256: transport.finalSha256 }
}

function assessmentTransportExemptions(bindings: AssessmentBindings): SourceTransportExemption[] {
	return bindings.chain ? producerTransportExemptions(bindings.chain.transports) : bindings.transport ? [transportExemption(bindings.transport)] : []
}

function transportExemption(transport: OwnedAssessmentTransport): SourceTransportExemption {
	return { path: transport.path, executionId: transport.executionId, identity: transport.identity }
}

async function assertTransportBytes(transport: OwnedAssessmentTransport, operation: OperationRecord, execution: ExecutionRecord, terminal: ReceiptRecord): Promise<void> {
	const info = await lstat(transport.path)
	if (!info.isFile() || info.isSymbolicLink() || info.dev !== transport.identity.dev || info.ino !== transport.identity.ino)
		throw new Error('Assessment Candidate execution transport identity changed; report not admitted.')
	const bytes = await readFile(transport.path)
	const digest = createHash('sha256').update(bytes).digest('hex')
	if (digest !== transport.finalSha256)
		throw new Error('Assessment Candidate execution transport bytes do not match the producer final digest; report not admitted.')
	const output = validateJson(executionTransportOutputPipe, bytes.toString('utf8'), 'Assessment Candidate execution transport report rejected')
	if (output.executionId !== transport.executionId || output.operationId !== operation.id || output.revisionId !== operation.revisionId
		|| output.sourceId !== operation.expectedSource || output.baseId !== operation.expectedBase || output.verdict !== 'ready')
		throw new Error('Assessment Candidate execution transport report does not match its producer operation, revision, source, base, or ready outcome.')
	if (execution.metadata.outputStatus !== 'ready' || terminal.payload.outputStatus !== 'ready')
		throw new Error('Assessment Candidate execution transport is not bound to ready producer output evidence.')
}

async function assertCandidateSource(_store: WorkflowStore, git: GitOps, workspacePath: string, records: AssessmentBindings, source: SourceStateObservation): Promise<void> {
	if (records.operation.expectedBase !== records.candidate.baseSha)
		throw new Error('Assessment Candidate base differs from the immutable Operation admission.')
	if (source.head !== records.candidate.sourceSha || (records.operation.sourceRef !== null && source.headRef !== records.operation.sourceRef))
		throw new Error('Assessment workspace HEAD/ref does not match the admitted Candidate and Operation source binding.')
	if (source.dirtyPaths.length > 0 || source.untracked.length > 0) throw new Error('Assessment workspace is not a clean committed Candidate; report not admitted.')
	if ((source.treeSha ?? await git.resolveRef('HEAD^{tree}', workspacePath)) !== records.candidate.treeSha)
		throw new Error('Assessment workspace tree does not match the admitted Candidate tree.')
	// readCurrentBindings already established this unique immutable receipt in the same admission observation.
	if (records.producerCandidateReceipt.payload.candidateSourceKey !== sourceStateKey(source))
		throw new Error('Assessment source differs from the exact source snapshot admitted for the Candidate.')
}

function assertSameBindings(before: AssessmentBindings, after: AssessmentBindings): void {
	if (JSON.stringify(before) !== JSON.stringify(after)) throw new Error('Assessment Change/Operation/Candidate/Resource binding advanced during read-only execution.')
}

if (import.meta.vitest) {
	const { describe, test, expect, afterEach } = import.meta.vitest
	const { mkdtemp, rm, mkdir, writeFile, readFile } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')
	const path = await import('node:path')
	const { randomUUID } = await import('node:crypto')
	const { WorkflowStore } = await import('../storages/workflow-store.ts')
	const { setupTestRepo } = await import('../test-utils/git-repo.ts')
	const { exec } = await import('../utils/shell.ts')
	const { createRepoGit } = await import('../utils/git-ops.ts')
	const { assessmentSchema, candidateSchema, executionSchema, receiptSchema, revisionSchema } = await import('../storages/models.ts')
	const { runReadOnlyAssessment } = await import('./assessment.ts')

	const roots: Array<() => Promise<void>> = []
	const timestamp = '2026-11-26T00:00:00.000Z'

	async function fixture() {
		const repo = await setupTestRepo({ prefix: 'trowel-assessment-' })
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-assessment-store-'))
		const storePath = path.join(root, 'nested', 'workflow.json')
		await mkdir(path.dirname(storePath), { recursive: true })
		const store = await WorkflowStore.open({ filePath: storePath, projectRoot: repo.root, projectId: 'assessment-project', initialize: true })
		const changeId = '1'
		const revisionId = randomUUID()
		const operationId = randomUUID()
		const candidateId = randomUUID()
		const resourceId = randomUUID()
		const git = createRepoGit(repo.root)
		await writeFile(path.join(repo.root, 'README.md'), 'admitted candidate\n')
		await exec('git', ['-C', repo.root, 'add', 'README.md'])
		await exec('git', ['-C', repo.root, 'commit', '-m', 'candidate fixture'])
		const sourceSha = await git.resolveRef('HEAD', repo.root)
		const treeSha = await git.resolveRef('HEAD^{tree}', repo.root)
		const sourceObservation = await git.observeSourceState!(repo.root)
		const sourceKey = sourceStateKey(sourceObservation)
		const revision = { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'test' }
		const change = { id: changeId, title: 'Assessment', body: 'contract', targetBranch: 'main', changeBranch: 'main', createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} }
		const operation = { id: operationId, changeId, revisionId, kind: 'sliceAudit', sliceIds: [], expectedVersion: '1', sourceRef: 'refs/heads/main', destinationRef: 'refs/heads/main', expectedSource: sourceSha, expectedBase: sourceSha, desiredControl: 'running' as const, status: 'active', attemptCount: '1', metadata: {}, updatedAt: timestamp }
		const candidate = { id: candidateId, changeId, operationId, revisionId, sourceSha, baseSha: sourceSha, treeSha, assembledTreeSha: null, createdAt: timestamp, evidenceRefs: [] }
		const executionId = randomUUID()
		const attemptId = randomUUID()
		const terminalReceiptId = randomUUID()
		const resource = { id: resourceId, changeId, operationId, executionId, kind: 'worktree', path: repo.root, branch: 'main', ownerInvocationId: null, state: 'released' as const, inventory: [], metadata: { transport: null, claim: { executionId, attemptId, phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: terminalReceiptId } }, updatedAt: timestamp }
		await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		await store.insertImmutable(revisionSchema, revision)
		await store.admitOperation(operation, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: sourceSha, baseId: sourceSha, payload: {}, createdAt: timestamp })
		await store.insertImmutable(candidateSchema, candidate)
		await store.insertImmutable(executionSchema, { id: executionId, changeId, operationId, revisionId, attempt: '1', harness: {}, instructions: 'test', contextSnapshot: {}, startedAt: timestamp, stoppedAt: timestamp, outcome: 'completed:ready', metadata: { attemptId, resourceId, candidateId, candidateSourceKey: sourceKey, writerSourceKey: sourceKey, freshEvidenceRequired: true, sourceAfter: sourceObservation, sourceComparison: { afterKey: sourceKey } } })
		await store.insertImmutable(receiptSchema, { id: randomUUID(), changeId, operationId, kind: 'candidate-admitted', sourceId: sourceSha, baseId: sourceSha, payload: { candidateId, executionId, attemptId, revisionId, resourceId, workspacePath: repo.root, branch: 'main', sourceAfterKey: sourceKey, writerSourceKey: sourceKey, candidateSourceKey: sourceKey, freshEvidenceRequired: true }, createdAt: timestamp })
		await store.insertImmutable(receiptSchema, { id: terminalReceiptId, changeId, operationId, kind: 'execution-terminal', sourceId: sourceSha, baseId: sourceSha, payload: { executionId, resourceId, attemptId, outcome: 'completed:ready', candidateId, candidateSourceKey: sourceKey, writerSourceKey: sourceKey, freshEvidenceRequired: true, stdoutClosed: true, stderrClosed: true }, createdAt: timestamp })
		await store.admitResource(resource, { id: randomUUID(), changeId, operationId, kind: 'resource-admitted', sourceId: sourceSha, baseId: sourceSha, payload: {}, createdAt: timestamp })
		const close = async () => { await store.close(); await repo.cleanup(); await rm(root, { recursive: true, force: true }) }
		roots.push(close)
		return { repo, root, storePath, store, git, changeId, operationId, candidateId, resourceId, candidate, operation }
	}

	afterEach(async () => { await Promise.all(roots.splice(0).map((cleanup) => cleanup())) })

	describe('runReadOnlyAssessment', () => {
		test('admits and reopens source-bound assessment plus exact report receipt', async () => {
			const f = await fixture()
			const result = await runReadOnlyAssessment({ ...f, role: 'audit', workspacePath: f.repo.root, now: () => timestamp, runRole: async () => ({ exitCode: 0, raw: '{"result":"findings","summary":"one issue","findings":[{"title":"T","detail":"D","severity":"blocker","paths":["README.md"]}]}' }) })
			expect(result.assessment.sourceKey).toBe(result.sourceKey)
			await f.store.close()
			const reopened = await WorkflowStore.open({ filePath: f.storePath, projectRoot: f.repo.root, projectId: 'assessment-project' })
			try {
				expect(await reopened.read(assessmentSchema, result.assessment.id)).toEqual(result.assessment)
				expect(await reopened.read(receiptSchema, result.receipt.id)).toEqual(result.receipt)
			} finally { await reopened.close() }
		})

		test('rejects nonzero, missing, malformed, and implementation-shaped reports without persistence', async () => {
			const f = await fixture()
			for (const response of [
				{ exitCode: 2, raw: '{"result":"pass","summary":"ok","findings":[]}' },
				{ exitCode: 0, raw: null },
				{ exitCode: 0, raw: '{bad' },
				{ exitCode: 0, raw: '{"verdict":"ready","commits":1}' },
			]) {
				await expect(runReadOnlyAssessment({ ...f, role: 'audit', workspacePath: f.repo.root, runRole: async () => response })).rejects.toThrow()
			}
			expect(await f.store.list(assessmentSchema)).toEqual([])
			expect((await f.store.readHistory(receiptSchema)).filter((receipt) => receipt.kind === 'assessment-admitted')).toEqual([])
		})

		const mutationCases: Array<{ mutate(root: string): Promise<unknown>; verify(root: string): Promise<void> }> = [
			{ mutate: (root) => writeFile(path.join(root, 'README.md'), 'mutated tracked\n'), verify: async (root) => { const contents = await readFile(path.join(root, 'README.md'), 'utf8'); expect(contents).toBe('mutated tracked\n') } },
			{ mutate: (root) => writeFile(path.join(root, 'new-source.ts'), 'export {}\n'), verify: async (root) => expect(await readFile(path.join(root, 'new-source.ts'), 'utf8')).toBe('export {}\n') },
			{ mutate: async (root) => { await writeFile(path.join(root, 'README.md'), 'staged mutation\n'); await exec('git', ['-C', root, 'add', 'README.md']) }, verify: async (root) => expect((await exec('git', ['-C', root, 'diff', '--cached', '--', 'README.md'])).stdout).toContain('staged mutation') },
			{ mutate: (root) => exec('git', ['-C', root, 'update-ref', 'refs/heads/assessment-mutated', 'HEAD']), verify: async (root) => { const result = await exec('git', ['-C', root, 'show-ref', '--verify', 'refs/heads/assessment-mutated']); expect(result.stdout).toContain('refs/heads/assessment-mutated') } },
			{ mutate: async (root) => { await writeFile(path.join(root, '.gitignore'), 'ignored-*\n'); await exec('git', ['-C', root, 'add', '.gitignore']); await exec('git', ['-C', root, 'commit', '-m', 'ignore fixture']); await writeFile(path.join(root, 'ignored-mutated.txt'), 'preserved') }, verify: async (root) => expect(await readFile(path.join(root, 'ignored-mutated.txt'), 'utf8')).toBe('preserved') },
		]
		test.each(mutationCases.map((scenario, index) => ({ ...scenario, kind: ['tracked', 'new-source', 'index', 'ref', 'ignored'][index] })))('refuses $kind mutation without reverting bytes', async (scenario) => {
			const fresh = await fixture()
			await expect(runReadOnlyAssessment({ ...fresh, role: 'audit', workspacePath: fresh.repo.root, runRole: async () => {
				await scenario.mutate(fresh.repo.root)
				return { exitCode: 0, raw: '{"result":"pass","summary":"clean","findings":[]}' }
			} })).rejects.toThrow(/changed source|observation changed|HEAD\/ref|Candidate|current candidate/i)
			expect(await fresh.store.list(assessmentSchema)).toEqual([])
			await scenario.verify(fresh.repo.root)
		})

		test('refuses a candidate that advances while the asynchronous role is running', async () => {
			const f = await fixture()
			await expect(runReadOnlyAssessment({ ...f, role: 'audit', workspacePath: f.repo.root, runRole: async () => {
				await writeFile(path.join(f.repo.root, 'README.md'), 'concurrent source advancement')
				return { exitCode: 0, raw: '{"result":"pass","summary":"clean","findings":[]}' }
			} })).rejects.toThrow(/changed source|source differs/i)
			expect(await f.store.list(assessmentSchema)).toEqual([])
			expect(await readFile(path.join(f.repo.root, 'README.md'), 'utf8')).toBe('concurrent source advancement')
		})
	})
}
