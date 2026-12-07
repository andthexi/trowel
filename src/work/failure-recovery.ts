import { createHash, randomUUID } from 'node:crypto'

import { v } from 'valleyed'

import { pathForProject, resolveStoragePath } from '../config/config.ts'
import {
	attemptSchema,
	assessmentSchema,
	candidateSchema,
	executionSchema,
	failureEpisodeSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	type AssessmentRecord,
	type AttemptRecord,
	type CandidateRecord,
	type ExecutionRecord,
	type FailureEpisodeRecord,
	type GateRecord,
	type OperationRecord,
	type ReceiptRecord,
	type ResourceRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import {
	observeCurrentAssessmentSource,
	runReadOnlyAssessment,
	validatePersistedAssessmentContext,
	type AssessmentRoleInvocation,
	type AssessmentRoleResult,
} from './assessment.ts'
import {
	assertOwningExecutionConfig,
	runOwnedExecution,
	type ExecutionLaunchSelection,
	type OwnedExecutionResult,
	type RetainedCandidateEntry,
} from './execution.ts'
import {
	readGateFailureEvidence,
	runCandidateGates,
	type GateFailureEvidence,
	type GatePhase,
	type GateRunResult,
} from './gates.ts'
import {
	closeFailureEpisodeWithEvidence,
	ensureFailureEpisode,
	prepareRecoveryAttempt,
	readHistoricalFailedGate,
	type RecoveryAttemptPlan,
} from './recovery.ts'
import {
	resolveExecutionLaunchSelection,
	type BuildExecutionLaunch,
	type ImplementationHarnessOperation,
} from './turn.ts'
import { parseWorkflowReport, type ClassifierReport } from './verdict.ts'

export type FailureRecoveryResult =
	| {
			status: 'corrected'
			assessmentId: string
			planId: string
			episodeId: string
			executionId: string
			candidateId: string
			gateId: string
			stopRequested?: boolean
	  }
	| {
			status: 'human' | 'held' | 'reconcile'
			reason: string
			assessmentId?: string
			planId?: string
			episodeId?: string
			executionId?: string
			candidateId?: string
			gateId?: string
			stopRequested?: boolean
	  }

export type FailureRecoveryArgs = {
	store: WorkflowStore
	git: GitOps
	projectRoot: string
	operation: OperationRecord
	candidate: CandidateRecord
	resource: ResourceRecord
	workspacePath: string
	failureGate: GateRunResult
	failureEvidence: GateFailureEvidence
	planId: string
	attemptId: string
	instructions: string
	contextSnapshot: Record<string, unknown>
	commitCount: (workspacePath: string) => Promise<number>
	buildLaunch: BuildExecutionLaunch
	runClassifier: (
		invocation: AssessmentRoleInvocation,
		evidence: GateFailureEvidence,
	) => Promise<AssessmentRoleResult>
	grantId?: string | null
	signal?: AbortSignal
	/** Owning runner supplies enabled reassessment after the corrective Gate. */
	reassess?: (produced: OwnedExecutionResult, verification: GateRunResult) => Promise<boolean>
	now?: () => string
}

const recoveryPlanPipe = v.object({
	planId: receiptSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	episodeId: failureEpisodeSchema.fields.id.pipe,
	kind: v.is('recovery' as const),
	changeId: operationSchema.fields.changeId.pipe,
	operationId: operationSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	expectedUsed: failureEpisodeSchema.fields.used.pipe,
	ordinal: attemptSchema.fields.ordinal.pipe,
	budget: attemptSchema.fields.budget.pipe,
	consumedAt: attemptSchema.fields.consumedAt.pipe,
	grantId: attemptSchema.fields.grantId.pipe,
	failure: v.object({
		kind: v.is('gate' as const),
		id: gateSchema.fields.id.pipe,
		candidateId: candidateSchema.fields.id.pipe,
		revisionId: operationSchema.fields.revisionId.pipe,
		sourceSha: candidateSchema.fields.sourceSha.pipe,
	}),
})
const recoveryAuthorizationPipe = v.object({
	planId: receiptSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	grantId: attemptSchema.fields.grantId.pipe,
	assessmentId: assessmentSchema.fields.id.pipe,
	assessmentReceiptId: receiptSchema.fields.id.pipe,
	gateId: gateSchema.fields.id.pipe,
	gateExecutionId: executionSchema.fields.id.pipe,
	sourceKey: v.string(),
	contextKey: v.string(),
})
const recoveryRequestPipe = v.object({
	planId: receiptSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	grantId: v.defaults(attemptSchema.fields.grantId.pipe, null),
})
const closureIdentityPipe = v.object({
	episodeId: failureEpisodeSchema.fields.id.pipe,
	gateId: gateSchema.fields.id.pipe,
	candidateId: candidateSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
})
const producerIdentityPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
})
type DurablePlan = {
	receipt: ReceiptRecord
	episode: FailureEpisodeRecord
	attempt: AttemptRecord | null
	assessmentId: string
	history: ReceiptRecord[]
}
type PersistedFailure = {
	gate: GateRecord
	execution: ExecutionRecord
	attempt: AttemptRecord
	evidence: GateFailureEvidence
}

function errorText(error: unknown): string {
	return error instanceof Error ? error.message : String(error)
}

function same(left: unknown, right: unknown): boolean {
	return JSON.stringify(left) === JSON.stringify(right)
}

async function readDurablePlan(args: FailureRecoveryArgs): Promise<DurablePlan | null> {
	return args.store.withSession(() => readDurablePlanInSession(args))
}

async function readDurablePlanInSession(args: FailureRecoveryArgs): Promise<DurablePlan | null> {
	const history = await args.store.readReceiptPublicationHistory()
	const matches = history.filter(
		(receipt) =>
			receipt.id === args.planId ||
			(receipt.kind === 'failure-attempt-planned' && receipt.payload.planId === args.planId),
	)
	if (matches.length === 0) return null
	if (matches.length !== 1) throw new Error('Recovery plan has competing durable identity claims.')
	const receipt = matches[0]!,
		p = validateJson(recoveryPlanPipe, JSON.stringify(receipt.payload), 'Durable recovery plan rejected')
	if (
		receipt.id !== args.planId ||
		receipt.kind !== 'failure-attempt-planned' ||
		receipt.changeId !== args.operation.changeId ||
		receipt.operationId !== args.operation.id ||
		receipt.sourceId !== args.operation.expectedSource ||
		receipt.baseId !== args.operation.expectedBase ||
		p.planId !== receipt.id ||
		p.attemptId !== args.attemptId ||
		p.grantId !== (args.grantId ?? null) ||
		p.changeId !== args.operation.changeId ||
		p.operationId !== args.operation.id ||
		p.revisionId !== args.operation.revisionId ||
		p.failure.id !== args.failureGate.gate.id ||
		p.failure.candidateId !== args.candidate.id ||
		p.failure.revisionId !== args.candidate.revisionId ||
		p.failure.sourceSha !== args.candidate.sourceSha ||
		p.consumedAt !== receipt.createdAt
	)
		throw new Error('Recovery plan ID is already bound to a different or foreign durable intent.')
	const [episode, attempt] = await Promise.all([
		args.store.read(failureEpisodeSchema, p.episodeId),
		args.store.read(attemptSchema, p.attemptId),
	])
	if (
		!episode ||
		episode.changeId !== args.operation.changeId ||
		episode.operationId !== args.operation.id ||
		episode.kind !== 'recovery'
	)
		throw new Error('Durable recovery plan has no exact recovery Episode.')
	if (
		attempt &&
		(attempt.changeId !== episode.changeId ||
			attempt.operationId !== episode.operationId ||
			attempt.recoveryEpisodeId !== episode.id ||
			attempt.reworkEpisodeId !== null ||
			attempt.ordinal !== p.ordinal ||
			attempt.budget !== p.budget ||
			attempt.grantId !== p.grantId)
	)
		throw new Error('Persisted recovery Attempt differs from its exact durable plan.')
	const authorizations = history.filter(
		(row) =>
			row.kind === 'failure-recovery-authorized' &&
			(row.payload.planId === p.planId || row.payload.attemptId === p.attemptId),
	)
	if (authorizations.length !== 1)
		throw new Error('Recovery plan lacks one exact persisted classifier authorization.')
	const authorization = authorizations[0]!,
		a = validateJson(
			recoveryAuthorizationPipe,
			JSON.stringify(authorization.payload),
			'Recovery authorization rejected',
		)
	const assessment = await args.store.read(assessmentSchema, a.assessmentId)
	const admissions = history.filter(
		(row) => row.kind === 'assessment-admitted' && row.payload.assessmentId === a.assessmentId,
	)
	if (!assessment || admissions.length !== 1)
		throw new Error('Recovery classifier Assessment/admission is missing or competing.')
	const admission = admissions[0]!,
		context = validatePersistedAssessmentContext(admission.payload, assessment)
	const failed = await readHistoricalFailedGate({ store: args.store, gateId: p.failure.id })
	const evidence = await readGateFailureEvidence({
		store: args.store,
		gateId: failed.gate.id,
		executionId: failed.execution.id,
	})
	const report = parseWorkflowReport('classifier', JSON.stringify(assessment.report)) as ClassifierReport
	const domain = (row: ReceiptRecord) => row.changeId === receipt.changeId && row.operationId === receipt.operationId
	const position = (row: ReceiptRecord) => history.findIndex((item) => item.id === row.id)
	if (
		!domain(authorization) ||
		authorization.sourceId !== receipt.sourceId ||
		authorization.baseId !== receipt.baseId ||
		a.planId !== p.planId ||
		a.attemptId !== p.attemptId ||
		a.grantId !== p.grantId ||
		a.assessmentReceiptId !== admission.id ||
		a.gateId !== failed.gate.id ||
		a.gateExecutionId !== failed.execution.id ||
		a.sourceKey !== failed.gate.sourceKey ||
		a.sourceKey !== assessment.sourceKey ||
		a.contextKey !== context.contextKey ||
		!domain(admission) ||
		admission.sourceId !== args.candidate.sourceSha ||
		admission.baseId !== args.candidate.baseSha ||
		!same(admission.payload.report, assessment.report) ||
		assessment.role !== 'classifier' ||
		assessment.changeId !== receipt.changeId ||
		assessment.operationId !== receipt.operationId ||
		assessment.candidateId !== p.failure.candidateId ||
		context.context.revisionId !== p.revisionId ||
		context.context.scope.kind !== 'gate' ||
		context.context.scope.gateId !== failed.gate.id ||
		context.context.scope.phase !== failed.gate.step ||
		context.context.scope.gate.executionId !== failed.execution.id ||
		context.context.scope.gate.inputKey !== failed.gate.inputKey ||
		context.context.scope.gate.policyKey !==
			createHash('sha256').update(JSON.stringify(failed.gate.policy)).digest('hex') ||
		!same(context.context.scope.gate.policy, failed.gate.policy) ||
		!classifierCanRepair(report, evidence) ||
		position(failed.terminal) >= position(admission) ||
		position(admission) >= position(authorization) ||
		position(authorization) >= position(receipt) ||
		assessment.createdAt > authorization.createdAt ||
		authorization.createdAt > receipt.createdAt
	)
		throw new Error('Recovery intent does not bind its exact historical classifier and failed Gate authority.')
	if (attempt) {
		const consumed = history.filter(
			(row) => row.kind === 'execution-attempt-consumed' && row.payload.attemptId === attempt.id,
		)
		if (
			consumed.length !== 1 ||
			!domain(consumed[0]!) ||
			consumed[0]!.sourceId !== receipt.sourceId ||
			consumed[0]!.baseId !== receipt.baseId ||
			consumed[0]!.payload.ordinal !== attempt.ordinal ||
			consumed[0]!.payload.priorExecutionId !== null ||
			consumed[0]!.createdAt < attempt.consumedAt ||
			attempt.consumedAt < receipt.createdAt ||
			position(consumed[0]!) <= position(receipt)
		)
			throw new Error('Actual Attempt consumption does not follow the exact durable recovery plan.')
	}
	return { receipt, episode, attempt, assessmentId: assessment.id, history }
}

function implementationOperation(operation: OperationRecord): ImplementationHarnessOperation | null {
	if (operation.kind === 'sliceImplement' || operation.kind === 'changeImplement') return operation.kind
	return null
}

function classifierCanRepair(report: ClassifierReport, failure: GateFailureEvidence): boolean {
	const references = [`gate:${failure.gateId}`, `execution:${failure.executionId}`]
	return (
		failure.category === 'verified-command-failure' &&
		failure.outcome === 'failed' &&
		report.cause === 'gate' &&
		report.proposal === 'repair' &&
		report.evidence.length === references.length &&
		references.every((reference) => report.evidence.includes(reference))
	)
}

async function currentGatePolicyMatches(args: FailureRecoveryArgs, gate: GateRecord): Promise<void> {
	const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
	if (
		resolution.projectRoot !== args.projectRoot ||
		resolution.loaded[0]?.path !== pathForProject(args.projectRoot) ||
		resolveStoragePath(resolution.config, resolution.projectRoot) !== args.store.identity.filePath ||
		JSON.stringify(resolution.config.work.gate) !== JSON.stringify(gate.policy)
	)
		throw new Error('Current owning-project Gate policy differs from the exact failed Gate policy.')
}

async function readExactFailure(args: FailureRecoveryArgs): Promise<PersistedFailure | null> {
	return args.store.withSession(() => readExactFailureInSession(args))
}

async function readExactFailureInSession(args: FailureRecoveryArgs): Promise<PersistedFailure | null> {
	const proof = await readHistoricalFailedGate({ store: args.store, gateId: args.failureGate.gate.id })
	const evidence = await readGateFailureEvidence({
		store: args.store,
		gateId: proof.gate.id,
		executionId: proof.execution.id,
	})
	const currentOperation = await args.store.read(operationSchema, args.operation.id)
	if (
		!same(currentOperation, args.operation) ||
		!same(proof.gate, args.failureGate.gate) ||
		!same(proof.candidate, args.candidate) ||
		!same(proof.producer.resource, args.resource) ||
		proof.producer.resource.path !== args.workspacePath ||
		proof.execution.id !== args.failureGate.executionId ||
		evidence.category !== 'verified-command-failure' ||
		!same(evidence, args.failureEvidence) ||
		!same(evidence, args.failureGate.failureEvidence)
	)
		return null
	return { gate: proof.gate, execution: proof.execution, attempt: proof.attempt, evidence }
}

function currentOperationMatchesAfterConsumption(
	current: OperationRecord,
	before: OperationRecord,
	ordinal: string,
): boolean {
	const { attemptCount: _currentCount, updatedAt: _currentUpdatedAt, ...currentStable } = current
	const { attemptCount: _beforeCount, updatedAt: _beforeUpdatedAt, ...beforeStable } = before
	return same(currentStable, beforeStable) && current.attemptCount === ordinal
}

async function recheckAssessment(
	args: FailureRecoveryArgs,
	assessment: AssessmentRecord,
	sourceKey: string,
	consumedOrdinal?: string,
	hostLaunch?: Parameters<typeof observeCurrentAssessmentSource>[0]['hostLaunch'],
): Promise<void> {
	await assertOwningExecutionConfig(args.store, args.projectRoot)
	const current = await observeCurrentAssessmentSource({
		store: args.store,
		assessmentId: assessment.id,
		git: args.git,
		hostLaunch,
	})
	if (
		!same(current.assessment, assessment) ||
		current.sourceKey !== sourceKey ||
		current.workspacePath !== args.workspacePath ||
		current.bindings.operation.id !== args.operation.id ||
		current.bindings.candidate.id !== args.candidate.id ||
		current.bindings.resource.id !== args.resource.id ||
		current.bindings.operation.desiredControl !== 'running' ||
		current.bindings.operation.revisionId !== args.operation.revisionId ||
		!(consumedOrdinal === undefined
			? same(current.bindings.operation, args.operation)
			: currentOperationMatchesAfterConsumption(current.bindings.operation, args.operation, consumedOrdinal))
	)
		throw new Error(
			'Current assessment source, Candidate, owner, writer Resource or Operation control changed before recovery dispatch.',
		)
}

async function reconcileDurablePlan(args: FailureRecoveryArgs, plan: DurablePlan): Promise<FailureRecoveryResult> {
	const closures = plan.history.filter(
		(row) => row.kind === 'failure-episode-closed' && row.payload.episodeId === plan.episode.id,
	)
	if (plan.episode.open || !plan.attempt || closures.length !== 1)
		return {
			status: 'reconcile',
			reason: 'Consumed recovery intent has no unique complete successful closure; no replacement launch permitted.',
			assessmentId: plan.assessmentId,
			planId: plan.receipt.id,
			episodeId: plan.episode.id,
		}
	const closure = closures[0]!,
		identity = validateJson(closureIdentityPipe, JSON.stringify(closure.payload), 'Recovery closure rejected')
	if (identity.episodeId !== plan.episode.id || identity.attemptId !== plan.attempt.id)
		throw new Error('Recovery closure differs from the exact consumed plan Attempt.')
	await closeFailureEpisodeWithEvidence({
		store: args.store,
		episodeId: plan.episode.id,
		expectedUsed: plan.episode.used,
		gateId: identity.gateId,
		closureReceiptId: closure.id,
	})
	const admissions = plan.history.filter(
		(row) => row.kind === 'candidate-admitted' && row.payload.candidateId === identity.candidateId,
	)
	if (admissions.length !== 1) throw new Error('Closed recovery Candidate has competing producer admissions.')
	const producer = validateJson(
		producerIdentityPipe,
		JSON.stringify(admissions[0]!.payload),
		'Closed recovery producer rejected',
	)
	if (producer.attemptId !== plan.attempt.id)
		throw new Error('Closed recovery producer differs from the plan Attempt.')
	return {
		status: 'corrected',
		assessmentId: plan.assessmentId,
		planId: plan.receipt.id,
		episodeId: plan.episode.id,
		executionId: producer.executionId,
		candidateId: identity.candidateId,
		gateId: identity.gateId,
	}
}

function resultHuman(reason: string, assessmentId?: string, episodeId?: string): FailureRecoveryResult {
	return { status: 'human', reason, ...(assessmentId ? { assessmentId } : {}), ...(episodeId ? { episodeId } : {}) }
}

/** One failed Gate -> read-only classifier -> one actual host-owned correction -> actual repair Gate. */
export function recoverFailedGate(args: FailureRecoveryArgs): Promise<FailureRecoveryResult> {
	return recoverFailedGateWithStop(args)
}

async function recoverFailedGateWithStop(args: FailureRecoveryArgs): Promise<FailureRecoveryResult> {
	let interrupted = args.signal?.aborted ?? false
	const interrupt = (): void => {
		interrupted = true
	}
	process.once('SIGINT', interrupt)
	args.signal?.addEventListener('abort', interrupt, { once: true })
	try {
		const result = await withGitReadController(() => recoverFailedGateWithinStop(args, () => interrupted))
		return interrupted ? { ...result, stopRequested: true } : result
	} finally {
		process.removeListener('SIGINT', interrupt)
		args.signal?.removeEventListener('abort', interrupt)
	}
}

async function recoverFailedGateWithinStop(
	args: FailureRecoveryArgs,
	stopped: () => boolean,
): Promise<FailureRecoveryResult> {
	const assertNotStopped = (): void => {
		if (stopped())
			throw new Error('Recovery interrupted; no subsequent classifier, reservation, writer or Gate admitted.')
	}
	if (args.failureGate.stopRequested)
		return {
			status: 'held',
			reason: 'Gate invocation stopped after immutable admission; no classifier/recovery started.',
			gateId: args.failureGate.gate.id,
		}
	let existing: DurablePlan | null
	try {
		validateJson(
			recoveryRequestPipe,
			JSON.stringify({ planId: args.planId, attemptId: args.attemptId, grantId: args.grantId ?? null }),
			'Recovery request rejected',
		)
		await assertOwningExecutionConfig(args.store, args.projectRoot)
		existing = await readDurablePlan(args)
		if (existing) return await reconcileDurablePlan(args, existing)
	} catch (error) {
		return { status: 'reconcile', reason: errorText(error), planId: args.planId }
	}
	if (args.failureGate.reused || args.failureGate.gate.status !== 'failed' || !args.failureGate.failureEvidence)
		return resultHuman(
			'Only a newly persisted failed Gate with host-produced failure evidence can enter classifier routing.',
		)
	if (!implementationOperation(args.operation))
		return resultHuman('No approved Implementer operation binding exists for this Gate failure.')
	await assertOwningExecutionConfig(args.store, args.projectRoot)
	let initial: PersistedFailure | null
	try {
		initial = await readExactFailure(args)
	} catch (error) {
		return resultHuman(`Persisted failure proof refused: ${errorText(error)}`)
	}
	if (!initial)
		return resultHuman(
			'Persisted Gate, Execution, Candidate, S3 Attempt, policy, output and Resource evidence do not exactly bind this failure.',
		)

	let admission
	try {
		await currentGatePolicyMatches(args, initial.gate)
		assertNotStopped()
		admission = await runReadOnlyAssessment({
			store: args.store,
			git: args.git,
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			candidateId: args.candidate.id,
			resourceId: args.resource.id,
			role: 'classifier',
			workspacePath: args.workspacePath,
			context: { kind: 'gate', gateId: initial.gate.id, phase: initial.gate.step as GatePhase },
			signal: args.signal,
			runRole: async (invocation) => {
				await assertOwningExecutionConfig(args.store, args.projectRoot)
				assertNotStopped()
				const result = await args.runClassifier(invocation, initial.evidence)
				await assertOwningExecutionConfig(args.store, args.projectRoot)
				assertNotStopped()
				return result
			},
			now: args.now,
		})
	} catch (error) {
		return resultHuman(`Read-only classifier report was not admitted: ${errorText(error)}`)
	}
	const report = parseWorkflowReport('classifier', JSON.stringify(admission.report)) as ClassifierReport
	if (!classifierCanRepair(report, initial.evidence))
		return resultHuman(
			'Classifier proposal is unsupported, inconclusive, malformed for this evidence, or outside the host-approved correction path.',
			admission.assessment.id,
		)

	let episode: FailureEpisodeRecord
	try {
		episode = await args.store.withSession(async () => {
			await recheckAssessment(args, admission.assessment, admission.sourceKey)
			await currentGatePolicyMatches(args, initial.gate)
			const config = await assertOwningExecutionConfig(args.store, args.projectRoot)
			assertNotStopped()
			return ensureFailureEpisode({
				store: args.store,
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				revisionId: args.operation.revisionId,
				kind: 'recovery',
				projectMaxAttempts: config.config.work.recovery.maxAttempts,
				failure: { kind: 'gate', id: initial.gate.id },
				now: args.now,
			})
		})
	} catch (error) {
		return resultHuman(
			`Cannot validate/open bounded Recovery Episode: ${errorText(error)}`,
			admission.assessment.id,
		)
	}

	let plan: RecoveryAttemptPlan
	try {
		assertNotStopped()
		plan = await args.store.withSession(async () => {
			await recheckAssessment(args, admission.assessment, admission.sourceKey)
			await currentGatePolicyMatches(args, initial.gate)
			const current = await readGateFailureEvidence({
				store: args.store,
				gateId: initial.gate.id,
				executionId: initial.execution.id,
			})
			if (!same(current, initial.evidence))
				throw new Error('Failure authority changed before recovery plan consumption.')
			assertNotStopped()
			const authorization: ReceiptRecord = {
				id: randomUUID(),
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				kind: 'failure-recovery-authorized',
				sourceId: args.operation.expectedSource,
				baseId: args.operation.expectedBase,
				payload: {
					planId: args.planId,
					attemptId: args.attemptId,
					grantId: args.grantId ?? null,
					assessmentId: admission.assessment.id,
					assessmentReceiptId: admission.receipt.id,
					gateId: initial.gate.id,
					gateExecutionId: initial.execution.id,
					sourceKey: admission.sourceKey,
					contextKey: admission.contextKey,
				},
				createdAt: (args.now ?? (() => new Date().toISOString()))(),
			}
			await args.store.insertImmutable(receiptSchema, authorization)
			return prepareRecoveryAttempt({
				store: args.store,
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				revisionId: args.operation.revisionId,
				kind: 'recovery',
				episodeId: episode.id,
				expectedUsed: episode.used,
				planId: args.planId,
				attemptId: args.attemptId,
				failure: { kind: 'gate', id: initial.gate.id },
				grantId: args.grantId ?? null,
				now: args.now,
			})
		})
	} catch (error) {
		return resultHuman(
			`Recovery allowance/plan was not consumed: ${errorText(error)}`,
			admission.assessment.id,
			episode.id,
		)
	}
	if (plan.replayed) {
		const durable = await readDurablePlan(args)
		return durable
			? reconcileDurablePlan(args, durable)
			: {
					status: 'reconcile',
					reason: 'Durable plan replay could not be read back.',
					assessmentId: admission.assessment.id,
					planId: plan.planId,
					episodeId: episode.id,
				}
	}

	let produced: OwnedExecutionResult
	try {
		const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
		const roleOperation = implementationOperation(args.operation)
		if (
			!roleOperation ||
			resolution.projectRoot !== args.projectRoot ||
			resolution.loaded[0]?.path !== pathForProject(args.projectRoot)
		)
			throw new Error('Owning-project implementation configuration is unavailable.')
		const current = await observeCurrentAssessmentSource({
			store: args.store,
			assessmentId: admission.assessment.id,
			git: args.git,
		})
		const entry: RetainedCandidateEntry = {
			kind: 'retained-candidate',
			candidateId: current.bindings.candidate.id,
			producerExecutionId: current.bindings.execution.id,
			producerResourceId: current.bindings.resource.id,
			producerTerminalReceiptId: current.bindings.producerTerminalReceipt.id,
			candidateReceiptId: current.bindings.producerCandidateReceipt.id,
			planId: plan.planId,
			assessmentId: admission.assessment.id,
			assessmentReceiptId: admission.receipt.id,
		}
		const { destinationKey } = validateJson(
			v.object({ destinationKey: v.string().pipe(v.custom((value) => value.length > 0, 'must not be empty')) }),
			JSON.stringify({ destinationKey: args.resource.metadata.destinationKey }),
			'Retained producer destination rejected',
		)
		assertNotStopped()
		produced = await runOwnedExecution({
			store: args.store,
			git: args.git,
			operation: args.operation,
			attempt: plan.attempt,
			checkControl: async () => (stopped() ? 'stopping' : 'running'),
			retainedCandidate: entry,
			workspacePath: args.workspacePath,
			destinationKey,
			instructions: args.instructions,
			contextSnapshot: {
				...args.contextSnapshot,
				failureRecovery: {
					assessmentId: admission.assessment.id,
					gateId: initial.gate.id,
					episodeId: episode.id,
					planId: plan.planId,
					kind: 'recovery',
				},
			},
			maxConcurrent: resolution.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
			commitCount: args.commitCount,
			beforeDispatch: async () => {
				// runOwnedExecution revalidates the exact retained Assessment/producer
				// within its reservation transaction after this callback. Keep policy
				// and Stop here; do not walk the same physical ancestry twice.
				await currentGatePolicyMatches(args, initial.gate)
				assertNotStopped()
			},
			resolveSelection: async () => {
				await currentGatePolicyMatches(args, initial.gate)
				const selection = await resolveExecutionLaunchSelection({
					owningProjectRoot: args.projectRoot,
					operation: roleOperation,
					instructions: args.instructions,
					contextSnapshot: {
						...args.contextSnapshot,
						recoveryEpisodeId: episode.id,
						recoveryPlanId: plan.planId,
					},
					buildLaunch: args.buildLaunch,
				})
				// Execution's final retained-entry fence independently joins actual
				// host claim/transport, consumed Attempt, Assessment and config after
				// selection and before launch. Never substitute a remembered proof.
				return selection
			},
		})
	} catch (error) {
		return {
			status: 'held',
			reason: `Plan ${plan.planId} consumed; dispatch/reconciliation held without retry: ${errorText(error)}`,
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
		}
	}
	if (produced.stopRequested || stopped())
		return {
			status: 'held',
			reason: 'Stop intent after writer terminal admission; committed evidence retained, no repair Gate/classifier/recovery started.',
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			executionId: produced.execution.id,
			...(produced.candidate ? { candidateId: produced.candidate.id } : {}),
		}
	if (!produced.candidate || produced.execution.outcome !== 'completed:ready')
		return {
			status: 'human',
			reason: 'Implementer did not produce a committed ready Candidate; source/workspace preserved and no automatic retry.',
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			executionId: produced.execution.id,
		}

	let verification: GateRunResult
	try {
		assertNotStopped()
		verification = await runCandidateGates({
			store: args.store,
			candidateId: produced.candidate.id,
			attemptId: plan.attempt.id,
			step: 'repair',
			projectRoot: args.projectRoot,
			workspace: produced.resource.path,
			signal: args.signal,
		})
	} catch (error) {
		return {
			status: 'held',
			reason: `Corrective Candidate exists but host repair Gate did not complete: ${errorText(error)}`,
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			executionId: produced.execution.id,
			candidateId: produced.candidate.id,
		}
	}
	if (
		verification.gate.status !== 'passed' ||
		verification.failureEvidence ||
		verification.outputAppendFailures.length > 0
	)
		return {
			status: 'human',
			reason: `Corrective Candidate failed or lacks complete host repair Gate proof (${verification.gate.status}); no recursion/second correction.`,
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			executionId: produced.execution.id,
			candidateId: produced.candidate.id,
			gateId: verification.gate.id,
		}
	if (verification.stopRequested || stopped())
		return {
			status: 'held',
			reason: 'Recovery stopped after repair Gate; episode remains open.',
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			candidateId: produced.candidate.id,
			gateId: verification.gate.id,
		}
	try {
		if (args.reassess && !(await args.reassess(produced, verification)))
			return {
				status: 'held',
				reason: 'Corrective reassessment retains Findings; consumed episode remains open without another automatic correction.',
				assessmentId: admission.assessment.id,
				planId: plan.planId,
				episodeId: episode.id,
				executionId: produced.execution.id,
				candidateId: produced.candidate.id,
				gateId: verification.gate.id,
			}
		await assertOwningExecutionConfig(args.store, args.projectRoot)
		assertNotStopped()
		await closeFailureEpisodeWithEvidence({
			store: args.store,
			episodeId: episode.id,
			expectedUsed: plan.episode.used,
			gateId: verification.gate.id,
			now: args.now,
			signal: args.signal,
			stopped,
		})
		return {
			status: 'corrected',
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			executionId: produced.execution.id,
			candidateId: produced.candidate.id,
			gateId: verification.gate.id,
		}
	} catch (error) {
		return {
			status: 'held',
			reason: `Repair Gate passed but canonical recovery closure/readback refused: ${errorText(error)}`,
			assessmentId: admission.assessment.id,
			planId: plan.planId,
			episodeId: episode.id,
			executionId: produced.execution.id,
			candidateId: produced.candidate.id,
			gateId: verification.gate.id,
		}
	}
}

export type FailureRecoveryLaunch = ExecutionLaunchSelection['launch']
export type FailureRecoveryClassifier = (
	invocation: AssessmentRoleInvocation,
	evidence: GateFailureEvidence,
) => Promise<AssessmentRoleResult>
export type FailureRecoveryOperation = OperationRecord & { kind: ImplementationHarnessOperation }
export type FailureRecoveryReceipt = ReceiptRecord
export type FailureRecoveryAssessment = AssessmentRecord
export type FailureRecoveryExecution = ExecutionRecord
