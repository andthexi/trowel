import { v } from 'valleyed'

import { runConfiguredAssessment, type ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { observeCurrentAssessmentSource } from './assessment.ts'
import { assertOwningExecutionConfig, runOwnedExecution, type RetainedCandidateEntry } from './execution.ts'
import { admitTargetedVerification, listCurrentFindings, persistAssessmentReportFindings } from './findings.ts'
import { runCandidateGates } from './gates.ts'
import { closeFailureEpisodeWithEvidence, ensureFailureEpisode, prepareRecoveryAttempt } from './recovery.ts'
import { resolveExecutionLaunchSelection, type BuildExecutionLaunch } from './turn.ts'
import { attemptSchema, candidateSchema, executionSchema, failureEpisodeSchema, operationSchema, receiptSchema, type OperationRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'

export type ReworkArgs = { store: WorkflowStore; git: GitOps; projectRoot: string; operation: OperationRecord;
	findingId: string; planId: string; attemptId: string; grantId?: string | null; instructions: string;
	buildLaunch: BuildExecutionLaunch; runRole: ConfiguredAssessmentRunner; commitCount: (workspace: string) => Promise<number>; signal?: AbortSignal }
export type ReworkResult = { status: 'corrected'; candidateId: string; gateId: string; episodeId: string; stopRequested?: boolean }
	| { status: 'human' | 'held' | 'reconcile'; reason: string; episodeId?: string; stopRequested?: boolean }

const reworkRequestPipe = v.object({ findingId: receiptSchema.fields.id.pipe, planId: receiptSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe, grantId: v.defaults(attemptSchema.fields.grantId.pipe, null) })
const reworkPlanPipe = v.object({ planId: receiptSchema.fields.id.pipe, attemptId: attemptSchema.fields.id.pipe,
	episodeId: failureEpisodeSchema.fields.id.pipe, kind: v.is('rework' as const), grantId: attemptSchema.fields.grantId.pipe,
	failure: v.object({ kind: v.is('finding' as const), id: receiptSchema.fields.id.pipe }) })
const closurePipe = v.object({ gateId: receiptSchema.fields.id.pipe, candidateId: candidateSchema.fields.id.pipe, attemptId: attemptSchema.fields.id.pipe })

const findingAuditIdentityPipe = v.object({ assessmentId: receiptSchema.fields.id.pipe })
const reworkDestinationPipe = v.object({ destinationKey: v.string() })
const verificationGateIdentityPipe = v.object({ gateId: receiptSchema.fields.id.pipe })

/** One durable unresolved Finding -> implementation writer -> Gate and independent targeted review. */
export function reworkFinding(args: ReworkArgs): Promise<ReworkResult> {
	return reworkFindingWithStop(args)
}

async function reworkFindingWithStop(args: ReworkArgs): Promise<ReworkResult> {
	let stopping = args.signal?.aborted ?? false
	const stop = () => { stopping = true }
	process.once('SIGINT', stop)
	args.signal?.addEventListener('abort', stop, { once: true })
	try {
		const result = await withGitReadController(() => reworkFindingWithinInvocation(args, () => stopping))
		return stopping ? { ...result, stopRequested: true } : result
	} finally { process.removeListener('SIGINT', stop); args.signal?.removeEventListener('abort', stop) }
}

async function reworkFindingWithinInvocation(args: ReworkArgs, stopped: () => boolean): Promise<ReworkResult> {
	const assertNotStopped = () => { if (stopped()) throw new Error('Rework stopped; no subsequent writer, Gate, assessment or closure admitted.') }
	try {
		validateJson(reworkRequestPipe, JSON.stringify({ findingId: args.findingId, planId: args.planId, attemptId: args.attemptId,
			grantId: args.grantId ?? null }), 'Rework request rejected')
		await assertOwningExecutionConfig(args.store, args.projectRoot)
		const existing = await args.store.read(receiptSchema, args.planId)
		if (existing) {
			const plan = validateJson(reworkPlanPipe, JSON.stringify(existing.payload), 'Rework replay rejected')
			if (existing.kind !== 'failure-attempt-planned' || existing.changeId !== args.operation.changeId || existing.operationId !== args.operation.id
				|| plan.planId !== existing.id || plan.attemptId !== args.attemptId || plan.failure.id !== args.findingId || plan.grantId !== (args.grantId ?? null))
				throw new Error('Rework replay differs from exact durable intent.')
			const episode = await args.store.read(failureEpisodeSchema, plan.episodeId)
			const closures = (await args.store.readHistory(receiptSchema)).filter((row) => row.kind === 'failure-episode-closed' && row.payload.episodeId === plan.episodeId)
			const disputes = (await args.store.readHistory(executionSchema)).filter((row) => row.changeId === args.operation.changeId
				&& row.operationId === args.operation.id && row.metadata.attemptId === args.attemptId && row.contextSnapshot.reworkPlanId === args.planId && row.outcome === 'disputed')
			if (episode && episode.kind === 'rework' && episode.changeId === args.operation.changeId && episode.operationId === args.operation.id
				&& disputes.length === 1 && (await args.store.read(attemptSchema, args.attemptId))?.reworkEpisodeId === episode.id)
				return { status: 'human', reason: 'Persisted implementation dispute requires human resolution; no arbitration or replacement launch.', episodeId: plan.episodeId }
			if (!episode || episode.open || closures.length !== 1) return { status: 'reconcile', reason: 'Rework intent has no unique completed closure; no replacement launch.', episodeId: plan.episodeId }
			const closure = validateJson(closurePipe, JSON.stringify(closures[0]!.payload), 'Rework closure rejected')
			if (closure.attemptId !== args.attemptId) throw new Error('Rework closure differs from consumed Attempt.')
			await closeFailureEpisodeWithEvidence({ store: args.store, episodeId: episode.id, expectedUsed: episode.used, gateId: closure.gateId, closureReceiptId: closures[0]!.id })
			return { status: 'corrected', candidateId: closure.candidateId, gateId: closure.gateId, episodeId: episode.id }
		}
		const entries = await listCurrentFindings({ store: args.store, changeId: args.operation.changeId, operationId: args.operation.id })
		const finding = entries.find((entry) => entry.finding.id === args.findingId)
		if (!finding || finding.finding.disposition !== 'unresolved') return { status: 'human', reason: 'No exact unresolved Finding authorizes rework.' }
		const originals = (await args.store.readHistory(receiptSchema)).filter((row) => row.kind === 'finding-recorded' && row.payload.findingId === args.findingId)
		if (originals.length !== 1 || originals[0]!.changeId !== args.operation.changeId || originals[0]!.operationId !== args.operation.id)
			throw new Error('Rework lacks the exact original Finding admission.')
		const disputes = await args.store.withSession(async () => {
			const history = await args.store.readHistory(receiptSchema)
			const executions = await args.store.readHistory(executionSchema)
			for (const execution of executions.filter((row) => row.changeId === args.operation.changeId
				&& row.operationId === args.operation.id && row.revisionId === args.operation.revisionId && row.outcome === 'disputed')) {
				const receipt = history.find((row) => row.id === execution.contextSnapshot.reworkPlanId && row.kind === 'failure-attempt-planned')
				if (!receipt) continue
				const plan = validateJson(reworkPlanPipe, JSON.stringify(receipt.payload), 'Persisted dispute plan rejected')
				const attempt = await args.store.read(attemptSchema, plan.attemptId)
				if (receipt.changeId === args.operation.changeId && receipt.operationId === args.operation.id
					&& plan.planId === receipt.id && plan.failure.id === args.findingId && execution.metadata.attemptId === plan.attemptId
					&& attempt?.reworkEpisodeId === plan.episodeId && attempt.operationId === args.operation.id && attempt.changeId === args.operation.changeId)
					return true
			}
			return false
		})
		if (disputes) return { status: 'human', reason: 'Persisted implementation dispute requires human resolution; unused allowance does not authorize arbitration.' }
		const { assessmentId } = validateJson(findingAuditIdentityPipe, JSON.stringify(originals[0]!.payload), 'Finding Audit admission rejected')
		const current = await observeCurrentAssessmentSource({ store: args.store, assessmentId, git: args.git })
		if (current.assessment.role !== 'audit' || current.bindings.operation.kind !== args.operation.kind
			|| current.sourceKey !== finding.payload.sourceKey || current.bindings.candidate.id !== finding.payload.candidateId)
			throw new Error('Rework Finding is not bound to the current Audit/Candidate source.')
		const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
		assertNotStopped()
		const episode = await ensureFailureEpisode({ store: args.store, changeId: args.operation.changeId, operationId: args.operation.id,
			revisionId: args.operation.revisionId, kind: 'rework', projectMaxAttempts: resolution.config.work.rework.maxAttempts,
			failure: { kind: 'finding', id: args.findingId } })
		assertNotStopped()
		const plan = await prepareRecoveryAttempt({ store: args.store, changeId: args.operation.changeId, operationId: args.operation.id,
			revisionId: args.operation.revisionId, kind: 'rework', episodeId: episode.id, expectedUsed: episode.used,
			planId: args.planId, attemptId: args.attemptId, grantId: args.grantId ?? null, failure: { kind: 'finding', id: args.findingId } })
		const admissions = (await args.store.readHistory(receiptSchema)).filter((row) => row.kind === 'assessment-admitted' && row.payload.assessmentId === assessmentId)
		if (admissions.length !== 1) throw new Error('Rework lacks its unique Audit admission.')
		const entry: RetainedCandidateEntry = { kind: 'retained-candidate', candidateId: current.bindings.candidate.id,
			producerExecutionId: current.bindings.execution.id, producerResourceId: current.bindings.resource.id,
			producerTerminalReceiptId: current.bindings.producerTerminalReceipt.id, candidateReceiptId: current.bindings.producerCandidateReceipt.id,
			planId: plan.planId, assessmentId, assessmentReceiptId: admissions[0]!.id, findingId: args.findingId }
		const { destinationKey } = validateJson(reworkDestinationPipe, JSON.stringify(current.bindings.resource.metadata), 'Rework destination rejected')
		assertNotStopped()
		const produced = await runOwnedExecution({ store: args.store, git: args.git, operation: current.bindings.operation, attempt: plan.attempt,
			checkControl: async () => stopped() ? 'stopping' : 'running',
			retainedCandidate: entry, workspacePath: current.workspacePath, destinationKey, instructions: args.instructions,
			contextSnapshot: { findingId: args.findingId, reworkPlanId: plan.planId }, maxConcurrent: resolution.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
			commitCount: args.commitCount, beforeDispatch: async () => { assertNotStopped() }, resolveSelection: async () => {
				assertNotStopped()
				return resolveExecutionLaunchSelection({ owningProjectRoot: args.projectRoot,
				operation: current.bindings.operation.kind === 'sliceImplement' ? 'sliceImplement' : 'changeImplement', instructions: args.instructions,
				contextSnapshot: { findingId: args.findingId, reworkPlanId: plan.planId }, buildLaunch: args.buildLaunch }) } })
		if (produced.execution.outcome === 'disputed') return { status: 'human', reason: 'Implementation dispute requires human resolution; no arbitration or replacement launch.', episodeId: episode.id }
		if (produced.stopRequested || stopped() || !produced.candidate) return { status: 'held', reason: 'Rework writer stopped or produced no ready Candidate.', episodeId: episode.id }
		const gate = await runCandidateGates({ store: args.store, projectRoot: args.projectRoot, candidateId: produced.candidate.id,
			attemptId: plan.attempt.id, step: 'repair', workspace: produced.resource.path, signal: args.signal })
		if (gate.stopRequested || stopped() || gate.gate.status !== 'passed') return { status: 'held', reason: 'Rework repair Gate did not pass.', episodeId: episode.id }
		const operation = (await args.store.read(operationSchema, args.operation.id))!
		const policy = { ...args, operation, candidate: produced.candidate, resource: produced.resource,
			runRole: async (invocation: Parameters<ConfiguredAssessmentRunner>[0]) => {
				assertNotStopped()
				const result = await args.runRole(invocation)
				assertNotStopped()
				return result
			} }
		const review = await runConfiguredAssessment({ ...policy, role: 'review' })
		const verifications = await admitTargetedVerification({ store: args.store, git: args.git, assessmentId: review.assessment.id,
			verificationPlans: [{ findingId: args.findingId, phase: 'repair', reuseGateId: gate.gate.id }], signal: args.signal, stopped, owningProjectRoot: args.projectRoot })
		const verified = verifications.find((item) => item.finding.id === args.findingId)
		if (!verified) throw new Error('Rework lacks independently admitted targeted verification.')
		const { gateId } = validateJson(verificationGateIdentityPipe, JSON.stringify(verified.receipt.payload), 'Rework verification Gate rejected')
		const unresolved = (await listCurrentFindings({ store: args.store, changeId: args.operation.changeId, operationId: args.operation.id })).filter((item) => item.finding.disposition === 'unresolved')
		if (unresolved.length) return { status: 'held', reason: 'Independent targeted verification retains unresolved Findings.', episodeId: episode.id }
		const config = await assertOwningExecutionConfig(args.store, args.projectRoot)
		assertNotStopped()
		if (config.config.work.audit[operation.kind === 'sliceImplement' ? 'slice' : 'change']) {
			const audit = await runConfiguredAssessment({ ...policy, role: 'audit' })
			if ((await persistAssessmentReportFindings({ store: args.store, assessmentId: audit.assessment.id, signal: args.signal, stopped })).length)
				return { status: 'held', reason: 'Corrective Audit added Findings in the same rework episode.', episodeId: episode.id }
			await observeCurrentAssessmentSource({ store: args.store, git: args.git, assessmentId: audit.assessment.id })
		}
		assertNotStopped()
		await closeFailureEpisodeWithEvidence({ store: args.store, episodeId: episode.id, expectedUsed: plan.episode.used, gateId, signal: args.signal, stopped })
		return { status: 'corrected', candidateId: produced.candidate.id, gateId, episodeId: episode.id }
	} catch (error) { return { status: 'held', reason: error instanceof Error ? error.message : String(error) } }
}
