import { v } from 'valleyed'

import { resolveHarnessForOperation, type HarnessConfig, type HarnessOperation } from '../config/schema.ts'
import { loadPrompt } from '../prompts/load.ts'
import {
	assessmentSchema,
	candidateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
} from '../storages/models.ts'
import type { CandidateRecord, OperationRecord, ResourceRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import {
	observeCurrentAssessmentSource,
	runReadOnlyAssessment,
	type AssessmentAdmission,
	type AssessmentContextSelection,
	type AssessmentRoleInvocation,
	type AssessmentRoleResult,
	type ReadOnlyAssessmentRole,
} from './assessment.ts'
import { assertOwningExecutionConfig, type OwnedExecutionResult } from './execution.ts'
import { recoverFailedGate, type FailureRecoveryArgs, type FailureRecoveryResult } from './failure-recovery.ts'
import {
	admitTargetedVerification,
	persistAssessmentReportFindings,
	type FindingEntry,
	type VerificationAdmission,
} from './findings.ts'
import { assertCurrentCandidateGate, runCandidateGates, type GatePhase, type GateRunResult } from './gates.ts'

export type ConfiguredAssessmentRunner = (
	invocation: AssessmentRoleInvocation & {
		harness: HarnessConfig
		harnessOperation: HarnessOperation
		instructions: string
	},
) => Promise<AssessmentRoleResult>

type PolicyArgs = {
	store: WorkflowStore
	git: GitOps
	projectRoot: string
	operation: OperationRecord
	candidate: CandidateRecord
	resource: ResourceRecord
	runRole: ConfiguredAssessmentRunner
	signal?: AbortSignal
}

const operationScopePipe = v.object({
	kind: v.in(['sliceImplement', 'changeImplement', 'sliceMerge', 'changeMerge', 'postMerge'] as const),
	sliceIds: v.array(v.string()),
})

function scope(operation: OperationRecord): 'slice' | 'change' {
	const admitted = validateJson(operationScopePipe, JSON.stringify(operation), 'Assessment operation scope rejected')
	return admitted.kind === 'sliceImplement' ||
		admitted.kind === 'sliceMerge' ||
		(admitted.kind === 'postMerge' && admitted.sliceIds.length > 0)
		? 'slice'
		: 'change'
}

async function withPolicyStop<T>(run: (stopped: () => boolean) => Promise<T>, signal?: AbortSignal): Promise<T> {
	let stopping = signal?.aborted ?? false
	const stop = () => {
		stopping = true
	}
	process.once('SIGINT', stop)
	signal?.addEventListener('abort', stop, { once: true })
	try {
		return await withGitReadController(() => run(() => stopping))
	} finally {
		process.removeListener('SIGINT', stop)
		signal?.removeEventListener('abort', stop)
	}
}

/** Refresh the owning project and operation-specific harness at the actual role call. */
export async function runConfiguredAssessment(
	args: PolicyArgs & {
		role: ReadOnlyAssessmentRole
		context?: AssessmentContextSelection
	},
): Promise<AssessmentAdmission> {
	return withPolicyStop(async (stopped) => {
		const selectedScope = scope(args.operation)
		const harnessOperation: HarnessOperation =
			args.role === 'classifier'
				? 'failureClassify'
				: args.role === 'audit'
					? selectedScope === 'slice'
						? 'sliceAudit'
						: 'changeAudit'
					: selectedScope === 'slice'
						? 'sliceReview'
						: 'changeReview'
		return runReadOnlyAssessment({
			store: args.store,
			git: args.git,
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			candidateId: args.candidate.id,
			resourceId: args.resource.id,
			workspacePath: args.resource.path,
			role: args.role,
			context: args.context,
			signal: args.signal,
			runRole: async (invocation) => {
				const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
				if (stopped()) throw new Error('Configured assessment stopped before role execution.')
				if (invocation.operation.kind !== args.operation.kind)
					throw new Error('Assessment operation scope changed before role execution.')
				const harness = structuredClone(resolveHarnessForOperation(resolution.config, harnessOperation))
				const result = await args.runRole({
					...invocation,
					harness,
					harnessOperation,
					instructions: await loadPrompt(args.role),
				})
				await assertOwningExecutionConfig(args.store, args.projectRoot)
				if (stopped()) throw new Error('Configured assessment stopped before report admission.')
				return result
			},
		})
	}, args.signal)
}

export type CandidateAssessmentResult = {
	gate: GateRunResult
	audit: AssessmentAdmission | null
	findings: FindingEntry[]
	auditSkipped: boolean
	accepted: boolean
}

/** Gates remain mandatory when broad audit is disabled; empty policy is not a CI pass. */
export async function verifyOperationCandidate(
	args: PolicyArgs & { attemptId: string; phase: GatePhase; reuseGateId?: string },
): Promise<CandidateAssessmentResult> {
	return withPolicyStop(async (stopped) => {
		const selectedScope = scope(args.operation)
		await assertOwningExecutionConfig(args.store, args.projectRoot)
		const gate = await runCandidateGates({
			store: args.store,
			candidateId: args.candidate.id,
			attemptId: args.attemptId,
			step: args.phase,
			reuseGateId: args.reuseGateId,
			projectRoot: args.projectRoot,
			workspace: args.resource.path,
			signal: args.signal,
		})
		if (stopped() || gate.stopRequested || (gate.gate.status !== 'passed' && gate.gate.status !== 'empty'))
			return { gate, audit: null, findings: [], auditSkipped: false, accepted: false }

		const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
		if (stopped()) return { gate, audit: null, findings: [], auditSkipped: false, accepted: false }
		const assertGateCurrent = () =>
			assertCurrentCandidateGate({
				store: args.store,
				projectRoot: args.projectRoot,
				workspace: args.resource.path,
				candidateId: args.candidate.id,
				attemptId: args.attemptId,
				step: args.phase,
				gateId: gate.gate.id,
				signal: args.signal,
			})
		if (!resolution.config.work.audit[selectedScope]) {
			await assertGateCurrent()
			return { gate, audit: null, findings: [], auditSkipped: true, accepted: !stopped() }
		}
		const priorAudits = (await args.store.readReceiptKinds(['assessment-admitted'])).filter(
			(r) =>
				r.kind === 'assessment-admitted' &&
				r.operationId === args.operation.id &&
				r.payload.candidateId === args.candidate.id &&
				r.payload.role === 'audit' &&
				(r.payload.context as { scope?: { kind?: string } } | undefined)?.scope?.kind === 'candidate',
		)
		if (priorAudits.length > 1) throw new Error('Competing current Candidate Audits; preserve without replacement.')
		let audit: AssessmentAdmission
		if (priorAudits[0]) {
			const current = await observeCurrentAssessmentSource({
				store: args.store,
				git: args.git,
				assessmentId: String(priorAudits[0].payload.assessmentId),
			})
			audit = {
				assessment: current.assessment,
				receipt: priorAudits[0],
				report: current.assessment.report as import('./verdict.ts').AuditReport,
				sourceKey: current.sourceKey,
				context: current.context,
				contextKey: current.contextKey,
			}
		} else audit = await runConfiguredAssessment({ ...args, role: 'audit' })
		if (stopped()) return { gate, audit, findings: [], auditSkipped: false, accepted: false }
		const recorded = (
			await (
				await import('./findings.ts')
			).listCurrentFindings({
				store: args.store,
				changeId: args.operation.changeId,
				operationId: args.operation.id,
			})
		).filter((f) => f.finding.version.startsWith(`${audit.assessment.id}:`))
		const findings = recorded.length
			? recorded
			: await persistAssessmentReportFindings({
					store: args.store,
					assessmentId: audit.assessment.id,
					signal: args.signal,
					stopped,
				})
		await observeCurrentAssessmentSource({ store: args.store, git: args.git, assessmentId: audit.assessment.id })
		if (findings.length === 0) await assertGateCurrent()
		if (stopped()) return { gate, audit, findings, auditSkipped: false, accepted: false }
		return { gate, audit, findings, auditSkipped: false, accepted: findings.length === 0 }
	}, args.signal)
}

/** Targeted review never consults the broad-audit switch. */
export async function verifyOperationFindings(
	args: PolicyArgs & {
		context: Extract<AssessmentContextSelection, { kind: 'feedback' }>
		verificationPlans: Array<{ findingId: string; phase: GatePhase }>
		resumeAssessmentId?: string
	},
): Promise<VerificationAdmission[]> {
	return withPolicyStop(async (stopped) => {
		if (args.resumeAssessmentId !== undefined) {
			await assertOwningExecutionConfig(args.store, args.projectRoot)
			const { id } = validateJson(
				v.object({ id: assessmentSchema.fields.id.pipe }),
				JSON.stringify({ id: args.resumeAssessmentId }),
				'Review continuation identity rejected',
			)
			const current = await observeCurrentAssessmentSource({ store: args.store, git: args.git, assessmentId: id })
			const requested = args.context.feedback
				.map(({ id, version }) => ({ id, version }))
				.sort((left, right) => left.id.localeCompare(right.id) || left.version.localeCompare(right.version))
			const actual =
				current.context.scope.kind === 'feedback'
					? current.context.scope.feedback.map(({ id, version }) => ({ id, version }))
					: null
			if (
				current.assessment.role !== 'review' ||
				current.assessment.changeId !== args.operation.changeId ||
				current.assessment.operationId !== args.operation.id ||
				current.bindings.candidate.id !== args.candidate.id ||
				current.bindings.resource.id !== args.resource.id ||
				current.workspacePath !== args.resource.path ||
				JSON.stringify(requested) !== JSON.stringify(actual)
			)
				throw new Error('Review continuation differs from exact Operation/Candidate/resource/Feedback context.')
			return admitTargetedVerification({
				store: args.store,
				git: args.git,
				assessmentId: id,
				verificationPlans: args.verificationPlans,
				signal: args.signal,
				stopped,
				resume: true,
				owningProjectRoot: args.projectRoot,
			})
		}
		const review = await runConfiguredAssessment({ ...args, role: 'review', context: args.context })
		return admitTargetedVerification({
			store: args.store,
			git: args.git,
			assessmentId: review.assessment.id,
			verificationPlans: args.verificationPlans,
			signal: args.signal,
			stopped,
			owningProjectRoot: args.projectRoot,
		})
	}, args.signal)
}

/** Wire failed-Gate correction back through fresh configured audit, not a writing assessor. */
export async function recoverOperationGate(
	args: Omit<FailureRecoveryArgs, 'runClassifier' | 'reassess'> & {
		runRole: ConfiguredAssessmentRunner
	},
): Promise<FailureRecoveryResult> {
	const selectedScope = scope(args.operation)
	return recoverFailedGate({
		...args,
		runClassifier: async (invocation) => {
			const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
			return args.runRole({
				...invocation,
				harnessOperation: 'failureClassify',
				harness: structuredClone(resolveHarnessForOperation(resolution.config, 'failureClassify')),
				instructions: await loadPrompt('classifier'),
			})
		},
		reassess: async (produced: OwnedExecutionResult, verification: GateRunResult) => {
			const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
			if (!produced.candidate) throw new Error('Corrective audit requires an admitted Candidate.')
			const assertGateCurrent = () =>
				assertCurrentCandidateGate({
					store: args.store,
					projectRoot: args.projectRoot,
					workspace: produced.resource.path,
					candidateId: produced.candidate!.id,
					attemptId: produced.execution.metadata.attemptId as string,
					step: 'repair',
					gateId: verification.gate.id,
					signal: args.signal,
				})
			if (!resolution.config.work.audit[selectedScope]) {
				await assertGateCurrent()
				return true
			}
			const operation = await args.store.read(operationSchema, args.operation.id)
			const candidate = await args.store.read(candidateSchema, produced.candidate.id)
			const resource = await args.store.read(resourceSchema, produced.resource.id)
			if (!operation || !candidate || !resource)
				throw new Error('Corrective audit lost its exact persisted bindings.')
			const audit = await runConfiguredAssessment({ ...args, operation, candidate, resource, role: 'audit' })
			const findings = await persistAssessmentReportFindings({
				store: args.store,
				assessmentId: audit.assessment.id,
				signal: args.signal,
			})
			await observeCurrentAssessmentSource({
				store: args.store,
				git: args.git,
				assessmentId: audit.assessment.id,
			})
			if (findings.length)
				await args.store.insertImmutable(receiptSchema, {
					id: (await import('node:crypto')).randomUUID(),
					changeId: operation.changeId,
					operationId: operation.id,
					kind: 'recovery-reassessment-findings',
					sourceId: candidate.sourceSha,
					baseId: candidate.baseSha,
					payload: {
						planId: args.planId,
						assessmentId: audit.assessment.id,
						findingIds: findings.map((entry) => entry.finding.id),
					},
					createdAt: new Date().toISOString(),
				})
			if (findings.length === 0) await assertGateCurrent()
			return findings.length === 0
		},
	})
}
