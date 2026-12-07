import { randomUUID } from 'node:crypto'

import { loadPrompt } from '../prompts/load.ts'
import {
	assessmentSchema,
	candidateSchema,
	executionSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { verifyOperationCandidate, type ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { observeCurrentAssessmentSource } from './assessment.ts'
import {
	assertOwningExecutionConfig,
	runOwnedExecution,
	prepareOwnedWorktree,
	type OwnedExecutionResult,
} from './execution.ts'
import { assertCurrentCandidateGate, runCandidateGates } from './gates.ts'
import { reserveSliceImplementation, type WorkflowAction, type WorkflowRuntime } from './runner.ts'
import { resolveExecutionLaunchSelection, type BuildExecutionLaunch } from './turn.ts'
import { ensureWorkflowDraft, readyWorkflowDraft, type WorkflowDraftRuntime } from './workflow-draft.ts'
import { observeWorkflowCandidate } from './workflow-observer.ts'
import { recoverWorkflowOperation } from './workflow-recovery.ts'

export type WorkflowPhaseRuntime = WorkflowDraftRuntime & {
	store: WorkflowStore
	buildLaunch: BuildExecutionLaunch
	runRole: ConfiguredAssessmentRunner
	commitCount(workspace: string): Promise<number>
	/** Injectable OS launch only; production remains the read-only host observer. */
	deferObserverChecks?: boolean
	changeObserverLaunch?: import('./execution.ts').ExecutionLaunchSelection['launch']
}

/** Concrete initial producer path. Host reservations/actual worktree, original
 * child receipt, mandatory Gate and configured read-only audit remain separate.
 * A partial/unknown producer is never advanced to publication or acceptance. */
export async function implementWorkflowSlice(
	runtime: WorkflowPhaseRuntime,
	action: WorkflowAction,
	context: Parameters<WorkflowRuntime['step']>[1],
) {
	return withGitReadController(() => implementWorkflowSliceWithinReader(runtime, action, context))
}

async function implementWorkflowSliceWithinReader(
	runtime: WorkflowPhaseRuntime,
	action: WorkflowAction,
	context: Parameters<WorkflowRuntime['step']>[1],
) {
	if (context.stopped()) return { progress: false, reasons: ['Invocation interrupted before implementation.'] }
	const operation = action.operationId
		? await runtime.store.read(operationSchema, action.operationId)
		: await reserveSliceImplementation({
				store: runtime.store,
				changeId: action.changeId,
				sliceId: action.sliceIds[0]!,
				shippingRequest: context.shippingRequest,
			})
	if (!operation || operation.kind !== 'sliceImplement' || operation.changeId !== action.changeId)
		throw new Error('Implementation action differs from its exact host Operation.')
	const {
		executions,
		candidate: retainedCandidate,
		producer: retainedProducer,
		resource: retainedResource,
	} = await runtime.store.withSession(async () => {
		const executions = await runtime.store.readOperationRecords(executionSchema, operation.id)
		const candidate = (await runtime.store.readOperationRecords(candidateSchema, operation.id)).at(-1)
		const producer = candidate ? executions.find((e) => e.metadata.candidateId === candidate.id) : null
		const resource = producer
			? await runtime.store.read(resourceSchema, String(producer.metadata.resourceId))
			: null
		return { executions, candidate, producer, resource }
	})
	let produced: Pick<OwnedExecutionResult, 'candidate' | 'resource' | 'execution'>
	if (executions.length) {
		const candidate = retainedCandidate,
			producer = retainedProducer,
			resource = retainedResource
		if (!candidate || !producer || !resource || resource.state !== 'released')
			return recoverWorkflowOperation(runtime, operation)
		produced = { candidate, resource, execution: producer }
	} else {
		const config = await assertOwningExecutionConfig(runtime.store)
		const inputs = (await runtime.store.readReceiptKinds(['worktree-inputs-created'])).filter(
			(r) => r.operationId === operation.id && r.kind === 'worktree-inputs-created',
		)
		if (inputs.length > 1) throw new Error('Competing worktree preparation receipts; preserve resource.')
		const prepared = inputs.length
			? {
					worktreePath: String(
						(inputs[0]!.payload.workspaceBinding as { workspacePath: string }).workspacePath,
					),
					inputApplicationReceiptId: inputs[0]!.id,
				}
			: await prepareOwnedWorktree({
					store: runtime.store,
					operation,
					copyToWorktree: config.config.turn.copyToWorktree,
				})
		const attemptId = randomUUID(),
			instructions = `${await loadPrompt('implement')}\n\nHost-owned approved contract: ${JSON.stringify((await runtime.store.readChangeView(action.changeId))?.activeRevision?.contract)}. Only implement Slice ${action.sliceIds.join(', ')}; do not change approved breakdown or publish refs.`
		produced = await runOwnedExecution({
			store: runtime.store,
			git: createRepoGit(runtime.store.identity.projectRoot),
			operation,
			workspacePath: prepared.worktreePath,
			inputApplicationReceiptId: prepared.inputApplicationReceiptId,
			attempt: {
				id: attemptId,
				changeId: operation.changeId,
				operationId: operation.id,
				ordinal: '1',
				budget: '0',
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
				consumedAt: new Date().toISOString(),
			},
			destinationKey: operation.sourceRef!,
			instructions,
			contextSnapshot: { workflow: true, sliceIds: action.sliceIds },
			maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
			commitCount: runtime.commitCount,
			checkControl: async () =>
				context.stopped()
					? 'stopping'
					: ((await runtime.store.read(operationSchema, operation.id))?.desiredControl ?? 'stopping'),
			resolveSelection: () =>
				resolveExecutionLaunchSelection({
					owningProjectRoot: runtime.store.identity.projectRoot,
					operation: 'sliceImplement',
					instructions,
					contextSnapshot: { workflow: true, sliceIds: action.sliceIds },
					buildLaunch: runtime.buildLaunch,
				}),
		})
		return {
			progress: Boolean(produced.candidate),
			reasons: produced.candidate
				? []
				: [`Operation ${operation.id} has partial/unknown output; preserved for exact recovery.`],
		}
	}
	if (!produced.candidate || context.stopped())
		return {
			progress: false,
			reasons: [`Operation ${operation.id} is partial, disputed or interrupted; source/history preserved.`],
		}
	let candidate = produced.candidate,
		resource = produced.resource,
		attemptId = String(produced.execution.metadata.attemptId),
		verificationOperation = operation
	const phaseHistory = await runtime.store.readReceiptKinds([
		'workflow-draft-created',
		'workflow-observation-planned',
	])
	const draftCreated = phaseHistory.filter(
		(r) =>
			r.kind === 'workflow-draft-created' &&
			r.operationId === operation.id &&
			r.payload.candidateId === candidate.id,
	)
	const observationPlans = phaseHistory.filter(
		(r) =>
			r.kind === 'workflow-observation-planned' &&
			r.payload.originalCandidateId === candidate.id &&
			r.payload.reason === 'draft-publication',
	)
	if (draftCreated.length && !observationPlans.length) {
		await observeWorkflowCandidate(runtime.store, operation, candidate, 'draft-publication')
		return { progress: true, reasons: ['Draft source observer admitted; current checks follow.'] }
	}
	if (observationPlans.length) {
		const observed = await observeWorkflowCandidate(runtime.store, operation, candidate, 'draft-publication')
		candidate = observed.candidate
		resource = observed.resource
		attemptId = observed.attemptId
		verificationOperation = observed.operation
	}
	const retainedVerification = (await runtime.store.readReceiptKinds(['workflow-implementation-verified'])).filter(
		(r) =>
			r.kind === 'workflow-implementation-verified' &&
			r.operationId === verificationOperation.id &&
			r.payload.candidateId === candidate.id,
	)
	if (retainedVerification.length > 1) throw new Error('Competing implementation verification history; hold.')
	if (retainedVerification[0]) {
		const verified = retainedVerification[0]
		await assertCurrentCandidateGate({
			store: runtime.store,
			projectRoot: runtime.store.identity.projectRoot,
			workspace: resource.path,
			candidateId: candidate.id,
			attemptId,
			step: 'implement',
			gateId: String(verified.payload.gateId),
		})
		if (verified.payload.auditAssessmentId)
			await observeCurrentAssessmentSource({
				store: runtime.store,
				git: createRepoGit(runtime.store.identity.projectRoot),
				assessmentId: String(verified.payload.auditAssessmentId),
			})
		return {
			progress: false,
			reasons: [`Operation ${operation.id} implementation verified; awaiting separate exact integration.`],
		}
	}
	const git = createRepoGit(runtime.store.identity.projectRoot),
		resolution = await assertOwningExecutionConfig(runtime.store)
	const needsDraftObservation =
		resolution.config.ship.pr.slice && candidate.treeSha !== (await git.readCommit(candidate.baseSha!)).tree
	if (needsDraftObservation && !observationPlans.length) {
		const previousGates = (await runtime.store.list(gateSchema)).filter(
			(g) => g.candidateId === candidate.id && g.step === 'implement',
		)
		const originalVerification = await runCandidateGates({
			store: runtime.store,
			projectRoot: runtime.store.identity.projectRoot,
			workspace: resource.path,
			candidateId: candidate.id,
			attemptId,
			step: 'implement',
			reuseGateId: previousGates.sort((a, b) => a.createdAt.localeCompare(b.createdAt)).at(-1)?.id,
		})
		if (originalVerification.gate.status !== 'passed' && originalVerification.gate.status !== 'empty')
			return recoverWorkflowOperation(runtime, operation)
		if (!previousGates.length)
			return { progress: true, reasons: ['Exact implementation Gate admitted; source publication follows.'] }
		const draft = await ensureWorkflowDraft(
			runtime,
			{
				store: runtime.store,
				projectRoot: runtime.store.identity.projectRoot,
				workspace: resource.path,
				candidateId: candidate.id,
				attemptId,
				step: 'implement',
				gateId: originalVerification.gate.id,
			},
			context.shippingRequest?.id,
		)
		if (draft && 'sourcePublished' in draft)
			return { progress: true, reasons: ['Exact source publication admitted; draft creation follows.'] }
		if (!draft) throw new Error('Required draft is missing after source publication.')
		await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'workflow-draft-created',
			sourceId: candidate.sourceSha,
			baseId: candidate.baseSha,
			payload: { candidateId: candidate.id, pullRequestId: draft.id },
			createdAt: new Date().toISOString(),
		})
		return { progress: true, reasons: ['Exact draft created; observer admission follows.'] }
	}
	const { hadAudit, reuseGateId } = await runtime.store.withSession(async () => ({
		hadAudit: (await runtime.store.list(assessmentSchema)).some(
			(a) => a.operationId === verificationOperation.id && a.candidateId === candidate.id && a.role === 'audit',
		),
		reuseGateId: (await runtime.store.list(gateSchema))
			.filter((g) => g.candidateId === candidate.id && g.step === 'implement')
			.sort((a, b) => a.createdAt.localeCompare(b.createdAt))
			.at(-1)?.id,
	}))
	const verified = await verifyOperationCandidate({
		store: runtime.store,
		git,
		projectRoot: runtime.store.identity.projectRoot,
		operation: (await runtime.store.read(operationSchema, verificationOperation.id))!,
		candidate,
		resource,
		attemptId,
		phase: 'implement',
		reuseGateId,
		runRole: runtime.runRole,
	})
	if (context.stopped()) return { progress: false, reasons: ['Invocation interrupted; failure evidence retained.'] }
	if (!verified.accepted) return recoverWorkflowOperation(runtime, verificationOperation)
	if (needsDraftObservation && !hadAudit && verified.audit)
		return { progress: true, reasons: ['Exact implementation Audit admitted; PR readiness follows.'] }
	const readiness = await readyWorkflowDraft(
		runtime,
		{
			store: runtime.store,
			projectRoot: runtime.store.identity.projectRoot,
			workspace: resource.path,
			candidateId: candidate.id,
			attemptId,
			step: 'implement',
			gateId: verified.gate.gate.id,
		},
		verified.audit?.assessment.id,
		context.shippingRequest,
	)
	if (readiness) return readiness
	const prior = (await runtime.store.readReceiptKinds(['workflow-implementation-verified'])).filter(
		(r) =>
			r.kind === 'workflow-implementation-verified' &&
			r.operationId === operation.id &&
			r.payload.candidateId === candidate.id &&
			r.payload.gateId === verified.gate.gate.id,
	)
	if (prior.length)
		return {
			progress: false,
			reasons: [`Operation ${operation.id} implementation verified; awaiting separate exact integration.`],
		}
	await runtime.store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId: verificationOperation.changeId,
		operationId: verificationOperation.id,
		kind: 'workflow-implementation-verified',
		sourceId: verificationOperation.expectedSource,
		baseId: verificationOperation.expectedBase,
		payload: {
			candidateId: candidate.id,
			resourceId: resource.id,
			attemptId,
			gateId: verified.gate.gate.id,
			auditAssessmentId: verified.audit?.assessment.id ?? null,
			auditSkipped: verified.auditSkipped,
			originalOperationId: operation.id,
		},
		createdAt: new Date().toISOString(),
	})
	return { progress: true, reasons: [] }
}
