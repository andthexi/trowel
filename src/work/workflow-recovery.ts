import { randomUUID } from 'node:crypto'

import { attemptSchema, operationSchema, receiptSchema, type OperationRecord } from '../storages/models.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { recoverOperationGate } from './assessment-policy.ts'
import { continueOwnedExecution } from './execution.ts'
import { listCurrentFindings } from './findings.ts'
import { readGateFailureEvidence, type GateRunResult } from './gates.ts'
import { recoverMechanicalExecution } from './mechanical-recovery.ts'
import { readWriterClaim } from './ownership.ts'
import { reworkFinding } from './rework.ts'
import { resolveExecutionLaunchSelection } from './turn.ts'
import type { WorkflowPhaseRuntime } from './workflow-phases.ts'

/** Durable failure routing reuses accepted recovery/rework allowances. Restart,
 * polling and config edits do not manufacture another plan/attempt. */
export async function recoverWorkflowOperation(runtime: WorkflowPhaseRuntime, operation: OperationRecord) {
	const { view, currentFindings } = await runtime.store.withSession(async () => ({
		view: (await runtime.store.readOperationView(operation.id))!,
		currentFindings: await listCurrentFindings({
			store: runtime.store,
			changeId: operation.changeId,
			operationId: operation.id,
		}),
	}))
	const candidates = view.candidates.sort((a, b) => a.createdAt.localeCompare(b.createdAt))
	const candidate = candidates.at(-1)
	const execution = candidate
		? view.executions.find((e) => e.metadata.candidateId === candidate.id)
		: view.executions
				.filter((e) => e.metadata.gateId === undefined && e.harness.name !== 'workflow-assessment')
				.at(-1)
	const resource = execution ? view.resources.find((r) => r.id === execution.metadata.resourceId) : null
	if (!execution || !resource)
		return {
			progress: false,
			reasons: ['Failure has no exact retained execution/resource; preserve unknown writer.'],
		}
	const findings = candidate ? currentFindings.filter((f) => f.finding.disposition === 'unresolved') : []
	const failedGate = candidate
		? view.gates.filter((g) => g.candidateId === candidate.id && g.status === 'failed').at(-1)
		: null
	const pendingRework = view.receipts.filter(
		(r) =>
			r.kind === 'workflow-recovery-selected' &&
			r.payload.kind === 'rework' &&
			view.receipts.some(
				(plan) =>
					plan.id === r.payload.planId &&
					plan.kind === 'failure-attempt-planned' &&
					view.failureEpisodes.some((episode) => episode.id === plan.payload.episodeId && episode.open),
			),
	)
	if (pendingRework.length > 1)
		return {
			progress: false,
			reasons: ['Competing incomplete rework verification selections; preserve without new attempt.'],
		}
	if (pendingRework[0]) {
		const selected = pendingRework[0]
		const result = await reworkFinding({
			...runtime,
			operation: (await runtime.store.read(operationSchema, operation.id))!,
			git: createRepoGit(runtime.store.identity.projectRoot),
			projectRoot: runtime.store.identity.projectRoot,
			findingId: String(selected.payload.failureId),
			planId: String(selected.payload.planId),
			attemptId: String(selected.payload.attemptId),
			grantId: selected.payload.grantId === null ? null : String(selected.payload.grantId),
			instructions: 'Complete exact original Finding verification without a replacement writer or allowance.',
			deferVerification: true,
		})
		return {
			progress: result.status === 'corrected' || result.status === 'produced',
			reasons: result.status === 'corrected' || result.status === 'produced' ? [] : [result.reason],
		}
	}
	const failureId = findings[0]?.finding.id ?? failedGate?.id ?? execution.id
	const kind = findings.length ? 'rework' : candidate ? 'gate' : 'mechanical'
	const grants = view.grants
	const grant = grants.at(-1)
	const prior = view.receipts.filter(
		(r) =>
			r.kind === 'workflow-recovery-selected' &&
			r.payload.failureId === failureId &&
			r.payload.kind === kind &&
			(r.payload.grantId ?? null) === (grant?.id ?? null),
	)
	if (prior.length > 1) throw new Error('Competing workflow recovery selections; no new allowance.')
	const selected =
		prior[0] ??
		(await runtime.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'workflow-recovery-selected',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: { failureId, kind, grantId: grant?.id ?? null, planId: randomUUID(), attemptId: randomUUID() },
			createdAt: new Date().toISOString(),
		}))
	const common = {
		...runtime,
		grantId: grant?.id ?? null,
		operation: (await runtime.store.read(operationSchema, operation.id))!,
		git: createRepoGit(runtime.store.identity.projectRoot),
		projectRoot: runtime.store.identity.projectRoot,
		planId: String(selected.payload.planId),
		attemptId: String(selected.payload.attemptId),
		instructions: `Correct the exact ${kind} failure ${failureId} within the approved contract. Preserve prior work and normal hooks; do not change verification policy, approved breakdown, or publish refs.`,
	}
	if (!candidate) {
		if (
			execution.outcome === 'interrupted' ||
			execution.outcome?.startsWith('partial:') ||
			execution.outcome === 'source-uncommitted-hold'
		) {
			const claim = readWriterClaim(resource),
				attempt = claim ? await runtime.store.read(attemptSchema, claim.attemptId) : null
			if (!claim?.checkpointId || !attempt || claim.phase !== 'stopped')
				return {
					progress: false,
					reasons: ['Continuation requires exact acknowledged stopped writer checkpoint; no replacement.'],
				}
			const result = await continueOwnedExecution({
				store: runtime.store,
				git: common.git,
				operation: common.operation,
				attempt,
				resourceId: resource.id,
				executionId: execution.id,
				checkpointId: claim.checkpointId,
				workspacePath: resource.path,
				destinationKey: claim.destinationKey,
				instructions: common.instructions,
				contextSnapshot: { workflowContinuation: execution.id },
				maxConcurrent:
					(await (await import('./execution.ts')).assertOwningExecutionConfig(runtime.store)).config.turn
						.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
				commitCount: runtime.commitCount,
				resolveSelection: () =>
					resolveExecutionLaunchSelection({
						owningProjectRoot: runtime.store.identity.projectRoot,
						operation: operation.kind === 'sliceImplement' ? 'sliceImplement' : 'changeImplement',
						instructions: common.instructions,
						contextSnapshot: { workflowContinuation: execution.id },
						buildLaunch: runtime.buildLaunch,
					}),
			})
			return {
				progress: Boolean(result.candidate),
				reasons: result.candidate ? [] : ['Same Attempt continuation retained without acceptance.'],
			}
		}
		if (
			execution.outcome === 'disputed' ||
			(!execution.outcome?.startsWith('failed:') && !execution.outcome?.startsWith('invalid-output:'))
		)
			return {
				progress: false,
				reasons: [
					`Execution ${execution.id} requires its exact human/continuation checkpoint; no replacement writer.`,
				],
			}
		const result = await recoverMechanicalExecution({
			...common,
			executionId: execution.id,
			resourceId: resource.id,
		})
		return {
			progress: result.status === 'corrected',
			reasons: result.status === 'corrected' ? [] : [result.reason],
		}
	}
	if (findings[0]) {
		const result = await reworkFinding({ ...common, findingId: findings[0].finding.id, deferVerification: true })
		return {
			progress: result.status === 'corrected' || result.status === 'produced',
			reasons: result.status === 'corrected' || result.status === 'produced' ? [] : [result.reason],
		}
	}
	if (!failedGate)
		return { progress: false, reasons: ['No current failed Gate or unresolved Finding authorizes a correction.'] }
	const gateExecution = view.executions.find((e) => e.metadata.gateId === failedGate.id)
	if (!gateExecution) throw new Error('Failed Gate Execution missing; no classifier.')
	const failureEvidence = await readGateFailureEvidence({
		store: runtime.store,
		gateId: failedGate.id,
		executionId: gateExecution.id,
	})
	const failureGate: GateRunResult = {
		gate: failedGate,
		executionId: gateExecution.id,
		failureEvidence,
		outputAppendFailures: [],
		reused: false,
		reuseMissReason: null,
	}
	const result = await recoverOperationGate({
		...common,
		candidate,
		resource,
		workspacePath: resource.path,
		failureGate,
		failureEvidence,
		contextSnapshot: { workflowFailureId: failureId },
	})
	if (result.status === 'corrected') return { progress: true, reasons: [] }
	return { progress: false, reasons: [result.reason] }
}
