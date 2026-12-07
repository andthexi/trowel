import { randomUUID } from 'node:crypto'

import {
	candidateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { verifyOperationCandidate, type ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { observeCurrentAssessmentSource } from './assessment.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { assertCurrentCandidateGate } from './gates.ts'
import { prepareIntegration, publishHostIntegration, type PreparedIntegration } from './integration.ts'
import { createOperationCheckpoint, readExactOperationCheckpointProducer } from './operations.ts'
import { withInvocationClaim } from './ownership.ts'
import { readWorkflowAssessmentEvidence } from './workflow-readiness.ts'

export type WorkflowIntegrationRuntime = { store: WorkflowStore; runRole: ConfiguredAssessmentRunner }

/** Exact assembled preparation remains separate from approval/publication.
 * Crash after admission/assembly is a hold, never a replacement assembly. */
export async function prepareWorkflowIntegration(
	runtime: WorkflowIntegrationRuntime,
	operation: OperationRecord,
): Promise<PreparedIntegration> {
	return withGitReadController(() => prepareWorkflowIntegrationWithinReader(runtime, operation))
}

async function prepareWorkflowIntegrationWithinReader(
	runtime: WorkflowIntegrationRuntime,
	operation: OperationRecord,
): Promise<PreparedIntegration> {
	const { rows, proof, candidate, resource } = await runtime.store.withSession(async () => {
		const rows = await runtime.store.readReceiptKinds([
			'workflow-implementation-verified',
			'workflow-integration-requested',
			'integration-assembled',
		])
		const verified = rows.filter(
			(r) => r.kind === 'workflow-implementation-verified' && r.operationId === operation.id,
		)
		if (verified.length !== 1)
			throw new Error(
				'Integration needs one exact verified implementation; preserve competing or missing history.',
			)
		const proof = verified[0]!
		return {
			rows,
			proof,
			candidate: await runtime.store.read(candidateSchema, String(proof.payload.candidateId)),
			resource: await runtime.store.read(resourceSchema, String(proof.payload.resourceId)),
		}
	})
	if (!candidate || !resource || candidate.operationId !== operation.id || resource.operationId !== operation.id)
		throw new Error('Implementation verification bindings are missing or foreign.')
	const args = {
		store: runtime.store,
		projectRoot: runtime.store.identity.projectRoot,
		workspace: resource.path,
		candidateId: candidate.id,
		attemptId: String(proof.payload.attemptId),
		step:
			operation.metadata.integratedRepair === true
				? ('repair' as const)
				: operation.sliceIds.length === 0
					? ('change-assess' as const)
					: ('implement' as const),
		gateId: String(proof.payload.gateId),
	}
	const config = await assertOwningExecutionConfig(runtime.store)
	const existing = rows.filter((r) => r.kind === 'workflow-integration-requested' && r.operationId === operation.id)
	if (existing.length > 1) throw new Error('Competing integration plans; no duplicate assembly.')
	const integrationId = existing[0] ? String(existing[0].payload.integrationOperationId) : randomUUID()
	if (existing[0]) {
		const assembled = rows.filter((r) => r.kind === 'integration-assembled' && r.operationId === integrationId)
		if (assembled.length !== 1)
			throw new Error(
				'Prior integration preparation is incomplete; retain its branch/workspace and inspect without rebuilding.',
			)
		const { current, merged } = await runtime.store.withSession(async () => ({
			current: await runtime.store.read(operationSchema, integrationId),
			merged: await runtime.store.read(candidateSchema, String(assembled[0]!.payload.candidateId)),
		}))
		if (!current || !merged) throw new Error('Integration assembled history lacks exact projections.')
		return {
			operation: current,
			candidate: merged,
			attemptId: String(assembled[0]!.payload.attemptId),
			workspace: String(assembled[0]!.payload.workspace),
			receipt: assembled[0]!,
		}
	}
	await assertCurrentCandidateGate(args)
	if (proof.payload.auditAssessmentId)
		await observeCurrentAssessmentSource({
			store: runtime.store,
			git: createRepoGit(runtime.store.identity.projectRoot),
			assessmentId: String(proof.payload.auditAssessmentId),
		})
	await runtime.store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId: operation.changeId,
		operationId: operation.id,
		kind: 'workflow-integration-requested',
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload: {
			integrationOperationId: integrationId,
			implementationCandidateId: candidate.id,
			implementationGateId: args.gateId,
		},
		createdAt: new Date().toISOString(),
	})
	if (!operation.destinationRef)
		throw new Error('Implementation destination missing; no implicit integration target.')
	const remoteBase = await createRepoGit(runtime.store.identity.projectRoot).readRemoteBranch(
		operation.destinationRef.slice('refs/heads/'.length),
	)
	if (!remoteBase)
		throw new Error('Exact integration destination is missing remotely; preserve intent without fallback.')
	return prepareIntegration({
		store: runtime.store,
		implementation: args,
		operationId: integrationId,
		method: config.config.ship.mergeMethod,
		destinationRef: operation.destinationRef,
		remoteBase,
	})
}

export async function verifyWorkflowIntegration(runtime: WorkflowIntegrationRuntime, prepared: PreparedIntegration) {
	const { source, rows } = await runtime.store.withSession(async () => ({
		source: (await runtime.store.readOperationRecords(resourceSchema, prepared.operation.id)).find(
			(r) => r.executionId !== null,
		),
		rows: (await runtime.store.readReceiptKinds(['workflow-integration-verified'])).filter(
			(r) =>
				r.kind === 'workflow-integration-verified' &&
				r.operationId === prepared.operation.id &&
				r.payload.candidateId === prepared.candidate.id,
		),
	}))
	if (!source || source.state !== 'released')
		throw new Error('Integration resource has no physical stopped producer.')
	const phase = prepared.operation.sliceIds.length ? ('slice-merge' as const) : ('change-merge' as const)
	if (rows.length > 1) throw new Error('Competing assembled verification history.')
	if (rows[0]) {
		const proof = rows[0],
			gate = {
				store: runtime.store,
				projectRoot: runtime.store.identity.projectRoot,
				workspace: prepared.workspace,
				candidateId: prepared.candidate.id,
				attemptId: prepared.attemptId,
				step: phase,
				gateId: String(proof.payload.gateId),
			}
		await assertCurrentCandidateGate(gate)
		if (proof.payload.auditAssessmentId)
			await observeCurrentAssessmentSource({
				store: runtime.store,
				git: createRepoGit(runtime.store.identity.projectRoot),
				assessmentId: String(proof.payload.auditAssessmentId),
			})
		return {
			gate,
			auditAssessmentId: proof.payload.auditAssessmentId ? String(proof.payload.auditAssessmentId) : undefined,
		}
	}
	const current = (await runtime.store.read(operationSchema, prepared.operation.id))!
	const verified = await verifyOperationCandidate({
		store: runtime.store,
		git: createRepoGit(runtime.store.identity.projectRoot),
		projectRoot: runtime.store.identity.projectRoot,
		operation: current,
		candidate: prepared.candidate,
		resource: source,
		attemptId: prepared.attemptId,
		phase,
		runRole: runtime.runRole,
	})
	if (!verified.accepted)
		throw new Error('Assembled current Gate/audit has unresolved failures; no publication authorized.')
	await runtime.store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId: current.changeId,
		operationId: current.id,
		kind: 'workflow-integration-verified',
		sourceId: current.expectedSource,
		baseId: current.expectedBase,
		payload: {
			candidateId: prepared.candidate.id,
			gateId: verified.gate.gate.id,
			auditAssessmentId: verified.audit?.assessment.id ?? null,
		},
		createdAt: new Date().toISOString(),
	})
	return {
		gate: {
			store: runtime.store,
			projectRoot: runtime.store.identity.projectRoot,
			workspace: prepared.workspace,
			candidateId: prepared.candidate.id,
			attemptId: prepared.attemptId,
			step: phase,
			gateId: verified.gate.gate.id,
		},
		auditAssessmentId: verified.audit?.assessment.id,
	}
}

/** Configured native approval is independent from Ship intent and provider PR.
 * This helper never manufactures a human Decision when approval is disabled. */
export async function workflowIntegrationApproval(
	runtime: WorkflowIntegrationRuntime,
	prepared: PreparedIntegration,
	gate: Awaited<ReturnType<typeof verifyWorkflowIntegration>>['gate'],
) {
	const config = await assertOwningExecutionConfig(runtime.store)
	const required = config.config.ship.review[prepared.operation.sliceIds.length ? 'slice' : 'change']
	if (!required) return { required, ready: true, checkpointId: null }
	const operation = (await runtime.store.read(operationSchema, prepared.operation.id))!
	const context = {
		changeId: operation.changeId,
		projectRoot: gate.projectRoot,
		workspace: gate.workspace,
		candidateId: gate.candidateId,
		attemptId: gate.attemptId,
		step: gate.step,
		gateId: gate.gateId,
	}
	if (
		(operation.metadata.approvalCheckpoint as { disposition?: string } | undefined)?.disposition === 'approved' &&
		(await readExactOperationCheckpointProducer({
			store: runtime.store,
			currentOperation: operation,
			gateContext: context,
		}))
	)
		return { required, ready: true, checkpointId: null }
	const checkpoints = (await runtime.store.readReceiptKinds(['operation-checkpoint'])).filter(
		(r) =>
			r.kind === 'operation-checkpoint' &&
			r.operationId === operation.id &&
			(r.payload.binding as { candidate?: { id?: string } })?.candidate?.id === prepared.candidate.id,
	)
	const checkpoint = checkpoints.length
		? checkpoints.at(-1)!.id
		: (
				await createOperationCheckpoint({
					store: runtime.store,
					changeId: operation.changeId,
					operationId: operation.id,
					candidateId: prepared.candidate.id,
					gateContext: context,
				})
			).checkpoint.id
	return { required, ready: false, checkpointId: checkpoint }
}

export async function publishWorkflowHostIntegration(
	runtime: WorkflowIntegrationRuntime,
	prepared: PreparedIntegration,
	shippingRequestId?: string,
) {
	const published = (await runtime.store.readReceiptKinds(['integration-published'])).filter(
		(r) =>
			r.kind === 'integration-published' &&
			r.operationId === prepared.operation.id &&
			r.payload.assemblyReceiptId === prepared.receipt.id,
	)
	if (published.length > 1)
		throw new Error('Competing published integration history; preserve without another effect.')
	if (published[0]) {
		await readPublishedWorkflowVerification(runtime, prepared, published[0])
		return { progress: true, reasons: [], integration: published[0] }
	}
	const verified = await verifyWorkflowIntegration(runtime, prepared),
		approval = await workflowIntegrationApproval(runtime, prepared, verified.gate)
	if (!approval.ready)
		return {
			progress: false,
			reasons: [
				`Operation ${prepared.operation.id} requires native approval checkpoint ${approval.checkpointId}.`,
			],
		}
	const rows = (await runtime.store.readReceiptKinds(['integration-publication-planned'])).filter(
		(r) => r.kind === 'integration-publication-planned' && r.payload.assemblyReceiptId === prepared.receipt.id,
	)
	if (rows.length > 1) throw new Error('Competing publication intents; preserve unknown result.')
	const result = await publishHostIntegration({
		store: runtime.store,
		prepared,
		...verified,
		requestId: rows[0]?.id ?? randomUUID(),
		requireApproval: approval.required,
		shippingRequestId,
	})
	return { progress: true, reasons: [], integration: result }
}

/** Admission after exact real publication/verification. Automatic policy is
 * recorded as automatic, never forged into a human Decision. */
export async function acceptWorkflowSliceIntegration(
	runtime: WorkflowIntegrationRuntime,
	prepared: PreparedIntegration,
	integration: ReceiptRecord,
) {
	return withInvocationClaim(runtime.store, async () => {
		if (
			integration.kind !== 'integration-published' ||
			integration.operationId !== prepared.operation.id ||
			integration.payload.candidateId !== prepared.candidate.id ||
			!prepared.operation.destinationRef?.startsWith('refs/heads/')
		)
			throw new Error('Slice acceptance lacks exact publication binding.')
		if (JSON.stringify(await runtime.store.read(receiptSchema, integration.id)) !== JSON.stringify(integration))
			throw new Error('Integration publication receipt changed before acceptance.')
		const verified = await readPublishedWorkflowVerification(runtime, prepared, integration),
			approval = await workflowIntegrationApproval(runtime, prepared, verified.gate)
		if (!approval.ready) throw new Error('Current exact native approval is missing; no acceptance.')
		const git = createRepoGit(runtime.store.identity.projectRoot)
		if (
			(await git.readRemoteBranch(prepared.operation.destinationRef.slice('refs/heads/'.length))) !==
			integration.payload.landedCommit
		)
			throw new Error('Destination advanced before exact acceptance; preserve integration history and hold.')
		return runtime.store.withSession(async () => {
			const current = (await runtime.store.read(operationSchema, prepared.operation.id))!
			if (current.desiredControl !== 'running') throw new Error('Integration stopped before acceptance.')
			const prior = (await runtime.store.readReceiptKinds(['workflow-slices-accepted'])).filter(
				(r) => r.kind === 'workflow-slices-accepted' && r.operationId === current.id,
			)
			if (prior.length) return prior[0]!
			const accepted: ReceiptRecord = {
				id: randomUUID(),
				changeId: current.changeId,
				operationId: current.id,
				kind: 'workflow-slices-accepted',
				sourceId: current.expectedSource,
				baseId: current.expectedBase,
				payload: {
					revisionId: current.revisionId,
					sliceIds: current.sliceIds,
					candidateId: prepared.candidate.id,
					integrationId: integration.id,
					gateId: verified.gate.gateId,
					auditAssessmentId: verified.auditAssessmentId ?? null,
					nativeApproval: approval.required ? 'human-backed' : 'not-required',
					landed: integration.payload.landedCommit,
				},
				createdAt: new Date().toISOString(),
			}
			await runtime.store.insertImmutable(receiptSchema, accepted)

			const sourceCandidateId = prepared.receipt.payload.sourceCandidateId
			const sourceCandidate = await runtime.store.read(candidateSchema, String(sourceCandidateId))
			const implementation = sourceCandidate
				? await runtime.store.read(operationSchema, sourceCandidate.operationId)
				: null
			if (implementation)
				await runtime.store.insertImmutable(receiptSchema, {
					...accepted,
					id: randomUUID(),
					operationId: implementation.id,
					kind: 'workflow-implementation-integrated',
					sourceId: implementation.expectedSource,
					baseId: implementation.expectedBase,
				})
			return accepted
		})
	})
}

/** Exact published history is reconciled by readback, never another push. */
async function readPublishedWorkflowVerification(
	runtime: WorkflowIntegrationRuntime,
	prepared: PreparedIntegration,
	integration: ReceiptRecord,
) {
	const rows = await runtime.store.readReceiptKinds([
		'workflow-integration-verified',
		'integration-publication-planned',
	])
	const proofs = rows.filter(
		(r) =>
			r.kind === 'workflow-integration-verified' &&
			r.operationId === prepared.operation.id &&
			r.payload.candidateId === prepared.candidate.id,
	)
	const plans = rows.filter(
		(r) =>
			r.id === integration.payload.requestId &&
			r.kind === 'integration-publication-planned' &&
			r.payload.assemblyReceiptId === prepared.receipt.id,
	)
	if (
		proofs.length !== 1 ||
		plans.length !== 1 ||
		integration.operationId !== prepared.operation.id ||
		integration.payload.candidateId !== prepared.candidate.id ||
		integration.payload.destinationRef !== prepared.operation.destinationRef ||
		!prepared.operation.destinationRef
	)
		throw new Error('Published integration lacks exact source/verification/intent chain.')
	const phase = prepared.operation.sliceIds.length ? ('slice-merge' as const) : ('change-merge' as const)
	const proof = proofs[0]!
	await readWorkflowAssessmentEvidence(runtime.store, proof, phase)
	const policy = await assertOwningExecutionConfig(runtime.store)
	if (policy.config.ship.review[prepared.operation.sliceIds.length ? 'slice' : 'change']) {
		const operation = (await runtime.store.read(operationSchema, prepared.operation.id))!
		if (
			(operation.metadata.approvalCheckpoint as { disposition?: string } | undefined)?.disposition !==
				'approved' ||
			!(await readExactOperationCheckpointProducer({
				store: runtime.store,
				currentOperation: operation,
				gateContext: {
					changeId: operation.changeId,
					projectRoot: runtime.store.identity.projectRoot,
					workspace: prepared.workspace,
					candidateId: prepared.candidate.id,
					attemptId: prepared.attemptId,
					step: phase,
					gateId: String(proof.payload.gateId),
				},
			}))
		)
			throw new Error('Published native approval history is missing; preserve without acceptance.')
	}
	if (
		(await createRepoGit(runtime.store.identity.projectRoot).readRemoteBranch(
			prepared.operation.destinationRef.slice('refs/heads/'.length),
		)) !== integration.payload.landedCommit
	)
		throw new Error('Published destination advanced; preserve history, no repeated publication.')
	return {
		gate: {
			store: runtime.store,
			projectRoot: runtime.store.identity.projectRoot,
			workspace: prepared.workspace,
			candidateId: prepared.candidate.id,
			attemptId: prepared.attemptId,
			step: phase,
			gateId: String(proof.payload.gateId),
		},
		auditAssessmentId: proof.payload.auditAssessmentId ? String(proof.payload.auditAssessmentId) : undefined,
	}
}
