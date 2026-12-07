import { isDeepStrictEqual } from 'node:util'

import {
	assessmentSchema,
	candidateSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { producerTransportExemptions } from './execution-transports.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { readStoppedGateResource } from './gates.ts'
import { readExactOperationCheckpointProducer } from './operations.ts'
import { readHistoricalGateProducer } from './ownership.ts'

/** Completed integration is historical evidence, not current whole-Repo ref
 * equality. A later distinct owned branch cannot erase accepted Slice work.
 * Join original real producer, immutable Gate, physical stop and publication;
 * revisions/defects/source changes remain separate current holds. */
export async function readWorkflowSliceAcceptance(store: WorkflowStore, receipt: ReceiptRecord) {
	return withGitReadController(() => store.withSession(() => readWorkflowSliceAcceptanceInSession(store, receipt)))
}

async function readWorkflowSliceAcceptanceInSession(store: WorkflowStore, receipt: ReceiptRecord) {
	if (receipt.kind !== 'workflow-slices-accepted' || !receipt.operationId)
		throw new Error('Slice acceptance receipt kind/owner differs.')
	const saved = await store.read(receiptSchema, receipt.id),
		operation = await store.read(operationSchema, receipt.operationId)
	const integration = await store.read(receiptSchema, String(receipt.payload.integrationId)),
		candidate = await store.read(candidateSchema, String(receipt.payload.candidateId))
	if (receipt.payload.providerAcceptanceId) {
		const acceptance = await store.read(receiptSchema, String(receipt.payload.providerAcceptanceId)),
			postCandidate = await store.read(candidateSchema, String(receipt.payload.postCandidateId))
		if (
			!saved ||
			!isDeepStrictEqual(saved, receipt) ||
			!operation ||
			!candidate ||
			!integration ||
			integration.kind !== 'provider-integration-recorded' ||
			integration.operationId !== operation.id ||
			integration.payload.landed !== receipt.payload.landed ||
			!acceptance ||
			acceptance.kind !== 'provider-integration-accepted' ||
			acceptance.payload.integrationId !== integration.id ||
			acceptance.payload.landed !== receipt.payload.landed ||
			!postCandidate ||
			postCandidate.sourceSha !== receipt.payload.landed ||
			candidate.operationId !== operation.id
		)
			throw new Error('Provider Slice acceptance chain missing/foreign.')
		const gate = await store.read(gateSchema, String(acceptance.payload.postMergeGateId))
		if (
			!gate ||
			gate.candidateId !== postCandidate.id ||
			gate.step !== 'post-merge' ||
			(gate.status !== 'passed' && gate.status !== 'empty')
		)
			throw new Error('Provider accepted landed Gate missing.')
		const captured = await readHistoricalGateProducer(store, gate.id),
			gateResources = (await store.readGateResources(gate.id)).filter(
				(r) => r.kind === 'verification-gate' && r.metadata.gateId === gate.id,
			)
		if (gateResources.length !== 1) throw new Error('Landed Gate cessation ambiguous.')
		await readStoppedGateResource(store, gateResources[0]!)
		const config = await assertOwningExecutionConfig(store)
		if (!isDeepStrictEqual(gate.policy, config.config.work.gate))
			throw new Error('Landed Gate policy changed; current acceptance held.')
		const current = await createRepoGit(store.identity.projectRoot).observeSourceState!(
			captured.producer.resource.path,
			producerTransportExemptions(captured.chain.transports),
		)
		if (
			!isDeepStrictEqual(
				{ ...current, refsSha256: '' },
				{ ...(captured.producer.execution.metadata.sourceAfter as typeof current), refsSha256: '' },
			)
		)
			throw new Error('Landed source changed; preserve historical integration.')
		const assembled = (await store.readReceiptKinds(['integration-assembled'])).find(
			(r) =>
				r.kind === 'integration-assembled' &&
				r.operationId === operation.id &&
				r.payload.candidateId === candidate.id,
		)
		const source = assembled ? await store.read(candidateSchema, String(assembled.payload.sourceCandidateId)) : null
		if (!assembled || !source || !isDeepStrictEqual(operation.sliceIds, receipt.payload.sliceIds))
			throw new Error('Provider Slice scope/source chain missing.')
		return {
			operation,
			implementationOperationId: source.operationId,
			candidate,
			gate,
			assembled,
			postOperationId: postCandidate.operationId,
		}
	}
	if (
		!saved ||
		!isDeepStrictEqual(saved, receipt) ||
		!operation ||
		!candidate ||
		!integration ||
		integration.kind !== 'integration-published' ||
		integration.operationId !== operation.id ||
		candidate.operationId !== operation.id ||
		candidate.revisionId !== receipt.payload.revisionId ||
		!isDeepStrictEqual(operation.sliceIds, receipt.payload.sliceIds) ||
		receipt.sourceId !== operation.expectedSource ||
		receipt.baseId !== operation.expectedBase ||
		integration.payload.candidateId !== candidate.id ||
		integration.payload.landedCommit !== receipt.payload.landed ||
		operation.desiredControl !== 'running'
	)
		throw new Error('Accepted Slice integration chain differs.')
	const assembled = (await store.readReceiptKinds(['integration-assembled'])).filter(
		(r) =>
			r.kind === 'integration-assembled' &&
			r.operationId === operation.id &&
			r.payload.candidateId === candidate.id,
	)
	if (assembled.length !== 1) throw new Error('Slice assembly evidence missing/competing.')
	const gate = await store.read(gateSchema, String(receipt.payload.gateId))
	if (
		!gate ||
		gate.candidateId !== candidate.id ||
		gate.step !== 'slice-merge' ||
		(gate.status !== 'passed' && gate.status !== 'empty')
	)
		throw new Error('Accepted assembled Slice Gate is missing or failed.')
	const captured = await readHistoricalGateProducer(store, gate.id)
	const gateResources = (await store.readGateResources(gate.id)).filter(
		(r) => r.kind === 'verification-gate' && r.metadata.gateId === gate.id,
	)
	if (gateResources.length !== 1) throw new Error('Accepted Slice Gate physical cessation is ambiguous.')
	await readStoppedGateResource(store, gateResources[0]!)
	if (!isDeepStrictEqual(captured.producer.candidate, candidate))
		throw new Error('Accepted Gate producer differs from published Candidate.')
	const config = await assertOwningExecutionConfig(store)
	if (!isDeepStrictEqual(gate.policy, config.config.work.gate))
		throw new Error('Accepted Slice Gate policy changed; fresh verification required.')
	if (config.config.ship.review.slice && receipt.payload.nativeApproval !== 'human-backed')
		throw new Error('Current Slice policy requires exact human-backed acceptance.')
	if (receipt.payload.nativeApproval === 'human-backed') {
		if (
			(operation.metadata.approvalCheckpoint as { disposition?: string } | undefined)?.disposition !==
				'approved' ||
			!(await readExactOperationCheckpointProducer({
				store,
				currentOperation: operation,
				gateContext: {
					changeId: operation.changeId,
					projectRoot: store.identity.projectRoot,
					workspace: String(assembled[0]!.payload.workspace),
					candidateId: candidate.id,
					attemptId: String(assembled[0]!.payload.attemptId),
					step: 'slice-merge',
					gateId: gate.id,
				},
			}))
		)
			throw new Error('Accepted native approval lacks exact Decision/checkpoint.')
	}
	const git = createRepoGit(store.identity.projectRoot)
	const current = await git.observeSourceState!(
		String(assembled[0]!.payload.workspace),
		captured.chain.transports.map((t) => ({ path: t.path, executionId: t.executionId, identity: t.identity })),
	)
	const original = captured.producer.execution.metadata.sourceAfter as unknown as typeof current
	if (!isDeepStrictEqual({ ...current, refsSha256: '' }, { ...original, refsSha256: '' }))
		throw new Error('Accepted Slice source/workspace changed; history stays, current acceptance held.')
	if (config.config.work.audit.slice) {
		const audit = await store.read(assessmentSchema, String(receipt.payload.auditAssessmentId))
		const admissions = (await store.readReceiptKinds(['assessment-admitted'])).filter(
			(r) => r.kind === 'assessment-admitted' && r.payload.assessmentId === audit?.id,
		)
		if (
			!audit ||
			audit.role !== 'audit' ||
			audit.candidateId !== candidate.id ||
			audit.report.result !== 'pass' ||
			admissions.length !== 1 ||
			!isDeepStrictEqual(admissions[0]!.payload.report, audit.report) ||
			!isDeepStrictEqual(
				{ ...(admissions[0]!.payload.sourceAfter as typeof current), refsSha256: '' },
				{ ...current, refsSha256: '' },
			)
		)
			throw new Error('Accepted Slice audit is missing/stale for its exact source.')
	}
	const source = await store.read(candidateSchema, String(assembled[0]!.payload.sourceCandidateId))
	if (!source) throw new Error('Accepted Slice implementation producer missing.')
	return { operation, implementationOperationId: source.operationId, candidate, gate, assembled: assembled[0]! }
}
