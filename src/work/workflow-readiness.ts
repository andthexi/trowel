import { isDeepStrictEqual } from 'node:util'

import { assessmentSchema, candidateSchema, gateSchema, receiptSchema, type ReceiptRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { producerTransportExemptions } from './execution-transports.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { readStoppedGateResource } from './gates.ts'
import { readHistoricalGateProducer } from './ownership.ts'

/** Completed verification remains applicable across unrelated host-owned ref
 * additions only. Physical source, copied inputs, policy, stopped evidence and
 * exact audit admission remain bound; callers separately recheck remote base. */
export async function readWorkflowAssessmentEvidence(
	store: WorkflowStore,
	proof: ReceiptRecord,
	phase: 'change-assess' | 'implement' | 'slice-merge' | 'change-merge' | 'post-merge',
) {
	return withGitReadController(() =>
		store.withSession(() => readWorkflowAssessmentEvidenceInSession(store, proof, phase)),
	)
}

async function readWorkflowAssessmentEvidenceInSession(
	store: WorkflowStore,
	proof: ReceiptRecord,
	phase: 'change-assess' | 'implement' | 'slice-merge' | 'change-merge' | 'post-merge',
) {
	const { candidate, gate, captured } = await store.withSession(async () => {
		const candidate = await store.read(candidateSchema, String(proof.payload.candidateId)),
			gate = await store.read(gateSchema, String(proof.payload.gateId))
		if (
			!isDeepStrictEqual(await store.read(receiptSchema, proof.id), proof) ||
			!candidate ||
			candidate.operationId !== proof.operationId ||
			candidate.changeId !== proof.changeId ||
			!gate ||
			gate.candidateId !== candidate.id ||
			gate.step !== phase ||
			(gate.status !== 'passed' && gate.status !== 'empty')
		)
			throw new Error('Exact successful assessment Gate is missing.')
		const gates = (await store.readCandidateGates(candidate.id)).filter(
			(g) => g.candidateId === candidate.id && g.step === phase,
		)
		const ids = new Set(gates.map((g) => g.id))
		const terminals = (await store.readReceiptKinds(['verification-gate-terminal'])).filter(
			(r) => r.kind === 'verification-gate-terminal' && ids.has(String(r.payload.gateId)),
		)
		const latest = gates.sort((a, b) => a.createdAt.localeCompare(b.createdAt)).at(-1)
		if (
			latest?.id !== gate.id ||
			terminals.some(
				(r) => r.payload.outcome !== 'passed' && r.payload.outcome !== 'empty' && r.createdAt >= gate.createdAt,
			)
		)
			throw new Error('Newer or failed current Gate holds historical readiness.')
		return { candidate, gate, captured: await readHistoricalGateProducer(store, gate.id) }
	})
	const resources = (await store.readGateResources(gate.id)).filter(
		(r) => r.kind === 'verification-gate' && r.metadata.gateId === gate.id,
	)
	if (resources.length !== 1) throw new Error('Assessment Gate physical cessation missing/ambiguous.')
	await readStoppedGateResource(store, resources[0]!)
	const config = await assertOwningExecutionConfig(store)
	if (!isDeepStrictEqual(gate.policy, config.config.work.gate))
		throw new Error('Assessment policy changed; fresh checks required.')
	const current = await createRepoGit(store.identity.projectRoot).observeSourceState!(
		captured.producer.resource.path,
		producerTransportExemptions(captured.chain.transports),
	)
	const original = captured.producer.execution.metadata.sourceAfter as typeof current
	if (!isDeepStrictEqual({ ...current, refsSha256: '' }, { ...original, refsSha256: '' }))
		throw new Error(
			`Assessment source/input/transport changed; history retained, current readiness held. Fields: ${Object.keys(
				current,
			)
				.filter(
					(k) =>
						k !== 'refsSha256' &&
						!isDeepStrictEqual(current[k as keyof typeof current], original[k as keyof typeof current]),
				)
				.join(', ')}`,
		)
	const scope = captured.projection.operation.sliceIds.length ? 'slice' : 'change'
	if (config.config.work.audit[scope]) {
		const { audit, admissions } = await store.withSession(async () => {
			const audit = await store.read(assessmentSchema, String(proof.payload.auditAssessmentId))
			return {
				audit,
				admissions: (await store.readReceiptKinds(['assessment-admitted'])).filter(
					(r) => r.kind === 'assessment-admitted' && r.payload.assessmentId === audit?.id,
				),
			}
		})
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
			throw new Error('Assessment audit is missing/stale.')
	}
	return { candidate, gate, captured }
}
