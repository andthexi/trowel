import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	assessmentSchema,
	attemptSchema,
	candidateSchema,
	executionSchema,
	operationSchema,
	operationPipe,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
	type OperationRecord,
	type ShippingRequestRecord,
} from '../storages/models.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { runConfiguredAssessment, verifyOperationCandidate } from './assessment-policy.ts'
import { admitPlannedBranchOperation } from './branch-intent.ts'
import {
	assertOwningExecutionConfig,
	continueOwnedExecution,
	prepareOwnedWorktree,
	runOwnedExecution,
} from './execution.ts'
import { persistAssessmentReportFindings } from './findings.ts'
import { readGateFailureEvidence } from './gates.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { readWriterClaim, withInvocationClaim } from './ownership.ts'
import { requestIntegratedRepair } from './repairs.ts'
import type { WorkflowPhaseRuntime } from './workflow-phases.ts'
import { readWorkflowAssessmentEvidence } from './workflow-readiness.ts'

function observerSelection(
	runtime: WorkflowPhaseRuntime,
	operation: OperationRecord,
	workspace: string,
	inputs: string[],
) {
	const instructions = 'Observe exact assembled Change without modification; do not publish or change approved scope.'
	return {
		harness: { name: 'trowel-host-observer', model: null },
		instructions,
		configIdentity: 'change-assessment.v1',
		configuredInputSelection: inputs,
		contextSnapshot: {},
		launch:
			runtime.changeObserverLaunch ??
			(async ({ outputPath }: Parameters<import('./execution.ts').ExecutionLaunchSelection['launch']>[0]) => {
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Exact assembled Change observation; no source changes.';fs.writeFileSync(p,JSON.stringify(o))",
						outputPath,
					],
					{ cwd: workspace, stdio: ['pipe', 'pipe', 'pipe'] },
				)
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
			}),
		beforeLaunch: async () => {
			const current = await runtime.store.read(operationSchema, operation.id)
			if (
				!current ||
				current.desiredControl !== 'running' ||
				current.revisionId !== operation.revisionId ||
				current.expectedSource !== operation.expectedSource ||
				current.expectedBase !== operation.expectedBase
			)
				throw new Error('Change observer owner stopped or advanced before dispatch.')
		},
	}
}

/** A fresh stopped host observer is a real producer, not Slice closedAt or a
 * forged Candidate. Observe the actual accumulated Change without modifying it
 * or the user's checkout. Every assembled boundary has its own current Gate. */
export async function assessWorkflowChange(
	runtime: WorkflowPhaseRuntime,
	changeId: string,
	shippingRequest: ShippingRequestRecord | null = null,
) {
	return withGitReadController(() => assessWorkflowChangeWithinReader(runtime, changeId, shippingRequest))
}

async function assessWorkflowChangeWithinReader(
	runtime: WorkflowPhaseRuntime,
	changeId: string,
	shippingRequest: ShippingRequestRecord | null,
) {
	if (shippingRequest) {
		const current = await runtime.store.read(shippingRequestSchema, shippingRequest.id)
		if (
			!current ||
			current.changeId !== changeId ||
			current.revisionId !== shippingRequest.revisionId ||
			(current.state !== 'active' && current.state !== 'waiting')
		)
			throw new Error('Change assessment shipping intent is no longer active.')
	}
	const lifecycle = await readChangeLifecycle(runtime.store, changeId)
	if (lifecycle.holds.length || lifecycle.actionableSliceIds.length)
		return { progress: false, reasons: ['Change has current incomplete Slice/repair evidence.'] }
	const view = (await runtime.store.readChangeView(changeId))!
	if (
		!view.activeRevision ||
		!view.change.changeBranch ||
		view.slices.some((s) => !lifecycle.acceptedSliceIds.includes(s.id))
	)
		return {
			progress: false,
			reasons: ['Every approved Slice needs exact accepted integration before Change assessment.'],
		}
	const git = createRepoGit(runtime.store.identity.projectRoot),
		config = await assertOwningExecutionConfig(runtime.store)
	const head = await git.readRemoteBranch(view.change.changeBranch),
		base = await git.readRemoteBranch(view.change.targetBranch)
	if (!head || !base) throw new Error('Change assessment source/Target is missing; no merge proof fallback.')
	await git.fetchCommit(head)
	await git.fetchCommit(base)
	const existing = (await runtime.store.list(operationSchema)).filter(
		(op) =>
			op.changeId === changeId &&
			op.revisionId === view.activeRevision!.id &&
			op.kind === 'changeImplement' &&
			op.metadata.workflowAssessment === true &&
			op.expectedSource === head &&
			op.expectedBase === base,
	)
	if (existing.length > 1) throw new Error('Competing Change assessment owners; preserve without replacement.')
	let operation = existing[0]
	if (!operation) {
		operation = await withInvocationClaim(runtime.store, async () => {
			const history = await runtime.store.readReceiptKinds(['operation-branch-planned']),
				operations = await runtime.store.list(operationSchema)
			const pending = history.filter(
				(r) =>
					r.kind === 'operation-branch-planned' &&
					r.changeId === changeId &&
					r.payload.purpose === 'change-assessment' &&
					!operations.some((op) => op.id === r.operationId),
			)
			if (pending.some((r) => r.sourceId !== head || r.baseId !== base))
				throw new Error(
					'Unadmitted Change assessment branch intent source changed; preserve without replacement.',
				)
			const intents = history.filter(
				(r) =>
					r.kind === 'operation-branch-planned' &&
					r.changeId === changeId &&
					r.sourceId === head &&
					r.baseId === base &&
					r.payload.purpose === 'change-assessment',
			)
			if (intents.length > 1) throw new Error('Competing Change assessment branch intents; preserve.')
			const retained = intents[0]
				? validateJson(
						operationPipe,
						JSON.stringify(intents[0].payload.operation),
						'Change assessment branch Operation',
					)
				: null
			const id = retained?.id ?? randomUUID(),
				branch = `trowel-change-assessment-${id}`
			const op: OperationRecord = {
				id,
				changeId,
				revisionId: view.activeRevision!.id,
				kind: 'changeImplement',
				sliceIds: [],
				expectedVersion: '1',
				sourceRef: `refs/heads/${branch}`,
				destinationRef: `refs/heads/${view.change.targetBranch}`,
				expectedSource: head,
				expectedBase: base,
				desiredControl: 'running',
				status: 'pending',
				attemptCount: '0',
				metadata: {
					workflowAssessment: true,
					shippingRequestId: shippingRequest?.id ?? null,
					publicationSourceRef: `refs/heads/${view.change.changeBranch}`,
				},
				updatedAt: retained?.updatedAt ?? new Date().toISOString(),
			}
			if (retained && !isDeepStrictEqual(retained, op))
				throw new Error(
					'Change assessment branch intent scope/source/request changed; preserve without replacement.',
				)
			return admitPlannedBranchOperation({
				store: runtime.store,
				operation: op,
				commit: head,
				purpose: 'change-assessment',
				effect: { changeBranch: view.change.changeBranch, targetBranch: view.change.targetBranch },
			})
		})
	}
	if (shippingRequest)
		await runtime.store.withSession(async () => {
			const current = await runtime.store.read(shippingRequestSchema, shippingRequest.id)
			if (
				!current ||
				current.revisionId !== operation.revisionId ||
				(current.state !== 'active' && current.state !== 'waiting')
			)
				throw new Error('Shipping cancelled before assessment dispatch.')
			const links = (await runtime.store.readReceiptKinds(['workflow-assessment-shipping-linked'])).filter(
				(r) =>
					r.kind === 'workflow-assessment-shipping-linked' &&
					r.operationId === operation.id &&
					r.payload.shippingRequestId === current.id,
			)
			if (!links.length)
				await runtime.store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId,
					operationId: operation.id,
					kind: 'workflow-assessment-shipping-linked',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					payload: { shippingRequestId: current.id, operationId: operation.id },
					createdAt: new Date().toISOString(),
				})
		})
	const producer = await runtime.store.withSession(async () => {
		const executions = await runtime.store.readOperationRecords(executionSchema, operation.id),
			candidate = (await runtime.store.readOperationRecords(candidateSchema, operation.id)).at(-1) ?? null
		const execution = candidate ? executions.find((e) => e.metadata.candidateId === candidate.id) : null
		return {
			executions,
			candidate,
			execution,
			resource: execution
				? await runtime.store.read(resourceSchema, String(execution.metadata.resourceId))
				: null,
		}
	})
	const { executions, execution } = producer
	let candidate = producer.candidate,
		resource = producer.resource,
		attemptId = execution ? String(execution.metadata.attemptId) : ''
	if (!candidate) {
		const prior = executions.filter((e) => e.harness.name === 'trowel-host-observer').at(-1)
		const stoppedResource = prior
			? await runtime.store.read(resourceSchema, String(prior.metadata.resourceId))
			: null
		const claim = stoppedResource ? readWriterClaim(stoppedResource) : null
		const attempt = claim ? await runtime.store.read(attemptSchema, claim.attemptId) : null
		if (
			executions.length &&
			(!prior ||
				!stoppedResource ||
				stoppedResource.state !== 'held' ||
				claim?.phase !== 'stopped' ||
				!claim.checkpointId ||
				!attempt)
		)
			return {
				progress: false,
				reasons: [
					`Change assessment ${operation.id} needs exact acknowledged stopped producer; no replacement.`,
				],
				operation,
			}
		const prepared = stoppedResource
			? { worktreePath: stoppedResource.path, inputApplicationReceiptId: undefined }
			: await prepareOwnedWorktree({
					store: runtime.store,
					operation,
					copyToWorktree: config.config.turn.copyToWorktree,
				})
		attemptId = attempt?.id ?? randomUUID()
		const selection = observerSelection(
			runtime,
			operation,
			prepared.worktreePath,
			config.config.turn.copyToWorktree,
		)
		const args = {
			store: runtime.store,
			git,
			operation,
			workspacePath: prepared.worktreePath,
			inputApplicationReceiptId: prepared.inputApplicationReceiptId,
			attempt: attempt ?? {
				id: attemptId,
				changeId,
				operationId: operation.id,
				ordinal: '1',
				budget: '0',
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
				consumedAt: new Date().toISOString(),
			},
			destinationKey: operation.sourceRef!,
			instructions: selection.instructions,
			contextSnapshot: { acceptedSliceIds: lifecycle.acceptedSliceIds },
			maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
			commitCount: async () => 0,
			resolveSelection: async () => selection,
		}
		const produced =
			prior && stoppedResource && claim
				? await continueOwnedExecution({
						...args,
						resourceId: stoppedResource.id,
						executionId: prior.id,
						checkpointId: claim.checkpointId!,
					})
				: await runOwnedExecution(args)
		if (produced.candidate && produced.candidate.sourceSha !== operation.expectedSource)
			throw new Error('Read-only Change observer changed source; preserve without readiness.')
		if (!produced.candidate || produced.stopRequested)
			return {
				progress: false,
				reasons: ['Change observer stopped/unknown; exact Attempt and resource retained.'],
				operation,
			}
		// A completed observer is a durable milestone. Reopen checks/audit on the
		// next phase; do not bundle observer continuation with all verification.
		if (prior || runtime.deferObserverChecks)
			return {
				progress: true,
				reasons: ['Assembled Change observer admitted; current checks follow.'],
				operation,
			}
		candidate = produced.candidate
		resource = produced.resource
	}

	if (candidate && candidate.sourceSha !== operation.expectedSource)
		throw new Error('Retained read-only Change observer source advanced; no readiness.')
	if (!candidate || !resource || resource.state !== 'released')
		return { progress: false, reasons: ['Assembled Change producer is held.'] }
	const prior = (await runtime.store.readReceiptKinds(['workflow-change-assessed'])).filter(
		(r) =>
			r.kind === 'workflow-change-assessed' &&
			r.operationId === operation.id &&
			r.payload.candidateId === candidate!.id,
	)
	if (prior.length > 1) throw new Error('Competing assembled Change assessment evidence.')
	if (prior[0]) {
		await readWorkflowAssessmentEvidence(runtime.store, prior[0], 'change-assess')
		return {
			progress: false,
			reasons: ['Change is verified ready-to-ship; explicit Ship owns Target publication.'],
			operation,
		}
	}
	const result = await verifyOperationCandidate({
		store: runtime.store,
		git,
		projectRoot: runtime.store.identity.projectRoot,
		operation: (await runtime.store.read(operationSchema, operation.id))!,
		candidate,
		resource,
		attemptId,
		phase: 'change-assess',
		runRole: runtime.runRole,
	})
	if (!result.accepted) {
		if (result.findings.length) {
			await requestIntegratedRepair(runtime, {
				changeId,
				findingIds: result.findings.map((f) => f.finding.id),
				sliceIds: view.slices.map((s) => s.id),
				shippingRequest,
			})
			return { progress: true, reasons: ['Integrated Slice repair requested; no shipping readiness.'], operation }
		}
		if (result.gate.gate.status === 'failed' && result.gate.executionId) {
			const failure = await readGateFailureEvidence({
				store: runtime.store,
				gateId: result.gate.gate.id,
				executionId: result.gate.executionId,
			})
			if (failure.category !== 'verified-command-failure')
				return {
					progress: false,
					reasons: ['Change Gate failed with unknown source/process evidence; human recovery required.'],
					operation,
				}
			const history = await runtime.store.readReceiptKinds(['assessment-admitted'])
			const classifiers = history.filter(
				(r) =>
					r.kind === 'assessment-admitted' &&
					r.operationId === operation.id &&
					r.payload.role === 'classifier' &&
					(r.payload.context as { scope?: { gateId?: string } } | undefined)?.scope?.gateId ===
						result.gate.gate.id,
			)
			const classifier = classifiers[0]
				? await runtime.store.read(assessmentSchema, String(classifiers[0].payload.assessmentId))
				: (
						await runConfiguredAssessment({
							...runtime,
							git,
							projectRoot: runtime.store.identity.projectRoot,
							operation: (await runtime.store.read(operationSchema, operation.id))!,
							candidate,
							resource,
							role: 'classifier',
							context: { kind: 'gate', gateId: result.gate.gate.id, phase: 'change-assess' },
						})
					).assessment
			const report = classifier?.report as import('./verdict.ts').ClassifierReport | undefined
			if (
				!report ||
				report.cause !== 'gate' ||
				report.proposal !== 'repair' ||
				report.evidence.length !== 2 ||
				!report.evidence.includes(`gate:${failure.gateId}`) ||
				!report.evidence.includes(`execution:${failure.executionId}`)
			)
				return {
					progress: false,
					reasons: ['Change Gate classification is inconclusive/unsupported; preserve for human.'],
					operation,
				}
			const audits = history.filter(
				(r) =>
					r.kind === 'assessment-admitted' &&
					r.operationId === operation.id &&
					r.payload.role === 'audit' &&
					r.payload.candidateId === candidate!.id,
			)
			const audit = audits[0]
				? await runtime.store.read(assessmentSchema, String(audits[0].payload.assessmentId))
				: (
						await runConfiguredAssessment({
							...runtime,
							git,
							projectRoot: runtime.store.identity.projectRoot,
							operation: (await runtime.store.read(operationSchema, operation.id))!,
							candidate,
							resource,
							role: 'audit',
						})
					).assessment
			if (!audit) throw new Error('Change Gate diagnosis Audit missing.')
			let findings = (
				await (
					await import('./findings.ts')
				).listCurrentFindings({ store: runtime.store, changeId, operationId: operation.id })
			).filter((f) => f.finding.disposition === 'unresolved')
			if (!findings.length)
				findings = await persistAssessmentReportFindings({ store: runtime.store, assessmentId: audit.id })
			if (!findings.length)
				return {
					progress: false,
					reasons: ['Classifier repair has no independently confirmed defect scope; human hold.'],
					operation,
				}
			await requestIntegratedRepair(runtime, {
				changeId,
				sliceIds: view.slices.map((s) => s.id),
				findingIds: findings.map((f) => f.finding.id),
				shippingRequest,
			})
			return {
				progress: true,
				reasons: [
					'Classified Change Gate defect admitted as bounded integrated Slice repair; Gate policy unchanged.',
				],
				operation,
			}
		}
		return {
			progress: false,
			reasons: ['Assembled Change checks interrupted; preserve for exact continuation.'],
			operation,
		}
	}
	if (
		(await git.readRemoteBranch(view.change.changeBranch)) !== head ||
		(await git.readRemoteBranch(view.change.targetBranch)) !== base
	)
		throw new Error('Change/Target advanced during assessment; retain stale evidence without readiness.')
	const payload = {
		candidateId: candidate.id,
		resourceId: resource.id,
		attemptId,
		gateId: result.gate.gate.id,
		auditAssessmentId: result.audit?.assessment.id ?? null,
		auditSkipped: result.auditSkipped,
		phase: 'change-assess',
		acceptedSliceIds: lifecycle.acceptedSliceIds,
	}
	await runtime.store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId,
		operationId: operation.id,
		kind: 'workflow-implementation-verified',
		sourceId: head,
		baseId: base,
		payload,
		createdAt: new Date().toISOString(),
	})
	await runtime.store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId,
		operationId: operation.id,
		kind: 'workflow-change-assessed',
		sourceId: head,
		baseId: base,
		payload,
		createdAt: new Date().toISOString(),
	})
	return { progress: true, reasons: [], operation }
}
