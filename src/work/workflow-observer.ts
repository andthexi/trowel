import { randomUUID } from 'node:crypto'

import { v } from 'valleyed'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	candidateSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	operationPipe,
	type CandidateRecord,
	type OperationRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { assertOwningExecutionConfig, prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { runLocalEffect } from './local-effects.ts'
import { withInvocationClaim } from './ownership.ts'

const observationPlanPipe = v.object({
	observerOperationId: operationSchema.pkField.pipe,
	originalCandidateId: candidateSchema.pkField.pipe,
	reason: v.string(),
	operation: v.optional(operationPipe),
})

/** Reobserve a committed source after an admitted host ref effect. Original
 * evidence stays immutable; a fresh real host producer establishes today's
 * exact Repo snapshot rather than weakening source/ref freshness guards. */
export async function observeWorkflowCandidate(
	store: WorkflowStore,
	original: OperationRecord,
	candidate: CandidateRecord,
	reason: string,
) {
	return withGitReadController(() => observeWorkflowCandidateWithinReader(store, original, candidate, reason))
}

async function observeWorkflowCandidateWithinReader(
	store: WorkflowStore,
	original: OperationRecord,
	candidate: CandidateRecord,
	reason: string,
) {
	const history = await store.readReceiptKinds(['workflow-observation-planned'])
	const requests = history.filter(
		(r) =>
			r.kind === 'workflow-observation-planned' &&
			r.payload.originalCandidateId === candidate.id &&
			r.payload.reason === reason,
	)
	if (requests.length > 1) throw new Error('Competing source observation intents; preserve without replacement.')
	const plan = requests[0]
		? validateJson(observationPlanPipe, JSON.stringify(requests[0].payload), 'Observer durable plan')
		: null
	const id = plan?.observerOperationId ?? randomUUID()
	const config = await assertOwningExecutionConfig(store),
		git = createRepoGit(store.identity.projectRoot)
	let operation = await store.read(operationSchema, id)
	if (!operation) {
		operation = await withInvocationClaim(store, async () => {
			const current = await store.read(operationSchema, original.id)
			if (
				!current ||
				current.desiredControl !== 'running' ||
				current.expectedSource !== original.expectedSource ||
				current.expectedBase !== original.expectedBase
			)
				throw new Error('Observer original owner stopped or changed; preserve intent.')
			const branch = `trowel-observe-${id}`,
				now = requests[0]?.createdAt ?? new Date().toISOString()
			const metadata = { ...original.metadata }
			delete metadata.approvalCheckpoint
			const op: OperationRecord = plan?.operation ?? {
				...original,
				id,
				expectedSource: candidate.sourceSha,
				expectedBase: candidate.baseSha,
				sourceRef: `refs/heads/${branch}`,
				attemptCount: '0',
				metadata: {
					...metadata,
					workflowObserver: true,
					originalOperationId: original.id,
					originalCandidateId: candidate.id,
					publicationSourceRef: original.metadata.publicationSourceRef ?? original.sourceRef,
				},
				updatedAt: now,
			}
			if (
				op.id !== id ||
				op.changeId !== original.changeId ||
				op.revisionId !== original.revisionId ||
				op.expectedSource !== candidate.sourceSha ||
				op.expectedBase !== candidate.baseSha ||
				op.sourceRef !== `refs/heads/${branch}` ||
				op.metadata.originalOperationId !== original.id ||
				original.desiredControl !== 'running'
			)
				throw new Error('Observation plan differs from exact current owner/source; preserve without admission.')
			const request =
				requests[0] ??
				(await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: original.changeId,
					operationId: original.id,
					kind: 'workflow-observation-planned',
					sourceId: original.expectedSource,
					baseId: original.expectedBase,
					payload: { observerOperationId: id, originalCandidateId: candidate.id, reason, operation: op },
					createdAt: now,
				}))
			if (request.changeId !== original.changeId || request.operationId !== original.id)
				throw new Error('Observer intent owner differs.')
			await store.assertChangeDispatchable(original.changeId)
			const effects = await store.readReceiptKinds(['local-effect-admitted', 'local-effect-completed'])
			if (
				effects
					.filter((r) => r.kind === 'local-effect-admitted' && r.payload.planId === request.id)
					.some(
						(a) =>
							!effects.some((r) => r.kind === 'local-effect-completed' && r.payload.admissionId === a.id),
					)
			)
				throw new Error('Observer branch effect unresolved; no adoption or repeated effect.')
			if (await git.branchExists(branch)) {
				if (
					(await git.resolveRef(op.sourceRef!)) !== candidate.sourceSha ||
					(await git.worktreeList()).some((w) => w.branch === branch)
				)
					throw new Error('Planned observer branch diverged or is owned; preserve without replacement.')
			} else {
				await git.fetchCommit(candidate.sourceSha)
				await store.assertChangeDispatchable(original.changeId)
				await runLocalEffect({
					store,
					operation: current,
					plan: request,
					effect: { kind: 'branch-create', branch, expected: candidate.sourceSha, path: null },
					run: async () => {
						await git.createBranchRef(branch, candidate.sourceSha)
						if ((await git.resolveRef(op.sourceRef!)) !== candidate.sourceSha)
							throw new Error('Observer branch exact readback differs; preserve.')
					},
				})
			}
			if ((await git.resolveRef(op.sourceRef!)) !== candidate.sourceSha)
				throw new Error('Observer branch exact readback differs.')
			return store.admitOperation(op, {
				id: randomUUID(),
				changeId: op.changeId,
				operationId: op.id,
				kind: 'operation-admitted',
				sourceId: op.expectedSource,
				baseId: op.expectedBase,
				payload: { originalOperationId: original.id, observationPlanId: request.id, reason },
				createdAt: now,
			})
		})
	}
	const currentOriginal = await store.read(operationSchema, original.id)
	if (!currentOriginal || currentOriginal.desiredControl !== 'running')
		throw new Error('Observer source owner stopped; no further dispatch.')
	const candidates = await store.readOperationRecords(candidateSchema, id)
	if (candidates.length > 1) throw new Error('Competing observer Candidates.')
	if (candidates[0]) {
		const producer = (await store.readCandidateExecutions(candidates[0]!.id))[0]
		const resource = producer ? await store.read(resourceSchema, String(producer.metadata.resourceId)) : null
		if (!producer || !resource || resource.state !== 'released')
			throw new Error('Observer physical producer incomplete.')
		return {
			operation,
			candidate: candidates[0],
			resource,
			execution: producer,
			attemptId: String(producer.metadata.attemptId),
		}
	}
	if ((await store.readOperationRecords(executionSchema, id)).length)
		throw new Error('Observer stopped result unknown; no replacement launch.')
	const prepared = await prepareOwnedWorktree({
			store,
			operation,
			copyToWorktree: config.config.turn.copyToWorktree,
		}),
		attemptId = randomUUID()
	const instructions =
		'Observe the exact committed candidate after an admitted host ref effect. No source modification, contract change or publication.'
	const produced = await runOwnedExecution({
		store,
		git,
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
		instructions,
		contextSnapshot: { originalCandidateId: candidate.id, reason },
		destinationKey: operation.sourceRef!,
		maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
		commitCount: async () => 0,
		resolveSelection: async () => ({
			harness: { name: 'trowel-host-observer', model: null },
			instructions,
			configIdentity: 'workflow-observer.v1',
			contextSnapshot: {},
			configuredInputSelection: config.config.turn.copyToWorktree,
			launch: async ({ outputPath }) => {
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Exact committed source observation; no modification.';fs.writeFileSync(p,JSON.stringify(o))",
						outputPath,
					],
					{ cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
				)
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
			},
		}),
	})
	if (
		!produced.candidate ||
		produced.resource.state !== 'released' ||
		produced.candidate.sourceSha !== candidate.sourceSha
	)
		throw new Error('Observer produced no authentic exact stopped Candidate.')
	return {
		operation: (await store.read(operationSchema, id))!,
		candidate: produced.candidate,
		resource: produced.resource,
		execution: produced.execution,
		attemptId,
	}
}
