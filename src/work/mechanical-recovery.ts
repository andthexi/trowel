import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	attemptSchema,
	executionSchema,
	failureEpisodeSchema,
	grantSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	type FailureEpisodeRecord,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { observeGitSourceState, type GitOps } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { verifyOperationCandidate, type ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { producerTransportExemptions, readStoppedAttemptContinuation } from './execution-transports.ts'
import {
	assertOwningExecutionConfig,
	continueOwnedExecution,
	resolveActualExecutionWorkspaceBinding,
	type OwnedExecutionResult,
} from './execution.ts'
import { readWriterClaim } from './ownership.ts'
import { readRecoveryContinuation, readSuccessfulGateEvidence } from './recovery.ts'
import { resolveExecutionLaunchSelection, type BuildExecutionLaunch } from './turn.ts'

export type MechanicalRecoveryArgs = {
	store: WorkflowStore
	git: GitOps
	projectRoot: string
	operation: OperationRecord
	executionId: string
	resourceId: string
	planId: string
	instructions: string
	buildLaunch: BuildExecutionLaunch
	runRole: ConfiguredAssessmentRunner
	commitCount: (workspace: string) => Promise<number>
	signal?: AbortSignal
}
export type MechanicalRecoveryResult =
	| { status: 'corrected'; executionId: string; candidateId: string; episodeId: string }
	| { status: 'held' | 'human' | 'reconcile'; reason: string; episodeId?: string }
const requestPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	planId: receiptSchema.fields.id.pipe,
})
const failurePipe = v.object({
	outcome: v
		.string()
		.pipe(
			v.custom(
				(value) => value.startsWith('failed:') || value.startsWith('invalid-output:'),
				'must be a mechanical execution failure',
			),
		),
})
const identityPipe = v.object({ attemptId: attemptSchema.fields.id.pipe, invocationId: resourceSchema.fields.id.pipe })
const closurePipe = v.object({
	episodeId: failureEpisodeSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	candidateId: receiptSchema.fields.id.pipe,
	planId: receiptSchema.fields.id.pipe,
	gateId: receiptSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	used: failureEpisodeSchema.fields.used.pipe,
})
const planPipe = v.object({
	planId: receiptSchema.fields.id.pipe,
	episodeId: failureEpisodeSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	checkpointId: receiptSchema.fields.id.pipe,
	expectedUsed: failureEpisodeSchema.fields.used.pipe,
})
const openingPipe = v.object({
	executionId: executionSchema.fields.id.pipe,
	resourceId: resourceSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	limit: failureEpisodeSchema.fields.limit.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
})
const grantAuthorizationPipe = v.object({
	expectedLimit: failureEpisodeSchema.fields.limit.pipe,
	grant: v.object({
		id: grantSchema.fields.id.pipe,
		episodeId: grantSchema.fields.episodeId.pipe,
		changeId: grantSchema.fields.changeId.pipe,
		operationId: grantSchema.fields.operationId.pipe,
		kind: grantSchema.fields.kind.pipe,
		count: attemptSchema.fields.ordinal.pipe,
		grantedBy: grantSchema.fields.grantedBy.pipe,
		createdAt: grantSchema.fields.createdAt.pipe,
	}),
})

async function readMechanicalEpisode(store: WorkflowStore, episode: FailureEpisodeRecord, history: ReceiptRecord[]) {
	const openings = history.filter(
		(row) =>
			(row.kind === 'mechanical-recovery-opened' || row.kind === 'failure-episode-opened') &&
			row.payload.episodeId === episode.id,
	)
	if (openings.length !== 1 || openings[0]!.kind !== 'mechanical-recovery-opened')
		throw new Error('Mechanical recovery cannot replace a different unresolved recovery boundary.')
	const opening = openings[0]!
	const initial = validateJson(openingPipe, JSON.stringify(opening.payload), 'Mechanical opening rejected')
	const domain = (row: ReceiptRecord) => row.changeId === episode.changeId && row.operationId === episode.operationId
	const initialExecution = await store.read(executionSchema, initial.executionId)
	if (
		!domain(opening) ||
		opening.createdAt !== episode.createdAt ||
		episode.kind !== 'recovery' ||
		!initialExecution ||
		initialExecution.changeId !== episode.changeId ||
		initialExecution.operationId !== episode.operationId ||
		initialExecution.revisionId !== initial.revisionId ||
		initialExecution.metadata.attemptId !== initial.attemptId ||
		initialExecution.metadata.resourceId !== initial.resourceId
	)
		throw new Error('Mechanical episode lacks exact immutable failure creation.')
	validateJson(failurePipe, JSON.stringify(initialExecution), 'Mechanical initial failure rejected')
	const plans = history.filter(
		(row) =>
			(row.kind === 'mechanical-recovery-planned' || row.kind === 'failure-attempt-planned') &&
			row.payload.episodeId === episode.id,
	)
	const parsed = plans.map((row) => ({
		row,
		plan: validateJson(planPipe, JSON.stringify(row.payload), 'Mechanical durable plan rejected'),
	}))
	let allowance = BigInt(initial.limit)
	const grants = (await store.readHistory(grantSchema)).filter((grant) => grant.episodeId === episode.id)
	for (const grant of grants) {
		const authorizations = history.filter(
			(row) =>
				row.kind === 'failure-grant-authorized' &&
				(row.payload.grant as Record<string, unknown> | undefined)?.id === grant.id,
		)
		if (authorizations.length !== 1) throw new Error('Mechanical Grant lacks unique persisted authorization.')
		const authorization = authorizations[0]!
		const admitted = validateJson(
			grantAuthorizationPipe,
			JSON.stringify(authorization.payload),
			'Mechanical Grant authorization rejected',
		)
		if (
			!domain(authorization) ||
			authorization.sourceId !== opening.sourceId ||
			authorization.baseId !== opening.baseId ||
			grant.changeId !== episode.changeId ||
			grant.operationId !== episode.operationId ||
			grant.kind !== episode.kind ||
			!isDeepStrictEqual(admitted.grant, grant) ||
			admitted.expectedLimit !== allowance.toString() ||
			history.indexOf(authorization) <= history.indexOf(opening)
		)
			throw new Error('Mechanical Grant differs from exact canonical authorization.')
		allowance += BigInt(grant.count)
	}
	if (episode.limit !== allowance.toString() || parsed.length.toString() !== episode.used)
		throw new Error('Mechanical allowance differs from immutable creation/consumption and explicit Grants.')
	for (const [index, { row, plan }] of parsed.entries()) {
		const failed = await store.read(executionSchema, plan.executionId)
		const terminals = history.filter(
			(item) => item.kind === 'execution-terminal' && item.payload.executionId === plan.executionId,
		)
		if (
			row.kind !== 'mechanical-recovery-planned' ||
			!domain(row) ||
			row.id !== plan.planId ||
			plan.expectedUsed !== String(index) ||
			row.sourceId !== opening.sourceId ||
			row.baseId !== opening.baseId ||
			!failed ||
			terminals.length !== 1 ||
			!domain(terminals[0]!) ||
			terminals[0]!.id !== plan.checkpointId ||
			terminals[0]!.payload.outcome !== failed.outcome ||
			failed.changeId !== episode.changeId ||
			failed.operationId !== episode.operationId ||
			failed.revisionId !== initial.revisionId ||
			failed.metadata.attemptId !== plan.attemptId ||
			failed.metadata.resourceId !== plan.resourceId ||
			history.indexOf(row) <= history.indexOf(opening) ||
			history.indexOf(terminals[0]!) >= history.indexOf(row) ||
			row.createdAt < opening.createdAt ||
			row.createdAt < terminals[0]!.createdAt
		)
			throw new Error('Mechanical plan differs from exact stopped failure/publication/consumption.')
		validateJson(failurePipe, JSON.stringify(failed), 'Mechanical planned failure rejected')
	}
	return { opening, initial, parsed }
}

async function readMechanicalClosure(
	store: WorkflowStore,
	episode: FailureEpisodeRecord,
	history: ReceiptRecord[],
	planId: string,
) {
	const ledger = await readMechanicalEpisode(store, episode, history)
	const closures = history.filter(
		(row) =>
			(row.kind === 'mechanical-recovery-closed' || row.kind === 'failure-episode-closed') &&
			row.payload.episodeId === episode.id,
	)
	if (closures.length !== 1 || closures[0]!.kind !== 'mechanical-recovery-closed' || episode.open)
		throw new Error('Mechanical episode lacks one exact successful closure.')
	const receipt = closures[0]!,
		closure = validateJson(closurePipe, JSON.stringify(receipt.payload), 'Mechanical closure rejected')
	const selected = ledger.parsed.find((item) => item.row.id === planId)
	const proof = await readSuccessfulGateEvidence({ store, gateId: closure.gateId, current: false })
	const reservations = history.filter(
		(row) =>
			row.kind === 'execution-resource-continuation-reserved' && row.payload.executionId === closure.executionId,
	)
	const reservation = reservations[0]
	if (
		!selected ||
		closure.planId !== planId ||
		closure.episodeId !== episode.id ||
		closure.used !== episode.used ||
		closure.attemptId !== selected.plan.attemptId ||
		closure.candidateId !== proof.candidate.id ||
		closure.executionId !== proof.producer.execution.id ||
		proof.attempt.id !== closure.attemptId ||
		proof.operation.id !== episode.operationId ||
		proof.gate.changeId !== episode.changeId ||
		receipt.changeId !== episode.changeId ||
		receipt.operationId !== episode.operationId ||
		receipt.createdAt !== episode.closedAt ||
		receipt.sourceId !== ledger.opening.sourceId ||
		receipt.baseId !== ledger.opening.baseId ||
		reservations.length !== 1 ||
		!reservation ||
		reservation.changeId !== episode.changeId ||
		reservation.operationId !== episode.operationId ||
		reservation.payload.priorExecutionId !== selected.plan.executionId ||
		reservation.payload.priorCheckpointId !== selected.plan.checkpointId ||
		reservation.payload.attemptId !== selected.plan.attemptId ||
		reservation.payload.resourceId !== selected.plan.resourceId ||
		proof.producer.execution.contextSnapshot.mechanicalRecoveryPlanId !== planId ||
		history.indexOf(selected.row) >= history.indexOf(reservation) ||
		history.indexOf(selected.row) >= history.findIndex((row) => row.id === proof.producer.terminalReceipt.id) ||
		history.findIndex((row) => row.id === proof.terminal.id) >= history.indexOf(receipt) ||
		history.findIndex((row) => row.id === proof.terminal.id) < 0 ||
		receipt.createdAt < proof.terminal.createdAt
	)
		throw new Error('Mechanical closure differs from exact persisted successful execution/Candidate/Gate.')
	return { closure, receipt }
}

/** Mechanical retry keeps the acknowledged stopped workspace and its consumed S3 Attempt.
 * The separate durable failure episode bounds automatic retry executions; ordinary
 * continuation never calls this function or consumes this allowance.
 */
export async function recoverMechanicalExecution(args: MechanicalRecoveryArgs): Promise<MechanicalRecoveryResult> {
	let stopping = args.signal?.aborted ?? false
	const stop = () => {
		stopping = true
	}
	process.once('SIGINT', stop)
	args.signal?.addEventListener('abort', stop, { once: true })
	try {
		return await withGitReadController(async () => {
			validateJson(
				requestPipe,
				JSON.stringify({ executionId: args.executionId, resourceId: args.resourceId, planId: args.planId }),
				'Mechanical recovery request rejected',
			)
			const resolution = await assertOwningExecutionConfig(args.store, args.projectRoot)
			const history = await args.store.readReceiptPublicationHistory()
			const existing = history.filter(
				(row) =>
					row.id === args.planId ||
					(row.kind === 'mechanical-recovery-planned' && row.payload.planId === args.planId),
			)
			if (existing.length) {
				if (
					existing.length !== 1 ||
					existing[0]!.kind !== 'mechanical-recovery-planned' ||
					existing[0]!.id !== args.planId ||
					existing[0]!.changeId !== args.operation.changeId ||
					existing[0]!.operationId !== args.operation.id ||
					existing[0]!.sourceId !== args.operation.expectedSource ||
					existing[0]!.baseId !== args.operation.expectedBase ||
					existing[0]!.payload.executionId !== args.executionId ||
					existing[0]!.payload.resourceId !== args.resourceId
				)
					throw new Error('Mechanical retry plan differs from exact prior intent.')
				const planned = validateJson(
					planPipe,
					JSON.stringify(existing[0]!.payload),
					'Mechanical replay plan rejected',
				)
				const episode = await args.store.read(failureEpisodeSchema, planned.episodeId)
				if (!episode || episode.open)
					return {
						status: 'reconcile',
						reason: 'Prior mechanical retry has no unique successful closure; no replacement launch.',
					}
				const { closure } = await readMechanicalClosure(args.store, episode, history, args.planId)
				return {
					status: 'corrected',
					executionId: closure.executionId,
					candidateId: closure.candidateId,
					episodeId: episode.id,
				}
			}
			const [operation, execution, resource] = await args.store.withSession(() =>
				Promise.all([
					args.store.read(operationSchema, args.operation.id),
					args.store.read(executionSchema, args.executionId),
					args.store.read(resourceSchema, args.resourceId),
				]),
			)
			if (
				!operation ||
				!execution ||
				!resource ||
				!isDeepStrictEqual(operation, args.operation) ||
				execution.changeId !== operation.changeId ||
				execution.operationId !== operation.id ||
				execution.revisionId !== operation.revisionId ||
				resource.changeId !== operation.changeId ||
				resource.operationId !== operation.id ||
				resource.executionId !== execution.id ||
				resource.state !== 'held'
			)
				throw new Error('Mechanical retry lacks exact current stopped execution/resource/operation.')
			if (execution.outcome === 'disputed')
				return {
					status: 'human',
					reason: 'An implementation dispute is not a mechanical failure; human resolution is required.',
				}
			validateJson(failurePipe, JSON.stringify(execution), 'Mechanical failure rejected')
			const identity = validateJson(
				identityPipe,
				JSON.stringify(execution.metadata),
				'Mechanical producer identity rejected',
			)
			const attempt = await args.store.read(attemptSchema, identity.attemptId),
				claim = readWriterClaim(resource)
			if (
				!attempt ||
				!claim ||
				claim.phase !== 'stopped' ||
				!claim.originalExitObserved ||
				!claim.stdoutClosed ||
				!claim.stderrClosed ||
				!claim.stopReceiptId ||
				claim.checkpointId !== claim.stopReceiptId ||
				claim.executionId !== execution.id ||
				claim.attemptId !== attempt.id ||
				claim.invocationId !== identity.invocationId ||
				attempt.ordinal !== operation.attemptCount
			)
				throw new Error('Mechanical retry requires acknowledged exit/stream stop and current consumed Attempt.')
			const terminal = history.filter(
				(row) => row.kind === 'execution-terminal' && row.payload.executionId === execution.id,
			)
			if (
				terminal.length !== 1 ||
				terminal[0]!.id !== claim.stopReceiptId ||
				terminal[0]!.payload.outcome !== execution.outcome
			)
				throw new Error('Mechanical failure has no unique matching terminal receipt.')
			await readRecoveryContinuation({
				store: args.store,
				changeId: operation.changeId,
				operationId: operation.id,
				revisionId: operation.revisionId,
				attemptId: attempt.id,
				resourceId: resource.id,
				executionId: execution.id,
				checkpointId: claim.checkpointId!,
				workspacePath: resource.path,
				destinationKey: claim.destinationKey,
			})
			const binding = await resolveActualExecutionWorkspaceBinding({
				store: args.store,
				workspacePath: resource.path,
				sourceRef: operation.sourceRef,
			})
			const ancestry = await readStoppedAttemptContinuation({
				store: args.store,
				operation,
				attempt,
				resource,
				binding,
			})
			const source = await observeGitSourceState(resource.path, producerTransportExemptions(ancestry.transports))
			if (source.dirtyPaths.length || source.untracked.length || stopping)
				return {
					status: 'held',
					reason: 'Mechanical retry preserves uncommitted/ambiguous source or Stop intent.',
				}
			let episode: FailureEpisodeRecord
			const consumed = await args.store.withSession(async () => {
				await assertOwningExecutionConfig(args.store, args.projectRoot)
				await readRecoveryContinuation({
					store: args.store,
					changeId: operation.changeId,
					operationId: operation.id,
					revisionId: operation.revisionId,
					attemptId: attempt.id,
					resourceId: resource.id,
					executionId: execution.id,
					checkpointId: claim.checkpointId!,
					workspacePath: resource.path,
					destinationKey: claim.destinationKey,
				})
				const currentHistory = await args.store.readReceiptPublicationHistory()
				if (
					currentHistory.some(
						(row) => row.kind === 'mechanical-recovery-planned' && row.payload.executionId === execution.id,
					)
				)
					throw new Error(
						'Mechanical failure already has a consumed retry intent; reconcile without another launch.',
					)
				const rows = (await args.store.list(failureEpisodeSchema)).filter(
					(row) =>
						row.changeId === operation.changeId &&
						row.operationId === operation.id &&
						row.kind === 'recovery' &&
						row.open,
				)
				if (rows.length > 1) throw new Error('Mechanical failure has competing recovery episodes.')
				if (rows.length) {
					episode = rows[0]!
					await readMechanicalEpisode(args.store, episode, await args.store.readReceiptPublicationHistory())
				} else {
					const closed = (await args.store.list(failureEpisodeSchema)).filter(
						(row) =>
							row.changeId === operation.changeId &&
							row.operationId === operation.id &&
							row.kind === 'recovery' &&
							!row.open,
					)
					const priorHistory = await args.store.readReceiptPublicationHistory()
					for (const prior of closed) {
						const priorPlans = priorHistory.filter(
							(row) => row.kind === 'mechanical-recovery-planned' && row.payload.episodeId === prior.id,
						)
						const last = priorPlans.at(-1)
						if (!last)
							throw new Error(
								'Prior recovery boundary needs canonical reconciliation before a new mechanical episode.',
							)
						const previous = await readMechanicalClosure(args.store, prior, priorHistory, last.id)
						if (
							priorPlans.some((row) => row.payload.executionId === execution.id) ||
							priorHistory.indexOf(previous.receipt) >=
								priorHistory.findIndex((row) => row.id === terminal[0]!.id)
						)
							throw new Error(
								'Mechanical failure predates successful closure; allowance cannot replenish.',
							)
					}
					episode = {
						id: randomUUID(),
						changeId: operation.changeId,
						operationId: operation.id,
						kind: 'recovery',
						used: '0',
						limit: String(resolution.config.work.recovery.maxAttempts),
						open: true,
						createdAt: new Date().toISOString(),
						closedAt: null,
					}
					await args.store.admitFailureEpisode(episode, {
						id: randomUUID(),
						changeId: operation.changeId,
						operationId: operation.id,
						kind: 'mechanical-recovery-opened',
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						payload: {
							episodeId: episode.id,
							executionId: execution.id,
							resourceId: resource.id,
							attemptId: attempt.id,
							limit: episode.limit,
							revisionId: operation.revisionId,
						},
						createdAt: episode.createdAt,
					})
				}
				// Exhaustion is a held result, not a transaction error: retain the
				// immutable creation limit even when the configured allowance is zero.
				if (stopping || BigInt(episode.used) >= BigInt(episode.limit)) return false
				const plan = {
					id: args.planId,
					changeId: operation.changeId,
					operationId: operation.id,
					kind: 'mechanical-recovery-planned',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					payload: {
						planId: args.planId,
						episodeId: episode.id,
						executionId: execution.id,
						resourceId: resource.id,
						attemptId: attempt.id,
						checkpointId: claim.checkpointId!,
						expectedUsed: episode.used,
					},
					createdAt: new Date().toISOString(),
				}
				episode = await args.store.admitFailureAttempt(episode.id, episode.used, plan)
				return true
			})
			if (!consumed)
				return {
					status: 'held',
					reason: 'Mechanical recovery allowance exhausted or invocation stopped.',
					episodeId: episode!.id,
				}
			if (stopping)
				return {
					status: 'held',
					reason: 'Mechanical plan consumed; Stop blocks continuation.',
					episodeId: episode!.id,
				}
			const result: OwnedExecutionResult = await continueOwnedExecution({
				store: args.store,
				git: args.git,
				operation,
				attempt,
				checkControl: async () => (stopping ? 'stopping' : 'running'),
				workspacePath: resource.path,
				destinationKey: claim.destinationKey,
				resourceId: resource.id,
				executionId: execution.id,
				checkpointId: claim.checkpointId!,
				instructions: args.instructions,
				contextSnapshot: { mechanicalRecoveryPlanId: args.planId },
				maxConcurrent: resolution.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
				commitCount: args.commitCount,
				beforeDispatch: async () => {
					await assertOwningExecutionConfig(args.store, args.projectRoot)
					if (stopping) throw new Error('Mechanical continuation stopped before dispatch.')
				},
				resolveSelection: () =>
					resolveExecutionLaunchSelection({
						owningProjectRoot: args.projectRoot,
						operation: operation.kind === 'sliceImplement' ? 'sliceImplement' : 'changeImplement',
						instructions: args.instructions,
						contextSnapshot: { mechanicalRecoveryPlanId: args.planId },
						buildLaunch: args.buildLaunch,
					}),
			})
			if (result.stopRequested || stopping || !result.candidate)
				return {
					status: 'held',
					reason: 'Mechanical retry did not produce a ready Candidate.',
					episodeId: episode!.id,
				}
			const current = (await args.store.read(operationSchema, operation.id))!
			const verification = await verifyOperationCandidate({
				...args,
				operation: current,
				candidate: result.candidate,
				resource: result.resource,
				runRole: async (invocation) => {
					if (stopping) throw new Error('Mechanical reassessment stopped before execution.')
					const report = await args.runRole(invocation)
					if (stopping) throw new Error('Mechanical reassessment stopped before admission.')
					return report
				},
				attemptId: attempt.id,
				phase: 'repair',
			})
			if (!verification.accepted || verification.gate.gate.status !== 'passed' || stopping)
				return {
					status: 'held',
					reason: 'Mechanical retry verification/reassessment did not pass.',
					episodeId: episode!.id,
				}
			await args.store.withSession(async () => {
				await assertOwningExecutionConfig(args.store, args.projectRoot)
				const proof = await readSuccessfulGateEvidence({
					store: args.store,
					gateId: verification.gate.gate.id,
					current: true,
				})
				if (
					proof.producer.execution.id !== result.execution.id ||
					proof.candidate.id !== result.candidate!.id ||
					proof.attempt.id !== attempt.id
				)
					throw new Error('Mechanical closure lost its exact corrective producer.')
				if (stopping) throw new Error('Mechanical closure stopped before admission.')
				const closedAt = new Date().toISOString()
				const receipt: ReceiptRecord = {
					id: randomUUID(),
					changeId: operation.changeId,
					operationId: operation.id,
					kind: 'mechanical-recovery-closed',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					payload: {
						episodeId: episode!.id,
						planId: args.planId,
						executionId: result.execution.id,
						candidateId: result.candidate!.id,
						gateId: verification.gate.gate.id,
						attemptId: attempt.id,
						used: episode!.used,
					},
					createdAt: closedAt,
				}
				await args.store.closeFailureEpisode(episode!.id, episode!.used, closedAt, receipt)
				if (stopping)
					throw new Error('Mechanical closure stopped during persistence; rollback retained episode.')
				const savedEpisode = await args.store.read(failureEpisodeSchema, episode!.id)
				const savedReceipt = await args.store.read(receiptSchema, receipt.id)
				if (
					!isDeepStrictEqual(savedEpisode, { ...episode!, open: false, closedAt }) ||
					!isDeepStrictEqual(savedReceipt, receipt)
				)
					throw new Error('Mechanical closure failed exact projection/receipt readback.')
				if (stopping) throw new Error('Mechanical closure stopped before final readback admission.')
			})
			return {
				status: 'corrected',
				executionId: result.execution.id,
				candidateId: result.candidate.id,
				episodeId: episode!.id,
			}
		})
	} catch (error) {
		return { status: 'held', reason: error instanceof Error ? error.message : String(error) }
	} finally {
		process.removeListener('SIGINT', stop)
		args.signal?.removeEventListener('abort', stop)
	}
}
