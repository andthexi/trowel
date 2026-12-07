import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	changeSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
	type PullRequestRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { DeliveryPr, GhDeliveryOps } from '../utils/gh-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { readChangeTerminalEvidence } from './lifecycle.ts'
import { assertLocalEffectsSettled, readLocalEffect, reconcileLocalEffectInventory } from './local-effects.ts'
import { holdUnacknowledgedClaims, withInvocationClaim } from './ownership.ts'
import { publicationPlanKinds, publicationPlanSettled } from './publication-fence.ts'
import {
	assertTerminalResourceStopped,
	cleanupWorkflowResources,
	type TerminalResourceRuntime,
} from './terminal-resources.ts'

const abortInput = v.object({ changeId: changeSchema.pkField.pipe, requestId: receiptSchema.pkField.pipe })
export type WorkflowAbortRuntime = TerminalResourceRuntime & {
	provider: Pick<GhDeliveryOps, 'readPr'>
	closePr(record: PullRequestRecord, actual: DeliveryPr): Promise<DeliveryPr>
	confirmExact(message: string, expected: string): Promise<boolean>
}

export async function requestWorkflowAbort(args: { store: WorkflowStore; changeId: string; requestId: string }) {
	const input = validateJson(abortInput, JSON.stringify(args), 'Abort request')
	await assertOwningExecutionConfig(args.store)
	return args.store.withSession(async () => {
		const change = await args.store.read(changeSchema, input.changeId)
		if (!change) throw new Error('Abort Change missing.')
		const history = await args.store.readHistory(receiptSchema),
			terminal = readChangeTerminalEvidence(change, history)
		if (terminal?.kind === 'change-abandoned') {
			if (input.requestId !== terminal.payload.requestId)
				throw new Error('Terminal Abort replay requires its original request id; no cleanup authorized.')
			const request = history.find(
				(r) =>
					r.id === terminal.payload.requestId &&
					r.kind === 'change-abort-requested' &&
					r.changeId === input.changeId,
			)
			if (
				!request ||
				request.operationId !== null ||
				request.payload.activeRevisionId !== change.activeRevisionId
			)
				throw new Error('Abandoned Change lacks its exact Abort request; preserve and hold.')
			return request
		}
		if (
			history.some(
				(r) =>
					r.changeId === input.changeId &&
					(r.kind === 'change-accepted' ||
						((r.kind === 'provider-integration-recorded' || r.kind === 'integration-published') &&
							r.payload.destinationRef === `refs/heads/${change.targetBranch}`)),
			)
		)
			throw new Error('Target has landed; Abort cannot discard shipped work. Use Ship.')
		const prior = history.find((r) => r.id === input.requestId)
		if (prior) {
			if (prior.kind !== 'change-abort-requested' || prior.changeId !== input.changeId)
				throw new Error('Abort token conflicts with immutable history.')
			return prior
		}
		const pending = history.find((r) => r.kind === 'change-abort-requested' && r.changeId === input.changeId)
		if (pending) return pending
		const receipt = {
			id: input.requestId,
			changeId: input.changeId,
			operationId: null,
			kind: 'change-abort-requested',
			sourceId: null,
			baseId: null,
			payload: { activeRevisionId: change.activeRevisionId },
			createdAt: new Date().toISOString(),
		}
		for (const operation of (await args.store.list(operationSchema)).filter(
			(op) => op.changeId === input.changeId && op.desiredControl === 'running',
		)) {
			await args.store.appendReceiptAndTransition(
				operationSchema,
				operation.id,
				operation,
				{
					...receipt,
					id: randomUUID(),
					operationId: operation.id,
					kind: 'abort-stop-requested',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
				},
				(op) => ({ ...op, desiredControl: 'stopping' as const, updatedAt: receipt.createdAt }),
			)
		}
		for (const request of (await args.store.list(shippingRequestSchema)).filter(
			(r) =>
				r.changeId === input.changeId &&
				(r.state === 'active' || r.state === 'waiting' || r.state === 'suspended' || r.state === 'cancelling'),
		)) {
			const unresolved = history.filter(
				(r) =>
					r.changeId === input.changeId &&
					publicationPlanKinds.some((kind) => kind === r.kind) &&
					!publicationPlanSettled(history, r.id),
			)
			await args.store.appendReceiptAndTransition(
				shippingRequestSchema,
				request.id,
				request,
				{
					...receipt,
					id: randomUUID(),
					kind: unresolved.length ? 'abort-shipping-cancel-requested' : 'abort-shipping-cancelled',
					payload: { requestId: request.id, unresolvedPlanIds: unresolved.map((r) => r.id) },
				},
				(r) => ({
					...r,
					state: unresolved.length ? ('cancelling' as const) : ('cancelled' as const),
					updatedAt: receipt.createdAt,
				}),
			)
		}
		return args.store.insertImmutable(receiptSchema, receipt)
	})
}

function exactPr(record: PullRequestRecord, actual: DeliveryPr) {
	if (
		actual.repo !== record.providerRepo ||
		String(actual.number) !== record.number ||
		actual.sourceBranch !== record.sourceBranch ||
		actual.destinationBranch !== record.destinationBranch
	)
		throw new Error('Abort PR exact recorded target differs.')
}

export async function finishWorkflowAbort(runtime: WorkflowAbortRuntime, changeId: string, requestId: string) {
	return withGitReadController(() => finishWorkflowAbortWithinReader(runtime, changeId, requestId))
}

async function finishWorkflowAbortWithinReader(runtime: WorkflowAbortRuntime, changeId: string, requestId: string) {
	const request = await requestWorkflowAbort({ store: runtime.store, changeId, requestId })
	await withInvocationClaim(runtime.store, async (owner) => {
		await holdUnacknowledgedClaims(runtime.store, owner.invocationId)
		const change = await runtime.store.read(changeSchema, changeId)
		if (!change) throw new Error('Abort Change disappeared.')
		const history = await runtime.store.readHistory(receiptSchema),
			terminal = readChangeTerminalEvidence(change, history)
		if (terminal) {
			if (terminal.kind !== 'change-abandoned') throw new Error('Abort cleanup needs change-abandoned evidence.')
			return
		}
		for (const admission of history.filter(
			(r) => r.changeId === changeId && r.kind === 'creation-effect-admitted',
		)) {
			const completed = history.filter(
				(r) => r.kind === 'creation-effect-completed' && r.payload.admissionId === admission.id,
			)
			if (
				completed.length !== 1 ||
				completed[0]!.changeId !== changeId ||
				completed[0]!.operationId !== null ||
				!isDeepStrictEqual(completed[0]!.payload, { admissionId: admission.id, ...admission.payload })
			)
				throw new Error(
					'Creation effect outcome unresolved; Abort preserves Change and exact partial receipts.',
				)
		}
		if (
			history.some(
				(plan) =>
					plan.changeId === changeId &&
					publicationPlanKinds.some((kind) => kind === plan.kind) &&
					!publicationPlanSettled(history, plan.id),
			)
		)
			throw new Error('Publication outcome unresolved; Abort preserves Change until exact reconciliation.')
		await reconcileLocalEffectInventory(runtime.store, changeId)
		const cleanupConfig = await assertOwningExecutionConfig(runtime.store),
			cleanupGit = (await import('../utils/git-ops.ts')).createRepoGit(runtime.store.identity.projectRoot)
		if (cleanupConfig.config.abort.deleteBranch !== 'never') {
			const view = await runtime.store.readChangeView(changeId),
				resources = (await runtime.store.list(resourceSchema)).filter((r) => r.changeId === changeId)
			const effects = (await runtime.store.readHistory(receiptSchema))
				.filter((r) => r.changeId === changeId && r.kind === 'local-effect-completed')
				.map((r) => readLocalEffect(r.payload.effect).branch)
			const branches = [
				change.changeBranch,
				...(view?.slices.map((s) => s.sliceBranch) ?? []),
				...resources.map((r) => r.branch),
				...effects,
			].filter((b) => b !== change.targetBranch)
			if (branches.includes(await cleanupGit.currentBranch()))
				throw new Error('Abort cleanup may delete current owned branch; switch branches first.')
		}
		for (const resource of (await runtime.store.list(resourceSchema)).filter((r) => r.changeId === changeId))
			await assertTerminalResourceStopped(runtime.store, resource)
		const records = (await runtime.store.list(pullRequestSchema)).filter((pr) => pr.changeId === changeId)
		const open: Array<{ record: PullRequestRecord; actual: DeliveryPr }> = []
		for (const record of records) {
			const actual = await runtime.provider.readPr(record.providerRepo, Number(record.number))
			exactPr(record, actual)
			if (actual.state === 'merged') {
				if (actual.destinationBranch === change.targetBranch)
					throw new Error('Change PR landed; hold Abort, use verified Ship.')
				continue
			}
			if (actual.state === 'open') open.push({ record, actual })
		}
		if (
			open.length &&
			(!runtime.interactive ||
				!(await runtime.confirmExact(
					`Close exactly ${open.length} recorded open unmerged PRs and abort Change ${changeId}? Type the exact Change id.`,
					changeId,
				)))
		)
			throw new Error('Abort exact-id confirmation required; records/work preserved.')
		for (const { record, actual } of open) {
			const history = await runtime.store.readHistory(receiptSchema)
			const plans = history.filter(
				(r) => r.kind === 'abort-pr-close-planned' && r.payload.pullRequestId === record.id,
			)
			if (plans.length)
				throw new Error('Prior PR closure outcome unresolved; inspect exact target without repeating closure.')
			const fresh = await runtime.provider.readPr(record.providerRepo, Number(record.number))
			exactPr(record, fresh)
			if (!isDeepStrictEqual(fresh, actual)) throw new Error('PR changed after confirmation; no stale closure.')
			const plan = {
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'abort-pr-close-planned',
				sourceId: actual.head,
				baseId: actual.base,
				payload: { pullRequestId: record.id, providerRepo: record.providerRepo, number: record.number, actual },
				createdAt: new Date().toISOString(),
			}
			await runtime.store.insertImmutable(receiptSchema, plan)
			const closed = await runtime.closePr(record, actual)
			exactPr(record, closed)
			const readback = await runtime.provider.readPr(record.providerRepo, Number(record.number))
			exactPr(record, readback)
			if (
				closed.state !== 'closed' ||
				readback.state !== 'closed' ||
				readback.head !== actual.head ||
				readback.base !== actual.base
			)
				throw new Error('Exact PR closure readback unknown; no repeated effect or abandonment.')
			await runtime.store.appendReceiptAndTransition(
				pullRequestSchema,
				record.id,
				record,
				{
					...plan,
					id: randomUUID(),
					kind: 'abort-pr-closed',
					payload: { requestId: plan.id, pullRequestId: record.id, actual: readback },
				},
				(pr) => ({ ...pr, state: 'closed', draft: readback.draft, updatedAt: readback.updatedAt }),
			)
		}
		await runtime.store.withSession(async () => {
			assertLocalEffectsSettled(await runtime.store.readHistory(receiptSchema), changeId)
			for (const operation of (await runtime.store.list(operationSchema)).filter(
				(op) => op.changeId === changeId && op.desiredControl === 'stopping',
			)) {
				await runtime.store.appendReceiptAndTransition(
					operationSchema,
					operation.id,
					operation,
					{
						id: randomUUID(),
						changeId,
						operationId: operation.id,
						kind: 'abort-stop-acknowledged',
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						payload: {},
						createdAt: new Date().toISOString(),
					},
					(op) => ({ ...op, desiredControl: 'stopped' as const, updatedAt: new Date().toISOString() }),
				)
			}
			const now = new Date().toISOString()
			await runtime.store.appendReceiptAndTransition(
				changeSchema,
				changeId,
				change,
				{
					id: randomUUID(),
					changeId,
					operationId: null,
					kind: 'change-abandoned',
					sourceId: null,
					baseId: null,
					payload: { requestId: request.id },
					createdAt: now,
				},
				(c) => ({ ...c, closedAt: now }),
			)
		})
	})
	await cleanupWorkflowResources(runtime, changeId)
}
