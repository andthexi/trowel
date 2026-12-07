import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import {
	changeSchema,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { createRevisionSnapshot } from './revisions.ts'

export const publicationPlanKinds = [
	'integration-publication-planned',
	'provider-merge-planned',
	'workflow-source-publication-planned',
	'workflow-feedback-source-publication-planned',
	'pr-create-planned',
	'pr-ready-planned',
] as const
export function publicationPlanSettled(
	history: import('../storages/models.ts').ReceiptRecord[],
	planId: string,
): boolean {
	return history.some(
		(r) =>
			[
				'publication-effect-response',
				'publication-effect-refused',
				'integration-published',
				'provider-integration-recorded',
				'pr-created',
				'pr-ready',
				'workflow-feedback-source-published',
			].includes(r.kind) &&
			(r.payload.planId === planId || r.payload.requestId === planId),
	)
}

export type PublicationEffectOutcome<T> =
	{ outcome: 'completed'; value: T } | { outcome: 'refused'; reason: string; evidence: Record<string, unknown> }

export async function withPublicationFence<T>(args: {
	store: WorkflowStore
	operation: OperationRecord
	plan: ReceiptRecord
	planId: string
	shippingRequestId?: string
	verify?: () => Promise<unknown>
	effect: () => Promise<PublicationEffectOutcome<T>>
}): Promise<T> {
	await assertOwningExecutionConfig(args.store)
	let verificationError: unknown = null
	try {
		await args.verify?.()
	} catch (error) {
		verificationError = error
	}
	const admitted = await args.store.withSession(async () => {
		const current = await args.store.read(operationSchema, args.operation.id)
		const history = await args.store.readHistory(receiptSchema)
		const linked = history.filter(
			(r) =>
				r.changeId === args.operation.changeId &&
				(r.operationId === args.operation.id || r.payload.operationId === args.operation.id) &&
				typeof r.payload.shippingRequestId === 'string',
		)
		const requestIds = new Set(linked.map((r) => r.payload.shippingRequestId))
		if (requestIds.size > 1) throw new Error('Competing shipping links require exact effect-owner reconciliation.')
		const requestId =
			args.shippingRequestId ??
			(typeof current?.metadata.shippingRequestId === 'string'
				? current.metadata.shippingRequestId
				: (linked.at(-1)?.payload.shippingRequestId as string | undefined)) ??
			null
		const request = requestId ? await args.store.read(shippingRequestSchema, requestId) : null
		const change = await args.store.read(changeSchema, args.operation.changeId)
		const view = request ? await args.store.readChangeView(args.operation.changeId) : null
		const scopeMatches =
			!request ||
			(view?.activeRevision &&
				isDeepStrictEqual(request.scope, createRevisionSnapshot(view.change, view.slices, view.activeRevision)))
		const plan = await args.store.read(receiptSchema, args.planId)
		if (
			!plan ||
			!isDeepStrictEqual(plan, args.plan) ||
			plan.id !== args.planId ||
			plan.changeId !== args.operation.changeId ||
			plan.operationId !== args.operation.id ||
			!publicationPlanKinds.some((kind) => kind === plan.kind)
		)
			throw new Error('Final publication requires its exact durable intent.')
		if (
			history.some(
				(r) =>
					[
						'publication-effect-admitted',
						'publication-effect-response',
						'publication-effect-refused',
						'publication-effect-uncertain',
					].includes(r.kind) && r.payload.planId === plan.id,
			)
		)
			throw new Error('Publication effect already admitted or resolved; reconcile without a second dispatch.')
		if (
			verificationError ||
			!isDeepStrictEqual(current, args.operation) ||
			!scopeMatches ||
			!change ||
			change.closedAt !== null ||
			change.activeRevisionId !== args.operation.revisionId ||
			history.some((r) => r.changeId === args.operation.changeId && r.kind === 'change-abort-requested') ||
			!current ||
			current.desiredControl !== 'running' ||
			current.status !== args.operation.status ||
			current.expectedSource !== args.operation.expectedSource ||
			current.expectedBase !== args.operation.expectedBase ||
			current.revisionId !== args.operation.revisionId ||
			(requestId &&
				(!request ||
					request.changeId !== current.changeId ||
					request.revisionId !== current.revisionId ||
					(request.state !== 'active' && request.state !== 'waiting'))) ||
			history.some(
				(r) =>
					(r.kind === 'shipping-stop-requested' || r.kind === 'abort-stop-requested') &&
					r.operationId === current.id,
			)
		) {
			await args.store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				kind: 'publication-effect-refused',
				sourceId: args.operation.expectedSource,
				baseId: args.operation.expectedBase,
				payload: {
					planId: plan.id,
					shippingRequestId: requestId,
					reason: 'cancelled/stopped/changed before effect admission',
				},
				createdAt: new Date().toISOString(),
			})
			return { refused: true as const, requestId }
		}
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: current.changeId,
			operationId: current.id,
			kind: 'publication-effect-admitted',
			sourceId: current.expectedSource,
			baseId: current.expectedBase,
			payload: { planId: plan.id, shippingRequestId: requestId, operation: current },
			createdAt: new Date().toISOString(),
		})
		return { refused: false as const, requestId }
	})
	if (admitted.refused) throw new Error('Publication cancelled/stopped or changed before final effect dispatch.')
	let result: PublicationEffectOutcome<T>
	try {
		result = await args.effect()
	} catch (error) {
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			kind: 'publication-effect-uncertain',
			sourceId: args.operation.expectedSource,
			baseId: args.operation.expectedBase,
			payload: { planId: args.planId, shippingRequestId: admitted.requestId },
			createdAt: new Date().toISOString(),
		})
		throw error
	}
	const refused = result.outcome === 'refused'
	try {
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			kind: refused ? 'publication-effect-refused' : 'publication-effect-response',
			sourceId: args.operation.expectedSource,
			baseId: args.operation.expectedBase,
			payload: {
				planId: args.planId,
				shippingRequestId: admitted.requestId,
				...(result.outcome === 'refused' ? { reason: result.reason, evidence: result.evidence } : {}),
			},
			createdAt: new Date().toISOString(),
		})
	} catch (error) {
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			kind: 'publication-effect-uncertain',
			sourceId: args.operation.expectedSource,
			baseId: args.operation.expectedBase,
			payload: {
				planId: args.planId,
				shippingRequestId: admitted.requestId,
				reason: 'Exact effect outcome receipt publication failed',
			},
			createdAt: new Date().toISOString(),
		})
		throw error
	}
	if (result.outcome === 'refused') throw new Error(`Publication effect refused: ${result.reason}`)
	return result.value
}
