import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	changeSchema,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	type ShippingRequestRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { validateJson } from '../utils/parse-json.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { withInvocationClaim } from './ownership.ts'
import { publicationPlanKinds, publicationPlanSettled } from './publication-fence.ts'
import { createRevisionSnapshot } from './revisions.ts'

const requestInput = v.object({
	changeId: changeSchema.fields.id.pipe,
	requestId: v.optional(shippingRequestSchema.fields.id.pipe),
})
const requestReadInput = v.object({
	changeId: changeSchema.fields.id.pipe,
	requestId: shippingRequestSchema.fields.id.pipe,
})
const controlInput = v.object({
	changeId: changeSchema.fields.id.pipe,
	requestId: shippingRequestSchema.fields.id.pipe,
	controlId: receiptSchema.fields.id.pipe,
})
const waitInput = v.object({
	changeId: changeSchema.fields.id.pipe,
	requestId: shippingRequestSchema.fields.id.pipe,
	reasons: v.array(v.string()),
})

async function currentScope(store: WorkflowStore, changeId: string) {
	await assertOwningExecutionConfig(store)
	const view = await store.readChangeView(changeId)
	if (
		!view ||
		view.change.closedAt !== null ||
		!view.activeRevision ||
		view.change.materialization.state !== 'complete'
	)
		throw new Error('Ship requires an open, completely materialized Change with an approved Revision.')
	const snapshot = createRevisionSnapshot(view.change, view.slices, view.activeRevision)
	if (
		!isDeepStrictEqual(snapshot.contract, view.activeRevision.contract) ||
		!isDeepStrictEqual(snapshot.blockerGraph, view.activeRevision.blockerGraph)
	)
		throw new Error('Current Change/Slices differ from the approved Revision; no implicit shipping scope.')
	return { revisionId: view.activeRevision.id, scope: snapshot }
}

/** Explicit Ship authorizes intent, never candidate approval or publication.
 * Existing intent survives waits/restarts; only explicit reauthorization can
 * rebind a request suspended by the approved Revision activation protocol. */
export async function requestShipping(args: {
	store: WorkflowStore
	changeId: string
	requestId?: string
}): Promise<ShippingRequestRecord> {
	const input = validateJson(requestInput, JSON.stringify(args), 'Shipping request input')
	return withInvocationClaim(args.store, async () => {
		const current = await currentScope(args.store, input.changeId)
		return args.store.withSession(async () => {
			const requests = (await args.store.list(shippingRequestSchema)).filter((r) => r.changeId === input.changeId)
			const pending = requests.filter(
				(r) =>
					r.state === 'active' ||
					r.state === 'waiting' ||
					r.state === 'suspended' ||
					r.state === 'cancelling',
			)
			if (pending.length > 1) throw new Error('Competing shipping intents require human resolution.')
			if (pending[0] && input.requestId && pending[0].id !== input.requestId)
				throw new Error('A pending shipping intent already exists; use its exact request ID.')
			const prior = input.requestId ? await args.store.read(shippingRequestSchema, input.requestId) : pending[0]
			if (prior) {
				if (prior.changeId !== input.changeId || pending.some((p) => p.id !== prior.id))
					throw new Error('Shipping request belongs to a different Change or competes with current intent.')
				if (prior.state === 'cancelling')
					throw new Error(
						'Shipping cancellation needs exact publication outcome reconciliation; no fresh intent.',
					)
				if (prior.state === 'cancelled' || prior.state === 'complete')
					throw new Error('Terminal shipping intent cannot be restarted; issue a fresh Ship request.')
				if (prior.revisionId !== current.revisionId || !isDeepStrictEqual(prior.scope, current.scope)) {
					if (prior.state !== 'suspended')
						throw new Error(
							'Shipping scope changed without a recorded Revision suspension; preserve intent and hold.',
						)
					const receipt = shippingReceipt(prior, 'shipping-reauthorized', {
						fromRevisionId: prior.revisionId,
						revisionId: current.revisionId,
						scope: current.scope,
					})
					return args.store.appendReceiptAndTransition(
						shippingRequestSchema,
						prior.id,
						prior,
						receipt,
						(r) => ({
							...r,
							...current,
							state: 'active' as const,
							updatedAt: receipt.createdAt,
						}),
					)
				}
				return prior
			}
			const now = new Date().toISOString(),
				request: ShippingRequestRecord = {
					id: input.requestId ?? randomUUID(),
					changeId: input.changeId,
					...current,
					state: 'active',
					createdAt: now,
					updatedAt: now,
				}
			await args.store.insertShippingRequest(request)
			await args.store.insertImmutable(
				receiptSchema,
				shippingReceipt(request, 'shipping-requested', {
					revisionId: request.revisionId,
					scope: request.scope,
				}),
			)
			return request
		})
	})
}

export async function readShippingRequest(args: {
	store: WorkflowStore
	changeId: string
	requestId: string
}): Promise<ShippingRequestRecord | null> {
	const input = validateJson(requestReadInput, JSON.stringify(args), 'Shipping request read')
	const request = await args.store.read(shippingRequestSchema, input.requestId)
	if (request && request.changeId !== input.changeId) throw new Error('Shipping request Change identity differs.')
	return request
}

export async function transitionShippingWait(args: {
	store: WorkflowStore
	changeId: string
	requestId: string
	reasons: string[]
}): Promise<ShippingRequestRecord> {
	const input = validateJson(waitInput, JSON.stringify(args), 'Shipping wait input')
	return withInvocationClaim(args.store, () =>
		args.store.withSession(async () => {
			const request = await readShippingRequest({ ...args, ...input })
			if (!request || (request.state !== 'active' && request.state !== 'waiting'))
				throw new Error('Only active shipping intent may wait.')
			const current = await currentScope(args.store, input.changeId)
			if (request.revisionId !== current.revisionId || !isDeepStrictEqual(request.scope, current.scope))
				throw new Error('Shipping wait scope is stale; renewed explicit Ship required.')
			const receipt = shippingReceipt(request, 'shipping-wait', {
				reasons: input.reasons,
				revisionId: request.revisionId,
			})
			return args.store.appendReceiptAndTransition(shippingRequestSchema, request.id, request, receipt, (r) => ({
				...r,
				state: 'waiting' as const,
				updatedAt: receipt.createdAt,
			}))
		}),
	)
}

/** Ordinary Repo control access intentionally does not acquire runner lock.
 * Existing owner observes stopping; cancellation never abandons or cleans work. */
export async function cancelShippingRequest(args: {
	store: WorkflowStore
	changeId: string
	requestId: string
	controlId: string
}): Promise<ShippingRequestRecord> {
	const input = validateJson(controlInput, JSON.stringify(args), 'Shipping cancellation input')
	await assertOwningExecutionConfig(args.store)
	const saved = await args.store.read(receiptSchema, input.controlId)
	if (saved) {
		if (
			(saved.kind !== 'shipping-cancelled' && saved.kind !== 'shipping-cancel-requested') ||
			saved.changeId !== input.changeId ||
			saved.payload.requestId !== input.requestId
		)
			throw new Error('Cancellation token conflicts with prior immutable control.')
		const request = await readShippingRequest({ ...args, ...input })
		if (!request || (request.state !== 'cancelled' && request.state !== 'cancelling'))
			throw new Error('Cancellation receipt lacks its exact current request.')
		if (request.state === 'cancelling')
			return args.store.withSession(async () => {
				const current = (await args.store.read(shippingRequestSchema, request.id))!,
					history = await args.store.readHistory(receiptSchema)
				const pending = validateJson(
					v.array(receiptSchema.pkField.pipe),
					JSON.stringify(saved.payload.unresolvedPlanIds),
					'Cancellation unresolved publication identities',
				)
				if (!pending.every((id) => publicationPlanSettled(history, id))) return current
				const receipt = shippingReceipt(current, 'shipping-cancel-settled', {
					controlId: saved.id,
					requestId: current.id,
					reconciledPlanIds: pending,
				})
				return args.store.appendReceiptAndTransition(
					shippingRequestSchema,
					current.id,
					current,
					receipt,
					(r) => ({
						...r,
						state: 'cancelled' as const,
						updatedAt: receipt.createdAt,
					}),
				)
			})
		return request
	}
	return args.store.withSession(async () => {
		const request = await readShippingRequest({ ...args, ...input })
		if (!request || request.state === 'complete')
			throw new Error('Shipping request is missing or complete; cancellation cannot abandon accepted work.')
		const receipt = shippingReceipt(request, 'shipping-cancelled', { requestId: request.id }, input.controlId)
		const history = await args.store.readHistory(receiptSchema)
		const operationsAtCancel = await args.store.list(operationSchema)
		const selected = new Set(
			history
				.filter((r) => r.changeId === request.changeId && r.payload.shippingRequestId === request.id)
				.map((r) => String(r.payload.operationId ?? r.operationId)),
		)
		for (const op of operationsAtCancel.filter(
			(o) => o.changeId === request.changeId && o.metadata.shippingRequestId === request.id,
		))
			selected.add(op.id)
		let expanded = true
		while (expanded) {
			expanded = false
			for (const row of history) {
				const parent =
					row.kind === 'workflow-observation-planned' || row.kind === 'workflow-integration-requested'
						? row.operationId
						: row.kind === 'workflow-feedback-integration-selected'
							? String(row.payload.originalIntegrationId)
							: null
				if (!parent || !selected.has(parent)) continue
				for (const id of [
					row.payload.observerOperationId,
					row.payload.sourceOperationId,
					row.payload.integrationOperationId,
				])
					if (typeof id === 'string' && !selected.has(id)) {
						selected.add(id)
						expanded = true
					}
			}
		}
		for (const observation of history.filter(
			(r) =>
				r.kind === 'workflow-landed-observed' &&
				selected.has(history.find((p) => p.id === r.payload.integrationId)?.operationId ?? ''),
		))
			selected.add(String(observation.payload.operationId))
		const operations = (await args.store.list(operationSchema)).filter(
			(op) =>
				op.changeId === input.changeId &&
				(op.metadata.shippingRequestId === request.id || selected.has(op.id)) &&
				op.desiredControl === 'running',
		)
		for (const operation of operations)
			await args.store.appendReceiptAndTransition(
				operationSchema,
				operation.id,
				operation,
				{
					...receipt,
					id: randomUUID(),
					operationId: operation.id,
					kind: 'shipping-stop-requested',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
				},
				(op) => ({ ...op, desiredControl: 'stopping' as const, updatedAt: receipt.createdAt }),
			)
		const unresolved = history.filter(
			(r) =>
				selected.has(r.operationId!) &&
				publicationPlanKinds.some((kind) => kind === r.kind) &&
				!publicationPlanSettled(history, r.id),
		)
		const cancelling = unresolved.length > 0
		const admitted = {
			...receipt,
			kind: cancelling ? 'shipping-cancel-requested' : 'shipping-cancelled',
			payload: { ...receipt.payload, unresolvedPlanIds: unresolved.map((r) => r.id) },
		}
		return args.store.appendReceiptAndTransition(shippingRequestSchema, request.id, request, admitted, (r) => ({
			...r,
			state: cancelling ? ('cancelling' as const) : ('cancelled' as const),
			updatedAt: receipt.createdAt,
		}))
	})
}

function shippingReceipt(
	request: ShippingRequestRecord,
	kind: string,
	payload: Record<string, unknown>,
	id: string = randomUUID(),
) {
	return {
		id,
		changeId: request.changeId,
		operationId: null,
		kind,
		sourceId: null,
		baseId: null,
		payload: { requestId: request.id, ...payload },
		createdAt: new Date().toISOString(),
	}
}
