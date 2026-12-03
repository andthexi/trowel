import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	sliceSchema,
	type ChangeRecord,
	type SliceRecord,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { validateJson } from '../utils/parse-json.ts'

const localEffectPipe = v.object({
	kind: v.in(['branch-create', 'worktree-create', 'branch-advance'] as const),
	branch: v.string(),
	expected: v.string(),
	path: v.nullable(v.string()),
})
export type LocalEffect = ReturnType<typeof readLocalEffect>
export function readLocalEffect(value: unknown) {
	return validateJson(localEffectPipe, JSON.stringify(value), 'Local Git effect inventory')
}

/** A short admission orders ordinary Abort before or after a local Git effect.
 * Git runs outside the session. Exact completion is inventory even if subsequent
 * Operation/producer admission is stopped. Unknown effects remain held. */
export async function runLocalEffect<T>(args: {
	store: WorkflowStore
	operation: OperationRecord
	plan: ReceiptRecord
	effect: LocalEffect
	run: () => Promise<T>
}): Promise<T> {
	const admission = await args.store.withSession(async () => {
		await args.store.assertChangeDispatchable(args.operation.changeId)
		const plan = await args.store.read(receiptSchema, args.plan.id),
			current = await args.store.read(operationSchema, args.operation.id),
			history = await args.store.readReceiptKinds(['local-effect-admitted'])
		if (
			!plan ||
			!isDeepStrictEqual(plan, args.plan) ||
			plan.changeId !== args.operation.changeId ||
			plan.operationId !== args.operation.id
		)
			throw new Error('Local effect needs its exact durable owner intent.')
		if ((current && !isDeepStrictEqual(current, args.operation)) || args.operation.desiredControl !== 'running')
			throw new Error('Local effect Operation changed/stopped before admission.')
		if (!current && (plan.kind !== 'operation-branch-planned' || !isDeepStrictEqual(plan.payload.operation, args.operation)))
			throw new Error('Unadmitted local branch needs its exact planned Operation.')
		if (history.some((r) => r.kind === 'local-effect-admitted' && r.payload.planId === plan.id))
			throw new Error('Local effect already admitted; reconcile without dispatching it again.')
		return args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			kind: 'local-effect-admitted',
			sourceId: args.operation.expectedSource,
			baseId: args.operation.expectedBase,
			payload: { planId: plan.id, operation: args.operation, effect: readLocalEffect(args.effect) },
			createdAt: new Date().toISOString(),
		})
	})
	try {
		const value = await args.run()
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			kind: 'local-effect-completed',
			sourceId: args.operation.expectedSource,
			baseId: args.operation.expectedBase,
			payload: { admissionId: admission.id, planId: admission.payload.planId, effect: admission.payload.effect },
			createdAt: new Date().toISOString(),
		})
		return value
	} catch (error) {
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			kind: 'local-effect-uncertain',
			sourceId: args.operation.expectedSource,
			baseId: args.operation.expectedBase,
			payload: { admissionId: admission.id, planId: admission.payload.planId },
			createdAt: new Date().toISOString(),
		})
		throw error
	}
}

export function assertLocalEffectsSettled(history: ReceiptRecord[], changeId: string): void {
	for (const admission of history.filter((r) => r.changeId === changeId && r.kind === 'local-effect-admitted')) {
		const completed = history.filter((r) => r.kind === 'local-effect-completed' && r.payload.admissionId === admission.id)
		if (
			completed.length !== 1 ||
			completed[0]!.changeId !== changeId ||
			completed[0]!.operationId !== admission.operationId ||
			completed[0]!.payload.planId !== admission.payload.planId ||
			!isDeepStrictEqual(completed[0]!.payload.effect, admission.payload.effect)
		)
			throw new Error('Local Git effect outcome unresolved; Abort preserves Change and exact intent.')
	}
}

/** Reconcile only recorded completed paths. Unknown/in-flight effects are held,
 * never inferred from a directory or ref that merely resembles success. */
export async function reconcileLocalEffectInventory(store: WorkflowStore, changeId: string): Promise<void> {
	const history = await store.readHistory(receiptSchema)
	assertLocalEffectsSettled(history, changeId)
	for (const admission of history.filter((r) => r.changeId === changeId && r.kind === 'local-effect-admitted')) {
		const completion = history.find((r) => r.kind === 'local-effect-completed' && r.payload.admissionId === admission.id)!
		const effect = readLocalEffect(completion.payload.effect)
		if (effect.kind !== 'worktree-create') continue
		if (!effect.path) throw new Error('Completed worktree effect has no exact path; preserve.')
		await store.withSession(async () => {
			if (
				(await store.list(resourceSchema)).some(
					(r) => r.changeId === changeId && r.operationId === admission.operationId && r.path === effect.path,
				)
			)
				return
			if ((await store.list(executionSchema)).some((e) => e.operationId === admission.operationId))
				throw new Error('Local worktree has execution history without a Resource; preserve without invented cessation.')
			const operation = await store.read(operationSchema, admission.operationId!)
			if (!operation) throw new Error('Completed worktree effect owner is missing; preserve.')
			const resource = {
				id: randomUUID(),
				changeId,
				operationId: operation.id,
				executionId: null,
				kind: 'workspace-preparation',
				path: effect.path!,
				branch: effect.branch,
				ownerInvocationId: null,
				state: 'held' as const,
				inventory: [],
				metadata: { localEffectAdmissionId: admission.id, localEffectCompletionId: completion.id },
				updatedAt: new Date().toISOString(),
			}
			await store.admitResource(resource, {
				id: randomUUID(),
				changeId,
				operationId: operation.id,
				kind: 'local-worktree-inventory-reconciled',
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				payload: { resourceId: resource.id, admissionId: admission.id, completionId: completion.id, effect },
				createdAt: resource.updatedAt,
			})
		})
	}
}

export async function assertPreparedWorkspaceStopped(
	store: WorkflowStore,
	resource: import('../storages/models.ts').ResourceRecord,
): Promise<void> {
	const { admission, completion, executions } = await store.withSession(async () => ({
		admission: await store.read(receiptSchema, String(resource.metadata.localEffectAdmissionId)),
		completion: await store.read(receiptSchema, String(resource.metadata.localEffectCompletionId)),
		executions: (await store.list(executionSchema)).filter((e) => e.operationId === resource.operationId),
	}))
	if (
		resource.executionId !== null ||
		resource.kind !== 'workspace-preparation' ||
		resource.state !== 'held' ||
		executions.length ||
		!admission ||
		!completion ||
		admission.kind !== 'local-effect-admitted' ||
		completion.kind !== 'local-effect-completed' ||
		admission.changeId !== resource.changeId ||
		admission.operationId !== resource.operationId ||
		completion.changeId !== resource.changeId ||
		completion.operationId !== resource.operationId ||
		completion.payload.admissionId !== admission.id ||
		!isDeepStrictEqual(completion.payload.effect, admission.payload.effect)
	)
		throw new Error('Workspace preparation lacks exact completed no-writer effect evidence; preserve.')
	const effect = readLocalEffect(completion.payload.effect)
	if (effect.kind !== 'worktree-create' || effect.path !== resource.path || effect.branch !== resource.branch)
		throw new Error('Workspace preparation effect path/ref differs; preserve.')
}

/** Advance only the stored unused Slice selected from exact materialization.
 * The Change-scoped admission is visible to Abort even before any Operation.
 * No Git call occurs in this short session; unfinished intent is never retried. */
export async function advanceMaterializedSliceBranch(args: {
	store: WorkflowStore
	change: ChangeRecord
	slice: SliceRecord
	previous: string
	commit: string
	previousRemote: string
	run: () => Promise<void>
}): Promise<void> {
	const effect = readLocalEffect({ kind: 'branch-advance', branch: args.slice.sliceBranch, expected: args.commit, path: null })
	const admission = await args.store.withSession(async () => {
		const current = await args.store.assertChangeDispatchable(args.change.id),
			slice = await args.store.read(sliceSchema, args.slice.id)
		const history = await args.store.readHistory(receiptSchema)
		if (
			!isDeepStrictEqual(current, args.change) ||
			!isDeepStrictEqual(slice, args.slice) ||
			args.slice.changeId !== current.id ||
			!args.slice.sliceBranch ||
			args.previous !== current.materialization.base ||
			args.previousRemote !== args.previous ||
			(await args.store.list(operationSchema)).some((op) => op.changeId === current.id && op.sliceIds.includes(args.slice.id))
		)
			throw new Error('Materialized Slice branch admission changed or has an owner; preserve without advancement.')
		if (
			history.some(
				(r) => r.changeId === current.id && r.kind === 'workflow-slice-base-advance-planned' && r.payload.sliceId === slice!.id,
			)
		)
			throw new Error('Slice base advancement intent retained; reconcile without another effect.')
		const plan = await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: current.id,
			operationId: null,
			kind: 'workflow-slice-base-advance-planned',
			sourceId: args.previous,
			baseId: args.commit,
			payload: { sliceId: slice!.id, change: current, slice, previousRemote: args.previousRemote, effect },
			createdAt: new Date().toISOString(),
		})
		return args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: current.id,
			operationId: null,
			kind: 'local-effect-admitted',
			sourceId: args.previous,
			baseId: args.commit,
			payload: { planId: plan.id, effect, sliceId: slice!.id },
			createdAt: new Date().toISOString(),
		})
	})
	try {
		await args.run()
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: admission.changeId,
			operationId: null,
			kind: 'local-effect-completed',
			sourceId: admission.sourceId,
			baseId: admission.baseId,
			payload: { admissionId: admission.id, planId: admission.payload.planId, effect: admission.payload.effect },
			createdAt: new Date().toISOString(),
		})
	} catch (error) {
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: admission.changeId,
			operationId: null,
			kind: 'local-effect-uncertain',
			sourceId: admission.sourceId,
			baseId: admission.baseId,
			payload: { admissionId: admission.id, planId: admission.payload.planId },
			createdAt: new Date().toISOString(),
		})
		throw error
	}
}
