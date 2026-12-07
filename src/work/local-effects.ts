import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	changeSchema,
	decisionSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	shippingRequestSchema,
	sliceSchema,
	type ChangeRecord,
	type OperationRecord,
	type ReceiptRecord,
	type RevisionRecord,
	type ShippingRequestRecord,
	type SliceRecord,
	validateStoredRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { validateJson } from '../utils/parse-json.ts'
import { slug } from '../utils/slug.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { selectAcceptedSliceIds } from './operations.ts'
import { withInvocationClaim } from './ownership.ts'
import { createRevisionSnapshot, validateBlockerGraph } from './revisions.ts'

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

export async function prepareLazySliceBranch(args: {
	store: WorkflowStore
	change: ChangeRecord
	slice: SliceRecord
	revision: RevisionRecord
	base: string
	operation: OperationRecord
	shippingRequest?: ShippingRequestRecord | null
}): Promise<{ branch: string; slice: SliceRecord; operation: OperationRecord; replayed: boolean }> {
	return withInvocationClaim(args.store, async () => {
		const { store } = args
		await assertOwningExecutionConfig(store)
		const inputChange = validateStoredRecord(changeSchema, args.change)
		const inputSlice = validateStoredRecord(sliceSchema, args.slice)
		const inputRevision = validateStoredRecord(revisionSchema, args.revision)
		const inputRequest = args.shippingRequest
			? validateStoredRecord(shippingRequestSchema, args.shippingRequest)
			: null
		const inputOperation = validateStoredRecord(operationSchema, args.operation)
		const branch = `change-${inputChange.id}/slice-${inputSlice.id}-${slug(inputSlice.title)}`
		const git = createRepoGit(store.identity.projectRoot)
		const entry = await store.withSession(async () => {
			await store.assertLazySliceBranchReady({
				change: inputChange,
				slice: inputSlice,
				revision: inputRevision,
				operation: inputOperation,
				shippingRequest: inputRequest,
			})
			const change = await store.assertChangeDispatchable(args.change.id)
			const [slice, revision, allSlices, operations, history, decisions, requests] = await Promise.all([
				store.read(sliceSchema, args.slice.id),
				store.read(revisionSchema, args.revision.id),
				store.list(sliceSchema),
				store.list(operationSchema),
				store.readHistory(receiptSchema),
				store.readHistory(decisionSchema),
				store.list(shippingRequestSchema),
			])
			const slices = allSlices.filter((row) => row.changeId === change.id)
			const snapshot = revision ? createRevisionSnapshot(change, slices, revision) : null
			if (!revision || !isDeepStrictEqual(revision, inputRevision))
				throw new Error('Lazy Slice branch needs the exact current approved Revision.')
			if (
				!slice ||
				!snapshot ||
				!isDeepStrictEqual(change, inputChange) ||
				(inputSlice.sliceBranch !== null && inputSlice.sliceBranch !== branch) ||
				(slice.sliceBranch !== null && slice.sliceBranch !== branch) ||
				!isDeepStrictEqual({ ...slice, sliceBranch: null }, { ...inputSlice, sliceBranch: null })
			)
				throw new Error('Lazy Slice branch records differ from their exact stored projection.')
			if (
				change.activeRevisionId !== revision.id ||
				change.materialization.state !== 'complete' ||
				!isDeepStrictEqual(snapshot.contract, revision.contract) ||
				!isDeepStrictEqual(snapshot.blockerGraph, revision.blockerGraph)
			)
				throw new Error('Lazy Slice branch needs the exact open Change and current approved Revision.')
			const graph = validateBlockerGraph(slices)
			const blockerGraph = Object.fromEntries(graph.map(({ id, blockedBy }) => [id, blockedBy]))
			if (!isDeepStrictEqual(blockerGraph, revision.blockerGraph))
				throw new Error('Current blocker graph differs from the approved Revision.')
			if (slice.closedAt !== null || !slice.readyForAgent)
				throw new Error('Lazy Slice branch requires an open ready Slice.')
			if (
				inputOperation.changeId !== change.id ||
				inputOperation.revisionId !== revision.id ||
				inputOperation.kind !== 'sliceImplement' ||
				inputOperation.sliceIds.length !== 1 ||
				inputOperation.sliceIds[0] !== slice.id ||
				inputOperation.sourceRef !== `refs/heads/${branch}` ||
				inputOperation.destinationRef !== `refs/heads/${change.changeBranch}` ||
				inputOperation.expectedSource !== args.base ||
				inputOperation.expectedBase !== args.base ||
				inputOperation.desiredControl !== 'running' ||
				inputOperation.status !== 'pending' ||
				Object.hasOwn(inputOperation.metadata, 'approvalCheckpoint')
			)
				throw new Error(
					'Lazy Slice Operation differs from the exact current Slice, branch, source or Revision.',
				)
			const activeRequests = requests.filter(
				(row) => row.changeId === change.id && (row.state === 'active' || row.state === 'waiting'),
			)
			if (inputRequest) {
				const saved = requests.find((row) => row.id === inputRequest.id) ?? null
				if (
					!isDeepStrictEqual(saved, inputRequest) ||
					saved?.changeId !== change.id ||
					saved.revisionId !== revision.id ||
					!isDeepStrictEqual(saved.scope, snapshot) ||
					activeRequests.length !== 1 ||
					activeRequests[0]!.id !== saved.id
				)
					throw new Error('Exact Ship intent changed before lazy Slice branch preparation.')
			} else if (activeRequests.length) {
				throw new Error('Active Ship intent requires its exact lazy Slice branch binding.')
			}
			const accepted = new Set(
				selectAcceptedSliceIds({
					changeId: change.id,
					revisionId: revision.id,
					operations,
					receipts: history,
					decisions,
				}),
			)
			for (const proof of history.filter(
				(row) =>
					row.kind === 'workflow-slices-accepted' &&
					row.changeId === change.id &&
					row.payload.revisionId === revision.id,
			)) {
				const { readWorkflowSliceAcceptance } = await import('./workflow-acceptance.ts')
				for (const acceptedId of (await readWorkflowSliceAcceptance(store, proof)).operation.sliceIds)
					accepted.add(acceptedId)
			}
			if (!slice.blockedBy.every((id) => accepted.has(id)))
				throw new Error('Lazy Slice branch is blocked by a Slice without current accepted proof.')
			const plans = history.filter(
				(row) =>
					row.changeId === change.id &&
					row.kind === 'workflow-slice-branch-planned' &&
					row.payload.sliceId === slice.id,
			)
			const bindings = history.filter(
				(row) =>
					row.changeId === change.id &&
					row.kind === 'workflow-slice-branch-bound' &&
					row.payload.sliceId === slice.id,
			)
			if (plans.length || bindings.length) {
				if (plans.length !== 1 || bindings.length !== 1 || plans[0]!.id !== bindings[0]!.payload.planId)
					throw new Error('Lazy Slice branch intent is incomplete or competing; preserve without retry.')
				const plan = plans[0]!
				const operation = await store.read(operationSchema, plan.operationId!)
				const branchEffects = history.filter(
					(row) => row.kind === 'local-effect-admitted' && row.payload.planId === plan.id,
				)
				const boundReceipt = bindings[0]!
				const effects = branchEffects.map((admission) => ({
					admission,
					completed: history.filter(
						(row) => row.kind === 'local-effect-completed' && row.payload.admissionId === admission.id,
					),
					uncertain: history.filter(
						(row) => row.kind === 'local-effect-uncertain' && row.payload.admissionId === admission.id,
					),
				}))
				const admittedOperation = history.filter(
					(row) => row.kind === 'operation-admitted' && row.operationId === plan.operationId,
				)
				if (
					plan.operationId !== inputOperation.id ||
					plan.sourceId !== args.base ||
					plan.baseId !== args.base ||
					plan.payload.branch !== branch ||
					plan.payload.revisionId !== revision.id ||
					!isDeepStrictEqual(plan.payload.operation, inputOperation) ||
					!isDeepStrictEqual(plan.payload.shippingRequest, inputRequest) ||
					!operation ||
					!isDeepStrictEqual(operation, inputOperation) ||
					admittedOperation.length !== 1 ||
					admittedOperation[0]!.payload.lazyBranchPlanId !== plan.id ||
					boundReceipt.operationId !== inputOperation.id ||
					boundReceipt.payload.branch !== branch ||
					!isDeepStrictEqual(boundReceipt.payload.operation, inputOperation) ||
					effects.length !== 1 ||
					effects[0]!.completed.length !== 1 ||
					effects[0]!.uncertain.length !== 0 ||
					!isDeepStrictEqual(effects[0]!.admission.payload.effect, {
						kind: 'branch-create',
						branch,
						expected: args.base,
						path: null,
					})
				)
					throw new Error('Lazy Slice replay lacks the exact completed operation and effect authority.')
				return { replay: { plan, operation, binding: boundReceipt }, change, slice, revision }
			}
			if (
				inputSlice.sliceBranch !== null ||
				slice.sliceBranch !== null ||
				operations.some((row) => row.changeId === change.id && row.sliceIds.includes(slice.id))
			)
				throw new Error('Lazy Slice already has a branch or Operation owner; no adoption.')
			return { replay: null, change, slice, revision }
		})
		const [localRef, remoteRef] = await Promise.all([git.localBranchExists(branch), git.readRemoteBranch(branch)])
		if (entry.replay) {
			if (
				!(await store.readReceiptPublicationHistory()).some((row) => row.id === entry.replay!.plan.id) ||
				localRef !== true ||
				(await git.readRemoteBranch(entry.change.changeBranch!)) !== args.base ||
				remoteRef !== args.base ||
				(await git.resolveRef(`refs/heads/${branch}`)) !== args.base
			)
				throw new Error('Completed Lazy Slice branch ref differs from its exact owner evidence; preserve.')
			const currentSlice = await store.read(sliceSchema, entry.slice.id)
			if (!currentSlice || currentSlice.sliceBranch !== branch)
				throw new Error('Completed Lazy Slice branch projection differs; no adoption.')
			await store.bindLazySliceBranch({
				expected: inputSlice,
				branch,
				planId: entry.replay.plan.id,
				operation: inputOperation,
				receipt: entry.replay.binding,
			})
			return { branch, slice: currentSlice, operation: entry.replay.operation, replayed: true }
		}
		if (localRef || remoteRef !== null)
			throw new Error('Lazy Slice branch already exists without its exact completed owner; no adoption.')
		if ((await git.readRemoteBranch(entry.change.changeBranch!)) !== args.base)
			throw new Error('Accepted Change base changed before lazy branch publication.')
		const plan = await store.withSession(async () => {
			await store.assertLazySliceBranchReady({
				change: inputChange,
				slice: inputSlice,
				revision: inputRevision,
				operation: inputOperation,
				shippingRequest: inputRequest,
			})
			return store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: entry.change.id,
				operationId: inputOperation.id,
				kind: 'workflow-slice-branch-planned',
				sourceId: args.base,
				baseId: args.base,
				payload: {
					change: inputChange,
					slice: { ...entry.slice, sliceBranch: null },
					revision: inputRevision,
					sliceId: entry.slice.id,
					revisionId: entry.revision.id,
					branch,
					operation: inputOperation,
					shippingRequest: inputRequest,
				},
				createdAt: new Date().toISOString(),
			})
		})
		const plannedReadback = await store.read(receiptSchema, plan.id)
		if (!plannedReadback || !isDeepStrictEqual(plannedReadback, plan))
			throw new Error('Lazy Slice branch plan readback differs; preserve without effects.')
		await store.admitOperation(inputOperation, {
			id: randomUUID(),
			changeId: inputOperation.changeId,
			operationId: inputOperation.id,
			kind: 'operation-admitted',
			sourceId: inputOperation.expectedSource,
			baseId: inputOperation.expectedBase,
			payload: { kind: inputOperation.kind, sliceIds: inputOperation.sliceIds, lazyBranchPlanId: plan.id },
			createdAt: inputOperation.updatedAt,
		})
		const effect = readLocalEffect({ kind: 'branch-create', branch, expected: args.base, path: null })
		await runLocalEffect({
			store,
			operation: inputOperation,
			plan,
			effect,
			run: async () => {
				if ((await git.readRemoteBranch(entry.change.changeBranch!)) !== args.base)
					throw new Error('Accepted Change base changed before lazy branch effect; preserve intent.')
				await git.createBranchRef(branch, args.base)
				if ((await git.resolveRef(`refs/heads/${branch}`)) !== args.base)
					throw new Error('Local lazy Slice branch readback differs; preserve the exact effect.')
				await git.publishNewBranch(branch, args.base)
				if ((await git.readRemoteBranch(branch)) !== args.base)
					throw new Error('Remote lazy Slice branch readback differs; preserve the exact effect.')
			},
		})
		const bound = await store.bindLazySliceBranch({
			expected: entry.slice,
			branch,
			planId: plan.id,
			operation: inputOperation,
			receipt: {
				id: randomUUID(),
				changeId: entry.change.id,
				operationId: inputOperation.id,
				kind: 'workflow-slice-branch-bound',
				sourceId: args.base,
				baseId: args.base,
				payload: { planId: plan.id, sliceId: entry.slice.id, branch, operation: inputOperation },
				createdAt: new Date().toISOString(),
			},
		})
		const operation = await store.read(operationSchema, inputOperation.id)
		if (!operation || !isDeepStrictEqual(operation, inputOperation))
			throw new Error('Lazy Slice bound Operation readback differs; preserve exact ref and receipts.')
		return { branch, slice: bound, operation, replayed: false }
	})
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
		const [plan, row, history] = await Promise.all([
			args.store.read(receiptSchema, args.plan.id),
			args.store.read(operationSchema, args.operation.id),
			args.store.readReceiptKinds(['local-effect-admitted']),
		])
		if (
			!plan ||
			!isDeepStrictEqual(plan, args.plan) ||
			plan.changeId !== args.operation.changeId ||
			plan.operationId !== args.operation.id
		)
			throw new Error('Local effect needs its exact durable owner intent.')
		const plannedOperation = plan.kind === 'operation-branch-planned' ? plan.payload.operation : null
		if (row && !isDeepStrictEqual(row, args.operation))
			throw new Error('Local effect Operation differs from its admitted durable owner.')
		if (!row && (!plannedOperation || !isDeepStrictEqual(plannedOperation, args.operation)))
			throw new Error('Unadmitted local branch needs its exact planned Operation.')
		if (args.operation.desiredControl !== 'running')
			throw new Error('Local effect Operation changed/stopped before admission.')
		if (plan.kind === 'workflow-slice-branch-planned') {
			if (
				!row ||
				!isDeepStrictEqual(plan.payload.operation, row) ||
				plan.sourceId !== row.expectedSource ||
				plan.baseId !== row.expectedBase ||
				!isDeepStrictEqual(readLocalEffect(args.effect), {
					kind: 'branch-create',
					branch: plan.payload.branch,
					expected: row.expectedSource,
					path: null,
				})
			)
				throw new Error('Lazy Slice effect lacks its exact admitted Operation and planned effect.')
			await args.store.assertLazySliceBranchReady({
				change: validateStoredRecord(changeSchema, plan.payload.change),
				slice: validateStoredRecord(sliceSchema, plan.payload.slice),
				revision: validateStoredRecord(revisionSchema, plan.payload.revision),
				operation: row,
				shippingRequest:
					plan.payload.shippingRequest === null
						? null
						: validateStoredRecord(shippingRequestSchema, plan.payload.shippingRequest),
			})
			const admissions = (await args.store.readReceiptPublicationHistory()).filter(
				(receipt) => receipt.kind === 'operation-admitted' && receipt.operationId === row.id,
			)
			if (
				admissions.length !== 1 ||
				admissions[0]!.changeId !== row.changeId ||
				admissions[0]!.sourceId !== row.expectedSource ||
				admissions[0]!.baseId !== row.expectedBase ||
				admissions[0]!.payload.lazyBranchPlanId !== plan.id
			)
				throw new Error('Lazy Slice effect lacks its exact Operation admission receipt.')
		}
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
		const completed = history.filter(
			(r) => r.kind === 'local-effect-completed' && r.payload.admissionId === admission.id,
		)
		const uncertain = history.filter(
			(r) => r.kind === 'local-effect-uncertain' && r.payload.admissionId === admission.id,
		)
		if (
			completed.length !== 1 ||
			uncertain.length !== 0 ||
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
		const completion = history.find(
			(r) => r.kind === 'local-effect-completed' && r.payload.admissionId === admission.id,
		)!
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
				throw new Error(
					'Local worktree has execution history without a Resource; preserve without invented cessation.',
				)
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
	const effect = readLocalEffect({
		kind: 'branch-advance',
		branch: args.slice.sliceBranch,
		expected: args.commit,
		path: null,
	})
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
			(await args.store.list(operationSchema)).some(
				(op) => op.changeId === current.id && op.sliceIds.includes(args.slice.id),
			)
		)
			throw new Error(
				'Materialized Slice branch admission changed or has an owner; preserve without advancement.',
			)
		if (
			history.some(
				(r) =>
					r.changeId === current.id &&
					r.kind === 'workflow-slice-base-advance-planned' &&
					r.payload.sliceId === slice!.id,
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
