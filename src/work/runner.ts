import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import {
	changeSchema,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	pullRequestSchema,
	type OperationRecord,
	type ShippingRequestRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { slug } from '../utils/slug.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { readChangeLifecycle, type ChangeLifecycleView } from './lifecycle.ts'
import { advanceMaterializedSliceBranch, assertLocalEffectsSettled, prepareLazySliceBranch } from './local-effects.ts'
import { holdUnacknowledgedClaims, withInvocationClaim } from './ownership.ts'
import { readShippingRequest, requestShipping, transitionShippingWait } from './shipping.ts'

export type WorkflowAction = {
	kind: 'implement' | 'resume' | 'assess-change' | 'ship' | 'feedback-repair' | 'feedback'
	changeId: string
	sliceIds: string[]
	operationId?: string
}
export type WorkflowStepResult = { progress: boolean; reasons: string[] }
export type WorkflowRuntime = {
	store: WorkflowStore
	step(
		action: WorkflowAction,
		context: { shippingRequest: ShippingRequestRecord | null; stopped(): boolean },
	): Promise<WorkflowStepResult>
	sleep(ms: number, signal: AbortSignal): Promise<void>
	stdout(text: string): void
}
export type WorkflowInvocation = {
	mode: 'work' | 'ship'
	changeId?: string
	requestId?: string
	loop?: boolean
	signal?: AbortSignal
}

export async function runWorkflow(runtime: WorkflowRuntime, invocation: WorkflowInvocation): Promise<void> {
	const controller = new AbortController(),
		stop = () => controller.abort()
	process.on('SIGINT', stop)
	invocation.signal?.addEventListener('abort', stop, { once: true })
	if (invocation.signal?.aborted) stop()
	try {
		if (controller.signal.aborted) return
		const shipping =
			invocation.mode === 'ship'
				? await requestShipping({
						store: runtime.store,
						changeId: invocation.changeId!,
						requestId: invocation.requestId,
					})
				: null
		await withInvocationClaim(runtime.store, async (owner) => {
			await holdUnacknowledgedClaims(runtime.store, owner.invocationId)
			while (!controller.signal.aborted) {
				const config = await assertOwningExecutionConfig(runtime.store)
				const aborting = new Set(
					(await runtime.store.readReceiptKinds(['change-abort-requested']))
						.filter((r) => r.kind === 'change-abort-requested')
						.map((r) => r.changeId),
				)
				const changes = (await runtime.store.list(changeSchema)).filter(
					(change) => invocation.changeId === undefined || change.id === invocation.changeId,
				)
				if (invocation.changeId && !changes.length) throw new Error(`Change '${invocation.changeId}' not found`)
				const views: ChangeLifecycleView[] = []
				for (const change of changes.filter((c) => !aborting.has(c.id)))
					views.push(await readChangeLifecycle(runtime.store, change.id))
				let currentShip = shipping
					? await readShippingRequest({
							store: runtime.store,
							changeId: shipping.changeId,
							requestId: shipping.id,
						})
					: null
				if (
					shipping &&
					(!currentShip ||
						currentShip.state === 'cancelled' ||
						currentShip.state === 'cancelling' ||
						currentShip.state === 'complete' ||
						currentShip.state === 'suspended')
				) {
					runtime.stdout(
						`Shipping ${shipping.id}: ${currentShip?.state ?? 'missing'}; no further dispatch.\n`,
					)
					return
				}
				let feedbackProgress = false
				for (const pr of (await runtime.store.list(pullRequestSchema)).filter(
					(p) =>
						p.state === 'open' &&
						views.some((v) => v.changeId === p.changeId && v.state !== 'done' && v.state !== 'aborted'),
				)) {
					const change = await runtime.store.read(changeSchema, pr.changeId)
					if (!change || change.closedAt !== null) continue
					if (
						(await runtime.store.readReceiptKinds(['change-abort-requested'])).some(
							(r) => r.kind === 'change-abort-requested' && r.changeId === pr.changeId,
						)
					)
						continue
					const result = await runtime.step(
						{
							kind: 'feedback',
							changeId: pr.changeId,
							sliceIds: pr.sliceId ? [pr.sliceId] : [],
							operationId: pr.id,
						},
						{ shippingRequest: currentShip, stopped: () => controller.signal.aborted },
					)
					feedbackProgress ||= result.progress
					if (controller.signal.aborted) return
				}
				if (feedbackProgress) continue
				const actions: WorkflowAction[] = []
				const feedbackHistory = await runtime.store.readReceiptKinds([
					'workflow-feedback-correction-requested',
					'workflow-feedback-repair-complete',
				])
				const feedbackRepairs = feedbackHistory.filter(
					(r) => r.kind === 'workflow-feedback-correction-requested',
				)
				const shipmentSelected =
					currentShip &&
					(
						await runtime.store.readReceiptKinds([
							'workflow-shipment-selected',
							'workflow-change-draft-selected',
						])
					).some(
						(r) =>
							(r.kind === 'workflow-shipment-selected' || r.kind === 'workflow-change-draft-selected') &&
							r.payload.shippingRequestId === currentShip!.id,
					)
				for (const view of views) {
					if (view.state === 'done' || view.state === 'aborted') continue
					const pendingFeedback = feedbackRepairs.filter(
						(r) =>
							r.changeId === view.changeId &&
							!feedbackHistory.some(
								(p) => p.kind === 'workflow-feedback-repair-complete' && p.payload.requestId === r.id,
							),
					)
					for (const repair of pendingFeedback)
						actions.push({
							kind: 'feedback-repair',
							changeId: view.changeId,
							sliceIds: view.operations.find((op) => op.id === repair.operationId)?.sliceIds ?? [],
							operationId: repair.operationId!,
						})
					if (pendingFeedback.length) continue
					for (const sliceId of view.actionableSliceIds)
						actions.push({ kind: 'implement', changeId: view.changeId, sliceIds: [sliceId] })
					for (const operation of view.operations.filter(
						(op) =>
							op.kind !== 'sliceMerge' &&
							op.kind !== 'changeMerge' &&
							op.kind !== 'postMerge' &&
							!op.metadata.workflowObserver &&
							(!op.metadata.workflowAssessment ||
								view.state === 'ready-to-assess' ||
								view.state === 'ready-to-ship'),
					)) {
						if (
							operation.desiredControl !== 'running' ||
							operation.status === 'accepted' ||
							operation.status === 'abandoned'
						)
							continue
						const blocking = view.holds.some(
							(hold) =>
								hold.reason !== 'operation-status' &&
								hold.reason !== 'active-resource' &&
								hold.reason !== 'unresolved-finding' &&
								hold.reason !== 'integrated-repair' &&
								(hold.sliceIds.length === 0 ||
									operation.sliceIds.some((id) => hold.sliceIds.includes(id))),
						)
						if (!blocking)
							actions.push({
								kind: 'resume',
								changeId: view.changeId,
								sliceIds: operation.sliceIds,
								operationId: operation.id,
							})
					}
					if (
						view.state === 'ready-to-assess' &&
						!shipmentSelected &&
						!actions.some((a) => a.changeId === view.changeId)
					)
						actions.push({ kind: 'assess-change', changeId: view.changeId, sliceIds: [] })
					if (
						(view.state === 'ready-to-ship' || shipmentSelected) &&
						currentShip &&
						!actions.some((a) => a.changeId === view.changeId)
					)
						actions.push({ kind: 'ship', changeId: view.changeId, sliceIds: [] })
				}
				const maxConcurrent = config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER
				const batch: WorkflowAction[] = []
				for (const action of actions) {
					if (
						batch.length >= maxConcurrent ||
						batch.some(
							(a) =>
								a.changeId === action.changeId &&
								(a.sliceIds.length === 0 ||
									action.sliceIds.length === 0 ||
									a.sliceIds.some((id) => action.sliceIds.includes(id))),
						)
					)
						continue
					batch.push(action)
				}
				const settled = await Promise.allSettled(
					batch.map(async (action) => {
						if (controller.signal.aborted) return { progress: false, reasons: ['interrupted'] }
						await assertOwningExecutionConfig(runtime.store)
						if (shipping) {
							currentShip = await readShippingRequest({
								store: runtime.store,
								changeId: shipping.changeId,
								requestId: shipping.id,
							})
							if (
								!currentShip ||
								currentShip.state === 'suspended' ||
								currentShip.state === 'cancelled' ||
								currentShip.state === 'cancelling' ||
								currentShip.state === 'complete'
							)
								return { progress: false, reasons: ['shipping intent held'] }
						}
						if (
							(await runtime.store.readReceiptKinds(['change-abort-requested'])).some(
								(r) => r.kind === 'change-abort-requested' && r.changeId === action.changeId,
							)
						)
							return {
								progress: false,
								reasons: ['Change Abort requested; selected phase not dispatched.'],
							}
						try {
							return await runtime.step(action, {
								shippingRequest: currentShip,
								stopped: () => controller.signal.aborted,
							})
						} catch (error) {
							controller.abort()
							throw error
						}
					}),
				)
				const failures = settled.filter((r): r is PromiseRejectedResult => r.status === 'rejected')
				if (failures.length)
					throw new AggregateError(
						failures.map((r) => r.reason),
						'Workflow phase failed; every dispatched phase drained before owner release.',
					)
				const results = settled.map((r) => (r as PromiseFulfilledResult<WorkflowStepResult>).value)
				if (controller.signal.aborted) return
				if (results.some((r) => r.progress)) continue
				const reasons = [
					...new Set([
						...views.flatMap((view) => view.holds.map((h) => h.detail)),
						...results.flatMap((r) => r.reasons),
					]),
				]
				if (!reasons.length)
					reasons.push(
						invocation.mode === 'work'
							? 'No authorized work remains; ready Changes require explicit Ship.'
							: 'Shipping is waiting for current verification or human action.',
					)
				runtime.stdout(`${reasons.join('\n')}\n`)
				if (currentShip)
					await transitionShippingWait({
						store: runtime.store,
						changeId: currentShip.changeId,
						requestId: currentShip.id,
						reasons,
					})
				if (!invocation.loop || views.every((v) => v.state === 'done' || v.state === 'aborted')) return
				await runtime.sleep(config.config.work.loopPollSeconds * 1000, controller.signal)
			}
		})
	} finally {
		process.removeListener('SIGINT', stop)
		invocation.signal?.removeEventListener('abort', stop)
	}
}

export async function reserveSliceImplementation(args: {
	store: WorkflowStore
	changeId: string
	sliceId: string
	shippingRequest?: ShippingRequestRecord | null
}): Promise<OperationRecord> {
	const current = await readChangeLifecycle(args.store, args.changeId)
	if (!current.actionableSliceIds.includes(args.sliceId) || !current.revisionId)
		throw new Error('Slice is not actionable in the current approved scope.')
	const view = (await args.store.readChangeView(args.changeId))!,
		slice = view.slices.find((s) => s.id === args.sliceId)!
	if (!view.change.changeBranch || !view.activeRevision)
		throw new Error('Initial Change materialization or approved Revision is incomplete.')
	const branchHistory = await args.store.readHistory(receiptSchema)
	assertLocalEffectsSettled(branchHistory, args.changeId)
	const git = createRepoGit(args.store.identity.projectRoot)
	const base = await git.readRemoteBranch(view.change.changeBranch)
	if (!base) throw new Error('Current accepted Change branch is missing remotely; no merge proof or fallback.')
	if (slice.sliceBranch === null) {
		const branch = `change-${view.change.id}/slice-${slice.id}-${slug(slice.title)}`
		const operation: OperationRecord = {
			id: randomUUID(),
			changeId: args.changeId,
			revisionId: current.revisionId!,
			kind: 'sliceImplement',
			sliceIds: [slice.id],
			expectedVersion: '1',
			sourceRef: `refs/heads/${branch}`,
			destinationRef: `refs/heads/${view.change.changeBranch}`,
			expectedSource: base,
			expectedBase: base,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {
				workflow: true,
				...(args.shippingRequest ? { shippingRequestId: args.shippingRequest.id } : {}),
			},
			updatedAt: new Date().toISOString(),
		}
		return (
			await prepareLazySliceBranch({
				store: args.store,
				change: view.change,
				slice,
				revision: view.activeRevision,
				base,
				operation,
				shippingRequest: args.shippingRequest ?? null,
			})
		).operation
	}
	const local = await git.readCommit(`refs/heads/${slice.sliceBranch}`)
	if (local.sha !== base) {
		const remote = await git.readRemoteBranch(slice.sliceBranch)
		if (
			local.sha !== view.change.materialization.base ||
			remote !== local.sha ||
			(await git.worktreeList()).some((w) => w.branch === slice.sliceBranch) ||
			view.operations.some((op) => op.sliceIds.includes(slice.id))
		)
			throw new Error(
				'Slice branch differs from current accepted Change base; preserve and reconcile its owned preparation.',
			)
		await git.fetchCommit(base)
		await args.store.assertChangeDispatchable(args.changeId)
		await advanceMaterializedSliceBranch({
			store: args.store,
			change: view.change,
			slice,
			previous: local.sha,
			commit: base,
			previousRemote: remote!,
			run: async () => {
				await git.updateBranchExact(slice.sliceBranch!, base, local.sha)
				if ((await git.resolveRef(`refs/heads/${slice.sliceBranch}`)) !== base)
					throw new Error('Slice advancement readback unknown; retain exact effect.')
			},
		})
		await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: args.changeId,
			operationId: null,
			kind: 'workflow-slice-base-prepared',
			sourceId: local.sha,
			baseId: base,
			payload: { sliceId: slice.id, branch: slice.sliceBranch, previousRemote: remote },
			createdAt: new Date().toISOString(),
		})
	}
	return args.store.withSession(async () => {
		await args.store.assertChangeDispatchable(args.changeId)
		if (!isDeepStrictEqual(await args.store.read(changeSchema, args.changeId), view.change))
			throw new Error('Change changed before implementation reservation.')
		if (
			(await args.store.list(operationSchema)).some(
				(op) =>
					op.changeId === args.changeId &&
					op.sliceIds.includes(args.sliceId) &&
					op.status !== 'accepted' &&
					op.status !== 'abandoned',
			)
		)
			throw new Error('Slice already has an unfinished durable Operation; resume it.')
		if (args.shippingRequest) {
			const shipping = await args.store.read(shippingRequestSchema, args.shippingRequest.id)
			if (
				!isDeepStrictEqual(shipping, args.shippingRequest) ||
				shipping?.revisionId !== current.revisionId ||
				(shipping.state !== 'active' && shipping.state !== 'waiting')
			)
				throw new Error('Shipping intent changed before Slice reservation.')
		}
		const operation: OperationRecord = {
			id: randomUUID(),
			changeId: args.changeId,
			revisionId: current.revisionId!,
			kind: 'sliceImplement',
			sliceIds: [slice.id],
			expectedVersion: '1',
			sourceRef: `refs/heads/${slice.sliceBranch}`,
			destinationRef: `refs/heads/${view.change.changeBranch}`,
			expectedSource: base,
			expectedBase: base,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {
				workflow: true,
				...(args.shippingRequest ? { shippingRequestId: args.shippingRequest.id } : {}),
			},
			updatedAt: new Date().toISOString(),
		}
		await args.store.admitOperation(operation, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'operation-admitted',
			sourceId: base,
			baseId: base,
			payload: { kind: operation.kind, sliceIds: operation.sliceIds },
			createdAt: operation.updatedAt,
		})
		return operation
	})
}

if (import.meta.vitest) {
	const { test, expect } = import.meta.vitest
	test('an expired invocation signal refuses dispatch and leaves native store unchanged', async () => {
		const { setupWorkflowStore } = await import('../test-utils/workflow-store-fixture.ts')
		const { createWorkflowRuntime } = await import('./runtime.ts')
		const fixture = await setupWorkflowStore()
		try {
			const controller = new AbortController()
			controller.abort()
			const before = await fixture.store.readProjectView()
			await runWorkflow(
				createWorkflowRuntime(fixture.store, () => {}),
				{ mode: 'work', signal: controller.signal },
			)
			expect(await fixture.store.readProjectView()).toEqual(before)
			expect(await fixture.store.list(operationSchema)).toEqual([])
			expect(await fixture.store.readHistory(receiptSchema)).toEqual([])
		} finally {
			await fixture.cleanup()
		}
	})
}
