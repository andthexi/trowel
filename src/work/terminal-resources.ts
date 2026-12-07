import { randomUUID } from 'node:crypto'
import { realpath } from 'node:fs/promises'
import path from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import {
	changeSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	shippingRequestSchema,
	sliceSchema,
	validateStoredRecord,
	type ChangeRecord,
	type ReceiptRecord,
	type ResourceRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { slug } from '../utils/slug.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { readStoppedGateResource } from './gates.ts'
import { readChangeTerminalEvidence } from './lifecycle.ts'
import { assertPreparedWorkspaceStopped, readLocalEffect, reconcileLocalEffectInventory } from './local-effects.ts'
import { holdUnacknowledgedClaims, readWriterClaim, withInvocationClaim } from './ownership.ts'
import { createRevisionSnapshot } from './revisions.ts'

export type TerminalResourceRuntime = {
	store: WorkflowStore
	mode: 'ship' | 'abort'
	interactive: boolean
	confirm(message: string): Promise<boolean>
	stdout(text: string): void
}

/** Terminal housekeeping is exact inventory, never a directory scan/delete.
 * Keep producer/transport history workspaces until evidence archival supports
 * removing them without destroying retained provenance. Other clean registered
 * owned resources are Git-only removals; dirty/uncertain resources are held. */
export async function cleanupWorkflowResources(runtime: TerminalResourceRuntime, changeId: string) {
	return withGitReadController(() => cleanupWorkflowResourcesWithinReader(runtime, changeId))
}

async function cleanupWorkflowResourcesWithinReader(runtime: TerminalResourceRuntime, changeId: string) {
	return withInvocationClaim(runtime.store, async (owner) => {
		const change = await runtime.store.read(changeSchema, changeId)
		const terminal = change
			? readChangeTerminalEvidence(change, await runtime.store.readHistory(receiptSchema))
			: null
		if (
			!change ||
			!terminal ||
			terminal.kind !== (runtime.mode === 'ship' ? 'change-accepted' : 'change-abandoned')
		)
			throw new Error('Cleanup needs exact mode-matching terminal Change evidence.')
		await holdUnacknowledgedClaims(runtime.store, owner.invocationId)
		const config = await assertOwningExecutionConfig(runtime.store),
			git = createRepoGit(runtime.store.identity.projectRoot)
		await reconcileLocalEffectInventory(runtime.store, changeId)
		const resources = (await runtime.store.list(resourceSchema)).filter((r) => r.changeId === changeId)
		const policy = config.config[runtime.mode].deleteBranch
		const histories = await runtime.store.readHistory(receiptSchema)
		const effectBranches = histories
			.filter((r) => r.changeId === changeId && r.kind === 'local-effect-completed')
			.map((r) => readLocalEffect(r.payload.effect).branch)
		const view = await runtime.store.readChangeView(changeId)
		const lazySliceBranches = await readExactLazySliceBranchOwnership(
			runtime.store,
			change,
			await runtime.store.readReceiptPublicationHistory(),
		)
		const lazyOperationRefs = (await runtime.store.list(operationSchema))
			.filter((row) => row.changeId === change.id && row.kind === 'sliceImplement')
			.map((row) => row.sourceRef)
		const storedBranches = [change.changeBranch, ...(view?.slices.map((s) => s.sliceBranch) ?? [])].filter(
			(b): b is string => b !== null,
		)
		const branches = [
			...new Set(
				[...storedBranches, ...resources.map((r) => r.branch), ...effectBranches].filter(
					(b): b is string => b !== null && b !== change.targetBranch,
				),
			),
		]
		if (policy !== 'never' && branches.includes(await git.currentBranch()))
			throw new Error('Cleanup may delete current owned branch; switch branches first.')
		const retainedIds = new Set(
			histories.filter((r) => r.kind === 'candidate-admitted').map((r) => r.payload.resourceId),
		)
		const retained = new Set(resources.filter((r) => retainedIds.has(r.id)).map((r) => r.path))
		const removable: ResourceRecord[] = []
		for (const resource of resources) {
			if (
				retained.has(resource.path) ||
				resource.kind === 'verification-gate' ||
				resource.metadata.cleanupRemoved === true
			) {
				if (retained.has(resource.path))
					runtime.stdout(
						`Preserved resource ${resource.id}: retained physical producer/transport provenance.\n`,
					)
				continue
			}
			try {
				await assertTerminalResourceStopped(runtime.store, resource)
				await git.assertWorkspaceOwnership(resource.path)
				if ((await realpath(resource.path)) !== path.resolve(resource.path))
					throw new Error('physical workspace path changed')
				const owned = (await git.worktreeList()).filter(
					(w) => w.path === resource.path && w.branch === resource.branch,
				)
				if (owned.length !== 1 || !(await git.isWorkingTreeCleanIn(resource.path)))
					throw new Error('workspace missing, dirty or unowned')
				removable.push(resource)
			} catch (error) {
				runtime.stdout(
					`Preserved resource ${resource.id}: ${error instanceof Error ? error.message : String(error)}.\n`,
				)
			}
		}
		for (const resource of removable) {
			const plan = {
				id: randomUUID(),
				changeId,
				operationId: resource.operationId,
				kind: 'terminal-resource-remove-planned',
				sourceId: null,
				baseId: null,
				payload: { resourceId: resource.id, path: resource.path, branch: resource.branch },
				createdAt: new Date().toISOString(),
			}
			await runtime.store.insertImmutable(receiptSchema, plan)
			try {
				await git.assertWorkspaceOwnership(resource.path)
				if (!(await git.isWorkingTreeCleanIn(resource.path))) throw new Error('workspace became dirty')
				await git.worktreeRemove(resource.path)
				if ((await git.worktreeList()).some((w) => w.path === resource.path))
					throw new Error('Git removal readback still registered')
				await runtime.store.appendReceiptAndTransition(
					resourceSchema,
					resource.id,
					resource,
					{
						...plan,
						id: randomUUID(),
						kind: 'terminal-resource-removed',
						payload: { ...plan.payload, requestId: plan.id },
					},
					(r) => ({
						...r,
						metadata: { ...r.metadata, cleanupRemoved: true },
						updatedAt: new Date().toISOString(),
					}),
				)
			} catch (error) {
				runtime.stdout(
					`Preserved failed removal ${resource.id}: ${error instanceof Error ? error.message : String(error)}; no filesystem fallback.\n`,
				)
			}
		}
		if (
			policy === 'never' ||
			(policy === 'prompt' &&
				(!runtime.interactive ||
					!(await runtime.confirm(`Delete eligible local owned branches for Change ${changeId}?`))))
		)
			return
		for (const branch of branches) {
			if (
				(storedBranches.includes(branch) ||
					lazyOperationRefs.includes(`refs/heads/${branch}`) ||
					histories.some(
						(row) =>
							row.changeId === change.id &&
							(row.kind === 'workflow-slice-branch-planned' ||
								row.kind === 'workflow-slice-branch-bound') &&
							row.payload.branch === branch,
					)) &&
				!lazySliceBranches.has(branch) &&
				!histories.some(
					(r) =>
						r.changeId === changeId &&
						r.kind === 'creation-branch-confirmed' &&
						r.payload.branch === branch,
				)
			) {
				runtime.stdout(`Preserved branch ${branch}: exact materialization ownership is missing.\n`)
				continue
			}
			if ((await git.worktreeList()).some((w) => w.branch === branch)) continue
			const local = (await git.readRefInventory()).find((r) => r.ref === `refs/heads/${branch}`)
			if (!local) continue
			const remote = await git.readRemoteBranch(branch)
			if (remote !== local.sha) {
				runtime.stdout(`Preserved branch ${branch}: remote agreement is missing.\n`)
				continue
			}
			const plan = {
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'terminal-branch-remove-planned',
				sourceId: local.sha,
				baseId: null,
				payload: { branch, expected: local.sha },
				createdAt: new Date().toISOString(),
			}
			await runtime.store.insertImmutable(receiptSchema, plan)
			if ((await git.readCommit(`refs/heads/${branch}`)).sha !== local.sha)
				throw new Error('Local branch changed before deletion; preserve.')
			await git.deleteBranch(branch)
			if ((await git.readRefInventory()).some((r) => r.ref === `refs/heads/${branch}`))
				throw new Error('Branch deletion readback unknown; no repeated effect.')
			await runtime.store.insertImmutable(receiptSchema, {
				...plan,
				id: randomUUID(),
				kind: 'terminal-branch-removed',
				payload: { ...plan.payload, requestId: plan.id },
			})
		}
	})
}

async function readExactLazySliceBranchOwnership(
	store: WorkflowStore,
	change: ChangeRecord,
	history: ReceiptRecord[],
): Promise<Set<string>> {
	const [operations, slices, revisions] = await Promise.all([
		store.list(operationSchema),
		store.list(sliceSchema),
		store.list(revisionSchema),
	])
	const rows = history.filter((row) => row.changeId === change.id && row.kind === 'workflow-slice-branch-bound')
	const owned = new Set<string>()
	for (const binding of rows) {
		const plans = history.filter(
			(row) => row.id === binding.payload.planId && row.kind === 'workflow-slice-branch-planned',
		)
		const plan = plans.length === 1 ? plans[0]! : null
		const operation = binding.operationId ? operations.find((row) => row.id === binding.operationId) : null
		const slice = slices.find((row) => row.id === binding.payload.sliceId && row.changeId === change.id)
		if (!plan || !operation || !slice || plan.operationId !== operation.id) continue
		const planPayload = plan.payload
		let planned, snapshot
		try {
			planned = {
				operation: validateStoredRecord(operationSchema, planPayload.operation),
				slice: validateStoredRecord(sliceSchema, planPayload.slice),
				change: validateStoredRecord(changeSchema, planPayload.change),
				revision: validateStoredRecord(revisionSchema, planPayload.revision),
				request:
					planPayload.shippingRequest === null
						? null
						: validateStoredRecord(shippingRequestSchema, planPayload.shippingRequest),
			}
			const snapshotSlice = planned.slice
			snapshot = createRevisionSnapshot(
				planned.change,
				slices.map((row) => (row.id === slice.id ? snapshotSlice : row)),
				planned.revision,
			)
		} catch {
			continue
		}
		const planOperation = planned.operation,
			planSlice = planned.slice,
			planChange = planned.change,
			planRevision = planned.revision,
			branch = `change-${planChange.id}/slice-${planSlice.id}-${slug(planSlice.title)}`
		const revision = revisions.find((row) => row.id === operation.revisionId && row.changeId === change.id)
		if (!revision || !isDeepStrictEqual(planRevision, revision)) continue
		const operationReceipts = history.filter(
			(row) => row.kind === 'operation-admitted' && row.operationId === operation.id,
		)
		const effects = history.filter((row) => row.kind === 'local-effect-admitted' && row.payload.planId === plan.id)
		if (operationReceipts.length !== 1 || effects.length !== 1) continue
		const admission = effects[0]!
		const completions = history.filter(
			(row) => row.kind === 'local-effect-completed' && row.payload.admissionId === admission.id,
		)
		const uncertainties = history.filter(
			(row) => row.kind === 'local-effect-uncertain' && row.payload.admissionId === admission.id,
		)
		const operationReceipt = operationReceipts[0]!
		const completion = completions.length === 1 ? completions[0]! : null
		const expectedEffect = {
			kind: 'branch-create',
			branch,
			expected: planOperation.expectedSource,
			path: null,
		}
		const exactOperationIdentity = [
			'id',
			'changeId',
			'revisionId',
			'kind',
			'sliceIds',
			'expectedVersion',
			'sourceRef',
			'destinationRef',
			'expectedSource',
			'expectedBase',
		] as const

		const competingPlans = history.filter(
			(row) =>
				row.kind === 'workflow-slice-branch-planned' &&
				((row.changeId === change.id && row.payload.sliceId === slice.id) ||
					row.payload.branch === branch ||
					row.operationId === operation.id),
		)
		const competingBindings = history.filter(
			(row) =>
				row.kind === 'workflow-slice-branch-bound' &&
				((row.changeId === change.id && row.payload.sliceId === slice.id) ||
					row.payload.branch === branch ||
					row.operationId === operation.id),
		)
		const boundPayload = { planId: plan.id, sliceId: slice.id, branch, operation: planOperation }
		if (
			competingPlans.length !== 1 ||
			competingBindings.length !== 1 ||
			plan.changeId !== change.id ||
			planChange.id !== change.id ||
			planChange.createdAt !== change.createdAt ||
			planChange.targetBranch !== change.targetBranch ||
			planChange.changeBranch !== change.changeBranch ||
			planChange.closedAt !== null ||
			planChange.materialization.state !== 'complete' ||
			planChange.activeRevisionId !== planRevision.id ||
			planRevision.changeId !== change.id ||
			planSlice.id !== slice.id ||
			planSlice.changeId !== change.id ||
			planSlice.createdAt !== slice.createdAt ||
			planSlice.sliceBranch !== null ||
			planSlice.closedAt !== null ||
			!planSlice.readyForAgent ||
			!isDeepStrictEqual(snapshot.contract.change, planRevision.contract.change) ||
			!isDeepStrictEqual(
				snapshot.contract.slices[slice.id],
				(planRevision.contract.slices as Record<string, unknown>)[slice.id],
			) ||
			!isDeepStrictEqual(snapshot.blockerGraph[slice.id], planRevision.blockerGraph[slice.id]) ||
			(planned.request !== null &&
				(planned.request.changeId !== change.id ||
					planned.request.revisionId !== revision.id ||
					(planned.request.state !== 'active' && planned.request.state !== 'waiting') ||
					!isDeepStrictEqual(planned.request.scope, {
						contract: revision.contract,
						blockerGraph: revision.blockerGraph,
					}))) ||
			operation.changeId !== change.id ||
			operation.kind !== 'sliceImplement' ||
			operation.sliceIds.length !== 1 ||
			operation.sliceIds[0] !== slice.id ||
			operation.sourceRef !== `refs/heads/${branch}` ||
			operation.destinationRef !== `refs/heads/${change.changeBranch}` ||
			!operation.expectedSource ||
			operation.expectedSource !== operation.expectedBase ||
			slice.sliceBranch !== branch ||
			planPayload.branch !== branch ||
			planPayload.sliceId !== slice.id ||
			planPayload.revisionId !== revision.id ||
			plan.sourceId !== operation.expectedSource ||
			plan.baseId !== operation.expectedBase ||
			!exactOperationIdentity.every((key) => isDeepStrictEqual(planOperation[key], operation[key])) ||
			planOperation.desiredControl !== 'running' ||
			planOperation.status !== 'pending' ||
			Object.hasOwn(planOperation.metadata, 'approvalCheckpoint') ||
			operationReceipt.changeId !== change.id ||
			!isDeepStrictEqual(operationReceipt.payload, {
				kind: operation.kind,
				sliceIds: operation.sliceIds,
				lazyBranchPlanId: plan.id,
			}) ||
			operationReceipt.sourceId !== operation.expectedSource ||
			operationReceipt.baseId !== operation.expectedBase ||
			admission.changeId !== change.id ||
			admission.operationId !== operation.id ||
			admission.sourceId !== operation.expectedSource ||
			admission.baseId !== operation.expectedBase ||
			!isDeepStrictEqual(admission.payload.operation, planOperation) ||
			!isDeepStrictEqual(admission.payload.effect, expectedEffect) ||
			!completion ||
			completion.changeId !== change.id ||
			completion.operationId !== operation.id ||
			completion.sourceId !== operation.expectedSource ||
			completion.baseId !== operation.expectedBase ||
			!isDeepStrictEqual(completion.payload, {
				admissionId: admission.id,
				planId: plan.id,
				effect: expectedEffect,
			}) ||
			uncertainties.length !== 0 ||
			binding.operationId !== operation.id ||
			binding.sourceId !== operation.expectedSource ||
			binding.baseId !== operation.expectedBase ||
			!isDeepStrictEqual(binding.payload, boundPayload)
		)
			continue
		const index = (row: ReceiptRecord) => history.findIndex((item) => item.id === row.id)
		if (
			index(operationReceipt) <= index(plan) ||
			index(admission) <= index(operationReceipt) ||
			index(completion) <= index(admission) ||
			index(binding) <= index(completion)
		)
			continue
		owned.add(branch)
	}
	return owned
}

export async function assertTerminalResourceStopped(store: WorkflowStore, resource: ResourceRecord) {
	if (resource.kind === 'workspace-preparation') {
		await assertPreparedWorkspaceStopped(store, resource)
		return
	}
	if (resource.kind === 'verification-gate') {
		await readStoppedGateResource(store, resource)
		return
	}
	if (resource.state !== 'released' && resource.state !== 'held')
		throw new Error('writer/resource cessation is unproven')
	const claim = readWriterClaim(resource)
	if (
		!claim ||
		claim.phase !== 'stopped' ||
		!claim.originalExitObserved ||
		!claim.stdoutClosed ||
		!claim.stderrClosed ||
		!claim.stopReceiptId
	)
		throw new Error('original child/streams are not acknowledged')
	const terminal = await store.read(receiptSchema, claim.stopReceiptId),
		execution = claim.executionId ? await store.read(executionSchema, claim.executionId) : null
	if (
		!terminal ||
		terminal.kind !== 'execution-terminal' ||
		terminal.changeId !== resource.changeId ||
		terminal.operationId !== resource.operationId ||
		terminal.payload.executionId !== claim.executionId ||
		terminal.payload.resourceId !== resource.id ||
		terminal.payload.attemptId !== claim.attemptId ||
		terminal.payload.invocationId !== claim.invocationId ||
		terminal.payload.stdoutClosed !== true ||
		terminal.payload.stderrClosed !== true ||
		!execution ||
		execution.stoppedAt !== terminal.createdAt
	)
		throw new Error('exact original terminal receipt is missing')
}
