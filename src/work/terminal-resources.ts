import { randomUUID } from 'node:crypto'
import { realpath } from 'node:fs/promises'
import path from 'node:path'

import { assertOwningExecutionConfig } from './execution.ts'
import { readStoppedGateResource } from './gates.ts'
import { readChangeTerminalEvidence } from './lifecycle.ts'
import { assertPreparedWorkspaceStopped, readLocalEffect, reconcileLocalEffectInventory } from './local-effects.ts'
import { holdUnacknowledgedClaims, readWriterClaim, withInvocationClaim } from './ownership.ts'
import { changeSchema, executionSchema, receiptSchema, resourceSchema, type ResourceRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'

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
		const terminal = change ? readChangeTerminalEvidence(change, await runtime.store.readHistory(receiptSchema)) : null
		if (!change || !terminal || terminal.kind !== (runtime.mode === 'ship' ? 'change-accepted' : 'change-abandoned'))
			throw new Error('Cleanup needs exact mode-matching terminal Change evidence.')
		await holdUnacknowledgedClaims(runtime.store, owner.invocationId)
		const config = await assertOwningExecutionConfig(runtime.store),
			git = createRepoGit(runtime.store.identity.projectRoot)
		await reconcileLocalEffectInventory(runtime.store, changeId)
		const resources = (await runtime.store.list(resourceSchema)).filter((r) => r.changeId === changeId)
		const policy = config.config[runtime.mode].deleteBranch
		const effectBranches = (await runtime.store.readHistory(receiptSchema))
			.filter((r) => r.changeId === changeId && r.kind === 'local-effect-completed')
			.map((r) => readLocalEffect(r.payload.effect).branch)
		const view = await runtime.store.readChangeView(changeId)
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
		const histories = await runtime.store.readHistory(receiptSchema)
		const retainedIds = new Set(histories.filter((r) => r.kind === 'candidate-admitted').map((r) => r.payload.resourceId))
		const retained = new Set(resources.filter((r) => retainedIds.has(r.id)).map((r) => r.path))
		const removable: ResourceRecord[] = []
		for (const resource of resources) {
			if (retained.has(resource.path) || resource.kind === 'verification-gate' || resource.metadata.cleanupRemoved === true) {
				if (retained.has(resource.path))
					runtime.stdout(`Preserved resource ${resource.id}: retained physical producer/transport provenance.\n`)
				continue
			}
			try {
				await assertTerminalResourceStopped(runtime.store, resource)
				await git.assertWorkspaceOwnership(resource.path)
				if ((await realpath(resource.path)) !== path.resolve(resource.path)) throw new Error('physical workspace path changed')
				const owned = (await git.worktreeList()).filter((w) => w.path === resource.path && w.branch === resource.branch)
				if (owned.length !== 1 || !(await git.isWorkingTreeCleanIn(resource.path)))
					throw new Error('workspace missing, dirty or unowned')
				removable.push(resource)
			} catch (error) {
				runtime.stdout(`Preserved resource ${resource.id}: ${error instanceof Error ? error.message : String(error)}.\n`)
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
					{ ...plan, id: randomUUID(), kind: 'terminal-resource-removed', payload: { ...plan.payload, requestId: plan.id } },
					(r) => ({ ...r, metadata: { ...r.metadata, cleanupRemoved: true }, updatedAt: new Date().toISOString() }),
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
				(!runtime.interactive || !(await runtime.confirm(`Delete eligible local owned branches for Change ${changeId}?`))))
		)
			return
		for (const branch of branches) {
			if (
				storedBranches.includes(branch) &&
				!histories.some((r) => r.changeId === changeId && r.kind === 'creation-branch-confirmed' && r.payload.branch === branch)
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

export async function assertTerminalResourceStopped(store: WorkflowStore, resource: ResourceRecord) {
	if (resource.kind === 'workspace-preparation') {
		await assertPreparedWorkspaceStopped(store, resource)
		return
	}
	if (resource.kind === 'verification-gate') {
		await readStoppedGateResource(store, resource)
		return
	}
	if (resource.state !== 'released' && resource.state !== 'held') throw new Error('writer/resource cessation is unproven')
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
