import { randomUUID } from 'node:crypto'
import path from 'node:path'

import { changeSchema, grillSchema, receiptSchema, type ChangeRecord, type ReceiptRecord, type SliceRecord } from '../storages/models.ts'
import type { Storage } from '../storages/types'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit, type GitOps } from '../utils/git-ops.ts'
import { slug as slugify } from '../utils/slug'
import { withInvocationClaim } from '../work/ownership.ts'
import { createRevisionSnapshot } from '../work/revisions.ts'
import type { CreateChangeStartOut } from '../work/start-change-out'

export type RepoCreationRuntime = {
	projectRoot: string
	store: WorkflowStore
	git: ReturnType<typeof createRepoGit>
	stdout: (s: string) => void
}

function changeBranchName(id: string, title: string): string {
	return `change-${id}-${slugify(title)}`
}

/** Select only literal user paths; authority/coordination never enters stash. */
export async function creationStashInventory(rt: RepoCreationRuntime): Promise<string[]> {
	const inventory = await rt.git.readPathInventory()
	const store = path.relative(rt.projectRoot, rt.store.identity.filePath)
	const protectedPath = (p: string) =>
		p === store ||
		p.startsWith(`${store}.`) ||
		p.startsWith(`${store}-`) ||
		p === '.trowel/lock' ||
		p.startsWith('.trowel/worktrees/') ||
		p.startsWith('.trowel/executions/') ||
		p.startsWith('.trowel/transports/')
	if (inventory.tracked.some(protectedPath))
		throw new Error('Tracked workflow authority/lock/runtime collision requires human resolution; no stash or branch effects.')
	return inventory.dirty.filter((p) => !protectedPath(p))
}

export async function materialiseRepoChange(rt: RepoCreationRuntime, spec: CreateChangeStartOut, grillId?: string): Promise<CreatedChange> {
	return withInvocationClaim(
		rt.store,
		async () => {
			if (grillId) {
				const grill = await rt.store.read(grillSchema, grillId)
				if (!grill || grill.acceptedOutcome !== JSON.stringify(spec))
					throw new Error('Creation must match the exact recorded Grill outcome.')
				if (grill.materializedChangeId) {
					const prior = await rt.store.read(changeSchema, grill.materializedChangeId)
					if (!prior || prior.materialization.state !== 'complete')
						throw new Error(
							'Prior Grill creation is partial; inspect preserved branch/stash receipts without duplicate materialization.',
						)
					return {
						changeId: prior.id,
						changeBranch: prior.changeBranch!,
						realIds: prior.materialization.reservedSliceIds as string[],
						spec,
					}
				}
			}
			const targetBranch = await rt.git.currentBranch()
			if (!targetBranch || targetBranch === 'HEAD')
				throw new Error('Change creation requires a checked-out invocation Target branch.')
			const base = await rt.git.readCommit('HEAD')
			const paths = await creationStashInventory(rt)
			const planned = await rt.store.withSession(async () => {
				const id = await rt.store.allocateEntityId(),
					now = new Date().toISOString(),
					revisionId = randomUUID()
				const ids: string[] = []
				for (const _slice of spec.slices) ids.push(await rt.store.allocateEntityId())
				const change: ChangeRecord = {
					id,
					title: spec.change.title,
					body: spec.change.body,
					targetBranch,
					changeBranch: changeBranchName(id, spec.change.title),
					createdAt: now,
					closedAt: null,
					activeRevisionId: null,
					materialization: { state: 'pending', spec, reservedSliceIds: ids, base: base.sha, revisionId, stashPaths: paths },
				}
				const slices: SliceRecord[] = spec.slices.map((s, i) => ({
					id: ids[i]!,
					changeId: id,
					title: s.title,
					body: s.body,
					blockedBy: s.blockedBy.map((index) => ids[index]!),
					readyForAgent: s.readyForAgent,
					sliceBranch: `change-${id}/slice-${ids[i]}-${slugify(s.title)}`,
					createdAt: now,
					closedAt: null,
					implementedAt: null,
					auditedAt: null,
					materialization: { state: 'reserved' },
				}))
				const reservation: ReceiptRecord = {
					id: randomUUID(),
					changeId: id,
					operationId: null,
					kind: 'creation-reserved',
					sourceId: base.sha,
					baseId: base.sha,
					payload: { spec, revisionId, change, slices },
					createdAt: now,
				}
				await rt.store.admitChange(change, reservation)
				for (const s of slices)
					await rt.store.admitSlice(s, {
						...reservation,
						id: randomUUID(),
						kind: 'creation-slice-reserved',
						payload: { sliceId: s.id },
					})
				if (grillId) {
					const grill = await rt.store.read(grillSchema, grillId)
					if (!grill || grill.materializedChangeId !== null || grill.acceptedOutcome !== JSON.stringify(spec))
						throw new Error('Grill materialization linkage changed before reservation.')
					await rt.store.transitionGrill(
						grill,
						{ ...grill, materializedChangeId: id, updatedAt: now },
						{ kind: 'creation-linked', changeId: id, reservationId: reservation.id },
					)
				}
				return { change, slices, reservation, revisionId }
			})
			let stash: string | null = null,
				materialized = false,
				stashRestored = false
			const progress = async (kind: string, payload: Record<string, unknown>) =>
				rt.store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: planned.change.id,
					operationId: null,
					kind,
					sourceId: base.sha,
					baseId: base.sha,
					payload,
					createdAt: new Date().toISOString(),
				})
			async function effect<T>(kind: string, payload: Record<string, unknown>, run: () => Promise<T>): Promise<T> {
				const admission = await rt.store.withSession(async () => {
					await rt.store.assertChangeDispatchable(planned.change.id)
					return progress('creation-effect-admitted', { reservationId: planned.reservation.id, effect: kind, ...payload })
				})
				try {
					const value = await run()
					await progress('creation-effect-completed', { admissionId: admission.id, ...admission.payload })
					return value
				} catch (error) {
					await progress('creation-effect-uncertain', { admissionId: admission.id, ...admission.payload })
					throw error
				}
			}
			try {
				const branches = [planned.change.changeBranch!, ...planned.slices.map((s) => s.sliceBranch!)]
				const refs = await rt.git.readRefInventory()
				if ((await rt.git.currentBranch()) !== targetBranch || (await rt.git.readCommit('HEAD')).sha !== base.sha)
					throw new Error('Invocation Target advanced before creation; preserve reserved input.')
				for (const branch of branches) {
					if (refs.some((r) => r.ref === `refs/heads/${branch}`) || (await rt.git.readRemoteBranch(branch)) !== null)
						throw new Error(`Creation branch '${branch}' exists; preserve unknown ownership.`)
				}
				stash = await effect('stash', { paths }, () => rt.git.stashScoped(paths))
				await progress('creation-stash-recorded', { stash, paths })
				for (const branch of branches) {
					await rt.store.withSession(async () => {
						await rt.store.assertChangeDispatchable(planned.change.id)
						await progress('creation-branch-planned', { branch, commit: base.sha })
					})
					await effect('branch-create', { branch, commit: base.sha }, () => rt.git.createBranchRef(branch, base.sha))
					await effect('branch-publish', { branch, commit: base.sha }, () => rt.git.publishNewBranch(branch, base.sha))
					await progress('creation-branch-confirmed', { branch, commit: base.sha })
				}
				await effect('checkout', { branch: planned.change.changeBranch }, () => rt.git.checkout(planned.change.changeBranch!))
				materialized = true
				if (stash) await effect('stash-restore', { stash }, () => rt.git.applyScopedStash(stash!))
				stashRestored = true
				await progress('creation-stash-restored', { stash })
				if ((await rt.git.currentBranch()) !== planned.change.changeBranch)
					throw new Error('Creation checkout changed before activation; preserve partial state.')
				for (const branch of branches) {
					if (
						(await rt.git.readCommit(`refs/heads/${branch}`)).sha !== base.sha ||
						(await rt.git.readRemoteBranch(branch)) !== base.sha
					)
						throw new Error(`Creation branch '${branch}' changed before initial activation; preserve partial state.`)
				}
				const snapshot = createRevisionSnapshot(planned.change, planned.slices),
					now = new Date().toISOString()
				await rt.store.completeInitialCreation({
					change: planned.change,
					slices: planned.slices,
					revision: {
						id: planned.revisionId,
						changeId: planned.change.id,
						revision: '1',
						parentRevisionId: null,
						contract: snapshot.contract,
						blockerGraph: snapshot.blockerGraph,
						approvedAt: now,
						approvedBy: 'explicit-creation-input',
					},
					receipt: {
						id: randomUUID(),
						changeId: planned.change.id,
						operationId: null,
						kind: 'creation-completed',
						sourceId: base.sha,
						baseId: base.sha,
						payload: { reservationId: planned.reservation.id, revisionId: planned.revisionId },
						createdAt: now,
					},
				})
				return {
					changeId: planned.change.id,
					changeBranch: planned.change.changeBranch!,
					realIds: planned.slices.map((s) => s.id),
					spec,
				}
			} catch (error) {
				rt.stdout(
					`Partial creation: Change ${planned.change.id}; branch ${planned.change.changeBranch}; reserved Slice IDs ${planned.slices.map((s) => s.id).join(', ')}; initial Revision inactive. Exact retained stash: ${stash ?? '(none)'}. Restore confirmed: ${stashRestored}. Inspect git status and Repo receipts; if needed manually apply only this stash after inspection. No rollback/retry; another creation creates a new Change.\n`,
				)
				await progress('creation-failed', {
					message: error instanceof Error ? error.message : String(error),
					stash,
					materialized,
					stashRestored,
				})
				if (!materialized && stash) {
					await effect('recovery-stash-restore', { stash }, () => rt.git.applyScopedStash(stash!))
					await progress('creation-recovery-restored', { stash })
				}
				throw error
			}
		},
		true,
	)
}

export type ChangeCreationRuntime = {
	projectRoot: string
	storage: Storage
	git: GitOps
	stdout: (s: string) => void
}

export type ChangeCreationState = {
	targetBranch: string
	stashed: boolean
	markMaterialised: () => void
	recover: () => Promise<void>
}

export type CreatedChange = { changeId: string; changeBranch: string; realIds: string[]; spec: CreateChangeStartOut }

export async function stashIfDirty(git: GitOps): Promise<boolean> {
	if (await git.isWorkingTreeClean()) return false
	await git.stashPush({ includeUntracked: true })
	return true
}

export async function recoverBeforeMaterialisation(git: GitOps, targetBranch: string, stashed: boolean): Promise<void> {
	if ((await git.currentBranch()) !== targetBranch) await git.checkout(targetBranch)
	if (stashed) await git.stashPop()
}

export function changeCreationState(git: GitOps, targetBranch: string, stashed: boolean): ChangeCreationState {
	let materialised = false
	return {
		targetBranch,
		stashed,
		markMaterialised: () => {
			materialised = true
		},
		recover: async () => {
			if (!materialised) await recoverBeforeMaterialisation(git, targetBranch, stashed)
		},
	}
}
