import type { Slice, Storage } from '../storages/types.ts'
import type { GhOps } from '../utils/gh-ops.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { withMutationLock } from '../utils/mutation-lock.ts'
import { slug as slugify } from '../utils/slug.ts'
import { requireMergeConflictPreflight } from './merge-conflict-preflight.ts'
import { MERGE_SLICE_WORKTREE, mergeBranchIntoDestinationWithWorktree } from './merge-worktree.ts'
import { fetchFreshnessMarkedPrFeedback } from './pr-flow.ts'
import type { ClassifiedSlice } from './slice-types.ts'
import type { PhaseCtx, PhaseOutcome, PreparedPhase } from './types.ts'
import type { TurnIn, TurnOut } from './verdict.ts'

/**
 * Dependency bag for the loop-level phase primitives. The loop builds this once per run from
 * its own `LoopDeps`; per-phase commands (`trowel implement`, etc.) build it ad-hoc.
 *
 * See ADR `storage-behavior-separation` and the post-pivot ADR `decouple-pr-flow-from-storage`:
 * phase logic lives in the loop, not on `Storage`. PR-flow behavior branches on the user's
 * workflow flags (`ship.pr`, `work.audit`, `work.perSliceBranches`), not on a storage capability.
 */
export type PhaseDeps = {
	storage: Storage
	git: GitOps
	gh: GhOps
	log: (msg: string) => void
	mergeNoVerify: boolean
	projectRoot?: string
	needsRevisionLabel?: string
}

function withPhaseLock<T>(deps: PhaseDeps, fn: () => Promise<T>): Promise<T> {
	if (!deps.projectRoot) return fn()
	return withMutationLock(deps.projectRoot, fn)
}

function sliceBranchFor(slice: Slice): string {
	if (slice.sliceBranch === null)
		throw new Error(`Slice '${slice.id}' has no stored Slice branch; run implement preparation first`)
	return slice.sliceBranch
}

function sliceBranchName(changeId: string, sliceId: string, title: string): string {
	return `change-${changeId}/slice-${sliceId}-${slugify(title)}`
}

async function pushSliceBranchIfNeeded(deps: PhaseDeps, branch: string, commits: number, tag: string): Promise<void> {
	if (commits <= 0) return
	await deps.git.push(branch)
	deps.log(`${tag} pushed ${branch}`)
}

/**
 * Prepare the implementer Turn on the Slice's durable Slice branch. New Slice records may start
 * with null Slice branch metadata; first preparation assigns and stores the branch using the
 * current work.perSliceBranches setting. Non-null stored metadata remains authoritative.
 */
export async function prepareImplement(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx): Promise<PreparedPhase> {
	return withPhaseLock(deps, () => prepareImplementLocked(deps, slice, ctx))
}

async function prepareImplementLocked(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx): Promise<PreparedPhase> {
	const branch = slice.sliceBranch ?? (await assignSliceBranch(deps, slice, ctx))
	// Preserve the assigned branch for landImplement in this same Turn; durable identity is already
	// stored through updateSliceMetadata above.
	slice.sliceBranch = branch
	await verifyStoredSliceBranch(deps, slice, ctx, branch)
	await deps.git.fetch(branch)
	return {
		branch,
		turnIn: { slice: { id: slice.id, title: slice.title, body: slice.body } },
	}
}

async function assignSliceBranch(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx): Promise<string> {
	const branch = ctx.config.perSliceBranches ? await createPerSliceBranch(deps, slice, ctx) : ctx.changeBranch
	await deps.storage.updateSliceMetadata(ctx.changeId, slice.id, { sliceBranch: branch })
	return branch
}

async function createPerSliceBranch(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx): Promise<string> {
	const branch = sliceBranchName(ctx.changeId, slice.id, slice.title)
	await deps.git.createRemoteBranch(branch, ctx.changeBranch)
	return branch
}

async function verifyStoredSliceBranch(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx, branch: string): Promise<void> {
	if (await deps.git.remoteBranchExists(branch)) return
	throw new Error(
		`stored Slice branch '${branch}' for Slice '${slice.id}' is missing on origin; create or restore the branch before running work for Change '${ctx.changeId}'`,
	)
}

function assertPrHeadCanTargetChangeBranch(slice: Slice, ctx: PhaseCtx, branch: string): void {
	if (!ctx.config.pr || branch !== ctx.changeBranch) return
	throw new Error(
		`Slice '${slice.id}' stores Slice branch '${branch}', which equals Change branch '${ctx.changeBranch}'; config.ship.pr cannot open a Slice PR with the same head and base`,
	)
}

/**
 * Apply the implementer's verdict. A `ready` verdict records the Implementer milestone but does
 * not immediately integrate the Slice. The loop refetches, exposes the computed `implemented`
 * state, then either runs Auditing or performs host integration in a later step.
 */
async function mergeSliceIntoChangeBranch(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx, branch: string): Promise<void> {
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	await mergeSliceBranch(deps, ctx, branch)
	deps.log(`${tag} merged ${branch} into ${ctx.changeBranch}; slice branch retained for Cleanup`)
	await finalizeSlice(deps, ctx.changeId, slice.id)
	deps.log(`${tag} finalized slice`)
}

async function mergeSliceBranch(deps: PhaseDeps, ctx: PhaseCtx, branch: string): Promise<void> {
	if (deps.projectRoot) {
		await mergeBranchIntoDestinationWithWorktree({
			projectRoot: deps.projectRoot,
			changeId: ctx.changeId,
			reservation: MERGE_SLICE_WORKTREE,
			destinationBranch: ctx.changeBranch,
			sourceBranch: branch,
			git: deps.git,
			mergeNoVerify: deps.mergeNoVerify,
			log: deps.log,
		})
		return
	}
	await legacyMergeSliceBranch(deps, ctx, branch)
}

async function legacyMergeSliceBranch(deps: PhaseDeps, ctx: PhaseCtx, branch: string): Promise<void> {
	await requireMergeConflictPreflight({
		git: deps.git,
		destinationRef: ctx.changeBranch,
		sourceRef: branch,
		destinationBranch: ctx.changeBranch,
		sourceBranch: branch,
		mergeLocation: 'current worktree',
	})
	await deps.git.checkout(ctx.changeBranch)
	try {
		await deps.git.mergeNoFf(branch, { noVerify: deps.mergeNoVerify })
	} catch (e) {
		// Leave the working tree clean for re-run. Common cause: the project's commit-msg
		// hook rejects git's default "Merge branch 'X' into 'Y'" message; opt into
		// `config.work.mergeNoVerify: true` to bypass that hook on host-owned merges.
		await deps.git.mergeAbort()
		throw e
	}
	await deps.git.push(ctx.changeBranch)
}

export async function landImplement(
	deps: PhaseDeps,
	slice: Slice,
	verdict: TurnOut,
	ctx: PhaseCtx,
): Promise<PhaseOutcome> {
	return withPhaseLock(deps, () => landImplementLocked(deps, slice, verdict, ctx))
}

async function landImplementLocked(
	deps: PhaseDeps,
	slice: Slice,
	verdict: TurnOut,
	ctx: PhaseCtx,
): Promise<PhaseOutcome> {
	if (verdict.verdict === 'partial') return 'partial'
	if (verdict.verdict === 'no-work-needed') return landImplementNoWork(deps, slice, ctx)
	if (verdict.verdict !== 'ready') return 'partial'
	return landImplementReady(deps, slice, ctx, verdict.commits)
}

async function landImplementNoWork(deps: PhaseDeps, slice: Slice, ctx: PhaseCtx): Promise<PhaseOutcome> {
	const recovered = await recoverNoWorkNeededSliceBranch(deps, slice, ctx)
	if (recovered) return recovered
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	await deps.storage.setSliceReadyForAgent(ctx.changeId, slice.id, false)
	deps.log(`${tag} no-work-needed: cleared readyForAgent`)
	return 'no-work'
}

async function recoverNoWorkNeededSliceBranch(
	deps: PhaseDeps,
	slice: Slice,
	ctx: PhaseCtx,
): Promise<PhaseOutcome | null> {
	if (!canRecoverNoWorkNeededSliceBranch(ctx, slice)) return null
	const branch = sliceBranchFor(slice)
	const ahead = await deps.git.commitsAhead(branch, ctx.changeBranch)
	if (ahead <= 0) return null
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	deps.log(
		`${tag} no-work-needed but slice branch has ${ahead} unmerged commit(s) from a prior Turn; treating as ready`,
	)
	await mergeSliceIntoChangeBranch(deps, slice, ctx, branch)
	return 'done'
}

function canRecoverNoWorkNeededSliceBranch(ctx: PhaseCtx, slice: Slice): boolean {
	return !ctx.config.pr && sliceBranchFor(slice) !== ctx.changeBranch
}

async function landImplementReady(
	deps: PhaseDeps,
	slice: Slice,
	ctx: PhaseCtx,
	commits: number,
): Promise<PhaseOutcome> {
	const branch = sliceBranchFor(slice)
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	await pushSliceBranchIfNeeded(deps, branch, commits, tag)
	await markSliceImplemented(deps, ctx.changeId, slice.id, tag)
	return 'progress'
}

async function markSliceImplemented(deps: PhaseDeps, changeId: string, sliceId: string, tag: string): Promise<void> {
	await deps.storage.markSliceImplemented(changeId, sliceId, new Date().toISOString())
	deps.log(`${tag} recorded implementedAt`)
}

async function finalizeSlice(deps: PhaseDeps, changeId: string, sliceId: string): Promise<void> {
	await deps.storage.finalizeSlice(changeId, sliceId)
}

export async function integrateSlice(deps: PhaseDeps, slice: ClassifiedSlice, ctx: PhaseCtx): Promise<PhaseOutcome> {
	return withPhaseLock(deps, () => integrateSliceLocked(deps, slice, ctx))
}

async function integrateSliceLocked(deps: PhaseDeps, slice: ClassifiedSlice, ctx: PhaseCtx): Promise<PhaseOutcome> {
	const branch = sliceBranchFor(slice)
	if (ctx.config.pr && branch !== ctx.changeBranch) return openReadySlicePr(deps, slice, ctx, branch)
	if (branch === ctx.changeBranch) return closeDirectStoredSliceBranch(deps, slice, ctx, branch)
	await mergeSliceIntoChangeBranch(deps, slice, ctx, branch)
	return 'done'
}

async function closeDirectStoredSliceBranch(
	deps: PhaseDeps,
	slice: ClassifiedSlice,
	ctx: PhaseCtx,
	branch: string,
): Promise<PhaseOutcome> {
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	await deps.git.push(branch)
	deps.log(`${tag} pushed ${branch}`)
	await finalizeSlice(deps, ctx.changeId, slice.id)
	deps.log(`${tag} finalized slice`)
	return 'done'
}

async function openReadySlicePr(
	deps: PhaseDeps,
	slice: ClassifiedSlice,
	ctx: PhaseCtx,
	branch: string,
): Promise<PhaseOutcome> {
	assertPrHeadCanTargetChangeBranch(slice, ctx, branch)
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	if (slice.prState === 'draft') {
		const prNumber = await deps.gh.findPrNumberByHead(branch)
		deps.log(`${tag} existing draft Slice PR #${prNumber}; make it ready or close it before retrying`)
		return 'deferred'
	}
	if (slice.prState === 'ready') {
		const prNumber = await deps.gh.findPrNumberByHead(branch)
		deps.log(`${tag} Slice PR #${prNumber} already awaits review or merge`)
		return 'done'
	}
	const pr = await deps.gh.createPr({
		title: slice.title,
		head: branch,
		base: ctx.changeBranch,
		body: `Closes #${slice.id}`,
	})
	deps.log(`${tag} opened PR #${pr.number} for ${branch}; awaiting review or merge`)
	return 'progress'
}

export async function prepareAudit(_deps: PhaseDeps, slice: Slice, ctx: PhaseCtx): Promise<PreparedPhase> {
	const branch = sliceBranchFor(slice)
	const turnIn: TurnIn = {
		slice: { id: slice.id, title: slice.title, body: slice.body },
		changeBranch: ctx.changeBranch,
	}
	return { branch, turnIn }
}

export async function landAudit(deps: PhaseDeps, slice: Slice, verdict: TurnOut, ctx: PhaseCtx): Promise<PhaseOutcome> {
	return withPhaseLock(deps, () => landAuditLocked(deps, slice, verdict, ctx))
}

async function landAuditLocked(deps: PhaseDeps, slice: Slice, verdict: TurnOut, ctx: PhaseCtx): Promise<PhaseOutcome> {
	if (verdict.verdict === 'partial') return 'partial'
	if (verdict.verdict !== 'ready') return 'partial'
	const branch = sliceBranchFor(slice)
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	await pushSliceBranchIfNeeded(deps, branch, verdict.commits, tag)
	await deps.storage.markSliceAudited(ctx.changeId, slice.id, new Date().toISOString())
	deps.log(`${tag} recorded auditedAt`)
	return 'progress'
}

/**
 * Prepare the Reviewer Turn. Requires an open PR (calls `findPrNumber` + freshness-marked feedback fetches;
 * both throw if no PR exists for the Slice branch).
 *
 * Reviewer work is tied to PR review feedback: the loop dispatches `review` when PR enrichment
 * computes the Slice state as `needs-revision`.
 */
export async function shouldRunReviewTurn(deps: PhaseDeps, slice: ClassifiedSlice, ctx: PhaseCtx): Promise<boolean> {
	const branch = sliceBranchFor(slice)
	const prNumber = await deps.gh.findPrNumberByHead(branch)
	const reviewFeedback = await fetchFreshnessMarkedPrFeedback(deps.gh, deps.git, prNumber, branch)
	if (reviewFeedback.hasFreshFeedback) return true
	deps.log(
		`[work change-${ctx.changeId} slice-${slice.id}] state=needs-revision; no Fresh PR feedback after latest commit; awaiting new review comment`,
	)
	return false
}

export async function prepareReview(deps: PhaseDeps, slice: ClassifiedSlice, _ctx: PhaseCtx): Promise<PreparedPhase> {
	const branch = sliceBranchFor(slice)
	const prNumber = await deps.gh.findPrNumberByHead(branch)
	const reviewFeedback = await fetchFreshnessMarkedPrFeedback(deps.gh, deps.git, prNumber, branch)
	const turnIn: TurnIn = {
		slice: { id: slice.id, title: slice.title, body: slice.body },
		pr: { number: prNumber, branch },
		feedback: reviewFeedback.feedback,
	}
	return { branch, turnIn }
}

/**
 * Apply the Reviewer's verdict. Requires an open PR for the Slice branch.
 *
 * - `ready` → push feedback-response commits (if any), clear the PR needs-revision label. Returns `'progress'`.
 * - `no-work-needed` → clear the PR needs-revision label without pushing. Returns `'no-work'`; loop drops the
 *   Slice for this run.
 * - `partial` → return `'partial'`, no side effects.
 */
export async function landReview(
	deps: PhaseDeps,
	slice: ClassifiedSlice,
	verdict: TurnOut,
	ctx: PhaseCtx,
): Promise<PhaseOutcome> {
	return withPhaseLock(deps, async () => landReviewLocked(deps, slice, verdict, ctx))
}

async function landReviewLocked(
	deps: PhaseDeps,
	slice: ClassifiedSlice,
	verdict: TurnOut,
	ctx: PhaseCtx,
): Promise<PhaseOutcome> {
	const tag = `[work change-${ctx.changeId} slice-${slice.id}]`
	const branch = sliceBranchFor(slice)
	if (verdict.verdict === 'partial') return 'partial'
	if (verdict.verdict === 'ready') return landReviewReady(deps, verdict, branch, tag)
	if (verdict.verdict === 'no-work-needed') return landReviewNoWorkNeeded(deps, branch, tag)
	return 'partial'
}

async function landReviewReady(deps: PhaseDeps, verdict: TurnOut, branch: string, tag: string): Promise<PhaseOutcome> {
	await pushSliceBranchIfNeeded(deps, branch, verdict.commits, tag)
	await clearSliceNeedsRevision(deps, branch, tag)
	return 'progress'
}

async function landReviewNoWorkNeeded(deps: PhaseDeps, branch: string, tag: string): Promise<PhaseOutcome> {
	await clearSliceNeedsRevision(deps, branch, tag, 'no-work-needed: ')
	return 'no-work'
}

async function clearSliceNeedsRevision(deps: PhaseDeps, branch: string, tag: string, prefix = ''): Promise<void> {
	const prNumber = await deps.gh.findPrNumberByHead(branch)
	const label = deps.needsRevisionLabel ?? 'needs-revision'
	await deps.gh.editIssueLabels(prNumber, { remove: [label] })
	deps.log(`${tag} ${prefix}cleared PR needs-revision`)
}
