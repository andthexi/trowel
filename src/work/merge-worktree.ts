import { mkdir, realpath } from 'node:fs/promises'
import path from 'node:path'

import { pathExists } from '../utils/fs.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { requireMergeConflictPreflight, type ConfirmMergeConflict } from './merge-conflict-preflight.ts'

export const MERGE_CHANGE_WORKTREE = '__merge-change'
export const MERGE_SLICE_WORKTREE = '__merge-slice'

export type MergeWorktree = {
	worktreePath: string
	changeId: string
	reservation: string
	destinationBranch: string
	destinationRef: string
}

type PrepareMergeWorktreeArgs = {
	projectRoot: string
	changeId: string
	reservation: string
	destinationBranch: string
	sourceBranch: string
	git: GitOps
	log?: (msg: string) => void
	confirmMergeConflict?: ConfirmMergeConflict
}

type RunDetachedMergeArgs = {
	worktree: MergeWorktree
	sourceBranch: string
	git: GitOps
	mergeNoVerify: boolean
}

type MergeWithWorktreeArgs = PrepareMergeWorktreeArgs & {
	mergeNoVerify: boolean
}

export async function mergeBranchIntoDestinationWithWorktree(args: MergeWithWorktreeArgs): Promise<MergeWorktree> {
	const worktree = await prepareMergeWorktree(args)
	try {
		await runDetachedMerge(argsForDetachedMerge(args, worktree))
		return worktree
	} catch (error) {
		throw mergeWorktreeError(error, worktree.worktreePath)
	}
}

function argsForDetachedMerge(args: MergeWithWorktreeArgs, worktree: MergeWorktree): RunDetachedMergeArgs {
	return { worktree, sourceBranch: args.sourceBranch, git: args.git, mergeNoVerify: args.mergeNoVerify }
}

async function prepareMergeWorktree(args: PrepareMergeWorktreeArgs): Promise<MergeWorktree> {
	const worktree = mergeWorktreeFor(args)
	await assertDestinationSafe(args.git, args.destinationBranch, worktree.worktreePath)
	await preflightMergeWorktree(args, worktree)
	try {
		await ensurePreparedMergeWorktree(args.git, worktree, args.log)
		return worktree
	} catch (error) {
		throw mergeWorktreeError(error, worktree.worktreePath)
	}
}

async function preflightMergeWorktree(args: PrepareMergeWorktreeArgs, worktree: MergeWorktree): Promise<void> {
	await requireMergeConflictPreflight({
		git: args.git,
		destinationRef: worktree.destinationRef,
		sourceRef: args.sourceBranch,
		destinationBranch: args.destinationBranch,
		sourceBranch: args.sourceBranch,
		mergeLocation: worktree.worktreePath,
		confirm: args.confirmMergeConflict,
	})
}

function mergeWorktreeFor(
	args: Pick<PrepareMergeWorktreeArgs, 'projectRoot' | 'changeId' | 'reservation' | 'destinationBranch'>,
): MergeWorktree {
	return {
		worktreePath: path.join(args.projectRoot, '.trowel', 'worktrees', 'changes', args.changeId, args.reservation),
		changeId: args.changeId,
		reservation: args.reservation,
		destinationBranch: args.destinationBranch,
		destinationRef: remoteRef(args.destinationBranch),
	}
}

async function assertDestinationSafe(
	git: GitOps,
	destinationBranch: string,
	reservedWorktreePath: string,
): Promise<void> {
	await assertRemoteDestinationExists(git, destinationBranch)
	await assertLocalDestinationNotAhead(git, destinationBranch)
	await assertLocalDestinationNotCheckedOut(git, destinationBranch, reservedWorktreePath)
}

async function assertRemoteDestinationExists(git: GitOps, destinationBranch: string): Promise<void> {
	if (!(await git.remoteBranchExists(destinationBranch)))
		throw new Error(
			`remote destination branch origin/${destinationBranch} does not exist; aborting before preparing merge worktree`,
		)
	await git.fetch(destinationBranch)
	await git.resolveRef(remoteRef(destinationBranch))
}

async function assertLocalDestinationNotAhead(git: GitOps, destinationBranch: string): Promise<void> {
	if (!(await git.localBranchExists(destinationBranch))) return
	const remote = remoteRef(destinationBranch)
	const ahead = await git.commitsAhead(destinationBranch, remote)
	const behind = await git.commitsAhead(remote, destinationBranch)
	if (ahead > 0 && behind > 0)
		throw new Error(
			`local destination branch '${destinationBranch}' has diverged from origin/${destinationBranch}; resolve it before host-owned merge`,
		)
	if (ahead > 0)
		throw new Error(
			`local destination branch '${destinationBranch}' is ${ahead} commit(s) ahead of origin/${destinationBranch}; push or reset it before host-owned merge`,
		)
}

async function assertLocalDestinationNotCheckedOut(
	git: GitOps,
	destinationBranch: string,
	reservedWorktreePath: string,
): Promise<void> {
	if (!(await git.localBranchExists(destinationBranch))) return
	const checkedOut = (await git.worktreeList()).find(
		(w) => w.branch === destinationBranch && w.path !== reservedWorktreePath,
	)
	if (checkedOut)
		throw new Error(
			`local destination branch '${destinationBranch}' is checked out at '${checkedOut.path}'; switch that worktree away before host-owned merge`,
		)
}

async function ensurePreparedMergeWorktree(
	git: GitOps,
	worktree: MergeWorktree,
	log?: (msg: string) => void,
): Promise<void> {
	const existing = await findRegisteredWorktree(git, worktree.worktreePath)
	if (existing) {
		if (!(await git.isWorkingTreeCleanIn(worktree.worktreePath)))
			throw new Error(
				`existing merge worktree '${worktree.worktreePath}' is not clean; preserve unfinished work before retrying`,
			)
		if (existing.branch !== null)
			throw new Error(
				`existing merge worktree '${worktree.worktreePath}' is attached to a branch; preserving it without checkout`,
			)
		const [head, destination] = await Promise.all([
			git.resolveRef('HEAD', worktree.worktreePath),
			git.resolveRef(worktree.destinationRef),
		])
		if (head !== destination)
			throw new Error(
				`existing merge worktree '${worktree.worktreePath}' contains a different commit; preserve its candidate before retrying`,
			)
		log?.(`Reusing clean detached merge worktree at ${worktree.worktreePath} without resetting it.`)
		return
	}
	await assertNoStaleWorktreePath(worktree.worktreePath)
	await mkdir(path.dirname(worktree.worktreePath), { recursive: true })
	await git.worktreeAdd(worktree.worktreePath, worktree.destinationRef)
}

async function findRegisteredWorktree(
	git: GitOps,
	worktreePath: string,
): Promise<Awaited<ReturnType<GitOps['worktreeList']>>[number] | undefined> {
	for (const w of await git.worktreeList()) {
		if (await samePath(w.path, worktreePath)) return w
	}
	return undefined
}

async function samePath(a: string, b: string): Promise<boolean> {
	if (path.resolve(a) === path.resolve(b)) return true
	const [realA, realB] = await Promise.all([realpath(a).catch(() => null), realpath(b).catch(() => null)])
	return realA !== null && realA === realB
}

async function assertNoStaleWorktreePath(worktreePath: string): Promise<void> {
	if (await pathExists(worktreePath))
		throw new Error(
			`merge worktree path '${worktreePath}' already exists but is not a registered git worktree; move it aside before retrying`,
		)
}

async function runDetachedMerge(args: RunDetachedMergeArgs): Promise<void> {
	await args.git.mergeNoFfIn(args.worktree.worktreePath, args.sourceBranch, { noVerify: args.mergeNoVerify })
	await args.git.pushHeadTo(args.worktree.worktreePath, args.worktree.destinationBranch)
	const pushedHead = await args.git.resolveRef('HEAD', args.worktree.worktreePath)
	await args.git.updateLocalBranchRef(args.worktree.destinationBranch, pushedHead)
}

function mergeWorktreeError(error: unknown, worktreePath: string): Error {
	const message = error instanceof Error ? error.message : String(error)
	return new Error(`${message}\nMerge worktree preserved at ${worktreePath}`)
}

function remoteRef(branch: string): string {
	return `origin/${branch}`
}
