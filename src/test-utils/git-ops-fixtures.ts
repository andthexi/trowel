import type { GitOps } from '../utils/git-ops.ts'

export function noopGitOps(overrides: Partial<GitOps> = {}): GitOps {
	const noop = async (): Promise<void> => {}
	const trueAsync = async (): Promise<boolean> => true
	const falseAsync = async (): Promise<boolean> => false
	const zeroAsync = async (): Promise<number> => 0
	const emptyString = async (): Promise<string> => ''
	const emptyStrings = async (): Promise<string[]> => []
	const emptyWorktrees = async (): Promise<Awaited<ReturnType<GitOps['worktreeList']>>> => []
	return {
		detectVersion: async () => ({ installed: true, version: '0.0.0' }),
		supportsMergeConflictPreflight: trueAsync,
		fetch: noop,
		push: noop,
		checkout: noop,
		mergeNoFf: noop,
		mergeAbort: noop,
		mergeNoFfIn: noop,
		mergeSquashIn: noop,
		commitWithTemplateIn: noop,
		mergeAbortIn: noop,
		mergeConflictPreflight: async () => ({ ok: true }),
		deleteRemoteBranch: noop,
		remoteBranchExists: trueAsync,
		createRemoteBranch: noop,
		createLocalBranch: noop,
		pushSetUpstream: noop,
		fastForward: noop,
		currentBranch: async () => 'fake-current',
		baseBranch: async () => 'fake-base',
		branchExists: trueAsync,
		localBranchExists: trueAsync,
		isMerged: falseAsync,
		commitsAhead: zeroAsync,
		commitDate: async () => '2026-01-01T00:00:00.000Z',
		nonMergeCommitSubjects: emptyStrings,
		listLocalBranches: emptyStrings,
		deleteBranch: noop,
		resolveRef: async (ref) => ref,
		checkoutDetached: noop,
		resetHard: noop,
		pushHeadTo: noop,
		updateLocalBranchRef: noop,
		worktreeAdd: noop,
		worktreeAddNewBranch: noop,
		worktreeRemove: noop,
		worktreeList: emptyWorktrees,
		observeSourceState: async () => ({
			head: 'HEAD',
			headRef: 'HEAD',
			refsSha256: '',
			indexSha256: '',
			dirtyPaths: [],
			tracked: [],
			untracked: [],
			ignored: [],
			transportExemptions: [],
		}),
		restoreAll: noop,
		cleanUntracked: noop,
		cleanAll: noop,
		isWorkingTreeCleanIn: trueAsync,
		statusShortIn: emptyString,
		isAncestor: falseAsync,
		isWorkingTreeClean: trueAsync,
		statusShort: emptyString,
		stashPush: noop,
		stashPop: noop,
		...overrides,
	}
}
