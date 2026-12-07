import path from 'node:path'

import { describe, test, expect, beforeEach, afterEach } from 'vitest'

import type { GitOps } from '../utils/git-ops.ts'
import { MERGE_CHANGE_WORKTREE, mergeBranchIntoDestinationWithWorktree } from './merge-worktree.ts'

const { readFile, writeFile } = await import('node:fs/promises')
const { exec } = await import('../utils/shell.ts')
const { createRepoGit } = await import('../utils/git-ops.ts')
const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')
const { setupTestRepoWithBare } = await import('../test-utils/git-repo.ts')

type BareFixture = Awaited<ReturnType<typeof setupTestRepoWithBare>>

describe('merge worktree safety checks', () => {
	function remoteDestinationGit(overrides: Partial<GitOps> = {}): GitOps {
		return noopGitOps({
			remoteBranchExists: async () => true,
			localBranchExists: async () => true,
			worktreeList: async () => [],
			...overrides,
		})
	}

	test('missing remote destination fails before preparing a merge worktree', async () => {
		const calls: string[] = []
		const git = noopGitOps({
			remoteBranchExists: async () => false,
			fetch: async (branch) => {
				calls.push(`fetch(${branch})`)
			},
			worktreeAdd: async (worktreePath, ref) => {
				calls.push(`worktreeAdd(${worktreePath},${ref})`)
			},
		})

		await expect(
			mergeBranchIntoDestinationWithWorktree({
				mergeNoVerify: false,
				projectRoot: '/tmp/project',
				changeId: '42',
				reservation: MERGE_CHANGE_WORKTREE,
				destinationBranch: 'main',
				sourceBranch: 'change-42',
				git,
			}),
		).rejects.toThrow(/remote destination branch origin\/main does not exist/)
		expect(calls.find((call) => call.startsWith('worktreeAdd'))).toBeUndefined()
		expect(calls.find((call) => call.startsWith('fetch'))).toBeUndefined()
	})

	test('local destination ahead of remote is refused before preparing a merge worktree', async () => {
		const calls: string[] = []
		const git = remoteDestinationGit({
			commitsAhead: async (branch) => (branch === 'main' ? 2 : 0),
			worktreeAdd: async () => {
				calls.push('worktreeAdd')
			},
		})

		await expect(
			mergeBranchIntoDestinationWithWorktree({
				mergeNoVerify: false,
				projectRoot: '/tmp/project',
				changeId: '42',
				reservation: MERGE_CHANGE_WORKTREE,
				destinationBranch: 'main',
				sourceBranch: 'change-42',
				git,
			}),
		).rejects.toThrow(/ahead of origin\/main/)
		expect(calls).toEqual([])
	})

	test('local destination diverged from remote is refused before preparing a merge worktree', async () => {
		const git = remoteDestinationGit({
			commitsAhead: async () => 1,
			worktreeAdd: async () => {
				throw new Error('should not prepare')
			},
		})

		await expect(
			mergeBranchIntoDestinationWithWorktree({
				mergeNoVerify: false,
				projectRoot: '/tmp/project',
				changeId: '42',
				reservation: MERGE_CHANGE_WORKTREE,
				destinationBranch: 'main',
				sourceBranch: 'change-42',
				git,
			}),
		).rejects.toThrow(/diverged from origin\/main/)
	})

	test('conflict preflight fails before preparing a merge worktree without confirmation', async () => {
		const calls: string[] = []
		const git = noopGitOps({
			remoteBranchExists: async () => true,
			localBranchExists: async () => false,
			mergeConflictPreflight: async () => ({
				ok: false,
				files: ['README.md'],
				messages: 'CONFLICT (content): README.md',
			}),
			worktreeAdd: async () => {
				calls.push('worktreeAdd')
			},
		})

		await expect(
			mergeBranchIntoDestinationWithWorktree({
				mergeNoVerify: false,
				projectRoot: '/tmp/project',
				changeId: '42',
				reservation: MERGE_CHANGE_WORKTREE,
				destinationBranch: 'main',
				sourceBranch: 'change-42',
				git,
			}),
		).rejects.toThrow(/README\.md/)
		expect(calls).toEqual([])
	})

	test.each(['dirty', 'attached', 'different commit'] as const)(
		'preserves an existing %s merge worktree without destructive Git calls',
		async (state) => {
			const calls: string[] = []
			const worktreePath = '/tmp/project/.trowel/worktrees/changes/42/__merge-change'
			const git = remoteDestinationGit({
				worktreeList: async () => [
					{ path: worktreePath, branch: state === 'attached' ? 'preserved' : null, head: 'existing' },
				],
				isWorkingTreeCleanIn: async () => state !== 'dirty',
				resolveRef: async (ref) => (ref === 'HEAD' && state === 'different commit' ? 'preserved' : 'base'),
				mergeAbortIn: async () => {
					calls.push('abort')
				},
				checkoutDetached: async () => {
					calls.push('checkout')
				},
				resetHard: async () => {
					calls.push('reset')
				},
				cleanAll: async () => {
					calls.push('clean')
				},
				mergeNoFfIn: async () => {
					calls.push('merge')
				},
				pushHeadTo: async () => {
					calls.push('push')
				},
				updateLocalBranchRef: async () => {
					calls.push('update-ref')
				},
			})
			await expect(
				mergeBranchIntoDestinationWithWorktree({
					projectRoot: '/tmp/project',
					changeId: '42',
					reservation: MERGE_CHANGE_WORKTREE,
					destinationBranch: 'main',
					sourceBranch: 'source',
					git,
					mergeNoVerify: false,
				}),
			).rejects.toThrow(/Merge worktree preserved at/)
			expect(calls).toEqual([])
		},
	)

	test('reuses only a clean detached workspace already at the destination without abort/reset/clean/checkout', async () => {
		const calls: string[] = []
		const worktreePath = '/tmp/project/.trowel/worktrees/changes/42/__merge-change'
		const git = remoteDestinationGit({
			worktreeList: async () => [{ path: worktreePath, branch: null, head: 'base' }],
			resolveRef: async () => 'base',
			mergeAbortIn: async () => {
				calls.push('abort')
			},
			checkoutDetached: async () => {
				calls.push('checkout')
			},
			resetHard: async () => {
				calls.push('reset')
			},
			cleanAll: async () => {
				calls.push('clean')
			},
			mergeNoFfIn: async () => {
				calls.push('merge')
			},
			pushHeadTo: async () => {
				calls.push('push')
			},
			updateLocalBranchRef: async () => {
				calls.push('update-ref')
			},
		})
		await mergeBranchIntoDestinationWithWorktree({
			projectRoot: '/tmp/project',
			changeId: '42',
			reservation: MERGE_CHANGE_WORKTREE,
			destinationBranch: 'main',
			sourceBranch: 'source',
			git,
			mergeNoVerify: false,
		})
		expect(calls).toEqual(['merge', 'push', 'update-ref'])
	})
})

describe('mergeBranchIntoDestinationWithWorktree (real git)', () => {
	let fixture: BareFixture
	let git: GitOps
	let logs: string[]

	beforeEach(async () => {
		fixture = await setupTestRepoWithBare({ prefix: 'trowel-merge-wt-' })
		git = createRepoGit(fixture.work)
		logs = []
	})

	afterEach(async () => {
		if (fixture) await fixture.cleanup()
	})

	test('creates a reserved detached worktree, merges from the destination tip, pushes HEAD, and updates the local destination ref', async () => {
		await createBranchCommit(fixture.work, 'change-42', 'feature.txt', 'feature\n')
		await exec('git', ['-C', fixture.work, 'checkout', '-q', 'change-42'])

		const result = await mergeBranchIntoDestinationWithWorktree({
			projectRoot: fixture.work,
			changeId: '42',
			reservation: MERGE_CHANGE_WORKTREE,
			destinationBranch: 'main',
			sourceBranch: 'change-42',
			git,
			mergeNoVerify: false,
			log: (msg) => logs.push(msg),
		})

		expect(result.worktreePath).toBe(
			path.join(fixture.work, '.trowel', 'worktrees', 'changes', '42', MERGE_CHANGE_WORKTREE),
		)
		expect(await currentBranch(fixture.work)).toBe('change-42')
		expect((await git.worktreeList()).find((entry) => entry.path === result.worktreePath)?.branch).toBeNull()
		expect(await readFile(path.join(result.worktreePath, 'feature.txt'), 'utf8')).toBe('feature\n')
		const remoteMain = await revParse(fixture.work, 'origin/main')
		const localMain = await revParse(fixture.work, 'main')
		const worktreeHead = await revParse(result.worktreePath, 'HEAD')
		expect(remoteMain).toBe(worktreeHead)
		expect(localMain).toBe(worktreeHead)
	})

	test('refuses reuse of a conflicted reserved worktree and preserves failed merge state plus unfinished files', async () => {
		await writeFile(path.join(fixture.work, 'conflict.txt'), 'base\n')
		await exec('git', ['-C', fixture.work, 'add', 'conflict.txt'])
		await exec('git', ['-C', fixture.work, 'commit', '-q', '-m', 'main adds conflict base'])
		await exec('git', ['-C', fixture.work, 'push', '-q', 'origin', 'main'])
		await createBranchCommit(fixture.work, 'conflict-source', 'conflict.txt', 'source\n')
		await exec('git', ['-C', fixture.work, 'checkout', '-q', '-b', 'driver', 'main'])
		await writeFile(path.join(fixture.work, 'conflict.txt'), 'dest\n')
		await exec('git', ['-C', fixture.work, 'commit', '-q', '-am', 'main diverges'])
		await exec('git', ['-C', fixture.work, 'push', '-q', 'origin', 'driver:main'])

		const args = {
			projectRoot: fixture.work,
			changeId: '42',
			reservation: MERGE_CHANGE_WORKTREE,
			destinationBranch: 'main',
			git,
			mergeNoVerify: false,
			log: (msg: string) => logs.push(msg),
			confirmMergeConflict: async () => true,
		}
		await expect(
			mergeBranchIntoDestinationWithWorktree({ ...args, sourceBranch: 'conflict-source' }),
		).rejects.toThrow(/Merge worktree preserved at/)
		const worktreePath = path.join(fixture.work, '.trowel', 'worktrees', 'changes', '42', MERGE_CHANGE_WORKTREE)
		expect(await revParseMaybe(worktreePath, 'MERGE_HEAD')).toMatch(/^[0-9a-f]{40}$/)
		await writeFile(path.join(worktreePath, 'leftover.txt'), 'unfinished work\n')
		const failedHead = await revParse(worktreePath, 'HEAD')
		const failedMergeHead = await revParse(worktreePath, 'MERGE_HEAD')
		const failedStatus = await git.statusShortIn(worktreePath)
		const failedContent = await readFile(path.join(worktreePath, 'conflict.txt'), 'utf8')
		const destinationBefore = await revParse(fixture.bare, 'main')

		await createBranchCommit(fixture.work, 'clean-source', 'clean.txt', 'clean\n', 'origin/main')
		const checkoutBefore = await currentBranch(fixture.work)
		await expect(mergeBranchIntoDestinationWithWorktree({ ...args, sourceBranch: 'clean-source' })).rejects.toThrow(
			/existing merge worktree.*not clean/,
		)

		expect(await revParse(worktreePath, 'HEAD')).toBe(failedHead)
		expect(await revParse(worktreePath, 'MERGE_HEAD')).toBe(failedMergeHead)
		expect(await git.statusShortIn(worktreePath)).toBe(failedStatus)
		expect(await readFile(path.join(worktreePath, 'conflict.txt'), 'utf8')).toBe(failedContent)
		expect(await readFile(path.join(worktreePath, 'leftover.txt'), 'utf8')).toBe('unfinished work\n')
		expect(await revParse(fixture.bare, 'main')).toBe(destinationBefore)
		expect(await currentBranch(fixture.work)).toBe(checkoutBefore)
	})

	test('handles an absent local destination branch by creating it at the pushed merge result', async () => {
		await exec('git', ['-C', fixture.work, 'checkout', '-q', '-b', 'driver'])
		await exec('git', ['-C', fixture.work, 'branch', '-D', 'main'])
		await createBranchCommit(fixture.work, 'change-42', 'feature.txt', 'feature\n', 'origin/main')

		await mergeBranchIntoDestinationWithWorktree({
			projectRoot: fixture.work,
			changeId: '42',
			reservation: MERGE_CHANGE_WORKTREE,
			destinationBranch: 'main',
			sourceBranch: 'change-42',
			git,
			mergeNoVerify: false,
		})

		expect(await revParse(fixture.work, 'main')).toBe(await revParse(fixture.work, 'origin/main'))
	})
})

async function createBranchCommit(
	repo: string,
	branch: string,
	file: string,
	content: string,
	startPoint = 'HEAD',
): Promise<void> {
	await exec('git', ['-C', repo, 'checkout', '-q', '-B', branch, startPoint])
	await writeFile(path.join(repo, file), content)
	await exec('git', ['-C', repo, 'add', file])
	await exec('git', ['-C', repo, 'commit', '-q', '-m', `commit ${file}`])
}

async function currentBranch(repo: string): Promise<string> {
	return (await exec('git', ['-C', repo, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
}

async function revParse(repo: string, ref: string): Promise<string> {
	return (await exec('git', ['-C', repo, 'rev-parse', '--verify', ref])).stdout.trim()
}

async function revParseMaybe(repo: string, ref: string): Promise<string | null> {
	try {
		return await revParse(repo, ref)
	} catch {
		return null
	}
}
