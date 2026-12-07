import { describe, test, expect, beforeEach, afterEach } from 'vitest'

import { type GitOps, branchStableGitOps, createRepoGit } from './git-ops.ts'
import { exec } from './shell.ts'

const path = await import('node:path')
const { writeFile, readFile, stat, mkdir, chmod } = await import('node:fs/promises')
const { setupTestRepo, setupTestRepoWithBare } = await import('../test-utils/git-repo.ts')
const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')

describe('branchStableGitOps', () => {
	test('allows branch-stable fact reads but rejects checkout/create/delete operations', async () => {
		const calls: string[] = []
		const git = branchStableGitOps(
			noopGitOps({
				fetch: async (branch) => {
					calls.push(`fetch(${branch})`)
				},
				remoteBranchExists: async (branch) => {
					calls.push(`remoteBranchExists(${branch})`)
					return true
				},
				nonMergeCommitSubjects: async (from, to) => {
					calls.push(`nonMergeCommitSubjects(${from},${to})`)
					return ['chunk one']
				},
			}),
		)

		await git.fetch('change-1')
		expect(await git.remoteBranchExists('change-1')).toBe(true)
		expect(await git.nonMergeCommitSubjects('main', 'lane-1')).toEqual(['chunk one'])
		await expect(git.checkout('change-1')).rejects.toThrow(/git\.checkout is not allowed/)
		await expect(git.createLocalBranch('change-1', 'main')).rejects.toThrow(/git\.createLocalBranch is not allowed/)
		await expect(git.deleteBranch('change-1')).rejects.toThrow(/git\.deleteBranch is not allowed/)
		await expect(git.mergeSquashIn('/tmp/wt', 'lane-1')).rejects.toThrow(/git\.mergeSquashIn is not allowed/)
		await expect(git.commitWithTemplateIn('/tmp/wt', '/tmp/template')).rejects.toThrow(
			/git\.commitWithTemplateIn is not allowed/,
		)
		expect(calls).toEqual([
			'fetch(change-1)',
			'remoteBranchExists(change-1)',
			'nonMergeCommitSubjects(main,lane-1)',
		])
	})
})

describe('GitOps environment probe', () => {
	test('detectVersion reports installed:true and parses the semver from real `git --version`', async () => {
		const git = createRepoGit(process.cwd())
		const v = await git.detectVersion()
		expect(v.installed).toBe(true)
		expect(v.version).toMatch(/^\d+\.\d+\.\d+$/)
	})
})

describe('GitOps exact publication (real Git and private bare origin)', () => {
	async function publicationFixture() {
		const fixture = await setupTestRepoWithBare({ prefix: 'trowel-exact-publication-' })
		const git = createRepoGit(fixture.work)
		const base = await git.readCommit('HEAD')
		await exec('git', ['-C', fixture.work, 'checkout', '-q', '-b', 'candidate'])
		await writeFile(path.join(fixture.work, 'first.txt'), 'first\n')
		await exec('git', ['-C', fixture.work, 'add', 'first.txt'])
		await exec('git', ['-C', fixture.work, 'commit', '-q', '-m', 'first candidate'])
		const first = await git.readCommit('HEAD')
		await writeFile(path.join(fixture.work, 'second.txt'), 'second\n')
		await exec('git', ['-C', fixture.work, 'add', 'second.txt'])
		await exec('git', ['-C', fixture.work, 'commit', '-q', '-m', 'second candidate'])
		const candidate = await git.readCommit('HEAD')
		return {
			...fixture,
			git,
			base,
			first,
			candidate,
			request: {
				commit: first.sha,
				expectedBase: base.sha,
				destinationBranch: 'main',
				worktreePath: fixture.work,
			},
		}
	}

	test('publishes exact immutable C rather than current HEAD and verifies remote readback with normal pre-push hooks', async () => {
		const f = await publicationFixture()
		try {
			const marker = path.join(f.work, '.git', 'pre-push-observed')
			const hook = path.join(f.work, '.git', 'hooks', 'pre-push')
			await writeFile(hook, '#!/bin/sh\ncat > "$(git rev-parse --git-path pre-push-observed)"\n')
			await chmod(hook, 0o755)
			expect(await f.git.pushExactWithLease(f.request)).toEqual(f.first)
			expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
			expect(await readFile(marker, 'utf8')).toContain(f.first.sha)
			expect(await f.git.resolveRef('HEAD')).toBe(f.candidate.sha)
			expect(f.first.parents).toEqual([f.base.sha])
		} finally {
			await f.cleanup()
		}
	})

	test('refuses old-base drift even when ordinary fast-forward push would succeed', async () => {
		const f = await publicationFixture()
		try {
			await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.first.sha}:refs/heads/main`])
			await expect(f.git.pushExactWithLease({ ...f.request, commit: f.candidate.sha })).rejects.toThrow()
			expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
			// Both B and the advanced destination are ancestors of C. Ancestry
			// or ordinary push success alone cannot prove approved-base identity.
			expect(await f.git.isAncestor(f.base.sha, f.candidate.sha)).toBe(true)
			expect(await f.git.isAncestor(f.first.sha, f.candidate.sha)).toBe(true)
			await f.git.push('candidate:main')
			expect(await f.git.readRemoteBranch('main')).toBe(f.candidate.sha)
		} finally {
			await f.cleanup()
		}
	})

	test('refuses a history rewrite even with a matching explicit remote lease', async () => {
		const f = await publicationFixture()
		try {
			await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.candidate.sha}:refs/heads/main`])
			await expect(
				f.git.pushExactWithLease({ ...f.request, expectedBase: f.candidate.sha, commit: f.base.sha }),
			).rejects.toThrow()
			expect(await f.git.readRemoteBranch('main')).toBe(f.candidate.sha)
			expect(await f.git.readCommit('HEAD')).toEqual(f.candidate)
		} finally {
			await f.cleanup()
		}
	})

	test('fences destination advancement inside the normal pre-push hook after initial observation', async () => {
		const f = await publicationFixture()
		try {
			await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.first.sha}:refs/heads/preserved`])
			const hook = path.join(f.work, '.git', 'hooks', 'pre-push')
			await writeFile(
				hook,
				`#!/bin/sh\ngit --git-dir="$2" update-ref refs/heads/main ${f.first.sha} ${f.base.sha}\n`,
			)
			await chmod(hook, 0o755)
			await expect(f.git.pushExactWithLease({ ...f.request, commit: f.candidate.sha })).rejects.toThrow()
			expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
			expect(await f.git.readCommit('HEAD')).toEqual(f.candidate)
		} finally {
			await f.cleanup()
		}
	})

	test('successful push with a later destination advance is unknown readback, never exact publication success', async () => {
		const f = await publicationFixture()
		try {
			await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.candidate.sha}:refs/heads/preserved`])
			const hook = path.join(f.bare, 'hooks', 'post-receive')
			await writeFile(
				hook,
				`#!/bin/sh\nwhile read old new ref; do\n  if [ "$ref" = refs/heads/main ]; then\n    git update-ref refs/heads/main ${f.candidate.sha} "$new"\n  fi\ndone\n`,
			)
			await chmod(hook, 0o755)
			await expect(f.git.pushExactWithLease(f.request)).rejects.toThrow(/publication readback is unknown/)
			expect(await f.git.readRemoteBranch('main')).toBe(f.candidate.sha)
			expect(await f.git.isAncestor(f.first.sha, f.candidate.sha)).toBe(true)
		} finally {
			await f.cleanup()
		}
	})

	test('normal pre-push rejection leaves remote and local candidate unchanged', async () => {
		const f = await publicationFixture()
		try {
			const hook = path.join(f.work, '.git', 'hooks', 'pre-push')
			await writeFile(hook, '#!/bin/sh\nprintf "required hook refused\\n" >&2\nexit 1\n')
			await chmod(hook, 0o755)
			await expect(f.git.pushExactWithLease(f.request)).rejects.toThrow()
			expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
			expect(await f.git.readCommit('HEAD')).toEqual(f.candidate)
		} finally {
			await f.cleanup()
		}
	})

	test('refuses publication from a foreign repository before affecting either origin', async () => {
		const f = await publicationFixture()
		const foreign = await setupTestRepoWithBare({ prefix: 'trowel-foreign-publication-' })
		try {
			const foreignGit = createRepoGit(foreign.work)
			const foreignBase = await foreignGit.readCommit('HEAD')
			await expect(f.git.pushExactWithLease({ ...f.request, worktreePath: foreign.work })).rejects.toThrow(
				/different Git repository/,
			)
			expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
			expect(await foreignGit.readRemoteBranch('main')).toBe(foreignBase.sha)
		} finally {
			await foreign.cleanup()
			await f.cleanup()
		}
	})

	test('rejects nonliteral commit tokens and branch-stable mutation before publishing', async () => {
		const f = await publicationFixture()
		try {
			await expect(f.git.pushExactWithLease({ ...f.request, commit: 'HEAD' })).rejects.toThrow(
				/Invalid exact Git publication/,
			)
			expect(Object.hasOwn(branchStableGitOps(f.git), 'pushExactWithLease')).toBe(false)
			expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
		} finally {
			await f.cleanup()
		}
	})

	test('read-only controller freshly observes ref and remote advancement in one invocation', async () => {
		const f = await publicationFixture(),
			{ withGitReadController } = await import('./git-read-controller.ts')
		try {
			await withGitReadController(async () => {
				expect(await f.git.readCommit('main')).toEqual(f.base)
				expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
				const refs = await f.git.readRefInventory()
				await f.git.updateBranchExact('main', f.first.sha, f.base.sha)
				await f.git.pushExactWithLease(f.request)
				expect(await f.git.readCommit('main')).toEqual(f.first)
				expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
				expect(await f.git.readRefInventory()).not.toEqual(refs)
				expect((await f.git.readRefInventory()).find((r) => r.ref === 'refs/heads/main')?.sha).toBe(f.first.sha)
			})
		} finally {
			await f.cleanup()
		}
	})

	test('read-only controller preserves literal refs, remote failure and foreign workspace refusals', async () => {
		const f = await publicationFixture(),
			foreign = await setupTestRepoWithBare({ prefix: 'trowel-reader-foreign-' }),
			{ withGitReadController } = await import('./git-read-controller.ts')
		try {
			await withGitReadController(async () => {
				expect(await f.git.readRemoteBranch('absent')).toBeNull()
				await expect(f.git.readRemoteBranch('bad..branch')).rejects.toThrow()
				await expect(f.git.readCommit('--help')).rejects.toThrow()
				await expect(f.git.assertWorkspaceOwnership(foreign.work)).rejects.toThrow('different Git repository')
				await exec('git', ['-C', f.work, 'remote', 'set-url', 'origin', path.join(f.work, 'not-a-remote')])
				await expect(f.git.readRemoteBranch('main')).rejects.toThrow()
				expect(await f.git.readCommit('main')).toEqual(f.base)
			})
		} finally {
			await foreign.cleanup()
			await f.cleanup()
		}
	})

	test('distinguishes exact branch absence from failed remote observation', async () => {
		const f = await publicationFixture()
		try {
			expect(await f.git.readRemoteBranch('absent')).toBeNull()
			await exec('git', ['-C', f.work, 'remote', 'set-url', 'origin', path.join(f.work, 'not-a-remote')])
			await expect(f.git.readRemoteBranch('main')).rejects.toThrow()
		} finally {
			await f.cleanup()
		}
	})
})

describe('GitOps assembled method contract (real Git, no publication)', () => {
	async function assemblyFixture() {
		const fixture = await setupTestRepo({ prefix: 'trowel-assembly-' })
		const git = createRepoGit(fixture.root)
		const base = await git.readCommit('HEAD')
		await exec('git', ['-C', fixture.root, 'checkout', '-q', '-b', 'source'])
		await writeFile(path.join(fixture.root, 'feature.txt'), 'feature\n')
		await exec('git', ['-C', fixture.root, 'add', 'feature.txt'])
		await exec('git', ['-C', fixture.root, 'commit', '-q', '-m', 'source feature'])
		const source = await git.readCommit('HEAD')
		const workspace = path.join(fixture.root, 'assembled')
		await git.worktreeAdd(workspace, base.sha)
		return { ...fixture, git, base, source, workspace }
	}

	test.each(['merge', 'squash', 'rebase'] as const)(
		'assembles %s with immutable source/base/recipe/tree and normal hooks without changing source refs',
		async (method) => {
			const f = await assemblyFixture()
			try {
				const hook = path.join(f.root, '.git', 'hooks', method === 'merge' ? 'pre-merge-commit' : 'pre-commit')
				await writeFile(
					hook,
					'#!/bin/sh\nprintf "normal assembly hook\\n" >> "$(git rev-parse --git-path assembly-hooks)"\n',
				)
				await chmod(hook, 0o755)
				const result = await f.git.assembleIntegration({
					source: f.source.sha,
					base: f.base.sha,
					method,
					worktreePath: f.workspace,
				})
				expect(result.outcome).toBe('assembled')
				expect(result.source).toEqual(f.source)
				expect(result.base).toEqual(f.base)
				expect(result.tree).toBe(f.source.tree)
				expect(result.recipe).toEqual({
					kind: method === 'rebase' ? 'cherry-pick' : method,
					commits: [f.source.sha],
				})
				expect(result.commit.parents).toEqual(method === 'merge' ? [f.base.sha, f.source.sha] : [f.base.sha])
				expect(await f.git.readCommit('refs/heads/source')).toEqual(f.source)
				expect(await f.git.resolveRef('HEAD')).toBe(f.source.sha)
				expect(await readFile(path.join(f.workspace, 'feature.txt'), 'utf8')).toBe('feature\n')
				const marker = (
					await exec('git', ['-C', f.workspace, 'rev-parse', '--git-path', 'assembly-hooks'])
				).stdout.trim()
				expect(await readFile(path.resolve(f.workspace, marker), 'utf8')).toContain('normal assembly hook')
			} finally {
				await f.cleanup()
			}
		},
	)

	test('no-diff preserves exact base and source history without a synthetic merge or commit', async () => {
		const f = await assemblyFixture()
		try {
			await f.git.worktreeAdd(path.join(f.root, 'no-diff'), f.source.sha)
			const result = await f.git.assembleIntegration({
				source: f.source.sha,
				base: f.source.sha,
				method: 'merge',
				worktreePath: path.join(f.root, 'no-diff'),
			})
			expect(result.outcome).toBe('no-diff')
			expect(result.commit).toEqual(f.source)
			expect(await f.git.readCommit('HEAD', path.join(f.root, 'no-diff'))).toEqual(f.source)
		} finally {
			await f.cleanup()
		}
	})

	test('net-zero source commits are a no-diff outcome without inventing an integration commit', async () => {
		const f = await assemblyFixture()
		try {
			await exec('git', ['-C', f.root, 'rm', 'feature.txt'])
			await exec('git', ['-C', f.root, 'commit', '-q', '-m', 'remove source feature'])
			const source = await f.git.readCommit('HEAD')
			expect(source.sha).not.toBe(f.base.sha)
			const result = await f.git.assembleIntegration({
				source: source.sha,
				base: f.base.sha,
				method: 'squash',
				worktreePath: f.workspace,
			})
			expect(result.outcome).toBe('no-diff')
			expect(result.source).toEqual(source)
			expect(result.commit).toEqual(f.base)
			expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
		} finally {
			await f.cleanup()
		}
	})

	test('attached workspace is refused without switching the user checkout', async () => {
		const f = await assemblyFixture()
		try {
			await exec('git', ['-C', f.workspace, 'checkout', '-q', '-b', 'attached'])
			await expect(
				f.git.assembleIntegration({
					source: f.source.sha,
					base: f.base.sha,
					method: 'merge',
					worktreePath: f.workspace,
				}),
			).rejects.toThrow(/operation-owned detached workspace/)
			expect((await exec('git', ['-C', f.workspace, 'branch', '--show-current'])).stdout.trim()).toBe('attached')
			expect(await f.git.currentBranch()).toBe('source')
			expect(await f.git.readCommit('HEAD')).toEqual(f.source)
		} finally {
			await f.cleanup()
		}
	})

	test('successful merge hook changing the assembled index preserves but refuses the changed candidate', async () => {
		const f = await assemblyFixture()
		try {
			const hook = path.join(f.root, '.git', 'hooks', 'pre-merge-commit')
			await writeFile(
				hook,
				'#!/bin/sh\nprintf "hook source mutation\\n" > hook-mutation.txt\ngit add hook-mutation.txt\n',
			)
			await chmod(hook, 0o755)
			await expect(
				f.git.assembleIntegration({
					source: f.source.sha,
					base: f.base.sha,
					method: 'merge',
					worktreePath: f.workspace,
				}),
			).rejects.toThrow(/Assembled tree changed/)
			expect(await readFile(path.join(f.workspace, 'hook-mutation.txt'), 'utf8')).toBe('hook source mutation\n')
			expect((await exec('git', ['-C', f.workspace, 'write-tree'])).stdout.trim()).not.toBe(f.source.tree)
			expect(await f.git.statusShortIn(f.workspace)).toContain('hook-mutation.txt')
			expect(await f.git.readCommit('refs/heads/source')).toEqual(f.source)
		} finally {
			await f.cleanup()
		}
	})

	test('conflicting B/H assembly refuses before checkout mutation and preserves both refs', async () => {
		const f = await assemblyFixture()
		try {
			await writeFile(path.join(f.root, 'README.md'), 'source\n')
			await exec('git', ['-C', f.root, 'commit', '-q', '-am', 'source readme'])
			const source = await f.git.readCommit('HEAD')
			await writeFile(path.join(f.workspace, 'README.md'), 'destination\n')
			await exec('git', ['-C', f.workspace, 'commit', '-q', '-am', 'destination readme'])
			const base = await f.git.readCommit('HEAD', f.workspace)
			await expect(
				f.git.assembleIntegration({
					source: source.sha,
					base: base.sha,
					method: 'merge',
					worktreePath: f.workspace,
				}),
			).rejects.toThrow()
			expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(base)
			expect(await readFile(path.join(f.workspace, 'README.md'), 'utf8')).toBe('destination\n')
			expect(await f.git.isWorkingTreeCleanIn(f.workspace)).toBe(true)
			expect(await f.git.readCommit('refs/heads/source')).toEqual(source)
		} finally {
			await f.cleanup()
		}
	})

	test('dirty workspace is held with bytes/HEAD intact before assembly', async () => {
		const f = await assemblyFixture()
		try {
			await writeFile(path.join(f.workspace, 'README.md'), 'unfinished user work\n')
			await expect(
				f.git.assembleIntegration({
					source: f.source.sha,
					base: f.base.sha,
					method: 'merge',
					worktreePath: f.workspace,
				}),
			).rejects.toThrow(/must be clean/)
			expect(await readFile(path.join(f.workspace, 'README.md'), 'utf8')).toBe('unfinished user work\n')
			expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
		} finally {
			await f.cleanup()
		}
	})

	test('normal merge-hook failure preserves staged candidate and MERGE_HEAD instead of abort/reset', async () => {
		const f = await assemblyFixture()
		try {
			const hook = path.join(f.root, '.git', 'hooks', 'pre-merge-commit')
			await writeFile(hook, '#!/bin/sh\nexit 1\n')
			await chmod(hook, 0o755)
			await expect(
				f.git.assembleIntegration({
					source: f.source.sha,
					base: f.base.sha,
					method: 'merge',
					worktreePath: f.workspace,
				}),
			).rejects.toThrow()
			expect(await f.git.resolveRef('MERGE_HEAD', f.workspace)).toBe(f.source.sha)
			expect(await readFile(path.join(f.workspace, 'feature.txt'), 'utf8')).toBe('feature\n')
			expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
			expect(await f.git.isWorkingTreeCleanIn(f.workspace)).toBe(false)
		} finally {
			await f.cleanup()
		}
	})

	test('nonlinear replay with merge-only resolution content holds rebase before rewriting any history', async () => {
		const f = await assemblyFixture()
		try {
			await exec('git', ['-C', f.root, 'checkout', '-q', '-b', 'side', f.base.sha])
			await writeFile(path.join(f.root, 'side.txt'), 'side\n')
			await exec('git', ['-C', f.root, 'add', 'side.txt'])
			await exec('git', ['-C', f.root, 'commit', '-q', '-m', 'side'])
			await exec('git', ['-C', f.root, 'checkout', '-q', 'source'])
			await exec('git', ['-C', f.root, 'merge', '--no-ff', '--no-commit', 'side'])
			await writeFile(path.join(f.root, 'merge-only.txt'), 'merge resolution content\n')
			await exec('git', ['-C', f.root, 'add', 'merge-only.txt'])
			await exec('git', ['-C', f.root, 'commit', '-q', '-m', 'merge with resolution'])
			const source = await f.git.readCommit('HEAD')
			await expect(
				f.git.assembleIntegration({
					source: source.sha,
					base: f.base.sha,
					method: 'rebase',
					worktreePath: f.workspace,
				}),
			).rejects.toThrow(/unsupported nonlinear replay topology/)
			expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
			expect(await f.git.readCommit('refs/heads/source')).toEqual(source)
			expect(await readFile(path.join(f.root, 'merge-only.txt'), 'utf8')).toBe('merge resolution content\n')
		} finally {
			await f.cleanup()
		}
	})
})

describe('GitOps worktree primitives (real git on tmp repos)', () => {
	let repo: string
	let git: GitOps
	let cleanupRepo: () => Promise<void>

	beforeEach(async () => {
		const r = await setupTestRepo({ prefix: 'trowel-gitops-', branches: ['feature'] })
		repo = r.root
		cleanupRepo = r.cleanup
		git = createRepoGit(repo)
	})
	afterEach(async () => {
		if (cleanupRepo) await cleanupRepo()
	})

	test('worktreeAdd checks out the branch at a new worktree path', async () => {
		const wtPath = path.join(repo, '.trowel-wt-test')
		await git.worktreeAdd(wtPath, 'feature')
		const s = await stat(path.join(wtPath, 'README.md'))
		expect(s.isFile()).toBe(true)
		const branch = (await exec('git', ['-C', wtPath, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
		expect(branch).toBe('feature')
	})

	test('worktreeAddNewBranch creates a new branch from a base ref', async () => {
		const wtPath = path.join(repo, '.trowel-new-branch-test')
		await git.worktreeAddNewBranch(wtPath, 'lane-1-test', 'HEAD')
		const branch = (await exec('git', ['-C', wtPath, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
		expect(branch).toBe('lane-1-test')
	})

	test('isWorkingTreeCleanIn and statusShortIn inspect arbitrary worktrees', async () => {
		const wtPath = path.join(repo, '.trowel-clean-test')
		await git.worktreeAddNewBranch(wtPath, 'lane-2-test', 'HEAD')
		expect(await git.isWorkingTreeCleanIn(wtPath)).toBe(true)
		await writeFile(path.join(wtPath, 'dirty.txt'), 'dirty\n')
		expect(await git.isWorkingTreeCleanIn(wtPath)).toBe(false)
		expect(await git.statusShortIn(wtPath)).toContain('dirty.txt')
	})

	test('isAncestor reports local ancestry', async () => {
		await exec('git', ['-C', repo, 'checkout', '-q', 'feature'])
		await writeFile(path.join(repo, 'feature.txt'), 'feature\n')
		await exec('git', ['-C', repo, 'add', 'feature.txt'])
		await exec('git', ['-C', repo, 'commit', '-q', '-m', 'advance feature'])
		expect(await git.isAncestor('main', 'feature')).toBe(true)
		expect(await git.isAncestor('feature', 'main')).toBe(false)
	})

	test('nonMergeCommitSubjects lists branch commit subjects without merge commits', async () => {
		await exec('git', ['-C', repo, 'checkout', '-q', '-b', 'lane-1'])
		await writeFile(path.join(repo, 'lane.txt'), 'one\n')
		await exec('git', ['-C', repo, 'add', 'lane.txt'])
		await exec('git', ['-C', repo, 'commit', '-q', '-m', 'lane chunk one'])
		await exec('git', ['-C', repo, 'checkout', '-q', 'main'])
		await writeFile(path.join(repo, 'main.txt'), 'main\n')
		await exec('git', ['-C', repo, 'add', 'main.txt'])
		await exec('git', ['-C', repo, 'commit', '-q', '-m', 'main update'])
		await exec('git', ['-C', repo, 'checkout', '-q', 'lane-1'])
		await exec('git', ['-C', repo, 'merge', '--no-ff', '-q', 'main', '-m', 'merge main into lane'])
		await writeFile(path.join(repo, 'lane.txt'), 'one\ntwo\n')
		await exec('git', ['-C', repo, 'commit', '-q', '-am', 'lane chunk two'])

		expect(await git.nonMergeCommitSubjects('main', 'lane-1')).toEqual(['lane chunk two', 'lane chunk one'])
	})

	test('mergeConflictPreflight reports clean branch merges without mutating the worktree', async () => {
		await exec('git', ['-C', repo, 'checkout', '-q', '-b', 'clean-source'])
		await writeFile(path.join(repo, 'clean.txt'), 'clean\n')
		await exec('git', ['-C', repo, 'add', 'clean.txt'])
		await exec('git', ['-C', repo, 'commit', '-q', '-m', 'clean source'])
		await exec('git', ['-C', repo, 'checkout', '-q', 'main'])

		expect(await git.mergeConflictPreflight('main', 'clean-source')).toEqual({ ok: true })
		expect((await exec('git', ['-C', repo, 'status', '--short'])).stdout).toBe('')
	})

	test('mergeConflictPreflight returns conflicting paths without mutating the worktree', async () => {
		await exec('git', ['-C', repo, 'checkout', '-q', '-b', 'conflict-source'])
		await writeFile(path.join(repo, 'README.md'), 'source\n')
		await exec('git', ['-C', repo, 'commit', '-am', 'source edit', '-q'])
		await exec('git', ['-C', repo, 'checkout', '-q', 'main'])
		await writeFile(path.join(repo, 'README.md'), 'destination\n')
		await exec('git', ['-C', repo, 'commit', '-am', 'destination edit', '-q'])

		const preflight = await git.mergeConflictPreflight('main', 'conflict-source')

		expect(preflight).toMatchObject({ ok: false, files: ['README.md'] })
		if (!preflight.ok) expect(preflight.messages).toContain('CONFLICT')
		expect((await exec('git', ['-C', repo, 'status', '--short'])).stdout).toBe('')
	})

	test('worktreeList includes the primary repo and any added worktrees', async () => {
		const wtPath = path.join(repo, '.trowel-wt-test')
		await git.worktreeAdd(wtPath, 'feature')
		const list = await git.worktreeList()
		const primary = list.find((w) => w.path === repo)
		const added = list.find((w) => w.path === wtPath)
		expect(primary?.branch).toBe('main')
		expect(added?.branch).toBe('feature')
		expect(added?.head).toMatch(/^[0-9a-f]{40}$/)
	})

	test('worktreeRemove removes a clean worktree without --force', async () => {
		const wtPath = path.join(repo, '.trowel-wt-test')
		await git.worktreeAdd(wtPath, 'feature')
		await git.worktreeRemove(wtPath)
		const list = await git.worktreeList()
		expect(list.find((w) => w.path === wtPath)).toBeUndefined()
	})

	test('worktreeRemove with force removes a dirty worktree', async () => {
		const wtPath = path.join(repo, '.trowel-wt-test')
		await git.worktreeAdd(wtPath, 'feature')
		await writeFile(path.join(wtPath, 'README.md'), 'dirty\n')
		await git.worktreeRemove(wtPath, { force: true })
		const list = await git.worktreeList()
		expect(list.find((w) => w.path === wtPath)).toBeUndefined()
	})

	test('restoreAll discards staged and unstaged changes inside a worktree', async () => {
		const wtPath = path.join(repo, '.trowel-wt-test')
		await git.worktreeAdd(wtPath, 'feature')
		await writeFile(path.join(wtPath, 'README.md'), 'unstaged\n')
		await writeFile(path.join(wtPath, 'staged.txt'), 'staged\n')
		await exec('git', ['-C', wtPath, 'add', 'staged.txt'])
		await git.restoreAll(wtPath)
		const readme = await readFile(path.join(wtPath, 'README.md'), 'utf8')
		expect(readme).toBe('x\n')
		// `restore --staged --worktree` unstages and resets tracked files; the new untracked staged.txt
		// remains because it was never tracked. cleanUntracked handles that case (next test).
	})

	test('cleanUntracked removes untracked files and directories but preserves gitignored', async () => {
		const wtPath = path.join(repo, '.trowel-wt-test')
		await git.worktreeAdd(wtPath, 'feature')
		await writeFile(path.join(wtPath, '.gitignore'), 'keep-me/\n')
		await mkdir(path.join(wtPath, 'keep-me'), { recursive: true })
		await writeFile(path.join(wtPath, 'keep-me', 'a.txt'), 'gitignored\n')
		await writeFile(path.join(wtPath, 'untracked.txt'), 'untracked\n')
		await git.cleanUntracked(wtPath)
		const keptStat = await stat(path.join(wtPath, 'keep-me', 'a.txt'))
		expect(keptStat.isFile()).toBe(true)
		await expect(stat(path.join(wtPath, 'untracked.txt'))).rejects.toThrow()
	})
})
