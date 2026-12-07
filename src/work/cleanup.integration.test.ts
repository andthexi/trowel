import { rm } from 'node:fs/promises'
import path from 'node:path'

import { describe, test, expect, beforeEach, afterEach } from 'vitest'

import type { Slice } from '../storages/types.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import type { GitOps } from '../utils/git-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { cleanupChange, refuseCurrentCleanupBranch, type CleanupRuntime } from './cleanup.ts'

const { mkdir, mkdtemp, readFile, stat, writeFile } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')
const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')

function fakeSlice(id: string, title: string): Pick<Slice, 'id' | 'sliceBranch'> {
	return { id, sliceBranch: `42/${id}-${title.toLowerCase()}` }
}

type CleanupGitState = {
	current: string
	localBranches: Set<string>
	remoteBranches: Set<string>
	ahead: Map<string, number>
	worktrees: Array<{ path: string; branch: string | null; head: string }>
}

function fakeCleanupGit(state: CleanupGitState): { git: GitOps; calls: string[] } {
	const calls: string[] = []
	const git = noopGitOps({
		listLocalBranches: async () => [...state.localBranches],
		remoteBranchExists: async (branch) => {
			calls.push(`remoteBranchExists(${branch})`)
			return state.remoteBranches.has(branch)
		},
		fetch: async (branch) => {
			calls.push(`fetch(${branch})`)
		},
		commitsAhead: async (branch, base) => {
			calls.push(`commitsAhead(${branch},${base})`)
			return state.ahead.get(branch) ?? 0
		},
		currentBranch: async () => state.current,
		checkout: async (branch) => {
			calls.push(`checkout(${branch})`)
			state.current = branch
		},
		deleteBranch: async (branch) => {
			calls.push(`deleteBranch(${branch})`)
			state.localBranches.delete(branch)
		},
		worktreeList: async () => state.worktrees,
		worktreeRemove: async (worktreePath) => {
			calls.push(`worktreeRemove(${worktreePath})`)
			state.worktrees = state.worktrees.filter((wt) => wt.path !== worktreePath)
		},
		deleteRemoteBranch: async (branch) => {
			calls.push(`deleteRemoteBranch(${branch})`)
		},
	})
	return { git, calls }
}

function cleanupRt(projectRoot: string, git: GitOps, overrides: Partial<CleanupRuntime> = {}): CleanupRuntime {
	return {
		projectRoot,
		git,
		deleteBranchPolicy: 'never',
		interactive: true,
		confirm: async () => false,
		stdout: () => {},
		...overrides,
	}
}

describe('cleanupChange over registered Git worktrees and exact local refs', () => {
	let fixture: Awaited<ReturnType<typeof setupTestRepoWithBare>>
	let git: ReturnType<typeof createRepoGit>
	let owned: string, unrelated: string, log: string
	beforeEach(async () => {
		fixture = await setupTestRepoWithBare({ prefix: 'trowel-cleanup-native-' })
		git = createRepoGit(fixture.work)
		for (const branch of ['change-42-native', '42/s1-native', 'other-native']) {
			await exec('git', ['-C', fixture.work, 'branch', branch])
			await exec('git', ['-C', fixture.work, 'push', '-q', 'origin', branch])
		}
		owned = path.join(fixture.work, '.trowel/worktrees/changes/42/s1')
		unrelated = path.join(fixture.work, '.trowel/worktrees/changes/99/s1')
		await git.worktreeAdd(owned, '42/s1-native')
		await git.worktreeAdd(unrelated, 'other-native')
		await writeFile(path.join(unrelated, 'keep.txt'), 'unrelated user work\n')
		log = path.join(fixture.work, '.trowel/logs/42.log')
		await mkdir(path.dirname(log), { recursive: true })
		await writeFile(log, 'retained log\n')
	})
	afterEach(async () => {
		await fixture.cleanup()
	})

	test.each(['remove-owned', 'current-refusal', 'local-ahead'] as const)(
		'physical cleanup preserves Target, unrelated work and remote refs: %s',
		async (scenario) => {
			if (scenario === 'current-refusal') await git.checkout('change-42-native')
			if (scenario === 'local-ahead') {
				await writeFile(path.join(owned, 'ahead.txt'), 'local unpublished work\n')
				await exec('git', ['-C', owned, 'add', 'ahead.txt'])
				await exec('git', ['-C', owned, 'commit', '-q', '-m', 'unpublished work'])
			}
			const refs = await git.readRefInventory(),
				worktrees = await git.worktreeList(),
				remoteRefs = (await exec('git', ['--git-dir', fixture.bare, 'show-ref'])).stdout
			const action = cleanupChange({
				change: { id: '42', changeBranch: 'change-42-native' },
				slices: [
					{ id: 's1', sliceBranch: '42/s1-native' },
					{ id: 'target', sliceBranch: 'main' },
				],
				targetBranch: 'main',
				rt: cleanupRt(fixture.work, git, { deleteBranchPolicy: 'always' }),
			})
			if (scenario === 'current-refusal') {
				await expect(action).rejects.toThrow(/Switch branches first/)
				expect(await git.readRefInventory()).toEqual(refs)
				expect(await git.worktreeList()).toEqual(worktrees)
				expect((await stat(owned)).isDirectory()).toBe(true)
			} else {
				await action
				await expect(stat(owned)).rejects.toMatchObject({ code: 'ENOENT' })
				expect((await git.worktreeList()).some((item) => item.path === owned)).toBe(false)
				expect(await git.localBranchExists('change-42-native')).toBe(false)
				expect(await git.localBranchExists('42/s1-native')).toBe(scenario === 'local-ahead')
				if (scenario === 'local-ahead') {
					expect((await exec('git', ['-C', fixture.work, 'show', '42/s1-native:ahead.txt'])).stdout).toBe(
						'local unpublished work\n',
					)
					expect(await git.resolveRef('refs/heads/42/s1-native')).toBe(
						refs.find((r) => r.ref === 'refs/heads/42/s1-native')!.sha,
					)
				}
			}
			expect(await git.resolveRef('refs/heads/main')).toBe(refs.find((r) => r.ref === 'refs/heads/main')!.sha)
			expect((await git.worktreeList()).find((item) => item.path === unrelated)).toEqual(
				worktrees.find((item) => item.path === unrelated),
			)
			expect(await readFile(path.join(unrelated, 'keep.txt'), 'utf8')).toBe('unrelated user work\n')
			expect(await readFile(log, 'utf8')).toBe('retained log\n')
			expect((await exec('git', ['--git-dir', fixture.bare, 'show-ref'])).stdout).toBe(remoteRefs)
		},
	)
})

describe('cleanupChange', () => {
	let projectRoot: string

	beforeEach(async () => {
		projectRoot = await mkdtemp(path.join(tmpdir(), 'trowel-cleanup-'))
	})

	afterEach(async () => {
		await rm(projectRoot, { recursive: true, force: true })
	})

	test('removes all trowel-managed worktrees for a Change and keeps logs', async () => {
		const wtA = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '42', 'a')
		const wtB = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '42', 'b')
		const otherWt = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '99', 'a')
		const logFile = path.join(projectRoot, '.trowel', 'logs', '42.log')
		await mkdir(wtA, { recursive: true })
		await mkdir(wtB, { recursive: true })
		await mkdir(otherWt, { recursive: true })
		await mkdir(path.dirname(logFile), { recursive: true })
		await writeFile(logFile, 'keep me\n')
		const { git, calls } = fakeCleanupGit({
			current: 'main',
			localBranches: new Set(),
			remoteBranches: new Set(),
			ahead: new Map(),
			worktrees: [
				{ path: projectRoot, branch: 'main', head: '0' },
				{ path: wtA, branch: 'change-42/slice-s1-a', head: '1' },
				{ path: wtB, branch: 'change-42/slice-s2-b', head: '2' },
				{ path: otherWt, branch: 'change-99/slice-s1-a', head: '3' },
			],
		})

		await cleanupChange({
			change: { id: '42', changeBranch: 'change-42-x' },
			slices: [],
			targetBranch: 'main',
			rt: cleanupRt(projectRoot, git),
		})

		await expect(stat(path.join(projectRoot, '.trowel', 'worktrees', 'changes', '42'))).rejects.toThrow()
		expect((await stat(otherWt)).isDirectory()).toBe(true)
		expect(await readFile(logFile, 'utf8')).toBe('keep me\n')
		expect(calls).toContain(`worktreeRemove(${wtA})`)
		expect(calls).toContain(`worktreeRemove(${wtB})`)
	})

	test('does not refuse the current Target branch when Target is the only matching Cleanup branch', async () => {
		const localBranches = new Set(['main'])
		const { git } = fakeCleanupGit({
			current: 'main',
			localBranches,
			remoteBranches: new Set(),
			ahead: new Map(),
			worktrees: [],
		})

		await expect(
			refuseCurrentCleanupBranch({
				change: { id: '42', changeBranch: 'main' },
				slices: [{ id: 's1', sliceBranch: 'main' }],
				targetBranch: 'main',
				rt: { git, deleteBranchPolicy: 'always' },
			}),
		).resolves.toBeUndefined()
	})

	test('refuses before prompting when the current branch is a Cleanup candidate', async () => {
		const wt = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '42', 'a')
		await mkdir(wt, { recursive: true })
		const localBranches = new Set(['main', 'change-42-x'])
		const state = {
			current: 'change-42-x',
			localBranches,
			remoteBranches: new Set<string>(),
			ahead: new Map<string, number>(),
			worktrees: [{ path: wt, branch: 'change-42-x', head: '1' }],
		}
		const { git, calls } = fakeCleanupGit(state)
		const prompts: string[] = []

		await expect(
			cleanupChange({
				change: { id: '42', changeBranch: 'change-42-x' },
				slices: [],
				targetBranch: 'main',
				rt: cleanupRt(projectRoot, git, {
					deleteBranchPolicy: 'prompt',
					confirm: async (message) => {
						prompts.push(message)
						return true
					},
				}),
			}),
		).rejects.toThrow(/Switch branches first/)
		expect(prompts).toEqual([])
		expect(state.current).toBe('change-42-x')
		expect(calls.find((call) => call.startsWith('worktreeRemove'))).toBeUndefined()
		expect(calls.find((call) => call.startsWith('checkout'))).toBeUndefined()
		expect(calls.find((call) => call.startsWith('deleteBranch'))).toBeUndefined()
	})

	test('deletes non-current branches without checking out the Target branch', async () => {
		const localBranches = new Set(['main', 'change-42-x'])
		const { git, calls } = fakeCleanupGit({
			current: 'main',
			localBranches,
			remoteBranches: new Set(),
			ahead: new Map(),
			worktrees: [],
		})

		await cleanupChange({
			change: { id: '42', changeBranch: 'change-42-x' },
			slices: [],
			targetBranch: 'main',
			rt: cleanupRt(projectRoot, git, { deleteBranchPolicy: 'always' }),
		})

		expect(calls).toContain('deleteBranch(change-42-x)')
		expect(calls.find((call) => call.startsWith('checkout'))).toBeUndefined()
	})

	test('prompt policy asks once for the stored local branch set', async () => {
		const localBranches = new Set([
			'change-42-x',
			'42/s1-a',
			'42/s2-b',
			'42/stale-old-title',
			'change-42/slice-stale-old-title',
			'unrelated',
		])
		const { git, calls } = fakeCleanupGit({
			current: 'main',
			localBranches,
			remoteBranches: new Set(),
			ahead: new Map(),
			worktrees: [],
		})
		const prompts: string[] = []

		await cleanupChange({
			change: { id: '42', changeBranch: 'change-42-x' },
			slices: [fakeSlice('s1', 'A'), fakeSlice('s2', 'B')],
			targetBranch: 'main',
			rt: cleanupRt(projectRoot, git, {
				deleteBranchPolicy: 'prompt',
				confirm: async (message) => {
					prompts.push(message)
					return false
				},
			}),
		})

		expect(prompts).toHaveLength(1)
		expect(prompts[0]).toContain('change-42-x')
		expect(prompts[0]).toContain('42/s1-a')
		expect(prompts[0]).toContain('42/s2-b')
		expect(prompts[0]).not.toContain('42/stale-old-title')
		expect(prompts[0]).not.toContain('change-42/slice-stale-old-title')
		expect(prompts[0]).not.toContain('unrelated')
		expect(calls.find((call) => call.startsWith('deleteBranch'))).toBeUndefined()
	})

	test('non-interactive prompt skips branch deletion but still removes worktrees', async () => {
		const wt = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '42', 'a')
		await mkdir(wt, { recursive: true })
		const localBranches = new Set(['change-42-x'])
		const { git, calls } = fakeCleanupGit({
			current: 'main',
			localBranches,
			remoteBranches: new Set(),
			ahead: new Map(),
			worktrees: [{ path: wt, branch: 'change-42-x', head: '1' }],
		})
		let out = ''

		await cleanupChange({
			change: { id: '42', changeBranch: 'change-42-x' },
			slices: [],
			targetBranch: 'main',
			rt: cleanupRt(projectRoot, git, {
				deleteBranchPolicy: 'prompt',
				interactive: false,
				confirm: async () => {
					throw new Error('should not prompt')
				},
				stdout: (s) => {
					out += s
				},
			}),
		})

		await expect(stat(wt)).rejects.toThrow()
		expect(localBranches.has('change-42-x')).toBe(true)
		expect(calls.find((call) => call.startsWith('deleteBranch'))).toBeUndefined()
		expect(out).toContain('prompt policy requires an interactive terminal')
	})

	test('skips and reports local branches with commits not present on their remote counterpart', async () => {
		const changeBranch = 'change-42-x'
		const sliceBranch = '42/s1-a'
		const localBranches = new Set([changeBranch, sliceBranch])
		const { git, calls } = fakeCleanupGit({
			current: 'main',
			localBranches,
			remoteBranches: new Set([changeBranch, sliceBranch]),
			ahead: new Map([
				[changeBranch, 2],
				[sliceBranch, 0],
			]),
			worktrees: [],
		})
		let out = ''

		await cleanupChange({
			change: { id: '42', changeBranch },
			slices: [fakeSlice('s1', 'A')],
			targetBranch: 'main',
			rt: cleanupRt(projectRoot, git, {
				deleteBranchPolicy: 'always',
				stdout: (s) => {
					out += s
				},
			}),
		})

		expect(localBranches.has(changeBranch)).toBe(true)
		expect(localBranches.has(sliceBranch)).toBe(false)
		expect(out).toContain(`Skipped local branch '${changeBranch}'`)
		expect(out).toContain(`not present on origin/${changeBranch}`)
		expect(calls).toContain(`deleteBranch(${sliceBranch})`)
		expect(calls.find((call) => call.startsWith('deleteRemoteBranch'))).toBeUndefined()
	})
})
