import { randomUUID } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { describe, expect, test } from 'vitest'

import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { setupTestRepo, setupTestRepoWithBare } from './git-repo.ts'

describe('S7 immutable Git object and assembly boundary', () => {
	test('single-call immutable commit observation retains commit peeling and literal token refusal', async () => {
		const f = await setupTestRepo({ prefix: 'trowel-commit-observation-' })
		try {
			const git = createRepoGit(f.root),
				expected = await git.readCommit('HEAD'),
				refs = await git.readRefInventory()
			await exec('git', ['-C', f.root, 'tag', '-a', 'annotated', '-m', 'immutable alias'])
			expect(await git.readCommit('annotated')).toEqual(expected)
			expect(await git.readCommit(expected.sha)).toEqual(expected)
			expect(await git.readCommit('refs/heads/main')).toEqual(expected)
			const blob = (await exec('git', ['-C', f.root, 'rev-parse', 'HEAD:README.md'])).stdout.trim()
			await expect(git.readCommit(blob)).rejects.toThrow()
			await expect(git.readCommit('--all')).rejects.toThrow()
			await expect(git.readCommit('missing-ref')).rejects.toThrow()
			expect((await git.readRefInventory()).filter((r) => r.ref !== 'refs/tags/annotated')).toEqual(refs)
		} finally {
			await f.cleanup()
		}
	})
	test('lightweight internal assembly entry rejects malformed request without Git or output mutation', async () => {
		const f = await setupTestRepo({ prefix: 'trowel-assembly-entry-' })
		try {
			const outputPath = path.join(f.root, 'output.json'),
				original = JSON.stringify({ executionId: randomUUID() })
			await writeFile(outputPath, original)
			const git = createRepoGit(f.root),
				refs = await git.readRefInventory()
			await expect(
				exec(process.execPath, [
					'--import',
					fileURLToPath(import.meta.resolve('tsx')),
					fileURLToPath(import.meta.resolve('../utils/git-ops.ts')),
					'--internal-host-assembly',
					outputPath,
					JSON.stringify({ worktreePath: f.root, source: 'invalid' }),
				]),
			).rejects.toThrow()
			expect(await readFile(outputPath, 'utf8')).toBe(original)
			expect(await git.readRefInventory()).toEqual(refs)
		} finally {
			await f.cleanup()
		}
	})
	test('provider-only immutable commit is retrieved without updating refs or changing the checkout', async () => {
		const f = await setupTestRepoWithBare({ prefix: 'trowel-provider-object-' })
		try {
			const git = createRepoGit(f.work),
				base = await git.readCommit('HEAD'),
				refs = await git.readRefInventory()
			await exec('git', ['--git-dir', f.bare, 'config', 'user.name', 'Provider'])
			await exec('git', ['--git-dir', f.bare, 'config', 'user.email', 'provider@example.test'])
			const remote = (
				await exec('git', [
					'--git-dir',
					f.bare,
					'commit-tree',
					base.tree,
					'-p',
					base.sha,
					'-m',
					'provider-only metadata',
				])
			).stdout.trim()
			await exec('git', ['--git-dir', f.bare, 'update-ref', 'refs/heads/provider-landed', remote])
			await expect(git.readCommit(remote)).rejects.toThrow()
			expect(await git.fetchCommit(remote)).toMatchObject({ sha: remote, tree: base.tree, parents: [base.sha] })
			expect(await git.readRefInventory()).toEqual(refs)
			expect(await git.currentBranch()).toBe('main')
		} finally {
			await f.cleanup()
		}
	})
})

describe('S7 scoped stash Git handoff', () => {
	test('literal scoped stage/untracked paths preserve unrelated work and exact stash identity through apply', async () => {
		const f = await setupTestRepo({ prefix: 'trowel-scoped-stash-' })
		try {
			const git = createRepoGit(f.root),
				name = 'file [literal] with spaces.txt'
			await writeFile(path.join(f.root, name), 'staged\n')
			await exec('git', ['-C', f.root, 'add', '--', name])
			await writeFile(path.join(f.root, 'README.md'), 'unrelated\n')
			const stash = await git.stashScoped([name])
			expect(stash).toMatch(/^[0-9a-f]{40}$/)
			expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('unrelated\n')
			await expect(readFile(path.join(f.root, name))).rejects.toThrow()
			await git.applyScopedStash(stash!)
			expect(await readFile(path.join(f.root, name), 'utf8')).toBe('staged\n')
			expect(await git.resolveRef('refs/stash')).toBe(stash)
			expect((await exec('git', ['-C', f.root, 'diff', '--cached', '--name-only'])).stdout).toContain(name)
			expect(await git.stashScoped([])).toBeNull()
			await expect(git.stashScoped(['../foreign'])).rejects.toThrow()
		} finally {
			await f.cleanup()
		}
	})

	test('successful untracked literal-path stash/apply preserves original stash and unrelated bytes', async () => {
		const f = await setupTestRepo({ prefix: 'trowel-untracked-stash-' })
		try {
			const git = createRepoGit(f.root),
				name = 'untracked [literal] with spaces.txt'
			await writeFile(path.join(f.root, name), 'untracked original\n')
			await writeFile(path.join(f.root, 'README.md'), 'unrelated dirty\n')
			const stash = await git.stashScoped([name])
			await expect(readFile(path.join(f.root, name))).rejects.toThrow()
			await git.applyScopedStash(stash!)
			expect(await readFile(path.join(f.root, name), 'utf8')).toBe('untracked original\n')
			expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('unrelated dirty\n')
			expect(await git.resolveRef('refs/stash')).toBe(stash)
		} finally {
			await f.cleanup()
		}
	})
	test('index lock failure preserves bytes and prior stash rather than cleaning on refusal', async () => {
		const f = await setupTestRepo({ prefix: 'trowel-stash-stage-fail-' })
		try {
			const git = createRepoGit(f.root)
			await writeFile(path.join(f.root, 'prior.txt'), 'prior\n')
			const prior = await git.stashScoped(['prior.txt'])
			await writeFile(path.join(f.root, 'README.md'), 'selected dirty\n')
			const status = await git.statusShort()
			await writeFile(path.join(f.root, '.git', 'index.lock'), 'owned fixture lock\n')
			await expect(git.stashScoped(['README.md'])).rejects.toThrow()
			expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('selected dirty\n')
			expect(await git.resolveRef('refs/stash')).toBe(prior)
			expect(await git.statusShort()).toBe(status)
		} finally {
			await f.cleanup()
		}
	})
	test('stash collision refuses without dropping original stash or overwriting manual untracked bytes', async () => {
		const f = await setupTestRepo({ prefix: 'trowel-stash-collision-' })
		try {
			const git = createRepoGit(f.root),
				name = `untracked-${randomUUID()}.txt`
			await writeFile(path.join(f.root, name), 'original\n')
			const stash = await git.stashScoped([name])
			await writeFile(path.join(f.root, name), 'manual collision\n')
			await expect(git.applyScopedStash(stash!)).rejects.toThrow()
			expect(await readFile(path.join(f.root, name), 'utf8')).toBe('manual collision\n')
			expect(await git.resolveRef('refs/stash')).toBe(stash)
		} finally {
			await f.cleanup()
		}
	})
})
