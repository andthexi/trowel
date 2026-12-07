import { writeFile } from 'node:fs/promises'
import path from 'node:path'

import { expect, test } from 'vitest'

import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from './git-ops.ts'
import { readControlledGit, withGitReadController } from './git-read-controller.ts'
import { readGitSourceMetadata } from './git-source-metadata.ts'

// The standalone path uses separate OS pipes; it is the byte-level oracle.
test('invocation read-only controller preserves fresh metadata, ref and worktree bytes across source changes', async () => {
	const repo = await setupTestRepo({ prefix: 'git-read-controller-' })
	try {
		const git = createRepoGit(repo.root),
			expected = await readGitSourceMetadata(repo.root)
		const worktrees = await git.worktreeList(),
			head = await git.resolveRef('HEAD')
		await withGitReadController(async () => {
			expect(await readGitSourceMetadata(repo.root)).toEqual(expected)
			expect(await git.worktreeList()).toEqual(worktrees)
			expect(await git.resolveRef('HEAD')).toBe(head)
			await writeFile(path.join(repo.root, 'new\tfile\nname'), 'fresh input\n')
			const next = await readGitSourceMetadata(repo.root)
			expect(next[2]).not.toEqual(expected[2])
			expect(next[5]!.toString()).toBe('new\tfile\nname\0')
			await withGitReadController(async () => {
				expect(await git.resolveRef('HEAD')).toBe(head)
			})
			await expect(readGitSourceMetadata(path.join(repo.root, 'absent'))).rejects.toThrow()
			expect(await git.resolveRef('HEAD')).toBe(head)
		})
		expect(readControlledGit({ kind: 'ref', cwd: repo.root, ref: 'HEAD' })).toBeNull()
	} finally {
		await repo.cleanup()
	}
})

test('controller joins physical requests before scope exit and refuses escaped work', async () => {
	const repo = await setupTestRepo({ prefix: 'git-read-controller-lifetime-' })
	try {
		let pending!: Promise<Buffer[]>
		let release!: () => void
		const released = new Promise<void>((resolve) => {
			release = resolve
		})
		let escaped!: Promise<Buffer[] | null>
		await withGitReadController(async () => {
			pending = readControlledGit({ kind: 'metadata', cwd: repo.root })!
			escaped = released.then(() => readControlledGit({ kind: 'metadata', cwd: repo.root }))
		})
		expect(await pending).toHaveLength(7)
		release()
		await expect(escaped).rejects.toThrow('invocation has ended')
		const callbackError = new Error('Callback refused')
		let failure: unknown
		try {
			await withGitReadController(async () => {
				await readControlledGit({ kind: 'ref', cwd: repo.root, ref: 'HEAD' })
				throw callbackError
			})
		} catch (error) {
			failure = error
		}
		expect(failure).toBe(callbackError)
	} finally {
		await repo.cleanup()
	}
})

test('metadata shell keeps quoted workspace paths literal and drains refusal before the next read', async () => {
	const repo = await setupTestRepo({ prefix: "git-controller-'quoted space-" })
	try {
		await writeFile(path.join(repo.root, 'literal;$(no-command)'), 'source\n')
		const expected = await readGitSourceMetadata(repo.root)
		await withGitReadController(async () => {
			expect(await readGitSourceMetadata(repo.root)).toEqual(expected)
			await expect(readGitSourceMetadata(path.join(repo.root, "missing ' ;"))).rejects.toThrow(
				'Git source observation failed',
			)
			expect(await readGitSourceMetadata(repo.root)).toEqual(expected)
		})
	} finally {
		await repo.cleanup()
	}
})
