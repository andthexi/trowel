import { describe, test, expect } from 'vitest'

const { setupTestRepo } = await import('./git-repo.ts')
const { createRepoGit, observeGitSourceState } = await import('../utils/git-ops.ts')
const { writeFile, mkdir, readFile, stat, rename } = await import('node:fs/promises')
const path = await import('node:path')
const { exec } = await import('../utils/shell.ts')

describe('GitOps source observation (real temporary repositories)', () => {
	test('records HEAD/index/tracked edits/new source/ignored inputs and writer commits without cleanup', async () => {
		const repo = await setupTestRepo({ prefix: 'trowel-source-observation-' })
		try {
			const git = createRepoGit(repo.root)
			const before = await git.observeSourceState!(repo.root)
			await writeFile(path.join(repo.root, 'README.md'), 'manual dirty\n')
			await mkdir(path.join(repo.root, 'new source'), { recursive: true })
			await writeFile(path.join(repo.root, 'new source', 'file.ts'), 'export const source = true\n')
			await writeFile(path.join(repo.root, '.gitignore'), 'ignored-input/\n')
			await mkdir(path.join(repo.root, 'ignored-input'), { recursive: true })
			await writeFile(path.join(repo.root, 'ignored-input', 'user.txt'), 'user data\n')
			const dirty = await git.observeSourceState!(repo.root)
			expect(dirty.dirtyPaths).toContain('README.md')
			expect(dirty.dirtyPaths).toContain('new source/file.ts')
			expect(dirty.tracked.map((file) => file.path)).toContain('README.md')
			expect(dirty.untracked.map((file) => file.path)).toContain('new source/file.ts')
			expect(dirty.ignored).toContain('ignored-input/user.txt')
			await exec('git', ['-C', repo.root, 'add', 'README.md', '.gitignore'])
			await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'writer candidate'])
			const committed = await observeGitSourceState(repo.root)
			expect(committed.head).not.toBe(before.head)
			expect(committed.refsSha256).not.toBe(before.refsSha256)
			expect(committed.dirtyPaths).toContain('new source/file.ts')
			expect(await readFile(path.join(repo.root, 'README.md'), 'utf8')).toBe('manual dirty\n')
			expect(await readFile(path.join(repo.root, 'ignored-input', 'user.txt'), 'utf8')).toBe('user data\n')
		} finally {
			await repo.cleanup()
		}
	})

	test('only excludes execution transport pre-registered with exact path and identity', async () => {
		const repo = await setupTestRepo({ prefix: 'trowel-source-exemption-' })
		try {
			const transport = path.join(repo.root, '.trowel', 'executions', 'exec-id', 'turn-out-id.json')
			await mkdir(path.dirname(transport), { recursive: true })
			await writeFile(transport, 'owned')
			const info = await stat(transport)
			const receipt = { path: transport, executionId: 'exec-id', identity: { dev: info.dev, ino: info.ino } }
			const observed = await observeGitSourceState(repo.root, [receipt])
			expect(observed.untracked.some((file) => file.path === path.relative(repo.root, transport))).toBe(false)
			const replacement = path.join(path.dirname(transport), 'manual-replacement.json')
			await writeFile(replacement, 'manual')
			await rename(replacement, transport)
			const replacementObservation = await observeGitSourceState(repo.root, [receipt])
			expect(replacementObservation.dirtyPaths).toContain(path.relative(repo.root, transport))
			expect(replacementObservation.transportExemptions).toEqual([])
			expect(await readFile(transport, 'utf8')).toBe('manual')
		} finally {
			await repo.cleanup()
		}
	})

	test('keeps NUL-delimited paths intact and reports both sides of a staged rename', async () => {
		const repo = await setupTestRepo({ prefix: 'trowel-source-porcelain-' })
		try {
			const git = createRepoGit(repo.root)
			const renamedPath = path.join(repo.root, 'renamed name\nwith newline.txt')
			await rename(path.join(repo.root, 'README.md'), renamedPath)
			await exec('git', ['-C', repo.root, 'add', '-A'])
			const observation = await git.observeSourceState!(repo.root)
			expect(observation.dirtyPaths).toContain('README.md')
			expect(observation.dirtyPaths).toContain('renamed name\nwith newline.txt')
			expect(observation.tracked.map((file) => file.path)).toContain('renamed name\nwith newline.txt')
		} finally {
			await repo.cleanup()
		}
	})

	test('does not permit an exact-path transport exemption for a tracked file', async () => {
		const repo = await setupTestRepo({ prefix: 'trowel-source-tracked-exemption-' })
		try {
			const trackedPath = path.join(repo.root, 'README.md')
			const info = await stat(trackedPath)
			await expect(
				observeGitSourceState(repo.root, [
					{ path: trackedPath, executionId: 'exec-id', identity: { dev: info.dev, ino: info.ino } },
				]),
			).rejects.toThrow(/Tracked source cannot be exempted/)
		} finally {
			await repo.cleanup()
		}
	})
})
