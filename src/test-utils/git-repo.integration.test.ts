import { rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { describe, test, expect } from 'vitest'

import { setupTestRepo, setupTestRepoWithBare } from './git-repo.ts'
import { exec } from '../utils/shell.ts'

const { stat } = await import('node:fs/promises')

describe('setupTestRepo', () => {
	test('removes its owned temporary repo when Git bootstrap rejects before returning a cleanup handle', async () => {
		const { randomUUID } = await import('node:crypto')
		const { readdir } = await import('node:fs/promises')
		const prefix = `trowel-bootstrap-failure-${randomUUID()}-`
		try {
			await expect(setupTestRepo({ prefix, branches: ['invalid branch name'] })).rejects.toThrow()
			expect((await readdir(tmpdir())).filter((name) => name.startsWith(prefix))).toEqual([])
		} finally {
			// This test owns only the uniquely prefixed directories it requested.
			for (const name of (await readdir(tmpdir())).filter((name) => name.startsWith(prefix)))
				await rm(path.join(tmpdir(), name), { recursive: true, force: true })
		}
	})

	test('initialises a repo on main with one commit and a README', async () => {
		const repo = await setupTestRepo()
		try {
			const branch = (await exec('git', ['-C', repo.root, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
			expect(branch).toBe('main')
			const log = (await exec('git', ['-C', repo.root, 'log', '--oneline'])).stdout.trim()
			expect(log).toMatch(/init$/)
			const readmeStat = await stat(path.join(repo.root, 'README.md'))
			expect(readmeStat.isFile()).toBe(true)
		} finally {
			await repo.cleanup()
		}
	})

	test('creates each branch in opts.branches', async () => {
		const repo = await setupTestRepo({ branches: ['feature-a', 'feature-b'] })
		try {
			const branches = (await exec('git', ['-C', repo.root, 'branch'])).stdout
			expect(branches).toContain('feature-a')
			expect(branches).toContain('feature-b')
		} finally {
			await repo.cleanup()
		}
	})

	test('initialCommit:"empty" skips the README write', async () => {
		const repo = await setupTestRepo({ initialCommit: 'empty' })
		try {
			await expect(stat(path.join(repo.root, 'README.md'))).rejects.toThrow()
			const log = (await exec('git', ['-C', repo.root, 'log', '--oneline'])).stdout.trim()
			expect(log).toMatch(/init$/)
		} finally {
			await repo.cleanup()
		}
	})

	test('cleanup removes the temp dir', async () => {
		const repo = await setupTestRepo()
		await repo.cleanup()
		await expect(stat(repo.root)).rejects.toThrow()
	})
})

describe('setupTestRepoWithBare', () => {
	test('releases allocated directories when real Git rejects bootstrap before a cleanup handle exists', async () => {
		const { randomUUID } = await import('node:crypto')
		const { readdir } = await import('node:fs/promises')
		const prefix = `trowel-bare-bootstrap-failure-${randomUUID()}-`
		const keys = ['GIT_CONFIG_COUNT', 'GIT_CONFIG_KEY_0', 'GIT_CONFIG_VALUE_0'] as const
		const previous = keys.map((key) => process.env[key])
		try {
			process.env.GIT_CONFIG_COUNT = '1'
			process.env.GIT_CONFIG_KEY_0 = 'invalid'
			process.env.GIT_CONFIG_VALUE_0 = 'value'
			await expect(setupTestRepoWithBare({ prefix })).rejects.toThrow(/key|config/)
			expect((await readdir(tmpdir())).filter((name) => name.startsWith(prefix))).toEqual([])
		} finally {
			keys.forEach((key, index) => {
				if (previous[index] === undefined) delete process.env[key]
				else process.env[key] = previous[index]
			})
			for (const name of (await readdir(tmpdir())).filter((name) => name.startsWith(prefix)))
				await rm(path.join(tmpdir(), name), { recursive: true, force: true })
		}
	})
	test('initialises work + bare with main pushed upstream', async () => {
		const f = await setupTestRepoWithBare()
		try {
			const remotes = (await exec('git', ['-C', f.work, 'remote', '-v'])).stdout
			expect(remotes).toContain(f.bare)
			const remoteHeads = (await exec('git', ['-C', f.work, 'ls-remote', '--heads', 'origin'])).stdout
			expect(remoteHeads).toContain('refs/heads/main')
		} finally {
			await f.cleanup()
		}
	})

	test('cleanup removes both directories', async () => {
		const f = await setupTestRepoWithBare()
		await f.cleanup()
		await expect(stat(f.work)).rejects.toThrow()
		await expect(stat(f.bare)).rejects.toThrow()
	})
})
