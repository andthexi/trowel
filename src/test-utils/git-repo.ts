import { mkdtemp, realpath, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { exec } from '../utils/shell.ts'

export type TestRepo = {
	root: string
	cleanup(): Promise<void>
}

export type TestRepoWithBare = {
	work: string
	bare: string
	cleanup(): Promise<void>
}

type SetupTestRepoOptions = {
	/** Extra local branches to create off the initial commit. Default: []. */
	branches?: string[]
	/** Directory prefix passed to `mkdtemp`. Default: 'trowel-test-'. */
	prefix?: string
	/**
	 * Initial commit shape:
	 * - `'readme'` (default): writes `README.md` with body `x\n` and commits it.
	 * - `'empty'`: commits an empty tree (`--allow-empty`).
	 */
	initialCommit?: 'readme' | 'empty'
}

/**
 * Initialise a real on-disk git repo with one initial commit and optional extra branches.
 * `root` is the canonical (realpath-resolved) path — important on macOS where `tmpdir()`
 * resolves through `/private/var/...`. Tests must call `cleanup()` from `afterEach`.
 */
export async function setupTestRepo(options: SetupTestRepoOptions = {}): Promise<TestRepo> {
	const normalized = normalizeSetupTestRepoOptions(options)
	const raw = await mkdtemp(path.join(tmpdir(), normalized.prefix))
	try {
		const root = await realpath(raw)
		await exec('git', ['-C', root, 'init', '-q', '-b', 'main'])
		await exec('git', ['-C', root, 'config', 'user.email', 't@t.t'])
		await exec('git', ['-C', root, 'config', 'user.name', 'T'])
		await createInitialCommit(root, normalized.initialCommit)
		await createBranches(root, normalized.branches)
		return { root, cleanup: () => rm(root, { recursive: true, force: true }) }
	} catch (error) {
		try {
			await rm(raw, { recursive: true, force: true })
		} catch (cleanupError) {
			throw testRepoBootstrapCleanupFailure(error, cleanupError, raw)
		}
		throw error
	}
}

function testRepoBootstrapCleanupFailure(error: unknown, cleanupError: unknown, raw: string): AggregateError {
	return new AggregateError(
		[error, cleanupError],
		`Test Repo bootstrap failed; owned directory cleanup also failed: ${raw}`,
		{ cause: error },
	)
}

if (import.meta.vitest) {
	const { expect, test } = import.meta.vitest

	test('bootstrap cleanup failure preserves primary Git failure in AggregateError cause', () => {
		const error = new Error('Git bootstrap failed'),
			cleanupError = new Error('owned directory cleanup failed'),
			aggregate = testRepoBootstrapCleanupFailure(error, cleanupError, '/owned/repo')
		expect(aggregate.message).toBe('Test Repo bootstrap failed; owned directory cleanup also failed: /owned/repo')
		expect(aggregate.errors).toEqual([error, cleanupError])
		expect(aggregate.errors[0]).toBe(error)
		expect(aggregate.errors[1]).toBe(cleanupError)
		expect(aggregate.cause).toBe(error)
	})
}

type NormalizedSetupTestRepoOptions = Required<SetupTestRepoOptions>

function normalizeSetupTestRepoOptions(options: SetupTestRepoOptions): NormalizedSetupTestRepoOptions {
	return {
		prefix: valueOrDefault(options.prefix, 'trowel-test-'),
		initialCommit: valueOrDefault(options.initialCommit, 'readme'),
		branches: valueOrDefault(options.branches, []),
	}
}

function valueOrDefault<T>(value: T | undefined, fallback: T): T {
	return value === undefined ? fallback : value
}

async function createInitialCommit(root: string, initialCommit: SetupTestRepoOptions['initialCommit']): Promise<void> {
	if (initialCommit === 'readme') {
		await writeFile(path.join(root, 'README.md'), 'x\n')
		await exec('git', ['-C', root, 'add', '.'])
		await exec('git', ['-C', root, 'commit', '-q', '-m', 'init'])
		return
	}
	await exec('git', ['-C', root, 'commit', '-q', '--allow-empty', '-m', 'init'])
}

async function createBranches(root: string, branches: string[]): Promise<void> {
	for (const branch of branches) await exec('git', ['-C', root, 'branch', branch])
}

type SetupTestRepoWithBareOptions = {
	prefix?: string
}

/**
 * Initialise a working repo plus a bare "remote" with `origin` wired up. The initial
 * commit is empty (mirrors what file-storage tests need); main is pushed upstream.
 * Cleanup tears down both directories.
 */
export async function setupTestRepoWithBare(options: SetupTestRepoWithBareOptions = {}): Promise<TestRepoWithBare> {
	const prefix = options.prefix ?? 'trowel-test-'
	const bare = await mkdtemp(path.join(tmpdir(), `${prefix}bare-`))
	let work: string | undefined
	try {
		await exec('git', ['init', '--bare', '-q', '-b', 'main', bare])
		work = await mkdtemp(path.join(tmpdir(), `${prefix}work-`))
		await exec('git', ['-C', work, 'init', '-q', '-b', 'main'])
		await exec('git', ['-C', work, 'config', 'user.email', 't@t.t'])
		await exec('git', ['-C', work, 'config', 'user.name', 'T'])
		await exec('git', ['-C', work, 'remote', 'add', 'origin', bare])
		await exec('git', ['-C', work, 'commit', '-q', '--allow-empty', '-m', 'init'])
		await exec('git', ['-C', work, 'push', '-q', '-u', 'origin', 'main'])
		const ownedWork = work
		return {
			work: ownedWork,
			bare,
			cleanup: async () => {
				await rm(ownedWork, { recursive: true, force: true })
				await rm(bare, { recursive: true, force: true })
			},
		}
	} catch (error) {
		const cleanup = await Promise.allSettled(
			[bare, ...(work ? [work] : [])].map((directory) => rm(directory, { recursive: true, force: true })),
		)
		const failures = cleanup.flatMap((result) => (result.status === 'rejected' ? [result.reason] : []))
		if (failures.length)
			throw new AggregateError(
				[error, ...failures],
				'Test Repo with bare remote bootstrap and owned cleanup failed.',
				{ cause: error },
			)
		throw error
	}
}
