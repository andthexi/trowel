import path from 'node:path'

import { describe, test, expect, beforeEach, afterEach } from 'vitest'

import type { GitOps } from '../utils/git-ops.ts'
import {
	copyWorktreeEntriesWithEvidence,
	ensureTrowelDir,
	ensureWorktree,
	parseInputApplicationSnapshot,
} from './worktrees.ts'

const { createRepoGit } = await import('../utils/git-ops.ts')
const { setupTestRepo } = await import('../test-utils/git-repo.ts')
const {
	mkdir: fsMkdir,
	mkdtemp,
	readFile: fsReadFile,
	rm: fsRm,
	writeFile: fsWriteFile,
	stat: fsStat,
} = await import('node:fs/promises')
const { tmpdir } = await import('node:os')

describe('ensureTrowelDir', () => {
	let projectRoot: string
	beforeEach(async () => {
		projectRoot = await mkdtemp(path.join(tmpdir(), 'trowel-ensure-'))
	})
	afterEach(async () => {
		await fsRm(projectRoot, { recursive: true, force: true })
	})

	async function expectGitignoreHasRequiredEntries(): Promise<string> {
		await ensureTrowelDir(projectRoot)
		const gitignore = await fsReadFile(path.join(projectRoot, '.trowel', '.gitignore'), 'utf8')
		expect(gitignore).toContain('worktrees/')
		expect(gitignore).toContain('logs/')
		return gitignore
	}

	test('creates .trowel/ and .trowel/.gitignore with worktrees/ and logs/ entries when both are missing', async () => {
		await expectGitignoreHasRequiredEntries()
	})

	test('idempotent: a second call does not clobber lines that are already correct', async () => {
		await ensureTrowelDir(projectRoot)
		const handEdited = 'worktrees/\nlogs/\n# my custom comment\nbuild/\n'
		await fsWriteFile(path.join(projectRoot, '.trowel', '.gitignore'), handEdited)
		await ensureTrowelDir(projectRoot)
		const gitignore = await fsReadFile(path.join(projectRoot, '.trowel', '.gitignore'), 'utf8')
		expect(gitignore).toBe(handEdited)
	})

	test('appends missing required entries to a hand-edited .gitignore', async () => {
		await fsMkdir(path.join(projectRoot, '.trowel'), { recursive: true })
		await fsWriteFile(path.join(projectRoot, '.trowel', '.gitignore'), 'build/\n')
		await ensureTrowelDir(projectRoot)
		const gitignore = await fsReadFile(path.join(projectRoot, '.trowel', '.gitignore'), 'utf8')
		expect(gitignore).toContain('build/')
		expect(gitignore).toContain('worktrees/')
		expect(gitignore).toContain('logs/')
	})

	test('appends missing entries when existing .gitignore lacks a trailing newline', async () => {
		await fsMkdir(path.join(projectRoot, '.trowel'), { recursive: true })
		await fsWriteFile(path.join(projectRoot, '.trowel', '.gitignore'), 'build/')
		await ensureTrowelDir(projectRoot)
		const gitignore = await fsReadFile(path.join(projectRoot, '.trowel', '.gitignore'), 'utf8')
		expect(gitignore).toMatch(/^build\/\n/)
		expect(gitignore).toContain('worktrees/')
		expect(gitignore).toContain('logs/')
		expect(gitignore.endsWith('\n')).toBe(true)
	})

	test('writes a fresh .gitignore when .trowel/ already exists but .gitignore does not', async () => {
		await fsMkdir(path.join(projectRoot, '.trowel'), { recursive: true })
		await expectGitignoreHasRequiredEntries()
	})

	test('appends only the missing entry when .gitignore already has one of the required lines', async () => {
		await fsMkdir(path.join(projectRoot, '.trowel'), { recursive: true })
		await fsWriteFile(path.join(projectRoot, '.trowel', '.gitignore'), 'worktrees/\n')
		await ensureTrowelDir(projectRoot)
		const gitignore = await fsReadFile(path.join(projectRoot, '.trowel', '.gitignore'), 'utf8')
		expect(gitignore.match(/^worktrees\/$/gm)).toHaveLength(1)
		expect(gitignore).toContain('logs/')
	})
})

describe('ensureWorktree / destroyWorktree / sweepOrphanWorktrees (real git)', () => {
	let projectRoot: string
	let git: GitOps
	let cleanupRepo: () => Promise<void>

	beforeEach(async () => {
		const r = await setupTestRepo({ prefix: 'trowel-wt-', branches: ['feature-a', 'feature-b'] })
		projectRoot = r.root
		cleanupRepo = r.cleanup
		git = createRepoGit(projectRoot)
	})
	afterEach(async () => {
		if (cleanupRepo) await cleanupRepo()
	})

	test('ensureWorktree creates a new worktree at .trowel/worktrees/changes/<changeId>/<slug>/', async () => {
		const wt = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
		expect(wt.worktreePath).toBe(path.join(projectRoot, '.trowel', 'worktrees', 'changes', 'p1', 'feature-a'))
		const s = await fsStat(path.join(wt.worktreePath, 'README.md'))
		expect(s.isFile()).toBe(true)
	})

	test('ensureWorktree is idempotent: second call reuses the existing worktree', async () => {
		const first = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: [],
			git,
		})
		const second = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: [],
			git,
		})
		expect(second.worktreePath).toBe(first.worktreePath)
		const list = await git.worktreeList()
		const matches = list.filter((w) => w.path === first.worktreePath)
		expect(matches).toHaveLength(1)
	})

	test('ensureWorktree copies copyToWorktree entries on first creation', async () => {
		await fsWriteFile(path.join(projectRoot, '.env.local'), 'SECRET=1\n')
		const wt = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: ['.env.local'],
			git,
		})
		const copied = await fsReadFile(path.join(wt.worktreePath, '.env.local'), 'utf8')
		expect(copied).toBe('SECRET=1\n')
	})

	test('returns literal creation-time copy evidence and never reapplies a changed selection on reuse', async () => {
		await fsWriteFile(path.join(projectRoot, '.synthetic.env'), 'TOKEN=fixture-only\n')
		await fsMkdir(path.join(projectRoot, 'manual'), { recursive: true })
		await fsWriteFile(path.join(projectRoot, 'manual', 'provider-input.json'), '{"fixture":"payload"}\n')
		const selection = ['.synthetic.env', 'manual/provider-input.json']
		const created = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: selection,
			git,
		})
		const proof = created.inputApplication
		expect(proof).toMatchObject({
			configuredSelection: selection,
			entries: [
				{
					entry: '.synthetic.env',
					status: 'applied',
					destinationDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
				},
				{
					entry: 'manual/provider-input.json',
					status: 'applied',
					destinationDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
				},
			],
		})
		expect(proof?.snapshotKey).toMatch(/^[a-f0-9]{64}$/)
		expect(JSON.stringify(proof)).not.toContain('TOKEN=fixture-only')
		expect(parseInputApplicationSnapshot(proof)).toEqual(proof)
		expect(parseInputApplicationSnapshot({ ...proof, snapshotKey: 'forged' })).toBeNull()

		const retainedPath = path.join(created.worktreePath, '.synthetic.env')
		await fsWriteFile(retainedPath, 'TOKEN=manual-retained-edit\n')
		const retained = await fsReadFile(retainedPath)
		const reused = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: ['new-owner-input.json'],
			git,
		})
		expect(reused.inputApplication).toBeNull()
		expect(await fsReadFile(retainedPath)).toEqual(retained)
		await expect(fsReadFile(path.join(reused.worktreePath, 'new-owner-input.json'))).rejects.toThrow()
	})

	test('reports missing, empty-literal and destination collision without claiming or overwriting', async () => {
		await fsWriteFile(path.join(projectRoot, '.synthetic.env'), 'TOKEN=fixture-only\n')
		const baseline = await fsReadFile(path.join(projectRoot, 'README.md'))
		const created = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: ['.synthetic.env', 'missing.fixture', '', 'README.md'],
			git,
		})
		const proof = created.inputApplication
		expect(proof?.entries).toEqual([
			{
				entry: '.synthetic.env',
				status: 'applied',
				sourceDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
				destinationDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
				reason: null,
			},
			{
				entry: 'missing.fixture',
				status: 'missing',
				sourceDigest: null,
				destinationDigest: null,
				reason: expect.any(String),
			},
			{ entry: '', status: 'refused', sourceDigest: null, destinationDigest: null, reason: expect.any(String) },
			{
				entry: 'README.md',
				status: 'collision',
				sourceDigest: expect.stringMatching(/^[a-f0-9]{64}$/),
				destinationDigest: null,
				reason: expect.any(String),
			},
		])
		expect(await fsReadFile(path.join(created.worktreePath, 'README.md'))).toEqual(baseline)
	})

	test('ensureWorktree refuses a registered worktree path for a different branch without removing it', async () => {
		const wtPath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', 'p1', 'feature-a')
		await fsMkdir(path.dirname(wtPath), { recursive: true })
		await git.worktreeAdd(wtPath, 'feature-b')
		await expect(
			ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git }),
		).rejects.toThrow(/registered for branch 'feature-b'/)
		expect((await git.worktreeList()).find((w) => w.path === wtPath)).toBeDefined()
		expect((await fsStat(wtPath)).isDirectory()).toBe(true)
	})

	test('exclusive concurrent file and directory copies preserve the winning bytes and refuse collisions', async () => {
		const firstRoot = path.join(projectRoot, 'input-first')
		const secondRoot = path.join(projectRoot, 'input-second')
		const destination = path.join(projectRoot, 'input-destination')
		await Promise.all([fsMkdir(firstRoot), fsMkdir(secondRoot), fsMkdir(destination)])
		await fsWriteFile(path.join(firstRoot, 'payload'), 'first-writer-bytes')
		await fsWriteFile(path.join(secondRoot, 'payload'), 'second-writer-bytes')
		const results = await Promise.all(
			[firstRoot, secondRoot].map((root) => copyWorktreeEntriesWithEvidence(root, destination, ['payload'])),
		)
		expect(results.map(([entry]) => entry.status).sort()).toEqual(['applied', 'collision'])
		const winner = results.findIndex(([entry]) => entry.status === 'applied')
		expect(await fsReadFile(path.join(destination, 'payload'))).toEqual(
			await fsReadFile(path.join(winner === 0 ? firstRoot : secondRoot, 'payload')),
		)
		await fsMkdir(path.join(firstRoot, 'directory'))
		await fsMkdir(path.join(secondRoot, 'directory'))
		await fsWriteFile(path.join(firstRoot, 'directory', 'nested'), 'first-directory-bytes')
		await fsWriteFile(path.join(secondRoot, 'directory', 'nested'), 'second-directory-bytes')
		const dirs = await Promise.all(
			[firstRoot, secondRoot].map((root) => copyWorktreeEntriesWithEvidence(root, destination, ['directory'])),
		)
		expect(dirs.map(([entry]) => entry.status).sort()).toEqual(['applied', 'collision'])
		const dirWinner = dirs.findIndex(([entry]) => entry.status === 'applied')
		expect(await fsReadFile(path.join(destination, 'directory', 'nested'))).toEqual(
			await fsReadFile(path.join(dirWinner === 0 ? firstRoot : secondRoot, 'directory', 'nested')),
		)
	})

	test('unsafe symlink input ancestry is refused without reading or copying external data', async () => {
		const { symlink } = await import('node:fs/promises')
		const destination = path.join(projectRoot, 'input-destination')
		const external = path.join(projectRoot, 'external-fixture')
		await fsMkdir(destination)
		await fsMkdir(external)
		await fsWriteFile(path.join(external, 'payload'), 'external-synthetic-data')
		await symlink(external, path.join(projectRoot, 'input-link'))
		expect(await copyWorktreeEntriesWithEvidence(projectRoot, destination, ['input-link/payload'])).toMatchObject([
			{ status: 'refused', sourceDigest: null, destinationDigest: null },
		])
		await expect(fsReadFile(path.join(destination, 'input-link', 'payload'))).rejects.toThrow()
		await fsMkdir(path.join(external, '.trowel'))
		await fsWriteFile(path.join(external, '.trowel', 'runtime.json'), '{"runtime":"never copy"}')
		expect(await copyWorktreeEntriesWithEvidence(projectRoot, destination, ['external-fixture'])).toMatchObject([
			{ status: 'refused', sourceDigest: null, destinationDigest: null },
		])
		await expect(fsStat(path.join(destination, 'external-fixture'))).rejects.toThrow()
	})

	test('ensureWorktree refuses a stale path without deleting it', async () => {
		const wtPath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', 'p1', 'feature-a')
		await fsMkdir(wtPath, { recursive: true })
		await fsWriteFile(path.join(wtPath, 'keep.txt'), 'do not delete\n')
		await expect(
			ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git }),
		).rejects.toThrow(/already exists/)
		expect(await fsReadFile(path.join(wtPath, 'keep.txt'), 'utf8')).toBe('do not delete\n')
	})

	test('ensureWorktree reuse leaves dirty tracked, untracked, and ignored files untouched', async () => {
		const wt = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
		await fsWriteFile(path.join(wt.worktreePath, '.gitignore'), 'keep/\n')
		await fsMkdir(path.join(wt.worktreePath, 'keep'), { recursive: true })
		await fsWriteFile(path.join(wt.worktreePath, 'keep', 'a.txt'), 'gitignored\n')
		await fsWriteFile(path.join(wt.worktreePath, 'README.md'), 'dirty tracked\n')
		await fsWriteFile(path.join(wt.worktreePath, 'leftover.txt'), 'manual untracked\n')

		const reused = await ensureWorktree({
			changeId: 'p1',
			branch: 'feature-a',
			projectRoot,
			copyToWorktree: [],
			git,
		})

		expect(reused.worktreePath).toBe(wt.worktreePath)
		expect(await fsReadFile(path.join(wt.worktreePath, 'README.md'), 'utf8')).toBe('dirty tracked\n')
		expect(await fsReadFile(path.join(wt.worktreePath, 'leftover.txt'), 'utf8')).toBe('manual untracked\n')
		expect(await fsReadFile(path.join(wt.worktreePath, 'keep', 'a.txt'), 'utf8')).toBe('gitignored\n')
	})
})
