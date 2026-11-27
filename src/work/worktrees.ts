import { createHash } from 'node:crypto'
import { constants } from 'node:fs'
import { copyFile, lstat, mkdir, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { v, PipeError } from 'valleyed'

import type { GitOps } from '../utils/git-ops.ts'
import { slug } from '../utils/slug.ts'

const REQUIRED_TROWEL_GITIGNORE_ENTRIES = ['worktrees/', 'logs/']

export async function ensureTrowelDir(projectRoot: string): Promise<void> {
	const trowelDir = path.join(projectRoot, '.trowel')
	await mkdir(trowelDir, { recursive: true })
	await ensureTrowelGitignore(path.join(trowelDir, '.gitignore'))
}

async function ensureTrowelGitignore(gitignorePath: string): Promise<void> {
	const existing = await readOptionalFile(gitignorePath)
	if (existing === null) {
		await writeGitignoreEntries(gitignorePath, REQUIRED_TROWEL_GITIGNORE_ENTRIES)
		return
	}
	const missing = missingGitignoreEntries(existing, REQUIRED_TROWEL_GITIGNORE_ENTRIES)
	if (missing.length > 0) await appendGitignoreEntries(gitignorePath, existing, missing)
}

async function readOptionalFile(filePath: string): Promise<string | null> {
	try {
		return await readFile(filePath, 'utf8')
	} catch {
		return null
	}
}

async function writeGitignoreEntries(gitignorePath: string, entries: string[]): Promise<void> {
	await writeFile(gitignorePath, `${entries.join('\n')}\n`)
}

function missingGitignoreEntries(existing: string, required: string[]): string[] {
	const presentLines = new Set(existing.split('\n').map((line) => line.trim()))
	return required.filter((entry) => !presentLines.has(entry))
}

async function appendGitignoreEntries(gitignorePath: string, existing: string, entries: string[]): Promise<void> {
	const sep = gitignoreAppendSeparator(existing)
	await writeFile(gitignorePath, `${existing}${sep}${entries.join('\n')}\n`)
}

function gitignoreAppendSeparator(existing: string): string {
	return existing.length > 0 && !existing.endsWith('\n') ? '\n' : ''
}

export type InputApplicationEntry = {
	entry: string
	status: 'applied' | 'missing' | 'refused' | 'collision' | 'failed'
	sourceDigest: string | null
	destinationDigest: string | null
	reason: string | null
}

export type InputApplicationSnapshot = {
	version: 1
	boundary: 'worktree-creation' | 'explicit-empty-selection'
	changeId: string
	branch: string
	workspacePath: string
	configuredSelection: string[]
	entries: InputApplicationEntry[]
	snapshotKey: string
}

export type AppliedInputObservation = {
	entry: string
	status: 'present' | 'missing' | 'unsafe'
	digest: string | null
}

export type TurnWorktree = { worktreePath: string; branch: string; changeId: string; inputApplication?: InputApplicationSnapshot | null }
type GitWorktree = Awaited<ReturnType<GitOps['worktreeList']>>[number]

const inputApplicationEntryPipe = v.object({
	entry: v.string(),
	status: v.in(['applied', 'missing', 'refused', 'collision', 'failed'] as const),
	sourceDigest: v.nullable(v.string()),
	destinationDigest: v.nullable(v.string()),
	reason: v.nullable(v.string()),
})
const inputApplicationSnapshotPipe = v.object({
	version: v.is(1 as const),
	boundary: v.in(['worktree-creation', 'explicit-empty-selection'] as const),
	changeId: v.string(),
	branch: v.string(),
	workspacePath: v.string(),
	configuredSelection: v.array(v.string()),
	entries: v.array(inputApplicationEntryPipe),
	snapshotKey: v.string(),
})
const inputApplicationSnapshotValidator = v.compile(inputApplicationSnapshotPipe, { allErrors: true })


function changeWorktreeRoot(projectRoot: string, changeId: string): string {
	return path.join(projectRoot, '.trowel', 'worktrees', 'changes', changeId)
}

function worktreePathFor(projectRoot: string, changeId: string, branch: string): string {
	return path.join(changeWorktreeRoot(projectRoot, changeId), slug(branch))
}

export async function ensureWorktree(args: {
	changeId: string
	branch: string
	projectRoot: string
	copyToWorktree: string[]
	git: GitOps
	log?: (m: string) => void
}): Promise<TurnWorktree> {
	const worktreePath = worktreePathFor(args.projectRoot, args.changeId, args.branch)
	const wt: TurnWorktree = { worktreePath, branch: args.branch, changeId: args.changeId, inputApplication: null }

	const existing = await findRegisteredWorktree(args.git, worktreePath)
	if (existing) return reuseRegisteredWorktree(existing, wt)
	await assertNoStaleWorktreePath(worktreePath)

	await createWorktree(wt, args.git)
	const entries = await copyWorktreeEntriesWithEvidence(args.projectRoot, wt.worktreePath, args.copyToWorktree, args.log)
	wt.inputApplication = makeInputApplicationSnapshot({ boundary: 'worktree-creation', changeId: wt.changeId, branch: wt.branch, workspacePath: wt.worktreePath, configuredSelection: args.copyToWorktree, entries })
	return wt
}

async function findRegisteredWorktree(git: GitOps, worktreePath: string): Promise<GitWorktree | undefined> {
	return (await git.worktreeList()).find((w) => w.path === worktreePath)
}

function reuseRegisteredWorktree(existing: GitWorktree, wt: TurnWorktree): TurnWorktree {
	if (existing.branch === wt.branch) return wt
	throw new Error(`worktree path '${wt.worktreePath}' is registered for branch '${existing.branch ?? '(detached)'}', expected '${wt.branch}'; run Change ship or abort Cleanup, or move the worktree aside`)
}

async function assertNoStaleWorktreePath(worktreePath: string): Promise<void> {
	if (await pathExists(worktreePath)) throw new Error(`worktree path '${worktreePath}' already exists but is not a registered git worktree; run Change ship or abort Cleanup, or move it aside`)
}

async function createWorktree(wt: TurnWorktree, git: GitOps): Promise<void> {
	await mkdir(path.dirname(wt.worktreePath), { recursive: true })
	await git.worktreeAdd(wt.worktreePath, wt.branch)
}

export async function copyWorktreeEntries(projectRoot: string, worktreePath: string, entries: string[], log?: (m: string) => void): Promise<void> {
	await copyWorktreeEntriesWithEvidence(projectRoot, worktreePath, entries, log)
}

export async function copyWorktreeEntriesWithEvidence(projectRoot: string, worktreePath: string, entries: string[], log?: (m: string) => void): Promise<InputApplicationEntry[]> {
	const applied: InputApplicationEntry[] = []
	for (const entry of entries) applied.push(await copyWorktreeEntry(projectRoot, worktreePath, entry, log))
	return applied
}

function inputPath(root: string, entry: string): string | null {
	if (entry.length === 0 || path.isAbsolute(entry)) return null
	const segments = entry.split(path.sep)
	if (segments.some((segment) => segment === '..' || segment === '.git' || segment === '.trowel')) return null
	const resolvedRoot = path.resolve(root)
	const resolved = path.resolve(root, entry)
	const relative = path.relative(resolvedRoot, resolved)
	if (!relative || relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) return null
	return resolved
}

async function ensureNoSymlinkPath(root: string, destination: string): Promise<void> {
	const relative = path.relative(path.resolve(root), path.resolve(destination))
	const parts = relative ? relative.split(path.sep) : []
	let current = path.resolve(root)
	const rootInfo = await lstat(current)
	if (!rootInfo.isDirectory() || rootInfo.isSymbolicLink()) throw new Error('input root is not a safe directory')
	for (const part of parts) {
		current = path.join(current, part)
		try {
			const info = await lstat(current)
			if (info.isSymbolicLink()) throw new Error('symbolic link in input path is unsafe')
		} catch (error) {
			if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT') return
			throw error
		}
	}
}

async function digestTree(root: string): Promise<string> {
	const hash = createHash('sha256')
	const visit = async (current: string, relative: string): Promise<void> => {
		const info = await lstat(current)
		if (info.isSymbolicLink()) throw new Error('symbolic link input is unsafe')
		if (info.isFile()) {
			const bytes = await readFile(current)
			hash.update(JSON.stringify({ path: relative, type: 'file', bytes: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex') }))
			return
		}
		if (!info.isDirectory()) throw new Error('non-regular input is unsafe')
		hash.update(JSON.stringify({ path: relative, type: 'directory' }))
		for (const name of (await readdir(current)).sort()) {
			if (name === '.git' || name === '.trowel') throw new Error('input tree contains managed Git/Repo state')
			await visit(path.join(current, name), relative ? `${relative}/${name}` : name)
		}
	}
	await visit(root, '')
	return hash.digest('hex')
}

export function makeInputApplicationSnapshot(args: Omit<InputApplicationSnapshot, 'version' | 'snapshotKey'>): InputApplicationSnapshot {
	const payload = {
		version: 1 as const,
		boundary: args.boundary,
		changeId: args.changeId,
		branch: args.branch,
		workspacePath: args.workspacePath,
		configuredSelection: [...args.configuredSelection],
		entries: args.entries.map((entry) => ({ ...entry })),
	}
	const snapshotKey = createHash('sha256').update(JSON.stringify(payload)).digest('hex')
	return { ...payload, snapshotKey }
}

export function parseInputApplicationSnapshot(value: unknown): InputApplicationSnapshot | null {
	const parsed = inputApplicationSnapshotValidator(value)
	if (parsed instanceof PipeError) return null
	const { snapshotKey, ...payload } = parsed
	return createHash('sha256').update(JSON.stringify(payload)).digest('hex') === snapshotKey ? parsed : null
}

export function explicitEmptyInputSnapshot(args: { changeId: string; branch: string; workspacePath: string }): InputApplicationSnapshot {
	return makeInputApplicationSnapshot({ ...args, boundary: 'explicit-empty-selection', configuredSelection: [], entries: [] })
}

export async function observeAppliedInputContents(snapshot: InputApplicationSnapshot): Promise<AppliedInputObservation[]> {
	const observations: AppliedInputObservation[] = []
	for (const item of snapshot.entries) {
		if (item.status !== 'applied') continue
		const filePath = inputPath(snapshot.workspacePath, item.entry)
		if (!filePath) { observations.push({ entry: item.entry, status: 'unsafe', digest: null }); continue }
		try {
			await ensureNoSymlinkPath(snapshot.workspacePath, filePath)
			observations.push({ entry: item.entry, status: 'present', digest: await digestTree(filePath) })
		} catch (error) {
			if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT') observations.push({ entry: item.entry, status: 'missing', digest: null })
			else observations.push({ entry: item.entry, status: 'unsafe', digest: null })
		}
	}
	return observations
}

async function copyWorktreeEntry(projectRoot: string, worktreePath: string, entry: string, log?: (m: string) => void): Promise<InputApplicationEntry> {
	const sourcePath = inputPath(projectRoot, entry)
	if (!sourcePath) return { entry, status: 'refused', sourceDigest: null, destinationDigest: null, reason: 'input path is empty, outside the project, or enters managed Git/Repo state' }
	const destinationPath = inputPath(worktreePath, entry)
	if (!destinationPath) return { entry, status: 'refused', sourceDigest: null, destinationDigest: null, reason: 'input destination is outside the worktree or enters managed Git/Repo state' }
	let sourceDigest: string
	try {
		await ensureNoSymlinkPath(projectRoot, sourcePath)
		sourceDigest = await digestTree(sourcePath)
	} catch (error) {
		const missing = typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT'
		return { entry, status: missing ? 'missing' : 'refused', sourceDigest: null, destinationDigest: null, reason: missing ? 'configured input does not exist at worktree creation' : 'configured input contains an unsafe or unreadable filesystem entry' }
	}
	try {
		await ensureNoSymlinkPath(worktreePath, path.dirname(destinationPath))
		await makeSafeDirectories(worktreePath, path.dirname(destinationPath))
		if (await pathExists(destinationPath)) return { entry, status: 'collision', sourceDigest, destinationDigest: null, reason: 'worktree destination already exists; existing bytes were preserved' }
		// Exclusive publication at every node; a failed directory copy stays preserved.
		// An existence check alone cannot prevent rename from replacing manual bytes.
		await copyInputNode(sourcePath, destinationPath)
		const destinationDigest = await digestTree(destinationPath)
		if (destinationDigest !== sourceDigest || await digestTree(sourcePath) !== sourceDigest)
			return { entry, status: 'failed', sourceDigest, destinationDigest, reason: 'input changed while being copied; no child launch is authorized' }
		return { entry, status: 'applied', sourceDigest, destinationDigest, reason: null }
	} catch (error) {
		if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'EEXIST')
			return { entry, status: 'collision', sourceDigest, destinationDigest: null, reason: 'worktree destination already exists or appeared during copy; existing bytes were preserved' }
		log?.(`ensureWorktree: failed to apply configured input '${entry}' to '${worktreePath}'.`)
		return { entry, status: 'failed', sourceDigest, destinationDigest: null, reason: 'input copy failed; partial files were preserved and no child launch is authorized' }
	}
}

async function makeSafeDirectories(root: string, directory: string): Promise<void> {
	const relative = path.relative(path.resolve(root), path.resolve(directory))
	let current = path.resolve(root)
	for (const part of relative ? relative.split(path.sep) : []) {
		current = path.join(current, part)
		try {
			await mkdir(current)
		} catch (error) {
			if (!(typeof error === 'object' && error !== null && 'code' in error && error.code === 'EEXIST')) throw error
			const info = await lstat(current)
			if (!info.isDirectory() || info.isSymbolicLink()) throw new Error('input parent path is not a safe directory')
		}
	}
}

async function copyInputNode(sourcePath: string, destinationPath: string): Promise<void> {
	const info = await lstat(sourcePath)
	if (info.isSymbolicLink()) throw new Error('symbolic link input is unsafe')
	if (info.isFile()) {
		await copyFile(sourcePath, destinationPath, constants.COPYFILE_EXCL)
		return
	}
	if (!info.isDirectory()) throw new Error('non-regular input is unsafe')
	await mkdir(destinationPath)
	for (const name of (await readdir(sourcePath)).sort())
		await copyInputNode(path.join(sourcePath, name), path.join(destinationPath, name))
}

async function destroyWorktree(wt: TurnWorktree, git: GitOps): Promise<void> {
	try {
		await git.worktreeRemove(wt.worktreePath, { force: true })
	} catch {
		// fall through to fs cleanup
	}
	await rm(wt.worktreePath, { recursive: true, force: true })
}

async function sweepOrphanWorktrees(args: {
	projectRoot: string
	orphanCheck: (changeId: string, branch: string) => Promise<boolean>
	laneOrphanCheck?: (laneId: string) => Promise<boolean>
	cleanupAge: string
	git: GitOps
	now?: Date
}): Promise<void> {
	const minAgeMs = parseDurationMs(args.cleanupAge)
	const now = (args.now ?? new Date()).getTime()
	const worktrees = await args.git.worktreeList()
	const changeRoot = path.join(args.projectRoot, '.trowel', 'worktrees', 'changes')
	const laneRoot = path.join(args.projectRoot, '.trowel', 'worktrees', 'lanes')
	for (const w of worktrees) await sweepChangeWorktreeIfOrphan(args, changeRoot, minAgeMs, now, w)
	for (const w of worktrees) await sweepLaneWorktreeIfOrphan(args, laneRoot, minAgeMs, now, w)
}

async function sweepChangeWorktreeIfOrphan(args: { orphanCheck: (changeId: string, branch: string) => Promise<boolean>; git: GitOps }, root: string, minAgeMs: number, now: number, w: GitWorktree): Promise<void> {
	const candidate = await changeOrphanWorktreeCandidate(root, minAgeMs, now, w)
	if (!candidate) return
	if (!(await args.orphanCheck(candidate.changeId, candidate.branch))) return
	await destroyWorktree(candidate, args.git)
}

async function sweepLaneWorktreeIfOrphan(args: { laneOrphanCheck?: (laneId: string) => Promise<boolean>; git: GitOps }, root: string, minAgeMs: number, now: number, w: GitWorktree): Promise<void> {
	if (!args.laneOrphanCheck) return
	const candidate = await laneOrphanWorktreeCandidate(root, minAgeMs, now, w)
	if (!candidate) return
	if (!(await args.laneOrphanCheck(candidate.changeId))) return
	await destroyWorktree(candidate, args.git)
}

async function changeOrphanWorktreeCandidate(root: string, minAgeMs: number, now: number, w: GitWorktree): Promise<TurnWorktree | null> {
	if (!isUnderWorktreeRoot(root, w.path)) return null
	return candidateInsideChangeWorktreeRoot(root, minAgeMs, now, w)
}

async function candidateInsideChangeWorktreeRoot(root: string, minAgeMs: number, now: number, w: GitWorktree): Promise<TurnWorktree | null> {
	const ids = worktreeIdsFromPath(root, w.path)
	if (!ids) return null
	if (!(await worktreeOldEnough(w.path, minAgeMs, now))) return null
	return { worktreePath: w.path, changeId: ids.changeId, branch: worktreeBranch(w, ids.branchSlug) }
}

async function laneOrphanWorktreeCandidate(root: string, minAgeMs: number, now: number, w: GitWorktree): Promise<TurnWorktree | null> {
	if (!isUnderWorktreeRoot(root, w.path)) return null
	const laneId = laneIdFromPath(root, w.path)
	if (!laneId) return null
	if (!(await worktreeOldEnough(w.path, minAgeMs, now))) return null
	return { worktreePath: w.path, changeId: laneId, branch: worktreeBranch(w, laneId) }
}

function worktreeBranch(w: GitWorktree, branchSlug: string): string {
	return w.branch ?? branchSlug
}

function isUnderWorktreeRoot(root: string, worktreePath: string): boolean {
	return worktreePath.startsWith(`${root}${path.sep}`)
}

function worktreeIdsFromPath(root: string, worktreePath: string): { changeId: string; branchSlug: string } | null {
	const parts = path.relative(root, worktreePath).split(path.sep)
	if (parts.length < 2) return null
	return { changeId: parts[0]!, branchSlug: parts[1]! }
}

function laneIdFromPath(root: string, worktreePath: string): string | null {
	const parts = path.relative(root, worktreePath).split(path.sep)
	if (parts.length !== 1) return null
	return /^\d+$/.test(parts[0]!) ? parts[0]! : null
}

async function worktreeOldEnough(worktreePath: string, minAgeMs: number, now: number): Promise<boolean> {
	const s = await stat(worktreePath).catch(() => null)
	return s !== null && now - s.mtimeMs >= minAgeMs
}

async function pathExists(p: string): Promise<boolean> {
	try {
		await lstat(p)
		return true
	} catch {
		return false
	}
}

function parseDurationMs(input: string): number {
	const m = /^(\d+)\s*(ms|s|m|h|d)$/i.exec(input.trim())
	if (!m) throw new Error(`invalid duration: ${input}`)
	const n = parseInt(m[1], 10)
	const unit = m[2].toLowerCase()
	const factor: Record<string, number> = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 }
	return n * factor[unit]
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterEach } = import.meta.vitest
	const { createRepoGit } = await import('../utils/git-ops.ts')
	const { setupTestRepo } = await import('../test-utils/git-repo.ts')
	const { mkdir: fsMkdir, mkdtemp, readFile: fsReadFile, rm: fsRm, writeFile: fsWriteFile, stat: fsStat } = await import('node:fs/promises')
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

	describe('parseDurationMs', () => {
		test('parses h/m/s/d/ms units', () => {
			expect(parseDurationMs('24h')).toBe(24 * 3_600_000)
			expect(parseDurationMs('30m')).toBe(30 * 60_000)
			expect(parseDurationMs('45s')).toBe(45_000)
			expect(parseDurationMs('2d')).toBe(2 * 86_400_000)
			expect(parseDurationMs('500ms')).toBe(500)
		})
		test('throws on unparseable input', () => {
			expect(() => parseDurationMs('not-a-duration')).toThrow()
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
			const first = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
			const second = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
			expect(second.worktreePath).toBe(first.worktreePath)
			const list = await git.worktreeList()
			const matches = list.filter((w) => w.path === first.worktreePath)
			expect(matches).toHaveLength(1)
		})

		test('ensureWorktree copies copyToWorktree entries on first creation', async () => {
			await fsWriteFile(path.join(projectRoot, '.env.local'), 'SECRET=1\n')
			const wt = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: ['.env.local'], git })
			const copied = await fsReadFile(path.join(wt.worktreePath, '.env.local'), 'utf8')
			expect(copied).toBe('SECRET=1\n')
		})

		test('returns literal creation-time copy evidence and never reapplies a changed selection on reuse', async () => {
			await fsWriteFile(path.join(projectRoot, '.synthetic.env'), 'TOKEN=fixture-only\n')
			await fsMkdir(path.join(projectRoot, 'manual'), { recursive: true })
			await fsWriteFile(path.join(projectRoot, 'manual', 'provider-input.json'), '{"fixture":"payload"}\n')
			const selection = ['.synthetic.env', 'manual/provider-input.json']
			const created = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: selection, git })
			const proof = created.inputApplication
			expect(proof).toMatchObject({ configuredSelection: selection, entries: [
				{ entry: '.synthetic.env', status: 'applied', destinationDigest: expect.stringMatching(/^[a-f0-9]{64}$/) },
				{ entry: 'manual/provider-input.json', status: 'applied', destinationDigest: expect.stringMatching(/^[a-f0-9]{64}$/) },
			] })
			expect(proof?.snapshotKey).toMatch(/^[a-f0-9]{64}$/)
			expect(JSON.stringify(proof)).not.toContain('TOKEN=fixture-only')
			expect(parseInputApplicationSnapshot(proof)).toEqual(proof)
			expect(parseInputApplicationSnapshot({ ...proof, snapshotKey: 'forged' })).toBeNull()

			const retainedPath = path.join(created.worktreePath, '.synthetic.env')
			await fsWriteFile(retainedPath, 'TOKEN=manual-retained-edit\n')
			const retained = await fsReadFile(retainedPath)
			const reused = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: ['new-owner-input.json'], git })
			expect(reused.inputApplication).toBeNull()
			expect(await fsReadFile(retainedPath)).toEqual(retained)
			await expect(fsReadFile(path.join(reused.worktreePath, 'new-owner-input.json'))).rejects.toThrow()
		})

		test('reports missing, empty-literal and destination collision without claiming or overwriting', async () => {
			await fsWriteFile(path.join(projectRoot, '.synthetic.env'), 'TOKEN=fixture-only\n')
		const baseline = await fsReadFile(path.join(projectRoot, 'README.md'))
			const created = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: ['.synthetic.env', 'missing.fixture', '', 'README.md'], git })
			const proof = created.inputApplication
			expect(proof?.entries).toEqual([
				{ entry: '.synthetic.env', status: 'applied', sourceDigest: expect.stringMatching(/^[a-f0-9]{64}$/), destinationDigest: expect.stringMatching(/^[a-f0-9]{64}$/), reason: null },
				{ entry: 'missing.fixture', status: 'missing', sourceDigest: null, destinationDigest: null, reason: expect.any(String) },
				{ entry: '', status: 'refused', sourceDigest: null, destinationDigest: null, reason: expect.any(String) },
				{ entry: 'README.md', status: 'collision', sourceDigest: expect.stringMatching(/^[a-f0-9]{64}$/), destinationDigest: null, reason: expect.any(String) },
			])
			expect(await fsReadFile(path.join(created.worktreePath, 'README.md'))).toEqual(baseline)
		})

		test('ensureWorktree refuses a registered worktree path for a different branch without removing it', async () => {
			const wtPath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', 'p1', 'feature-a')
			await fsMkdir(path.dirname(wtPath), { recursive: true })
			await git.worktreeAdd(wtPath, 'feature-b')
			await expect(ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })).rejects.toThrow(/registered for branch 'feature-b'/)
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
			const results = await Promise.all([firstRoot, secondRoot].map((root) => copyWorktreeEntriesWithEvidence(root, destination, ['payload'])))
			expect(results.map(([entry]) => entry.status).sort()).toEqual(['applied', 'collision'])
			const winner = results.findIndex(([entry]) => entry.status === 'applied')
			expect(await fsReadFile(path.join(destination, 'payload'))).toEqual(await fsReadFile(path.join(winner === 0 ? firstRoot : secondRoot, 'payload')))
			await fsMkdir(path.join(firstRoot, 'directory'))
			await fsMkdir(path.join(secondRoot, 'directory'))
			await fsWriteFile(path.join(firstRoot, 'directory', 'nested'), 'first-directory-bytes')
			await fsWriteFile(path.join(secondRoot, 'directory', 'nested'), 'second-directory-bytes')
			const dirs = await Promise.all([firstRoot, secondRoot].map((root) => copyWorktreeEntriesWithEvidence(root, destination, ['directory'])))
			expect(dirs.map(([entry]) => entry.status).sort()).toEqual(['applied', 'collision'])
			const dirWinner = dirs.findIndex(([entry]) => entry.status === 'applied')
			expect(await fsReadFile(path.join(destination, 'directory', 'nested'))).toEqual(await fsReadFile(path.join(dirWinner === 0 ? firstRoot : secondRoot, 'directory', 'nested')))
		})

		test('unsafe symlink input ancestry is refused without reading or copying external data', async () => {
			const { symlink } = await import('node:fs/promises')
			const destination = path.join(projectRoot, 'input-destination')
			const external = path.join(projectRoot, 'external-fixture')
			await fsMkdir(destination)
			await fsMkdir(external)
			await fsWriteFile(path.join(external, 'payload'), 'external-synthetic-data')
			await symlink(external, path.join(projectRoot, 'input-link'))
			expect(await copyWorktreeEntriesWithEvidence(projectRoot, destination, ['input-link/payload'])).toMatchObject([{ status: 'refused', sourceDigest: null, destinationDigest: null }])
			await expect(fsReadFile(path.join(destination, 'input-link', 'payload'))).rejects.toThrow()
			await fsMkdir(path.join(external, '.trowel'))
			await fsWriteFile(path.join(external, '.trowel', 'runtime.json'), '{"runtime":"never copy"}')
			expect(await copyWorktreeEntriesWithEvidence(projectRoot, destination, ['external-fixture'])).toMatchObject([{ status: 'refused', sourceDigest: null, destinationDigest: null }])
			await expect(fsStat(path.join(destination, 'external-fixture'))).rejects.toThrow()
		})


		test('ensureWorktree refuses a stale path without deleting it', async () => {
			const wtPath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', 'p1', 'feature-a')
			await fsMkdir(wtPath, { recursive: true })
			await fsWriteFile(path.join(wtPath, 'keep.txt'), 'do not delete\n')
			await expect(ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })).rejects.toThrow(/already exists/)
			expect(await fsReadFile(path.join(wtPath, 'keep.txt'), 'utf8')).toBe('do not delete\n')
		})

		test('ensureWorktree reuse leaves dirty tracked, untracked, and ignored files untouched', async () => {
			const wt = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
			await fsWriteFile(path.join(wt.worktreePath, '.gitignore'), 'keep/\n')
			await fsMkdir(path.join(wt.worktreePath, 'keep'), { recursive: true })
			await fsWriteFile(path.join(wt.worktreePath, 'keep', 'a.txt'), 'gitignored\n')
			await fsWriteFile(path.join(wt.worktreePath, 'README.md'), 'dirty tracked\n')
			await fsWriteFile(path.join(wt.worktreePath, 'leftover.txt'), 'manual untracked\n')

			const reused = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })

			expect(reused.worktreePath).toBe(wt.worktreePath)
			expect(await fsReadFile(path.join(wt.worktreePath, 'README.md'), 'utf8')).toBe('dirty tracked\n')
			expect(await fsReadFile(path.join(wt.worktreePath, 'leftover.txt'), 'utf8')).toBe('manual untracked\n')
			expect(await fsReadFile(path.join(wt.worktreePath, 'keep', 'a.txt'), 'utf8')).toBe('gitignored\n')
		})

		test('destroyWorktree removes the worktree from git and from disk; second call is idempotent', async () => {
			const wt = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
			await fsWriteFile(path.join(wt.worktreePath, 'dirty.txt'), 'leftover\n')
			await destroyWorktree(wt, git)
			expect((await git.worktreeList()).find((w) => w.path === wt.worktreePath)).toBeUndefined()
			await expect(fsStat(wt.worktreePath)).rejects.toThrow()
			await destroyWorktree(wt, git)
		})

		test('sweepOrphanWorktrees removes orphans older than cleanupAge and keeps active ones', async () => {
			const wtOrphan = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
			const wtActive = await ensureWorktree({ changeId: 'p1', branch: 'feature-b', projectRoot, copyToWorktree: [], git })

			await sweepOrphanWorktrees({
				projectRoot,
				git,
				cleanupAge: '24h',
				now: new Date(Date.now() + 48 * 3_600_000),
				orphanCheck: async (changeId, branch) => changeId === 'p1' && branch === 'feature-a',
			})

			expect((await git.worktreeList()).find((w) => w.path === wtOrphan.worktreePath)).toBeUndefined()
			expect((await git.worktreeList()).find((w) => w.path === wtActive.worktreePath)).toBeDefined()
		})

		test('sweepOrphanWorktrees skips worktrees younger than cleanupAge even when orphanCheck says orphan', async () => {
			const wt = await ensureWorktree({ changeId: 'p1', branch: 'feature-a', projectRoot, copyToWorktree: [], git })
			await sweepOrphanWorktrees({
				projectRoot,
				git,
				cleanupAge: '24h',
				now: new Date(),
				orphanCheck: async () => true,
			})
			expect((await git.worktreeList()).find((w) => w.path === wt.worktreePath)).toBeDefined()
		})

		test('sweepOrphanWorktrees removes old lane worktrees when laneOrphanCheck says orphan', async () => {
			const lanePath = path.join(projectRoot, '.trowel', 'worktrees', 'lanes', '17')
			await fsMkdir(path.dirname(lanePath), { recursive: true })
			await git.worktreeAddNewBranch(lanePath, 'lane-17-x', 'HEAD')
			await sweepOrphanWorktrees({
				projectRoot,
				git,
				cleanupAge: '0ms',
				orphanCheck: async () => false,
				laneOrphanCheck: async (laneId) => laneId === '17',
			})
			expect((await git.worktreeList()).find((w) => w.path === lanePath)).toBeUndefined()
		})
	})
}
