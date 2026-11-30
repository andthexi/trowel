import { randomUUID } from 'node:crypto'
import { mkdir, writeFile, rm } from 'node:fs/promises'
import path from 'node:path'

import { PipeError, v, type PipeOutput } from 'valleyed'

import { observeInteractiveChild } from './interactive-session.ts'
import { withInvocationClaim } from './ownership.ts'
import { loadConfig } from '../config/index.ts'
import type { HarnessSpawnHandle } from '../harnesses/types.ts'
import { laneSchema, type LaneRecord } from '../storages/models.ts'
import { getStorage } from '../storages/registry.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { pathExists } from '../utils/fs.ts'
import { createRepoGit, type GitOps } from '../utils/git-ops.ts'
import { slug as slugify } from '../utils/slug.ts'


export type RepoLaneRuntime = { store: WorkflowStore; projectRoot: string; invocationCwd: string;
	git: ReturnType<typeof createRepoGit>; cwdGit: ReturnType<typeof createRepoGit>;
	confirm(message: string): Promise<boolean>; stdout(text: string): void; promptText: string;
	launch(args: { cwd: string; promptText: string; initialPrompt?: string }): Promise<HarnessSpawnHandle>;
	copyToWorktree(path: string): Promise<void> }

export function parseRepoLaneTitle(title: string): string {
	const value = v.compile(v.string().pipe(v.custom((s) => s.trim().length > 0, 'Lane title is required')))(title)
	if (value instanceof PipeError) throw new Error(`Invalid Lane input: ${JSON.stringify(value.messages)}`)
	return value
}

export async function startRepoLane(rt: RepoLaneRuntime, title: string): Promise<LaneRecord> {
	const value = parseRepoLaneTitle(title)
	return withInvocationClaim(rt.store, async (invocation) => {
		const targetBranch = await rt.cwdGit.currentBranch()
		if (!targetBranch || targetBranch === 'HEAD') throw new Error('Lane start requires a checked-out local Target branch.')
		if (!await rt.cwdGit.isWorkingTreeClean() && !await rt.confirm('Create Lane from Target while dirty user work remains untouched?')) throw new Error('Lane start cancelled; user work preserved.')
		const base = await rt.cwdGit.readCommit('HEAD')
		const lane = await rt.store.withSession(async () => {
			const id = await rt.store.allocateLaneId(), now = new Date().toISOString()
			const row: LaneRecord = { id, title: value, targetBranch, branch: laneBranchName(id, value), worktreePath: laneWorktreePath(rt.projectRoot, id),
				createdAt: now, closedAt: null, mergedAt: null, metadata: { state: 'reserved', base: base.sha, history: [{ kind: 'created', at: now }] } }
			return rt.store.insertLane(row)
		})
		let ready: LaneRecord
		try {
			if ((await rt.git.readRefInventory()).some((r) => r.ref === `refs/heads/${lane.branch}`) || await pathExists(lane.worktreePath)) throw new Error('Lane branch/workspace already exists; preserve unknown ownership.')
			await rt.git.worktreeAddNewBranch(lane.worktreePath, lane.branch, base.sha)
			await rt.copyToWorktree(lane.worktreePath)
			ready = await rt.store.transitionLane(lane, { ...lane, metadata: { ...lane.metadata, state: 'ready' } }, { kind: 'worktree-created', path: lane.worktreePath, branch: lane.branch })
		} catch (error) {
			const current = (await rt.store.read(laneSchema, lane.id))!
			await rt.store.transitionLane(current, { ...current, metadata: { ...current.metadata, state: 'held' } }, { kind: 'creation-held', reason: error instanceof Error ? error.message : String(error) })
			rt.stdout(`Partial Lane ${lane.id}; reserved branch ${lane.branch}, workspace ${lane.worktreePath}. Progress retained; no cleanup/retry.\n`)
			throw error
		}
		rt.stdout(`Started Lane ${lane.id}\nBranch: ${lane.branch}\nTarget: ${lane.targetBranch}\nWorktree: ${lane.worktreePath}\n`)
		return runRepoLaneSession(rt, ready, invocation.invocationId, value)
	}, true)
}

export async function continueRepoLane(rt: RepoLaneRuntime, id: string): Promise<LaneRecord> {
	return withInvocationClaim(rt.store, async (invocation) => {
		const lane = await rt.store.read(laneSchema, id)
		if (!lane || lane.closedAt !== null) throw new Error('Lane is missing or closed.')
		return runRepoLaneSession(rt, lane, invocation.invocationId)
	})
}

async function runRepoLaneSession(rt: RepoLaneRuntime, original: LaneRecord, invocationId: string, initialPrompt?: string): Promise<LaneRecord> {
	const registered = (await rt.git.worktreeList()).find((w) => pathsEqual(w.path, original.worktreePath))
	if (!registered || registered.branch !== original.branch || original.metadata.state !== 'ready' || original.metadata.writerState === 'running' || original.metadata.writerState === 'unknown') throw new Error('Lane workspace/writer identity is missing or held; no launch.')
	await rt.git.assertWorkspaceOwnership(original.worktreePath)
	const { metadata: _metadata, ...identity } = original
	const promptText = `${rt.promptText}\n\nHost-owned Lane snapshot: ${JSON.stringify(identity)}. This snapshot is transport; the owning Equipped Repo is authoritative.`
	let lane = await rt.store.transitionLane(original, { ...original, metadata: { ...original.metadata, writerState: 'running',
		claim: { invocationId, ownerPid: process.pid, workspace: original.worktreePath, branch: original.branch, sessionId: randomUUID() }, instructions: promptText } }, { kind: 'session-planned', instructions: promptText, initialPrompt: initialPrompt ?? null })
	let physicallyClosed = false, terminal: unknown = null
	let updateTail: Promise<void> = Promise.resolve()
	const update = (metadata: Record<string, unknown>, event: Record<string, unknown>): Promise<void> => {
		const next = updateTail.then(async () => {
			const current = (await rt.store.read(laneSchema, lane.id))!
			lane = await rt.store.transitionLane(current, { ...current, metadata: { ...current.metadata, ...metadata } }, event)
		})
		updateTail = next.catch(() => undefined)
		return next
	}
	try {
		const handle = await rt.launch({ cwd: lane.worktreePath, promptText, initialPrompt })
		const observed = await observeInteractiveChild(handle, {
			append: (event) => update({}, event), stopRequested: () => update({ stopRequested: true }, { kind: 'stop-requested' }),
			terminalObserved: (value) => { physicallyClosed = true; terminal = value },
		})
		await update({ writerState: 'stopped', terminal, outputSessionId: observed.sessionId,
			...(observed.failure ? { state: 'held', outputFailed: true } : {}),
			capture: observed.captured ? 'bounded captured public streams in Repo history' : 'inherited terminal; no private transcript access' },
		{ kind: 'session-stopped', terminal, interrupted: observed.interrupted, failedChunks: observed.failedChunks, childPid: handle.child.pid ?? null })
		if (observed.failure) throw observed.failure
		if (observed.interrupted || observed.code !== observed.terminal.code || observed.terminal.signal !== null || observed.code !== 0) throw new Error(`Lane session exited ${observed.code}; unfinished work preserved.`)
		return lane
	} catch (error) {
		try { await update({ writerState: physicallyClosed ? 'stopped' : 'unknown', terminal }, { kind: 'session-held', reason: error instanceof Error ? error.message : String(error) }) }
		catch (persistenceError) { throw new AggregateError([error, persistenceError], `Lane ${lane.id} cessation persistence failed; preserve workspace and hold without PID inference.`) }
		throw error
	}
}

export async function closeRepoLane(rt: RepoLaneRuntime, id: string): Promise<LaneRecord> {
	return withInvocationClaim(rt.store, async () => {
		let lane = await rt.store.read(laneSchema, id)
		if (!lane || lane.closedAt !== null) throw new Error('Lane is missing or already closed.')
		if (lane.metadata.state !== 'ready' || lane.metadata.outputFailed) throw new Error('Lane creation/output history is held; inspect preserved evidence before closure.')
		if (lane.metadata.writerState === 'running' || lane.metadata.writerState === 'unknown') throw new Error('Lane writer cessation is unproven; close held.')
		const rel = path.relative(lane.worktreePath, rt.invocationCwd)
		if (rel === '' || !rel.startsWith('..') && !path.isAbsolute(rel)) throw new Error('Close Lane from outside its owned worktree.')
		const source = await rt.git.readCommit(`refs/heads/${lane.branch}`), base = await rt.git.readCommit(`refs/heads/${lane.targetBranch}`)
		const worktrees = await rt.git.worktreeList(), own = worktrees.find((w) => pathsEqual(w.path, lane!.worktreePath))
		if (!own || own.branch !== lane.branch || !await rt.git.isWorkingTreeCleanIn(own.path)) throw new Error('Lane source workspace missing/dirty; preserve unfinished work.')
		await rt.git.assertWorkspaceOwnership(own.path)
		const conflict = await rt.git.mergeConflictPreflight(base.sha, source.sha)
		if (!conflict.ok) throw new Error(`Lane close conflict; preserve both branches. ${conflict.messages}`)
		const tree = await rt.git.readMergeTree(base.sha, source.sha)
		if (!await rt.confirm(`Squash Lane ${lane.id} into ${lane.targetBranch} using the normal commit editor?`)) throw new Error('Lane close cancelled.')
		if ((await rt.git.readCommit(`refs/heads/${lane.branch}`)).sha !== source.sha || (await rt.git.readCommit(`refs/heads/${lane.targetBranch}`)).sha !== base.sha) throw new Error('Lane close source/Target changed; renewed confirmation required.')
		const targets = worktrees.filter((w) => w.branch === lane!.targetBranch)
		if (targets.length > 1) throw new Error('Target checked out in competing worktrees; close held.')
		const target = targets[0], mergePath = target?.path ?? laneMergeWorktreePath(rt.projectRoot, lane.id)
		if (!target) {
			if (await pathExists(mergePath) || worktrees.some((w) => pathsEqual(w.path, mergePath))) throw new Error('Reserved Lane close workspace already exists; preserve without abort/reset/clean.')
			await mkdir(path.dirname(mergePath), { recursive: true })
			await rt.git.worktreeAdd(mergePath, base.sha)
		}
		if (!await repoLaneWorkspaceClean(rt, mergePath)) throw new Error('Target workspace dirty; close held.')
		await rt.git.assertWorkspaceOwnership(mergePath)
		const targetHead = await rt.git.readCommit('HEAD', mergePath)
		if (targetHead.sha !== base.sha || await createRepoGit(mergePath).currentBranch() !== (target ? lane.targetBranch : 'HEAD')) throw new Error('Target workspace identity/base changed; preserve it without squash.')
		lane = await rt.store.transitionLane(lane, { ...lane, metadata: { ...lane.metadata, closePlan: { source: source.sha, base: base.sha, tree, path: mergePath } } }, { kind: 'close-planned' })
		try {
			await rt.git.mergeSquashIn(mergePath, source.sha)
			let landed = base.sha
			const noDiff = await repoLaneWorkspaceClean(rt, mergePath)
			if (noDiff && tree !== base.tree) throw new Error('Squash unexpectedly lost approved diff; preserve source without acceptance.')
			if (!noDiff) {
				const template = path.join(rt.projectRoot, '.trowel/transports', `lane-close-${randomUUID()}.txt`)
				await mkdir(path.dirname(template), { recursive: true }); await writeFile(template, `${lane.title}\n\nSquash Lane ${lane.id} into ${lane.targetBranch}\n`)
				await rt.git.commitWithTemplateIn(mergePath, template, { noVerify: false })
				const candidate = await rt.git.readCommit('HEAD', mergePath)
				if (candidate.tree !== tree || candidate.parents.length !== 1 || candidate.parents[0] !== base.sha) throw new Error('Squash hook/editor changed exact approved tree/base; preserve candidate without acceptance.')
				landed = candidate.sha
				if (!target) {
					if ((await rt.git.readCommit(`refs/heads/${lane.targetBranch}`)).sha !== base.sha) throw new Error('Target advanced during squash; retain candidate without ref overwrite.')
					await rt.git.updateBranchExact(lane.targetBranch, landed, base.sha)
				}
				await rm(template)
			}
			if (!await repoLaneWorkspaceClean(rt, mergePath) || (await rt.git.readCommit(`refs/heads/${lane.targetBranch}`)).sha !== landed) throw new Error('Lane close readback differs; preserve work.')
			lane = await rt.store.transitionLane(lane, { ...lane, metadata: { ...lane.metadata, closeIntegration: { landed, tree, noDiff } } }, { kind: 'close-integrated', landed, tree, noDiff })
			if (!await rt.git.isWorkingTreeCleanIn(lane.worktreePath) || (await rt.git.readCommit('HEAD', lane.worktreePath)).sha !== source.sha
				|| await createRepoGit(lane.worktreePath).currentBranch() !== lane.branch) throw new Error('Lane changed before cleanup; preserve it.')
			if (!target) await rt.git.worktreeRemove(mergePath)
			await rt.git.worktreeRemove(lane.worktreePath)
			const now = new Date().toISOString()
			return rt.store.transitionLane(lane, { ...lane, closedAt: now, mergedAt: now, metadata: { ...lane.metadata, landed, noDiff } }, { kind: 'closed', landed, noDiff })
		} catch (error) { throw new Error(`Lane close state preserved at ${mergePath}; Lane remains open. ${error instanceof Error ? error.message : String(error)}`) }
	})
}

async function repoLaneWorkspaceClean(rt: RepoLaneRuntime, workspace: string): Promise<boolean> {
	const inventory = await createRepoGit(workspace).readPathInventory()
	const store = path.relative(workspace, rt.store.identity.filePath)
	const registered = await rt.git.worktreeList()
	const worktrees = registered.map((w) => path.relative(workspace, w.path)).filter((p) => p && !p.startsWith('..') && !path.isAbsolute(p))
	const owned = (p: string) => p === store || p.startsWith(`${store}.`) || p.startsWith(`${store}-`)
		|| worktrees.some((w) => p === w || p === `${w}/` || p.startsWith(`${w}/`))
	if (inventory.tracked.some(owned)) throw new Error('Tracked Lane/store runtime collision requires human resolution.')
	return inventory.dirty.every(owned)
}

const LANE_SCHEMA_VERSION = 1

export const lanePipe = v.object({
	schemaVersion: v.is(LANE_SCHEMA_VERSION),
	id: v.string(),
	title: v.string(),
	branch: v.string(),
	targetBranch: v.string(),
	worktreePath: v.string(),
	createdAt: v.string(),
	closedAt: v.nullable(v.string()),
	mergedAt: v.nullable(v.string()),
})

export type Lane = PipeOutput<typeof lanePipe>
export type LaneState = 'open' | 'dirty' | 'missing-worktree' | 'missing-branch' | 'closed' | 'conflict'

type GitWorktree = Awaited<ReturnType<GitOps['worktreeList']>>[number]

export function laneBranchName(id: string, title: string): string {
	return `lane-${id}-${slugify(title)}`
}

export function laneWorktreePath(projectRoot: string, id: string): string {
	return path.resolve(projectRoot, '.trowel', 'worktrees', 'lanes', id)
}

export function laneMergeWorktreePath(projectRoot: string, id: string): string {
	return path.resolve(projectRoot, '.trowel', 'worktrees', 'lanes', `${id}-merge`)
}

async function withLaneStore<T>(projectRoot: string, initialize: boolean, fn: (store: WorkflowStore) => Promise<T>): Promise<T> {
	const resolution = await loadConfig(projectRoot)
	const store = await getStorage(resolution.config.storage, resolution.projectRoot, resolution.projectRoot, initialize)
	try { return await fn(store) } finally { await store.close() }
}

export async function allocateNextLaneId(projectRoot: string): Promise<string> {
	return withLaneStore(projectRoot, true, (store) => store.allocateLaneId())
}

export async function writeLane(projectRoot: string, lane: Lane): Promise<void> {
	await withLaneStore(projectRoot, true, async (store) => {
		const { schemaVersion: _version, ...fields } = lane
		const current = await store.read(laneSchema, lane.id)
		const row = { ...fields, metadata: current?.metadata ?? {} }
		if (current) await store.transitionLane(current, row, { kind: 'lane-updated' })
		else await store.insertLane(row)
	})
}

export async function readLane(projectRoot: string, id: string): Promise<Lane | null> {
	return withLaneStore(projectRoot, false, async (store) => {
		const row = await store.read(laneSchema, id)
		if (!row) return null
		const { metadata: _metadata, ...fields } = row
		return { schemaVersion: LANE_SCHEMA_VERSION, ...fields }
	})
}

export async function listLanes(projectRoot: string): Promise<Lane[]> {
	return withLaneStore(projectRoot, false, async (store) => (await store.list(laneSchema)).map(({ metadata: _metadata, ...fields }) => ({ schemaVersion: LANE_SCHEMA_VERSION, ...fields })).sort((a, b) => b.createdAt.localeCompare(a.createdAt)))
}

export async function markLaneClosed(projectRoot: string, id: string, at: string): Promise<Lane> {
	const lane = await readLane(projectRoot, id)
	if (!lane) throw new Error(`Lane '${id}' not found`)
	const closed = { ...lane, closedAt: at, mergedAt: at }
	await writeLane(projectRoot, closed)
	return closed
}

export async function computeLaneState(projectRoot: string, lane: Lane, git: GitOps): Promise<LaneState> {
	const worktrees = await git.worktreeList()
	for (const rule of laneStateRules(projectRoot, lane, git, worktrees)) {
		const state = await rule()
		if (state) return state
	}
	return 'open'
}

type LaneStateRule = () => Promise<LaneState | null> | LaneState | null

function laneStateRules(projectRoot: string, lane: Lane, git: GitOps, worktrees: GitWorktree[]): LaneStateRule[] {
	return [
		() => lane.closedAt !== null ? 'closed' : null,
		() => hasMergeWorktree(projectRoot, lane, worktrees) ? 'conflict' : null,
		async () => (await git.localBranchExists(lane.branch)) ? null : 'missing-branch',
		() => hasLaneWorktree(lane, worktrees) ? null : 'missing-worktree',
		async () => (await git.isWorkingTreeCleanIn(lane.worktreePath)) ? null : 'dirty',
	]
}

function hasLaneWorktree(lane: Lane, worktrees: GitWorktree[]): boolean {
	return worktrees.some((w) => pathsEqual(w.path, lane.worktreePath))
}

function hasMergeWorktree(projectRoot: string, lane: Lane, worktrees: GitWorktree[]): boolean {
	const mergePath = laneMergeWorktreePath(projectRoot, lane.id)
	return worktrees.some((w) => pathsEqual(w.path, mergePath))
}

function pathsEqual(a: string, b: string): boolean {
	return path.resolve(a) === path.resolve(b)
}

export { pathExists }

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterEach } = import.meta.vitest
	const { mkdtemp, rm, readFile } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')
	const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')

	function lane(overrides: Partial<Lane> = {}): Lane {
		const id = '1'
		const title = 'Add cache invalidation'
		const defaults: Lane = {
			schemaVersion: 1,
			id,
			title,
			branch: laneBranchName(id, title),
			targetBranch: 'main',
			worktreePath: laneWorktreePath('/tmp/project', id),
			createdAt: '2026-01-01T00:00:00.000Z',
			closedAt: null,
			mergedAt: null,
		}
		return { ...defaults, ...overrides }
	}

	describe('lanes', () => {
		let root: string

		beforeEach(async () => {
			root = await mkdtemp(path.join(tmpdir(), 'trowel-lanes-'))
			await mkdir(path.join(root, '.trowel'))
			await writeFile(path.join(root, '.trowel/config.json'), JSON.stringify({ storage: { type: 'json', path: 'state.json' }, harness: { type: 'claude' } }))
		})

		afterEach(async () => {
			await rm(root, { recursive: true, force: true })
		})

		test('laneBranchName matches lane-<id>-<slug(title)> and allows empty slug', () => {
			expect(laneBranchName('17', 'Add cache invalidation')).toBe('lane-17-add-cache-invalidation')
			expect(laneBranchName('17', '!!!')).toBe('lane-17-')
		})

		test('allocateNextLaneId uses Repo counter, independent of old open/closed metadata', async () => {
			await writeLane(root, lane({ id: '1', closedAt: null }))
			await writeLane(root, lane({ id: '2', closedAt: '2026-01-02T00:00:00.000Z', mergedAt: '2026-01-02T00:00:00.000Z' }))
			expect(await allocateNextLaneId(root)).toBe('1')
			expect(await allocateNextLaneId(root)).toBe('2')
		})

		test('listLanes returns newest first by createdAt and includes closed lanes', async () => {
			await writeLane(root, lane({ id: '1', createdAt: '2026-01-01T00:00:00.000Z' }))
			await writeLane(root, lane({ id: '2', createdAt: '2026-01-02T00:00:00.000Z', closedAt: '2026-01-03T00:00:00.000Z', mergedAt: '2026-01-03T00:00:00.000Z' }))
			expect((await listLanes(root)).map((l) => l.id)).toEqual(['2', '1'])
		})

		test('readLane ignores preserved malformed legacy metadata, using only Repo authority', async () => {
			await mkdir(path.join(root, '.trowel', 'lanes'), { recursive: true })
			await writeFile(path.join(root, '.trowel', 'lanes', '1.json'), '{"id":1}', 'utf8')
			await allocateNextLaneId(root)
			expect(await readLane(root, '1')).toBeNull()
			expect(await readFile(path.join(root, '.trowel', 'lanes', '1.json'), 'utf8')).toBe('{"id":1}')
		})

		test('readLane ignores obsolete baseRef metadata from older Lane records', async () => {
			await writeLane(root, lane({ id: '1' }))
			await mkdir(path.join(root, '.trowel', 'lanes'), { recursive: true })
			await writeFile(path.join(root, '.trowel', 'lanes', '1.json'), `${JSON.stringify({ ...lane({ id: '1' }), baseRef: 'HEAD' }, null, 2)}\n`, 'utf8')

			const parsed = await readLane(root, '1')

			expect(parsed).toMatchObject({ id: '1', targetBranch: 'main' })
			expect(parsed).not.toHaveProperty('baseRef')
		})

		test('markLaneClosed records closedAt and mergedAt without deleting metadata', async () => {
			await writeLane(root, lane({ id: '1' }))
			await markLaneClosed(root, '1', '2026-01-04T00:00:00.000Z')
			expect(await readLane(root, '1')).toMatchObject({ closedAt: '2026-01-04T00:00:00.000Z', mergedAt: '2026-01-04T00:00:00.000Z' })
		})

		test('computeLaneState distinguishes closed, dirty, missing branch, and missing worktree', async () => {
			const open = lane({ id: '1', branch: 'lane-1-x', worktreePath: '/tmp/lane-1' })
			await expect(computeLaneState(root, { ...open, closedAt: '2026-01-01T00:00:00.000Z' }, noopGitOps())).resolves.toBe('closed')
			await expect(computeLaneState(root, open, noopGitOps({ localBranchExists: async () => false }))).resolves.toBe('missing-branch')
			await expect(computeLaneState(root, open, noopGitOps({ worktreeList: async () => [] }))).resolves.toBe('missing-worktree')
			await expect(computeLaneState(root, open, noopGitOps({ worktreeList: async () => [{ path: '/tmp/lane-1', branch: 'lane-1-x', head: '1' }], isWorkingTreeCleanIn: async () => false }))).resolves.toBe('dirty')
		})
	})
}
