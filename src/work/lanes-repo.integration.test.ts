import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, expect, test } from 'vitest'

import { closeRepoLane, continueRepoLane, startRepoLane } from './lanes.ts'
import { runRepoLaneList } from '../commands/lane/index.ts'
import { spawnHarness, waitForChildExit } from '../harnesses/process.ts'
import { laneSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'

let f: Awaited<ReturnType<typeof setupTestRepo>>, store: WorkflowStore
beforeEach(async () => {
	f = await setupTestRepo({ prefix: 'trowel-s8-lane-' })
	await mkdir(path.join(f.root, '.trowel'))
	store = await WorkflowStore.open({
		filePath: path.join(f.root, '.trowel/workflow.json'),
		projectRoot: f.root,
		projectId: f.root,
		initialize: true,
	})
})
afterEach(async () => {
	await store?.close()
	await f?.cleanup()
})
function runtime() {
	return {
		projectRoot: f.root,
		invocationCwd: f.root,
		store,
		git: createRepoGit(f.root),
		cwdGit: createRepoGit(f.root),
		confirm: async () => true,
		stdout: () => {},
		promptText: 'human-controlled lane; no automatic commits',
		copyToWorktree: async () => {},
		launch: async ({ cwd }: { cwd: string; promptText: string; initialPrompt?: string }) => {
			const child = spawnHarness(process.execPath, ['-e', "console.log('public Lane output')"], {
				cwd,
				stdio: ['pipe', 'pipe', 'pipe'],
			})
			child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		},
	}
}
test('Repo Lane start/continue preserve dirty invocation and old metadata; fresh real sessions retain physical exit', async () => {
	await writeFile(path.join(f.root, 'README.md'), 'manual dirty work\n')
	await mkdir(path.join(f.root, '.trowel/lanes'))
	await writeFile(path.join(f.root, '.trowel/lanes/99.json'), 'legacy bytes\n')
	const head = await createRepoGit(f.root).readCommit('HEAD')
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Local work')
	expect(lane.id).toBe('1')
	expect(lane.targetBranch).toBe('main')
	expect(lane.metadata.writerState).toBe('stopped')
	expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('manual dirty work\n')
	expect(await createRepoGit(f.root).readCommit('HEAD')).toEqual(head)
	const continued = await continueRepoLane(rt, lane.id)
	const history = continued.metadata.history as Array<{ kind: string; sessionId?: string; payload?: string }>
	expect(history.filter((e) => e.kind === 'session-planned')).toHaveLength(2)
	expect(history.filter((e) => e.kind === 'session-stopped')).toHaveLength(2)
	expect(
		history
			.filter((e) => e.kind === 'output-chunk')
			.map((e) => e.payload)
			.join(''),
	).toBe('public Lane output\npublic Lane output\n')
	expect(new Set(history.filter((e) => e.kind === 'output-chunk').map((e) => e.sessionId)).size).toBe(2)
	expect(await readFile(path.join(f.root, '.trowel/lanes/99.json'), 'utf8')).toBe('legacy bytes\n')
})
test('no-net-diff local close records exact landed source and removes only clean owned worktree', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'No diff')
	const head = await rt.git.readCommit('HEAD')
	const closed = await closeRepoLane(rt, lane.id)
	expect(closed.closedAt).not.toBeNull()
	expect(closed.metadata.noDiff).toBe(true)
	expect(await rt.git.readCommit('HEAD')).toEqual(head)
	expect(await store.read(laneSchema, lane.id)).toEqual(closed)
	await expect(readFile(path.join(lane.worktreePath, 'README.md'))).rejects.toMatchObject({ code: 'ENOENT' })
})
test('dirty Lane close refusal retains source bytes and open Repo projection', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Dirty')
	await writeFile(path.join(lane.worktreePath, 'README.md'), 'unfinished Lane\n')
	await expect(closeRepoLane(rt, lane.id)).rejects.toThrow(/missing\/dirty/)
	expect(await readFile(path.join(lane.worktreePath, 'README.md'), 'utf8')).toBe('unfinished Lane\n')
	expect((await store.read(laneSchema, lane.id))?.closedAt).toBeNull()
})
test('local squash close runs normal hook/editor; failure preserves Lane and Target staged state', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Failure')
	await writeFile(path.join(lane.worktreePath, 'README.md'), 'Lane committed change\n')
	await exec('git', ['-C', lane.worktreePath, 'add', 'README.md'])
	await exec('git', ['-C', lane.worktreePath, 'commit', '-qm', 'user accepted chunk'])
	const before = await rt.git.readCommit('HEAD')
	await writeFile(path.join(f.root, '.git/hooks/pre-commit'), '#!/bin/sh\nexit 7\n', { mode: 0o755 })
	await expect(closeRepoLane(rt, lane.id)).rejects.toThrow(/state preserved/)
	expect(await rt.git.readCommit('HEAD')).toEqual(before)
	expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('Lane committed change\n')
	expect((await store.read(laneSchema, lane.id))?.closedAt).toBeNull()
})

test('successful local squash uses normal editor/hook and records exact local landed commit', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Success')
	await writeFile(path.join(lane.worktreePath, 'README.md'), 'accepted Lane work\n')
	await exec('git', ['-C', lane.worktreePath, 'add', 'README.md'])
	await exec('git', ['-C', lane.worktreePath, 'commit', '-qm', 'user accepted chunk'])
	const oldEditor = process.env.GIT_EDITOR
	process.env.GIT_EDITOR = 'true'
	try {
		const closed = await closeRepoLane(rt, lane.id)
		expect(closed.metadata.noDiff).toBe(false)
		expect(closed.metadata.landed).toBe((await rt.git.readCommit('HEAD')).sha)
		expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('accepted Lane work\n')
	} finally {
		if (oldEditor === undefined) delete process.env.GIT_EDITOR
		else process.env.GIT_EDITOR = oldEditor
	}
})

test('prior unknown Lane writer blocks creation and other same-store effects', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Unknown')
	await store.transitionLane(
		lane,
		{ ...lane, metadata: { ...lane.metadata, writerState: 'unknown' } },
		{ kind: 'fixture-controller-loss' },
	)
	await expect(continueRepoLane(rt, lane.id)).rejects.toThrow(/cessation is unproven/)
	await expect(startRepoLane(rt, 'Other')).rejects.toThrow(/cessation is unproven/)
	await expect(closeRepoLane(rt, lane.id)).rejects.toThrow(/cessation is unproven/)
})

test('detached Target close publishes exact squash via compare-and-swap and preserves invocation branch', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Detached')
	await writeFile(path.join(lane.worktreePath, 'README.md'), 'detached accepted work\n')
	await exec('git', ['-C', lane.worktreePath, 'add', 'README.md'])
	await exec('git', ['-C', lane.worktreePath, 'commit', '-qm', 'accepted chunk'])
	await exec('git', ['-C', f.root, 'checkout', '-qb', 'other'])
	const base = await rt.git.readCommit('refs/heads/main'),
		editor = process.env.GIT_EDITOR
	process.env.GIT_EDITOR = 'true'
	try {
		const closed = await closeRepoLane(rt, lane.id),
			landed = await rt.git.readCommit('refs/heads/main')
		expect(landed.parents).toEqual([base.sha])
		expect(landed.tree).toBe((closed.metadata.closePlan as { tree: string }).tree)
		expect(closed.metadata.landed).toBe(landed.sha)
		expect(await rt.git.currentBranch()).toBe('other')
	} finally {
		if (editor === undefined) delete process.env.GIT_EDITOR
		else process.env.GIT_EDITOR = editor
	}
})

test('source/Target conflict refuses before confirmation or squash and preserves both committed branches', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Conflict')
	await writeFile(path.join(lane.worktreePath, 'README.md'), 'lane conflict\n')
	await exec('git', ['-C', lane.worktreePath, 'add', 'README.md'])
	await exec('git', ['-C', lane.worktreePath, 'commit', '-qm', 'lane chunk'])
	await writeFile(path.join(f.root, 'README.md'), 'target conflict\n')
	await exec('git', ['-C', f.root, 'add', 'README.md'])
	await exec('git', ['-C', f.root, 'commit', '-qm', 'target work'])
	const refs = await rt.git.readRefInventory()
	rt.confirm = async () => {
		throw new Error('must not confirm conflict')
	}
	await expect(closeRepoLane(rt, lane.id)).rejects.toThrow(/Lane close conflict/)
	expect(await rt.git.readRefInventory()).toEqual(refs)
	expect(await readFile(path.join(lane.worktreePath, 'README.md'), 'utf8')).toBe('lane conflict\n')
	expect((await store.read(laneSchema, lane.id))?.closedAt).toBeNull()
})

test('Git cleanup refusal never falls through to filesystem deletion or closes Lane', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Refused cleanup')
	rt.git.worktreeRemove = async () => {
		throw new Error('locked worktree')
	}
	await expect(closeRepoLane(rt, lane.id)).rejects.toThrow(/locked worktree/)
	expect(await readFile(path.join(lane.worktreePath, 'README.md'), 'utf8')).toBe('x\n')
	expect((await store.read(laneSchema, lane.id))?.closedAt).toBeNull()
	expect((await store.read(laneSchema, lane.id))?.metadata.closeIntegration).toMatchObject({ noDiff: true })
})

test('normal commit hook changing approved tree holds acceptance and preserves committed candidate and Lane', async () => {
	const rt = runtime(),
		lane = await startRepoLane(rt, 'Hook drift')
	await writeFile(path.join(lane.worktreePath, 'README.md'), 'accepted Lane work\n')
	await exec('git', ['-C', lane.worktreePath, 'add', 'README.md'])
	await exec('git', ['-C', lane.worktreePath, 'commit', '-qm', 'accepted chunk'])
	await writeFile(path.join(f.root, '.git/hooks/pre-commit'), '#!/bin/sh\nprintf "hook drift\\n" > hook.txt\ngit add hook.txt\n', {
		mode: 0o755,
	})
	const editor = process.env.GIT_EDITOR
	process.env.GIT_EDITOR = 'true'
	try {
		await expect(closeRepoLane(rt, lane.id)).rejects.toThrow(/changed exact approved tree/)
		expect(await readFile(path.join(f.root, 'hook.txt'), 'utf8')).toBe('hook drift\n')
		expect(await readFile(path.join(lane.worktreePath, 'README.md'), 'utf8')).toBe('accepted Lane work\n')
		expect((await store.read(laneSchema, lane.id))?.closedAt).toBeNull()
	} finally {
		if (editor === undefined) delete process.env.GIT_EDITOR
		else process.env.GIT_EDITOR = editor
	}
})

test('unknown Lane branch collision preserves reserved progress and refuses continuation without cleanup', async () => {
	const rt = runtime()
	await exec('git', ['-C', f.root, 'branch', 'lane-1-collision'])
	const refs = await rt.git.readRefInventory()
	await expect(startRepoLane(rt, 'Collision')).rejects.toThrow(/already exists/)
	const lane = (await store.list(laneSchema))[0]!
	expect(lane.metadata.state).toBe('held')
	expect(lane.metadata.history).toContainEqual(expect.objectContaining({ kind: 'creation-held' }))
	expect(await rt.git.readRefInventory()).toEqual(refs)
	await expect(continueRepoLane(rt, lane.id)).rejects.toThrow(/missing or held/)
	const bytes = await readFile(store.identity.filePath),
		out: string[] = []
	await runRepoLaneList({
		store,
		stdout: (s) => {
			out.push(s)
		},
	})
	expect(out.join('')).toBe(`1	held	Collision	lane-1-collision	main\n`)
	expect(await readFile(store.identity.filePath)).toEqual(bytes)
})
