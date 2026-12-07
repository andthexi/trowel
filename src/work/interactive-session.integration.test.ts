import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, expect, test } from 'vitest'

import { spawnHarness, waitForChildExit } from '../harnesses/process.ts'
import { laneSchema, maximumOutputChunkBytes } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { continueRepoLane, startRepoLane } from './lanes.ts'

let f: Awaited<ReturnType<typeof setupTestRepo>>, store: WorkflowStore
beforeEach(async () => {
	f = await setupTestRepo({ prefix: 'trowel-s8-interactive-' })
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
function runtime(script: string) {
	return {
		projectRoot: f.root,
		invocationCwd: f.root,
		store,
		git: createRepoGit(f.root),
		cwdGit: createRepoGit(f.root),
		confirm: async () => true,
		stdout: () => {},
		promptText: 'local session',
		copyToWorktree: async () => {},
		launch: async ({ cwd }: { cwd: string }) => {
			const child = spawnHarness(process.execPath, ['-e', script], { cwd, stdio: ['pipe', 'pipe', 'pipe'] })
			child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		},
	}
}
type OutputEvent = {
	kind: string
	sessionId: string
	stream: string
	payload: string
	sequence: string
	encodedBytes: number
}
function output(lane: { metadata: Record<string, unknown> }) {
	return (lane.metadata.history as OutputEvent[]).filter((e) => e.kind === 'output-chunk')
}

test('large UTF-8 stdout/stderr are bounded and durably appended before physical exit with fresh continuation history', async () => {
	const payload = 'é🙂'.repeat(30_000),
		error = 'stderr payload\n'
	let liveAppend = false
	const transition = store.transitionLane.bind(store)
	store.transitionLane = async (expected, next, event) => {
		if (event.kind === 'output-chunk') liveAppend ||= next.metadata.writerState === 'running'
		return transition(expected, next, event)
	}
	const rt = runtime(`process.stdout.write('é🙂'.repeat(30000));process.stderr.write(${JSON.stringify(error)})`)
	const lane = await startRepoLane(rt, 'Large output')
	await store.close()
	store = await WorkflowStore.open({
		filePath: path.join(f.root, '.trowel/workflow.json'),
		projectRoot: f.root,
		projectId: f.root,
	})
	const reopened = (await store.read(laneSchema, lane.id))!,
		chunks = output(reopened)
	expect(liveAppend).toBe(true)
	expect(
		chunks
			.filter((e) => e.stream === 'stdout')
			.map((e) => e.payload)
			.join(''),
	).toBe(payload)
	expect(
		chunks
			.filter((e) => e.stream === 'stderr')
			.map((e) => e.payload)
			.join(''),
	).toBe(error)
	for (const chunk of chunks) {
		expect(chunk.encodedBytes).toBe(Buffer.byteLength(chunk.payload))
		expect(chunk.encodedBytes).toBeLessThanOrEqual(maximumOutputChunkBytes)
	}
	expect(chunks.filter((e) => e.stream === 'stdout').map((e) => e.sequence)).toEqual(['1', '2', '3'])
	const continued = await continueRepoLane({ ...runtime("console.log('continued')"), store }, lane.id)
	expect(output(continued).filter((e) => e.sessionId === lane.metadata.outputSessionId)).toEqual(chunks)
})

test('SIGINT signals only retained original child, flushes final output and persists stopped interruption without cleanup', async () => {
	const rt = runtime(
		"process.on('SIGINT',()=>{process.stdout.write('stopped output\\n');process.exit(0)});console.log('ready');setInterval(()=>{},1000)",
	)
	const launch = rt.launch
	rt.launch = async (args) => {
		const handle = await launch(args)
		handle.child.stdout?.once('data', () => {
			process.emit('SIGINT')
		})
		return handle
	}
	await expect(startRepoLane(rt, 'Interrupted')).rejects.toThrow(/unfinished work preserved/)
	const lane = (await store.list(laneSchema))[0]!
	expect(lane.metadata.writerState).toBe('stopped')
	expect(lane.metadata.history).toContainEqual(expect.objectContaining({ kind: 'stop-requested' }))
	expect(lane.metadata.history).toContainEqual(
		expect.objectContaining({ kind: 'session-stopped', interrupted: true }),
	)
	expect(
		output(lane)
			.map((e) => e.payload)
			.join(''),
	).toContain('stopped output\n')
	expect(await readFile(path.join(lane.worktreePath, 'README.md'), 'utf8')).toBe('x\n')
})

test('output persistence failure holds result but observes original child close and preserves source', async () => {
	const transition = store.transitionLane.bind(store)
	store.transitionLane = async (expected, next, event) => {
		if (event.kind === 'output-chunk') throw new Error('output store failure')
		return transition(expected, next, event)
	}
	await expect(startRepoLane(runtime("console.log('must persist')"), 'Log failure')).rejects.toThrow(
		/output store failure/,
	)
	const lane = (await store.list(laneSchema))[0]!
	expect(lane.metadata.writerState).toBe('stopped')
	expect(lane.metadata.terminal).toMatchObject({ code: 0, signal: null })
	expect(lane.metadata.history).toContainEqual(expect.objectContaining({ kind: 'session-held' }))
	expect(lane.metadata.state).toBe('held')
	expect(lane.metadata.history).toContainEqual(
		expect.objectContaining({
			kind: 'session-stopped',
			failedChunks: [expect.objectContaining({ payload: 'must persist\n' })],
		}),
	)
	expect(await readFile(path.join(lane.worktreePath, 'README.md'), 'utf8')).toBe('x\n')
	await writeFile(path.join(lane.worktreePath, 'manual.txt'), 'preserved\n')
})
