import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, expect, test } from 'vitest'

import { spawnHarness, waitForChildExit } from '../harnesses/process.ts'
import { changeSchema, grillSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { runChangeStart } from './change-start.ts'
import { resolveRepoGrill } from './grill-repo.ts'

let f: Awaited<ReturnType<typeof setupTestRepo>>, store: WorkflowStore
beforeEach(async () => {
	f = await setupTestRepo({ prefix: 'trowel-s8-grill-' })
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
		store,
		changeStartPromptText: 'qualified instruction',
		initialPrompt: 'initial request',
		preflight: async () => {},
		confirm: async (_message: string) => true,
		stdout: () => {},
		launch: async ({ outputPath }: { outputPath: string }) => {
			const child = spawnHarness(
				process.execPath,
				[
					'-e',
					"require('node:fs').writeFileSync(process.argv[1],JSON.stringify({outcome:'no-change',reason:'no repository work'}));console.log('captured public output')",
					outputPath,
				],
				{ cwd: f.root, stdio: ['pipe', 'pipe', 'pipe'] },
			)
			child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		},
	}
}
test('real child result admitted to Repo before transport cleanup; legacy output/source never touched', async () => {
	const legacy = path.join(f.root, '.trowel/start-change-out.json'),
		instructions = path.join(f.root, 'AGENTS.md')
	await writeFile(legacy, 'legacy malformed authority\n')
	await writeFile(instructions, 'manual instructions\n')
	const result = await resolveRepoGrill(runtime())
	expect(result.spec).toEqual({ outcome: 'no-change', reason: 'no repository work' })
	expect((await store.read(grillSchema, result.request.id))?.acceptedOutcome).toBe(JSON.stringify(result.spec))
	expect(result.request.snapshot.writerState).toBe('stopped')
	expect(await readFile(legacy, 'utf8')).toBe('legacy malformed authority\n')
	expect(await readFile(instructions, 'utf8')).toBe('manual instructions\n')
	await expect(readFile(String(result.request.snapshot.outputPath))).rejects.toMatchObject({ code: 'ENOENT' })
	const rt = runtime()
	rt.launch = async () => {
		throw new Error('resume may not relaunch')
	}
	expect((await resolveRepoGrill(rt)).request.id).toBe(result.request.id)
})
test('unproven prior interactive writer holds even when original controller is gone', async () => {
	const now = new Date().toISOString()
	await store.insertGrill({
		id: randomUUID(),
		initialRequest: 'prior',
		acceptedOutcome: null,
		materializedChangeId: null,
		resumeDisposition: 'pending',
		createdAt: now,
		updatedAt: now,
		snapshot: { writerState: 'running', ownerPid: 999999 },
	})
	await expect(resolveRepoGrill(runtime())).rejects.toThrow(/cessation is unproven/)
})
test('missing new-store existing Change outcome is held without legacy lookup or materialization', async () => {
	const rt = runtime()
	rt.launch = async ({ outputPath }) => {
		const child = spawnHarness(
			process.execPath,
			[
				'-e',
				"require('node:fs').writeFileSync(process.argv[1],JSON.stringify({outcome:'existing-change',changeId:'99',reason:'legacy only'}))",
				outputPath,
			],
			{ cwd: f.root, stdio: ['pipe', 'pipe', 'pipe'] },
		)
		child.stdin?.end()
		return { child, waitForExit: waitForChildExit(child) }
	}
	await expect(resolveRepoGrill(rt)).rejects.toThrow(/missing new-store/)
	expect((await store.list(grillSchema))[0]?.acceptedOutcome).toBeNull()
})

test('command accepts no-change without creating a Change; exact applied instruction and public output survive reopen', async () => {
	await runChangeStart({ ...runtime(), git: createRepoGit(f.root) })
	await store.close()
	store = await WorkflowStore.open({
		filePath: path.join(f.root, '.trowel/workflow.json'),
		projectRoot: f.root,
		projectId: f.root,
	})
	const request = (await store.list(grillSchema))[0]!
	expect(request.resumeDisposition).toBe('accepted')
	expect(await store.list(changeSchema)).toEqual([])
	expect(request.snapshot.instructions).toContain('qualified instruction')
	expect(
		(request.snapshot.history as Array<{ kind: string; payload?: string }>)
			.filter((e) => e.kind === 'output-chunk')
			.map((e) => e.payload)
			.join(''),
	).toBe('captured public output\n')
	expect(request.snapshot.terminal).toMatchObject({ code: 0, signal: null })
})

test('existing new-store Change accepted without updating it or relaunching a resumed outcome', async () => {
	const now = new Date().toISOString()
	const change = {
		id: '1',
		title: 'New-store work',
		body: 'untouched',
		targetBranch: 'main',
		changeBranch: 'change-1-work',
		createdAt: now,
		closedAt: null,
		activeRevisionId: null,
		materialization: {},
	}
	await store.admitChange(change, {
		id: randomUUID(),
		changeId: change.id,
		operationId: null,
		kind: 'fixture-creation',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: now,
	})
	await store.insertGrill({
		id: randomUUID(),
		initialRequest: 'prior request',
		acceptedOutcome: JSON.stringify({ outcome: 'existing-change', changeId: '1', reason: 'covered' }),
		resumeDisposition: 'pending',
		materializedChangeId: null,
		createdAt: now,
		updatedAt: now,
		snapshot: { writerState: 'stopped' },
	})
	const rt = runtime()
	rt.launch = async () => {
		throw new Error('resume must not launch')
	}
	await runChangeStart({ ...rt, git: createRepoGit(f.root) })
	expect(await store.read(changeSchema, '1')).toEqual(change)
	expect((await store.list(grillSchema))[0]?.resumeDisposition).toBe('accepted')
})

test('human discard keeps old request/outcome/history and dirty source; fresh outcome has new identity', async () => {
	const first = await resolveRepoGrill(runtime())
	await writeFile(path.join(f.root, 'README.md'), 'manual source\n')
	const rt = runtime()
	rt.confirm = async (message) => !message.startsWith('Resume')
	const next = await resolveRepoGrill(rt)
	expect(next.request.id).not.toBe(first.request.id)
	const prior = (await store.read(grillSchema, first.request.id))!
	expect(prior.resumeDisposition).toBe('discarded')
	expect(prior.acceptedOutcome).toBe(first.request.acceptedOutcome)
	expect(prior.snapshot.history).toEqual([
		...(first.request.snapshot.history as unknown[]),
		expect.objectContaining({ kind: 'discarded' }),
	])
	expect(await readFile(path.join(f.root, 'README.md'), 'utf8')).toBe('manual source\n')
})

test.each(['missing', 'malformed', 'nonzero', 'replaced'])(
	'invalid real child result %s remains pending with stopped writer and no accepted outcome',
	async (kind) => {
		const rt = runtime()
		rt.launch = async ({ outputPath }) => {
			const script =
				kind === 'missing'
					? ''
					: kind === 'malformed'
						? "require('node:fs').writeFileSync(process.argv[1],'{bad')"
						: kind === 'nonzero'
							? 'process.exit(7)'
							: "const fs=require('node:fs');fs.unlinkSync(process.argv[1]);fs.writeFileSync(process.argv[1],JSON.stringify({outcome:'no-change',reason:'replaced'}))"
			const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
				cwd: f.root,
				stdio: ['pipe', 'pipe', 'pipe'],
			})
			child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		}
		await expect(resolveRepoGrill(rt)).rejects.toThrow()
		const request = (await store.list(grillSchema))[0]!
		expect(request.acceptedOutcome).toBeNull()
		expect(request.resumeDisposition).toBe('pending')
		expect(request.snapshot.writerState).toBe('stopped')
		expect(request.snapshot.history).toContainEqual(expect.objectContaining({ kind: 'held' }))
	},
)

test('transport preparation failure records no-launch stopped state and preserves unknown transport', async () => {
	await writeFile(path.join(f.root, '.trowel/transports'), 'unknown existing file\n')
	const rt = runtime()
	rt.launch = async () => {
		throw new Error('transport failure may not launch')
	}
	await expect(resolveRepoGrill(rt)).rejects.toThrow()
	const request = (await store.list(grillSchema))[0]!
	expect(request.snapshot.writerState).toBe('stopped')
	expect(request.snapshot.history).toContainEqual(expect.objectContaining({ kind: 'held', launchAttempted: false }))
	expect(await readFile(path.join(f.root, '.trowel/transports'), 'utf8')).toBe('unknown existing file\n')
})

test('failed Grill cessation and held writes retain terminal persistence as AggregateError cause', async () => {
	const transition = store.transitionGrill.bind(store),
		terminalError = new Error('terminal write fault'),
		heldError = new Error('held receipt fault')
	store.transitionGrill = async (expected, next, event) => {
		if (event.kind === 'writer-stopped') throw terminalError
		if (event.kind === 'held') throw heldError
		return transition(expected, next, event)
	}
	let failure: unknown
	try {
		await resolveRepoGrill(runtime())
	} catch (error) {
		failure = error
	}
	expect(failure).toBeInstanceOf(AggregateError)
	const aggregate = failure as AggregateError
	expect(aggregate.message).toMatch(/held; cessation receipt persistence failed/)
	expect(aggregate.errors).toEqual([terminalError, heldError])
	expect(aggregate.errors[0]).toBe(terminalError)
	expect(aggregate.errors[1]).toBe(heldError)
	expect(aggregate.cause).toBe(terminalError)
	const request = (await store.list(grillSchema))[0]!
	expect(request.snapshot.writerState).toBe('running')
	expect(request.acceptedOutcome).toBeNull()
	expect(await readFile(String(request.snapshot.outputPath), 'utf8')).toBe(
		JSON.stringify({ outcome: 'no-change', reason: 'no repository work' }),
	)
	expect(request.snapshot.history).not.toContainEqual(expect.objectContaining({ kind: 'held' }))
})

test('failed launch without original handle remains unknown, not inferred stopped from rejected Promise', async () => {
	const rt = runtime()
	rt.launch = async () => {
		throw new Error('unobservable launch outcome')
	}
	await expect(resolveRepoGrill(rt)).rejects.toThrow(/unobservable launch/)
	const request = (await store.list(grillSchema))[0]!
	expect(request.snapshot.writerState).toBe('unknown')
	await expect(resolveRepoGrill(runtime())).rejects.toThrow(/cessation is unproven/)
})
