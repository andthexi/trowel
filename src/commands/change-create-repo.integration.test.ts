import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { spawnHarness, waitForChildExit } from '../harnesses/process.ts'
import { changeSchema, grillSchema, receiptSchema, revisionSchema, sliceSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { finishWorkflowAbort, requestWorkflowAbort } from '../work/workflow-abort.ts'
import { runChangeCreate } from './change-create.ts'
import { runChangeStart } from './change-start.ts'

let f: Awaited<ReturnType<typeof setupTestRepoWithBare>>
let store: WorkflowStore
beforeEach(async () => {
	f = await setupTestRepoWithBare({ prefix: 'trowel-s8-create-' })
	await mkdir(path.join(f.work, '.trowel'), { recursive: true })
	await writeFile(
		path.join(f.work, '.trowel/config.json'),
		JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	)
	store = await WorkflowStore.open({
		filePath: path.join(f.work, '.trowel/workflow.json'),
		projectRoot: f.work,
		projectId: f.work,
		initialize: true,
	})
})
afterEach(async () => {
	await store?.close()
	await f?.cleanup()
})
const raw = JSON.stringify({
	outcome: 'create-change',
	change: { title: 'Repo creation', body: 'complete approved input' },
	slices: [
		{ title: 'First', body: 'first contract', blockedBy: [1], readyForAgent: true },
		{ title: 'Second', body: 'second contract', blockedBy: [], readyForAgent: false },
	],
})
function runtime() {
	return { projectRoot: f.work, store, git: createRepoGit(f.work), stdout: (_s: string) => {} }
}

test('complete creation activates exact initial revision with null Slice branches and only Change ref', async () => {
	const git = createRepoGit(f.work),
		head = await git.readCommit('HEAD')
	await runChangeCreate(runtime(), raw)
	const change = await store.read(changeSchema, '1')
	expect(change?.activeRevisionId).not.toBeNull()
	const revision = await store.read(revisionSchema, change!.activeRevisionId!)
	const slices = await store.list(sliceSchema)
	expect(revision?.blockerGraph).toEqual({ '2': ['3'], '3': [] })
	expect(slices.map(({ id, readyForAgent, blockedBy }) => ({ id, readyForAgent, blockedBy }))).toEqual([
		{ id: '2', readyForAgent: true, blockedBy: ['3'] },
		{ id: '3', readyForAgent: false, blockedBy: [] },
	])
	expect(slices.map((s) => s.sliceBranch)).toEqual([null, null])
	expect(change?.materialization.state).toBe('complete')
	expect(await git.currentBranch()).toBe('change-1-repo-creation')
	expect(await git.readCommit('HEAD')).toEqual(head)
	expect(await git.readRemoteBranch('change-1-repo-creation')).toBe(head.sha)
	expect(await git.readCommit('refs/heads/change-1-repo-creation')).toEqual(head)
	expect(await git.readRemoteBranch('change-1/slice-2-first')).toBeNull()
	expect(await git.readRemoteBranch('change-1/slice-3-second')).toBeNull()
	expect((await store.readHistory(receiptSchema)).some((r) => r.kind === 'creation-completed')).toBe(true)
})

describe('two dirty non-main creations', () => {
	const literal = 'new [literal] with spaces.txt'
	beforeEach(async () => {
		const started = performance.now()
		await exec('git', ['-C', f.work, 'checkout', '-q', '-b', 'develop'])
		await writeFile(path.join(f.work, 'README.md'), 'manual tracked edit\n')
		await writeFile(path.join(f.work, literal), 'manual untracked\n')
		await writeFile(path.join(f.work, '.trowel/lock'), randomUUID())
		await writeFile(path.join(f.work, '.trowel/manual-note.txt'), 'user-owned trowel note\n')
		await runChangeCreate(runtime(), raw)
		expect(performance.now() - started, 'first dirty Create exceeded original 5000ms').toBeLessThanOrEqual(5000)
	})
	test('two dirty non-main creations preserve untracked authority/lock and literal user paths', async () => {
		await runChangeCreate(runtime(), raw)
		const changes = await store.list(changeSchema)
		expect(changes.map(({ id, title, body }) => ({ id, title, body }))).toEqual([
			{ id: '1', title: 'Repo creation', body: 'complete approved input' },
			{ id: '4', title: 'Repo creation', body: 'complete approved input' },
		])
		expect(changes.map((c) => c.id)).toEqual(['1', '4'])
		expect((await store.read(changeSchema, '1'))?.targetBranch).toBe('develop')
		expect(await readFile(path.join(f.work, literal), 'utf8')).toBe('manual untracked\n')
		expect(await readFile(path.join(f.work, 'README.md'), 'utf8')).toBe('manual tracked edit\n')
		expect(await readFile(store.identity.filePath, 'utf8')).toContain('complete approved input')
		expect((await exec('git', ['-C', f.work, 'stash', 'list'])).stdout).not.toBe('')
		expect(await readFile(path.join(f.work, '.trowel/manual-note.txt'), 'utf8')).toBe('user-owned trowel note\n')
		expect(
			(await store.readHistory(receiptSchema)).find((r) => r.kind === 'creation-stash-recorded')?.payload.paths,
		).toContain('.trowel/manual-note.txt')
	})
})

test('invalid input has no store, Git or remote effects', async () => {
	const bytes = await readFile(store.identity.filePath),
		refs = await createRepoGit(f.work).readRefInventory()
	await expect(runChangeCreate(runtime(), '{}')).rejects.toThrow(/Invalid change create JSON/)
	expect(await readFile(store.identity.filePath)).toEqual(bytes)
	expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
})

test('branch publication failure preserves complete reserved input and a nondispatchable Change', async () => {
	await exec('git', ['-C', f.work, 'remote', 'remove', 'origin'])
	await expect(runChangeCreate(runtime(), raw)).rejects.toThrow()
	const changes = await store.list(changeSchema)
	expect(changes).toHaveLength(1)
	for (const change of changes) {
		expect(change.activeRevisionId).toBeNull()
		expect(change.materialization.spec).toEqual(JSON.parse(raw))
	}
})

test('post-reservation remote publication refusal preserves exact input, stash, Target branch and inactive Revision on reopen', async () => {
	const target = await createRepoGit(f.work).readCommit('refs/heads/main')
	await writeFile(path.join(f.work, 'README.md'), 'staged user work\n')
	await exec('git', ['-C', f.work, 'add', 'README.md'])
	await writeFile(
		path.join(f.bare, 'hooks/pre-receive'),
		'#!/bin/sh\nwhile read old next ref; do\ncase "$ref" in *change-1-repo-creation) exit 1;; esac\ndone\n',
		{ mode: 0o755 },
	)
	await expect(runChangeCreate(runtime(), raw)).rejects.toThrow()
	await store.close()
	store = await WorkflowStore.open({
		filePath: path.join(f.work, '.trowel/workflow.json'),
		projectRoot: f.work,
		projectId: f.work,
	})
	const change = (await store.list(changeSchema))[0]!
	expect(change.activeRevisionId).toBeNull()
	expect(change.materialization.spec).toEqual(JSON.parse(raw))
	expect(change.materialization.reservedSliceIds).toEqual(['2', '3'])
	expect((await store.list(sliceSchema)).map((s) => s.id)).toEqual(['2', '3'])
	const history = await store.readHistory(receiptSchema)
	expect(history.filter((r) => r.kind === 'creation-branch-confirmed').map((r) => r.payload.branch)).toEqual([])
	const stash = history.find((r) => r.kind === 'creation-stash-recorded')?.payload.stash as string
	expect(stash).toMatch(/^[0-9a-f]{40}$/)
	expect(await createRepoGit(f.work).currentBranch()).toBe('main')
	expect(await readFile(path.join(f.work, 'README.md'), 'utf8')).toBe('staged user work\n')
	expect((await exec('git', ['-C', f.work, 'show', `${stash}:README.md`])).stdout).toBe('staged user work\n')
	expect((await exec('git', ['-C', f.work, 'diff', '--cached'])).stdout).toContain('staged user work')
	expect(await createRepoGit(f.work).readRemoteBranch('change-1-repo-creation')).toBeNull()
	expect(await createRepoGit(f.work).localBranchExists('change-1-repo-creation')).toBe(true)
	expect(await createRepoGit(f.work).readCommit('refs/heads/main')).toEqual(target)
	for (const branch of ['change-1/slice-2-first', 'change-1/slice-3-second']) {
		expect(await createRepoGit(f.work).localBranchExists(branch)).toBe(false)
		expect(await createRepoGit(f.work).readRemoteBranch(branch)).toBeNull()
	}
	expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'creation-branch-confirmed')).toEqual([])
	expect(await createRepoGit(f.work).currentBranch()).toBe('main')
})

test.each(['before-first-ref', 'before-first-publication', 'after-first-publication', 'before-completion'] as const)(
	'creation refuses subsequent effects and initial activation after separate-Repo Abort at %s',
	async (boundary) => {
		await exec('git', ['-C', f.work, 'add', '.trowel/config.json'])
		await exec('git', ['-C', f.work, 'commit', '-q', '-m', 'creation Abort fixture config'])
		const peer = await WorkflowStore.open(store.identity)
		try {
			const rt = runtime()
			let requestId: string | undefined
			const abort = async () => {
				requestId = randomUUID()
				await requestWorkflowAbort({ store: peer, changeId: '1', requestId })
			}
			if (boundary === 'before-first-ref') {
				const read = rt.git.readRefInventory
				rt.git.readRefInventory = async () => {
					const refs = await read()
					await abort()
					return refs
				}
			} else if (boundary === 'before-first-publication') {
				const create = rt.git.createBranchRef
				rt.git.createBranchRef = async (...args) => {
					await create(...args)
					await abort()
				}
			} else if (boundary === 'after-first-publication') {
				const publish = rt.git.publishNewBranch
				rt.git.publishNewBranch = async (...args) => {
					await publish(...args)
					await abort()
				}
			} else {
				const complete = store.completeInitialCreation.bind(store)
				store.completeInitialCreation = async (args) => {
					await abort()
					return complete(args)
				}
			}
			await expect(runChangeCreate(rt, raw)).rejects.toThrow(/Abort requested/)
			expect(requestId).toBeDefined()
			expect(await createRepoGit(f.work).currentBranch()).toBe(
				boundary === 'before-completion' ? 'change-1-repo-creation' : 'main',
			)
			const change = await peer.read(changeSchema, '1')
			expect(change?.activeRevisionId).toBeNull()
			expect(change?.materialization.state).toBe('pending')
			expect(change?.materialization.spec).toEqual(JSON.parse(raw))
			expect(change?.materialization.reservedSliceIds).toEqual(['2', '3'])
			expect(await peer.list(revisionSchema)).toEqual([])
			const history = await peer.readHistory(receiptSchema)
			expect(history.filter((r) => r.kind === 'change-abort-requested').map((r) => r.id)).toEqual([requestId])
			expect(history.filter((r) => r.kind === 'creation-reserved')).toHaveLength(1)
			expect(history.filter((r) => r.kind === 'creation-completed')).toEqual([])
			expect(history.filter((r) => r.kind === 'creation-failed')).toHaveLength(1)
			const branches = ['change-1-repo-creation', 'change-1/slice-2-first', 'change-1/slice-3-second']
			const confirmed =
				boundary === 'before-completion'
					? branches.slice(0, 1)
					: boundary === 'after-first-publication'
						? branches.slice(0, 1)
						: []
			expect(history.filter((r) => r.kind === 'creation-branch-confirmed').map((r) => r.payload.branch)).toEqual(
				confirmed,
			)
			for (const branch of branches) {
				expect(await createRepoGit(f.work).readRemoteBranch(branch)).toBe(
					confirmed.includes(branch) ? change!.materialization.base : null,
				)
			}
			expect(await createRepoGit(f.work).branchExists(branches[0]!)).toBe(boundary !== 'before-first-ref')
			for (const branch of branches.slice(1)) expect(await createRepoGit(f.work).branchExists(branch)).toBe(false)
		} finally {
			await peer.close()
		}
	},
)

test('unknown creation publication preserves exact partial effect and prevents Abort cleanup', async () => {
	await exec('git', ['-C', f.work, 'add', '.trowel/config.json'])
	await exec('git', ['-C', f.work, 'commit', '-q', '-m', 'creation unknown fixture config'])
	const rt = runtime(),
		publish = rt.git.publishNewBranch
	rt.git.publishNewBranch = async (...args) => {
		await publish(...args)
		throw new Error('creation publication response unknown')
	}
	await expect(runChangeCreate(rt, raw)).rejects.toThrow(/response unknown/)
	const peer = await WorkflowStore.open(store.identity)
	try {
		const requestId = randomUUID()
		await requestWorkflowAbort({ store: peer, changeId: '1', requestId })
		const before = await readFile(store.identity.filePath),
			refs = await createRepoGit(f.work).readRefInventory()
		await expect(
			finishWorkflowAbort(
				{
					store: peer,
					mode: 'abort',
					interactive: false,
					stdout: () => {},
					confirm: async () => false,
					confirmExact: async () => false,
					provider: {
						readPr: async () => {
							throw new Error('No provider discovery authorized')
						},
					},
					closePr: async () => {
						throw new Error('No provider closure authorized')
					},
				},
				'1',
				requestId,
			),
		).rejects.toThrow(/Creation effect outcome unresolved/)
		expect(await readFile(store.identity.filePath)).toEqual(before)
		expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
		expect(await createRepoGit(f.work).readRemoteBranch('change-1-repo-creation')).not.toBeNull()
		const change = await peer.read(changeSchema, '1'),
			history = await peer.readHistory(receiptSchema)
		expect(change?.closedAt).toBeNull()
		expect(change?.activeRevisionId).toBeNull()
		expect(history.filter((r) => r.kind === 'creation-effect-uncertain')).toHaveLength(1)
		expect(history.filter((r) => r.kind === 'change-abandoned' || r.kind === 'creation-completed')).toEqual([])
	} finally {
		await peer.close()
	}
})

test.each(['abort-before-restore', 'restore-response-unknown'] as const)(
	'creation recovery stash effect preserves separate-Repo Abort authority at %s',
	async (boundary) => {
		await exec('git', ['-C', f.work, 'add', '.trowel/config.json'])
		await exec('git', ['-C', f.work, 'commit', '-q', '-m', 'creation restore fixture config'])
		await writeFile(path.join(f.work, 'README.md'), 'retained recovery work\n')
		const peer = await WorkflowStore.open(store.identity)
		try {
			const rt = runtime(),
				insert = store.insertImmutable.bind(store),
				apply = rt.git.applyScopedStash,
				requestId = randomUUID()
			let restores = 0
			store.insertImmutable = async (schema, record) => {
				const result = await insert(schema, record)
				if (schema === receiptSchema && (record as { kind: string }).kind === 'creation-branch-planned') {
					throw new Error('creation branch plan response lost')
				}
				if (
					schema === receiptSchema &&
					(record as { kind: string }).kind === 'creation-failed' &&
					boundary === 'abort-before-restore'
				)
					await requestWorkflowAbort({ store: peer, changeId: '1', requestId })
				return result
			}
			rt.git.applyScopedStash = async (stash) => {
				restores++
				await apply(stash)
				await requestWorkflowAbort({ store: peer, changeId: '1', requestId })
				throw new Error('creation recovery restore response unknown')
			}
			await expect(runChangeCreate(rt, raw)).rejects.toThrow(
				boundary === 'abort-before-restore' ? /Abort requested/ : /restore response unknown/,
			)
			expect(restores).toBe(boundary === 'abort-before-restore' ? 0 : 1)
			const history = await peer.readHistory(receiptSchema),
				stash = history.find((r) => r.kind === 'creation-stash-recorded')!.payload.stash
			expect(stash).toMatch(/^[0-9a-f]{40}$/)
			expect((await exec('git', ['-C', f.work, 'show', `${stash}^3:README.md`])).stdout).toBe(
				'retained recovery work\n',
			)
			expect(history.filter((r) => r.kind === 'creation-recovery-restored')).toEqual([])
			expect(history.filter((r) => r.kind === 'creation-completed' || r.kind === 'change-abandoned')).toEqual([])
			if (boundary === 'restore-response-unknown') {
				const uncertain = history.filter((r) => r.kind === 'creation-effect-uncertain')
				expect(uncertain).toHaveLength(1)
				expect(uncertain[0]?.payload.effect).toBe('recovery-stash-restore')
				expect(await readFile(path.join(f.work, 'README.md'), 'utf8')).toBe('retained recovery work\n')
				const bytes = await readFile(store.identity.filePath)
				await expect(
					finishWorkflowAbort(
						{
							store: peer,
							mode: 'abort',
							interactive: false,
							stdout: () => {},
							confirm: async () => false,
							confirmExact: async () => false,
							provider: {
								readPr: async () => {
									throw new Error('No provider discovery authorized')
								},
							},
							closePr: async () => {
								throw new Error('No provider closure authorized')
							},
						},
						'1',
						requestId,
					),
				).rejects.toThrow(/Creation effect outcome unresolved/)
				expect(await readFile(store.identity.filePath)).toEqual(bytes)
			}
		} finally {
			await peer.close()
		}
	},
)

test('tracked authority collision rejects before stash, reservation or branch mutation', async () => {
	await exec('git', ['-C', f.work, 'add', '.trowel/workflow.json'])
	const bytes = await readFile(store.identity.filePath),
		refs = await createRepoGit(f.work).readRefInventory()
	await expect(runChangeCreate(runtime(), raw)).rejects.toThrow(/Tracked workflow authority/)
	expect(await readFile(store.identity.filePath)).toEqual(bytes)
	expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
	expect((await exec('git', ['-C', f.work, 'stash', 'list'])).stdout).toBe('')
})

test('real Grill create outcome links exactly one complete Change; replay cannot duplicate materialization', async () => {
	const rt = {
		...runtime(),
		initialPrompt: 'request',
		changeStartPromptText: 'grill instructions',
		preflight: async () => {},
		confirm: async () => true,
		launch: async ({ outputPath }: { outputPath: string }) => {
			const child = spawnHarness(
				process.execPath,
				['-e', "require('node:fs').writeFileSync(process.argv[1],process.argv[2])", outputPath, raw],
				{ cwd: f.work, stdio: ['pipe', 'pipe', 'pipe'] },
			)
			child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		},
	}
	await runChangeStart(rt)
	const grill = (await store.list(grillSchema))[0]!,
		change = (await store.list(changeSchema))[0]!
	expect(grill.resumeDisposition).toBe('accepted')
	expect(grill.materializedChangeId).toBe(change.id)
	expect(grill.acceptedOutcome).toBe(raw)
	expect(change.materialization.state).toBe('complete')
	await expect(
		store.transitionGrill(grill, { ...grill, materializedChangeId: '99' }, { kind: 'invalid-relink' }),
	).rejects.toThrow(/cannot be rewritten/)
	expect(await store.list(changeSchema)).toEqual([change])
})

test('busy native runner rejects a second valid create before any marker initialization or mutation', async () => {
	const bytes = await readFile(store.identity.filePath),
		refs = await createRepoGit(f.work).readRefInventory()
	const module = new URL('../storages/workflow-store.ts', import.meta.url).href
	const identity = { filePath: store.identity.filePath, projectRoot: f.work, projectId: f.work }
	const script = `import {WorkflowStore} from ${JSON.stringify(module)};const store=await WorkflowStore.open(${JSON.stringify(identity)});let initialize=0;store.initialize=async()=>{initialize++;throw Error('invalid initialization')};try{await store.withRunnerLock(async()=>{throw Error('second runner entered')},true)}catch(error){console.log(JSON.stringify({reason:error.reason,initialize}))}finally{await store.close()}`
	const observed = await store.withRunnerLock(() => exec(process.execPath, ['--input-type=module', '-e', script]))
	expect(JSON.parse(observed.stdout)).toEqual({ reason: 'busy', initialize: 0 })
	expect(await readFile(store.identity.filePath)).toEqual(bytes)
	expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
})

test('stash restoration failure reports exact retained stash and prevents initial activation without retry', async () => {
	await writeFile(path.join(f.work, 'README.md'), 'user dirty work\n')
	const out: string[] = [],
		rt = runtime()
	rt.stdout = (s: string) => {
		out.push(s)
	}
	let applies = 0
	rt.git.applyScopedStash = async () => {
		applies++
		throw new Error('stash conflict')
	}
	await expect(runChangeCreate(rt, raw)).rejects.toThrow(/stash conflict/)
	const recorded = (await store.readHistory(receiptSchema)).find((r) => r.kind === 'creation-stash-recorded')!
	expect(recorded.payload.stash).toMatch(/^[0-9a-f]{40}$/)
	expect(await createRepoGit(f.work).currentBranch()).toBe('change-1-repo-creation')
	expect(out.join('')).toContain(`Exact retained stash: ${recorded.payload.stash}`)
	expect(out.join('')).toContain('Restore confirmed: false')
	expect((await store.list(changeSchema))[0]?.activeRevisionId).toBeNull()
	expect(applies).toBe(1)
	expect((await exec('git', ['-C', f.work, 'show', `${recorded.payload.stash}^3:README.md`])).stdout).toBe(
		'user dirty work\n',
	)
})

test('post-apply stash acknowledgement loss preserves current bytes and prevents initial activation without retry', async () => {
	await writeFile(path.join(f.work, 'README.md'), 'user dirty work\n')
	const out: string[] = [],
		rt = runtime(),
		apply = rt.git.applyScopedStash
	rt.stdout = (s: string) => {
		out.push(s)
	}
	let applies = 0
	rt.git.applyScopedStash = async (stash) => {
		applies++
		await apply(stash)
		throw new Error('simulated stash apply acknowledgement loss')
	}
	await expect(runChangeCreate(rt, raw)).rejects.toThrow(/simulated stash apply acknowledgement loss/)
	const recorded = (await store.readHistory(receiptSchema)).find((r) => r.kind === 'creation-stash-recorded')!
	expect(recorded.payload.stash).toMatch(/^[0-9a-f]{40}$/)
	expect(await createRepoGit(f.work).currentBranch()).toBe('change-1-repo-creation')
	expect(out.join('')).toContain(`Exact retained stash: ${recorded.payload.stash}`)
	expect(out.join('')).toContain('Restore confirmed: false')
	expect((await store.list(changeSchema))[0]?.activeRevisionId).toBeNull()
	expect(applies).toBe(1)
	expect(await readFile(path.join(f.work, 'README.md'), 'utf8')).toBe('user dirty work\n')
	expect((await exec('git', ['-C', f.work, 'show', `${recorded.payload.stash}^3:README.md`])).stdout).toBe(
		'user dirty work\n',
	)
})
