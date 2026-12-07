import { afterEach, beforeEach, describe, test, expect, onTestFinished } from 'vitest'

import { runConfiguredWorkflow } from '../../work/runtime.ts'

async function runConfiguredWorkflowForTest(
	store: Parameters<typeof runConfiguredWorkflow>[0],
	id: string | undefined,
	opts: { loop?: boolean },
	stdout: (s: string) => void,
) {
	await runConfiguredWorkflow(store, { mode: 'work', changeId: id, loop: opts.loop }, stdout)
}

const path = await import('node:path')
const { mkdir, writeFile } = await import('node:fs/promises')
const { performance } = await import('node:perf_hooks')
const { setupTestRepoWithBare } = await import('../../test-utils/git-repo.ts')
const { WorkflowStore } = await import('../../storages/workflow-store.ts')
const { runChangeCreate } = await import('../change-create.ts')
const { changeSchema, operationSchema } = await import('../../storages/models.ts')
const { createRepoGit } = await import('../../utils/git-ops.ts')
const { FixtureLifetime } = await import('../../test-utils/fixture-lifetime.ts')
const lifetimes = new WeakMap<
	AbortSignal,
	InstanceType<typeof import('../../test-utils/fixture-lifetime.ts').FixtureLifetime>
>()
beforeEach(async (context) => {
	const lifetime = new FixtureLifetime()
	lifetimes.set(context.signal, lifetime)
	await lifetime.begin(context.signal)
})
afterEach(async (context) => lifetimes.get(context.signal)?.drain())

type WorkFixture = {
	root: string
	store: Awaited<ReturnType<typeof WorkflowStore.open>>
	git: ReturnType<typeof createRepoGit>
}
async function fixtureOwner(context: { signal: AbortSignal }) {
	const lifetime = lifetimes.get(context.signal)
	if (!lifetime) throw new Error('Missing per-test Work fixture lifetime owner.')
	return lifetime
}

async function createEmptyFixture(context: { signal: AbortSignal }): Promise<WorkFixture> {
	const lifetime = await fixtureOwner(context)
	return lifetime.run(async () => {
		const repo = await setupTestRepoWithBare({ prefix: 'trowel-work-empty-' })
		const root = repo.work
		const cleanupRepo = repo.cleanup
		lifetime.cleanup(() => cleanupRepo())
		await mkdir(path.join(root, '.trowel'), { recursive: true })
		await writeFile(
			path.join(root, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				turn: { maxConcurrent: 2 },
				work: { audit: { change: false, slice: false }, gate: [], loopPollSeconds: 1 },
			}),
		)
		const store = await WorkflowStore.open({
			filePath: path.join(root, '.trowel/workflow.json'),
			projectRoot: root,
			projectId: root,
			initialize: true,
		})
		lifetime.cleanup(() => store.close())
		return { root, store, git: createRepoGit(root) }
	})
}

async function createBranchFixture(
	scope: 'scoped' | 'project',
	context: { signal: AbortSignal },
): Promise<WorkFixture> {
	const lifetime = await fixtureOwner(context)
	return lifetime.run(async () => {
		const repo = await setupTestRepoWithBare({ prefix: 'trowel-work-branches-' })
		const root = repo.work
		const cleanupRepo = repo.cleanup
		lifetime.cleanup(() => cleanupRepo())
		await mkdir(path.join(root, '.trowel'), { recursive: true })
		await writeFile(
			path.join(root, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				turn: { maxConcurrent: 2 },
				work: { audit: { change: false, slice: false }, gate: [], loopPollSeconds: 1 },
			}),
		)
		const store = await WorkflowStore.open({
			filePath: path.join(root, '.trowel/workflow.json'),
			projectRoot: root,
			projectId: root,
			initialize: true,
		})
		lifetime.cleanup(() => store.close())
		const git = createRepoGit(root)
		const base = await git.readCommit('main')
		await git.createBranchRef('release/1.2', base.sha)
		await git.publishNewBranch('release/1.2', base.sha)
		const targets =
			scope === 'scoped'
				? [['release/1.2', 'Change on release target']]
				: [
						['release/1.2', 'Change on release target'],
						['main', 'Change on main target'],
					]
		for (const [target, title] of targets) {
			await git.checkout(target!)
			await runChangeCreate(
				{ projectRoot: root, store, git, stdout: () => {} },
				JSON.stringify({
					outcome: 'create-change',
					change: { title, body: 'Approved Work dispatch contract.' },
					slices: [],
				}),
			)
		}
		return { root, store, git }
	})
}

async function createHeldFixture(
	scope: 'held-scoped' | 'held-project',
	context: { signal: AbortSignal },
): Promise<WorkFixture> {
	const lifetime = await fixtureOwner(context)
	return lifetime.run(async () => {
		const repo = await setupTestRepoWithBare({ prefix: 'trowel-work-held-' })
		const root = repo.work
		const cleanupRepo = repo.cleanup
		lifetime.cleanup(() => cleanupRepo())
		await mkdir(path.join(root, '.trowel'), { recursive: true })
		await writeFile(
			path.join(root, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				turn: { maxConcurrent: 2 },
				work: { audit: { change: false, slice: false }, gate: [], loopPollSeconds: 1 },
			}),
		)
		const store = await WorkflowStore.open({
			filePath: path.join(root, '.trowel/workflow.json'),
			projectRoot: root,
			projectId: root,
			initialize: true,
		})
		lifetime.cleanup(() => store.close())
		for (const id of scope === 'held-scoped' ? ['1'] : ['1', '2']) await addHeldIncompleteChange(store, id)
		return { root, store, git: createRepoGit(root) }
	})
}

async function addHeldIncompleteChange(store: Awaited<ReturnType<typeof WorkflowStore.open>>, changeId: string) {
	const createdAt = '2026-01-01T00:00:00.000Z'
	const change = {
		id: changeId,
		title: `Held incomplete Change ${changeId}`,
		body: '',
		targetBranch: 'main',
		changeBranch: null,
		createdAt,
		closedAt: null,
		activeRevisionId: null,
		materialization: {},
	}
	await store.admitChange(change, {
		id: crypto.randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt,
	})
}

function ownedStop(baseline: Set<(...args: never[]) => unknown>): { active(): boolean; stop(): void } {
	let stopped = false
	const added = () => process.listeners('SIGINT').filter((listener) => !baseline.has(listener))
	return {
		active: () => !stopped && added().length === 1,
		stop: () => {
			if (stopped) return
			const handlers = added()
			if (handlers.length !== 1 || typeof handlers[0] !== 'function')
				throw new Error(
					`Cannot identify exact Work stop owner (${handlers.length} handlers); preserve fixture.`,
				)
			stopped = true
			;(handlers[0] as () => void)()
		},
	}
}

async function proveHeldLoop(
	fixture: WorkFixture,
	lifetime: InstanceType<typeof import('../../test-utils/fixture-lifetime.ts').FixtureLifetime>,
	id: string | undefined,
	expectedIds: string[],
) {
	const changes = await fixture.store.list(changeSchema)
	expect(changes.map((change) => change.id).sort()).toEqual(expectedIds)
	for (const change of changes)
		expect(change).toMatchObject({ changeBranch: null, activeRevisionId: null, closedAt: null })
	expect(await fixture.store.list(operationSchema)).toEqual([])

	const baseline = new Set(process.listeners('SIGINT'))
	const owner = ownedStop(baseline)
	const started = performance.now()
	let polls = 0
	let stoppedDuringPoll = false
	let stopError: unknown
	let resolveSecondPoll!: () => void
	let rejectGuard!: (error: Error) => void
	const secondPoll = new Promise<void>((resolve) => {
		resolveSecondPoll = resolve
	})
	const guardReached = new Promise<never>((_resolve, reject) => {
		rejectGuard = reject
	})
	const requestStop = () => {
		if (!owner.active()) return
		try {
			owner.stop()
		} catch (error) {
			stopError = error
		}
	}
	const guard = setTimeout(() => {
		requestStop()
		rejectGuard(new Error('Held Work polling exceeded its original 5000ms test budget.'))
	}, 3_500)
	const fixtureStore = fixture.store
	const running = lifetime.retain(
		runConfiguredWorkflowForTest(fixtureStore, id, { loop: true }, (text) => {
			if (!text.includes('Approved complete initial Revision is missing.')) return
			polls++
			if (polls < 2) return
			requestStop()
			stoppedDuringPoll = true
			resolveSecondPoll()
		}),
	)
	try {
		const ended = running.then(() => {
			throw new Error('Loop-mode Work returned before the second held-state poll.')
		})
		await Promise.race([secondPoll, ended, guardReached])
		await running
	} catch (error) {
		requestStop()
		await running.catch(() => {})
		throw error
	} finally {
		clearTimeout(guard)
	}

	expect(stopError).toBeUndefined()
	expect(performance.now() - started).toBeLessThanOrEqual(5_000)
	expect(polls).toBeGreaterThanOrEqual(2)
	expect(stoppedDuringPoll).toBe(true)
	expect(owner.active()).toBe(false)
	expect(process.listeners('SIGINT')).toEqual([...baseline])
	expect(await fixtureStore.list(operationSchema)).toEqual([])
	expect((await fixtureStore.list(changeSchema)).map((change) => change.id).sort()).toEqual(expectedIds)
	return { polls }
}

describe('scoped production Work branch binding', () => {
	let fixture: WorkFixture
	beforeEach(async (context) => {
		const started = performance.now()
		fixture = await createBranchFixture('scoped', context)
		expect(performance.now() - started, 'Scoped branch prerequisite exceeded original 5000ms').toBeLessThanOrEqual(
			5_000,
		)
	})
	test('one-shot dispatch binds the scoped Change source and stored release Target', async (context) => {
		const lifetime = await fixtureOwner(context)
		onTestFinished(() => lifetime.drain())
		const started = performance.now()
		const running = lifetime.retain(runConfiguredWorkflowForTest(fixture.store, '1', {}, () => {}))
		try {
			await running
		} finally {
			await running.catch(() => {})
		}
		expect(performance.now() - started).toBeLessThanOrEqual(5_000)
		const operations = await fixture.store.list(operationSchema)
		expect(operations).toHaveLength(1)
		expect(operations[0]).toMatchObject({
			changeId: '1',
			kind: 'changeImplement',
			expectedSource: await fixture.git.readRemoteBranch('change-1-change-on-release-target'),
			expectedBase: await fixture.git.readRemoteBranch('release/1.2'),
			sourceRef: expect.stringMatching(/^refs\/heads\/trowel-change-assessment-/),
			destinationRef: 'refs/heads/release/1.2',
			metadata: {
				workflowAssessment: true,
				publicationSourceRef: 'refs/heads/change-1-change-on-release-target',
			},
		})
	})
})

describe('scoped production Work loop forwarding', () => {
	test('scoped loop polls its durable incomplete Change and drains its own stop request', async (context) => {
		const fixture = await createHeldFixture('held-scoped', context)
		const lifetime = await fixtureOwner(context)
		onTestFinished(() => lifetime.drain())
		const result = await proveHeldLoop(fixture, lifetime, '1', ['1'])
		expect(result.polls).toBeGreaterThanOrEqual(2)
	})
})

describe('scoped production Work missing-id refusal', () => {
	test('literal zzz is refused before any unrelated Workflow Operation', async (context) => {
		const fixture = await createEmptyFixture(context)
		const lifetime = await fixtureOwner(context)
		onTestFinished(() => lifetime.drain())
		const started = performance.now()
		const running = lifetime.retain(runConfiguredWorkflowForTest(fixture.store, 'zzz', {}, () => {}))
		try {
			await expect(running).rejects.toThrow("Change 'zzz' not found")
		} finally {
			await running.catch(() => {})
		}
		expect(await fixture.store.list(operationSchema)).toEqual([])
		expect(performance.now() - started).toBeLessThanOrEqual(5_000)
	})
})

describe('project production Work branch binding', () => {
	let fixture: WorkFixture
	beforeEach(async (context) => {
		const started = performance.now()
		fixture = await createBranchFixture('project', context)
		expect(performance.now() - started, 'Project branch prerequisite exceeded original 5000ms').toBeLessThanOrEqual(
			5_000,
		)
	})
	test('one-shot project dispatch binds both Changes to their stored Targets', async (context) => {
		const lifetime = await fixtureOwner(context)
		onTestFinished(() => lifetime.drain())
		const started = performance.now()
		const running = lifetime.retain(runConfiguredWorkflowForTest(fixture.store, undefined, {}, () => {}))
		try {
			await running
		} finally {
			await running.catch(() => {})
		}
		expect(performance.now() - started).toBeLessThanOrEqual(5_000)
		const operations = await fixture.store.list(operationSchema)
		expect(operations).toHaveLength(2)
		expect(operations.map((op) => op.changeId).sort()).toEqual(['1', '2'])
		for (const [id, target, branch] of [
			['1', 'release/1.2', 'change-1-change-on-release-target'],
			['2', 'main', 'change-2-change-on-main-target'],
		] as const) {
			const operation = operations.find((op) => op.changeId === id)
			expect(operation).toMatchObject({
				expectedSource: await fixture.git.readRemoteBranch(branch),
				expectedBase: await fixture.git.readRemoteBranch(target),
				destinationRef: `refs/heads/${target}`,
				metadata: { workflowAssessment: true, publicationSourceRef: `refs/heads/${branch}` },
			})
		}
	})
})

describe('project production Work loop forwarding', () => {
	test('project loop polls both durable incomplete Changes and drains its own stop request', async (context) => {
		const fixture = await createHeldFixture('held-project', context)
		const lifetime = await fixtureOwner(context)
		onTestFinished(() => lifetime.drain())
		const result = await proveHeldLoop(fixture, lifetime, undefined, ['1', '2'])
		expect(result.polls).toBeGreaterThanOrEqual(2)
	})
})
