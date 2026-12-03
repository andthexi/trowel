import { afterEach, expect, test, vi } from 'vitest'

import { makeFakes as makeCreationFixture } from './change-start.test-utils'
import { runChangeCreate, runChangeStart } from './legacy-creation.test-utils'
import { changeSchema, sliceSchema } from '../storages/models.ts'

const fixtures: Awaited<ReturnType<typeof makeCreationFixture>>[] = []
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})
async function makeFakes(opts: Parameters<typeof makeCreationFixture>[0]) {
	const fixture = await makeCreationFixture(opts)
	fixtures.push(fixture)
	return fixture
}

const spec = {
	outcome: 'create-change',
	change: { title: 'Caller Change', body: 'Caller body' },
	slices: [
		{ title: 'First', body: 'one', blockedBy: [], readyForAgent: true },
		{ title: 'Second', body: 'two', blockedBy: [0], readyForAgent: false },
	],
}

test.each([
	'not JSON',
	'null',
	'{}',
	'',
	JSON.stringify({ outcome: 'no-change', reason: 'none' }),
	JSON.stringify({ outcome: 'existing-change', changeId: '1', reason: 'exists' }),
	JSON.stringify({ ...spec, change: { title: 3, body: 'body' } }),
	JSON.stringify({ ...spec, slices: [{ ...spec.slices[0], readyForAgent: 'true' }] }),
	...[-1, 0, 1, 0.5].map((ref) => JSON.stringify({ ...spec, slices: [{ ...spec.slices[0], blockedBy: [ref] }] })),
	JSON.stringify({
		...spec,
		slices: [
			{ ...spec.slices[0], blockedBy: [1] },
			{ ...spec.slices[1], blockedBy: [0] },
		],
	}),
])('rejects invalid input before any git or storage mutation %#', async (raw) => {
	const { rt, calls, fixture } = await makeFakes({ startChangeOut: null, cleanTree: false })
	await expect(runChangeCreate(rt, raw)).rejects.toThrow()
	expect(calls.order).toEqual([])
	expect(await fixture.store.list(changeSchema)).toEqual([])
	expect(await fixture.store.list(sliceSchema)).toEqual([])
})

test('validation errors name caller JSON, not the Grill output file', async () => {
	const { rt } = await makeFakes({ startChangeOut: null })
	await expect(runChangeCreate(rt, '{}')).rejects.toThrow(/Invalid change create JSON/)
})

test('accepts empty slices and preserves string content without deduplication', async () => {
	const { rt, calls, fixture } = await makeFakes({ startChangeOut: null })
	const raw = JSON.stringify({ ...spec, change: { title: '', body: '  body\n' }, slices: [] })
	await runChangeCreate(rt, raw)
	await runChangeCreate(rt, raw)
	expect(calls.createChange).toEqual([
		{ title: '', body: '  body\n' },
		{ title: '', body: '  body\n' },
	])
	expect(calls.createSlice).toEqual([])
	expect(await fixture.store.list(changeSchema)).toHaveLength(2)
	expect((await fixture.store.list(changeSchema)).map(({ id, title, body }) => ({ id, title, body }))).toEqual([
		{ id: '1', title: '', body: '  body\n' },
		{ id: '2', title: '', body: '  body\n' },
	])
	expect(await fixture.store.list(sliceSchema)).toEqual([])
})

test.each([true, false])('matches post-Grill materialisation with cleanTree=%s', async (cleanTree) => {
	const opts = { startChangeOut: JSON.stringify(spec), cleanTree, currentBranch: 'develop' }
	const start = await makeFakes(opts)
	const create = await makeFakes(opts)
	const stash = vi.spyOn(create.rt.git, 'stashPush')
	await runChangeStart(start.rt)
	await runChangeCreate(create.rt, JSON.stringify(spec))
	expect(create.calls.order).toEqual(start.calls.order)
	expect(create.gitState).toEqual(start.gitState)
	if (!cleanTree) expect(stash).toHaveBeenCalledWith({ includeUntracked: true })
})

test.each(['record', 'branch', 'metadata', 'fetch', 'checkout', 'stash', 'slice', 'blockers', 'readiness'] as const)(
	'preserves start recovery on %s failure',
	async (stage) => {
		const opts = { startChangeOut: JSON.stringify(spec), cleanTree: false, currentBranch: 'develop' }
		const start = await makeFakes(opts)
		const create = await makeFakes(opts)
		for (const { rt } of [start, create]) {
			const fail = async () => {
				throw new Error(`failed at ${stage}`)
			}
			if (stage === 'record') rt.storage.createChange = fail
			if (stage === 'branch') rt.git.createRemoteBranch = fail
			if (stage === 'metadata') rt.storage.updateChangeMetadata = fail
			if (stage === 'fetch') rt.git.fetch = fail
			if (stage === 'checkout') rt.git.checkout = fail
			if (stage === 'stash') rt.git.stashPop = fail
			if (stage === 'slice') rt.storage.createSlice = fail
			if (stage === 'blockers') rt.storage.setSliceBlockers = fail
			if (stage === 'readiness') rt.storage.setSliceReadyForAgent = fail
		}
		await expect(runChangeStart(start.rt)).rejects.toThrow(`failed at ${stage}`)
		await expect(runChangeCreate(create.rt, JSON.stringify(spec))).rejects.toThrow(`failed at ${stage}`)
		expect(create.calls.order).toEqual(start.calls.order)
		expect(create.gitState).toEqual(start.gitState)
		const restored = ['record', 'branch', 'metadata'].includes(stage)
		expect(create.gitState.stashStack).toBe(restored || ['slice', 'blockers', 'readiness'].includes(stage) ? 0 : 1)
	},
)

test('reports partial Change identity and completed Slice ids without retrying', async () => {
	const { rt, calls, fixture } = await makeFakes({ startChangeOut: null })
	const createSlice = rt.storage.createSlice
	rt.storage.createSlice = vi.fn(createSlice).mockImplementationOnce(createSlice).mockRejectedValueOnce(new Error('slice API down'))
	await expect(runChangeCreate(rt, JSON.stringify(spec))).rejects.toThrow(/slice API down/)
	const out = calls.stdout.join('')
	expect(out).toContain('Partial creation: Change 1')
	expect(out).toContain('change-1-caller-change')
	expect(out).toContain('Created Slice ids: 2')
	expect(out).toContain('git stash list')
	expect(out).toContain('new Change')
	expect(rt.storage.createSlice).toHaveBeenCalledTimes(2)
	expect(await fixture.store.list(changeSchema)).toMatchObject([
		{ id: '1', title: 'Caller Change', targetBranch: 'main', changeBranch: 'change-1-caller-change' },
	])
	expect(await fixture.store.list(sliceSchema)).toMatchObject([
		{ id: '2', changeId: '1', title: 'First', blockedBy: [], readyForAgent: false },
	])
})

test('creates caller JSON on the invocation target without Grill or prompts', async () => {
	const { runChangeCreate } = await import('./legacy-creation.test-utils')
	const { rt, calls, gitState } = await makeFakes({ startChangeOut: null, currentBranch: 'develop' })
	rt.confirm = vi.fn(() => {
		throw new Error('must not prompt')
	})
	rt.runInteractive = vi.fn(() => {
		throw new Error('must not launch a harness')
	})
	rt.readStartChangeOut = vi.fn(() => {
		throw new Error('must not read Grill output')
	})
	rt.preflight = vi.fn(() => {
		throw new Error('must not run Grill preflight')
	})
	await runChangeCreate(rt, JSON.stringify(spec))
	expect(calls.createChange).toEqual([spec.change])
	expect(calls.createSlice.map((call) => call.spec)).toEqual(spec.slices.map(({ title, body }) => ({ title, body })))
	expect(calls.updateChangeMetadata).toEqual([
		{ changeId: '1', patch: { targetBranch: 'develop', changeBranch: 'change-1-caller-change' } },
	])
	expect(calls.setSliceBlockers).toEqual([
		{ changeId: '1', sliceId: '2', blockedBy: [] },
		{ changeId: '1', sliceId: '3', blockedBy: ['2'] },
	])
	expect(calls.setSliceReadyForAgent.map((call) => call.ready)).toEqual([true, false])
	expect(gitState.current).toBe('change-1-caller-change')
	expect(calls.stdout.join('')).toContain('Next: trowel change work 1')
	expect(rt.confirm).not.toHaveBeenCalled()
	expect(rt.runInteractive).not.toHaveBeenCalled()
	expect(rt.readStartChangeOut).not.toHaveBeenCalled()
	expect(rt.preflight).not.toHaveBeenCalled()
})
