import { afterEach, expect, test } from 'vitest'

import { makeFakes as makeCreationFixture } from './change-start.test-utils'
import { runChangeCreate, runChangeStart } from './legacy-creation.test-utils'
import { parseConfigJson } from '../config'
import { createIssueStorage } from '../storages/implementations/issue'
import { sliceSchema } from '../storages/models.ts'
import { createGh } from '../utils/gh-ops'

const fixtures: Awaited<ReturnType<typeof makeCreationFixture>>[] = []
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})
async function makeFakes(opts: Parameters<typeof makeCreationFixture>[0]) {
	const fixture = await makeCreationFixture(opts)
	fixtures.push(fixture)
	return fixture
}

const defaultConfig = parseConfigJson(
	JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	'Fixture config',
)

test.each(['start', 'create'])('%s continues later blocker writes after already-absent readiness', async (command) => {
	const raw = JSON.stringify({
		outcome: 'create-change',
		change: { title: 'Unready', body: 'body' },
		slices: [
			{ title: 'First', body: 'one', blockedBy: [], readyForAgent: false },
			{ title: 'Second', body: 'two', blockedBy: [0], readyForAgent: false },
		],
	})
	const { rt, calls, fixture } = await makeFakes({ startChangeOut: raw })
	const requests: string[][] = []
	const gh = createGh(async (args) => {
		requests.push(args)
		if (args.includes('DELETE')) return { ok: false, error: new Error('gh: Label does not exist (HTTP 404)') }
		if (args[0] === 'api' && args.includes('--paginate')) return { ok: true, stdout: '[[{"name":"unrelated"}]]', stderr: '' }
		throw new Error(`unexpected API mutation: ${args.join(' ')}`)
	})
	const storage = createIssueStorage({ gh, git: rt.git, changesDir: '', labels: defaultConfig.labels })
	rt.storage.setSliceReadyForAgent = storage.setSliceReadyForAgent
	if (command === 'start') await runChangeStart(rt)
	else await runChangeCreate(rt, raw)
	expect(calls.createSlice).toHaveLength(2)
	expect(calls.setSliceBlockers).toEqual([
		{ changeId: '1', sliceId: '2', blockedBy: [] },
		{ changeId: '1', sliceId: '3', blockedBy: ['2'] },
	])
	expect((await fixture.store.list(sliceSchema)).map(({ id, blockedBy, readyForAgent }) => ({ id, blockedBy, readyForAgent }))).toEqual([
		{ id: '2', blockedBy: [], readyForAgent: false },
		{ id: '3', blockedBy: ['2'], readyForAgent: false },
	])
	expect(requests.filter((args) => args.includes('DELETE')).map((args) => args[3])).toEqual([
		'repos/{owner}/{repo}/issues/2/labels/ready-for-agent',
		'repos/{owner}/{repo}/issues/3/labels/ready-for-agent',
	])
})
