import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, expect, test, vi } from 'vitest'

import { run } from './cli'

const mocks = vi.hoisted(() => ({
	abort: vi.fn(async () => {}),
	create: vi.fn(async () => {}),
	start: vi.fn(async () => {}),
	doctor: vi.fn(async () => {}),
	init: vi.fn(async () => {}),
	laneClose: vi.fn(async () => {}),
	laneContinue: vi.fn(async () => {}),
	laneList: vi.fn(async () => {}),
	laneStart: vi.fn(async () => {}),
	list: vi.fn(async () => {}),
	ship: vi.fn(async () => {}),
	status: vi.fn(async () => {}),
	work: vi.fn(async () => {}),
}))
vi.mock('./commands/abort/index.ts', () => ({ abortChange: mocks.abort }))
vi.mock('./commands/change-create', () => ({ changeCreate: mocks.create }))
vi.mock('./commands/change-start.ts', () => ({ changeStart: mocks.start }))
vi.mock('./commands/config.ts', () => ({ showConfig: vi.fn(async () => {}) }))
vi.mock('./commands/doctor.ts', () => ({ doctor: mocks.doctor }))
vi.mock('./commands/init.ts', () => ({ init: mocks.init }))
vi.mock('./commands/lane/index.ts', () => ({
	laneClose: mocks.laneClose,
	laneContinue: mocks.laneContinue,
	laneList: mocks.laneList,
	laneStart: mocks.laneStart,
}))
vi.mock('./commands/list/index.ts', () => ({ list: mocks.list }))
vi.mock('./commands/ship/index.ts', () => ({ shipChange: mocks.ship }))
vi.mock('./commands/status/index.ts', () => ({ statusChange: mocks.status }))
vi.mock('./commands/work/index.ts', () => ({ changeWork: mocks.work }))

const originalArgv = process.argv

function stdin(text: string): void {
	vi.spyOn(process.stdin, Symbol.asyncIterator).mockImplementation(async function* () {
		yield Buffer.from(text)
		return undefined
	})
}

async function expectRejected(args: string[], input: string, error: RegExp): Promise<void> {
	process.argv = ['node', 'trowel', ...args]
	stdin(input)
	const stderr = vi.spyOn(process.stderr, 'write').mockReturnValue(true)
	const exit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never)
	run()
	await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(1))
	expect(stderr.mock.calls.map(([s]) => s).join('')).toMatch(error)
	expect(Object.values(mocks).every((mock) => mock.mock.calls.length === 0)).toBe(true)
}

test('change create accepts piped JSON', async () => {
	process.argv = ['node', 'trowel', 'change', 'create']
	stdin(' {"outcome":"create-change"}\n')
	run()
	await vi.waitFor(() => expect(mocks.create).toHaveBeenCalledWith('{"outcome":"create-change"}'))
})

test('change create accepts one raw JSON argument', async () => {
	const raw = '{"outcome":"create-change","change":{"title":"x","body":"b"},"slices":[]}'
	process.argv = ['node', 'trowel', 'change', 'create', raw]
	stdin('')
	run()
	await vi.waitFor(() => expect(mocks.create).toHaveBeenCalledWith(raw))
})

test.each([
	[[], ''],
	[[], '  \n'],
	[[''], ''],
	[['  '], ''],
])('rejects missing or empty input %#', async (args, input) => {
	await expectRejected(['change', 'create', ...args], input, /non-empty JSON/)
})

test.each(['{}', '', ' '])('rejects both input channels even with positional %j', async (arg) => {
	await expectRejected(['change', 'create', arg], '{}', /not both/)
})

test.each([
	[['change', 'start', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'start', '--harness', 'pi'], /unknown option.*--harness/],
	[['change', 'create', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'list', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'status', '1', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'work', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'work', '--harness', 'pi'], /unknown option.*--harness/],
	[['change', 'ship', '1', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'abort', '1', '--storage', 'file'], /unknown option.*--storage/],
	[['lane', 'start', 'feature', '--harness', 'pi'], /unknown option.*--harness/],
	[['lane', 'continue', '1', '--harness', 'pi'], /unknown option.*--harness/],
])('rejects removed selection options before running a command: %j', (args, error) => {
	const temp = mkdtempSync(path.join(tmpdir(), 'trowel-cli-options-'))
	try {
		const cli = path.resolve(import.meta.dirname, 'main.ts')
		const result = spawnSync(process.execPath, ['--import', import.meta.resolve('tsx'), cli, ...args], {
			cwd: temp,
			encoding: 'utf8',
		})
		expect(result.status).toBe(1)
		expect(result.stderr).toMatch(error)
		expect(result.stderr).not.toMatch(/no project root found/)
	} finally {
		rmSync(temp, { recursive: true, force: true })
	}
})

test('change work keeps forwarding --loop', async () => {
	process.argv = ['node', 'trowel', 'change', 'work', '--loop']
	stdin('')
	run()
	await vi.waitFor(() => expect(mocks.work).toHaveBeenCalledWith(undefined, { loop: true }))
})

test('rejects more than one JSON argument', async () => {
	await expectRejected(['change', 'create', '{}', '{}'], '', /too many arguments/)
})

afterEach(() => {
	process.argv = originalArgv
	vi.restoreAllMocks()
	for (const mock of Object.values(mocks)) mock.mockClear()
})
