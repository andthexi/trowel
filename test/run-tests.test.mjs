import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { createHash } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { promisify } from 'node:util'

import { checkBudgets, laneCommand, lanes, privateBoundaryFiles, runTests, validateReport } from './run-tests.mjs'

const passedReport = {
	success: true,
	numTotalTests: 1,
	numPassedTests: 1,
	numFailedTests: 0,
	numPendingTests: 0,
	numTodoTests: 0,
	numFailedTestSuites: 0,
	testResults: [{ status: 'passed', assertionResults: [{ status: 'passed', fullName: 'retained requirement' }] }],
}

async function fixture(t) {
	const directory = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-runner-test-'))
	t.after(() => rm(directory, { recursive: true, force: true }))
	const root = path.join(directory, 'source checkout')
	await mkdir(root)
	for (const dir of ['src', 'test']) await mkdir(path.join(root, dir))
	for (const file of ['package.json', 'pnpm-lock.yaml', 'vitest.config.ts', 'eslint.config.mjs', 'tsconfig.json'])
		await writeFile(path.join(root, file), '{}')
	await writeFile(
		path.join(root, 'test/runtime-budgets.json'),
		JSON.stringify({
			version: 1,
			status: 'qualified',
			node: process.version,
			pnpm: '12.19.0',
			workers: '2',
			dependencies: createHash('sha256').update('{}').digest('hex'),
			lanes: Object.fromEntries(lanes.map((lane) => [lane, 60_000])),
		}),
	)
	return { root, directory: path.join(directory, 'output reports') }
}

function execution(visit = () => {}) {
	return async (command, args, options) => {
		await visit(command, args, options)
		if (args[0] === '--version') return { code: 0, signal: null, stdout: '12.19.0\n', stderr: '' }
		const report = args.find((arg) => arg.startsWith('--outputFile.json='))
		if (report) await writeFile(report.slice('--outputFile.json='.length), JSON.stringify(passedReport))
		return {
			code: 0,
			signal: null,
			stdout: args.includes('--test')
				? '# tests 1\n# pass 1\n# fail 0\n# cancelled 0\n# skipped 0\n# todo 0\n'
				: 'external execution completed\n',
			stderr: '',
		}
	}
}

test('lane argv keeps spaced output paths literal and uses native filters without weakening checks', () => {
	const report = '/isolated run/report file.json'
	assert.deepEqual(privateBoundaryFiles, [
		'src/work/gates.ts',
		'src/work/worktrees.ts',
		'src/commands/init.ts',
		'src/commands/lane/index.ts',
	])
	assert.deepEqual(laneCommand('module', report).args, [
		'exec',
		'vitest',
		'run',
		'--exclude',
		'**/*.integration.test.ts',
		'--exclude',
		'**/*.e2e.test.ts',
		...privateBoundaryFiles.flatMap((file) => ['--exclude', file]),
		'--allowOnly=false',
		'--reporter=default',
		'--reporter=json',
		`--outputFile.json=${report}`,
	])
	assert.ok(laneCommand('boundary', report).args.includes('.integration.test.ts'))
	for (const file of privateBoundaryFiles) assert.ok(laneCommand('boundary', report).args.includes(file))
	assert.ok(laneCommand('e2e', report).args.includes('.e2e.test.ts'))
	assert.throws(() => laneCommand('invalid', report), /Unknown test lane/)
})

test('full report refuses empty, skipped, failed and internally inconsistent results', () => {
	assert.equal(validateReport(passedReport), true)
	for (const invalid of [
		null,
		{ ...passedReport, success: false },
		{ ...passedReport, numTotalTests: 0 },
		{ ...passedReport, numPendingTests: 1 },
		{ ...passedReport, numTodoTests: 1 },
		{ ...passedReport, numFailedTests: 1 },
		{ ...passedReport, numPassedTests: 0 },
		{ ...passedReport, numFailedTestSuites: 1 },
		{ ...passedReport, testResults: undefined },
		{ ...passedReport, testResults: [] },
		{ ...passedReport, testResults: [{ status: 'passed', assertionResults: [] }] },
		{ ...passedReport, testResults: [{ status: 'passed', assertionResults: [{ status: 'pending' }] }] },
		{ ...passedReport, testResults: [{ status: 'failed', assertionResults: [{ status: 'passed' }] }] },
	])
		assert.equal(validateReport(invalid), false)
})

test('budgets require matching identity and measured positive limits; overruns never relax them', () => {
	const identity = { node: 'v24.11.0', pnpm: '12.19.0', workers: '2', dependencies: 'lock-hash' }
	const budgets = { version: 1, status: 'qualified', ...identity, lanes: { module: 20 } }
	checkBudgets(budgets, identity, [{ lane: 'module', elapsedMs: 20 }])
	assert.throws(() => checkBudgets(budgets, identity, [{ lane: 'module', elapsedMs: 21 }]), /budget exceeded/)
	assert.throws(() => checkBudgets(budgets, { ...identity, workers: '3' }, []), /incompatible/)
	assert.throws(() => checkBudgets(budgets, identity, [{ lane: 'boundary', elapsedMs: 1 }]), /Missing runtime budget/)
	assert.throws(() => checkBudgets(null, identity, []), /absent/)
})

test('complete runner records separate exits, preserves worker overrides and readbacks source identity', async (t) => {
	const f = await fixture(t)
	const calls = []
	const env = { ...process.env, VITEST_MAX_WORKERS: '2' }
	const result = await runTests({
		...f,
		env,
		run: execution((command, args, options) => {
			calls.push({ command, args, options })
			assert.equal(options.env.VITEST_MAX_WORKERS, '2')
		}),
	})
	assert.equal(result.success, true)
	assert.deepEqual(
		result.results.map((lane) => lane.lane),
		lanes,
	)
	assert.equal(calls.length, 5)
	assert.equal(result.unchanged, true)
	assert.deepEqual(JSON.parse(await readFile(path.join(f.directory, 'result.json'), 'utf8')), result)
	assert.equal(env.VITEST_MAX_WORKERS, '2')
})

test('tooling qualification reads the real Node TAP reporter through its native argv', async (t) => {
	const f = await fixture(t)
	await writeFile(
		path.join(f.root, 'test/run-tests.test.mjs'),
		"import test from 'node:test'\ntest('native tooling contract', () => {})\n",
	)
	const invoke = execution()
	const result = await runTests({
		...f,
		run: async (command, args, options) => {
			if (!args.includes('--test')) return invoke(command, args, options)
			const env = { ...options.env }
			delete env.NODE_TEST_CONTEXT
			const output = await promisify(execFile)(command, args, { ...options, env })
			return { code: 0, signal: null, ...output }
		},
	})
	assert.equal(
		result.success,
		true,
		JSON.stringify({ result, stdout: await readFile(path.join(f.directory, 'tooling.stdout.log'), 'utf8') }),
	)
	assert.equal(result.results.at(-1).totalTests, 1)
})

test('failed command or missing JSON report stops further lanes and preserves incomplete output', async (t) => {
	for (const mode of ['failed', 'missing-report']) {
		const f = await fixture(t)
		let calls = 0
		const result = await runTests({
			...f,
			run: async (_command, args) => {
				calls++
				return {
					code: args[0] === '--version' ? 0 : mode === 'failed' ? 9 : 0,
					signal: null,
					stdout: args[0] === '--version' ? '12.19.0\n' : '',
					stderr: '',
				}
			},
		})
		assert.equal(calls, 2)
		assert.equal(result.success, false)
		assert.equal(result.complete, false)
		assert.equal(result.results[0].valid, false)
	}
})

test('runner refuses source-local, relative and existing directories before overwriting evidence', async (t) => {
	const f = await fixture(t)
	await assert.rejects(runTests({ ...f, directory: path.join(f.root, 'output'), run: execution() }), /outside/)
	await assert.rejects(runTests({ ...f, directory: 'relative', run: execution() }), /absolute/)
	await mkdir(f.directory)
	await writeFile(path.join(f.directory, 'sentinel'), 'preserve')
	await assert.rejects(runTests({ ...f, run: execution() }), { code: 'EEXIST' })
	assert.equal(await readFile(path.join(f.directory, 'sentinel'), 'utf8'), 'preserve')
})

test('source change during commands invalidates the full result without rewriting input', async (t) => {
	const f = await fixture(t)
	const result = await runTests({
		...f,
		run: execution(async (_command, args) => {
			if (args.includes('.e2e.test.ts'))
				await writeFile(path.join(f.root, 'src/changed.ts'), 'export const changed = true')
		}),
	})
	assert.equal(result.complete, true)
	assert.equal(result.unchanged, false)
	assert.equal(result.success, false)
})

test('tooling exit zero cannot qualify empty, skipped or cancelled native results', async (t) => {
	for (const stdout of [
		'',
		'# tests 0\n# pass 0\n# fail 0\n# cancelled 0\n# skipped 0\n# todo 0\n',
		'# tests 1\n# pass 0\n# fail 0\n# cancelled 0\n# skipped 1\n# todo 0\n',
		'# tests 1\n# pass 0\n# fail 0\n# cancelled 1\n# skipped 0\n# todo 0\n',
	]) {
		const f = await fixture(t)
		const invoke = execution()
		const result = await runTests({
			...f,
			run: async (command, args, options) => {
				const output = await invoke(command, args, options)
				return args.includes('--test') ? { ...output, stdout } : output
			},
		})
		assert.equal(result.success, false)
		assert.equal(result.results.at(-1).valid, false)
	}
})

test('benchmark mode permits unqualified budgets but never hides command failure', async (t) => {
	const f = await fixture(t)
	await writeFile(
		path.join(f.root, 'test/runtime-budgets.json'),
		JSON.stringify({ version: 1, status: 'unqualified' }),
	)
	await assert.rejects(runTests({ ...f, run: execution() }), /incompatible/)
	const result = await runTests({ ...f, benchmark: true, run: execution() })
	assert.equal(result.success, true)
	assert.equal(result.benchmark, true)
})
