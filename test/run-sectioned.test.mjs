import assert from 'node:assert/strict'
import { execFile, spawn } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'

import { buildTestPlan, runSectioned, validateReport, validateToolingReport } from './run-sectioned.mjs'

const execFileAsync = promisify(execFile)

const passedReport = {
	success: true,
	numTotalTests: 1,
	numPassedTests: 1,
	numFailedTests: 0,
	numPendingTests: 0,
	numTodoTests: 0,
	numFailedTestSuites: 0,
	testResults: [
		{
			name: '/checkout/src/example.test.ts',
			status: 'passed',
			assertionResults: [{ status: 'passed' }],
		},
	],
}

async function fixture(t) {
	const directory = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-sectioned-test-'))
	t.after(() => rm(directory, { recursive: true, force: true }))
	const root = path.join(directory, 'source checkout')
	await mkdir(path.join(root, 'src/commands/lane'), { recursive: true })
	await mkdir(path.join(root, 'src/work'), { recursive: true })
	await mkdir(path.join(root, 'test'), { recursive: true })
	const fixtureRoot = path.join(path.dirname(fileURLToPath(import.meta.url)), '..')
	await symlink(path.join(fixtureRoot, 'node_modules'), path.join(root, 'node_modules'), 'dir')
	await writeFile(path.join(root, 'package.json'), JSON.stringify({ type: 'module' }))
	await writeFile(
		path.join(root, 'vitest.config.ts'),
		"import { defineConfig } from 'vitest/config'\nexport default defineConfig({ test: { include: ['src/**/*.{test,spec}.ts'], includeSource: ['src/**/*.ts'], maxWorkers: 2, testTimeout: 5000, hookTimeout: 10000 } })\n",
	)
	await writeFile(
		path.join(root, 'src/unit file.test.ts'),
		"import { expect, test } from 'vitest'\ntest('fixture unit assertion', () => expect(1 + 1).toBe(2))\n",
	)
	await writeFile(
		path.join(root, 'src/first.integration.test.ts'),
		"import { expect, test } from 'vitest'\ntest('fixture integration assertion', () => expect(2).toBe(2))\n",
	)
	await writeFile(
		path.join(root, 'src/flow.e2e.spec.ts'),
		"import { expect, test } from 'vitest'\ntest('fixture e2e assertion', () => expect(true).toBe(true))\n",
	)
	await writeFile(
		path.join(root, 'src/cli.ts'),
		"if (import.meta.vitest) { const { expect, test } = import.meta.vitest; test('fixture inline source assertion', () => expect(4).toBe(4)) }\n",
	)
	await writeFile(path.join(root, 'src/work/gates.ts'), 'export {}\n')
	await writeFile(path.join(root, 'src/work/worktrees.ts'), 'export {}\n')
	await writeFile(
		path.join(root, 'src/commands/init.ts'),
		"if (import.meta.vitest) { const { expect, test } = import.meta.vitest; test('fixture init boundary assertion', () => expect('ready').toBe('ready')) }\n",
	)
	await writeFile(path.join(root, 'src/commands/lane/index.ts'), 'export {}\n')
	for (const [file, title] of [
		['run-tests.test.mjs', 'fixture Node tooling assertion'],
		['run-sectioned.test.mjs', 'fixture companion tooling assertion'],
	]) {
		await writeFile(
			path.join(root, 'test', file),
			`import assert from 'node:assert/strict'\nimport test from 'node:test'\ntest(${JSON.stringify(title)}, () => assert.equal(2 + 2, 4))\n`,
		)
	}
	const files = [
		'src/unit file.test.ts',
		'src/first.integration.test.ts',
		'src/flow.e2e.spec.ts',
		'src/cli.ts',
		'src/commands/init.ts',
	].map((file) => path.join(root, file))
	const plan = await buildTestPlan(root, files)
	return { root, directory, output: path.join(directory, 'test reports'), files, plan }
}

function fakeExecution(
	files,
	{ failAt, omitReport = false, report = passedReport, suiteFiles, nativeTooling = false } = {},
) {
	const selectedSuiteFiles = (args, options) =>
		args
			.filter((arg) => !arg.startsWith('--') && !['exec', 'vitest', 'run'].includes(arg))
			.map((file) => path.resolve(options.cwd, file))
	const calls = []
	let active = 0
	let maxActive = 0
	const run = async (command, args, options) => {
		active++
		maxActive = Math.max(maxActive, active)
		await new Promise((resolve) => setImmediate(resolve))
		calls.push({ command, args, cwd: options.cwd })
		active--
		if (args.includes('--filesOnly')) {
			return { code: 0, signal: null, stdout: JSON.stringify(files.map((file) => ({ file }))), stderr: '' }
		}
		if (args.includes('vitest') && args.includes('run')) {
			const isFailing = failAt && args.some((arg) => arg.endsWith(failAt))
			const reportArg = args.find((arg) => arg.startsWith('--outputFile.json='))
			const invalidReport = report.numTotalTests === 0 || report.testResults?.length === 0
			if (!omitReport && reportArg && invalidReport) {
				await writeFile(reportArg.slice('--outputFile.json='.length), JSON.stringify(report))
				return { code: 0, signal: null, stdout: 'vitest output\\n', stderr: '' }
			}
			if (reportArg && !omitReport) {
				const suites = (suiteFiles ?? selectedSuiteFiles(args, options)).map((name) => ({
					name,
					status: 'passed',
					assertionResults: report.testResults?.[0]?.assertionResults ?? [{ status: 'passed' }],
				}))
				const total = suites.reduce((n, suite) => n + suite.assertionResults.length, 0)
				await writeFile(
					reportArg.slice('--outputFile.json='.length),
					JSON.stringify({ ...report, numTotalTests: total, numPassedTests: total, testResults: suites }),
				)
			}
			return {
				code: isFailing ? 7 : 0,
				signal: null,
				stdout: 'vitest output\\n',
				stderr: isFailing ? 'fixture failure\\n' : '',
			}
		}
		if (args.includes('--test')) {
			if (!nativeTooling) return { code: 1, signal: null, stdout: '', stderr: 'Unexpected mock Node command' }
			const output = await execFileAsync(command, args, {
				cwd: options.cwd,
				env: { ...options.env, NODE_TEST_CONTEXT: undefined },
			})
			return { code: 0, signal: null, stdout: output.stdout, stderr: output.stderr }
		}
		return { code: 9, signal: null, stdout: '', stderr: 'unexpected command' }
	}
	return {
		run,
		calls,
		get maxActive() {
			return maxActive
		},
	}
}

test('discovers configured tests and schedules units together, integration/e2e individually', async (t) => {
	const f = await fixture(t)
	const plan = await buildTestPlan(f.root, f.files)
	assert.deepEqual(plan.inlineFiles, [path.join(f.root, 'src/commands/init.ts')])
	assert.deepEqual(
		plan.units.map((file) => path.relative(f.root, file)),
		['src/unit file.test.ts'],
	)
	assert.deepEqual(
		plan.inline.map((file) => path.relative(f.root, file)),
		['src/cli.ts'],
	)
	assert.deepEqual(
		plan.integration.map((file) => path.relative(f.root, file)),
		['src/commands/init.ts', 'src/first.integration.test.ts'],
	)
	assert.deepEqual(
		plan.e2e.map((file) => path.relative(f.root, file)),
		['src/flow.e2e.spec.ts'],
	)
	assert.deepEqual(plan.skippedPrivateBoundary, [
		'src/work/gates.ts',
		'src/work/worktrees.ts',
		'src/commands/lane/index.ts',
	])
	assert.deepEqual(
		plan.allFiles.map((file) => path.relative(f.root, file)),
		[
			'src/cli.ts',
			'src/commands/init.ts',
			'src/first.integration.test.ts',
			'src/flow.e2e.spec.ts',
			'src/unit file.test.ts',
		],
	)
})

test('validates Node TAP output without a permissive fallback', () => {
	const passed = ['# tests 2', '# pass 2', '# fail 0', '# cancelled 0', '# skipped 0', '# todo 0'].join('\n')
	assert.equal(validateToolingReport(passed), true)
	for (const invalid of [
		'',
		'# tests 0\\n# pass 0\\n# fail 0\\n# cancelled 0\\n# skipped 0\\n# todo 0\\n',
		'# tests 1\\n# pass 0\\n# fail 0\\n# cancelled 0\\n# skipped 1\\n# todo 0\\n',
		'# tests 1\\n# pass 0\\n# fail 1\\n# cancelled 0\\n# skipped 0\\n# todo 0\\n',
		'# tests 1\\n# pass 1\\n# fail 0\\n# cancelled 0\\n# skipped 0\\n# todo 0\\n# todo 0\\n',
	])
		assert.equal(validateToolingReport(invalid), false)
})

test('executes discovered files and validates Vitest suite reports', async (t) => {
	const f = await fixture(t)
	const fake = fakeExecution(f.files, { nativeTooling: true })
	const result = await runSectioned({ root: f.root, directory: f.output, run: fake.run })
	assert.equal(result.success, true, JSON.stringify(result))
	assert.deepEqual(
		result.results.map((entry) => entry.name),
		['discover', 'units', 'integration-001', 'integration-002', 'e2e-001', 'tooling'],
	)
	assert.equal(fake.maxActive, 1)
	assert.ok(fake.calls.some((call) => call.args.includes('test/run-tests.test.mjs')))
	const unitCall = fake.calls.find(
		(call) =>
			call.args.includes('vitest') &&
			call.args.includes('run') &&
			call.args.some((arg) => arg.endsWith('/src/unit file.test.ts')),
	)
	assert.ok(unitCall)
	assert.equal(unitCall.args.includes('src/first.integration.test.ts'), false)
	assert.equal(unitCall.args.includes('src/flow.e2e.spec.ts'), false)
	assert.equal(
		fake.calls.some((call) => call.args.some((arg) => arg.endsWith('/src/cli.ts'))),
		true,
	)
	assert.equal(
		fake.calls.some((call) => call.args.some((arg) => arg.endsWith('/src/commands/init.ts'))),
		true,
	)
	assert.equal(
		fake.calls.some((call) => call.args.some((arg) => arg.endsWith('/src/work/gates.ts'))),
		false,
	)
	assert.equal(
		fake.calls.some((call) => call.args.some((arg) => arg.endsWith('/src/work/worktrees.ts'))),
		false,
	)
	assert.equal(
		fake.calls.some((call) => call.args.some((arg) => arg.endsWith('/src/commands/lane/index.ts'))),
		false,
	)
	assert.equal(JSON.parse(await readFile(path.join(f.output, 'result.json'), 'utf8')).success, true)
	for (const entry of result.results) {
		assert.equal(await readFile(path.join(f.output, `${entry.name}.stdout.log`), 'utf8').then(Boolean), true)
		assert.equal(await readFile(path.join(f.output, `${entry.name}.stderr.log`), 'utf8').then(() => true), true)
	}
})

test('fails closed on wrong and missing suite coverage', async (t) => {
	for (const suiteFiles of [
		[],
		['src/first.integration.test.ts'],
		['src/unit file.test.ts', 'src/unit file.test.ts'],
	]) {
		const f = await fixture(t)
		const fake = fakeExecution(f.files, { suiteFiles })
		const result = await runSectioned({ root: f.root, directory: f.output, run: fake.run })
		assert.equal(result.success, false)
		assert.equal(result.results.find((entry) => entry.name === 'units').valid, false)
		assert.equal(result.results.find((entry) => entry.name === 'units').files.length, 2)
		assert.ok(result.results.at(-1).name === 'coverage' || result.results.at(-1).name.startsWith('integration-'))
	}
})

test('fails closed on process failures, missing/empty/skipped reports and stops later sections', async (t) => {
	for (const mode of ['exit', 'missing', 'empty', 'skipped']) {
		const f = await fixture(t)
		const fake = fakeExecution(f.files, {
			failAt: mode === 'exit' ? 'src/unit file.test.ts' : undefined,
			omitReport: mode === 'missing',
			report:
				mode === 'empty'
					? { ...passedReport, numTotalTests: 0, numPassedTests: 0, testResults: [] }
					: mode === 'skipped'
						? { ...passedReport, numPendingTests: 1 }
						: passedReport,
		})
		const result = await runSectioned({ root: f.root, directory: f.output, run: fake.run })
		assert.equal(result.success, false, mode)
		assert.equal(result.complete, false, mode)
		assert.equal(result.results.find((entry) => entry.name === 'units').valid, false, mode)
		assert.equal(
			fake.calls.some((call) => call.args.some((arg) => arg.endsWith('/src/first.integration.test.ts'))),
			false,
		)
	}
})

test('records spawn errors only after child close and fails closed', async (t) => {
	const f = await fixture(t)
	const result = await runSectioned({
		root: f.root,
		directory: f.output,
		run: (command, args, options) =>
			new Promise((resolve) => {
				const child = spawn(command, args, { ...options, shell: false, env: { PATH: '' } })
				let error
				child.once('error', (caught) => {
					error = caught
				})
				child.once('close', (code, signal) =>
					resolve({ code, signal, stdout: '', stderr: '', ...(error ? { error: error.message } : {}) }),
				)
			}),
	})
	assert.equal(result.success, false)
	assert.equal(result.results[0].code, -2)
	assert.match(result.results[0].error, /spawn pnpm ENOENT/)
})

test('rejects missing discovery and source-local or pre-existing report paths', async (t) => {
	const f = await fixture(t)
	const noDiscovery = await runSectioned({
		root: f.root,
		directory: f.output,
		run: async () => ({ code: 0, signal: null, stdout: 'not JSON', stderr: '' }),
	})
	assert.equal(noDiscovery.success, false)
	assert.equal(noDiscovery.results[0].name, 'discover')
	await assert.rejects(runSectioned({ root: f.root, directory: path.join(f.root, 'reports') }), /outside/)
	const existing = path.join(f.directory, 'existing')
	await mkdir(existing)
	await assert.rejects(runSectioned({ root: f.root, directory: existing }), { code: 'EEXIST' })
})

test('Vitest JSON report validation rejects pending, empty and internally inconsistent suites', () => {
	const namedReport = {
		...passedReport,
		testResults: [
			{
				name: '/checkout/src/example.test.ts',
				status: 'passed',
				assertionResults: [{ status: 'passed' }],
			},
		],
	}
	assert.equal(validateReport(namedReport), true)
	assert.equal(validateReport(passedReport), true)
	for (const report of [
		{ ...passedReport, numTotalTests: 0, numPassedTests: 0, testResults: [] },
		{ ...passedReport, numPendingTests: 1 },
		{ ...passedReport, numTodoTests: 1 },
		{ ...passedReport, numFailedTests: 1 },
		{
			...passedReport,
			testResults: [{ name: '/checkout/src/example.test.ts', status: 'passed', assertionResults: [] }],
		},
		{
			...passedReport,
			testResults: [
				{ name: '/checkout/src/example.test.ts', status: 'failed', assertionResults: [{ status: 'passed' }] },
			],
		},
	])
		assert.equal(validateReport(report), false)
})
