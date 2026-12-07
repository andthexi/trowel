import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { mkdir, readFile, readdir, realpath, writeFile } from 'node:fs/promises'
import { availableParallelism, freemem, tmpdir, totalmem } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'
import { fileURLToPath } from 'node:url'

export const lanes = ['module', 'boundary', 'e2e', 'tooling']
export const privateBoundaryFiles = [
	'src/work/gates.ts',
	'src/work/worktrees.ts',
	'src/commands/init.ts',
	'src/commands/lane/index.ts',
]

export function laneCommand(lane, report) {
	if (!lanes.includes(lane)) throw new Error(`Unknown test lane: ${lane}`)
	if (lane === 'tooling')
		return { command: process.execPath, args: ['--test', '--test-reporter=tap', 'test/run-tests.test.mjs'] }
	const filters =
		lane === 'module'
			? [
					'--exclude',
					'**/*.integration.test.ts',
					'--exclude',
					'**/*.e2e.test.ts',
					...privateBoundaryFiles.flatMap((file) => ['--exclude', file]),
				]
			: lane === 'boundary'
				? ['.integration.test.ts', ...privateBoundaryFiles]
				: ['.e2e.test.ts']
	return {
		command: 'pnpm',
		args: [
			'exec',
			'vitest',
			'run',
			...filters,
			'--allowOnly=false',
			'--reporter=default',
			'--reporter=json',
			`--outputFile.json=${report}`,
		],
	}
}

export function validateReport(report) {
	if (!Array.isArray(report?.testResults) || report.testResults.length === 0) return false
	const assertions = []
	for (const suite of report.testResults) {
		if (suite?.status !== 'passed' || !Array.isArray(suite.assertionResults) || suite.assertionResults.length === 0)
			return false
		assertions.push(...suite.assertionResults)
	}
	return (
		report.success === true &&
		report.numTotalTests > 0 &&
		report.numFailedTests === 0 &&
		report.numPendingTests === 0 &&
		report.numTodoTests === 0 &&
		report.numPassedTests === report.numTotalTests &&
		report.numFailedTestSuites === 0 &&
		assertions.length === report.numTotalTests &&
		assertions.every((assertion) => assertion?.status === 'passed')
	)
}

function toolingReport(stdout) {
	const values = {}
	for (const name of ['tests', 'pass', 'fail', 'cancelled', 'skipped', 'todo']) {
		const matches = [...stdout.matchAll(new RegExp(`^# ${name} (\\d+)$`, 'gm'))]
		if (matches.length !== 1) return null
		values[name] = Number(matches[0][1])
	}
	return values.tests > 0 &&
		values.pass === values.tests &&
		values.fail === 0 &&
		values.cancelled === 0 &&
		values.skipped === 0 &&
		values.todo === 0
		? values
		: null
}

export function checkBudgets(budgets, identity, results) {
	if (
		budgets?.version !== 1 ||
		budgets.status !== 'qualified' ||
		budgets.node !== identity.node ||
		budgets.pnpm !== identity.pnpm ||
		budgets.workers !== identity.workers ||
		budgets.dependencies !== identity.dependencies
	)
		throw new Error('Runtime budgets are absent or incompatible with this toolchain/dependency/worker identity.')
	for (const result of results) {
		const budget = budgets.lanes?.[result.lane]
		if (!Number.isFinite(budget) || budget <= 0) throw new Error(`Missing runtime budget: ${result.lane}`)
		if (result.elapsedMs > budget)
			throw new Error(
				`Runtime budget exceeded: ${result.lane} (${result.elapsedMs.toFixed(1)}ms > ${budget}ms); diagnose before rerunning.`,
			)
	}
}

async function sourceIdentity(root) {
	const hash = createHash('sha256')
	async function visit(relative) {
		const entries = await readdir(path.join(root, relative), { withFileTypes: true })
		for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
			const name = path.join(relative, entry.name)
			if (entry.isDirectory()) await visit(name)
			else if (entry.isFile())
				hash.update(name)
					.update('\0')
					.update(await readFile(path.join(root, name)))
					.update('\0')
		}
	}
	await visit('src')
	await visit('test')
	for (const name of ['package.json', 'pnpm-lock.yaml', 'vitest.config.ts', 'eslint.config.mjs', 'tsconfig.json'])
		hash.update(name)
			.update('\0')
			.update(await readFile(path.join(root, name)))
			.update('\0')
	return hash.digest('hex')
}

async function execute(command, args, options) {
	return new Promise((resolve, reject) => {
		const child = spawn(command, args, { ...options, shell: false, stdio: ['ignore', 'pipe', 'pipe'] })
		let stdout = ''
		let stderr = ''
		child.stdout.on('data', (chunk) => {
			stdout += chunk
			process.stdout.write(chunk)
		})
		child.stderr.on('data', (chunk) => {
			stderr += chunk
			process.stderr.write(chunk)
		})
		child.once('error', reject)
		child.once('close', (code, signal) => resolve({ code, signal, stdout, stderr }))
	})
}

export async function runTests({ root, directory, benchmark = false, env = process.env, run = execute }) {
	if (!path.isAbsolute(directory)) throw new Error('Test output directory must be absolute.')
	const physicalRoot = await realpath(root)
	const physicalDirectory = path.join(await realpath(path.dirname(directory)), path.basename(directory))
	const relative = path.relative(physicalRoot, physicalDirectory)
	if (relative === '' || !relative.startsWith(`..${path.sep}`))
		throw new Error('Test outputs must be outside the source checkout.')
	const workers = env.VITEST_MAX_WORKERS ?? '2'
	if (!/^[1-9]\d*$/.test(workers)) throw new Error('VITEST_MAX_WORKERS must be a positive integer.')
	const workerEnv = {
		...env,
		VITEST_MAX_WORKERS: workers,
		PNPM_CONFIG_VERIFY_DEPS_BEFORE_RUN: 'false',
		PNPM_CONFIG_IGNORE_SCRIPTS: 'true',
	}
	const dependencies = createHash('sha256')
		.update(await readFile(path.join(root, 'pnpm-lock.yaml')))
		.digest('hex')
	const pm = await run('pnpm', ['--version'], { cwd: root, env: workerEnv })
	if (pm.code !== 0) throw new Error('Cannot identify pnpm.')
	const identity = {
		node: process.version,
		pnpm: pm.stdout.trim(),
		workers,
		dependencies,
		source: await sourceIdentity(root),
		cpus: availableParallelism(),
		totalMemory: totalmem(),
		freeMemory: freemem(),
	}
	const budgets = JSON.parse(await readFile(path.join(root, 'test/runtime-budgets.json'), 'utf8'))
	if (!benchmark) checkBudgets(budgets, identity, [])
	await mkdir(directory, { recursive: false, mode: 0o700 })
	const results = []
	for (const lane of lanes) {
		const reportPath = path.join(directory, `${lane}.json`)
		const { command, args } = laneCommand(lane, reportPath)
		const started = performance.now()
		const result = await run(command, args, { cwd: root, env: workerEnv })
		await writeFile(path.join(directory, `${lane}.stdout.log`), result.stdout)
		await writeFile(path.join(directory, `${lane}.stderr.log`), result.stderr)
		let valid = result.code === 0 && result.signal === null
		let report = null
		if (lane !== 'tooling') {
			try {
				report = JSON.parse(await readFile(reportPath, 'utf8'))
				valid &&= validateReport(report)
			} catch {
				valid = false
			}
		} else {
			report = toolingReport(result.stdout)
			valid &&= report !== null
		}
		results.push({
			lane,
			elapsedMs: performance.now() - started,
			code: result.code,
			signal: result.signal,
			valid,
			report: lane === 'tooling' ? null : reportPath,
			totalTests: lane === 'tooling' ? (report?.tests ?? null) : (report?.numTotalTests ?? null),
		})
		await writeFile(
			path.join(directory, 'result.json'),
			JSON.stringify({ identity, benchmark, complete: false, results }, null, 2),
		)
		if (!valid) break
	}
	const unchanged = identity.source === (await sourceIdentity(root))
	let budgetError = null
	if (!benchmark && results.every((result) => result.valid)) {
		try {
			checkBudgets(budgets, identity, results)
		} catch (error) {
			budgetError = error.message
		}
	}
	const success =
		unchanged && results.length === lanes.length && results.every((result) => result.valid) && !budgetError
	const summary = {
		identity,
		benchmark,
		complete: results.length === lanes.length,
		success,
		unchanged,
		budgetError,
		results,
	}
	await writeFile(path.join(directory, 'result.json'), JSON.stringify(summary, null, 2))
	return summary
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	const args = process.argv.slice(2)
	try {
		if (args.some((arg) => arg !== '--benchmark'))
			throw new Error('Only --benchmark is supported; use TROWEL_TEST_OUTPUT_DIR for a fresh output directory.')
		const directory =
			process.env.TROWEL_TEST_OUTPUT_DIR ??
			path.join(process.env.TMPDIR ?? tmpdir(), `trowel-tests-${process.pid}-${Date.now()}`)
		const summary = await runTests({ root: process.cwd(), directory, benchmark: args.includes('--benchmark') })
		process.stdout.write(`Test results: ${directory}\n`)
		if (summary.budgetError) process.stderr.write(`${summary.budgetError}\n`)
		process.exitCode = summary.success ? 0 : 1
	} catch (error) {
		process.stderr.write(`${error.message}\n`)
		process.exitCode = 1
	}
}
