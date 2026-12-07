import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { mkdir, readFile, readdir, realpath, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'
import { fileURLToPath } from 'node:url'

export const privateBoundaryFiles = [
	'src/work/gates.ts',
	'src/work/worktrees.ts',
	'src/commands/init.ts',
	'src/commands/lane/index.ts',
]

const integrationPattern = /\.integration\.(?:test|spec)\.ts$/
const e2ePattern = /\.e2e\.(?:test|spec)\.ts$/
const namedTestPattern = /\.(?:test|spec)\.ts$/

function outsideCheckout(root, physicalDirectory) {
	const relative = path.relative(root, physicalDirectory)
	return relative !== '' && relative.startsWith(`..${path.sep}`)
}

async function sourceIdentity(root) {
	const hash = createHash('sha256')
	for (const name of ['src', 'test']) {
		const entries = await readdir(path.join(root, name), { recursive: true, withFileTypes: true })
		for (const entry of entries.sort(
			(a, b) => a.parentPath.localeCompare(b.parentPath) || a.name.localeCompare(b.name),
		)) {
			if (!entry.isFile()) continue
			const file = path.join(entry.parentPath, entry.name)
			hash.update(path.relative(root, file))
				.update('\0')
				.update(await readFile(file))
				.update('\0')
		}
	}
	for (const name of [
		'package.json',
		'pnpm-lock.yaml',
		'vitest.config.ts',
		'eslint.config.mjs',
		'tsconfig.json',
		'pnpm-workspace.yaml',
		'.husky/pre-commit',
		'.husky/commit-msg',
		'.github/workflows/ci.yml',
	]) {
		let contents
		try {
			contents = await readFile(path.join(root, name))
		} catch (error) {
			if (error.code === 'ENOENT') continue
			throw error
		}
		hash.update(name).update('\0').update(contents).update('\0')
	}
	return hash.digest('hex')
}

function testFiles(stdout, root) {
	let discovered
	try {
		discovered = JSON.parse(stdout)
	} catch {
		throw new Error('Vitest discovery did not return JSON.')
	}
	if (!Array.isArray(discovered) || discovered.length === 0)
		throw new Error('Vitest discovery returned no test files.')
	const seen = new Set()
	return discovered.map((entry) => {
		if (typeof entry?.file !== 'string' || entry.file.length === 0)
			throw new Error('Vitest discovery returned a malformed file entry.')
		const file = path.resolve(root, entry.file)
		const relative = path.relative(root, file)
		if (!relative.startsWith(`src${path.sep}`) || relative.startsWith(`..${path.sep}`))
			throw new Error(`Vitest discovery escaped src/: ${entry.file}`)
		if (seen.has(file)) throw new Error(`Vitest discovery duplicated a file: ${entry.file}`)
		seen.add(file)
		return file
	})
}

export async function buildTestPlan(root, discoveredFiles) {
	const rootPath = await realpath(root)
	const unitFiles = []
	const inlineTestFiles = []
	const integrationFiles = []
	const e2eFiles = []
	const skippedPrivateBoundary = []
	const privateBoundary = new Set(privateBoundaryFiles.map((file) => path.resolve(rootPath, file)))
	const listed = new Set(discoveredFiles.filter((file) => privateBoundary.has(file)))
	const discovered = new Set(discoveredFiles)

	for (const relative of privateBoundaryFiles) {
		const absolute = path.resolve(rootPath, relative)
		const source = await readFile(absolute, 'utf8')
		if (source.includes('import.meta.vitest') && !discovered.has(absolute))
			throw new Error(`Vitest did not discover inline tests in ${relative}.`)
		if (!source.includes('import.meta.vitest')) skippedPrivateBoundary.push(relative)
	}

	for (const file of discoveredFiles) {
		const relative = path.relative(rootPath, file)
		if (privateBoundary.has(file)) {
			if (!listed.has(file)) throw new Error(`Vitest omitted discovered private-boundary tests: ${relative}`)
			integrationFiles.push(file)
			continue
		}
		if (!namedTestPattern.test(file)) {
			const source = await readFile(file, 'utf8')
			if (!source.includes('import.meta.vitest'))
				throw new Error(`Vitest discovered an unrecognized source test: ${relative}`)
			inlineTestFiles.push(file)
			continue
		}
		if (e2ePattern.test(file)) e2eFiles.push(file)
		else if (integrationPattern.test(file)) integrationFiles.push(file)
		else unitFiles.push(file)
	}

	const byRelative = (left, right) => path.relative(rootPath, left).localeCompare(path.relative(rootPath, right))
	for (const files of [unitFiles, inlineTestFiles, integrationFiles, e2eFiles]) files.sort(byRelative)
	if (unitFiles.length === 0) throw new Error('Vitest discovery found no unit tests.')
	if (integrationFiles.length === 0) throw new Error('Vitest discovery found no integration tests.')
	if (e2eFiles.length === 0) throw new Error('Vitest discovery found no E2E tests.')
	const allFiles = [...new Set(discoveredFiles)].sort(byRelative)
	return {
		units: unitFiles,
		inline: inlineTestFiles,
		integration: integrationFiles,
		e2e: e2eFiles,
		allFiles,
		inlineFiles: allFiles.filter((file) => privateBoundary.has(file)),
		skippedPrivateBoundary,
	}
}

export function validateReport(report) {
	if (!Array.isArray(report?.testResults) || report.testResults.length === 0) return false
	const assertions = []
	const names = new Set()
	for (const suite of report.testResults) {
		if (typeof suite?.name !== 'string' || suite.name.length === 0) return false
		if (names.has(suite.name)) return false
		names.add(suite.name)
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

function parseToolingReport(stdout) {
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

export function validateToolingReport(stdout) {
	return parseToolingReport(stdout) !== null
}

async function execute(command, args, options) {
	return new Promise((resolve) => {
		const child = spawn(command, args, { ...options, shell: false, stdio: ['ignore', 'pipe', 'pipe'] })
		let stdout = ''
		let stderr = ''
		let spawnError = null
		child.stdout.on('data', (chunk) => {
			stdout += chunk
			process.stdout.write(chunk)
		})
		child.stderr.on('data', (chunk) => {
			stderr += chunk
			process.stderr.write(chunk)
		})
		child.once('error', (error) => {
			spawnError = error
		})
		child.once('close', (code, signal) =>
			resolve({
				code,
				signal,
				stdout,
				stderr,
				...(spawnError ? { error: spawnError.message } : {}),
			}),
		)
	})
}

function vitestCommand(files, report) {
	return {
		command: 'pnpm',
		args: [
			'exec',
			'vitest',
			'run',
			'--allowOnly=false',
			'--reporter=default',
			'--reporter=json',
			`--outputFile.json=${report}`,
			...files,
		],
	}
}

async function prepareDirectory(root, directory) {
	if (!path.isAbsolute(directory)) throw new Error('Test output directory must be absolute.')
	const parent = await realpath(path.dirname(directory))
	const physicalDirectory = path.join(parent, path.basename(directory))
	if (!outsideCheckout(root, physicalDirectory)) throw new Error('Test outputs must be outside the source checkout.')
	await mkdir(directory, { recursive: false, mode: 0o700 })
}

function toolingCommand() {
	return {
		command: process.execPath,
		args: ['--test', '--test-reporter=tap', 'test/run-tests.test.mjs', 'test/run-sectioned.test.mjs'],
	}
}

export async function runSectioned({ root, directory, env = process.env, run = execute }) {
	const physicalRoot = await realpath(root)
	await prepareDirectory(physicalRoot, directory)
	const workerEnv = {
		...env,
		PNPM_CONFIG_VERIFY_DEPS_BEFORE_RUN: 'false',
		PNPM_CONFIG_IGNORE_SCRIPTS: 'true',
	}
	const identity = await sourceIdentity(physicalRoot)
	const results = []
	let plan = null

	async function runSection(name, command, args, options = {}) {
		const started = performance.now()
		const childOptions = { cwd: physicalRoot, env: workerEnv }
		if (options.tooling) {
			childOptions.env = { ...workerEnv }
			delete childOptions.env.NODE_TEST_CONTEXT
		}
		const result = await run(command, args, childOptions)
		await writeFile(path.join(directory, `${name}.stdout.log`), result.stdout ?? '')
		await writeFile(path.join(directory, `${name}.stderr.log`), result.stderr ?? '')
		let report = null
		let totalTests = null
		let valid = result.code === 0 && result.signal === null && !result.error
		let error = result.error ?? null
		if (options.discovery && valid) {
			try {
				plan = await buildTestPlan(physicalRoot, testFiles(result.stdout, physicalRoot))
			} catch (caught) {
				valid = false
				error = caught.message
			}
		} else if (options.test && valid) {
			try {
				report = JSON.parse(await readFile(options.report, 'utf8'))
				valid = validateReport(report)
				if (!valid) throw new Error(`Vitest JSON report was invalid for ${name}.`)
				const reportedFiles = report.testResults
					.map((suite) => {
						if (typeof suite?.name !== 'string' || suite.name.length === 0)
							throw new Error('Vitest JSON report omitted suite name.')
						return path.resolve(physicalRoot, suite.name)
					})
					.sort()
				const expectedFiles = options.coverageFiles
					? options.coverageFiles.map((file) => path.resolve(physicalRoot, file)).sort()
					: options.files.map((file) => path.resolve(physicalRoot, file)).sort()
				if (JSON.stringify(reportedFiles) !== JSON.stringify(expectedFiles))
					throw new Error(
						`Vitest JSON suite coverage mismatch for ${name}: expected ${JSON.stringify(expectedFiles)}, got ${JSON.stringify(reportedFiles)}.`,
					)
			} catch (caught) {
				valid = false
				error = caught.message
			}
		} else if (options.tooling && valid) {
			report = parseToolingReport(result.stdout ?? '')
			valid = report !== null
			totalTests = report?.tests ?? null
		}
		if (!valid && error === null) error = `Section ${name} did not produce a valid complete report.`
		const coverageFiles = options.coverageFiles ?? options.files
		results.push({
			name,
			code: result.code,
			signal: result.signal,
			elapsedMs: performance.now() - started,
			valid,
			error,
			totalTests: options.test ? (report?.numTotalTests ?? totalTests) : totalTests,
			report: options.test ? options.report : null,
			files: coverageFiles?.map((file) => path.resolve(physicalRoot, file)) ?? [],
		})
		await writeFile(
			path.join(directory, 'result.json'),
			JSON.stringify({ identity, complete: false, plan, results }, null, 2),
		)
		return valid
	}

	const discovery = ['exec', 'vitest', 'list', '--filesOnly', '--json']
	if (!(await runSection('discover', 'pnpm', discovery, { discovery: true })))
		return finish(false, identity, plan, results, physicalRoot, directory)

	const unitReport = path.join(directory, 'units.json')
	const unitFiles = [...new Set([...plan.units, ...plan.inline])].sort()
	const unitCommand = vitestCommand(unitFiles, unitReport)
	if (
		!(await runSection('units', unitCommand.command, unitCommand.args, {
			test: true,
			report: unitReport,
			files: unitFiles,
		}))
	)
		return finish(false, identity, plan, results, physicalRoot, directory)

	let index = 0
	for (const file of plan.integration) {
		index++
		const name = `integration-${String(index).padStart(3, '0')}`
		const report = path.join(directory, `${name}.json`)
		const command = vitestCommand([file], report)
		if (
			!(await runSection(name, command.command, command.args, {
				test: true,
				report,
				files: [file],
				coverageFiles: [file],
			}))
		)
			return finish(false, identity, plan, results, physicalRoot, directory)
	}

	index = 0
	for (const file of plan.e2e) {
		index++
		const name = `e2e-${String(index).padStart(3, '0')}`
		const report = path.join(directory, `${name}.json`)
		const command = vitestCommand([file], report)
		if (
			!(await runSection(name, command.command, command.args, {
				test: true,
				report,
				files: [file],
				coverageFiles: [file],
			}))
		)
			return finish(false, identity, plan, results, physicalRoot, directory)
	}

	const { command, args } = toolingCommand()
	if (
		!(await runSection('tooling', command, args, {
			tooling: true,
		}))
	)
		return finish(false, identity, plan, results, physicalRoot, directory)
	return finish(true, identity, plan, results, physicalRoot, directory)
}

async function finish(requestedSuccess, identity, plan, results, root, directory) {
	const discoveredFiles = plan?.allFiles ?? []
	const reported = results
		.filter((result) => result.name !== 'discover' && result.name !== 'tooling')
		.flatMap((result) => result.files ?? [])
		.sort()
	const testSections = results.filter((result) => result.name !== 'discover' && result.name !== 'tooling')
	const failedSections = testSections.some((result) => !result.valid)
	const expected = [...discoveredFiles].map((file) => path.resolve(root, file)).sort()
	const duplicate = new Set(reported).size !== reported.length
	const missing = expected.filter((file) => !reported.includes(file))
	const extra = reported.filter((file) => !expected.includes(file))
	if (duplicate || missing.length || extra.length)
		results.push({
			name: 'coverage',
			code: null,
			signal: null,
			elapsedMs: 0,
			valid: false,
			error: `Executed suite coverage mismatch: missing ${missing.length}, extra ${extra.length}, duplicate ${duplicate}.`,
		})
	const coverageValid = plan !== null && !failedSections && !duplicate && missing.length === 0 && extra.length === 0
	const unchanged = identity === (await sourceIdentity(root))
	const summary = {
		identity,
		unchanged,
		complete: requestedSuccess && unchanged && coverageValid,
		success: requestedSuccess && unchanged && coverageValid,
		plan,
		results,
	}
	await writeFile(path.join(directory, 'result.json'), JSON.stringify(summary, null, 2))
	return summary
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	const directory =
		process.env.TROWEL_TEST_OUTPUT_DIR ??
		path.join(process.env.TMPDIR ?? tmpdir(), `trowel-test-ci-${process.pid}-${Date.now()}`)
	try {
		const summary = await runSectioned({ root: process.cwd(), directory })
		process.stdout.write(`Test results: ${directory}\n`)
		if (!summary.success) process.exitCode = 1
	} catch (error) {
		process.stderr.write(`${error.message}\n`)
		process.exitCode = 1
	}
}
