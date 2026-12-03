import { spawn, type ChildProcess } from 'node:child_process'
import { chmod, mkdir, readFile, readlink, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { promisify } from 'node:util'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { runChangeCreate } from './change-create.ts'
import { laneStart, laneContinue } from './lane/index.ts'
import { buildGrillCommandRuntime, buildStorage, loadCommandBase } from './runtime.ts'
import { parseConfigJson } from '../config/index.ts'
import { changeSchema, laneSchema, sliceSchema, type ChangeRecord, type SliceRecord } from '../storages/models.ts'
import { getStorage } from '../storages/registry.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { prepareCli, type PreparedCli } from '../test-utils/prepared-cli.ts'
import { createRepoGit } from '../utils/git-ops.ts'

const exec = promisify((await import('node:child_process')).execFile)
const originalCli = new URL('../main.ts', import.meta.url)

type HarnessRecord = {
	pid: number
	startTime: string
	executable: string
	args: string[]
	cwd: string
	systemPrompt: string | null
	stdin: string
	turnIn: unknown
}

type LaunchRecord = { pid: number; startTime: string; executable: string; args: string[]; role: 'harness' | 'probe' | 'provider' }
type CliProcess = { child: ChildProcess; closed: Promise<void> }
type TestProject = Awaited<ReturnType<typeof setupTestRepoWithBare>> & {
	bin: string
	record: string
	ghRecord: string
	launchRecord: string
	drainedRecord: string
	configPath: string
	owner: FixtureLifetime
	controller: AbortController
	cliProcesses: Set<CliProcess>
	openStores: Set<WorkflowStore>
	withEnvironment<T>(run: () => Promise<T>): Promise<T>
	ownStore(store: WorkflowStore): WorkflowStore
	closeStore(store: WorkflowStore): Promise<void>
	waitForFixtureChildren(): Promise<void>
	stopOwned(): Promise<void>
}

type OwnedProject = { project: TestProject; drain(): Promise<void> }
type ProcessOutcome = { code: number | null; signal: string | null; stdout: string; stderr: string }

const fixtureConfig = parseConfigJson(
	JSON.stringify({
		storage: { type: 'json', path: '.trowel/workflow.json' },
		harness: { type: 'hermes', model: 'configured-model', profile: 'configured-profile' },
		ship: { pr: { change: false, slice: false }, review: { change: false, slice: false } },
		turn: { maxConcurrent: 1, copyToWorktree: [] },
		work: { audit: { change: false, slice: false }, gate: [], recovery: { maxAttempts: 0 }, rework: { maxAttempts: 0 } },
	}),
	'Harness integration fixture config',
)

const hermesFixture = `#!/usr/bin/env node
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs'
import path from 'node:path'
const args = process.argv.slice(2)
const stat = readFileSync('/proc/self/stat', 'utf8')
const startTime = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19]
const launch = { pid: process.pid, startTime, executable: process.argv[1], args, role: args[0] === '--version' ? 'probe' : 'harness' }
appendFileSync(process.env.TROWEL_HARNESS_LAUNCHES, JSON.stringify(launch) + String.fromCharCode(10))
let finished = false
async function finish(code, message, errorMessage = '') {
  if (finished) return
  finished = true
  await new Promise(resolve => process.stdout.write(message, resolve))
  await new Promise(resolve => process.stderr.write(errorMessage, resolve))
  appendFileSync(process.env.TROWEL_HARNESS_DRAINED, JSON.stringify({ pid: process.pid, startTime }) + String.fromCharCode(10))
  process.exit(code)
}
process.on('SIGTERM', () => void finish(143, 'fixture child stopped by owned teardown' + String.fromCharCode(10)))
process.on('SIGINT', () => void finish(130, 'fixture child interrupted by owned teardown' + String.fromCharCode(10)))
const interactive = args[0] === '--profile' && args[1] === 'configured-profile' && args[2] === 'chat' && args[3] === '--cli' && args[4] === '--model' && args[5] === 'configured-model' && (args.length === 6 || (args.length === 8 && args[6] === '-q'))
const print = JSON.stringify(args) === JSON.stringify(['--profile', 'configured-profile', 'chat', '--query-file', '-', '--oneshot', '--format', 'stream-json', '--source', 'tool', '--yolo', '--model', 'configured-model'])
if (args.length === 1 && args[0] === '--version') void finish(0, 'hermes 1.2.3 (fixture)' + String.fromCharCode(10))
else if (!interactive && !print) void finish(64, 'Unexpected fixture hermes argv: ' + JSON.stringify(args) + String.fromCharCode(10))
else {
  const isInteractive = args.includes('--cli')
  let stdin = ''
  if (!isInteractive) for await (const chunk of process.stdin) stdin += chunk
  const record = { ...launch, args, cwd: process.cwd(), systemPrompt: process.env.HERMES_EPHEMERAL_SYSTEM_PROMPT ?? null, stdin, turnIn: null }
  try { record.turnIn = JSON.parse(readFileSync(path.join(process.cwd(), '.trowel', 'turn-in.json'), 'utf8')) } catch {}
  appendFileSync(process.env.TROWEL_HARNESS_RECORD, JSON.stringify(record) + String.fromCharCode(10))
  if (isInteractive) void finish(Number(process.env.TROWEL_HERMES_EXIT ?? '0'), 'fixture interactive complete' + String.fromCharCode(10))
  else {
    writeFileSync(path.join(process.cwd(), '.trowel', 'turn-out.json'), JSON.stringify({ verdict: 'partial', notes: 'Fixture exercises external Turn transport without claiming implementation completion.' }))
    void finish(0, 'fixture print complete' + String.fromCharCode(10))
  }
}
`

const ghFixture = `#!/usr/bin/env node
import { appendFileSync, readFileSync } from 'node:fs'
const args = process.argv.slice(2)
const stat = readFileSync('/proc/self/stat', 'utf8')
const startTime = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19]
const launch = { pid: process.pid, startTime, executable: process.argv[1], args, role: 'provider' }
appendFileSync(process.env.TROWEL_HARNESS_LAUNCHES, JSON.stringify(launch) + String.fromCharCode(10))
appendFileSync(process.env.TROWEL_GH_RECORD, JSON.stringify(args) + String.fromCharCode(10))
const openList = ['pr', 'list', '--state', 'open', '--json', 'number,headRefName,isDraft,url,labels,reviewDecision']
const anyHead = args.length === 8 && args[0] === 'pr' && args[1] === 'list' && args[2] === '--head' && /^[a-z0-9-]+$/.test(args[3]) && args[4] === '--state' && args[5] === 'all' && args[6] === '--json' && args[7] === 'number,state,isDraft,labels,reviewDecision'
let finished = false
async function finish(code, message, errorMessage = '') {
  if (finished) return
  finished = true
  await new Promise(resolve => process.stdout.write(message, resolve))
  await new Promise(resolve => process.stderr.write(errorMessage, resolve))
  appendFileSync(process.env.TROWEL_HARNESS_DRAINED, JSON.stringify({ pid: process.pid, startTime }) + String.fromCharCode(10))
  process.exit(code)
}
process.on('SIGTERM', () => void finish(143, 'fixture child stopped by owned teardown' + String.fromCharCode(10)))
process.on('SIGINT', () => void finish(130, 'fixture child interrupted by owned teardown' + String.fromCharCode(10)))
if (args.length === 1 && args[0] === '--version') void finish(0, 'gh version 2.50.0 (fixture)' + String.fromCharCode(10))
else if (args.length === 2 && args[0] === 'auth' && args[1] === 'status') void finish(0, 'fixture auth ok' + String.fromCharCode(10))
else if (JSON.stringify(args) === JSON.stringify(openList) || anyHead) void finish(0, '[]' + String.fromCharCode(10))
else void finish(64, '', 'Unexpected fixture gh argv: ' + JSON.stringify(args) + String.fromCharCode(10))
`

function supportedGhCall(args: string[]): boolean {
	if (args.length === 1 && args[0] === '--version') return true
	if (args.length === 2 && args[0] === 'auth' && args[1] === 'status') return true
	if (
		JSON.stringify(args) ===
		JSON.stringify(['pr', 'list', '--state', 'open', '--json', 'number,headRefName,isDraft,url,labels,reviewDecision'])
	)
		return true
	return (
		args.length === 8 &&
		args[0] === 'pr' &&
		args[1] === 'list' &&
		args[2] === '--head' &&
		/^[a-z0-9-]+$/.test(args[3] ?? '') &&
		args[4] === '--state' &&
		args[5] === 'all' &&
		args[6] === '--json' &&
		args[7] === 'number,state,isDraft,labels,reviewDecision'
	)
}

const owners: OwnedProject[] = []

afterEach(async () => {
	const errors: unknown[] = []
	for (const owner of owners.splice(0)) {
		owner.project.controller.abort()
		try {
			await owner.drain()
		} catch (error) {
			errors.push(error)
		}
	}
	if (errors.length) throw new AggregateError(errors, 'Owned harness fixture drainage failed; affected projects preserved.')
})

async function readJsonLines<T>(file: string): Promise<T[]> {
	try {
		return (await readFile(file, 'utf8'))
			.trim()
			.split('\n')
			.filter(Boolean)
			.map((line) => JSON.parse(line) as T)
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT') return []
		throw error
	}
}

async function processIdentity(pid: number): Promise<{ startTime: string; state: string; command: string[]; executable: string } | null> {
	try {
		const stat = await readFile(`/proc/${pid}/stat`, 'utf8')
		const tail = stat.slice(stat.lastIndexOf(')') + 2).split(' ')
		const command = (await readFile(`/proc/${pid}/cmdline`, 'utf8')).split('\0').filter(Boolean)
		const executable = await readlink(`/proc/${pid}/exe`)
		return { startTime: tail[19]!, state: tail[0]!, command, executable }
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT') return null
		throw error
	}
}

async function makeProject(prefix: string): Promise<TestProject> {
	const controller = new AbortController()
	const owner = new FixtureLifetime()
	await owner.begin(controller.signal)
	let fixtureStarted = false
	let repo: Awaited<ReturnType<typeof setupTestRepoWithBare>> | undefined
	let cleanupOwned: () => Promise<void> = async () => {
		await repo?.cleanup()
	}
	owner.cleanup(async () => cleanupOwned())
	try {
		repo = await setupTestRepoWithBare({ prefix })
		fixtureStarted = true
		const bin = path.join(repo.work, '.test-bin')
		const configPath = path.join(repo.work, '.trowel', 'config.json')
		const record = path.join(repo.work, '.trowel', 'harness-records.jsonl')
		const ghRecord = path.join(repo.work, '.trowel', 'gh-records.jsonl')
		const launchRecord = path.join(repo.work, '.trowel', 'child-launches.jsonl')
		const drainedRecord = path.join(repo.work, '.trowel', 'child-drained.jsonl')
		const cliProcesses = new Set<CliProcess>()
		const openStores = new Set<WorkflowStore>()
		let stopping: Promise<void> | undefined
		await mkdir(bin, { recursive: true })
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(
			path.join(repo.work, '.trowel', '.gitignore'),
			'workflow.json\nworkflow.json.*\nlock\nworktrees/\nlogs/\ntransports/\nrecords.jsonl\n',
		)
		await writeFile(configPath, JSON.stringify(fixtureConfig))
		await writeFile(path.join(bin, 'hermes'), hermesFixture)
		await writeFile(path.join(bin, 'gh'), ghFixture)
		await chmod(path.join(bin, 'hermes'), 0o755)
		await chmod(path.join(bin, 'gh'), 0o755)
		await exec('git', ['-C', repo.work, 'add', '.trowel/config.json', '.trowel/.gitignore', '.test-bin'])
		await exec('git', ['-C', repo.work, 'commit', '-q', '-m', 'fixture config and external harness'])
		const repoBase = repo
		const project: TestProject = {
			...repo,
			bin,
			record,
			ghRecord,
			launchRecord,
			drainedRecord,
			configPath,
			owner,
			controller,
			cliProcesses,
			openStores,
			withEnvironment: async <T>(run: () => Promise<T>): Promise<T> => {
				const previousCwd = process.cwd()
				const envKeys = [
					'PATH',
					'TROWEL_HARNESS_RECORD',
					'TROWEL_GH_RECORD',
					'TROWEL_HARNESS_LAUNCHES',
					'TROWEL_HARNESS_DRAINED',
					'TROWEL_HERMES_EXIT',
				] as const
				const previous = new Map(envKeys.map((key) => [key, process.env[key]]))
				process.chdir(repoBase.work)
				process.env.PATH = `${bin}${path.delimiter}${process.env.PATH ?? ''}`
				process.env.TROWEL_HARNESS_RECORD = record
				process.env.TROWEL_GH_RECORD = ghRecord
				process.env.TROWEL_HARNESS_LAUNCHES = launchRecord
				process.env.TROWEL_HARNESS_DRAINED = drainedRecord
				try {
					return await run()
				} finally {
					process.chdir(previousCwd)
					for (const key of envKeys) {
						const value = previous.get(key)
						if (value === undefined) delete process.env[key]
						else process.env[key] = value
					}
				}
			},
			ownStore(store: WorkflowStore): WorkflowStore {
				openStores.add(store)
				return store
			},
			closeStore: async (store: WorkflowStore): Promise<void> => {
				await store.close()
				openStores.delete(store)
			},
			waitForFixtureChildren: async (): Promise<void> => {
				const deadline = Date.now() + 4_000
				while (Date.now() < deadline) {
					const launched = await readJsonLines<LaunchRecord>(launchRecord)
					const drained = new Set(
						(await readJsonLines<LaunchRecord>(drainedRecord)).map((entry) => `${entry.pid}:${entry.startTime}`),
					)
					if (launched.every((entry) => drained.has(`${entry.pid}:${entry.startTime}`))) {
						const active = await Promise.all(
							launched.map(async (entry) => ({ entry, identity: await processIdentity(entry.pid) })),
						)
						if (
							active.every(
								({ entry, identity }) =>
									identity === null || (identity.startTime === entry.startTime && identity.state === 'Z'),
							)
						)
							return
					}
					await new Promise((resolve) => setTimeout(resolve, 10))
				}
				throw new Error('Owned fixture child output stream did not drain.')
			},
			stopOwned: async (): Promise<void> => {
				if (!stopping)
					stopping = (async () => {
						for (const cli of cliProcesses)
							if (cli.child.exitCode === null && cli.child.signalCode === null) cli.child.kill('SIGTERM')
						for (const cli of cliProcesses)
							await Promise.race([
								cli.closed,
								new Promise<never>((_, reject) =>
									setTimeout(
										() => reject(new Error('Owned actual CLI process did not close; preserving project.')),
										4_000,
									),
								),
							])
						const launched = await readJsonLines<LaunchRecord>(launchRecord)
						const drained = new Set(
							(await readJsonLines<LaunchRecord>(drainedRecord)).map((entry) => `${entry.pid}:${entry.startTime}`),
						)
						for (const child of launched) {
							if (drained.has(`${child.pid}:${child.startTime}`)) continue
							const before = await processIdentity(child.pid)
							if (!before)
								throw new Error(
									`Owned fixture child disappeared without stream-drain acknowledgement; preserving project: ${child.pid}:${child.startTime}`,
								)
							if (
								before.startTime !== child.startTime ||
								before.executable !== process.execPath ||
								!before.command.includes(child.executable)
							)
								throw new Error(
									`Owned fixture child identity uncertain; preserving project: ${child.pid}:${child.startTime}`,
								)
							process.kill(child.pid, 'SIGTERM')
							const deadline = Date.now() + 4_000
							while (Date.now() < deadline) {
								const current = await processIdentity(child.pid)
								if (!current || current.state === 'Z') break
								if (
									current.startTime !== child.startTime ||
									current.executable !== process.execPath ||
									!current.command.includes(child.executable)
								)
									throw new Error(
										`Owned fixture child identity changed; preserving project: ${child.pid}:${child.startTime}`,
									)
								await new Promise((resolve) => setTimeout(resolve, 20))
							}
							const current = await processIdentity(child.pid)
							if (current && current.state !== 'Z')
								throw new Error(`Owned fixture child remained active; preserving project: ${child.pid}:${child.startTime}`)
							throw new Error(
								`Owned fixture child was stopped without stream-drain acknowledgement; preserving project: ${child.pid}:${child.startTime}`,
							)
						}
					})()
				return stopping
			},
		}
		cleanupOwned = async () => {
			await project.stopOwned()
			for (const store of [...openStores]) await project.closeStore(store)
			await repoBase.cleanup()
		}
		owners.push({ project, drain: () => owner.drain() })
		return project
	} catch (error) {
		controller.abort()
		const drainError = await owner.drain().then(
			() => null,
			(failure: unknown) => failure,
		)
		if (!fixtureStarted && repo) await repo.cleanup()
		if (drainError)
			throw new AggregateError([error, drainError], 'Fixture setup failed; owned project preserved during uncertain cleanup.')
		throw error
	}
}

async function records(project: TestProject): Promise<HarnessRecord[]> {
	return readJsonLines<HarnessRecord>(project.record)
}

async function validateProviderBoundary(project: TestProject): Promise<string[][]> {
	const calls = await readJsonLines<string[]>(project.ghRecord)
	const unexpected = calls.filter((args) => !supportedGhCall(args))
	expect(unexpected, 'fixture gh observed only approved version/auth/PR-list argv').toEqual([])
	const launches = await readJsonLines<LaunchRecord>(project.launchRecord)
	for (const launch of launches) {
		if (launch.role === 'provider') {
			expect(launch.executable).toBe(path.join(project.bin, 'gh'))
			expect(supportedGhCall(launch.args)).toBe(true)
		} else expect(launch.executable).toBe(path.join(project.bin, 'hermes'))
	}
	const observed = await records(project)
	const harnessLaunches = launches.filter((launch) => launch.role === 'harness')
	const recordedArgs = observed.map((invocation) => invocation.args)
	expect(harnessLaunches.map((launch) => launch.args)).toEqual(recordedArgs)
	for (const invocation of observed) {
		const interactive =
			invocation.args[0] === '--profile' &&
			invocation.args[1] === 'configured-profile' &&
			invocation.args[2] === 'chat' &&
			invocation.args[3] === '--cli' &&
			invocation.args[4] === '--model' &&
			invocation.args[5] === 'configured-model' &&
			(invocation.args.length === 6 || (invocation.args.length === 8 && invocation.args[6] === '-q'))
		const print =
			JSON.stringify(invocation.args) ===
			JSON.stringify([
				'--profile',
				'configured-profile',
				'chat',
				'--query-file',
				'-',
				'--oneshot',
				'--format',
				'stream-json',
				'--source',
				'tool',
				'--yolo',
				'--model',
				'configured-model',
			])
		expect(interactive || print, 'configured external harness received only required CLI argv').toBe(true)
	}
	const drained = new Set((await readJsonLines<LaunchRecord>(project.drainedRecord)).map((entry) => `${entry.pid}:${entry.startTime}`))
	expect(
		launches.every((launch) => drained.has(`${launch.pid}:${launch.startTime}`)),
		'all fixture children acknowledged stdout/stderr drain',
	).toBe(true)
	const live = await Promise.all(launches.map(async (launch) => ({ launch, identity: await processIdentity(launch.pid) })))
	expect(
		live.every(({ launch, identity }) => identity === null || (identity.startTime === launch.startTime && identity.state === 'Z')),
		'all owned fixture processes exited after stream drain',
	).toBe(true)
	return calls
}

async function runWithinOperationGuard<T>(project: TestProject, label: string, run: () => Promise<T>): Promise<T> {
	const work = project.owner.run(run)
	let timer: ReturnType<typeof setTimeout> | undefined
	try {
		return await Promise.race([
			work,
			new Promise<never>((_, reject) => {
				timer = setTimeout(() => {
					project.controller.abort()
					reject(new Error(`${label} exceeded original 5000ms operation guard`))
				}, 5_000)
			}),
		])
	} catch (error) {
		await project.stopOwned()
		throw error
	} finally {
		if (timer) clearTimeout(timer)
	}
}

async function prepareActualCli(project: TestProject, args: string[], commandModule: URL): Promise<PreparedCli> {
	project.owner.assertActive()
	const prepared = prepareCli({
		commandModule,
		entry: originalCli,
		argv: args,
		cwd: project.work,
		signal: project.controller.signal,
		env: {
			...process.env,
			PATH: `${project.bin}${path.delimiter}${process.env.PATH ?? ''}`,
			TROWEL_HARNESS_RECORD: project.record,
			TROWEL_GH_RECORD: project.ghRecord,
			TROWEL_HARNESS_LAUNCHES: project.launchRecord,
			TROWEL_HARNESS_DRAINED: project.drainedRecord,
		},
	})
	const { child } = prepared
	const closed = project.owner.retain(prepared.result.then(() => undefined))
	const cli: CliProcess = { child, closed }
	project.cliProcesses.add(cli)
	void closed.finally(() => project.cliProcesses.delete(cli)).catch(() => undefined)
	const identity = await processIdentity(child.pid!)
	if (identity) {
		await writeFile(
			path.join(project.work, '.trowel', 'cli-process.json'),
			JSON.stringify({ pid: child.pid, startTime: identity.startTime, executable: identity.executable, argv: identity.command }),
		)
	}
	await prepared.ready
	return prepared
}

async function createWorkChange(project: TestProject): Promise<{ store: WorkflowStore; change: ChangeRecord; slice: SliceRecord }> {
	const store = project.ownStore(await getStorage(fixtureConfig.storage, project.work, project.work, true))
	try {
		await runChangeCreate(
			{ projectRoot: project.work, store, git: createRepoGit(project.work), stdout: () => {} },
			JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Harness Turn', body: 'Execute one configured Turn.' },
				slices: [{ title: 'One Slice', body: 'One real loop-selected Slice.', blockedBy: [], readyForAgent: true }],
			}),
		)
		const change = (await store.list(changeSchema))[0]!
		const slice = (await store.list(sliceSchema)).find((row) => row.changeId === change.id)!
		return { store, change, slice }
	} catch (error) {
		await project.closeStore(store)
		throw error
	}
}

test('fixture GitHub adapter records and rejects unsupported provider argv', async () => {
	const project = await makeProject('trowel-harness-gh-reject-')
	try {
		const result = await project.withEnvironment(async () => {
			const child = spawn(path.join(project.bin, 'gh'), ['pr', 'merge', '17'], {
				cwd: project.work,
				stdio: ['ignore', 'pipe', 'pipe'],
			})
			let stdout = '',
				stderr = '',
				stdoutEnded = false,
				stderrEnded = false
			child.stdout.setEncoding('utf8').on('data', (chunk: string) => {
				stdout += chunk
			})
			child.stderr.setEncoding('utf8').on('data', (chunk: string) => {
				stderr += chunk
			})
			child.stdout.on('end', () => {
				stdoutEnded = true
			})
			child.stderr.on('end', () => {
				stderrEnded = true
			})
			const outcome = await new Promise<{ code: number | null; signal: string | null }>((resolve, reject) => {
				child.once('error', reject)
				child.once('close', (code, signal) => resolve({ code, signal }))
			})
			expect(stdoutEnded).toBe(true)
			expect(stderrEnded).toBe(true)
			return { ...outcome, stdout, stderr }
		})
		expect(result.code).toBe(64)
		expect(result.stderr).toContain('Unexpected fixture gh argv')
		expect(await readJsonLines<string[]>(project.ghRecord)).toEqual([['pr', 'merge', '17']])
		await project.waitForFixtureChildren()
		const launches = await readJsonLines<LaunchRecord>(project.launchRecord)
		expect(launches).toHaveLength(1)
		expect(launches[0]!.executable).toBe(path.join(project.bin, 'gh'))
		expect(launches[0]!.args).toEqual(['pr', 'merge', '17'])
	} finally {
		await project.stopOwned()
	}
})

test('Grill runtime uses actual configured Hermes binding and runtime prompt inputs; propagates actual exit 17', async () => {
	const project = await makeProject('trowel-harness-grill-')
	try {
		await project.withEnvironment(async () => {
			const runtime = await runWithinOperationGuard(project, 'build actual Grill runtime', () =>
				buildGrillCommandRuntime('change start', 'start-change', 'start-change-out.json'),
			)
			await runWithinOperationGuard(project, 'actual configured Grill child success', () =>
				runtime.runInteractive({
					promptText: 'runtime-only system prompt',
					cwd: project.work,
					initialPrompt: 'runtime-only initial request',
				}),
			)
			process.env.TROWEL_HERMES_EXIT = '17'
			await expect(
				runWithinOperationGuard(project, 'actual configured Grill child exit 17', () =>
					runtime.runInteractive({
						promptText: 'runtime-only failure prompt',
						cwd: project.work,
						initialPrompt: 'failure request',
					}),
				),
			).rejects.toThrow(/hermes exited with code 17/)
		})
		const observed = await records(project)
		expect(observed).toHaveLength(2)
		await project.waitForFixtureChildren()
		await validateProviderBoundary(project)
		expect(observed[0]).toMatchObject({
			cwd: project.work,
			systemPrompt: 'runtime-only system prompt',
			args: ['--profile', 'configured-profile', 'chat', '--cli', '--model', 'configured-model', '-q', 'runtime-only initial request'],
		})
		expect(observed[1]).toMatchObject({ cwd: project.work, systemPrompt: 'runtime-only failure prompt' })
	} finally {
		await project.stopOwned()
	}
})

test('Lane start and continue use configured Hermes profile/model with runtime prompts; actual children drain', async () => {
	const project = await makeProject('trowel-harness-lane-')
	try {
		await project.withEnvironment(async () => {
			await runWithinOperationGuard(project, 'actual Lane start', () => laneStart('Configured Lane'))
			await runWithinOperationGuard(project, 'actual Lane continue', () => laneContinue('1'))
		})
		const observed = await records(project)
		expect(observed).toHaveLength(2)
		await project.waitForFixtureChildren()
		await validateProviderBoundary(project)
		for (const invocation of observed) {
			expect(invocation.args).toContain('--profile')
			expect(invocation.args).toContain('configured-profile')
			expect(invocation.args).toContain('--model')
			expect(invocation.args).toContain('configured-model')
			expect(invocation.cwd).toContain(path.join('.trowel', 'worktrees', 'lanes', '1'))
			expect(invocation.systemPrompt).toContain('Trowel Lane')
		}
		expect(observed[0]!.args.slice(-2)).toEqual(['-q', 'Configured Lane'])
		expect(observed[1]!.args).not.toContain('-q')
		const store = project.ownStore(await getStorage(fixtureConfig.storage, project.work, project.work))
		try {
			expect(await store.read(laneSchema, '1')).toMatchObject({ metadata: { state: 'ready', writerState: 'stopped' } })
		} finally {
			await project.closeStore(store)
		}
	} finally {
		await project.stopOwned()
	}
})

for (const scope of ['scoped', 'project'] as const) {
	describe(`AFK ${scope} configured harness`, () => {
		let project: TestProject
		let seeded: Awaited<ReturnType<typeof createWorkChange>>
		beforeEach(async () => {
			const started = performance.now()
			project = await makeProject(`trowel-harness-${scope}-`)
			expect(performance.now() - started, 'Harness project prerequisite exceeded original 5000ms').toBeLessThanOrEqual(5_000)
		})
		beforeEach(async () => {
			seeded = await runWithinOperationGuard(project, 'Work Change prerequisite', () => createWorkChange(project))
			await project.closeStore(seeded.store)
		})
		let workResult: ProcessOutcome
		let cli: PreparedCli
		beforeEach(async () => {
			const args = scope === 'scoped' ? ['change', 'work', seeded.change.id] : ['change', 'work']
			cli = await runWithinOperationGuard(project, 'actual Work CLI imports', () =>
				prepareActualCli(project, args, new URL('./work/index.ts', import.meta.url)),
			)
		})
		beforeEach(async () => {
			workResult = await runWithinOperationGuard(project, `actual ${scope} AFK command and Turn`, () => {
				cli.release()
				return cli.result
			})
		})
		test(`AFK ${scope} work dispatches a real Turn through configured print harness`, async () => {
			try {
				expect(workResult.code, workResult.stderr).toBe(0)
				expect(workResult.stdout).toContain('partial/unknown output; preserved for exact recovery')

				const observed = await records(project)
				expect(observed).toHaveLength(1)
				expect(observed[0]!.args).toContain('--profile')
				expect(observed[0]!.args).toContain('configured-profile')
				expect(observed[0]!.args).toContain('--model')
				expect(observed[0]!.args).toContain('configured-model')
				expect(observed[0]!.cwd).toContain(path.join('.trowel', 'worktrees', 'changes', seeded.change.id))
				expect(observed[0]!.stdin).toContain('One Slice')
				expect(observed[0]!.stdin).toContain('One real loop-selected Slice.')
				const readback = project.ownStore(await getStorage(fixtureConfig.storage, project.work, project.work))
				try {
					expect(await readback.read(sliceSchema, seeded.slice.id)).toMatchObject({ readyForAgent: true, implementedAt: null })
				} finally {
					await project.closeStore(readback)
				}
			} finally {
				await project.stopOwned()
			}
		})
	})
}

test('buildStorage binds selected JSON Storage to owning project and real created rows', async () => {
	const project = await makeProject('trowel-harness-storage-')
	let store: WorkflowStore | undefined
	try {
		store = project.ownStore(await getStorage(fixtureConfig.storage, project.work, project.work, true))
		await project.withEnvironment(async () => {
			await runChangeCreate(
				{ projectRoot: project.work, store: store!, git: createRepoGit(project.work), stdout: () => {} },
				JSON.stringify({
					outcome: 'create-change',
					change: { title: 'Selected Change', body: 'body' },
					slices: [],
				}),
			)
			const base = await loadCommandBase('harness config integration')
			const storage = buildStorage(base)
			expect(await storage.findChange('1')).toMatchObject({
				id: '1',
				title: 'Selected Change',
				changeBranch: 'change-1-selected-change',
			})
		})
		await validateProviderBoundary(project)
	} finally {
		if (store) await project.closeStore(store)
		await project.stopOwned()
	}
})

describe('configured Status missing Change', () => {
	let project: TestProject
	let cli: PreparedCli
	beforeEach(async () => {
		const started = performance.now()
		project = await makeProject('trowel-harness-status-')
		expect(performance.now() - started, 'Status project prerequisite exceeded original 5000ms').toBeLessThanOrEqual(5_000)
	})
	let store: WorkflowStore | undefined
	beforeEach(async () => {
		await runWithinOperationGuard(project, 'Status Change prerequisite', async () => {
			store = project.ownStore(await getStorage(fixtureConfig.storage, project.work, project.work, true))
			await project.withEnvironment(async () => {
				await runChangeCreate(
					{ projectRoot: project.work, store: store!, git: createRepoGit(project.work), stdout: () => {} },
					JSON.stringify({
						outcome: 'create-change',
						change: { title: 'Selected Change', body: 'body' },
						slices: [],
					}),
				)
			})
			await project.closeStore(store)
			store = undefined
		})
	})
	beforeEach(async () => {
		cli = await runWithinOperationGuard(project, 'actual Status CLI imports', () =>
			prepareActualCli(project, ['change', 'status', '999'], new URL('./status/index.ts', import.meta.url)),
		)
	})
	test('Status opens configured real Storage for owning project and reports a missing Change', async () => {
		try {
			const result = await project.withEnvironment(() =>
				runWithinOperationGuard(project, 'actual Status CLI', () => {
					cli.release()
					return cli.result
				}),
			)
			expect(result.code).toBe(1)
			expect(result.stderr).toContain("trowel status: Change '999' not found")
			expect(result.stdout).toBe('')
			await validateProviderBoundary(project)
		} finally {
			if (store) await project.closeStore(store)
			await project.stopOwned()
		}
	})
})
