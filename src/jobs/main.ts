import { spawn } from 'node:child_process'
import { readFile, realpath, stat } from 'node:fs/promises'
import { userInfo } from 'node:os'
import { fileURLToPath } from 'node:url'

import { Command } from 'commander'
import { PipeError, v } from 'valleyed'

import { parseJobsBootstrap } from './bootstrap.ts'
import { JobsError, jobsError } from './errors.ts'
import { admitDisposableJobsFixture, assertStateFileInsideFixture } from './fixture-identity.ts'
import { jobsRequestIdPipe, validateCreateDispatchBinding } from './models.ts'
import { runCreateOperationWorker, type CreateReloadExecutor, type CreateReloadExecutors, type CreateReloadResult } from './operations.ts'
import { openJobsRepository } from './repository.ts'
import { jobSystemdUnitName, operationSystemdUnitName, type SystemdManagerExecutor, type SystemdShowExecutor } from './systemd.ts'

const maximumStdout = 256 * 1024
const maximumStderr = 64 * 1024
const shutdownGraceMs = 250

type OperationInput = Readonly<{
	stateFile: string
	storeId: string
	requestId: string
	claimId: string
	attemptId: string
	workerClaimId: string
}>

type ParsedOperationOptions = {
	stateFile?: string
	storeId?: string
	requestId?: string
	claimId?: string
	attemptId?: string
	workerClaimId?: string
}

const operationFieldsPipe = v.merge(
	v.record(v.in(['stateFile', 'storeId', 'requestId', 'claimId', 'attemptId', 'workerClaimId'] as const), v.any()),
	v.object({
		stateFile: v.string(),
		storeId: jobsRequestIdPipe,
		requestId: jobsRequestIdPipe,
		claimId: jobsRequestIdPipe,
		attemptId: jobsRequestIdPipe,
		workerClaimId: jobsRequestIdPipe,
	}),
)
const compiledOperationFieldsPipe = v.compile(operationFieldsPipe, { allErrors: true })

export type JobsOperationExecutors = CreateReloadExecutors & Readonly<{ managers: SystemdManagerExecutor }>

type PhysicalSystemdExecution = (
	argv: readonly string[],
	cwd: string,
	env: typeof process.env,
) => Promise<{
	exitCode: number
	stdout: string
	stderr: string
}>

const optionDescriptions = {
	stateFile: 'Bound machine jobs state file',
	storeId: 'Bound machine jobs store UUID',
	requestId: 'Prepared Create request UUID',
	claimId: 'Prepared Create claim UUID',
	attemptId: 'Prepared Create attempt UUID',
	workerClaimId: 'Prepared Create worker claim UUID',
} as const
const operationOptions = [
	['state-file', 'stateFile'],
	['store-id', 'storeId'],
	['request-id', 'requestId'],
	['claim-id', 'claimId'],
	['attempt-id', 'attemptId'],
	['worker-claim-id', 'workerClaimId'],
] as const

function once(name: string): (value: string, previous: string | undefined) => string {
	let seen = false
	return (value) => {
		if (seen) throw jobsError('operation-conflict', `Duplicate --${name} option.`)
		seen = true
		return value
	}
}

export function parseJobsOperation(argv: readonly string[]): OperationInput {
	let parsed: ParsedOperationOptions | undefined
	const root = new Command('trowel-jobs-internal')
		.exitOverride()
		.allowUnknownOption(false)
		.allowExcessArguments(false)
		.configureOutput({ writeOut: () => undefined, writeErr: () => undefined })
	const operation = root.command('operation').allowUnknownOption(false).allowExcessArguments(false)
	const run = operation.command('run').allowUnknownOption(false).allowExcessArguments(false)
	for (const [option, key] of operationOptions) {
		const placeholder = key === 'stateFile' ? 'path' : 'uuid'
		run.requiredOption(`--${option} <${placeholder}>`, optionDescriptions[key], once(option))
	}
	run.action((_options, command: Command) => {
		parsed = command.opts<ParsedOperationOptions>()
	})
	try {
		root.parse(['node', 'main.ts', ...argv], { from: 'node' })
	} catch (error) {
		if (error instanceof JobsError) throw error
		throw jobsError('operation-conflict', 'Invalid fixed jobs operation command.', error)
	}
	if (!parsed) throw jobsError('operation-conflict', 'Only the fixed operation run command is supported.')
	const options = compiledOperationFieldsPipe({
		stateFile: parsed.stateFile,
		storeId: parsed.storeId,
		requestId: parsed.requestId,
		claimId: parsed.claimId,
		attemptId: parsed.attemptId,
		workerClaimId: parsed.workerClaimId,
	})
	if (options instanceof PipeError) throw jobsError('operation-conflict', 'Invalid fixed operation arguments.')
	const stateFile = parseJobsBootstrap({ stateFile: options.stateFile }).stateFile
	return Object.freeze({ ...options, stateFile })
}

async function loadPreparedBinding(input: OperationInput): Promise<import('./models.ts').CreateDispatchBinding> {
	const repository = await openJobsRepository({ stateFile: input.stateFile })
	try {
		if (repository.identity.storeId !== input.storeId)
			throw jobsError('store-foreign', 'Operation store ID differs from the persisted jobs store.')
		const durable = await repository.readExistingCreateEffectClaim(input.requestId, input.claimId)
		const binding = durable.claim.workerDispatch?.binding
		if (!binding) throw jobsError('operation-conflict', 'Operation has no durable prepared Create worker binding.')
		const admitted = validateCreateDispatchBinding(binding)
		if (
			admitted.stateFile !== input.stateFile ||
			admitted.storeId !== input.storeId ||
			admitted.requestId !== input.requestId ||
			admitted.claimId !== input.claimId ||
			admitted.attemptId !== input.attemptId ||
			admitted.workerClaimId !== input.workerClaimId
		)
			throw jobsError('operation-conflict', 'Fixed operation arguments differ from the persisted prepared Create binding.')
		return admitted
	} finally {
		await repository.close()
	}
}

export async function runJobsOperation(argv: readonly string[], executors: JobsOperationExecutors): Promise<CreateReloadResult> {
	const input = parseJobsOperation(argv)
	const { reload, show, managers } = executors ?? {}
	if (typeof reload !== 'function' || typeof show !== 'function' || typeof managers !== 'function')
		throw jobsError('operation-conflict', 'Internal Create operation requires explicit typed OS-boundary executors.')
	const binding = await loadPreparedBinding(input)
	return await runCreateOperationWorker(binding, { reload, show, managers })
}

function isExecutableImport(): boolean {
	const invoked = process.argv[1]
	if (!invoked) return false
	try {
		return fileURLToPath(import.meta.url) === invoked
	} catch {
		return false
	}
}

function activeLoaderPath(): string | undefined {
	for (let index = 0; index < process.execArgv.length; index += 1) {
		const argument = process.execArgv[index]
		if (argument === '--import') return process.execArgv[index + 1]
		if (argument?.startsWith('--import=')) return argument.slice('--import='.length)
	}
	return undefined
}

async function assertPinnedRuntime(
	binding: import('./models.ts').CreateDispatchBinding,
	fixture: Awaited<ReturnType<typeof admitDisposableJobsFixture>>,
): Promise<void> {
	const mainPath = `${fixture.sourcePath}/src/jobs/main.ts`
	const invokedPath = process.argv[1]
	const loaderPath = activeLoaderPath()
	if (
		!invokedPath ||
		!loaderPath ||
		binding.runtime.internalMain !== mainPath ||
		binding.runtime.nodeExecutable !== process.execPath ||
		invokedPath !== mainPath ||
		loaderPath !== binding.runtime.tsxLoader ||
		(await realpath(invokedPath)) !== invokedPath ||
		(await realpath(loaderPath)) !== loaderPath ||
		(await realpath(process.execPath)) !== process.execPath ||
		!(await stat(loaderPath)).isFile()
	)
		throw jobsError('operation-conflict', 'Internal worker runtime differs from its parent-bound source and executable tuple.')
}

const compiledUnitIdPipe = v.compile(jobsRequestIdPipe, { allErrors: true })
const fixedUnitNamePipe = v.string().pipe(
	v.custom((value) => {
		const prefix = value.startsWith('trowel-job-operation-') ? 'trowel-job-operation-' : 'trowel-job-'
		if (!value.startsWith(prefix) || !value.endsWith('.service')) return false
		const id = compiledUnitIdPipe(value.slice(prefix.length, -'.service'.length))
		if (id instanceof PipeError) return false
		return value === (prefix === 'trowel-job-operation-' ? operationSystemdUnitName(id) : jobSystemdUnitName(id))
	}, 'must be an exact jobs unit mapped from a canonical UUIDv4'),
)
const fixedSystemctlPipe = v.or([
	v
		.array(v.string())
		.pipe(v.custom((argv) => argv.length === 5))
		.pipe(
			v.tuple([
				v.is('systemctl'),
				v.in(['--system', '--user'] as const),
				v.is('show'),
				v.is('--property=SystemState'),
				v.is('--value'),
			]),
		),
	v
		.array(v.string())
		.pipe(v.custom((argv) => argv.length === 5))
		.pipe(v.tuple([v.is('systemctl'), v.is('--user'), v.is('show'), v.is('--all'), fixedUnitNamePipe])),
	v
		.array(v.string())
		.pipe(v.custom((argv) => argv.length === 3))
		.pipe(v.tuple([v.is('systemctl'), v.is('--user'), v.is('daemon-reload')])),
])
const compiledFixedSystemctlPipe = v.compile(fixedSystemctlPipe, { allErrors: true })

function fixedSystemctlArguments(argv: readonly string[]): readonly string[] {
	const admitted = compiledFixedSystemctlPipe(argv)
	if (admitted instanceof PipeError)
		throw jobsError('operation-conflict', 'Requested OS command is outside the fixed systemctl allowlist.')
	return admitted.slice(1)
}

type SystemctlSpawn = typeof spawn

async function runSystemctl(
	argv: readonly string[],
	cwd: string,
	env: typeof process.env,
	launch: SystemctlSpawn = spawn,
): Promise<{
	exitCode: number
	stdout: string
	stderr: string
}> {
	const arguments_ = fixedSystemctlArguments(argv)
	return await new Promise((resolve, reject) => {
		let child: import('node:child_process').ChildProcessByStdio<null, import('node:stream').Readable, import('node:stream').Readable>
		try {
			child = launch('/usr/bin/systemctl', arguments_, { cwd, env, stdio: ['ignore', 'pipe', 'pipe'], shell: false })
		} catch (error) {
			reject(jobsError('operation-conflict', 'Fixed systemctl process could not start or continue.', error))
			return
		}
		let stdout: Buffer = Buffer.alloc(0)
		let stderr: Buffer = Buffer.alloc(0)
		let timedOut = false
		let outputOverflow = false
		let processError: Error | undefined
		let exited = false
		let terminating = false
		let killTimer: ReturnType<typeof setTimeout> | undefined
		const terminate = () => {
			if (terminating || exited || child.pid === undefined || child.exitCode !== null || child.signalCode !== null) return
			terminating = true
			child.kill('SIGTERM')
			killTimer ??= setTimeout(() => {
				if (!exited && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL')
			}, shutdownGraceMs)
		}
		const append = (current: Buffer, chunk: Buffer, maximum: number): Buffer => {
			if (outputOverflow) return current
			if (chunk.byteLength > maximum - current.byteLength) {
				outputOverflow = true
				terminate()
				return current
			}
			return Buffer.concat([current, chunk])
		}
		const timeout = setTimeout(() => {
			timedOut = true
			terminate()
		}, 10_000)
		child.stdout.on('data', (chunk: Buffer) => {
			stdout = append(stdout, chunk, maximumStdout)
		})
		child.stderr.on('data', (chunk: Buffer) => {
			stderr = append(stderr, chunk, maximumStderr)
		})
		child.once('error', (error) => {
			processError = error
			terminate()
		})
		child.once('exit', () => {
			exited = true
			clearTimeout(timeout)
			if (killTimer) clearTimeout(killTimer)
		})
		child.once('close', (code, signal) => {
			exited = true
			clearTimeout(timeout)
			if (killTimer) clearTimeout(killTimer)
			if (processError) reject(jobsError('operation-conflict', 'Fixed systemctl process could not start or continue.', processError))
			else if (timedOut) reject(jobsError('operation-conflict', 'Fixed systemctl command exceeded its bounded execution time.'))
			else if (outputOverflow) reject(jobsError('operation-conflict', 'Fixed systemctl command exceeded its bounded output size.'))
			else if (code === null || signal !== null)
				reject(jobsError('operation-conflict', 'Fixed systemctl command ended without a normal exit.'))
			else resolve({ exitCode: code, stdout: stdout.toString('utf8'), stderr: stderr.toString('utf8') })
		})
	})
}

function directExecutors(
	fixture: Awaited<ReturnType<typeof admitDisposableJobsFixture>>,
	execute: PhysicalSystemdExecution,
): JobsOperationExecutors {
	const environment: typeof process.env = {
		DBUS_SESSION_BUS_ADDRESS: `unix:path=${fixture.userBusPath}`,
		LC_ALL: 'C',
		PATH: '/usr/bin:/bin',
		XDG_RUNTIME_DIR: `/run/user/${fixture.fixtureUid}`,
		SYSTEMD_COLORS: '0',
		SYSTEMD_PAGER: '',
		SYSTEMD_PAGERSECURE: '1',
	}
	const run = async (argv: readonly string[]) => await execute(argv, fixture.storePath, environment)
	const managers: SystemdManagerExecutor = async (argv) => {
		const result = await run(argv)
		return { exitCode: result.exitCode, stdout: result.stdout }
	}
	const show: SystemdShowExecutor = async (argv) => {
		const result = await run(argv)
		return { exitCode: result.exitCode, stdout: result.stdout }
	}
	const reload: CreateReloadExecutor = async (argv) => {
		const result = await run(argv)
		return { exitCode: result.exitCode }
	}
	return { managers, show, reload }
}

export async function executeDirectJobsOperation(
	argv: readonly string[],
	observations: Readonly<{ machineId: string; bootId: string; uid: number }>,
	execute: PhysicalSystemdExecution,
): Promise<CreateReloadResult> {
	process.umask(0o077)
	const input = parseJobsOperation(argv)
	const { machineId, bootId, uid } = observations
	const fixture = await admitDisposableJobsFixture({ machineId, bootId, uid })
	assertStateFileInsideFixture(fixture, input.stateFile)
	const binding = await loadPreparedBinding(input)
	await assertPinnedRuntime(binding, fixture)
	return await runCreateOperationWorker(binding, directExecutors(fixture, execute))
}

async function directMain(argv: readonly string[]): Promise<void> {
	const result = await executeDirectJobsOperation(
		argv,
		{
			machineId: (await readFile('/etc/machine-id', 'utf8')).trim(),
			bootId: (await readFile('/proc/sys/kernel/random/boot_id', 'utf8')).trim(),
			uid: userInfo().uid,
		},
		async (systemdArgv, cwd, env) => await runSystemctl(systemdArgv, cwd, env),
	)
	process.stdout.write(`${result.status}\n`)
}

if (isExecutableImport()) {
	void directMain(process.argv.slice(2)).catch((error: unknown) => {
		const code = error instanceof JobsError ? error.code : 'operation-conflict'
		process.stderr.write(`trowel-jobs-internal refused: ${code}\n`)
		process.exitCode = 1
	})
}

if (import.meta.vitest) {
	const { describe, expect, onTestFinished, test } = import.meta.vitest

	describe('internal operation physical process boundary', () => {
		test('refuses commands outside fixed Valleyed tuples before launch', async () => {
			const id = 'c1000000-0000-4000-8000-000000000001'
			for (const unit of [jobSystemdUnitName(id), operationSystemdUnitName(id)])
				expect(fixedSystemctlArguments(['systemctl', '--user', 'show', '--all', unit])).toEqual(['--user', 'show', '--all', unit])
			let calls = 0
			const launch = (() => {
				calls += 1
				throw new Error('unexpected launch')
			}) as SystemctlSpawn
			for (const argv of [
				['systemctl', '--system', 'daemon-reload'],
				['systemctl', '--user', 'start', jobSystemdUnitName(id)],
				['systemctl', '--user', 'show', '--all', jobSystemdUnitName(id), '--extra'],
				['systemctl', '--user', 'show', '--all', `trowel-job-${id.toUpperCase()}.service`],
				['systemctl', '--user', 'show', '--all', 'other.service'],
				['systemd-run', '--user'],
			])
				await expect(runSystemctl(argv, process.cwd(), {}, launch)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(calls).toBe(0)
		})

		function withOwnedProcess(
			body: (
				launch: SystemctlSpawn,
				observed: {
					child?: import('node:child_process').ChildProcessWithoutNullStreams
					closed: boolean
					signals: NonNullable<import('node:child_process').ChildProcess['signalCode']>[]
					commands: string[][]
				},
			) => Promise<void>,
			script: string,
		): Promise<void> {
			const observed: {
				child?: import('node:child_process').ChildProcessWithoutNullStreams
				closed: boolean
				signals: NonNullable<import('node:child_process').ChildProcess['signalCode']>[]
				commands: string[][]
			} = { closed: false, signals: [], commands: [] }
			let close: Promise<void> | undefined
			onTestFinished(async () => {
				const child = observed.child
				if (child && !observed.closed && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL')
				await close
				await pending?.catch(() => undefined)
			})
			const launch = ((command: string, args: readonly string[]) => {
				observed.commands.push([command, ...args])
				const child = spawn(process.execPath, ['--input-type=module', '-e', script], { stdio: 'pipe', shell: false })
				observed.child = child
				const kill = child.kill.bind(child)
				child.kill = (signal = 'SIGTERM') => {
					observed.signals.push(signal as NonNullable<import('node:child_process').ChildProcess['signalCode']>)
					return kill(signal)
				}
				close = new Promise<void>((resolve) =>
					child.once('close', () => {
						observed.closed = true
						resolve()
					}),
				)
				return child
			}) as unknown as SystemctlSpawn
			const pending = body(launch, observed)
			void pending.catch(() => undefined)
			return pending
		}

		test('returns bounded normal output only after actual owned Node child and streams close without signals', async () => {
			await withOwnedProcess(async (launch, observed) => {
				const result = await runSystemctl(['systemctl', '--user', 'daemon-reload'], process.cwd(), {}, launch)
				expect(result).toEqual({ exitCode: 7, stdout: 'out', stderr: 'err' })
				expect(observed.closed).toBe(true)
				expect(observed.child?.stdout.destroyed).toBe(true)
				expect(observed.child?.stderr.destroyed).toBe(true)
				expect(observed.signals).toEqual([])
				expect(observed.commands).toEqual([['/usr/bin/systemctl', '--user', 'daemon-reload']])
			}, `process.stdout.write('out'); process.stderr.write('err'); process.exitCode = 7`)
		})

		test.each(['stdout', 'stderr'] as const)(
			'overflowing %s terminates once, kills a TERM-resistant owned child, and rejects only after actual close',
			async (stream) => {
				await withOwnedProcess(
					async (launch, observed) => {
						await expect(
							runSystemctl(['systemctl', '--user', 'show', '--property=SystemState', '--value'], process.cwd(), {}, launch),
						).rejects.toMatchObject({
							code: 'operation-conflict',
							message: 'Fixed systemctl command exceeded its bounded output size.',
						})
						expect(observed.closed).toBe(true)
						expect(observed.child?.signalCode).toBe('SIGKILL')
						expect(observed.child?.stdout.destroyed).toBe(true)
						expect(observed.child?.stderr.destroyed).toBe(true)
						expect(observed.signals).toEqual(['SIGTERM', 'SIGKILL'])
					},
					`process.on('SIGTERM', () => {}); process.${stream}.write(Buffer.alloc(${stream === 'stdout' ? maximumStdout + 1 : maximumStderr + 1}, 'x')); setInterval(() => {}, 1000)`,
				)
			},
		)

		test('actual spawn error is redacted and settles on close without signaling an absent child', async () => {
			let closed = false
			let close: Promise<void> | undefined
			onTestFinished(async () => {
				await close
				await pending?.catch(() => undefined)
			})
			const launch = (() => {
				const child = spawn('/trowel-nonexistent-executable', ['-e', ''], {
					stdio: ['ignore', 'pipe', 'pipe'],
					shell: false,
				})
				close = new Promise<void>((resolve) =>
					child.once('close', () => {
						closed = true
						resolve()
					}),
				)
				return child
			}) as unknown as SystemctlSpawn
			const pending = runSystemctl(['systemctl', '--user', 'daemon-reload'], process.cwd(), {}, launch)
			void pending.catch(() => undefined)
			await expect(pending).rejects.toMatchObject({
				code: 'operation-conflict',
				message: 'Fixed systemctl process could not start or continue.',
			})
			expect(closed).toBe(true)
		})
	})
}
