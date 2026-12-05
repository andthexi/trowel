import { spawn, type ChildProcess } from 'node:child_process'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'

import { beforeEach, describe, expect, onTestFinished, test } from 'vitest'

import { readCreateEffectClaim, type CreateDispatchBinding, type CreateEffectClaim, type OperationPayload } from './models.ts'
import { dispatchPreparedCreate, runCreateOperationWorker } from './operations.ts'
import { openJobsRepository, type JobsRepository } from './repository.ts'
import {
	createOperationArgv,
	jobSystemdUnitName,
	operationSystemdUnitName,
	type SystemdShowExecutor,
	type SystemdManagerExecutor,
} from './systemd.ts'
import { publishJournaledCreateArtifacts } from './units.ts'

const requestId = 'b0000000-0000-4000-8000-000000000001'
const claimId = 'b0000000-0000-4000-8000-000000000002'
const attemptId = 'b0000000-0000-4000-8000-000000000003'
const workerClaimId = 'b0000000-0000-4000-8000-000000000004'
const runtime = { nodeExecutable: process.execPath, tsxLoader: '/fixture/tsx.mjs', internalMain: '/fixture/main.ts' }
let root: string
let repository: JobsRepository
let binding: CreateDispatchBinding
let expectedClaim: CreateEffectClaim
let payload: Extract<OperationPayload, { kind: 'create' }>
let pending: Promise<unknown>[]
let releases: (() => void)[]
let repositories: JobsRepository[]
let children: OwnedFixtureChild[]
let cleaningUp: boolean
const retain = <T>(promise: Promise<T>): Promise<T> => {
	pending.push(promise)
	void promise.catch(() => undefined)
	return promise
}
function protocolTest(name: string, body: () => Promise<void>): void {
	test(name, () => retain(Promise.resolve().then(body)))
}
const managers: SystemdManagerExecutor = async () => ({ exitCode: 0, stdout: 'running\n' })
const show: SystemdShowExecutor = async (argv) => {
	const operation = argv.at(-1) === operationSystemdUnitName(requestId)
	return {
		exitCode: 0,
		stdout: `Id=${operation ? operationSystemdUnitName(requestId) : jobSystemdUnitName(binding.jobId)}\nLoadState=${operation ? 'not-found' : 'loaded'}\nActiveState=inactive\nSubState=dead\nFragmentPath=${operation ? '' : join(binding.privateUnitRoot, jobSystemdUnitName(binding.jobId))}\nInvocationID=\nControlGroup=\n`,
	}
}
const supplied = () => ({ binding, expectedClaim, payload })
const expectedOperationArgv = (value: CreateDispatchBinding) => [
	'systemd-run',
	'--user',
	'--no-block',
	'--collect',
	'--expand-environment=no',
	`--unit=trowel-job-operation-${value.requestId}.service`,
	'--property=Type=exec',
	'--property=Restart=no',
	'--property=KillMode=control-group',
	'--property=TimeoutStopSec=3s',
	'--property=RuntimeMaxSec=30s',
	'--property=UMask=0077',
	'--property=StandardInput=null',
	'--property=StandardOutput=journal',
	'--property=StandardError=journal',
	'--',
	value.runtime.nodeExecutable,
	'--import',
	value.runtime.tsxLoader,
	value.runtime.internalMain,
	'operation',
	'run',
	'--state-file',
	value.stateFile,
	'--store-id',
	value.storeId,
	'--request-id',
	value.requestId,
	'--claim-id',
	value.claimId,
	'--attempt-id',
	value.attemptId,
	'--worker-claim-id',
	value.workerClaimId,
]

type FixtureMessage = { event: string; argv?: readonly string[]; result?: unknown; version?: string; error?: string }
type OwnedFixtureChild = {
	process: ChildProcess
	closed: Promise<{ code: number | null; signal: string | null; stderr: string }>
	waitFor: (event: string) => Promise<FixtureMessage>
	send: (event: string) => void
	stopAndDrain: () => Promise<void>
	isLive: () => boolean
}
function startFixtureChild(script: string, mode: 'client' | 'worker'): OwnedFixtureChild {
	const processHandle = spawn(
		process.execPath,
		['--import', fileURLToPath(import.meta.resolve('tsx/esm')), script, mode, JSON.stringify(supplied())],
		{
			cwd: process.cwd(),
			env: { PATH: process.env.PATH ?? '', TMPDIR: process.env.TMPDIR ?? '' },
			stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
		},
	)
	let closed = false
	let stderr = ''
	let failure: Error | undefined
	const messages = new Map<string, FixtureMessage>()
	const waiters = new Map<string, { resolve: (message: FixtureMessage) => void; reject: (error: Error) => void }[]>()
	const rejectWaiters = (error: Error) => {
		for (const group of waiters.values()) for (const waiter of group) waiter.reject(error)
		waiters.clear()
	}
	processHandle.stdout!.resume()
	processHandle.stderr!.setEncoding('utf8').on('data', (chunk: string) => {
		stderr += chunk
	})
	processHandle.on('error', (error) => {
		failure = error
		rejectWaiters(error)
	})
	processHandle.on('message', (message: FixtureMessage) => {
		if (message.event === 'error') {
			failure = new Error(message.error)
			rejectWaiters(failure)
			return
		}
		messages.set(message.event, message)
		for (const waiter of waiters.get(message.event) ?? []) waiter.resolve(message)
		waiters.delete(message.event)
	})
	const drained = retain(
		new Promise<{ code: number | null; signal: string | null; stderr: string }>((resolve) => {
			processHandle.once('close', (code, signal) => {
				closed = true
				rejectWaiters(failure ?? new Error(`Fixture ${mode} closed before requested event: ${code}/${signal}; ${stderr}`))
				resolve({ code, signal, stderr })
			})
		}),
	)
	const isLive = () => !closed && processHandle.pid !== undefined && processHandle.exitCode === null && processHandle.signalCode === null
	const send = (event: string) => {
		if (processHandle.connected) processHandle.send({ event }, () => undefined)
	}
	let cleanup: Promise<void> | undefined
	const child: OwnedFixtureChild = {
		process: processHandle,
		closed: drained,
		isLive,
		send,
		waitFor: (event) => {
			const message = messages.get(event)
			if (message) return Promise.resolve(message)
			if (failure || closed) return Promise.reject(failure ?? new Error(`Fixture ${mode} already closed`))
			return retain(
				new Promise<FixtureMessage>((resolve, reject) => {
					const group = waiters.get(event) ?? []
					group.push({ resolve, reject })
					waiters.set(event, group)
				}),
			)
		},
		stopAndDrain: () => {
			cleanup ??= (async () => {
				send('release')
				const term = setTimeout(() => {
					if (isLive()) processHandle.kill('SIGTERM')
				}, 250)
				const kill = setTimeout(() => {
					if (isLive()) processHandle.kill('SIGKILL')
				}, 500)
				try {
					await drained
				} finally {
					clearTimeout(term)
					clearTimeout(kill)
				}
			})()
			return cleanup
		},
	}
	children.push(child)
	if (cleaningUp) void child.stopAndDrain().catch(() => undefined)
	return child
}

beforeEach(async () => {
	pending = []
	releases = []
	repositories = []
	children = []
	cleaningUp = false
	root = ''
	onTestFinished(async () => {
		cleaningUp = true
		for (const release of releases) release()
		await Promise.all(children.map((child) => child.stopAndDrain()))
		await Promise.allSettled(pending)
		await Promise.all(children.map((child) => child.stopAndDrain()))
		for (const repo of repositories) await repo.close()
		if (root) await rm(root, { recursive: true, force: true })
	})
	await retain(
		(async () => {
			root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-worker-'))
			const stateFile = join(root, 'state.json')
			const privateSpecRoot = join(root, 'specs')
			const privateUnitRoot = join(root, 'units')
			await mkdir(privateSpecRoot, { mode: 0o700 })
			await mkdir(privateUnitRoot, { mode: 0o700 })
			repository = await openJobsRepository({ stateFile, initialize: true })
			repositories.push(repository)
			const created = await repository.create(
				'default',
				{ name: 'worker-job', command: 'true', cwd: root, env: {}, secretFiles: [] },
				requestId,
			)
			await publishJournaledCreateArtifacts(repository, { requestId, claimId, privateSpecRoot, privateUnitRoot, runtime })
			expectedClaim = (await repository.readExistingCreateEffectClaim(requestId, claimId)).claim
			payload = created.operation.payload as typeof payload
			binding = {
				stateFile,
				storeId: repository.identity.storeId,
				jobId: created.job.id,
				requestId,
				claimId,
				payloadDigest: expectedClaim.payloadDigest,
				privateSpecRoot,
				privateUnitRoot,
				runtime: { ...runtime },
				attemptId,
				workerClaimId,
			}
		})(),
	)
}, 10_000)

describe('one-use prepared Create dispatch and worker', () => {
	protocolTest('claimed worker remains held after known reload success without automatic ownership-readback recovery', async () => {
		await dispatchPreparedCreate(repository, supplied(), { managers, show, launch: async () => ({ exitCode: 0 }) })
		let reloads = 0
		const worker = await runCreateOperationWorker(binding, {
			managers,
			show: async () => {
				throw new Error('unavailable ownership readback')
			},
			reload: async () => {
				reloads += 1
				return { exitCode: 0 }
			},
		})
		expect(worker).toMatchObject({
			status: 'held',
			claim: {
				phase: 'reloading',
				workerDispatch: { launch: 'enqueued', worker: 'held' },
				reload: { status: 'succeeded', response: { exitCode: 0 } },
			},
		})
		expect(reloads).toBe(1)
	})

	describe('fresh held worker for duplicate replay', () => {
		let first: Awaited<ReturnType<typeof runCreateOperationWorker>>
		let bytes: string
		let reloads: number
		beforeEach(
			() =>
				retain(
					(async () => {
						await dispatchPreparedCreate(repository, supplied(), { managers, show, launch: async () => ({ exitCode: 0 }) })
						reloads = 0
						first = await runCreateOperationWorker(binding, {
							managers,
							show: async () => {
								throw new Error('unavailable ownership readback')
							},
							reload: async () => {
								reloads += 1
								return { exitCode: 0 }
							},
						})
						bytes = await readFile(binding.stateFile, 'utf8')
					})(),
				),
			10_000,
		)

		protocolTest('duplicate held worker replay is byte-identical and has no external effects', async () => {
			expect(first).toMatchObject({
				status: 'held',
				claim: {
					phase: 'reloading',
					workerDispatch: { launch: 'enqueued', worker: 'held' },
					reload: { status: 'succeeded', response: { exitCode: 0 } },
				},
			})
			let reads = 0
			const replay = await runCreateOperationWorker(binding, {
				managers: async () => {
					reads += 1
					return { exitCode: 0, stdout: 'running\n' }
				},
				show: async (argv) => {
					reads += 1
					return show(argv)
				},
				reload: async () => {
					reads += 1
					return { exitCode: 0 }
				},
			})
			expect(replay).toMatchObject({ status: 'held', claim: first.claim })
			expect(reads).toBe(0)
			expect(reloads).toBe(1)
			expect(await readFile(binding.stateFile, 'utf8')).toBe(bytes)
		})
	})

	protocolTest('fixed argv preserves schema-owned IDs and literal special paths without shell or environment expansion', async () => {
		const special = {
			...binding,
			stateFile: join(root, 'state $VALUE %i "quote" \x5c\x5cpath.json'),
			runtime: {
				...runtime,
				nodeExecutable: '/node literal $VALUE %i/bin/node',
				tsxLoader: '/loader $VALUE %i "quote".mjs',
				internalMain: '/main $VALUE %i "quote".ts',
			},
		}
		expect(createOperationArgv(special)).toEqual(expectedOperationArgv(special))
		for (const field of ['storeId', 'jobId', 'requestId', 'claimId', 'attemptId', 'workerClaimId'] as const) {
			for (const value of [binding[field].toUpperCase(), `${binding[field]}/alias`])
				expect(() => createOperationArgv({ ...special, [field]: value })).toThrowError(
					expect.objectContaining({ name: 'JobsError', code: 'operation-conflict' }),
				)
		}
	})

	describe('captured offline client and worker processes', () => {
		let client: OwnedFixtureChild
		let worker: OwnedFixtureChild
		beforeEach(
			() =>
				retain(
					(async () => {
						const script = join(root, 'owned-worker-fixture.mts')
						await writeFile(
							script,
							`
import { dispatchPreparedCreate, runCreateOperationWorker, type CreateDispatchExecutors, type CreateReloadExecutors } from ${JSON.stringify(new URL('./operations.ts', import.meta.url).href)}
import { openJobsRepository } from ${JSON.stringify(new URL('./repository.ts', import.meta.url).href)}
import { jobSystemdUnitName, operationSystemdUnitName, type SystemdManagerExecutor, type SystemdShowExecutor } from ${JSON.stringify(new URL('./systemd.ts', import.meta.url).href)}
const [mode, encoded] = process.argv.slice(2)
const supplied = JSON.parse(encoded!)
const binding = supplied.binding
const send = (message: unknown) => new Promise<void>((resolve, reject) => process.send!(message, (error: Error | null) => error ? reject(error) : resolve()))
let release!: () => void
const gate = new Promise<void>((resolve) => { release = resolve })
process.on('message', (message: { event: string }) => { if (message.event === 'release') release() })
const managers: SystemdManagerExecutor = async () => ({ exitCode: 0, stdout: 'running\\n' })
const show: SystemdShowExecutor = async (argv) => {
 const operation = argv.at(-1) === operationSystemdUnitName(binding.requestId)
 return { exitCode: 0, stdout: ['Id=' + (operation ? operationSystemdUnitName(binding.requestId) : jobSystemdUnitName(binding.jobId)), 'LoadState=' + (operation ? 'not-found' : 'loaded'), 'ActiveState=inactive', 'SubState=dead', 'FragmentPath=' + (operation ? '' : binding.privateUnitRoot + '/' + jobSystemdUnitName(binding.jobId)), 'InvocationID=', 'ControlGroup=', ''].join('\\n') }
}
try {
 await send({ event: 'ready', version: process.version })
 if (mode === 'client') {
  const repository = await openJobsRepository({ stateFile: binding.stateFile })
  const executors: CreateDispatchExecutors = { managers, show, launch: async (argv) => { await send({ event: 'launch', argv }); await gate; throw new Error('fixture response unavailable') } }
  try { await dispatchPreparedCreate(repository, supplied, executors) } finally { await repository.close() }
 } else {
  const executors: CreateReloadExecutors & { managers: SystemdManagerExecutor } = { managers, show, reload: async (argv) => { await send({ event: 'reload-entered', argv }); await gate; return { exitCode: 0 } } }
  const result = await runCreateOperationWorker(binding, executors)
  await send({ event: 'result', result })
 }
} catch (error) { await send({ event: 'error', error: String(error) }); process.exitCode = 1 }
finally { process.disconnect() }
`,
							{ mode: 0o600 },
						)
						client = startFixtureChild(script, 'client')
						expect((await client.waitFor('ready')).version).toBe('v24.11.0')
						const launch = await client.waitFor('launch')
						expect(launch.argv).toEqual(expectedOperationArgv(binding))
						worker = startFixtureChild(script, 'worker')
						expect((await worker.waitFor('ready')).version).toBe('v24.11.0')
						expect((await worker.waitFor('reload-entered')).argv).toEqual(['systemctl', '--user', 'daemon-reload'])
					})(),
				),
			10_000,
		)
		protocolTest('owned Node worker continues once after the captured dispatch client exits without its launch response', async () => {
			expect(client.isLive()).toBe(true)
			expect(worker.isLive()).toBe(true)
			client.process.kill('SIGTERM')
			expect(await client.closed).toEqual({ code: null, signal: 'SIGTERM', stderr: '' })
			expect(client.isLive()).toBe(false)
			expect(worker.isLive()).toBe(true)
			await repository.close()
			repository = await openJobsRepository({ stateFile: binding.stateFile })
			repositories.push(repository)
			expect(await repository.getOperation(requestId)).toMatchObject({
				state: 'pending',
				generation: null,
				outcome: {
					phase: 'reloading',
					workerDispatch: { binding, launch: 'reserved', worker: 'claimed' },
					reload: { status: 'reserved' },
				},
			})
			const heldBytes = await readFile(binding.stateFile, 'utf8')
			let duplicates = 0
			await dispatchPreparedCreate(repository, supplied(), {
				managers,
				show,
				launch: async () => {
					duplicates += 1
					return { exitCode: 0 }
				},
			})
			expect(await readFile(binding.stateFile, 'utf8')).toBe(heldBytes)
			worker.send('release')
			expect((await worker.waitFor('result')).result).toMatchObject({
				status: 'reloaded',
				claim: {
					phase: 'reloaded',
					workerDispatch: { binding, launch: 'reserved', worker: 'reloaded' },
					reload: { status: 'succeeded', response: { exitCode: 0 } },
				},
			})
			expect(await worker.closed).toEqual({ code: 0, signal: null, stderr: '' })
			expect(worker.isLive()).toBe(false)
			await repository.close()
			repository = await openJobsRepository({ stateFile: binding.stateFile })
			repositories.push(repository)
			expect(await repository.getOperation(requestId)).toMatchObject({
				state: 'pending',
				generation: null,
				outcome: { phase: 'reloaded', workerDispatch: { launch: 'reserved', worker: 'reloaded' } },
			})
			expect(await repository.show('default', binding.jobId)).toMatchObject({
				definitionVersion: 1,
				generation: 0,
				eligible: false,
				currentInvocationId: null,
				currentBootId: null,
			})
			const completedBytes = await readFile(binding.stateFile, 'utf8')
			await dispatchPreparedCreate(repository, supplied(), {
				managers,
				show,
				launch: async () => {
					duplicates += 1
					return { exitCode: 0 }
				},
			})
			await runCreateOperationWorker(binding, {
				managers,
				show,
				reload: async () => {
					duplicates += 1
					return { exitCode: 0 }
				},
			})
			expect(duplicates).toBe(0)
			expect(await readFile(binding.stateFile, 'utf8')).toBe(completedBytes)
		})
	})

	protocolTest('detaches dispatch executors before its first await', async () => {
		let launches = 0
		const executors = {
			managers,
			show,
			launch: async () => {
				launches += 1
				return { exitCode: 0 }
			},
		}
		const dispatched = retain(dispatchPreparedCreate(repository, supplied(), executors))
		executors.managers = async () => ({ exitCode: 0, stdout: 'stopping\n' })
		executors.show = async () => {
			throw new Error('late show replacement')
		}
		executors.launch = async () => {
			throw new Error('late launch replacement')
		}
		expect(await dispatched).toMatchObject({ status: 'held', claim: { workerDispatch: { launch: 'enqueued', worker: 'unclaimed' } } })
		expect(launches).toBe(1)
	})

	protocolTest('reserves the exact durable claim before fixed launch and records its ACK', async () => {
		let launches = 0
		const result = await dispatchPreparedCreate(repository, supplied(), {
			managers,
			show,
			launch: async (argv) => {
				launches += 1
				expect(argv).toEqual(expectedOperationArgv(binding))
				expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual({
					...expectedClaim,
					workerDispatch: { binding, launch: 'reserved', worker: 'unclaimed' },
				})
				return { exitCode: 0 }
			},
		})
		expect(result).toMatchObject({
			status: 'held',
			claim: { phase: 'published', workerDispatch: { binding, launch: 'enqueued', worker: 'unclaimed' } },
		})
		expect(launches).toBe(1)
	})

	describe('fresh dispatch awaiting its actual launch ACK', () => {
		let dispatched: ReturnType<typeof dispatchPreparedCreate>
		let acknowledge!: () => void
		beforeEach(
			() =>
				retain(
					(async () => {
						let entered!: () => void
						const ready = new Promise<void>((resolve) => {
							entered = resolve
						})
						const gate = new Promise<void>((resolve) => {
							acknowledge = resolve
						})
						releases.push(entered, acknowledge)
						dispatched = retain(
							dispatchPreparedCreate(repository, supplied(), {
								managers,
								show,
								launch: async () => {
									entered()
									await gate
									return { exitCode: 0 }
								},
							}),
						)
						void dispatched.then(entered, entered)
						await ready
					})(),
				),
			10_000,
		)
		protocolTest('worker opens its own Repo and reloads before ACK; ACK preserves worker and reload state', async () => {
			expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual({
				...expectedClaim,
				workerDispatch: { binding, launch: 'reserved', worker: 'unclaimed' },
			})
			let reloads = 0
			const worker = await runCreateOperationWorker(binding, {
				managers,
				show,
				reload: async (command) => {
					expect(command).toEqual(['systemctl', '--user', 'daemon-reload'])
					reloads += 1
					return { exitCode: 0 }
				},
			})
			expect(worker).toMatchObject({
				status: 'reloaded',
				claim: {
					phase: 'reloaded',
					workerDispatch: { binding, worker: 'reloaded', launch: 'reserved' },
					reload: { status: 'succeeded', response: { exitCode: 0 } },
				},
			})
			acknowledge()
			expect(await dispatched).toMatchObject({
				status: 'held',
				claim: {
					phase: 'reloaded',
					workerDispatch: { binding, launch: 'enqueued', worker: 'reloaded' },
					reload: worker.claim.reload,
				},
			})
			expect(reloads).toBe(1)
		})

		describe('fresh successful before-ACK Create fixture', () => {
			beforeEach(
				() =>
					retain(
						(async () => {
							await runCreateOperationWorker(binding, { managers, show, reload: async () => ({ exitCode: 0 }) })
							acknowledge()
							await dispatched
						})(),
					),
				10_000,
			)

			protocolTest(
				'reloaded Create stays pending and ineligible after reopen; duplicate worker is byte-identical read-only replay',
				async () => {
					await repository.close()
					repository = await openJobsRepository({ stateFile: binding.stateFile })
					repositories.push(repository)
					expect(await repository.getOperation(requestId)).toMatchObject({
						state: 'pending',
						generation: null,
						outcome: {
							phase: 'reloaded',
							workerDispatch: { binding, launch: 'enqueued', worker: 'reloaded' },
							reload: { status: 'succeeded', response: { exitCode: 0 } },
						},
					})
					expect(await repository.show('default', binding.jobId)).toMatchObject({
						definitionVersion: 1,
						generation: 0,
						eligible: false,
						currentInvocationId: null,
						currentBootId: null,
					})
					const bytes = await readFile(binding.stateFile, 'utf8')
					let effects = 0
					const replay = await runCreateOperationWorker(binding, {
						managers: async (argv) => {
							effects += 1
							return managers(argv)
						},
						show: async (argv) => {
							effects += 1
							return show(argv)
						},
						reload: async () => {
							effects += 1
							throw new Error('duplicate effect')
						},
					})
					expect(replay).toMatchObject({
						status: 'held',
						claim: { phase: 'reloaded', workerDispatch: { binding, launch: 'enqueued', worker: 'reloaded' } },
					})
					expect(effects).toBe(0)
					expect(await readFile(binding.stateFile, 'utf8')).toBe(bytes)
				},
			)
		})
	})

	protocolTest('lost launch response durably records unknown without ACK or worker consumption', async () => {
		let launches = 0
		const result = await dispatchPreparedCreate(repository, supplied(), {
			managers,
			show,
			launch: async () => {
				launches += 1
				throw new Error('lost response')
			},
		})
		expect(result).toMatchObject({ status: 'held' })
		expect(result.claim).toEqual({
			...expectedClaim,
			workerDispatch: { binding, launch: 'unknown', worker: 'unclaimed' },
		})
		expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual(result.claim)
		expect(launches).toBe(1)
	})

	describe('fresh actual dispatch with unknown launch response', () => {
		let launches: number
		beforeEach(
			() =>
				retain(
					(async () => {
						launches = 0
						await dispatchPreparedCreate(repository, supplied(), {
							managers,
							show,
							launch: async () => {
								launches += 1
								throw new Error('lost response')
							},
						})
					})(),
				),
			10_000,
		)
		protocolTest('unknown launch response survives ordinary reopen and byte-identical redispatch without a second launch', async () => {
			await repository.close()
			repository = await openJobsRepository({ stateFile: binding.stateFile })
			repositories.push(repository)
			const claim = { ...expectedClaim, workerDispatch: { binding, launch: 'unknown', worker: 'unclaimed' } }
			expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual(claim)
			const bytes = await readFile(binding.stateFile, 'utf8')
			let managerReads = 0
			const replay = await dispatchPreparedCreate(repository, supplied(), {
				managers: async (argv) => {
					managerReads += 1
					return managers(argv)
				},
				show,
				launch: async () => {
					launches += 1
					return { exitCode: 0 }
				},
			})
			expect(replay).toMatchObject({ status: 'held', claim })
			expect(await readFile(binding.stateFile, 'utf8')).toBe(bytes)
			expect(managerReads).toBe(0)
			expect(launches).toBe(1)
		})
		protocolTest('exact worker consumes unknown launch authorization once without ACK or changing launch state', async () => {
			expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual({
				...expectedClaim,
				workerDispatch: { binding, launch: 'unknown', worker: 'unclaimed' },
			})
			let reloads = 0
			const worker = await runCreateOperationWorker(binding, {
				managers,
				show,
				reload: async (argv) => {
					expect(argv).toEqual(['systemctl', '--user', 'daemon-reload'])
					reloads += 1
					return { exitCode: 0 }
				},
			})
			expect(worker).toMatchObject({
				status: 'reloaded',
				claim: {
					phase: 'reloaded',
					workerDispatch: { binding, launch: 'unknown', worker: 'reloaded' },
					reload: { status: 'succeeded', response: { exitCode: 0 } },
				},
			})
			expect(await repository.getOperation(requestId)).toMatchObject({
				state: 'pending',
				generation: null,
				outcome: worker.claim,
			})
			expect(reloads).toBe(1)
			expect(launches).toBe(1)
		})
	})

	for (const [label, response, status] of [
		['malformed', { exitCode: 0, extra: true }, 'unknown'],
		['nonzero', { exitCode: 2 }, 'failed'],
	] as const) {
		protocolTest(`${label} launch is durably held without automatic retry or release`, async () => {
			let launches = 0
			await dispatchPreparedCreate(repository, supplied(), {
				managers,
				show,
				launch: async () => {
					launches += 1
					return response
				},
			})
			const first = readCreateEffectClaim((await repository.getOperation(requestId)).outcome)!
			expect(first.workerDispatch).toMatchObject({ launch: status, worker: 'unclaimed' })
			const bytes = await readFile(binding.stateFile, 'utf8')
			await dispatchPreparedCreate(repository, supplied(), {
				managers,
				show,
				launch: async () => {
					launches += 1
					return { exitCode: 0 }
				},
			})
			expect(await readFile(binding.stateFile, 'utf8')).toBe(bytes)
			expect(launches).toBe(1)
		})
	}

	protocolTest('two exact Repo callers overlap to reserve one launch and return held results', async () => {
		const other = await openJobsRepository({ stateFile: binding.stateFile })
		repositories.push(other)
		let launches = 0
		let entered!: () => void
		let acknowledge!: () => void
		const ready = new Promise<void>((resolve) => {
			entered = resolve
		})
		const gate = new Promise<void>((resolve) => {
			acknowledge = resolve
		})
		releases.push(entered, acknowledge)
		const executors = {
			managers,
			show,
			launch: async () => {
				launches += 1
				entered()
				await gate
				return { exitCode: 0 }
			},
		}
		const callers = [
			retain(dispatchPreparedCreate(repository, supplied(), executors)),
			retain(dispatchPreparedCreate(other, supplied(), executors)),
		]
		void Promise.allSettled(callers).then(entered)
		await ready
		expect(await Promise.race(callers)).toMatchObject({
			status: 'held',
			claim: { workerDispatch: { binding, launch: 'reserved', worker: 'unclaimed' } },
		})
		expect(launches).toBe(1)
		acknowledge()
		const results = await Promise.all(callers)
		expect(results.every((result) => result.status === 'held')).toBe(true)
		expect(launches).toBe(1)
		await repository.close()
		repository = await openJobsRepository({ stateFile: binding.stateFile })
		repositories.push(repository)
		expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual({
			...expectedClaim,
			workerDispatch: { binding, launch: 'enqueued', worker: 'unclaimed' },
		})
	})

	describe('fresh actual enqueued dispatch for competing workers', () => {
		beforeEach(
			() =>
				retain(
					(async () => {
						await dispatchPreparedCreate(repository, supplied(), {
							managers,
							show,
							launch: async () => ({ exitCode: 0 }),
						})
						await repository.close()
						repository = await openJobsRepository({ stateFile: binding.stateFile })
						repositories.push(repository)
					})(),
				),
			10_000,
		)
		protocolTest('two exact workers overlap at actual claim and awaited reload to consume one token', async () => {
			expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual({
				...expectedClaim,
				workerDispatch: { binding, launch: 'enqueued', worker: 'unclaimed' },
			})
			let arrivals = 0
			let admit!: () => void
			let entered!: () => void
			let release!: () => void
			const admission = new Promise<void>((resolve) => {
				admit = resolve
			})
			const ready = new Promise<void>((resolve) => {
				entered = resolve
			})
			const gate = new Promise<void>((resolve) => {
				release = resolve
			})
			releases.push(admit, entered, release)
			let reloads = 0
			const workerExecutors = {
				managers: async (argv: Parameters<SystemdManagerExecutor>[0]) => {
					if (argv[1] === '--system') {
						arrivals += 1
						if (arrivals === 2) admit()
						await admission
					}
					return managers(argv)
				},
				show,
				reload: async (argv: readonly ['systemctl', '--user', 'daemon-reload']) => {
					expect(argv).toEqual(['systemctl', '--user', 'daemon-reload'])
					reloads += 1
					entered()
					await gate
					return { exitCode: 0 }
				},
			}
			const workers = [
				retain(runCreateOperationWorker(binding, workerExecutors)),
				retain(runCreateOperationWorker(binding, workerExecutors)),
			]
			void Promise.allSettled(workers).then(entered)
			await ready
			expect(arrivals).toBe(2)
			expect(await Promise.race(workers)).toMatchObject({
				status: 'held',
				claim: { workerDispatch: { binding, launch: 'enqueued', worker: 'claimed' } },
			})
			expect(await repository.getOperation(requestId)).toMatchObject({
				state: 'pending',
				generation: null,
				outcome: {
					phase: 'reloading',
					workerDispatch: { binding, launch: 'enqueued', worker: 'claimed' },
					reload: { status: 'reserved' },
				},
			})
			expect(reloads).toBe(1)
			release()
			const results = await Promise.all(workers)
			expect(results.filter((result) => result.status === 'reloaded')).toHaveLength(1)
			expect(results.filter((result) => result.status === 'held')).toHaveLength(1)
			expect(reloads).toBe(1)
			expect(readCreateEffectClaim((await repository.getOperation(requestId)).outcome)).toEqual(
				results.find((result) => result.status === 'reloaded')!.claim,
			)
		})
	})

	protocolTest('wrong store, claim, payload, runtime, root and digest are rejected before any OS call', async () => {
		let calls = 0
		const executors = {
			managers: async () => {
				calls += 1
				return { exitCode: 0, stdout: 'running\n' }
			},
			show: async () => {
				calls += 1
				return { exitCode: 0, stdout: '' }
			},
			launch: async () => {
				calls += 1
				return { exitCode: 0 }
			},
		}
		const before = await readFile(binding.stateFile, 'utf8')
		for (const candidate of [
			{ ...supplied(), binding: { ...binding, storeId: workerClaimId } },
			{ ...supplied(), binding: { ...binding, stateFile: join(root, 'other.json') } },
			{ ...supplied(), binding: { ...binding, claimId: workerClaimId } },
			{ ...supplied(), payload: { ...payload, definition: { ...payload.definition, command: 'false' } } },
			{ ...supplied(), binding: { ...binding, runtime: { ...runtime, internalMain: '/wrong/main.ts' } } },
			{ ...supplied(), binding: { ...binding, privateSpecRoot: join(root, 'other') } },
			{ ...supplied(), binding: { ...binding, payloadDigest: 'a'.repeat(64) } },
			{ ...supplied(), binding: { ...binding, requestId: requestId.toUpperCase() } },
		])
			await expect(dispatchPreparedCreate(repository, candidate, executors)).rejects.toMatchObject({
				name: 'JobsError',
				code: 'operation-conflict',
			})
		expect(calls).toBe(0)
		expect(await readFile(binding.stateFile, 'utf8')).toBe(before)
	})

	protocolTest('foreign mapped-unit collision holds without overwrite or launch', async () => {
		let launches = 0
		const before = await readFile(binding.stateFile, 'utf8')
		const collision: SystemdShowExecutor = async () => ({
			exitCode: 0,
			stdout: `Id=${operationSystemdUnitName(requestId)}\nLoadState=loaded\nActiveState=inactive\nSubState=dead\nFragmentPath=/foreign/unit.service\nInvocationID=\nControlGroup=\n`,
		})
		expect(
			await dispatchPreparedCreate(repository, supplied(), {
				managers,
				show: collision,
				launch: async () => {
					launches += 1
					return { exitCode: 0 }
				},
			}),
		).toMatchObject({ status: 'held', claim: expectedClaim })
		expect(launches).toBe(0)
		expect(await readFile(binding.stateFile, 'utf8')).toBe(before)
	})

	protocolTest('either stopping manager and unknown manager observations refuse all launch effects', async () => {
		const before = await readFile(binding.stateFile, 'utf8')
		let launches = 0
		for (const manager of ['--system', '--user', 'unknown'] as const) {
			const observed: string[] = []
			const stopping: SystemdManagerExecutor = async (argv) => {
				observed.push(argv[1])
				expect(argv.slice(2)).toEqual(['show', '--property=SystemState', '--value'])
				return { exitCode: 0, stdout: manager === 'unknown' ? 'future\n' : argv[1] === manager ? 'stopping\n' : 'running\n' }
			}
			await dispatchPreparedCreate(repository, supplied(), {
				managers: stopping,
				show,
				launch: async () => {
					launches += 1
					return { exitCode: 0 }
				},
			})
			expect(observed.sort()).toEqual(['--system', '--user'])
		}
		expect(launches).toBe(0)
		expect(await readFile(binding.stateFile, 'utf8')).toBe(before)
	})

	protocolTest('late launch ACK during worker reload preserves worker token and reload CAS; Repo remains available', async () => {
		let entered!: () => void
		let release!: () => void
		const ready = new Promise<void>((resolve) => {
			entered = resolve
		})
		const gate = new Promise<void>((resolve) => {
			release = resolve
		})
		releases.push(entered, release)
		let worker!: ReturnType<typeof runCreateOperationWorker>
		await dispatchPreparedCreate(repository, supplied(), {
			managers,
			show,
			launch: async () => {
				worker = retain(
					runCreateOperationWorker(binding, {
						managers,
						show,
						reload: async () => {
							entered()
							await gate
							return { exitCode: 0 }
						},
					}),
				)
				void worker.then(entered, entered)
				await ready
				const observer = await openJobsRepository({ stateFile: binding.stateFile })
				repositories.push(observer)
				expect(await observer.getOperation(requestId)).toMatchObject({
					state: 'pending',
					outcome: { workerDispatch: { worker: 'claimed' }, reload: { status: 'reserved' } },
				})
				await observer.create(
					'default',
					{ name: 'unrelated-job', command: 'true', cwd: root, env: {}, secretFiles: [] },
					workerClaimId,
				)
				return { exitCode: 0 }
			},
		})
		release()
		expect(await worker).toMatchObject({ status: 'reloaded', claim: { workerDispatch: { launch: 'enqueued', worker: 'reloaded' } } })
	})
})
