import { mkdir, mkdtemp, readFile, rm, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'

import { beforeEach, expect, onTestFinished, test } from 'vitest'

import type { CreateDispatchBinding, CreateEffectClaim, OperationPayload } from './models.ts'
import { dispatchPreparedCreate, runFinalizingCreateOperationWorker, type CreateFinalizationExecutors } from './operations.ts'
import { openJobsRepository, type JobsRepository } from './repository.ts'
import { jobSystemdUnitName, operationSystemdUnitName, type SystemdConfigurationExecutor, type SystemdShowExecutor } from './systemd.ts'
import { publishJournaledCreateArtifacts } from './units.ts'

const requestId = 'c0000000-0000-4000-8000-000000000001'
const claimId = 'c0000000-0000-4000-8000-000000000002'
const runtime = { nodeExecutable: process.execPath, tsxLoader: '/fixture/tsx $% λ.mjs', internalMain: '/fixture/main.ts' }
let root: string
let repository: JobsRepository
let binding: CreateDispatchBinding
let expectedClaim: CreateEffectClaim
let payload: Extract<OperationPayload, { kind: 'create' }>
let pending: Promise<unknown>[]
let releases: (() => void)[]
let repositories: JobsRepository[]
let cleaningUp: boolean
function retain<T>(promise: Promise<T>): Promise<T> {
	pending.push(promise)
	void promise.catch(() => undefined)
	return promise
}
function protocolTest(name: string, body: () => Promise<void>) {
	test(name, () => retain(Promise.resolve().then(body)))
}
function gate() {
	let release!: () => void
	const promise = retain(
		new Promise<void>((resolve) => {
			release = resolve
		}),
	)
	releases.push(release)
	if (cleaningUp) release()
	return { promise, release }
}
const managers: CreateFinalizationExecutors['managers'] = async () => ({ exitCode: 0, stdout: 'running\n' })
const show: SystemdShowExecutor = async (argv) => {
	const operation = argv.at(-1) === operationSystemdUnitName(requestId)
	return {
		exitCode: 0,
		stdout: `Id=${operation ? operationSystemdUnitName(requestId) : jobSystemdUnitName(binding.jobId)}\nLoadState=${operation ? 'not-found' : 'loaded'}\nActiveState=inactive\nSubState=dead\nFragmentPath=${operation ? '' : unitFile()}\nInvocationID=\nControlGroup=\n`,
	}
}
const unitFile = () => join(binding.privateUnitRoot, jobSystemdUnitName(binding.jobId))
type Property = { type: string; data: unknown }
type Properties = Record<string, Property>
const typed = (type: string, data: unknown): Property => ({ type, data })
function loadedProperties() {
	const unit: Properties = {
		Id: typed('s', jobSystemdUnitName(binding.jobId)),
		Description: typed('s', `Trowel job ${binding.jobId}`),
		LoadState: typed('s', 'loaded'),
		ActiveState: typed('s', 'inactive'),
		SubState: typed('s', 'dead'),
		FragmentPath: typed('s', unitFile()),
		SourcePath: typed('s', ''),
		DropInPaths: typed('as', []),
		InvocationID: typed('ay', []),
		NeedDaemonReload: typed('b', false),
		Transient: typed('b', false),
		Job: typed('(uo)', [0, '/']),
		Documentation: typed('as', ['https://example.invalid/legitimate-extra']),
	}
	const service: Properties = {
		Type: typed('s', 'exec'),
		Restart: typed('s', 'no'),
		KillMode: typed('s', 'control-group'),
		TimeoutStopUSec: typed('t', 3000000),
		TimeoutStopFailureMode: typed('s', 'terminate'),
		KillSignal: typed('i', 15),
		FinalKillSignal: typed('i', 9),
		SendSIGKILL: typed('b', true),
		StandardInput: typed('s', 'null'),
		StandardOutput: typed('s', 'journal'),
		StandardError: typed('s', 'journal'),
		UMask: typed('u', 63),
		WorkingDirectory: typed('s', ''),
		RootDirectory: typed('s', ''),
		RootImage: typed('s', ''),
		User: typed('s', ''),
		Group: typed('s', ''),
		Environment: typed('as', []),
		EnvironmentFiles: typed('a(sb)', []),
		PassEnvironment: typed('as', []),
		UnsetEnvironment: typed('as', []),
		ControlGroup: typed('s', ''),
		MainPID: typed('u', 0),
		ControlPID: typed('u', 0),
		RemainAfterExit: typed('b', false),
		Result: typed('s', 'success'),
	}
	const spec = expectedClaim.journal!.spec.receipt!
	for (const [property, action] of [
		['ExecCondition', 'admit'],
		['ExecStart', 'run'],
		['ExecStop', 'qualify-shutdown'],
		['ExecStopPost', 'finish'],
	]) {
		const argv = [
			runtime.nodeExecutable,
			'--import',
			runtime.tsxLoader,
			runtime.internalMain,
			'job',
			action,
			'--store-id',
			binding.storeId,
			'--state-file',
			binding.stateFile,
			'--job-id',
			binding.jobId,
			'--spec-file',
			spec.finalFile,
			'--spec-sha256',
			spec.sha256,
		]
		service[property] = typed('a(sasbttttuii)', [[runtime.nodeExecutable, argv, false, 0, 0, 0, 0, 0, 0, 0]])
		service[`${property}Ex`] = typed('a(sasasttttuii)', [[runtime.nodeExecutable, argv, ['no-env-expand'], 0, 0, 0, 0, 0, 0, 0]])
	}
	for (const property of ['ExecStartPre', 'ExecStartPost', 'ExecReload']) {
		service[property] = typed('a(sasbttttuii)', [])
		service[`${property}Ex`] = typed('a(sasasttttuii)', [])
	}
	return { unit, service }
}
function configuration(mutate?: (properties: Properties, kind: 'unit' | 'service') => void): SystemdConfigurationExecutor {
	return async (argv) => {
		expect(argv.slice(0, 5)).toEqual(['busctl', '--user', '--json=short', 'call', 'org.freedesktop.systemd1'])
		if (argv[7] === 'GetUnit') {
			expect(argv.slice(5)).toEqual([
				'/org/freedesktop/systemd1',
				'org.freedesktop.systemd1.Manager',
				'GetUnit',
				's',
				jobSystemdUnitName(binding.jobId),
			])
			return {
				exitCode: 0,
				stdout: JSON.stringify({
					type: 'o',
					data: [`/org/freedesktop/systemd1/unit/trowel_2djob_2d${binding.jobId.replaceAll('-', '_2d')}_2eservice`],
				}),
			}
		}
		expect(argv[5]).toBe(`/org/freedesktop/systemd1/unit/trowel_2djob_2d${binding.jobId.replaceAll('-', '_2d')}_2eservice`)
		expect(argv[6]).toBe('org.freedesktop.DBus.Properties')
		expect(argv[7]).toBe('GetAll')
		expect(argv[8]).toBe('s')
		const kind = argv[9] === 'org.freedesktop.systemd1.Unit' ? 'unit' : 'service'
		expect(argv[9]).toBe(`org.freedesktop.systemd1.${kind === 'unit' ? 'Unit' : 'Service'}`)
		const properties = loadedProperties()[kind]
		mutate?.(properties, kind)
		return { exitCode: 0, stdout: JSON.stringify({ type: 'a{sv}', data: [properties] }) }
	}
}
for (const [name, environment] of [
	['runtime-loader override', ['NODE_OPTIONS=--import=/fixture/foreign-loader.mjs']],
	['unapproved ordinary environment', ['PATH=/usr/bin:/bin']],
] as const) {
	protocolTest(`${name} in manager-effective Environment holds authentic Create`, async () => {
		await dispatch()
		const original = configuration()
		let managerReads = 0
		const injected: SystemdConfigurationExecutor = async (argv) => {
			if (argv.at(7) === 'Get') {
				expect(argv).toEqual([
					'busctl',
					'--user',
					'--json=short',
					'call',
					'org.freedesktop.systemd1',
					'/org/freedesktop/systemd1',
					'org.freedesktop.DBus.Properties',
					'Get',
					'ss',
					'org.freedesktop.systemd1.Manager',
					'Environment',
				])
				managerReads++
				return { exitCode: 0, stdout: JSON.stringify({ type: 'v', data: [typed('as', environment)] }) }
			}
			return original(argv)
		}
		const result = await repository.finalizeCreateEffect(binding, { ...executors(), configuration: injected })
		expect(result.status).toBe('held')
		expect(managerReads).toBeGreaterThan(0)
		expect((await repository.getOperation(requestId)).state).toBe('pending')
		expect(await repository.readFinalizedCreateAuthority(binding)).toBeNull()
	})
}
for (const [name, property, type, data] of [
	['execution search path', 'ExecSearchPath', 'as', ['/fixture/foreign-bin']],
	['filesystem namespace', 'ProtectSystem', 's', 'strict'],
	['privilege policy', 'NoNewPrivileges', 'b', true],
	['syscall restriction', 'SystemCallFilter', '(bas)', [true, ['read']]],
	['inherited resource limit', 'LimitNOFILE', 't', 1],
] as const) {
	protocolTest(`unaccounted ${name} holds authentic Create despite exact loaded argv`, async () => {
		await dispatch()
		let observed = false
		const injected = configuration((properties, kind) => {
			if (kind === 'service') {
				observed = true
				properties[property] = typed(type, data)
			}
		})
		const result = await repository.finalizeCreateEffect(binding, { ...executors(), configuration: injected })
		expect(observed).toBe(true)
		expect(result.status).toBe('held')
		expect((await repository.getOperation(requestId)).state).toBe('pending')
		expect(await repository.readFinalizedCreateAuthority(binding)).toBeNull()
	})
}
const executors = (): CreateFinalizationExecutors => ({
	managers,
	show,
	configuration: configuration(),
	reload: async (argv) => {
		expect(argv).toEqual(['systemctl', '--user', 'daemon-reload'])
		return { exitCode: 0 }
	},
})
async function dispatch(launch: import('./systemd.ts').CreateOperationExecutor = async () => ({ exitCode: 0 })) {
	return dispatchPreparedCreate(repository, { binding, expectedClaim, payload }, { managers, show, launch })
}
beforeEach(async () => {
	pending = []
	releases = []
	repositories = []
	root = ''
	cleaningUp = false
	onTestFinished(async () => {
		cleaningUp = true
		for (const release of releases) release()
		await Promise.allSettled(pending)
		try {
			await Promise.all(repositories.map((repo) => repo.close()))
		} finally {
			if (root) await rm(root, { recursive: true, force: true })
		}
	})
	await retain(
		(async () => {
			root = await mkdtemp(join(process.env.TMPDIR!, 'trowel-finalization-'))
			const privateSpecRoot = join(root, 'specs')
			const privateUnitRoot = join(root, 'units')
			await mkdir(privateSpecRoot, { mode: 0o700 })
			await mkdir(privateUnitRoot, { mode: 0o700 })
			repository = await openJobsRepository({ stateFile: join(root, 'state.json'), initialize: true })
			repositories.push(repository)
			const created = await repository.create(
				'default',
				{ name: 'finalization-job', command: 'printf exact', cwd: root, env: { PUBLIC_VALUE: 'exact $% λ' }, secretFiles: [] },
				requestId,
			)
			await repository.claimCreateEffect(requestId, claimId)
			await publishJournaledCreateArtifacts(repository, { requestId, claimId, privateSpecRoot, privateUnitRoot, runtime })
			expectedClaim = (await repository.readExistingCreateEffectClaim(requestId, claimId)).claim
			payload = created.operation.payload as typeof payload
			binding = {
				stateFile: repository.identity.stateFile,
				storeId: repository.identity.storeId,
				jobId: created.job.id,
				requestId,
				claimId,
				payloadDigest: expectedClaim.payloadDigest,
				privateSpecRoot,
				privateUnitRoot,
				runtime: { ...runtime },
				attemptId: 'c0000000-0000-4000-8000-000000000003',
				workerClaimId: 'c0000000-0000-4000-8000-000000000004',
			}
		})(),
	)
}, 10000)

protocolTest('reopened receipt replay is identical and performs no external effects', async () => {
	await dispatch()
	const finalized = await repository.finalizeCreateEffect(binding, executors())
	expect(finalized.status).toBe('finalized')
	await repository.close()
	const reopened = await openJobsRepository({ stateFile: binding.stateFile })
	repositories.push(reopened)
	const before = await readFile(binding.stateFile)
	const forbidden = async () => {
		throw new Error('replay must not execute a command')
	}
	const replay = await reopened.finalizeCreateEffect(binding, {
		reload: forbidden,
		managers: forbidden,
		show: forbidden,
		configuration: forbidden,
	})
	expect(replay).toEqual({ ...finalized, replayed: true })
	expect(await readFile(binding.stateFile)).toEqual(before)
})
protocolTest('byte-identical replacement inode during loaded configuration refuses finalization', async () => {
	await dispatch()
	let replaced = false
	const original = configuration()
	const injected: SystemdConfigurationExecutor = async (argv) => {
		if (!replaced && argv[7] === 'GetAll') {
			replaced = true
			await writeFile(`${unitFile()}.replacement`, await readFile(unitFile()), { mode: 0o600 })
			await rename(`${unitFile()}.replacement`, unitFile())
		}
		return original(argv)
	}
	expect((await repository.finalizeCreateEffect(binding, { ...executors(), configuration: injected })).status).toBe('held')
	expect((await repository.getOperation(requestId)).state).toBe('pending')
	expect(await repository.readFinalizedCreateAuthority(binding)).toBeNull()
})
protocolTest('two real repositories permit reads during external wait and only one finalizer', async () => {
	await dispatch()
	const other = await openJobsRepository({ stateFile: binding.stateFile })
	repositories.push(other)
	const entered = gate()
	const release = gate()
	const owned = executors()
	const worker = retain(
		repository.finalizeCreateEffect(binding, {
			...owned,
			reload: async (argv) => {
				entered.release()
				await release.promise
				return owned.reload(argv)
			},
		}),
	)
	await entered.promise
	expect((await other.getOperation(requestId)).state).toBe('pending')
	expect((await other.finalizeCreateEffect(binding, executors())).status).toBe('held')
	release.release()
	expect((await worker).status).toBe('finalized')
	expect((await other.readFinalizedCreateAuthority(binding))!.operation.state).toBe('completed')
})

for (const [name, kind, property, data] of [
	['wrong loaded Type', 'service', 'Type', 'simple'],
	['wrong loaded Restart', 'service', 'Restart', 'always'],
	['wrong loaded KillMode', 'service', 'KillMode', 'process'],
	['wrong loaded stop timeout', 'service', 'TimeoutStopUSec', 4000000],
	['wrong loaded stop signal', 'service', 'KillSignal', 9],
	['disabled final kill', 'service', 'SendSIGKILL', false],
	['wrong stdin', 'service', 'StandardInput', 'tty'],
	['wrong stdout', 'service', 'StandardOutput', 'null'],
	['wrong stderr', 'service', 'StandardError', 'inherit'],
	['wrong umask', 'service', 'UMask', 18],
	['unexpected manager cwd', 'service', 'WorkingDirectory', '/foreign'],
	['unexpected manager environment', 'service', 'Environment', ['FOREIGN=1']],
	['unexpected environment file', 'service', 'EnvironmentFiles', [['/foreign', false]]],
	['unexpected pass environment', 'service', 'PassEnvironment', ['FOREIGN']],
	['unexpected unset environment', 'service', 'UnsetEnvironment', ['PUBLIC_VALUE']],
	['owned cgroup nonempty', 'service', 'ControlGroup', '/foreign/cgroup'],
	['failed loaded service', 'service', 'Result', 'exit-code'],
	['unexpected main process', 'service', 'MainPID', 77],
	['unloaded unit', 'unit', 'LoadState', 'not-found'],
	['active unit', 'unit', 'ActiveState', 'active'],
	['ambiguous substate', 'unit', 'SubState', 'exited'],
	['nonempty raw invocation', 'unit', 'InvocationID', Array(16).fill(1)],
	['same name foreign fragment', 'unit', 'FragmentPath', '/foreign.service'],
	['dropin changes', 'unit', 'DropInPaths', ['/foreign.conf']],
	['needs reload', 'unit', 'NeedDaemonReload', true],
	['outstanding manager job', 'unit', 'Job', [1, '/org/freedesktop/systemd1/job/1']],
] as const) {
	protocolTest(`${name} holds authentic Create despite same physical unit`, async () => {
		await dispatch()
		let observed = false
		const injected = configuration((properties, observedKind) => {
			if (observedKind === kind) {
				observed = true
				properties[property] = { ...properties[property], data }
			}
		})
		expect((await repository.finalizeCreateEffect(binding, { ...executors(), configuration: injected })).status).toBe('held')
		expect(observed).toBe(true)
		expect((await repository.getOperation(requestId)).state).toBe('pending')
		expect(await repository.readFinalizedCreateAuthority(binding)).toBeNull()
	})
}
for (const [name, mutation] of [
	[
		'same fragment wrong executable',
		(properties: Properties) => {
			;(properties.ExecStart.data as unknown[][])[0][0] = '/foreign/node'
		},
	],
	[
		'same fragment wrong argv',
		(properties: Properties) => {
			;((properties.ExecStart.data as unknown[][])[0][1] as string[])[5] = 'foreign-action'
		},
	],
	[
		'expansion enabled',
		(properties: Properties) => {
			;(properties.ExecStartEx.data as unknown[][])[0][2] = []
		},
	],
	[
		'contradictory standard/ex command',
		(properties: Properties) => {
			;((properties.ExecStopEx.data as unknown[][])[0][1] as string[])[3] = '/foreign/main.ts'
		},
	],
	[
		'extra start pre command',
		(properties: Properties) => {
			properties.ExecStartPre = structuredClone(properties.ExecStart)
		},
	],
	[
		'prior execution history',
		(properties: Properties) => {
			;(properties.ExecCondition.data as unknown[][])[0][3] = 1
		},
	],
	[
		'missing required policy',
		(properties: Properties) => {
			delete properties.StandardError
		},
	],
	[
		'wrong DBus signature',
		(properties: Properties) => {
			properties.TimeoutStopUSec.type = 's'
		},
	],
	[
		'extra contradictory property field',
		(properties: Properties) => {
			Reflect.set(properties.Type, 'foreign', true)
		},
	],
] as const) {
	protocolTest(`${name} refuses complete loaded proof`, async () => {
		await dispatch()
		let observed = false
		const injected = configuration((properties, kind) => {
			if (kind === 'service') {
				observed = true
				mutation(properties)
			}
		})
		expect((await repository.finalizeCreateEffect(binding, { ...executors(), configuration: injected })).status).toBe('held')
		expect(observed).toBe(true)
		expect((await repository.getOperation(requestId)).state).toBe('pending')
	})
}
for (const [name, stdout] of [
	['truncated', '{"type":"o","data":['],
	['wrong signature', '{"type":"s","data":["/org/freedesktop/systemd1/unit/owned"]}'],
	['extra return values', '{"type":"o","data":["/org/freedesktop/systemd1/unit/owned","/foreign"]}'],
	['foreign object path', '{"type":"o","data":["/foreign"]}'],
	['duplicate contradictory JSON field', '{"type":"s","type":"o","data":["/org/freedesktop/systemd1/unit/owned"]}'],
	['oversized', ' '.repeat(256 * 1024 + 1)],
] as const) {
	protocolTest(`${name} bus response cannot finalize`, async () => {
		await dispatch()
		let observed = false
		expect(
			(
				await repository.finalizeCreateEffect(binding, {
					...executors(),
					configuration: async () => {
						observed = true
						return { exitCode: 0, stdout }
					},
				})
			).status,
		).toBe('held')
		expect(observed).toBe(true)
		expect((await repository.getOperation(requestId)).state).toBe('pending')
	})
}
protocolTest('partial existing show observation and caller proof cannot replace missing loaded configuration', async () => {
	await dispatch()
	const owned = executors()
	await expect(
		repository.finalizeCreateEffect(binding, { ...owned, configuration: undefined } as unknown as CreateFinalizationExecutors),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	expect((await repository.getOperation(requestId)).state).toBe('pending')
	expect(
		(await repository.finalizeCreateEffect(binding, { ...owned, configuration: async () => ({ exitCode: 0, stdout: '{}' }) })).status,
	).toBe('held')
})
protocolTest('failed manager admission leaves worker unclaimed and performs no reload', async () => {
	await dispatch()
	let reloads = 0
	const result = await repository.finalizeCreateEffect(binding, {
		...executors(),
		managers: async () => ({ exitCode: 0, stdout: 'stopping\n' }),
		reload: async () => {
			reloads++
			return { exitCode: 0 }
		},
	})
	expect(result.status).toBe('held')
	expect(reloads).toBe(0)
	expect((await repository.readExistingCreateEffectClaim(requestId, claimId)).claim.workerDispatch!.worker).toBe('unclaimed')
})
protocolTest('unknown reload remains pending without repeating the attempt', async () => {
	await dispatch()
	let reloads = 0
	let proofs = 0
	const owned = {
		...executors(),
		reload: async () => {
			reloads++
			return { exitCode: 0, unexpected: true }
		},
		configuration: async () => {
			proofs++
			throw new Error('must not prove unknown reload')
		},
	}
	expect((await repository.finalizeCreateEffect(binding, owned)).status).toBe('held')
	expect((await repository.finalizeCreateEffect(binding, owned)).status).toBe('held')
	expect(reloads).toBe(1)
	expect(proofs).toBe(0)
	expect((await repository.readExistingCreateEffectClaim(requestId, claimId)).claim.reload!.status).toBe('unknown')
})
protocolTest('unknown launch is consumed once by authentic worker only with complete proof', async () => {
	let launches = 0
	await dispatch(async () => {
		launches++
		throw new Error('unknown launch acknowledgment')
	})
	expect((await repository.finalizeCreateEffect(binding, executors())).status).toBe('finalized')
	expect(launches).toBe(1)
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt.launch).toBe('unknown')
})
protocolTest('late launch acknowledgment preserves immutable terminal claim and proof', async () => {
	const entered = gate()
	const release = gate()
	const launching = retain(
		dispatch(async () => {
			entered.release()
			await release.promise
			return { exitCode: 0 }
		}),
	)
	await entered.promise
	const finalized = await repository.finalizeCreateEffect(binding, executors())
	expect(finalized.status).toBe('finalized')
	const before = (await repository.readFinalizedCreateAuthority(binding))!.receipt
	expect(before.launch).toBe('reserved')
	release.release()
	await launching
	const after = (await repository.readFinalizedCreateAuthority(binding))!.receipt
	expect(after).toEqual({ ...before, launch: 'enqueued' })
	await expect(repository.recordCreateDispatchLaunch(binding, 'failed')).rejects.toMatchObject({ code: 'operation-conflict' })
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt).toEqual(after)
})
protocolTest('late acknowledgment during proof is merged from latest state before terminal CAS', async () => {
	const enteredLaunch = gate()
	const releaseLaunch = gate()
	const enteredProof = gate()
	const releaseProof = gate()
	const launching = retain(
		dispatch(async () => {
			enteredLaunch.release()
			await releaseLaunch.promise
			return { exitCode: 0 }
		}),
	)
	await enteredLaunch.promise
	const original = configuration()
	let first = true
	const worker = retain(
		repository.finalizeCreateEffect(binding, {
			...executors(),
			configuration: async (argv) => {
				if (first) {
					first = false
					enteredProof.release()
					await releaseProof.promise
				}
				return original(argv)
			},
		}),
	)
	await enteredProof.promise
	releaseLaunch.release()
	await launching
	releaseProof.release()
	expect((await worker).status).toBe('finalized')
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt).toMatchObject({
		launch: 'enqueued',
		claim: { workerDispatch: { launch: 'enqueued' } },
	})
})
protocolTest('input detached before awaits and competing mutation remains fenced', async () => {
	await dispatch()
	const entered = gate()
	const release = gate()
	const supplied = structuredClone(binding)
	const owned = executors()
	const worker = retain(
		repository.finalizeCreateEffect(supplied, {
			...owned,
			reload: async (argv) => {
				entered.release()
				await release.promise
				return owned.reload(argv)
			},
		}),
	)
	await entered.promise
	supplied.runtime.internalMain = '/foreign/main.ts'
	supplied.jobId = claimId
	await expect(
		repository.reserveControl(
			'default',
			binding.jobId,
			'start',
			{ definitionVersion: 1, generation: 0 },
			'c0000000-0000-4000-8000-000000000006',
		),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	release.release()
	expect((await worker).status).toBe('finalized')
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt.claim.workerDispatch!.binding).toEqual(binding)
})
protocolTest('receipt identity tamper and forged generic terminal writers never become authority', async () => {
	await dispatch()
	await repository.finalizeCreateEffect(binding, executors())
	const terminal = (await repository.readFinalizedCreateAuthority(binding))!
	await expect(repository.readFinalizedCreateAuthority({ ...binding, claimId: requestId })).rejects.toMatchObject({
		code: 'operation-conflict',
	})
	await expect(
		repository.readFinalizedCreateAuthority({ ...binding, runtime: { ...binding.runtime, internalMain: '/foreign/main.ts' } }),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	const created = await repository.create(
		'default',
		{ ...payload.definition, name: 'unclaimed-job' },
		'c0000000-0000-4000-8000-000000000007',
	)
	const before = await readFile(binding.stateFile)
	for (const receipt of [terminal.receipt, { ...terminal.receipt, initialGeneration: 1 }, { result: 'create-finalized' }]) {
		await expect(repository.markCompleted(created.operation.requestId, 'pending', receipt)).rejects.toMatchObject({
			code: 'operation-conflict',
		})
		await expect(repository.markUncertain(created.operation.requestId, 'pending', receipt)).rejects.toMatchObject({
			code: 'operation-conflict',
		})
	}
	await expect(repository.finalizeDefinitionMutation({}, terminal.receipt)).rejects.toMatchObject({ code: 'operation-conflict' })
	await expect(repository.finalizeDefinitionDeletion({}, terminal.receipt)).rejects.toMatchObject({ code: 'operation-conflict' })
	expect(await readFile(binding.stateFile)).toEqual(before)
})
for (const kind of ['edit', 'delete', 'start', 'stop'] as const) {
	protocolTest(`${kind} generic terminal writers cannot mint a copied Create receipt`, async () => {
		await dispatch()
		await repository.finalizeCreateEffect(binding, executors())
		const receipt = (await repository.readFinalizedCreateAuthority(binding))!.receipt
		const id = 'c0000000-0000-4000-8000-000000000008'
		const expected = { definitionVersion: 1, generation: 0 }
		const reserved =
			kind === 'edit'
				? await repository.edit('default', binding.jobId, expected, { ...payload.definition, name: 'edited-job' }, id)
				: kind === 'delete'
					? await repository.delete('default', binding.jobId, expected, id)
					: await repository.reserveControl('default', binding.jobId, kind, expected, id)
		const before = await readFile(binding.stateFile)
		await expect(repository.markCompleted(id, 'pending', receipt)).rejects.toMatchObject({ code: 'operation-conflict' })
		await expect(repository.markUncertain(id, 'pending', receipt)).rejects.toMatchObject({ code: 'operation-conflict' })
		expect(await repository.getOperation(id)).toEqual(reserved.operation)
		expect(await readFile(binding.stateFile)).toEqual(before)
	})
}
protocolTest('historical terminal receipt remains generation zero after current job mutation', async () => {
	await dispatch()
	await repository.finalizeCreateEffect(binding, executors())
	const receipt = (await repository.readFinalizedCreateAuthority(binding))!.receipt
	await repository.reserveControl(
		'default',
		binding.jobId,
		'start',
		{ definitionVersion: 1, generation: 0 },
		'c0000000-0000-4000-8000-000000000009',
	)
	expect(await repository.show('default', binding.jobId)).toMatchObject({ generation: 1, eligible: true })
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt).toEqual(receipt)
})

protocolTest('typed GetAll with duplicate required property fails before projection', async () => {
	await dispatch()
	const original = configuration()
	let duplicate = false
	const result = await repository.finalizeCreateEffect(binding, {
		...executors(),
		configuration: async (argv) => {
			const response = (await original(argv)) as { exitCode: number; stdout: string }
			if (argv[9] === 'org.freedesktop.systemd1.Service') {
				duplicate = true
				response.stdout = response.stdout.replace('"Type":', '"Type":{"type":"s","data":"simple"},"Type":')
			}
			return response
		},
	})
	expect(duplicate).toBe(true)
	expect(result.status).toBe('held')
	expect((await repository.getOperation(requestId)).state).toBe('pending')
})
protocolTest('loaded configuration drift between repeated snapshots holds', async () => {
	await dispatch()
	const original = configuration()
	let unitReads = 0
	const result = await repository.finalizeCreateEffect(binding, {
		...executors(),
		configuration: async (argv) => {
			const response = (await original(argv)) as { exitCode: number; stdout: string }
			if (argv[9] === 'org.freedesktop.systemd1.Unit' && ++unitReads === 2)
				response.stdout = response.stdout.replace(`Trowel job ${binding.jobId}`, 'foreign loaded description')
			return response
		},
	})
	expect(unitReads).toBe(2)
	expect(result.status).toBe('held')
})
protocolTest('unknown bus response fields and nonlossless values hold', async () => {
	await dispatch()
	expect(
		(
			await repository.finalizeCreateEffect(binding, {
				...executors(),
				configuration: async () => ({ exitCode: 0, stdout: '{}', truncated: true }),
			})
		).status,
	).toBe('held')
})
protocolTest('failed reload remains pending after exact zero-free manager readback', async () => {
	await dispatch()
	let reloads = 0
	const owned = {
		...executors(),
		reload: async () => {
			reloads++
			return { exitCode: 1 }
		},
	}
	expect((await repository.finalizeCreateEffect(binding, owned)).status).toBe('held')
	expect((await repository.finalizeCreateEffect(binding, owned)).status).toBe('held')
	expect(reloads).toBe(1)
	expect((await repository.readExistingCreateEffectClaim(requestId, claimId)).claim.reload!.status).toBe('failed')
})
protocolTest('strict terminal schema rejects tampered proof and nested extra fields', async () => {
	await dispatch()
	const finalized = await repository.finalizeCreateEffect(binding, executors())
	expect(finalized.status).toBe('finalized')
	const receipt = (await repository.readFinalizedCreateAuthority(binding))!.receipt
	const { readFinalizedCreateReceipt } = await import('./models.ts')
	expect(readFinalizedCreateReceipt(receipt)).toEqual(receipt)
	for (const mutate of [
		(value: typeof receipt) => {
			value.proof.configuration.service.Environment.data.push('FOREIGN=1')
		},
		(value: typeof receipt) => {
			Reflect.set(value.proof.configuration.service.Type, 'extra', true)
		},
		(value: typeof receipt) => {
			Reflect.set(value.proof.configuration, 'extra', true)
		},
		(value: typeof receipt) => {
			Reflect.set(value.proof.observation.physical, 'extra', true)
		},
		(value: typeof receipt) => {
			Reflect.set(value.claim.journal!.unit!.receipt!, 'extra', true)
		},
	]) {
		const tampered = structuredClone(receipt)
		mutate(tampered)
		expect(readFinalizedCreateReceipt(tampered)).toBeNull()
		await expect(repository.markUncertain(requestId, 'pending', tampered)).rejects.toMatchObject({ code: 'operation-conflict' })
	}
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt).toEqual(receipt)
})
protocolTest('old public metadata helpers cannot insert terminal proof into claimed Create', async () => {
	await dispatch()
	await repository.finalizeCreateEffect(binding, executors())
	const receipt = (await repository.readFinalizedCreateAuthority(binding))!.receipt
	const before = await readFile(binding.stateFile)
	await expect(repository.recordCreateReload({ requestId, claimId, expectedClaim: receipt, nextClaim: receipt })).rejects.toMatchObject({
		code: 'operation-conflict',
	})
	await expect(
		repository.recordCreatePublicationArtifact({
			requestId,
			claimId,
			expectedClaim: receipt,
			intent: receipt.claim.journal!.spec.intent,
		}),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	await expect(
		repository.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'reloaded', nextPhase: 'finalized' }),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	await expect(repository.recordCreateWorkerStage(binding, 'finalized' as 'reloaded')).rejects.toMatchObject({
		code: 'operation-conflict',
	})
	expect(await readFile(binding.stateFile)).toEqual(before)
})

for (const [name, change] of [
	[
		'extra exec tuple fields',
		(properties: Properties) => {
			;(properties.ExecStart.data as unknown[][])[0].push('foreign')
		},
	],
	[
		'lossy required uint64',
		(properties: Properties) => {
			;(properties.ExecStart.data as unknown[][])[0][3] = 9007199254740992
		},
	],
	[
		'wrong spec command binding',
		(properties: Properties) => {
			;((properties.ExecStop.data as unknown[][])[0][1] as string[])[13] = '/foreign/spec.json'
		},
	],
	[
		'wrong state command binding',
		(properties: Properties) => {
			;((properties.ExecCondition.data as unknown[][])[0][1] as string[])[9] = '/foreign/state.json'
		},
	],
	[
		'wrong store command binding',
		(properties: Properties) => {
			;((properties.ExecStartEx.data as unknown[][])[0][1] as string[])[7] = claimId
		},
	],
	[
		'extra manager job tuple field',
		(properties: Properties) => {
			;(properties.Job.data as unknown[]).push('foreign')
		},
	],
] as const) {
	protocolTest(`${name} refuses lossless exact loaded readback`, async () => {
		await dispatch()
		const result = await repository.finalizeCreateEffect(binding, {
			...executors(),
			configuration: configuration((properties, kind) => {
				if ((properties.Job && kind === 'unit') || (properties.ExecStart && kind === 'service')) {
					if (name === 'extra manager job tuple field' ? kind === 'unit' : kind === 'service') change(properties)
				}
			}),
		})
		expect(result.status).toBe('held')
		expect((await repository.getOperation(requestId)).state).toBe('pending')
	})
}
protocolTest('failed launch cannot authorize a full-proof worker', async () => {
	await dispatch(async () => ({ exitCode: 1 }))
	let effects = 0
	const forbidden = async () => {
		effects++
		throw new Error('failed launch cannot execute')
	}
	expect((await repository.finalizeCreateEffect(binding, { ...executors(), reload: forbidden, configuration: forbidden })).status).toBe(
		'held',
	)
	expect(effects).toBe(0)
	expect((await repository.getOperation(requestId)).state).toBe('pending')
})
protocolTest('reserved Stop public metadata helpers remain disabled after authentic Create', async () => {
	await dispatch()
	await repository.finalizeCreateEffect(binding, executors())
	const reserved = await repository.reserveControl(
		'default',
		binding.jobId,
		'stop',
		{ definitionVersion: 1, generation: 0 },
		'c0000000-0000-4000-8000-000000000010',
	)
	const receipt = (await repository.readFinalizedCreateAuthority(binding))!.receipt
	const before = await readFile(binding.stateFile)
	await expect(
		repository.beginStopCommand(
			reserved.operation,
			receipt.proof.observation.physical as unknown as import('./models.ts').StopPhysicalBinding,
		),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	await expect(
		repository.recordStopCommand(
			reserved.operation,
			receipt as unknown as import('./models.ts').StopCommandControl,
			receipt as unknown as import('./models.ts').StopCommandControl,
		),
	).rejects.toMatchObject({ code: 'operation-conflict' })
	await expect(repository.markCompleted(reserved.operation.requestId, 'pending', { ordinary: true })).rejects.toMatchObject({
		code: 'operation-conflict',
	})
	await expect(repository.markUncertain(reserved.operation.requestId, 'pending', { ordinary: true })).rejects.toMatchObject({
		code: 'operation-conflict',
	})
	expect(await readFile(binding.stateFile)).toEqual(before)
})

protocolTest('healthy full-proof worker finalizes authentic Create without changing immutable artifacts', async () => {
	const specBefore = await readFile(expectedClaim.journal!.spec.receipt!.finalFile)
	const unitBefore = await readFile(unitFile())
	await dispatch()
	const result = await runFinalizingCreateOperationWorker(binding, executors())
	expect(result.status).toBe('finalized')
	const operation = await repository.getOperation(requestId)
	expect(operation.state).toBe('completed')
	expect(operation.outcome).toMatchObject({
		result: 'create-finalized',
		initialGeneration: 0,
		initialDefinitionVersion: 1,
		proof: { kind: 'stopped-first-create-ownership' },
	})
	expect(await readFile(unitFile())).toEqual(unitBefore)
	expect(await readFile(expectedClaim.journal!.spec.receipt!.finalFile)).toEqual(specBefore)
	expect((await repository.readFinalizedCreateAuthority(binding))!.receipt.claim.journal).toEqual(expectedClaim.journal)
	await expect(repository.readExistingCreateEffectClaim(requestId, claimId)).rejects.toMatchObject({ code: 'operation-conflict' })
})
