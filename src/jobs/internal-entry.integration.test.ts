import { spawnSync } from 'node:child_process'
import { lstat, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir, userInfo } from 'node:os'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

import { beforeEach, describe, expect, onTestFinished, test } from 'vitest'

import { executeDirectJobsOperation, parseJobsOperation, runJobsOperation, type JobsOperationExecutors } from './main.ts'
import { type CreateDispatchBinding, type CreateEffectClaim, type OperationPayload } from './models.ts'
import { dispatchPreparedCreate } from './operations.ts'
import { openJobsRepository, type JobsRepository } from './repository.ts'
import { jobSystemdUnitName, operationSystemdUnitName } from './systemd.ts'
import { publishJournaledCreateArtifacts } from './units.ts'

const requestId = 'c1000000-0000-4000-8000-000000000001'
const claimId = 'c1000000-0000-4000-8000-000000000002'
const attemptId = 'c1000000-0000-4000-8000-000000000003'
const workerClaimId = 'c1000000-0000-4000-8000-000000000004'
const runtime = {
	nodeExecutable: process.execPath,
	tsxLoader: fileURLToPath(import.meta.resolve('tsx/esm')),
	internalMain: fileURLToPath(new URL('./main.ts', import.meta.url)),
}
const mainPath = runtime.internalMain
const tsxPath = runtime.tsxLoader

type EntryResources = {
	layout: string
	pending: Promise<unknown>[]
	repositories: JobsRepository[]
}

function retain<T>(resources: EntryResources, promise: Promise<T>): Promise<T> {
	resources.pending.push(promise)
	void promise.catch(() => undefined)
	return promise
}

function registerResources(): EntryResources {
	const resources: EntryResources = { layout: '', pending: [], repositories: [] }
	const originalUmask = process.umask(0o077)
	onTestFinished(async () => {
		await Promise.allSettled(resources.pending)
		for (const repository of resources.repositories) await repository.close()
		if (resources.layout) await rm(resources.layout, { recursive: true, force: true })
		process.umask(originalUmask)
	})
	return resources
}

async function privateRoot(resources: EntryResources): Promise<void> {
	resources.layout = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-internal-entry-'))
}

function operationArgv(
	binding: Pick<CreateDispatchBinding, 'stateFile' | 'storeId' | 'requestId' | 'claimId' | 'attemptId' | 'workerClaimId'>,
): string[] {
	return [
		'operation',
		'run',
		'--state-file',
		binding.stateFile,
		'--store-id',
		binding.storeId,
		'--request-id',
		binding.requestId,
		'--claim-id',
		binding.claimId,
		'--attempt-id',
		binding.attemptId,
		'--worker-claim-id',
		binding.workerClaimId,
	]
}

function fixedInput(stateFile: string) {
	return { stateFile, storeId: requestId, requestId, claimId, attemptId, workerClaimId }
}

function systemdProperties(id: string, loadState: string, fragmentPath: string): string {
	return [
		`Id=${id}`,
		`LoadState=${loadState}`,
		'ActiveState=inactive',
		'SubState=dead',
		`FragmentPath=${fragmentPath}`,
		'InvocationID=',
		'ControlGroup=',
		'',
	].join('\n')
}

async function preparedOperation(resources: EntryResources): Promise<{
	repository: JobsRepository
	binding: CreateDispatchBinding
	claim: CreateEffectClaim
	payload: Extract<OperationPayload, { kind: 'create' }>
}> {
	const root = resources.layout
	const stateFile = join(root, 'state.json')
	const privateSpecRoot = join(root, 'specs')
	const privateUnitRoot = join(root, 'units')
	await mkdir(privateSpecRoot, { mode: 0o700 })
	await mkdir(privateUnitRoot, { mode: 0o700 })
	const repository = await openJobsRepository({ stateFile, initialize: true })
	resources.repositories.push(repository)
	const created = await repository.create(
		'default',
		{ name: 'entry-job', command: 'true', cwd: root, env: {}, secretFiles: [] },
		requestId,
	)
	await publishJournaledCreateArtifacts(repository, { requestId, claimId, privateSpecRoot, privateUnitRoot, runtime })
	const claim = (await repository.readExistingCreateEffectClaim(requestId, claimId)).claim
	const binding: CreateDispatchBinding = {
		stateFile,
		storeId: repository.identity.storeId,
		jobId: created.job.id,
		requestId,
		claimId,
		payloadDigest: claim.payloadDigest,
		privateSpecRoot,
		privateUnitRoot,
		runtime,
		attemptId,
		workerClaimId,
	}
	return { repository, binding, claim, payload: created.operation.payload as Extract<OperationPayload, { kind: 'create' }> }
}

const preparedSystemd = (binding: CreateDispatchBinding) => async (argv: readonly string[]) => {
	const unit = argv.at(-1)
	if (unit === operationSystemdUnitName(binding.requestId)) return { exitCode: 0, stdout: systemdProperties(unit, 'not-found', '') }
	return {
		exitCode: 0,
		stdout: systemdProperties(
			jobSystemdUnitName(binding.jobId),
			'loaded',
			join(binding.privateUnitRoot, jobSystemdUnitName(binding.jobId)),
		),
	}
}

function runNode(arguments_: string[], cwd: string): ReturnType<typeof spawnSync> {
	return spawnSync(process.execPath, arguments_, {
		cwd,
		env: { PATH: `${dirname(process.execPath)}:/usr/bin:/bin`, TMPDIR: process.env.TMPDIR ?? tmpdir() },
		encoding: 'utf8',
		timeout: 5_000,
		maxBuffer: 256 * 1024,
	})
}

async function assertTrustedFixtureAbsent(): Promise<void> {
	await expect(lstat('/etc/trowel-fixture/expectation.json')).rejects.toMatchObject({ code: 'ENOENT' })
	await expect(lstat('/run/trowel-fixture/identity.json')).rejects.toMatchObject({ code: 'ENOENT' })
}

describe('fixed jobs internal application entry', () => {
	test('imports actual Node/tsx main inertly with valid operation arguments and unchanged umask/files', async () => {
		const resources = registerResources()
		await retain(
			resources,
			(async () => {
				await privateRoot(resources)
				const argv = operationArgv(fixedInput(join(resources.layout, 'state.json')))
				const script = [
					`process.argv = [process.execPath, ${JSON.stringify(join(resources.layout, 'importer.ts'))}, ...${JSON.stringify(argv)}]`,
					`process.umask(0o027); const before = process.umask()`,
					`await import(${JSON.stringify(mainPath)})`,
					`process.stdout.write(JSON.stringify({ before, after: process.umask() }))`,
				].join(';')
				const result = runNode(['--import', tsxPath, '--input-type=module', '-e', script], resources.layout)
				if (result.error) throw result.error
				expect(result.status).toBe(0)
				expect(result.stderr.toString()).toBe('')
				expect(JSON.parse(result.stdout.toString())).toEqual({ before: 0o027, after: 0o027 })
				expect(await readdir(resources.layout)).toEqual([])
			})(),
		)
	})

	test('Commander admits only fixed options and canonical UUIDv4 bindings without normalizing the state path', () => {
		const input = fixedInput('/literal/../state.json')
		const valid = operationArgv(input)
		expect(parseJobsOperation(valid)).toEqual(input)
		for (const invalid of [
			[...valid, '--other', 'value'],
			[...valid, 'extra'],
			[...valid.slice(0, 4), '--state-file', '/second/state.json', ...valid.slice(4)],
			operationArgv({ ...input, claimId: claimId.toUpperCase() }),
			operationArgv({ ...input, workerClaimId: 'c1000000-0000-3000-8000-000000000004' }),
			['operation', 'start', ...valid.slice(2)],
			['operation', 'run', '--state-file', '/state.json'],
			...['job', 'admit', 'qualify-shutdown', 'finish', 'start', 'stop', 'edit', 'delete'].map((verb) => [
				verb,
				'run',
				...valid.slice(2),
			]),
		])
			expect(() => parseJobsOperation(invalid)).toThrowError(expect.objectContaining({ code: 'operation-conflict' }))
	})

	test('invalid fixed arguments and absent typed executors refuse before opening a store', async () => {
		const resources = registerResources()
		await retain(
			resources,
			(async () => {
				await privateRoot(resources)
				const argv = operationArgv(fixedInput(join(resources.layout, 'state.json')))
				let calls = 0
				const unexpected = async () => {
					calls += 1
					throw new Error('unexpected executor')
				}
				await expect(
					runJobsOperation([...argv, '--unknown', 'private-value'], {
						reload: unexpected,
						show: unexpected,
						managers: unexpected,
					}),
				).rejects.toMatchObject({ code: 'operation-conflict', message: 'Invalid fixed jobs operation command.' })
				await expect(runJobsOperation(argv, {} as JobsOperationExecutors)).rejects.toMatchObject({
					code: 'operation-conflict',
					message: 'Internal Create operation requires explicit typed OS-boundary executors.',
				})
				expect(calls).toBe(0)
				expect(await readdir(resources.layout)).toEqual([])
			})(),
		)
	})

	test('rejects a missing trusted physical fixture with zero actual executor attempts or file effects', async () => {
		const resources = registerResources()
		await retain(
			resources,
			(async () => {
				await privateRoot(resources)
				await assertTrustedFixtureAbsent()
				const marker = join(resources.layout, 'physical-executor-called')
				let calls = 0
				await expect(
					executeDirectJobsOperation(
						operationArgv(fixedInput(join(resources.layout, 'state.json'))),
						{
							machineId: (await readFile('/etc/machine-id', 'utf8')).trim(),
							bootId: (await readFile('/proc/sys/kernel/random/boot_id', 'utf8')).trim(),
							uid: userInfo().uid,
						},
						async () => {
							calls += 1
							await writeFile(marker, 'executed', { mode: 0o600 })
							return { exitCode: 0, stdout: 'running\n', stderr: '' }
						},
					),
				).rejects.toMatchObject({
					name: 'JobsError',
					code: 'operation-conflict',
					message: 'Required fixture path is missing or unreadable.',
				})
				expect(calls).toBe(0)
				await expect(lstat(marker)).rejects.toMatchObject({ code: 'ENOENT' })
				expect(await readdir(resources.layout)).toEqual([])
			})(),
		)
	})

	test('actual captured Node/tsx direct invocation refuses before store changes with redacted nonzero failure', async () => {
		const resources = registerResources()
		await retain(
			resources,
			(async () => {
				await privateRoot(resources)
				await assertTrustedFixtureAbsent()
				const result = runNode(
					['--import', tsxPath, mainPath, ...operationArgv(fixedInput(join(resources.layout, 'state.json')))],
					resources.layout,
				)
				if (result.error) throw result.error
				expect(result.status).toBe(1)
				expect(result.stdout.toString()).toBe('')
				expect(result.stderr.toString()).toBe('trowel-jobs-internal refused: operation-conflict\n')
				expect(await readdir(resources.layout)).toEqual([])
			})(),
		)
	})

	describe('fresh durable prepared Create binding', () => {
		let resources: EntryResources
		let prepared: Awaited<ReturnType<typeof preparedOperation>>
		beforeEach(async () => {
			resources = registerResources()
			await retain(
				resources,
				(async () => {
					await privateRoot(resources)
					prepared = await preparedOperation(resources)
					const { repository, binding, claim, payload } = prepared
					await dispatchPreparedCreate(
						repository,
						{ binding, expectedClaim: claim, payload },
						{
							managers: async () => ({ exitCode: 0, stdout: 'running\n' }),
							show: preparedSystemd(binding),
							launch: async () => ({ exitCode: 0 }),
						},
					)
				})(),
			)
		}, 10_000)

		test('routes fixed action through the real durable Create worker and detached typed OS boundary', async () => {
			await retain(
				resources,
				(async () => {
					const { repository, binding } = prepared
					const calls: string[][] = []
					const show = preparedSystemd(binding)
					const executors: JobsOperationExecutors = {
						managers: async (argv) => {
							calls.push([...argv])
							return { exitCode: 0, stdout: 'running\n' }
						},
						show: async (argv) => {
							calls.push([...argv])
							return await show(argv)
						},
						reload: async (argv) => {
							calls.push([...argv])
							return { exitCode: 0 }
						},
					}
					const operation = runJobsOperation(operationArgv(binding), executors)
					Object.assign(executors, { managers: undefined, show: undefined, reload: undefined })
					const result = await operation
					expect(result).toMatchObject({
						status: 'reloaded',
						claim: { phase: 'reloaded', workerDispatch: { binding, worker: 'reloaded' } },
					})
					expect(calls).toEqual([
						['systemctl', '--system', 'show', '--property=SystemState', '--value'],
						['systemctl', '--user', 'show', '--property=SystemState', '--value'],
						['systemctl', '--user', 'daemon-reload'],
						['systemctl', '--user', 'show', '--all', jobSystemdUnitName(binding.jobId)],
					])
					expect(await repository.getOperation(requestId)).toMatchObject({ state: 'pending', outcome: { phase: 'reloaded' } })
					expect(await repository.show('default', 'entry-job')).toMatchObject({ eligible: false, isEligible: false })
				})(),
			)
		})

		test.each([
			['storeId', 'store-foreign'],
			['attemptId', 'operation-conflict'],
			['workerClaimId', 'operation-conflict'],
		] as const)('refuses mismatched persisted %s before OS effects or durable writes', async (field, code) => {
			await retain(
				resources,
				(async () => {
					const { binding } = prepared
					const before = await readFile(binding.stateFile, 'utf8')
					let calls = 0
					const unexpected = async () => {
						calls += 1
						throw new Error('unexpected executor')
					}
					await expect(
						runJobsOperation(operationArgv({ ...binding, [field]: 'c1000000-0000-4000-8000-000000000099' }), {
							reload: unexpected,
							show: unexpected,
							managers: unexpected,
						}),
					).rejects.toMatchObject({ code })
					expect(calls).toBe(0)
					expect(await readFile(binding.stateFile, 'utf8')).toBe(before)
				})(),
			)
		})
	})
})
