import { createHash } from 'node:crypto'
import { chmod, lstat, mkdir, mkdtemp, readFile, readdir, rename, rm, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { admitPublishedCreateUnit } from './coordination.ts'
import { openJobsRepository } from './repository.ts'
import type { SystemdShowExecutor } from './systemd.ts'
import {
	createPublishedCreateServiceUnitVerifier,
	publishCreateDefinitionSpec,
	publishCreateServiceUnit,
	verifyPublishedCreateServiceUnit,
	type CreateDefinitionSpecReceipt,
	type CreateServiceUnitReceipt,
	type JobServiceUnitInput,
} from './units.ts'

const requestId = '56000000-0000-4000-8000-000000000001'
const claimId = '56000000-0000-4000-8000-000000000002'
const runtime: JobServiceUnitInput['runtime'] = {
	nodeExecutable: '/runtime/node',
	tsxLoader: '/runtime/tsx-loader.mjs',
	internalMain: '/source/jobs/main.ts',
}

type Fixture = {
	root: string
	stateFile: string
	specRoot: string
	unitRoot: string
	repository: Awaited<ReturnType<typeof openJobsRepository>>
	spec: CreateDefinitionSpecReceipt
	unit: CreateServiceUnitReceipt
}

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-owned-unit-admission-'))
	let repository: Awaited<ReturnType<typeof openJobsRepository>> | undefined
	try {
		await chmod(root, 0o700)
		const repositoryRoot = join(root, 'repository')
		const specRoot = join(root, 'private-specs')
		const unitRoot = join(root, 'private-units')
		await mkdir(repositoryRoot, { mode: 0o700 })
		await mkdir(specRoot, { mode: 0o700 })
		await mkdir(unitRoot, { mode: 0o700 })
		const stateFile = join(repositoryRoot, 'state.json')
		repository = await openJobsRepository({ stateFile, initialize: true })
		await repository.create('default', { name: 'owned-unit-worker', command: 'true', cwd: root, env: {}, secretFiles: [] }, requestId)
		await repository.claimCreateEffect(requestId, claimId)
		const spec = await publishCreateDefinitionSpec(repository, specRoot, requestId, claimId)
		const unit = await publishCreateServiceUnit(repository, unitRoot, requestId, claimId, spec, runtime)
		return { root, stateFile, specRoot, unitRoot, repository, spec, unit }
	} catch (error) {
		await repository?.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

async function closeFixture(state: Fixture): Promise<void> {
	await state.repository.close()
	await rm(state.root, { recursive: true, force: true })
}

async function mutateStore(
	state: Fixture,
	mutate: (records: Record<string, Record<string, Record<string, unknown>>>) => void,
): Promise<Buffer> {
	const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
	mutate(records)
	const bytes = Buffer.from(JSON.stringify(records))
	await state.repository.close()
	await writeFile(state.stateFile, bytes, { mode: 0o600 })
	await chmod(state.stateFile, 0o600)
	state.repository = await openJobsRepository({ stateFile: state.stateFile })
	return bytes
}

function systemdOutput(unit: CreateServiceUnitReceipt, options: { loadState?: string; fragmentPath?: string; id?: string } = {}): string {
	return [
		`Id=${options.id ?? unit.unitName}`,
		`LoadState=${options.loadState ?? 'loaded'}`,
		'ActiveState=inactive',
		'SubState=dead',
		`FragmentPath=${options.fragmentPath ?? unit.unitFile}`,
		'InvocationID=0123456789abcdef0123456789abcdef',
		'ControlGroup=/user.slice/user-1000.slice/trowel-job.service',
		'',
	].join('\n')
}

function executorFor(unit: CreateServiceUnitReceipt, stdout = systemdOutput(unit)): SystemdShowExecutor {
	return async (argv) => {
		expect(argv).toEqual(['systemctl', '--user', 'show', '--all', unit.unitName])
		return { exitCode: 0, stdout }
	}
}

async function artifactSnapshot(state: Fixture): Promise<{
	store: Buffer
	spec: Buffer
	unit: Buffer
	entries: string[][]
	identities: Array<{ dev: number; ino: number }>
	digests: string[]
}> {
	const store = await readFile(state.stateFile)
	const spec = await readFile(state.spec.specFile)
	const unit = await readFile(state.unit.unitFile)
	return {
		store,
		spec,
		unit,
		entries: [await readdir(state.specRoot), await readdir(state.unitRoot)],
		identities: [await lstat(state.spec.specFile), await lstat(state.unit.unitFile)].map(({ dev, ino }) => ({ dev, ino })),
		digests: [store, spec, unit].map((bytes) => createHash('sha256').update(bytes).digest('hex')),
	}
}

describe('read-only published Create unit admission', () => {
	test('verifies physical receipts through current JSON and exact private artifacts without writing', async () => {
		const state = await fixture()
		try {
			const before = await artifactSnapshot(state)
			const physical = await verifyPublishedCreateServiceUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime)
			expect(physical).toMatchObject({
				result: 'verified-create-service-unit',
				unitName: state.unit.unitName,
				unitFile: state.unit.unitFile,
				stateFile: state.stateFile,
				storeId: state.unit.storeId,
				jobId: state.unit.jobId,
				requestId,
				claimId,
				specFile: state.spec.specFile,
				specDigest: state.spec.sha256,
				sha256: state.unit.sha256,
				device: state.unit.device,
				inode: state.unit.inode,
				specDevice: state.spec.device,
				specInode: state.spec.inode,
			})
			expect(Object.isFrozen(physical.runtime)).toBe(true)
			expect(await artifactSnapshot(state)).toEqual(before)
		} finally {
			await closeFixture(state)
		}
	})

	test('rechecks physical unit state on every verifier invocation', async () => {
		const state = await fixture()
		try {
			const verifyPhysical = createPublishedCreateServiceUnitVerifier(
				state.repository,
				requestId,
				claimId,
				state.spec,
				state.unit,
				runtime,
			)
			const initial = await verifyPhysical()
			const bytes = await readFile(state.unit.unitFile)
			const replacement = join(state.unitRoot, '.replacement')
			await writeFile(replacement, bytes, { mode: 0o600 })
			await chmod(replacement, 0o600)
			await rename(replacement, state.unit.unitFile)
			expect((await lstat(state.unit.unitFile)).ino).not.toBe(initial.inode)
			await expect(verifyPhysical()).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(state.unit.unitFile)).toEqual(bytes)
		} finally {
			await closeFixture(state)
		}
	})

	test('admits exact loaded USER fragment and retains raw runtime observations', async () => {
		const state = await fixture()
		let other: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			other = await openJobsRepository({ stateFile: state.stateFile })
			const before = await artifactSnapshot(state)
			let queried = false
			const result = await admitPublishedCreateUnit(
				state.repository,
				requestId,
				claimId,
				state.spec,
				state.unit,
				runtime,
				async (argv) => {
					expect(argv).toEqual(['systemctl', '--user', 'show', '--all', state.unit.unitName])
					await expect(other!.getOperation(requestId)).resolves.toMatchObject({ state: 'pending' })
					queried = true
					return { exitCode: 0, stdout: systemdOutput(state.unit) }
				},
			)
			expect(queried).toBe(true)
			expect(result).toMatchObject({
				kind: 'loaded-owned-create-unit',
				loadState: 'loaded',
				activeState: 'inactive',
				subState: 'dead',
				fragmentPath: state.unit.unitFile,
				invocationId: '0123456789abcdef0123456789abcdef',
				controlGroup: '/user.slice/user-1000.slice/trowel-job.service',
				physical: {
					result: 'verified-create-service-unit',
					unitName: state.unit.unitName,
					unitFile: state.unit.unitFile,
					requestId,
					claimId,
					sha256: state.unit.sha256,
					device: state.unit.device,
					inode: state.unit.inode,
					specDevice: state.spec.device,
					specInode: state.spec.inode,
				},
			})
			expect(Object.isFrozen(result)).toBe(true)
			expect(Object.isFrozen(result.physical)).toBe(true)
			expect(Object.isFrozen(result.physical.runtime)).toBe(true)
			expect(result.physical.runtime).not.toBe(state.unit.runtime)
			expect(await artifactSnapshot(state)).toEqual(before)
		} finally {
			await other?.close()
			await closeFixture(state)
		}
	})

	test('snapshots caller-owned receipts and runtime before USER readback', async () => {
		const state = await fixture()
		try {
			const suppliedSpec = { ...state.spec }
			const suppliedUnit = { ...state.unit, runtime: { ...state.unit.runtime } }
			const suppliedRuntime = { ...runtime }
			const admission = admitPublishedCreateUnit(
				state.repository,
				requestId,
				claimId,
				suppliedSpec,
				suppliedUnit,
				suppliedRuntime,
				executorFor(state.unit),
			)
			suppliedSpec.sha256 = 'a'.repeat(64)
			suppliedUnit.sha256 = 'b'.repeat(64)
			suppliedUnit.runtime.nodeExecutable = '/runtime/mutated'
			suppliedRuntime.tsxLoader = '/runtime/mutated-loader.mjs'
			const result = await admission
			expect(result.physical.runtime).toEqual(runtime)
			expect(Object.isFrozen(result.physical.runtime)).toBe(true)
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects not-found, unknown load state, foreign fragment and manager errors', async () => {
		const state = await fixture()
		try {
			for (const stdout of [
				systemdOutput(state.unit, { loadState: 'not-found', fragmentPath: '' }),
				systemdOutput(state.unit, { loadState: 'future-load' }),
				systemdOutput(state.unit, { fragmentPath: `${state.unit.unitFile}.foreign` }),
				systemdOutput(state.unit, { id: 'trowel-job-foreign.service' }),
			])
				await expect(
					admitPublishedCreateUnit(
						state.repository,
						requestId,
						claimId,
						state.spec,
						state.unit,
						runtime,
						executorFor(state.unit, stdout),
					),
				).rejects.toMatchObject({
					code: 'operation-conflict',
				})
			await expect(
				admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, async () => {
					throw new Error('injected readback failure')
				}),
			).rejects.toMatchObject({ code: 'operation-conflict' })
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects forged receipt bindings and same-byte replacement inodes before manager query', async () => {
		const state = await fixture()
		try {
			let queries = 0
			const executor: SystemdShowExecutor = async () => {
				queries += 1
				return { exitCode: 0, stdout: systemdOutput(state.unit) }
			}
			for (const unit of [
				{ ...state.unit, storeId: '56000000-0000-4000-8000-000000000099' },
				{ ...state.unit, jobId: '56000000-0000-4000-8000-000000000099' },
				{ ...state.unit, requestId: '56000000-0000-4000-8000-000000000003' },
				{ ...state.unit, claimId: '56000000-0000-4000-8000-000000000004' },
				{ ...state.unit, runtime: { ...runtime, nodeExecutable: '/runtime/foreign' } },
				{ ...state.unit, sha256: 'a'.repeat(64) },
				{ ...state.unit, device: state.unit.device + 1 },
				{ ...state.unit, inode: state.unit.inode + 1 },
			])
				await expect(
					admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, unit, runtime, executor),
				).rejects.toMatchObject({ code: 'operation-conflict' })
			for (const spec of [
				{ ...state.spec, storeId: '56000000-0000-4000-8000-000000000099' },
				{ ...state.spec, jobId: '56000000-0000-4000-8000-000000000099' },
				{ ...state.spec, requestId: '56000000-0000-4000-8000-000000000003' },
				{ ...state.spec, claimId: '56000000-0000-4000-8000-000000000004' },
				{ ...state.spec, sha256: 'b'.repeat(64) },
				{ ...state.spec, device: state.spec.device + 1 },
				{ ...state.spec, inode: state.spec.inode + 1 },
			])
				await expect(
					admitPublishedCreateUnit(state.repository, requestId, claimId, spec, state.unit, runtime, executor),
				).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(queries).toBe(0)

			const bytes = await readFile(state.unit.unitFile)
			const original = await lstat(state.unit.unitFile)
			const replacement = join(state.unitRoot, '.replacement')
			await writeFile(replacement, bytes, { mode: 0o600 })
			await chmod(replacement, 0o600)
			await rename(replacement, state.unit.unitFile)
			expect((await lstat(state.unit.unitFile)).ino).not.toBe(original.ino)
			await expect(
				admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, executor),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(queries).toBe(0)
			expect(await readFile(state.unit.unitFile)).toEqual(bytes)
		} finally {
			await closeFixture(state)
		}
	})

	test('schema-refuses malformed unit receipt inputs before repository reads or manager query', async () => {
		const state = await fixture()
		try {
			const before = await artifactSnapshot(state)
			let queries = 0
			const executor: SystemdShowExecutor = async () => {
				queries += 1
				return { exitCode: 0, stdout: systemdOutput(state.unit) }
			}
			for (const unitReceipt of [null, undefined, [], { ...state.unit, runtime: undefined }]) {
				await expect(
					Reflect.apply(admitPublishedCreateUnit, undefined, [
						state.repository,
						requestId,
						claimId,
						state.spec,
						unitReceipt,
						runtime,
						executor,
					]),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(queries).toBe(0)
				expect(await artifactSnapshot(state)).toEqual(before)
			}
		} finally {
			await closeFixture(state)
		}
	})

	test('requires an existing exact digest-valid claim and blocks every pending competing mutation without writes', async () => {
		for (const kind of ['edit', 'delete', 'start', 'stop'] as const) {
			const state = await fixture()
			try {
				await mutateStore(state, (records) => {
					const operation = records.trowelJobOperation![requestId]!
					const jobId = operation.jobId as string
					const storeId = operation.storeId as string
					const definition = {
						name: 'owned-unit-worker',
						command: 'true',
						cwd: state.root,
						env: {},
						secretFiles: [],
					}
					const competingId = `57000000-0000-4000-8000-00000000000${['edit', 'delete', 'start', 'stop'].indexOf(kind) + 1}`
					records.trowelJobOperation![competingId] = {
						...operation,
						requestId: competingId,
						storeId,
						jobId,
						generation: 0,
						state: 'pending',
						outcome: null,
						payload:
							kind === 'edit'
								? { version: 1, kind, jobId, expectedDefinitionVersion: 1, expectedGeneration: 0, definition }
								: { version: 1, kind, jobId, expectedDefinitionVersion: 1, expectedGeneration: 0 },
					}
				})
				const beforeStore = await readFile(state.stateFile)
				const specBytes = await readFile(state.spec.specFile)
				const unitBytes = await readFile(state.unit.unitFile)
				let queries = 0
				const executor: SystemdShowExecutor = async () => {
					queries += 1
					return { exitCode: 0, stdout: systemdOutput(state.unit) }
				}
				const configuredUmask = process.umask()
				process.umask(configuredUmask & 0o077)
				try {
					await expect(
						admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, executor),
					).rejects.toMatchObject({ code: 'operation-conflict' })
				} finally {
					process.umask(configuredUmask)
				}
				expect(queries).toBe(0)
				expect(await readFile(state.stateFile)).toEqual(beforeStore)
				expect(await readFile(state.spec.specFile)).toEqual(specBytes)
				expect(await readFile(state.unit.unitFile)).toEqual(unitBytes)
			} finally {
				await closeFixture(state)
			}
		}

		const state = await fixture()
		try {
			const before = await mutateStore(state, (records) => {
				const outcome = records.trowelJobOperation![requestId]!.outcome as Record<string, unknown>
				outcome.payloadDigest = 'f'.repeat(64)
			})
			const specBytes = await readFile(state.spec.specFile)
			const unitBytes = await readFile(state.unit.unitFile)
			await expect(
				verifyPublishedCreateServiceUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime),
			).rejects.toMatchObject({ code: 'store-corrupt' })
			expect(await readFile(state.stateFile)).toEqual(before)
			expect(await readFile(state.spec.specFile)).toEqual(specBytes)
			expect(await readFile(state.unit.unitFile)).toEqual(unitBytes)
		} finally {
			await closeFixture(state)
		}
	})

	test('refuses an unclaimed operation without claiming or changing saved artifacts', async () => {
		const state = await fixture()
		try {
			const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
			records.trowelJobOperation![requestId]!.outcome = null
			const unclaimed = Buffer.from(JSON.stringify(records))
			await writeFile(state.stateFile, unclaimed, { mode: 0o600 })
			await chmod(state.stateFile, 0o600)
			await expect(
				admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, executorFor(state.unit)),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(state.stateFile)).toEqual(unclaimed)
			expect(await readdir(state.specRoot)).toEqual([state.spec.specFile.split('/').at(-1)])
			expect(await readdir(state.unitRoot)).toEqual([state.unit.unitName])
		} finally {
			await closeFixture(state)
		}
	})

	test('rechecks a stale job after the awaited manager query', async () => {
		const state = await fixture()
		try {
			const before = await artifactSnapshot(state)
			let queried = false
			const executor: SystemdShowExecutor = async () => {
				queried = true
				const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<
					string,
					Record<string, Record<string, unknown>>
				>
				const operation = records.trowelJobOperation![requestId]!
				operation.state = 'completed'
				operation.outcome = { result: 'completed' }
				records.trowelJob![state.unit.jobId]!.generation = 1
				await writeFile(state.stateFile, JSON.stringify(records), { mode: 0o600 })
				await chmod(state.stateFile, 0o600)
				return { exitCode: 0, stdout: systemdOutput(state.unit) }
			}
			await expect(
				admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, executor),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(queried).toBe(true)
			expect(JSON.parse(await readFile(state.stateFile, 'utf8')).trowelJob[state.unit.jobId].generation).toBe(1)
			expect((await readdir(state.unitRoot)).sort()).toEqual([state.unit.unitName])
			expect(await readFile(state.spec.specFile)).toEqual(before.spec)
			expect(await readFile(state.unit.unitFile)).toEqual(before.unit)
		} finally {
			await closeFixture(state)
		}
	})
	test('rechecks a changed durable claim after the awaited USER query without restoring it', async () => {
		const state = await fixture()
		try {
			let queried = false
			let foreign = Buffer.alloc(0)
			const executor: SystemdShowExecutor = async () => {
				queried = true
				const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<
					string,
					Record<string, Record<string, unknown>>
				>
				const outcome = records.trowelJobOperation![requestId]!.outcome as Record<string, unknown>
				outcome.phase = 'publishing'
				foreign = Buffer.from(JSON.stringify(records))
				await writeFile(state.stateFile, foreign, { mode: 0o600 })
				await chmod(state.stateFile, 0o600)
				return { exitCode: 0, stdout: systemdOutput(state.unit) }
			}
			await expect(
				admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, executor),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(queried).toBe(true)
			expect(await readFile(state.stateFile)).toEqual(foreign)
			expect(JSON.parse(foreign.toString('utf8')).trowelJobOperation[requestId].outcome.phase).toBe('publishing')
		} finally {
			await closeFixture(state)
		}
	})

	test('rechecks a same-byte unit replacement made while awaiting the manager query', async () => {
		const state = await fixture()
		try {
			const beforeStore = await readFile(state.stateFile)
			const bytes = await readFile(state.unit.unitFile)
			let queried = false
			const executor: SystemdShowExecutor = async () => {
				queried = true
				const replacement = join(state.unitRoot, '.replacement')
				await writeFile(replacement, bytes, { mode: 0o600 })
				await chmod(replacement, 0o600)
				await rename(replacement, state.unit.unitFile)
				return { exitCode: 0, stdout: systemdOutput(state.unit) }
			}
			await expect(
				admitPublishedCreateUnit(state.repository, requestId, claimId, state.spec, state.unit, runtime, executor),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(queried).toBe(true)
			expect(await readFile(state.stateFile)).toEqual(beforeStore)
			expect(await readFile(state.unit.unitFile)).toEqual(bytes)
			expect((await lstat(state.unit.unitFile)).ino).not.toBe(state.unit.inode)
		} finally {
			await closeFixture(state)
		}
	})

	test('refuses missing spec or unit artifacts without repairing them', async () => {
		for (const missing of ['spec', 'unit'] as const) {
			const state = await fixture()
			try {
				const beforeStore = await readFile(state.stateFile)
				const beforeSpec = await readFile(state.spec.specFile)
				const beforeUnit = await readFile(state.unit.unitFile)
				if (missing === 'spec') await unlink(state.spec.specFile)
				else await unlink(state.unit.unitFile)
				await expect(
					admitPublishedCreateUnit(
						state.repository,
						requestId,
						claimId,
						state.spec,
						state.unit,
						runtime,
						executorFor(state.unit),
					),
				).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				expect(await readFile(state.stateFile)).toEqual(beforeStore)
				expect(await readdir(state.specRoot)).toEqual(missing === 'spec' ? [] : [state.spec.specFile.split('/').at(-1)])
				expect(await readdir(state.unitRoot)).toEqual(missing === 'unit' ? [] : [state.unit.unitName])
				if (missing === 'unit') expect(await readFile(state.spec.specFile)).toEqual(beforeSpec)
				if (missing === 'spec') expect(await readFile(state.unit.unitFile)).toEqual(beforeUnit)
			} finally {
				await closeFixture(state)
			}
		}
	})
})
