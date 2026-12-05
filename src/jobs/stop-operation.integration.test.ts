import { createHash, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, writeFile, rm, readFile, chmod, symlink, rename, lstat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import {
	readStopCommandControl,
	validateStopCommandResponse,
	validateOperationOutcome,
	validateJobsRecord,
	jobOperationSchema,
} from './models.ts'
import { dispatchReservedStop, type StopCommandExecutors } from './operations.ts'
import { openJobsRepository, type JobsRepository } from './repository.ts'
import { jobSystemdUnitName } from './systemd.ts'
import { publishJournaledCreateArtifacts, renderJobServiceUnit } from './units.ts'

function canonical(value: unknown): string {
	if (value === null || typeof value !== 'object') return JSON.stringify(value)
	if (Array.isArray(value)) return `[${value.map(canonical).join(',')}]`
	return `{${Object.entries(value)
		.sort(([a], [b]) => a.localeCompare(b))
		.map(([key, child]) => `${JSON.stringify(key)}:${canonical(child)}`)
		.join(',')}}`
}

const runtime = { nodeExecutable: '/runtime/node', tsxLoader: '/runtime/loader.mjs', internalMain: '/runtime/main.ts' }
let repositories: JobsRepository[]
let work: Promise<unknown>[]
let roots: string[]

function tracked<T>(promise: Promise<T>): Promise<T> {
	work.push(promise)
	void promise.catch(() => undefined)
	return promise
}

async function storeFixture() {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-stop-sol-'))
	roots.push(root)
	const stateFile = join(root, 'state.json')
	const repo = await openJobsRepository({ stateFile, initialize: true })
	repositories.push(repo)
	const createId = randomUUID()
	const created = await repo.create('default', { name: 'stop-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }, createId)
	const specRoot = join(root, 'specs')
	const unitRoot = join(root, 'units')
	await mkdir(specRoot, { mode: 0o700 })
	await mkdir(unitRoot, { mode: 0o700 })
	return { root, stateFile, repo, createId, created, specRoot, unitRoot }
}

async function unclaimedFixture() {
	const state = await storeFixture()
	const { repo, created, stateFile, createId, specRoot, unitRoot } = state
	const specFile = join(specRoot, `create-${created.job.id}-${createId}.json`)
	const spec = {
		version: 1,
		storeId: repo.identity.storeId,
		stateFile,
		jobId: created.job.id,
		namespace: 'default',
		requestId: createId,
		claim: {
			result: 'create-effect-claim',
			requestId: createId,
			claimId: randomUUID(),
			phase: 'claimed',
			payloadDigest: createHash('sha256').update(canonical(created.operation.payload)).digest('hex'),
		},
		initialDefinitionVersion: 1,
		initialGeneration: 0,
		definition: created.operation.payload.kind === 'create' ? created.operation.payload.definition : null,
	}
	const bytes = Buffer.from(JSON.stringify(spec))
	await writeFile(specFile, bytes, { flag: 'wx', mode: 0o600 })
	const rendered = renderJobServiceUnit({
		storeId: repo.identity.storeId,
		stateFile,
		jobId: created.job.id,
		privateSpecPath: specFile,
		specDigest: createHash('sha256').update(bytes).digest('hex'),
		runtime,
	})
	const unitFile = join(unitRoot, rendered.unitName)
	await writeFile(unitFile, rendered.contents, { flag: 'wx', mode: 0o600 })
	const reserved = await repo.reserveControl('default', created.job.id, 'stop', { definitionVersion: 1, generation: 0 }, randomUUID())
	return { ...state, input: { operation: reserved.operation, unitFile, runtime }, spec, specFile }
}

function countedExecutors(unitFile: string, jobId: string) {
	const calls: { kind: string; argv: readonly string[] }[] = []
	const unitName = jobSystemdUnitName(jobId)
	const executors: StopCommandExecutors = {
		stop: async (argv) => {
			calls.push({ kind: 'stop', argv })
			return { exitCode: 0 }
		},
		managers: async (argv) => {
			calls.push({ kind: 'managers', argv })
			return { exitCode: 0, stdout: 'running\n' }
		},
		show: async (argv) => {
			calls.push({ kind: 'show', argv })
			return {
				exitCode: 0,
				stdout: `Id=${unitName}\nLoadState=loaded\nActiveState=inactive\nSubState=dead\nFragmentPath=${unitFile}\nInvocationID=\nControlGroup=\n`,
			}
		},
	}
	return { calls, executors }
}

beforeEach(() => {
	repositories = []
	work = []
	roots = []
})
afterEach(async ({ task }) => {
	await Promise.allSettled(work)
	const closed = await Promise.allSettled(repositories.map((repo) => repo.close()))
	if (closed.some((result) => result.status === 'rejected')) throw new Error('Stop fixture repository ownership did not drain.')
	if (task.result?.state === 'fail') {
		for (const root of roots) process.stderr.write(`Retained Stop refusal fixture: ${root}\n`)
		return
	}
	await Promise.all(roots.map((root) => rm(root, { recursive: true, force: true })))
}, 10000)

function forgedStopControl(
	state: Awaited<ReturnType<typeof storeFixture>>,
	operation: Awaited<ReturnType<JobsRepository['getOperation']>>,
) {
	const control = readStopCommandControl(
		validateOperationOutcome({
			result: 'stop-command-control',
			status: 'started',
			requestId: operation.requestId,
			attemptId: randomUUID(),
			storeId: operation.storeId,
			jobId: state.created.job.id,
			stateFile: state.stateFile,
			definitionVersion: state.created.job.definitionVersion,
			generation: operation.generation ?? state.created.job.generation + 1,
			physical: {
				unitFile: join(state.unitRoot, jobSystemdUnitName(state.created.job.id)),
				specFile: join(state.specRoot, `create-${state.created.job.id}-${state.createId}.json`),
				unitDigest: 'a'.repeat(64),
				specDigest: 'b'.repeat(64),
				unitDevice: 0,
				unitInode: 1,
				specDevice: 0,
				specInode: 2,
			},
		}),
	)
	if (!control) throw new Error('Forged Stop refusal input must pass the public control schema.')
	return control
}

async function expectUnchangedStopStore(
	state: Awaited<ReturnType<typeof storeFixture>>,
	operation: Awaited<ReturnType<JobsRepository['getOperation']>>,
	before: Buffer,
) {
	expect(await state.repo.getOperation(operation.requestId)).toEqual(operation)
	expect(readStopCommandControl((await state.repo.getOperation(operation.requestId)).outcome)).toBeNull()
	expect(await readFile(state.stateFile)).toEqual(before)
	await state.repo.close()
	const reopened = await openJobsRepository({ stateFile: state.stateFile })
	repositories.push(reopened)
	expect(await reopened.getOperation(operation.requestId)).toEqual(operation)
	expect(await reopened.getOperation(state.createId)).toEqual(state.created.operation)
	expect(await reopened.show('default', state.created.job.id)).toMatchObject({
		eligible: false,
		generation: 1,
		definitionVersion: 1,
	})
	expect(await readFile(state.stateFile)).toEqual(before)
}

describe('reserved Stop remains pending through generic operation transitions', () => {
	let state: Awaited<ReturnType<typeof storeFixture>>
	let operation: Awaited<ReturnType<JobsRepository['getOperation']>>
	beforeEach(async () => {
		await tracked(
			(async () => {
				state = await storeFixture()
				operation = (
					await state.repo.reserveControl(
						'default',
						state.created.job.id,
						'stop',
						{ definitionVersion: 1, generation: 0 },
						randomUUID(),
					)
				).operation
			})(),
		)
	}, 10000)

	for (const method of ['markCompleted', 'markUncertain'] as const) {
		test(
			`${method} rejects an ordinary outcome for a reserved Stop without changing durable state`,
			() =>
				tracked(
					(async () => {
						const before = await readFile(state.stateFile)
						const transition =
							method === 'markCompleted'
								? state.repo.markCompleted(operation.requestId, 'pending', { result: 'ordinary-operation-outcome' })
								: state.repo.markUncertain(operation.requestId, 'pending', { result: 'ordinary-uncertainty-outcome' })
						await expect(transition).rejects.toMatchObject({ code: 'operation-conflict' })
						await expectUnchangedStopStore(state, operation, before)
					})(),
				),
			5000,
		)
	}
})

describe('public Stop helpers refuse caller-authored evidence', () => {
	let state: Awaited<ReturnType<typeof storeFixture>>
	let operation: Awaited<ReturnType<JobsRepository['getOperation']>>
	beforeEach(async () => {
		await tracked(
			(async () => {
				state = await storeFixture()
				operation = (await state.repo.reserveControl('default', state.created.job.id, 'stop', state.created.job, randomUUID()))
					.operation
			})(),
		)
	}, 10000)

	test(
		'public beginStopCommand refuses schema-valid fabricated physical evidence without a write',
		() =>
			tracked(
				(async () => {
					const before = await readFile(state.stateFile)
					const prior = forgedStopControl(state, operation)
					const [attempt] = await Promise.allSettled([state.repo.beginStopCommand(operation, prior.physical)])
					expect(attempt, state.stateFile).toMatchObject({ status: 'rejected', reason: { code: 'operation-conflict' } })
					await expectUnchangedStopStore(state, operation, before)
				})(),
			),
		5000,
	)

	for (const status of ['unknown', 'responded'] as const) {
		test(
			`public recordStopCommand refuses standalone forged ${status} evidence without a write`,
			() =>
				tracked(
					(async () => {
						const before = await readFile(state.stateFile)
						const prior = forgedStopControl(state, operation)
						const outcome = status === 'responded' ? { ...prior, status, response: { exitCode: 0 } } : { ...prior, status }
						expect(readStopCommandControl(outcome)).toEqual(outcome)
						await expect(state.repo.recordStopCommand(operation, prior, outcome)).rejects.toMatchObject({
							code: 'operation-conflict',
							message:
								'Stop command evidence mutation is disabled until publication-owner Create completion and an ownership-admitted dispatcher are available.',
						})
						await expectUnchangedStopStore(state, operation, before)
					})(),
				),
			5000,
		)
	}

	for (const target of ['stop', 'create'] as const) {
		for (const method of ['markCompleted', 'markUncertain'] as const) {
			for (const status of ['started', 'unknown', 'responded'] as const) {
				test(
					`public ${method} refuses forged ${status} Stop control on ${target} without a write`,
					() =>
						tracked(
							(async () => {
								const current = target === 'stop' ? operation : state.created.operation
								const prior = forgedStopControl(state, current)
								const outcome =
									status === 'responded' ? { ...prior, status, response: { exitCode: 0 } } : { ...prior, status }
								expect(readStopCommandControl(outcome)).toEqual(outcome)
								const before = await readFile(state.stateFile)
								const [attempt] = await Promise.allSettled([state.repo[method](current.requestId, 'pending', outcome)])
								expect(attempt, state.stateFile).toMatchObject({
									status: 'rejected',
									reason: { code: 'operation-conflict' },
								})
								await expectUnchangedStopStore(state, current, before)
							})(),
						),
					5000,
				)
			}
		}
	}
})

describe('Stop refuses unclaimed manually authored artifacts', () => {
	let state: Awaited<ReturnType<typeof unclaimedFixture>>
	beforeEach(async () => {
		state = await tracked(unclaimedFixture())
	}, 10000)

	test(
		'refuses authentic unclaimed Create with fabricated claimed-format artifacts before all executors and intent',
		() =>
			tracked(
				(async () => {
					const before = await readFile(state.stateFile)
					const { calls, executors } = countedExecutors(state.input.unitFile, state.created.job.id)
					await expect(dispatchReservedStop(state.repo, state.input, executors)).rejects.toMatchObject({
						code: 'operation-conflict',
					})
					expect(calls).toEqual([])
					expect(await readFile(state.stateFile)).toEqual(before)
					expect(await state.repo.getOperation(state.created.operation.requestId)).toEqual(state.created.operation)
					expect(await state.repo.getOperation(state.input.operation.requestId)).toEqual(state.input.operation)
					expect(readStopCommandControl(state.input.operation.outcome)).toBeNull()
					expect(await state.repo.show('default', state.created.job.id)).toMatchObject({ eligible: false, generation: 1 })
				})(),
			),
		5000,
	)

	test(
		'unclaimed refusal survives real reopen without adopting files or changing the reservation',
		() =>
			tracked(
				(async () => {
					const before = await readFile(state.stateFile)
					const unit = await readFile(state.input.unitFile)
					const spec = await readFile(state.specFile)
					const { calls, executors } = countedExecutors(state.input.unitFile, state.created.job.id)
					await expect(dispatchReservedStop(state.repo, state.input, executors)).rejects.toMatchObject({
						code: 'operation-conflict',
					})
					await state.repo.close()
					const reopened = await openJobsRepository({ stateFile: state.stateFile })
					repositories.push(reopened)
					await expect(dispatchReservedStop(reopened, state.input, executors)).rejects.toMatchObject({
						code: 'operation-conflict',
					})
					expect(calls).toEqual([])
					expect(await reopened.getOperation(state.input.operation.requestId)).toEqual(state.input.operation)
					expect(await readFile(state.stateFile)).toEqual(before)
					expect(await readFile(state.input.unitFile)).toEqual(unit)
					expect(await readFile(state.specFile)).toEqual(spec)
				})(),
			),
		5000,
	)

	test(
		'overlapping real repositories both refuse unclaimed ownership and keep readers available',
		() =>
			tracked(
				(async () => {
					const second = await openJobsRepository({ stateFile: state.stateFile })
					repositories.push(second)
					const before = await readFile(state.stateFile)
					const { calls, executors } = countedExecutors(state.input.unitFile, state.created.job.id)
					const attempts = await Promise.allSettled([
						tracked(dispatchReservedStop(state.repo, state.input, executors)),
						tracked(dispatchReservedStop(second, state.input, executors)),
					])
					for (const result of attempts) {
						expect(result.status).toBe('rejected')
						if (result.status === 'rejected') expect(result.reason).toMatchObject({ code: 'operation-conflict' })
					}
					expect(calls).toEqual([])
					expect(await second.list('default')).toHaveLength(1)
					expect(await second.getOperation(state.input.operation.requestId)).toEqual(state.input.operation)
					expect(await readFile(state.stateFile)).toEqual(before)
				})(),
			),
		5000,
	)

	for (const variant of ['store', 'version', 'generation', 'unit', 'runtime', 'missing executor'] as const) {
		test(
			`refuses wrong ${variant} before every executor and command intent`,
			() =>
				tracked(
					(async () => {
						const input = structuredClone(state.input)
						if (variant === 'store') input.operation.storeId = randomUUID()
						if (variant === 'version' && input.operation.payload.kind === 'stop')
							input.operation.payload.expectedDefinitionVersion = 2
						if (variant === 'generation') input.operation.generation = 2
						if (variant === 'unit') input.unitFile = state.specFile
						if (variant === 'runtime') input.runtime.nodeExecutable = '/foreign/node'
						const before = await readFile(state.stateFile)
						const { calls, executors } = countedExecutors(state.input.unitFile, state.created.job.id)
						await expect(
							dispatchReservedStop(state.repo, input, variant === 'missing executor' ? undefined! : executors),
						).rejects.toBeDefined()
						expect(calls).toEqual([])
						expect(await readFile(state.stateFile)).toEqual(before)
						expect(await state.repo.getOperation(state.input.operation.requestId)).toEqual(state.input.operation)
					})(),
				),
			5000,
		)
	}

	for (const variant of ['symlink', 'shared permissions', 'same-byte replacement'] as const) {
		test(
			`refuses unclaimed ${variant} before every executor and command intent`,
			() =>
				tracked(
					(async () => {
						const target = join(state.root, 'replacement')
						if (variant === 'symlink') {
							await rename(state.input.unitFile, target)
							await symlink(target, state.input.unitFile)
						}
						if (variant === 'shared permissions') await chmod(state.input.unitFile, 0o644)
						if (variant === 'same-byte replacement') {
							await writeFile(target, await readFile(state.input.unitFile), { flag: 'wx', mode: 0o600 })
							await rename(target, state.input.unitFile)
						}
						const before = await readFile(state.stateFile)
						const { calls, executors } = countedExecutors(state.input.unitFile, state.created.job.id)
						await expect(dispatchReservedStop(state.repo, state.input, executors)).rejects.toBeDefined()
						expect(calls).toEqual([])
						expect(await readFile(state.stateFile)).toEqual(before)
					})(),
				),
			5000,
		)
	}
})

describe('authentic public Create publication holds Stop on owner completion', () => {
	let state: Awaited<ReturnType<typeof storeFixture>> & Awaited<ReturnType<typeof publishJournaledCreateArtifacts>> & { claimId: string }
	beforeEach(async () => {
		state = await tracked(
			(async () => {
				const fixture = await storeFixture()
				const claimId = randomUUID()
				await fixture.repo.claimCreateEffect(fixture.createId, claimId)
				const receipts = await publishJournaledCreateArtifacts(fixture.repo, {
					requestId: fixture.createId,
					claimId,
					privateSpecRoot: fixture.specRoot,
					privateUnitRoot: fixture.unitRoot,
					runtime,
				})
				return { ...fixture, ...receipts, claimId }
			})(),
		)
	}, 10000)

	test(
		'real publication receipts match physical files and pending claim; Stop reservation and generic completion remain held',
		() =>
			tracked(
				(async () => {
					const { repo, createId, claimId, created, specReceipt, unitReceipt } = state
					const current = await repo.readExistingCreateEffectClaim(createId, claimId)
					expect(current.operation.state).toBe('pending')
					expect(current.claim.phase).toBe('published')
					for (const [artifact, receipt, file] of [
						['spec', specReceipt, specReceipt.specFile],
						['unit', unitReceipt, unitReceipt.unitFile],
					] as const) {
						const info = await lstat(file)
						const bytes = await readFile(file)
						expect(current.claim.journal?.[artifact]?.receipt).toEqual({
							finalFile: file,
							sha256: createHash('sha256').update(bytes).digest('hex'),
							size: bytes.length,
							device: info.dev,
							inode: info.ino,
						})
						expect(receipt).toMatchObject({
							requestId: createId,
							claimId,
							storeId: repo.identity.storeId,
							stateFile: state.stateFile,
							jobId: created.job.id,
							sha256: createHash('sha256').update(bytes).digest('hex'),
							device: info.dev,
							inode: info.ino,
						})
					}
					const spec = JSON.parse(await readFile(specReceipt.specFile, 'utf8')) as unknown
					expect(spec).toMatchObject({ requestId: createId, claim: { requestId: createId, claimId, phase: 'claimed' } })
					const before = await readFile(state.stateFile)
					const stopId = randomUUID()
					await expect(
						repo.reserveControl('default', created.job.id, 'stop', { definitionVersion: 1, generation: 0 }, stopId),
					).rejects.toMatchObject({ code: 'operation-conflict' })
					await expect(repo.getOperation(stopId)).rejects.toMatchObject({ code: 'operation-not-found' })
					await expect(repo.markCompleted(createId, 'pending', { result: 'completed' })).rejects.toMatchObject({
						code: 'operation-conflict',
					})
					await expect(repo.markUncertain(createId, 'pending', { result: 'uncertain' })).rejects.toMatchObject({
						code: 'operation-conflict',
					})
					expect(await readFile(state.stateFile)).toEqual(before)
					expect(await repo.getOperation(createId)).toEqual(current.operation)
					expect(await repo.show('default', created.job.id)).toMatchObject({
						eligible: false,
						generation: 0,
						definitionVersion: 1,
					})
				})(),
			),
		5000,
	)

	test(
		'authentic published authority remains pending and excludes Stop after real reopen',
		() =>
			tracked(
				(async () => {
					const before = await readFile(state.stateFile)
					await state.repo.close()
					const reopened = await openJobsRepository({ stateFile: state.stateFile })
					repositories.push(reopened)
					const current = await reopened.readExistingCreateEffectClaim(state.createId, state.claimId)
					expect(current.claim).toMatchObject({
						phase: 'published',
						journal: {
							spec: { receipt: { finalFile: state.specReceipt.specFile } },
							unit: { receipt: { finalFile: state.unitReceipt.unitFile } },
						},
					})
					await expect(
						reopened.reserveControl(
							'default',
							state.created.job.id,
							'stop',
							{ definitionVersion: 1, generation: 0 },
							randomUUID(),
						),
					).rejects.toMatchObject({ code: 'operation-conflict' })
					expect(await readFile(state.stateFile)).toEqual(before)
					expect(await reopened.show('default', state.created.job.id)).toMatchObject({ eligible: false, generation: 0 })
				})(),
			),
		5000,
	)
})

describe('Stop response and control schema contracts without command execution', () => {
	test('schema strictly owns all command response bounds', () => {
		for (let exitCode = 0; exitCode <= 255; exitCode += 1) expect(validateStopCommandResponse({ exitCode })).toEqual({ exitCode })
		for (const response of [
			{ exitCode: -1 },
			{ exitCode: 256 },
			{ exitCode: 0.5 },
			{ exitCode: Number.NaN },
			{ exitCode: 0, extra: true },
			{ exitCode: '0' },
		])
			expect(() => validateStopCommandResponse(response)).toThrowError()
	})

	test('nested Stop control metadata stays strict without claiming runtime authorization', () => {
		const control = {
			result: 'stop-command-control',
			status: 'responded',
			requestId: randomUUID(),
			attemptId: randomUUID(),
			storeId: randomUUID(),
			jobId: randomUUID(),
			stateFile: '/private/state.json',
			definitionVersion: 1,
			generation: 1,
			physical: {
				unitFile: '/private/unit.service',
				specFile: '/private/spec.json',
				unitDigest: 'a'.repeat(64),
				specDigest: 'b'.repeat(64),
				unitDevice: 0,
				unitInode: 1,
				specDevice: 0,
				specInode: 2,
			},
			response: { exitCode: 0 },
		}
		expect(readStopCommandControl(control)).toEqual(control)
		for (const invalid of [
			{ ...control, status: 'notStarted' },
			{ ...control, attemptId: 'bad' },
			{ ...control, physical: { ...control.physical, extra: true } },
			{ ...control, response: { exitCode: 0, stdout: 'app log' } },
			{ ...control, extra: true },
		]) {
			expect(readStopCommandControl(invalid)).toBeNull()
			expect(() => validateOperationOutcome(invalid)).toThrowError()
			expect(() =>
				validateJobsRecord(jobOperationSchema, {
					requestId: control.requestId,
					storeId: control.storeId,
					version: 1,
					payload: { version: 1, kind: 'stop', jobId: control.jobId, expectedDefinitionVersion: 1, expectedGeneration: 0 },
					jobId: control.jobId,
					generation: 1,
					state: 'pending',
					outcome: invalid,
					createdAt: '2026-11-24T00:00:00.000Z',
					updatedAt: '2026-11-24T00:00:00.000Z',
				}),
			).toThrowError()
		}
		expect(jobSystemdUnitName(control.jobId)).toBe(`trowel-job-${control.jobId}.service`)
	})
})
