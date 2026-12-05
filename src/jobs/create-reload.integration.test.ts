import { mkdtemp, mkdir, readFile, rename, rm, writeFile, lstat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { beforeEach, describe, expect, onTestFinished, test } from 'vitest'

import { readCreateEffectClaim, validateCreateReloadResponse } from './models.ts'
import { reloadJournaledCreate, type CreateReloadExecutor, type CreateReloadResult } from './operations.ts'
import { openJobsRepository, type JobsRepository } from './repository.ts'
import { jobSystemdUnitName, type SystemdShowExecutor } from './systemd.ts'
import { publishJournaledCreateArtifacts } from './units.ts'

const requestId = 'a0000000-0000-4000-8000-000000000001'
const claimId = 'a0000000-0000-4000-8000-000000000002'
const runtime = { nodeExecutable: '/usr/bin/node', tsxLoader: '/fixture/tsx.mjs', internalMain: '/fixture/main.ts' }
let root: string
let stateFile: string
let repository: JobsRepository
let jobId: string
let input: { requestId: string; claimId: string; privateSpecRoot: string; privateUnitRoot: string; runtime: typeof runtime }
let pending: Promise<unknown>[]
let repositories: JobsRepository[]
let releases: (() => void)[]
const retain = <T>(promise: Promise<T>): Promise<T> => {
	pending.push(promise)
	void promise.catch(() => undefined)
	return promise
}
function protocolTest(name: string, body: () => void | Promise<void>): void {
	test(name, () => retain(Promise.resolve().then(body)))
}
const show: SystemdShowExecutor = async (argv) => {
	expect(argv).toEqual(['systemctl', '--user', 'show', '--all', jobSystemdUnitName(jobId)])
	return {
		exitCode: 0,
		stdout: `Id=${jobSystemdUnitName(jobId)}\nLoadState=loaded\nActiveState=inactive\nSubState=dead\nFragmentPath=${join(input.privateUnitRoot, jobSystemdUnitName(jobId))}\nInvocationID=\nControlGroup=\n`,
	}
}
async function reopen(): Promise<JobsRepository> {
	await repository.close()
	repository = await openJobsRepository({ stateFile })
	repositories.push(repository)
	return repository
}

beforeEach(async () => {
	pending = []
	repositories = []
	releases = []
	root = ''
	onTestFinished(async () => {
		for (const release of releases) release()
		await Promise.allSettled(pending)
		for (const repo of repositories) await repo.close()
		if (root) await rm(root, { recursive: true, force: true })
	})
	await retain(
		(async () => {
			root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-reload-'))
			stateFile = join(root, 'state.json')
			input = {
				requestId,
				claimId,
				privateSpecRoot: join(root, 'specs'),
				privateUnitRoot: join(root, 'units'),
				runtime: { ...runtime },
			}
			await mkdir(input.privateSpecRoot, { mode: 0o700 })
			await mkdir(input.privateUnitRoot, { mode: 0o700 })
			repository = await openJobsRepository({ stateFile, initialize: true })
			repositories.push(repository)
			jobId = (
				await repository.create('default', { name: 'reload-job', command: 'true', cwd: root, env: {}, secretFiles: [] }, requestId)
			).job.id
			await publishJournaledCreateArtifacts(repository, input)
		})(),
	)
}, 10_000)

describe('single-attempt journaled Create reload', () => {
	protocolTest('healthy fixed USER command reserves one attempt before dispatch and persists succeeded owned reload', async () => {
		const commands: readonly string[][] = []
		const reload: CreateReloadExecutor = async (argv) => {
			;(commands as string[][]).push([...argv])
			const observed = readCreateEffectClaim((await repository.getOperation(requestId)).outcome)
			expect(observed).toMatchObject({ phase: 'reloading', reload: { status: 'reserved' } })
			return { exitCode: 0 }
		}
		const first = await retain(reloadJournaledCreate(repository, input, { reload, show }))
		expect(commands).toEqual([['systemctl', '--user', 'daemon-reload']])
		expect(first).toMatchObject({
			status: 'reloaded',
			claim: { phase: 'reloaded', reload: { status: 'succeeded', response: { exitCode: 0 } } },
		})
		expect(first.claim.reload!.attemptId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
	})

	describe('successful reload replay', () => {
		let first: CreateReloadResult
		let commands: string[][]
		let reload: CreateReloadExecutor
		beforeEach(async () => {
			await retain(
				(async () => {
					commands = []
					reload = async (argv) => {
						commands.push([...argv])
						return { exitCode: 0 }
					}
					first = await reloadJournaledCreate(repository, input, { reload, show })
				})(),
			)
		}, 10_000)

		protocolTest('reopens the exact successful attempt read-only with pending ineligible generation zero', async () => {
			await reopen()
			const before = await readFile(stateFile, 'utf8')
			expect(await retain(reloadJournaledCreate(repository, input, { reload, show }))).toEqual(first)
			expect(await readFile(stateFile, 'utf8')).toBe(before)
			expect(commands).toHaveLength(1)
			expect(await repository.getOperation(requestId)).toMatchObject({ state: 'pending', generation: null })
			expect(await repository.show('default', jobId)).toMatchObject({
				definitionVersion: 1,
				generation: 0,
				eligible: false,
				currentInvocationId: null,
				currentBootId: null,
			})
			await expect(repository.markCompleted(requestId, 'pending', { result: 'done' })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			await expect(
				repository.reserveControl(
					'default',
					jobId,
					'start',
					{ definitionVersion: 1, generation: 0 },
					'a0000000-0000-4000-8000-000000000003',
				),
			).rejects.toMatchObject({ code: 'operation-conflict' })
		})
	})

	protocolTest('lost reload response remains unknown after reopen even when show reports owned loaded fragment', async () => {
		let calls = 0
		const reload: CreateReloadExecutor = async () => {
			calls += 1
			throw new Error('lost response')
		}
		const first = await retain(reloadJournaledCreate(repository, input, { reload, show }))
		expect(first).toMatchObject({
			status: 'held',
			claim: { phase: 'reloading', reload: { status: 'unknown' } },
			observation: { kind: 'loaded-owned-create-unit' },
		})
		await reopen()
		const before = await readFile(stateFile, 'utf8')
		expect(await retain(reloadJournaledCreate(repository, input, { reload, show }))).toEqual(first)
		expect(calls).toBe(1)
		expect(await readFile(stateFile, 'utf8')).toBe(before)
		expect(await repository.getOperation(requestId)).toMatchObject({ state: 'pending', outcome: { reload: { status: 'unknown' } } })
	})

	describe('overlap with a held first reload', () => {
		let first: Promise<CreateReloadResult>
		let reader: JobsRepository
		let reload: CreateReloadExecutor
		let release!: () => void
		let calls: number
		let reservedAttemptId: string

		beforeEach(async () => {
			const setup = retain(
				(async () => {
					let start!: () => void
					const started = new Promise<void>((resolve) => {
						start = resolve
					})
					const gate = new Promise<void>((resolve) => {
						release = resolve
					})
					releases.push(start, release)
					calls = 0
					reload = async () => {
						calls += 1
						if (calls === 1) {
							start()
							await gate
						}
						return { exitCode: 0 }
					}
					first = retain(reloadJournaledCreate(repository, input, { reload, show }))
					void first.finally(start).catch(() => undefined)
					await started
					reader = await retain(openJobsRepository({ stateFile }))
					repositories.push(reader)
					reservedAttemptId = readCreateEffectClaim((await reader.getOperation(requestId)).outcome)!.reload!.attemptId
				})(),
			)
			await setup
		}, 10_000)

		protocolTest('overlap never dispatches a second attempt and another repository reads during the external wait', async () => {
			const reserved = readCreateEffectClaim((await reader.getOperation(requestId)).outcome)!
			expect(reserved).toMatchObject({ phase: 'reloading', reload: { status: 'reserved', attemptId: reservedAttemptId } })
			const second = await retain(reloadJournaledCreate(reader, input, { reload, show }))
			expect(second).toMatchObject({
				status: 'held',
				claim: { reload: { status: 'reserved', attemptId: reserved.reload!.attemptId } },
			})
			expect(calls).toBe(1)
			release()
			expect(await first).toMatchObject({ status: 'reloaded', claim: { reload: { attemptId: reserved.reload!.attemptId } } })
		})
	})

	for (const [label, response, status] of [
		['nonzero', { exitCode: 9 }, 'failed'],
		['malformed', { exitCode: '0' }, 'unknown'],
	] as const) {
		const assertHeldResponse = (first: CreateReloadResult) => {
			expect(first).toMatchObject({ status: 'held', claim: { phase: 'reloading', reload: { status } } })
			if (status === 'failed') expect(first.claim.reload).toMatchObject({ response: { exitCode: 9 } })
			else expect(first.claim.reload).not.toHaveProperty('response')
		}
		protocolTest(`${label} first response persists its exact held status`, async () => {
			let calls = 0
			const first = await reloadJournaledCreate(repository, input, {
				reload: async () => {
					calls += 1
					return response
				},
				show,
			})
			assertHeldResponse(first)
			expect(calls).toBe(1)
		})
		describe(`fresh actual ${label} held-response prerequisite`, () => {
			let calls: number
			let first: CreateReloadResult
			let reload: CreateReloadExecutor
			beforeEach(async () => {
				await retain(
					(async () => {
						calls = 0
						reload = async () => {
							calls += 1
							return response
						}
						first = await reloadJournaledCreate(repository, input, { reload, show })
					})(),
				)
			}, 10_000)
			protocolTest(`${label} response holds its durable status across reopen without a retry`, async () => {
				assertHeldResponse(first)
				await reopen()
				const before = await readFile(stateFile, 'utf8')
				expect(await retain(reloadJournaledCreate(repository, input, { reload, show }))).toEqual(first)
				expect(calls).toBe(1)
				expect(await readFile(stateFile, 'utf8')).toBe(before)
			})
		})
	}

	const foreignShow: SystemdShowExecutor = async (argv) => {
		const result = await show(argv)
		return {
			...result,
			stdout: result.stdout.replace(
				`FragmentPath=${join(input.privateUnitRoot, jobSystemdUnitName(jobId))}`,
				'FragmentPath=/foreign/unit.service',
			),
		}
	}
	const assertHeldSuccess = (first: CreateReloadResult) => {
		expect(first).toMatchObject({
			status: 'held',
			claim: { phase: 'reloading', reload: { status: 'succeeded', response: { exitCode: 0 } } },
		})
		expect(first).not.toHaveProperty('observation')
	}
	protocolTest('first successful response is durably held without observation after a foreign fragment failure', async () => {
		let calls = 0
		const first = await reloadJournaledCreate(repository, input, {
			reload: async () => {
				calls += 1
				return { exitCode: 0 }
			},
			show: foreignShow,
		})
		assertHeldSuccess(first)
		expect(calls).toBe(1)
	})
	describe('fresh actual held-success prerequisite after foreign fragment failure', () => {
		let calls: number
		let first: CreateReloadResult
		let reload: CreateReloadExecutor
		beforeEach(async () => {
			await retain(
				(async () => {
					calls = 0
					reload = async () => {
						calls += 1
						return { exitCode: 0 }
					}
					first = await reloadJournaledCreate(repository, input, { reload, show: foreignShow })
				})(),
			)
		}, 10_000)
		protocolTest('saved successful response retries only ownership readback after a foreign fragment failure', async () => {
			assertHeldSuccess(first)
			await reopen()
			const next = await retain(reloadJournaledCreate(repository, input, { reload, show }))
			expect(next).toMatchObject({
				status: 'reloaded',
				claim: { reload: { attemptId: first.claim.reload!.attemptId, response: { exitCode: 0 } } },
			})
			expect(calls).toBe(1)
		})
	})

	for (const phase of ['reloading', 'reloaded'] as const)
		protocolTest(`manually advanced ${phase} without protocol metadata cannot authorize dispatch`, async () => {
			await repository.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'published', nextPhase: 'reloading' })
			if (phase === 'reloaded')
				await repository.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'reloading', nextPhase: 'reloaded' })
			const before = await readFile(stateFile, 'utf8')
			let calls = 0
			await expect(
				retain(
					reloadJournaledCreate(repository, input, {
						reload: async () => {
							calls += 1
							return { exitCode: 0 }
						},
						show,
					}),
				),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(calls).toBe(0)
			expect(await readFile(stateFile, 'utf8')).toBe(before)
		})

	protocolTest('same-byte new unit inode refuses dispatch and never overwrites the replacement', async () => {
		const unitFile = join(input.privateUnitRoot, jobSystemdUnitName(jobId))
		const bytes = await readFile(unitFile)
		const original = await lstat(unitFile)
		await rename(unitFile, join(root, 'retained-unit'))
		await writeFile(unitFile, bytes, { mode: 0o600 })
		expect((await lstat(unitFile)).ino).not.toBe(original.ino)
		const before = await readFile(stateFile, 'utf8')
		let calls = 0
		await expect(
			retain(
				reloadJournaledCreate(repository, input, {
					reload: async () => {
						calls += 1
						return { exitCode: 0 }
					},
					show,
				}),
			),
		).rejects.toMatchObject({ code: 'operation-conflict' })
		expect(calls).toBe(0)
		expect(await readFile(stateFile, 'utf8')).toBe(before)
		expect(await readFile(unitFile)).toEqual(bytes)
		await rm(unitFile)
		await rename(join(root, 'retained-unit'), unitFile)
		expect(
			await retain(
				reloadJournaledCreate(repository, input, {
					reload: async () => {
						calls += 1
						return { exitCode: 0 }
					},
					show,
				}),
			),
		).toMatchObject({ status: 'reloaded' })
		expect(calls).toBe(1)
	})

	protocolTest('forged runtime input refuses before dispatch with the original tuple as positive control', async () => {
		const before = await readFile(stateFile, 'utf8')
		let calls = 0
		const reload: CreateReloadExecutor = async () => {
			calls += 1
			return { exitCode: 0 }
		}
		await expect(
			retain(
				reloadJournaledCreate(
					repository,
					{ ...input, runtime: { ...runtime, internalMain: '/foreign/main.ts' } },
					{ reload, show },
				),
			),
		).rejects.toMatchObject({ code: 'operation-conflict' })
		expect(calls).toBe(0)
		expect(await readFile(stateFile, 'utf8')).toBe(before)
		expect(await retain(reloadJournaledCreate(repository, input, { reload, show }))).toMatchObject({ status: 'reloaded' })
		expect(calls).toBe(1)
	})

	for (const drift of ['generation', 'receipt'] as const)
		describe(`current ${drift} drift`, () => {
			let original: string
			let before: string
			let unitFile: string
			let bytes: Buffer
			beforeEach(async () => {
				await retain(
					(async () => {
						await repository.close()
						original = await readFile(stateFile, 'utf8')
						const data = JSON.parse(original)
						if (drift === 'generation') data.trowelJob[jobId].generation = 1
						else data.trowelJobOperation[requestId].outcome.journal.unit.receipt.inode += 1
						await writeFile(stateFile, JSON.stringify(data), { mode: 0o600 })
						await reopen()
						before = await readFile(stateFile, 'utf8')
						unitFile = join(input.privateUnitRoot, jobSystemdUnitName(jobId))
						bytes = await readFile(unitFile)
					})(),
				)
			}, 10_000)

			protocolTest('refuses without dispatch or file overwrite', async () => {
				let calls = 0
				const reload: CreateReloadExecutor = async () => {
					calls += 1
					return { exitCode: 0 }
				}
				await expect(retain(reloadJournaledCreate(repository, input, { reload, show }))).rejects.toMatchObject({
					code: drift === 'generation' ? 'stale-operation' : 'operation-conflict',
				})
				expect(calls).toBe(0)
				expect(await readFile(stateFile, 'utf8')).toBe(before)
				expect(await readFile(unitFile)).toEqual(bytes)
			})

			protocolTest('restoring exact original JSON permits one successful reload without replacing the unit', async () => {
				await repository.close()
				await writeFile(stateFile, original, { mode: 0o600 })
				await reopen()
				expect(await readFile(stateFile, 'utf8')).toBe(original)
				let calls = 0
				const reload: CreateReloadExecutor = async () => {
					calls += 1
					return { exitCode: 0 }
				}
				expect(await retain(reloadJournaledCreate(repository, input, { reload, show }))).toMatchObject({ status: 'reloaded' })
				expect(calls).toBe(1)
				expect(await readFile(unitFile)).toEqual(bytes)
			})
		})

	protocolTest('inputs and executor functions detach before the first await and invalid seams have no effects', async () => {
		const before = await readFile(stateFile, 'utf8')
		await expect(retain(reloadJournaledCreate(repository, input, { reload: undefined, show } as never))).rejects.toMatchObject({
			code: 'operation-conflict',
		})
		expect(await readFile(stateFile, 'utf8')).toBe(before)
		let calls = 0
		const mutable = structuredClone(input)
		const executors = {
			reload: async () => {
				calls += 1
				return { exitCode: 0 }
			},
			show,
		}
		const operation = retain(reloadJournaledCreate(repository, mutable, executors))
		mutable.runtime.internalMain = '/foreign/main.ts'
		mutable.requestId = 'bad'
		executors.reload = async () => {
			throw new Error('replaced executor')
		}
		expect(await operation).toMatchObject({ status: 'reloaded' })
		expect(calls).toBe(1)
	})

	protocolTest('atomic reservation grants one dispatch token and lost reservation response remains held after reopen', async () => {
		const expectedClaim = (await repository.readExistingCreateEffectClaim(requestId, claimId)).claim
		const second = await retain(openJobsRepository({ stateFile }))
		repositories.push(second)
		const reservations = await retain(
			Promise.all([
				repository.beginCreateReload({ requestId, claimId, expectedClaim, attemptId: 'b0000000-0000-4000-8000-000000000001' }),
				second.beginCreateReload({ requestId, claimId, expectedClaim, attemptId: 'b0000000-0000-4000-8000-000000000002' }),
			]),
		)
		expect(reservations.filter((result) => result.dispatched)).toHaveLength(1)
		expect(reservations[0]!.claim).toEqual(reservations[1]!.claim)
		await reopen()
		let calls = 0
		const before = await readFile(stateFile, 'utf8')
		expect(
			await retain(
				reloadJournaledCreate(repository, input, {
					reload: async () => {
						calls += 1
						return { exitCode: 0 }
					},
					show,
				}),
			),
		).toMatchObject({ status: 'held', claim: { reload: { status: 'reserved' } } })
		expect(calls).toBe(0)
		expect(await readFile(stateFile, 'utf8')).toBe(before)
	})

	protocolTest('unknown control metadata cannot be rewritten from a success response or a boolean ownership proof', async () => {
		const result = await retain(
			reloadJournaledCreate(repository, input, {
				reload: async () => {
					throw new Error('lost')
				},
				show,
			}),
		)
		const before = await readFile(stateFile, 'utf8')
		await expect(
			repository.recordCreateReload({
				requestId,
				claimId,
				expectedClaim: result.claim,
				nextClaim: {
					...result.claim,
					reload: { attemptId: result.claim.reload!.attemptId, status: 'succeeded', response: { exitCode: 0 } },
				},
			}),
		).rejects.toMatchObject({ code: 'operation-conflict' })
		await expect(
			repository.recordCreateReload({
				requestId,
				claimId,
				expectedClaim: result.claim,
				nextClaim: {
					...result.claim,
					phase: 'reloaded',
					reload: {
						attemptId: result.claim.reload!.attemptId,
						status: 'succeeded',
						response: { exitCode: 0 },
						observation: true,
					},
				},
			}),
		).rejects.toMatchObject({ code: 'operation-conflict' })
		expect(await readFile(stateFile, 'utf8')).toBe(before)
	})

	protocolTest('success response CAS refuses generation drift during external wait and never dispatches again', async () => {
		let calls = 0
		let driftBytes = ''
		const reload: CreateReloadExecutor = async () => {
			calls += 1
			const data = JSON.parse(await readFile(stateFile, 'utf8'))
			data.trowelJob[jobId].generation = 1
			driftBytes = JSON.stringify(data)
			await writeFile(stateFile, driftBytes, { mode: 0o600 })
			return { exitCode: 0 }
		}
		await expect(retain(reloadJournaledCreate(repository, input, { reload, show }))).rejects.toMatchObject({ code: 'stale-operation' })
		expect(await readFile(stateFile, 'utf8')).toBe(driftBytes)
		await reopen()
		await expect(retain(reloadJournaledCreate(repository, input, { reload, show }))).rejects.toMatchObject({ code: 'stale-operation' })
		expect(calls).toBe(1)
	})

	describe('fresh successful reload for changed observation replay', () => {
		let first: CreateReloadResult
		let calls: number
		let reload: CreateReloadExecutor
		beforeEach(async () => {
			await retain(
				(async () => {
					calls = 0
					reload = async () => {
						calls += 1
						return { exitCode: 0 }
					}
					first = await reloadJournaledCreate(repository, input, { reload, show })
				})(),
			)
		}, 10_000)

		protocolTest('reloaded replay refuses changed durable observation instead of reloading or rewriting it', async () => {
			expect(first.status).toBe('reloaded')
			const before = await readFile(stateFile, 'utf8')
			const changedShow: SystemdShowExecutor = async (argv) => {
				const result = await show(argv)
				return { ...result, stdout: result.stdout.replace('InvocationID=\n', 'InvocationID=0123456789abcdef0123456789abcdef\n') }
			}
			await expect(retain(reloadJournaledCreate(repository, input, { reload, show: changedShow }))).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(calls).toBe(1)
			expect(await readFile(stateFile, 'utf8')).toBe(before)
		})
	})

	protocolTest('response schema accepts only bounded integral control exit codes', () => {
		for (const exitCode of [0, 1, 255]) expect(validateCreateReloadResponse({ exitCode })).toEqual({ exitCode })
		for (const response of [
			null,
			{},
			{ exitCode: -1 },
			{ exitCode: 256 },
			{ exitCode: 0.5 },
			{ exitCode: '0' },
			{ exitCode: NaN },
			{ exitCode: 0, stdout: 'application log' },
		])
			expect(() => validateCreateReloadResponse(response)).toThrowError(expect.objectContaining({ code: 'operation-conflict' }))
	})
})
