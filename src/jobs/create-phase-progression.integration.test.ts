import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { openJobsRepository } from './repository.ts'

const requestId = '43000000-0000-4000-8000-000000000001'
const claimId = '43000000-0000-4000-8000-000000000002'
const otherClaimId = '43000000-0000-4000-8000-000000000003'
const mutationId = '43000000-0000-4000-8000-000000000004'
const definition = { name: 'phase-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }
const phases = ['claimed', 'publishing', 'published', 'reloading', 'reloaded'] as const

type Repository = Awaited<ReturnType<typeof openJobsRepository>>
type Fixture = { root: string; stateFile: string; repo: Repository }

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-phase-'))
	const parent = join(root, 'private')
	const stateFile = join(parent, 'state.json')
	let repo: Repository | undefined
	try {
		await mkdir(parent, { mode: 0o700 })
		repo = await openJobsRepository({ stateFile, initialize: true })
		await repo.create('default', definition, requestId)
		await repo.claimCreateEffect(requestId, claimId)
		return { root, stateFile, repo }
	} catch (error) {
		await repo?.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

async function cleanup(root: string, ...repositories: (Repository | undefined)[]): Promise<void> {
	for (const repository of repositories) await repository?.close()
	await rm(root, { recursive: true, force: true })
}

async function addPersistedCompetingMutation(stateFile: string): Promise<void> {
	const records = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
	const storeId = records.trowelJobsStore!.singleton!.storeId
	const createOperation = records.trowelJobOperation![requestId]!
	const persistedJobId = createOperation.jobId as string
	const now = createOperation.createdAt as string
	records.trowelJobOperation![mutationId] = {
		requestId: mutationId,
		storeId,
		version: 1,
		payload: {
			version: 1,
			kind: 'edit',
			jobId: persistedJobId,
			expectedDefinitionVersion: 1,
			expectedGeneration: 0,
			definition: { ...definition, command: 'false' },
		},
		jobId: persistedJobId,
		generation: 0,
		state: 'pending',
		outcome: null,
		createdAt: now,
		updatedAt: now,
	}
	await writeFile(stateFile, JSON.stringify(records), { mode: 0o600 })
}

describe('durable Create publication phase progression', () => {
	test('persists each adjacent phase through the public Repo and replays exact edges across reopen', async () => {
		const state = await fixture()
		let reopened: Repository | undefined
		try {
			for (let index = 0; index < phases.length - 1; index += 1) {
				const expectedPhase = phases[index]!
				const nextPhase = phases[index + 1]!
				const advanced = await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase, nextPhase })
				expect(advanced).toMatchObject({ replayed: false, claim: { requestId, claimId, phase: nextPhase } })
				expect(advanced.operation).toMatchObject({ state: 'pending', outcome: advanced.claim })
				expect(advanced.job).toMatchObject({ definitionVersion: 1, generation: 0, eligible: false })

				await state.repo.close()
				reopened = await openJobsRepository({ stateFile: state.stateFile })
				expect(await reopened.getOperation(requestId)).toMatchObject({ state: 'pending', outcome: advanced.claim })
				const replay = await reopened.advanceCreateEffectPhase({ requestId, claimId, expectedPhase, nextPhase })
				expect(replay).toMatchObject({ replayed: true, claim: advanced.claim, operation: advanced.operation })
				await state.repo.close()
				state.repo = reopened
				reopened = undefined
			}
			expect(await state.repo.getOperation(requestId)).toMatchObject({
				state: 'pending',
				outcome: { result: 'create-effect-claim', requestId, claimId, phase: 'reloaded' },
			})
			await expect(state.repo.markCompleted(requestId, 'pending', { result: 'complete' })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
		} finally {
			await cleanup(state.root, reopened, state.repo)
		}
	})

	test('serializes overlapping exact-edge attempts and rejects an older expected phase after advancement', async () => {
		const state = await fixture()
		let other: Repository | undefined
		try {
			other = await openJobsRepository({ stateFile: state.stateFile })
			const attempts = await Promise.all([
				state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' }),
				other.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' }),
			])
			expect(attempts.filter((result) => !result.replayed)).toHaveLength(1)
			expect(attempts.filter((result) => result.replayed)).toHaveLength(1)
			expect(await other.getOperation(requestId)).toMatchObject({
				state: 'pending',
				outcome: { result: 'create-effect-claim', phase: 'publishing' },
			})

			await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'publishing', nextPhase: 'published' })
			const current = await readFile(state.stateFile, 'utf8')
			await expect(
				other.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' }),
			).rejects.toMatchObject({ code: 'stale-operation' })
			expect(await readFile(state.stateFile, 'utf8')).toBe(current)
		} finally {
			await cleanup(state.root, other, state.repo)
		}
	})

	test('rejects malformed inputs, skips, regressions and wrong claims without changing persisted bytes', async () => {
		const state = await fixture()
		try {
			const before = await readFile(state.stateFile, 'utf8')
			for (const [input, code] of [
				[{ requestId: `${requestId}/alias`, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' }, 'invalid-request-id'],
				[{ requestId, claimId: 'not-a-uuid', expectedPhase: 'claimed', nextPhase: 'publishing' }, 'operation-conflict'],
				[{ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'published' }, 'operation-conflict'],
				[{ requestId, claimId, expectedPhase: 'publishing', nextPhase: 'claimed' }, 'operation-conflict'],
				[{ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'claimed' }, 'operation-conflict'],
			] as const) {
				await expect(state.repo.advanceCreateEffectPhase(input)).rejects.toMatchObject({ code })
				expect(await readFile(state.stateFile, 'utf8')).toBe(before)
			}
			await expect(
				state.repo.advanceCreateEffectPhase({
					requestId,
					claimId: otherClaimId,
					expectedPhase: 'claimed',
					nextPhase: 'publishing',
				}),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(state.stateFile, 'utf8')).toBe(before)
		} finally {
			await cleanup(state.root, state.repo)
		}
	})

	test('refuses stale persisted job generation and a competing pending mutation without writes', async () => {
		for (const changed of ['generation', 'mutation'] as const) {
			const state = await fixture()
			let reopened: Repository | undefined
			try {
				if (changed === 'generation') {
					const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<
						string,
						Record<string, Record<string, unknown>>
					>
					const operation = records.trowelJobOperation![requestId]!
					records.trowelJob![operation.jobId as string]!.generation = 1
					await writeFile(state.stateFile, JSON.stringify(records), { mode: 0o600 })
				} else await addPersistedCompetingMutation(state.stateFile)
				const before = await readFile(state.stateFile, 'utf8')
				await state.repo.close()
				reopened = await openJobsRepository({ stateFile: state.stateFile })
				await expect(
					reopened.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' }),
				).rejects.toMatchObject({ code: changed === 'generation' ? 'stale-operation' : 'operation-conflict' })
				expect(await readFile(state.stateFile, 'utf8')).toBe(before)
			} finally {
				await cleanup(state.root, reopened, state.repo)
			}
		}
	})
})
