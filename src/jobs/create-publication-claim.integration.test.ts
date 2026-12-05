import { createHash } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { openJobsRepository } from './repository.ts'

const createRequestId = '40000000-0000-4000-8000-000000000001'
const claimId = '40000000-0000-4000-8000-000000000002'
const competingClaimId = '40000000-0000-4000-8000-000000000003'
const otherRequestId = '40000000-0000-4000-8000-000000000004'
const jobId = '40000000-0000-4000-8000-000000000005'
const definition = { name: 'claimed-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }

type Fixture = { root: string; stateFile: string; repo: Awaited<ReturnType<typeof openJobsRepository>> }

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-claim-'))
	const parent = join(root, 'private')
	const stateFile = join(parent, 'state.json')
	let repo: Awaited<ReturnType<typeof openJobsRepository>> | undefined
	try {
		await mkdir(parent, { mode: 0o700 })
		repo = await openJobsRepository({ stateFile, initialize: true })
		return { root, stateFile, repo }
	} catch (error) {
		await repo?.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

function mutation(kind: 'edit' | 'delete' | 'start' | 'stop', repo: Awaited<ReturnType<typeof openJobsRepository>>, requestId: string) {
	switch (kind) {
		case 'edit':
			return repo.edit(
				'default',
				'claimed-worker',
				{ definitionVersion: 1, generation: 0 },
				{ ...definition, name: 'edited-worker' },
				requestId,
			)
		case 'delete':
			return repo.delete('default', 'claimed-worker', { definitionVersion: 1, generation: 0 }, requestId)
		case 'start':
		case 'stop':
			return repo.reserveControl('default', 'claimed-worker', kind, { definitionVersion: 1, generation: 0 }, requestId)
	}
}

async function jsonFixture() {
	const { root, stateFile, repo } = await fixture()
	try {
		await repo.create('default', definition, createRequestId)
		const claimed = await repo.claimCreateEffect(createRequestId, claimId)
		const operation = await repo.getOperation(createRequestId)
		const records = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
		const job = records.trowelJob![operation.jobId!]!
		const storedOperation = records.trowelJobOperation![createRequestId]!
		await repo.close()
		return { root, stateFile, jobId: operation.jobId!, job, operation: storedOperation, claim: claimed.claim }
	} catch (error) {
		await repo.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

async function reopenAndExpectRefusal(
	root: string,
	stateFile: string,
	persistedJobId: string,
	mutate: (job: Record<string, unknown>, operation: Record<string, unknown>) => void,
	code: string,
) {
	let repo: Awaited<ReturnType<typeof openJobsRepository>> | undefined
	try {
		const records = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
		mutate(records.trowelJob![persistedJobId]!, records.trowelJobOperation![createRequestId]!)
		const malformed = JSON.stringify(records)
		await writeFile(stateFile, malformed, { mode: 0o600 })
		repo = await openJobsRepository({ stateFile })
		await expect(repo.claimCreateEffect(createRequestId, claimId)).rejects.toMatchObject({ code })
		expect(await readFile(stateFile, 'utf8')).toBe(malformed)
	} finally {
		await repo?.close()
		await rm(root, { recursive: true, force: true })
	}
}

describe('Create publication claim admission', () => {
	test('serializes one durable publisher claim, replays exact claim across reopen and blocks generic transitions', async () => {
		const { root, stateFile, repo } = await fixture()
		let other = await openJobsRepository({ stateFile })
		try {
			await repo.create('default', definition, createRequestId)
			const beforeChangedPayload = await readFile(stateFile, 'utf8')
			await expect(repo.create('default', { ...definition, command: 'false' }, createRequestId)).rejects.toMatchObject({
				code: 'request-conflict',
			})
			expect(await readFile(stateFile, 'utf8')).toBe(beforeChangedPayload)
			const claims = await Promise.allSettled([
				repo.claimCreateEffect(createRequestId, claimId),
				other.claimCreateEffect(createRequestId, competingClaimId),
			])
			const admitted = claims.flatMap((result) => (result.status === 'fulfilled' ? [result.value] : []))
			const rejected = claims.filter((result) => result.status === 'rejected')
			expect(admitted).toHaveLength(1)
			expect(rejected).toHaveLength(1)
			expect(rejected[0]).toMatchObject({ reason: { code: 'operation-conflict' } })
			const winningClaim = admitted[0]!.claim
			expect(winningClaim).toMatchObject({
				result: 'create-effect-claim',
				requestId: createRequestId,
				phase: 'claimed',
				payloadDigest: createHash('sha256')
					.update(
						'{"definition":{"command":"true","cwd":"/","env":{},"name":"claimed-worker","secretFiles":[]},"kind":"create","namespace":"default","version":1}',
					)
					.digest('hex'),
			})
			expect([claimId, competingClaimId]).toContain(winningClaim.claimId)
			const claimedBytes = await readFile(stateFile, 'utf8')
			expect(await repo.getOperation(createRequestId)).toMatchObject({ state: 'pending', outcome: winningClaim })

			await expect(
				other.claimCreateEffect(createRequestId, winningClaim.claimId === claimId ? competingClaimId : claimId),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(stateFile, 'utf8')).toBe(claimedBytes)
			await expect(other.markUncertain(createRequestId, 'pending', { result: 'lost' })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(stateFile, 'utf8')).toBe(claimedBytes)
			await expect(other.markCompleted(createRequestId, 'pending', { result: 'complete' })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(stateFile, 'utf8')).toBe(claimedBytes)

			await other.close()
			other = await openJobsRepository({ stateFile })
			const replay = await other.claimCreateEffect(createRequestId, winningClaim.claimId)
			expect(replay).toMatchObject({ claim: winningClaim, replayed: true })
			expect(await other.getOperation(createRequestId)).toMatchObject({ state: 'pending', outcome: winningClaim })
			expect(await readFile(stateFile, 'utf8')).toBe(claimedBytes)
		} finally {
			await other.close()
			await repo.close()
			await rm(root, { recursive: true, force: true })
		}
	})

	test('rechecks persisted eligibility and competing mutation before exact Create claim replay', async () => {
		for (const [changed, code] of [
			[
				(job: Record<string, unknown>) => {
					job.eligible = true
				},
				'stale-operation',
			],
			[
				(job: Record<string, unknown>) => {
					job.definitionVersion = 2
				},
				'stale-operation',
			],
			[
				(job: Record<string, unknown>) => {
					job.generation = 1
				},
				'stale-operation',
			],
			[
				(_job: Record<string, unknown>, operation: Record<string, unknown>) => {
					operation.generation = 1
				},
				'stale-operation',
			],
			[
				(job: Record<string, unknown>) => {
					job.currentInvocationId = '40000000-0000-4000-8000-000000000006'
				},
				'stale-operation',
			],
			[
				(job: Record<string, unknown>) => {
					job.currentBootId = '40000000-0000-4000-8000-000000000007'
				},
				'stale-operation',
			],
		] as const) {
			const state = await jsonFixture()
			await reopenAndExpectRefusal(state.root, state.stateFile, state.jobId, changed, code)
		}

		const state = await jsonFixture()
		const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
		const claimedOperation = records.trowelJobOperation![createRequestId]!
		const competingRequestId = '44000000-0000-4000-8000-000000000001'
		records.trowelJobOperation![competingRequestId] = {
			requestId: competingRequestId,
			storeId: claimedOperation.storeId,
			version: 1,
			payload: {
				version: 1,
				kind: 'start',
				jobId: state.jobId,
				expectedDefinitionVersion: 1,
				expectedGeneration: 0,
			},
			jobId: state.jobId,
			generation: 1,
			state: 'pending',
			outcome: null,
			createdAt: claimedOperation.createdAt,
			updatedAt: claimedOperation.updatedAt,
		}
		const competingBytes = JSON.stringify(records)
		let competingRepo: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			await writeFile(state.stateFile, competingBytes, { mode: 0o600 })
			competingRepo = await openJobsRepository({ stateFile: state.stateFile })
			await expect(competingRepo.claimCreateEffect(createRequestId, claimId)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(state.stateFile, 'utf8')).toBe(competingBytes)
		} finally {
			await competingRepo?.close()
			await rm(state.root, { recursive: true, force: true })
		}
	})

	test('rejects corrupt persisted claim marker, digest, request, namespace and definition bindings', async () => {
		for (const changed of [
			(_job: Record<string, unknown>, operation: Record<string, unknown>) => {
				operation.outcome = { result: 'create-effect-claim', broken: true }
			},
			(_job: Record<string, unknown>, operation: Record<string, unknown>) => {
				;(operation.outcome as Record<string, unknown>).payloadDigest = 'f'.repeat(64)
			},
			(_job: Record<string, unknown>, operation: Record<string, unknown>) => {
				;(operation.outcome as Record<string, unknown>).requestId = otherRequestId
			},
			(job: Record<string, unknown>) => {
				job.namespace = 'foreign'
			},
			(job: Record<string, unknown>) => {
				job.command = 'false'
			},
		] as const) {
			const state = await jsonFixture()
			await reopenAndExpectRefusal(state.root, state.stateFile, state.jobId, changed, 'store-corrupt')
		}
	})

	test.each(['edit', 'delete', 'start', 'stop'] as const)(
		'persists exact %s-first admission; Create replay refuses unchanged bytes',
		async (kind) => {
			const { root, stateFile, repo } = await fixture()
			let reopened: Awaited<ReturnType<typeof openJobsRepository>> | undefined
			const mutationId = '41000000-0000-4000-8000-000000000001'
			try {
				await repo.create('default', definition, createRequestId)
				await mutation(kind, repo, mutationId)
				const mutationBytes = await readFile(stateFile, 'utf8')
				await expect(repo.claimCreateEffect(createRequestId, claimId)).rejects.toMatchObject({
					code: kind === 'start' || kind === 'stop' ? 'stale-operation' : 'operation-conflict',
				})
				expect(await readFile(stateFile, 'utf8')).toBe(mutationBytes)
				await repo.close()
				reopened = await openJobsRepository({ stateFile })
				expect(await reopened.getOperation(mutationId)).toMatchObject({ state: 'pending', payload: { kind } })
				expect(await reopened.show('default', 'claimed-worker')).toMatchObject({
					definitionVersion: 1,
					generation: kind === 'start' || kind === 'stop' ? 1 : 0,
					eligible: kind === 'start',
					currentInvocationId: null,
					currentBootId: null,
				})
				expect(await readFile(stateFile, 'utf8')).toBe(mutationBytes)
			} finally {
				await reopened?.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		},
	)

	test.each(['edit', 'delete', 'start', 'stop'] as const)('persists exact claim-first admission against %s', async (kind) => {
		const { root, stateFile, repo } = await fixture()
		let reopened: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		const mutationId = '42000000-0000-4000-8000-000000000001'
		try {
			await repo.create('default', definition, createRequestId)
			const claimed = await repo.claimCreateEffect(createRequestId, claimId)
			const claimBytes = await readFile(stateFile, 'utf8')
			await expect(mutation(kind, repo, mutationId)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(stateFile, 'utf8')).toBe(claimBytes)
			await repo.close()
			reopened = await openJobsRepository({ stateFile })
			expect(await reopened.claimCreateEffect(createRequestId, claimId)).toMatchObject({ claim: claimed.claim, replayed: true })
			expect(await reopened.show('default', 'claimed-worker')).toMatchObject({ generation: 0, eligible: false })
			expect(await readFile(stateFile, 'utf8')).toBe(claimBytes)
		} finally {
			await reopened?.close()
			await repo.close()
			await rm(root, { recursive: true, force: true })
		}
	})

	test.each(['edit', 'delete', 'start', 'stop'] as const)('serializes concurrent Create claim against %s admission', async (kind) => {
		const { root, stateFile, repo } = await fixture()
		let other: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		let reopened: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		const mutationId = '43000000-0000-4000-8000-000000000001'
		try {
			other = await openJobsRepository({ stateFile })
			await repo.create('default', definition, createRequestId)
			const outcomes = await Promise.allSettled([other.claimCreateEffect(createRequestId, claimId), mutation(kind, repo, mutationId)])
			expect(outcomes.filter((item) => item.status === 'fulfilled')).toHaveLength(1)
			expect(outcomes.filter((item) => item.status === 'rejected')).toHaveLength(1)
			const claimWon = outcomes[0]?.status === 'fulfilled'
			const mutationWon = outcomes[1]?.status === 'fulfilled'
			expect(claimWon).not.toBe(mutationWon)
			const mutationWonClaimError = kind === 'start' || kind === 'stop' ? 'stale-operation' : 'operation-conflict'
			const losingCode = claimWon ? 'operation-conflict' : mutationWonClaimError
			expect(outcomes.find((item) => item.status === 'rejected')).toMatchObject({ reason: { code: losingCode } })
			const afterWinner = await readFile(stateFile, 'utf8')
			if (claimWon)
				await expect(mutation(kind, repo, '43000000-0000-4000-8000-000000000002')).rejects.toMatchObject({
					code: 'operation-conflict',
				})
			else await expect(other.claimCreateEffect(createRequestId, claimId)).rejects.toMatchObject({ code: mutationWonClaimError })
			expect(await readFile(stateFile, 'utf8')).toBe(afterWinner)
			await repo.close()
			await other.close()
			other = undefined
			reopened = await openJobsRepository({ stateFile })
			if (claimWon) {
				await expect(reopened.getOperation(mutationId)).rejects.toMatchObject({ code: 'operation-not-found' })
				expect(await reopened.getOperation(createRequestId)).toMatchObject({
					state: 'pending',
					outcome: { result: 'create-effect-claim', claimId },
				})
			} else {
				expect(await reopened.getOperation(mutationId)).toMatchObject({ state: 'pending', payload: { kind } })
				await expect(reopened.getOperation(createRequestId)).toMatchObject({ state: 'pending', outcome: null })
			}
			expect(await reopened.show('default', 'claimed-worker')).toMatchObject({
				definitionVersion: 1,
				generation: claimWon || kind === 'edit' || kind === 'delete' ? 0 : 1,
				eligible: !claimWon && kind === 'start',
				currentInvocationId: null,
				currentBootId: null,
			})
			expect(await readFile(stateFile, 'utf8')).toBe(afterWinner)
		} finally {
			await reopened?.close()
			await other?.close()
			await repo.close()
			await rm(root, { recursive: true, force: true })
		}
	})

	test('rejects malformed, missing local request and non-Create claims without mutation', async () => {
		const local = await fixture()
		const foreign = await fixture()
		try {
			await local.repo.create('default', definition, createRequestId)
			await foreign.repo.create('default', { ...definition, name: 'foreign-worker' }, otherRequestId)
			const beforeLocal = await readFile(local.stateFile, 'utf8')
			const beforeForeign = await readFile(foreign.stateFile, 'utf8')

			await expect(local.repo.claimCreateEffect('bad-request', claimId)).rejects.toMatchObject({ code: 'invalid-request-id' })
			await expect(local.repo.claimCreateEffect(createRequestId, 'bad-claim')).rejects.toMatchObject({ code: 'operation-conflict' })
			await expect(local.repo.claimCreateEffect(otherRequestId, claimId)).rejects.toMatchObject({ code: 'operation-not-found' })
			expect(await readFile(local.stateFile, 'utf8')).toBe(beforeLocal)
			expect(await readFile(foreign.stateFile, 'utf8')).toBe(beforeForeign)

			await local.repo.reserveControl('default', 'claimed-worker', 'start', { definitionVersion: 1, generation: 0 }, jobId)
			const beforeNonCreateClaim = await readFile(local.stateFile, 'utf8')
			await expect(local.repo.claimCreateEffect(jobId, competingClaimId)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(local.stateFile, 'utf8')).toBe(beforeNonCreateClaim)
		} finally {
			await foreign.repo.close()
			await local.repo.close()
			await rm(foreign.root, { recursive: true, force: true })
			await rm(local.root, { recursive: true, force: true })
		}
	})
	test('refuses claims for completed or uncertain Create operations without mutation', async () => {
		const { root, stateFile, repo } = await fixture()
		try {
			await repo.create('default', { ...definition, name: 'completed-worker' }, createRequestId)
			await repo.markCompleted(createRequestId, 'pending', { result: 'legacy-create-complete' })
			const completedBytes = await readFile(stateFile, 'utf8')
			await expect(repo.claimCreateEffect(createRequestId, claimId)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(stateFile, 'utf8')).toBe(completedBytes)

			await repo.create('default', { ...definition, name: 'uncertain-worker' }, otherRequestId)
			await repo.markUncertain(otherRequestId, 'pending', { result: 'legacy-create-uncertain' })
			const uncertainBytes = await readFile(stateFile, 'utf8')
			await expect(repo.claimCreateEffect(otherRequestId, competingClaimId)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await readFile(stateFile, 'utf8')).toBe(uncertainBytes)
		} finally {
			await repo.close()
			await rm(root, { recursive: true, force: true })
		}
	})
})
