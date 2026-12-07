import { randomUUID } from 'node:crypto'
import { cp, mkdtemp, realpath, rm, stat, writeFile, mkdir, readFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterAll, afterEach, beforeAll, beforeEach as registerBeforeEach, describe, expect, test } from 'vitest'

import { failureEpisodeSchema, receiptSchema, revisionSchema, operationSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { admitTargetedVerification, persistAssessmentReportFindings } from './findings.ts'
import { runCandidateGates } from './gates.ts'
import {
	ensureFailureEpisode,
	prepareRecoveryAttempt,
	applyAuthorizedFailureGrant,
	readRecoveryContinuation,
	closeFailureEpisodeWithEvidence,
} from './recovery.ts'

const stamp = '2026-11-27T00:00:00.000Z'
type FixtureLifetime = { taskId: string; pending: Set<Promise<unknown>>; cleanups: Array<() => Promise<void>> }
let lifetime: FixtureLifetime | null = null
let teardown: Promise<void> = Promise.resolve()
let repoSeed: Awaited<ReturnType<typeof setupTestRepo>> | null = null
let pendingSeed: Promise<void> | null = null

beforeAll(() => {
	pendingSeed = (async () => {
		repoSeed = await setupTestRepo({ prefix: 'trowel-recovery-seed-' })
	})()
	return pendingSeed
})
afterAll(async () => {
	try {
		await pendingSeed
		await teardown
	} finally {
		await repoSeed?.cleanup()
	}
})

function ownedBody<Args extends unknown[], Result>(
	fn: (...args: Args) => Result | Promise<Result>,
): (...args: Args) => Promise<Result> {
	return (...args) => {
		const owner = lifetime
		if (!owner) throw new Error('Recovery fixture has no lifetime owner.')
		const work = Promise.resolve().then(() => fn(...args))
		owner.pending.add(work)
		return work.finally(() => {
			owner.pending.delete(work)
		})
	}
}
function beforeEach(fn: Parameters<typeof registerBeforeEach>[0]): void {
	registerBeforeEach(ownedBody(fn))
}
function addCleanup(fn: () => Promise<void>): void {
	if (!lifetime) throw new Error('Recovery cleanup has no lifetime owner.')
	lifetime.cleanups.push(fn)
}
registerBeforeEach(async (context) => {
	// Vitest timeouts do not cancel callbacks. Never replace per-case state while
	// its previous teardown still owns pending JS, adapters or physical paths.
	await teardown
	// If this fence itself timed out, do not allocate an owner for a dead case.
	if (context.signal.aborted) return
	expect(lifetime).toBeNull()
	lifetime = { taskId: context.task.id, pending: new Set(), cleanups: [] }
})

async function privateRepo() {
	if (!repoSeed) throw new Error('Immutable Git bootstrap did not finish.')
	const raw = await mkdtemp(path.join(tmpdir(), 'trowel-recovery-accounting-'))
	try {
		// Copy only the pristine README/initial commit; no adapters, producer
		// receipts, worktree registrations, transport inodes or histories exist yet.
		// Default cp creates independent files, never shared hardlinks/alternates.
		await cp(repoSeed.root, raw, { recursive: true })
		const root = await realpath(raw)
		expect(root).not.toBe(repoSeed.root)
		for (const file of ['README.md', '.git/config']) {
			const privateFile = await stat(path.join(root, file)),
				seedFile = await stat(path.join(repoSeed.root, file))
			expect([privateFile.dev, privateFile.ino]).not.toEqual([seedFile.dev, seedFile.ino])
			expect(privateFile.nlink).toBe(1)
		}
		return { root, cleanup: () => rm(root, { recursive: true, force: true }) }
	} catch (error) {
		await rm(raw, { recursive: true, force: true })
		throw error
	}
}

// Each yielded boundary keeps its original default-timeboxed setup hook.
// Only the immutable initial Git commit is reused; all admitted evidence is private.
async function* fixture(options: { continuation?: boolean } = {}) {
	const repo = await privateRepo()
	let root: string | null = null
	let ownedStore: WorkflowStore | null = null
	let worktreePath: string | null = null
	addCleanup(async () => {
		await ownedStore?.close()
		if (worktreePath) await exec('git', ['-C', repo.root, 'worktree', 'remove', '--force', worktreePath])
		await repo.cleanup()
		expect(await stat(repo.root).catch((error: { code?: string }) => error.code)).toBe('ENOENT')
		if (root) {
			await rm(root, { recursive: true, force: true })
			expect(await stat(root).catch((error: { code?: string }) => error.code)).toBe('ENOENT')
		}
	})
	yield 'repo-created'
	root = await mkdtemp(path.join(tmpdir(), 'trowel-recovery-store-'))
	const storePath = path.join(root, 'workflow.json')
	const store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: repo.root,
		projectId: 'recovery-accounting',
		initialize: true,
	})
	ownedStore = store
	const source = await createRepoGit(repo.root).resolveRef('HEAD', repo.root)
	const changeId = '1',
		revisionId = randomUUID(),
		operationId = randomUUID(),
		branch = `recovery-${operationId}`
	await exec('git', ['-C', repo.root, 'branch', branch, source])
	const operation = {
		id: operationId,
		changeId,
		revisionId,
		kind: 'implement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: source,
		expectedBase: source,
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: stamp,
	}
	await store.admitChange(
		{
			id: changeId,
			title: 'Recovery accounting',
			body: 'fixture',
			targetBranch: 'main',
			changeBranch: branch,
			createdAt: stamp,
			closedAt: null,
			activeRevisionId: revisionId,
			materialization: {},
		},
		{
			id: randomUUID(),
			changeId,
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: stamp,
		},
	)
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: stamp,
		approvedBy: 'fixture',
	})
	yield 'store-admitted'
	await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
	await writeFile(
		path.join(repo.root, '.trowel/config.json'),
		JSON.stringify({
			storage: { type: 'json', path: storePath },
			harness: { type: 'claude' },
			work: { gate: ['node -e "process.exit(1)"'] },
		}),
	)
	await writeFile(path.join(repo.root, '.gitignore'), '.trowel/executions/\n')
	await exec('git', ['-C', repo.root, 'add', '.trowel/config.json', '.gitignore'])
	await exec('git', [
		'-C',
		repo.root,
		'-c',
		'user.name=Recovery Fixture',
		'-c',
		'user.email=recovery@example.test',
		'commit',
		'-q',
		'-m',
		'configure gate fixture',
	])
	const sourceSha = await createRepoGit(repo.root).resolveRef('HEAD', repo.root)
	const currentOperation = { ...operation, expectedSource: sourceSha, expectedBase: sourceSha }
	await exec('git', ['-C', repo.root, 'branch', '-f', branch, sourceSha])
	await store.admitOperation(currentOperation, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: stamp,
	})
	yield 'operation-configured'
	const prepared = await prepareOwnedWorktree({ store, operation: currentOperation, copyToWorktree: [] })
	worktreePath = prepared.worktreePath
	yield 'worktree-prepared'
	const first = {
		id: randomUUID(),
		changeId,
		operationId,
		ordinal: '1',
		budget: '0',
		consumedAt: stamp,
		recoveryEpisodeId: null,
		reworkEpisodeId: null,
		grantId: null,
	}
	const producer = await runOwnedExecution({
		store,
		git: createRepoGit(repo.root),
		operation: currentOperation,
		attempt: first,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		destinationKey: `recovery-${operationId}`,
		instructions: 'Recovery fixture.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async () => 0,
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'Recovery fixture.',
			contextSnapshot: {},
			configIdentity: 'stable',
			launch: async ({ outputPath }) => {
				const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')
				const script = options.continuation
					? `const fs=require('node:fs');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict='partial';fs.writeFileSync(p,JSON.stringify(o))`
					: `const fs=require('node:fs');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict='ready';o.notes='No source edits for accounting fixture.';fs.writeFileSync(p,JSON.stringify(o))`
				const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
					cwd: prepared.worktreePath,
					stdio: ['pipe', 'pipe', 'pipe'],
				})
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child) }
			},
		}),
	})
	if (!producer.candidate && !options.continuation)
		throw new Error(`Public S3 producer failed: ${producer.execution.outcome}`)
	yield 'producer-stopped'
	const gate = producer.candidate
		? await runCandidateGates({
				store,
				candidateId: producer.candidate.id,
				attemptId: producer.execution.metadata.attemptId as string,
				step: 'implement',
				projectRoot: repo.root,
				workspace: prepared.worktreePath,
			})
		: null
	return {
		repo,
		store,
		storePath,
		worktreePath: prepared.worktreePath,
		changeId,
		revisionId,
		operation: currentOperation,
		sourceSha,
		producer,
		gate,
		prepared,
		runAttempt: async (
			attempt: import('../storages/models.ts').AttemptRecord,
			verdict: 'ready' | 'partial' = 'partial',
			continuation?: import('./execution.ts').ExecutionContinuation,
		) => {
			const current = await store.read(operationSchema, operationId)
			if (!current) throw new Error('Operation disappeared.')
			return runOwnedExecution({
				store,
				git: createRepoGit(repo.root),
				operation: current,
				attempt,
				workspacePath: prepared.worktreePath,
				continuation,
				inputApplicationReceiptId: continuation ? undefined : prepared.inputApplicationReceiptId,
				destinationKey: `recovery-${operationId}`,
				instructions: 'Recovery fixture.',
				contextSnapshot: {},
				maxConcurrent: 1,
				commitCount: async () => 0,
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					instructions: 'Recovery fixture.',
					contextSnapshot: {},
					configIdentity: 'continuation',
					launch: async ({ outputPath }) => {
						const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')
						const script = `const fs=require('node:fs');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict=${JSON.stringify(verdict)};o.notes='Accounting continuation fixture.';fs.writeFileSync(p,JSON.stringify(o))`
						const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
							cwd: prepared.worktreePath,
							stdio: ['pipe', 'pipe', 'pipe'],
						})
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						return { child, waitForExit: waitForChildExit(child) }
					},
				}),
			})
		},
	}
}

type FixtureSetup = ReturnType<typeof fixture>
type RecoveryFixture =
	Awaited<ReturnType<FixtureSetup['next']>> extends IteratorResult<string, infer Result> ? Result : never
let setup: FixtureSetup | null = null
function proofStage(fn: () => Promise<void>): Promise<void> {
	return fn()
}

afterEach((context) => {
	const owner = lifetime
	if (!owner || owner.taskId !== context.task.id) return teardown
	teardown = (async () => {
		// Capture one owner and drain every ordinary hook and test body, including
		// work that continues after Vitest has reported a timeout.
		while (owner.pending.size) await Promise.allSettled([...owner.pending])
		expect(owner.pending.size).toBe(0)
		await setup?.return(undefined as never)
		// Reopened adapters close before the original store and physical paths.
		// Never race adapter.disconnect with deleting its backing JSON/worktree.
		const errors: unknown[] = []
		for (const cleanup of owner.cleanups.splice(0).reverse()) {
			try {
				await cleanup()
			} catch (error) {
				errors.push(error)
			}
		}
		if (errors.length) throw new AggregateError(errors, 'Recovery fixture teardown failed.')
		setup = null
		lifetime = null
	})()
	return teardown
})

describe('durable independent recovery/rework accounting', () => {
	let f: RecoveryFixture
	beforeEach((context) => {
		setup = fixture({ continuation: context.task.name.includes('exact S3 continuation') })
	})
	for (const stage of [
		'repo-created',
		'store-admitted',
		'operation-configured',
		'worktree-prepared',
		'producer-stopped',
		'gate-stopped',
	]) {
		beforeEach(async () => {
			const result = await setup!.next()
			if (stage === 'gate-stopped') {
				if (!result.done) throw new Error('Fixture Gate stage did not finish.')
				f = result.value
			} else if (result.done || result.value !== stage) throw new Error(`Fixture did not finish ${stage}.`)
		})
	}
	let independentEpisodes: {
		recovery: import('../storages/models.ts').FailureEpisodeRecord
		rework: import('../storages/models.ts').FailureEpisodeRecord
	}
	beforeEach(async (context) => {
		if (!context.task.name.includes('real JSON/S3/Gate/Assessment/Finding')) return
		const recovery = await ensureFailureEpisode({
			store: f.store,
			changeId: f.changeId,
			operationId: f.operation.id,
			revisionId: f.revisionId,
			kind: 'recovery',
			projectMaxAttempts: 1,
			failure: { kind: 'gate', id: f.gate!.gate.id },
		})
		const assessment = await runReadOnlyAssessment({
			store: f.store,
			git: createRepoGit(f.repo.root),
			changeId: f.changeId,
			operationId: f.operation.id,
			candidateId: f.producer.candidate!.id,
			resourceId: f.producer.resource.id,
			workspacePath: f.worktreePath,
			role: 'audit',
			context: { kind: 'candidate' },
			runRole: async () => ({
				exitCode: 0,
				raw: JSON.stringify({
					result: 'findings',
					summary: 'fixture',
					findings: [{ title: 'Issue', detail: 'Must be fixed.', severity: 'issue', paths: ['README.md'] }],
				}),
			}),
		})
		const findings = await persistAssessmentReportFindings({
			store: f.store,
			assessmentId: assessment.assessment.id,
		})
		const findingId = findings[0]!.finding.id
		const rework = await ensureFailureEpisode({
			store: f.store,
			changeId: f.changeId,
			operationId: f.operation.id,
			revisionId: f.revisionId,
			kind: 'rework',
			projectMaxAttempts: 1,
			failure: { kind: 'finding', id: findingId },
		})
		independentEpisodes = { recovery, rework }
	})

	test(
		'real JSON/S3/Gate/Assessment/Finding evidence, independent allowances and exact reopen/replay',
		ownedBody(async () => {
			expect(f.gate!.gate.status).toBe('failed')
			const { recovery, rework } = independentEpisodes
			expect([recovery.limit, rework.limit]).toEqual(['1', '1'])
			const planId = randomUUID(),
				attemptId = randomUUID()
			const plan = await prepareRecoveryAttempt({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				episodeId: recovery.id,
				expectedUsed: '0',
				planId,
				attemptId,
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
			expect(plan.attempt).toMatchObject({
				ordinal: '2',
				budget: '1',
				recoveryEpisodeId: recovery.id,
				reworkEpisodeId: null,
			})
			expect(await f.store.read(failureEpisodeSchema, recovery.id)).toMatchObject({ used: '1', open: true })
			expect(await f.store.read(failureEpisodeSchema, rework.id)).toMatchObject({ used: '0', open: true })
			await f.store.close()
			const reopened = await WorkflowStore.open({
				filePath: f.storePath,
				projectRoot: f.repo.root,
				projectId: 'recovery-accounting',
			})
			try {
				const same = await ensureFailureEpisode({
					store: reopened,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					projectMaxAttempts: 99,
					failure: { kind: 'gate', id: f.gate!.gate.id },
				})
				expect(same.id).toBe(recovery.id)
				expect(same.limit).toBe('1')
				const replay = await prepareRecoveryAttempt({
					store: reopened,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					episodeId: recovery.id,
					expectedUsed: '0',
					planId,
					attemptId,
					failure: { kind: 'gate', id: f.gate!.gate.id },
				})
				expect(replay).toMatchObject({ replayed: true, attempt: plan.attempt })
				expect(await reopened.read(failureEpisodeSchema, recovery.id)).toMatchObject({ used: '1', open: true })
			} finally {
				await reopened.close()
			}
		}),
	)

	test(
		'two JSON sessions admit only one CAS plan; consumed plan survives downstream failure and reopen',
		ownedBody(async () => {
			const episode = await ensureFailureEpisode({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 1,
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
			await f.store.close()
			const a = await WorkflowStore.open({
				filePath: f.storePath,
				projectRoot: f.repo.root,
				projectId: 'recovery-accounting',
			})
			const b = await WorkflowStore.open({
				filePath: f.storePath,
				projectRoot: f.repo.root,
				projectId: 'recovery-accounting',
			})
			const requests = [a, b].map((store) =>
				prepareRecoveryAttempt({
					store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					episodeId: episode.id,
					expectedUsed: '0',
					planId: randomUUID(),
					attemptId: randomUUID(),
					failure: { kind: 'gate', id: f.gate!.gate.id },
				}),
			)
			const outcomes = await Promise.allSettled(requests)
			expect(outcomes.filter((r) => r.status === 'fulfilled')).toHaveLength(1)
			expect(outcomes.filter((r) => r.status === 'rejected')).toHaveLength(1)
			const winner = outcomes.find((r) => r.status === 'fulfilled')
			if (!winner || winner.status !== 'fulfilled') throw new Error('CAS did not produce one durable plan.')
			await expect(
				(async () => {
					throw new Error('downstream launch failed after plan')
				})(),
			).rejects.toThrow(/launch failed/)
			const reopened = await WorkflowStore.open({
				filePath: f.storePath,
				projectRoot: f.repo.root,
				projectId: 'recovery-accounting',
			})
			try {
				expect(await reopened.read(failureEpisodeSchema, episode.id)).toMatchObject({
					used: '1',
					limit: '1',
					open: true,
				})
				expect(await reopened.read(receiptSchema, winner.value.planId)).toMatchObject({
					kind: 'failure-attempt-planned',
					payload: { attemptId: winner.value.attempt.id, ordinal: '2' },
				})
			} finally {
				await Promise.all([reopened.close(), a.close(), b.close()])
			}
		}),
	)

	test(
		'exact S3 continuation reuses the acknowledged producer Attempt without consuming again',
		ownedBody(async () => {
			const { attemptSchema, resourceSchema } = await import('../storages/models.ts')
			const attempts = await f.store.list(attemptSchema)
			expect(attempts).toHaveLength(1)
			const attempt = attempts[0]!
			const resource = (await f.store.list(resourceSchema)).find(
				(row) => row.operationId === f.operation.id && row.kind === 'worktree',
			)!
			const terminal = (await f.store.readHistory(receiptSchema)).find(
				(row) => row.kind === 'execution-terminal' && row.payload.executionId === resource.executionId,
			)!
			const before = await f.store.readHistory(receiptSchema)
			const joined = await readRecoveryContinuation({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				attemptId: attempt.id,
				resourceId: resource.id,
				executionId: resource.executionId!,
				checkpointId: terminal.id,
				workspacePath: f.worktreePath,
				destinationKey: `recovery-${f.operation.id}`,
			})
			expect(joined.attempt).toEqual(attempt)
			expect(await f.store.list(failureEpisodeSchema)).toEqual([])
			expect(await f.store.readHistory(receiptSchema)).toEqual(before)
		}),
	)

	test(
		'explicit persisted Grant replay is idempotent and changed Grant ID reuse refuses',
		ownedBody(async () => {
			const episode = await ensureFailureEpisode({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 0,
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
			const grant = {
				id: randomUUID(),
				changeId: f.changeId,
				operationId: f.operation.id,
				episodeId: episode.id,
				kind: 'recovery' as const,
				count: '2',
				grantedBy: 'not authorization',
				createdAt: stamp,
			}
			const receipt = {
				id: randomUUID(),
				changeId: f.changeId,
				operationId: f.operation.id,
				kind: 'failure-grant-authorized',
				sourceId: f.sourceSha,
				baseId: f.sourceSha,
				payload: { expectedLimit: '0', grant },
				createdAt: stamp,
			}
			await f.store.insertImmutable(receiptSchema, receipt)
			const saved = await applyAuthorizedFailureGrant({
				store: f.store,
				grant,
				authorizationReceiptId: receipt.id,
			})
			expect(saved.limit).toBe('2')
			expect(
				await applyAuthorizedFailureGrant({ store: f.store, grant, authorizationReceiptId: receipt.id }),
			).toEqual(saved)
			await expect(
				applyAuthorizedFailureGrant({
					store: f.store,
					grant: { ...grant, count: '3' },
					authorizationReceiptId: receipt.id,
				}),
			).rejects.toThrow()
		}),
	)

	let reworkOnly: { episode: import('../storages/models.ts').FailureEpisodeRecord; findingId: string }
	beforeEach(async (context) => {
		if (!context.task.name.includes('rework allowance is independent')) return
		const assessment = await runReadOnlyAssessment({
			store: f.store,
			git: createRepoGit(f.repo.root),
			changeId: f.changeId,
			operationId: f.operation.id,
			candidateId: f.producer.candidate!.id,
			resourceId: f.producer.resource.id,
			workspacePath: f.worktreePath,
			role: 'audit',
			runRole: async () => ({
				exitCode: 0,
				raw: '{"result":"findings","summary":"rework","findings":[{"title":"Issue","detail":"Fix","severity":"issue","paths":[]}]}',
			}),
		})
		const findings = await persistAssessmentReportFindings({
			store: f.store,
			assessmentId: assessment.assessment.id,
		})
		const episode = await ensureFailureEpisode({
			store: f.store,
			changeId: f.changeId,
			operationId: f.operation.id,
			revisionId: f.revisionId,
			kind: 'rework',
			projectMaxAttempts: 1,
			failure: { kind: 'finding', id: findings[0]!.finding.id },
		})
		reworkOnly = { episode, findingId: findings[0]!.finding.id }
	})

	test(
		'rework allowance is independent and does not require a Recovery episode',
		ownedBody(async () => {
			const { episode, findingId } = reworkOnly
			const plan = await prepareRecoveryAttempt({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'rework',
				episodeId: episode.id,
				expectedUsed: '0',
				planId: randomUUID(),
				attemptId: randomUUID(),
				failure: { kind: 'finding', id: findingId },
			})
			expect(plan.attempt.reworkEpisodeId).toBe(episode.id)
			expect(plan.attempt.recoveryEpisodeId).toBeNull()
			expect((await f.store.list(failureEpisodeSchema)).map((row) => row.kind)).toEqual(['rework'])
		}),
	)

	test(
		'applied Grant preserves creation identity and permits consumption and later grant replay',
		ownedBody(async () => {
			const failure = { kind: 'gate' as const, id: f.gate!.gate.id }
			const args = {
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery' as const,
			}
			const episode = await ensureFailureEpisode({ ...args, projectMaxAttempts: 0, failure })
			const grant = {
				id: randomUUID(),
				changeId: f.changeId,
				operationId: f.operation.id,
				episodeId: episode.id,
				kind: 'recovery' as const,
				count: '1',
				grantedBy: 'host-authorized',
				createdAt: stamp,
			}
			const authorizationReceiptId = randomUUID()
			await f.store.insertImmutable(receiptSchema, {
				id: authorizationReceiptId,
				changeId: f.changeId,
				operationId: f.operation.id,
				kind: 'failure-grant-authorized',
				sourceId: f.sourceSha,
				baseId: f.sourceSha,
				payload: { expectedLimit: '0', grant },
				createdAt: stamp,
			})
			await applyAuthorizedFailureGrant({ store: f.store, grant, authorizationReceiptId })
			expect((await ensureFailureEpisode({ ...args, projectMaxAttempts: 99, failure })).id).toBe(episode.id)
			const plan = await prepareRecoveryAttempt({
				...args,
				episodeId: episode.id,
				expectedUsed: '0',
				planId: randomUUID(),
				attemptId: randomUUID(),
				failure,
				grantId: grant.id,
			})
			expect(plan.episode).toMatchObject({ used: '1', limit: '1' })
			const grant2 = { ...grant, id: randomUUID() }
			const auth2 = randomUUID()
			await f.store.insertImmutable(receiptSchema, {
				id: auth2,
				changeId: f.changeId,
				operationId: f.operation.id,
				kind: 'failure-grant-authorized',
				sourceId: f.sourceSha,
				baseId: f.sourceSha,
				payload: { expectedLimit: '1', grant: grant2 },
				createdAt: stamp,
			})
			await applyAuthorizedFailureGrant({ store: f.store, grant: grant2, authorizationReceiptId: auth2 })
			expect((await applyAuthorizedFailureGrant({ store: f.store, grant, authorizationReceiptId })).limit).toBe(
				'2',
			)
		}),
	)

	describe('episode-bound success after durable plan', () => {
		let episode: import('../storages/models.ts').FailureEpisodeRecord
		let plan: Awaited<ReturnType<typeof prepareRecoveryAttempt>>
		let produced: Awaited<ReturnType<typeof f.runAttempt>>
		let passed: Awaited<ReturnType<typeof runCandidateGates>>
		beforeEach(async () => {
			episode = await ensureFailureEpisode({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 1,
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
			plan = await prepareRecoveryAttempt({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				episodeId: episode.id,
				expectedUsed: '0',
				planId: randomUUID(),
				attemptId: randomUUID(),
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
		})
		beforeEach(async (context) => {
			if (!context.task.name.includes('multiple real S3 continuations')) {
				produced = await f.runAttempt(plan.attempt, 'ready')
				return
			}
			produced = await f.runAttempt(plan.attempt, 'partial')
		})
		for (const verdict of ['partial', 'ready'] as const)
			beforeEach(async (context) => {
				if (!context.task.name.includes('multiple real S3 continuations')) return
				const { attemptSchema } = await import('../storages/models.ts')
				const actual = (await f.store.read(attemptSchema, plan.attempt.id))!
				const terminal = (await f.store.readHistory(receiptSchema)).find(
					(r) => r.kind === 'execution-terminal' && r.payload.executionId === produced.execution.id,
				)!
				produced = await f.runAttempt(actual, verdict, {
					kind: 'continue',
					resourceId: produced.resource.id,
					executionId: produced.execution.id,
					checkpointId: terminal.id,
				})
			})
		beforeEach(() =>
			proofStage(async () => {
				if (!produced.candidate)
					throw new Error(
						`Actual S3 follow-up refused: ${produced.execution.outcome}; source=${JSON.stringify(produced.source)}`,
					)
				await writeFile(
					path.join(f.repo.root, '.trowel/config.json'),
					JSON.stringify({
						storage: { type: 'json', path: f.storePath },
						harness: { type: 'claude' },
						work: { gate: [':'] },
					}),
				)
				passed = await runCandidateGates({
					store: f.store,
					candidateId: produced.candidate!.id,
					attemptId: plan.attempt.id,
					step: 'repair',
					projectRoot: f.repo.root,
					workspace: f.worktreePath,
				})
			}),
		)
		test(
			'source edit after passed Gate cannot close an episode or write a closure receipt',
			ownedBody(async () => {
				await writeFile(path.join(f.worktreePath, 'README.md'), 'changed after passing Gate\n')
				const before = await f.store.readHistory(receiptSchema)
				await expect(
					closeFailureEpisodeWithEvidence({
						store: f.store,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
					}),
				).rejects.toThrow(/source|current/i)
				expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({ open: true, used: '1' })
				expect(await f.store.readHistory(receiptSchema)).toEqual(before)
				expect(await readFile(path.join(f.worktreePath, 'README.md'), 'utf8')).toBe(
					'changed after passing Gate\n',
				)
			}),
		)

		test(
			'abort during episode closure rolls back projection and closure receipt but retains successful Gate',
			ownedBody(async () => {
				const controller = new AbortController(),
					close = f.store.closeFailureEpisode.bind(f.store)
				const before = await readFile(f.storePath)
				f.store.closeFailureEpisode = async (...args) => {
					const result = await close(...args)
					controller.abort()
					return result
				}
				try {
					await expect(
						closeFailureEpisodeWithEvidence({
							store: f.store,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							signal: controller.signal,
						}),
					).rejects.toThrow(/stopped|abort/)
				} finally {
					f.store.closeFailureEpisode = close
				}
				expect(controller.signal.aborted).toBe(true)
				expect(await readFile(f.storePath)).toEqual(before)
				expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({ open: true, used: '1' })
			}),
		)

		let newerFailedGate: Awaited<ReturnType<typeof runCandidateGates>>
		beforeEach(async (context) => {
			if (
				!context.task.name.includes('a newer failed Gate invalidates') &&
				!context.task.name.includes('sole in-range backdated')
			)
				return
			await writeFile(
				path.join(f.repo.root, '.trowel/config.json'),
				JSON.stringify({
					storage: { type: 'json', path: f.storePath },
					harness: { type: 'claude' },
					work: { gate: ['exit 7'] },
				}),
			)
			newerFailedGate = await runCandidateGates({
				store: f.store,
				candidateId: produced.candidate!.id,
				attemptId: plan.attempt.id,
				step: 'repair',
				projectRoot: f.repo.root,
				workspace: f.worktreePath,
			})
			await writeFile(
				path.join(f.repo.root, '.trowel/config.json'),
				JSON.stringify({
					storage: { type: 'json', path: f.storePath },
					harness: { type: 'claude' },
					work: { gate: [':'] },
				}),
			)
		})

		test(
			'a newer failed Gate invalidates an earlier pass for episode closure',
			ownedBody(async () => {
				expect(newerFailedGate.gate.status).toBe('failed')
				const before = await f.store.readHistory(receiptSchema)
				await expect(
					closeFailureEpisodeWithEvidence({
						store: f.store,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
					}),
				).rejects.toThrow(/latest|policy|current/i)
				expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({ open: true, used: '1' })
				expect(await f.store.readHistory(receiptSchema)).toEqual(before)
			}),
		)

		test(
			'sole in-range backdated closure after a real failed Gate cannot replenish allowance',
			ownedBody(async () => {
				const history = await f.store.readHistory(receiptSchema)
				const terminal = history.find(
					(row) => row.kind === 'verification-gate-terminal' && row.payload.gateId === passed.gate.id,
				)!
				const gap = Date.parse(newerFailedGate.gate.createdAt) - Date.parse(terminal.createdAt)
				expect(gap).toBeGreaterThan(1)
				const closedAt = new Date(Date.parse(terminal.createdAt) + Math.floor(gap / 2)).toISOString()
				expect(terminal.createdAt < closedAt && closedAt < newerFailedGate.gate.createdAt).toBe(true)
				const forgedId = randomUUID()
				const before = await readFile(f.storePath)
				await expect(
					f.store.closeFailureEpisode(episode.id, '1', closedAt, {
						id: forgedId,
						changeId: f.changeId,
						operationId: f.operation.id,
						kind: 'failure-episode-closed',
						sourceId: f.sourceSha,
						baseId: f.sourceSha,
						payload: {
							episodeId: episode.id,
							kind: 'recovery',
							used: '1',
							gateId: passed.gate.id,
							candidateId: produced.candidate!.id,
							executionId: passed.executionId,
							attemptId: plan.attempt.id,
							terminalReceiptId: terminal.id,
						},
						createdAt: closedAt,
					}),
				).rejects.toThrow(/publication|latest|closure/i)
				expect(await readFile(f.storePath)).toEqual(before)
				const held = await ensureFailureEpisode({
					store: f.store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					projectMaxAttempts: 99,
					failure: { kind: 'gate', id: newerFailedGate.gate.id },
					previousClosureReceiptId: forgedId,
				})
				expect(held).toMatchObject({ id: episode.id, used: '1', limit: '1', open: true })
				expect(await readFile(f.storePath)).toEqual(before)
			}),
		)

		test(
			'a changed policy alone cannot close from its old passed evidence',
			ownedBody(async () => {
				await writeFile(
					path.join(f.repo.root, '.trowel/config.json'),
					JSON.stringify({
						storage: { type: 'json', path: f.storePath },
						harness: { type: 'claude' },
						work: { gate: ['printf changed'] },
					}),
				)
				const before = await f.store.readHistory(receiptSchema)
				await expect(
					closeFailureEpisodeWithEvidence({
						store: f.store,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
					}),
				).rejects.toThrow(/policy/)
				expect(await f.store.readHistory(receiptSchema)).toEqual(before)
			}),
		)

		describe('sole forged historical boundary', () => {
			const variants = [
				'minimal',
				'source',
				'base',
				'kind',
				'used',
				'candidate',
				'execution',
				'attempt',
				'terminal',
				'failed-gate',
				'early-time',
				'extra-field',
			]
			let forgedId: string
			let later: Awaited<ReturnType<typeof runCandidateGates>>
			let beforeRefusals: Buffer
			beforeEach(async (context) => {
				const variant = variants.find(
					(v) => context.task.name === `sole ${v} closure cannot authenticate successful history`,
				)!
				const terminal = (await f.store.readHistory(receiptSchema)).find(
					(r) => r.kind === 'verification-gate-terminal' && r.payload.gateId === passed.gate.id,
				)!
				forgedId = randomUUID()
				const payload: Record<string, unknown> = {
					episodeId: episode.id,
					kind: 'recovery',
					used: '1',
					gateId: passed.gate.id,
					candidateId: produced.candidate!.id,
					executionId: passed.executionId,
					attemptId: plan.attempt.id,
					terminalReceiptId: terminal.id,
				}
				if (variant === 'minimal')
					for (const key of Object.keys(payload))
						if (!['episodeId', 'kind'].includes(key)) delete payload[key]
				if (variant === 'kind') payload.kind = 'rework'
				if (variant === 'used') payload.used = '0'
				for (const key of ['candidate', 'execution', 'attempt'])
					if (variant === key) payload[`${key}Id`] = randomUUID()
				if (variant === 'terminal') payload.terminalReceiptId = randomUUID()
				if (variant === 'failed-gate') payload.gateId = f.gate!.gate.id
				if (variant === 'extra-field') payload.assertedSuccess = true
				const closedAt = variant === 'early-time' ? stamp : new Date().toISOString()
				await f.store.closeFailureEpisode(episode.id, '1', closedAt, {
					id: forgedId,
					changeId: f.changeId,
					operationId: f.operation.id,
					kind: 'failure-episode-closed',
					sourceId: variant === 'source' ? 'forged-source' : f.sourceSha,
					baseId: variant === 'base' ? 'forged-base' : f.sourceSha,
					payload,
					createdAt: closedAt,
				})
			})
			beforeEach(async () => {
				await writeFile(
					path.join(f.repo.root, '.trowel/config.json'),
					JSON.stringify({
						storage: { type: 'json', path: f.storePath },
						harness: { type: 'claude' },
						work: { gate: ['exit 7'] },
					}),
				)
				later = await runCandidateGates({
					store: f.store,
					candidateId: produced.candidate!.id,
					attemptId: plan.attempt.id,
					step: 'repair',
					projectRoot: f.repo.root,
					workspace: f.worktreePath,
				})
			})
			beforeEach(async () => {
				beforeRefusals = await readFile(f.storePath)
				await expect(
					ensureFailureEpisode({
						store: f.store,
						changeId: f.changeId,
						operationId: f.operation.id,
						revisionId: f.revisionId,
						kind: 'recovery',
						projectMaxAttempts: 1,
						failure: { kind: 'gate', id: later.gate.id },
						previousClosureReceiptId: forgedId,
					}),
				).rejects.toThrow()
			})
			beforeEach(async () => {
				await expect(
					closeFailureEpisodeWithEvidence({
						store: f.store,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
						closureReceiptId: forgedId,
					}),
				).rejects.toThrow()
			})
			test.each(variants)(
				'sole %s closure cannot authenticate successful history',
				ownedBody(async () => {
					expect(await readFile(f.storePath)).toEqual(beforeRefusals)
					expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({
						used: '1',
						limit: '1',
						open: false,
					})
				}),
			)
		})

		describe('explicit episode boundary after successful closure', () => {
			let closureId: string
			let later: Awaited<ReturnType<typeof runCandidateGates>>
			let explicitlyOpened: import('../storages/models.ts').FailureEpisodeRecord
			beforeEach(async () => {
				closureId = randomUUID()
				await closeFailureEpisodeWithEvidence({
					store: f.store,
					episodeId: episode.id,
					expectedUsed: '1',
					gateId: passed.gate.id,
					closureReceiptId: closureId,
				})
			})
			beforeEach(() =>
				proofStage(async () => {
					await writeFile(
						path.join(f.repo.root, '.trowel/config.json'),
						JSON.stringify({
							storage: { type: 'json', path: f.storePath },
							harness: { type: 'claude' },
							work: { gate: ['exit 7'] },
						}),
					)
					later = await runCandidateGates({
						store: f.store,
						candidateId: produced.candidate!.id,
						attemptId: plan.attempt.id,
						step: 'repair',
						projectRoot: f.repo.root,
						workspace: f.worktreePath,
					})
				}),
			)
			beforeEach(async (context) => {
				if (!context.task.name.includes('later actual S3 Candidate')) return
				const nextAttempt = {
					...plan.attempt,
					id: randomUUID(),
					ordinal: '3',
					budget: '0',
					recoveryEpisodeId: null,
				}
				const next = await f.runAttempt(nextAttempt, 'ready')
				if (!next.candidate) throw new Error(`Later actual S3 Candidate refused: ${next.execution.outcome}`)
				later = await runCandidateGates({
					store: f.store,
					candidateId: next.candidate.id,
					attemptId: nextAttempt.id,
					step: 'repair',
					projectRoot: f.repo.root,
					workspace: f.worktreePath,
				})
			})
			beforeEach(async (context) => {
				if (!context.task.name.includes('later actual S3 Candidate')) return
				explicitlyOpened = await ensureFailureEpisode({
					store: f.store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					projectMaxAttempts: 1,
					failure: { kind: 'gate', id: later.gate.id },
					previousClosureReceiptId: closureId,
				})
			})
			test(
				'later actual S3 Candidate does not revoke a unique historical closure boundary',
				ownedBody(async () => {
					expect(later.gate.candidateId).not.toBe(produced.candidate!.id)
					expect(later.gate.status).toBe('failed')
					expect(explicitlyOpened).toMatchObject({ used: '0', limit: '1', open: true })
					expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({
						used: '1',
						open: false,
					})
				}),
			)

			test.each([
				'candidate-admitted',
				'execution-terminal',
				'failure-attempt-planned',
				'failure-episode-opened',
			])(
				'ambiguous historical %s proof cannot authenticate the sole closure',
				ownedBody(async (kind) => {
					const history = await f.store.readHistory(receiptSchema)
					const row = history.find(
						(r) =>
							r.kind === kind &&
							(kind === 'candidate-admitted' || kind === 'execution-terminal'
								? r.payload.candidateId === produced.candidate!.id
								: r.payload.episodeId === episode.id),
					)!
					await f.store.insertImmutable(receiptSchema, { ...row, id: randomUUID() })
					const before = await readFile(f.storePath)
					await expect(
						ensureFailureEpisode({
							store: f.store,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 1,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(before)
				}),
			)

			test.each([
				'terminal-copy',
				'terminal-foreign-domain',
				'gate-execution-foreign-domain',
				'consumed-copy',
				'consumed-foreign-domain',
				'continued-missing-prior',
				'continued-foreign-domain',
				'continued-fork',
			])(
				'conflicting historical ledger %s cannot authenticate the sole closure',
				ownedBody(async (variant) => {
					const history = await f.store.readHistory(receiptSchema)
					if (variant === 'gate-execution-foreign-domain') {
						const { executionSchema } = await import('../storages/models.ts')
						const execution = (await f.store.read(executionSchema, passed.executionId!))!
						await f.store.insertImmutable(executionSchema, {
							...execution,
							id: randomUUID(),
							operationId: randomUUID(),
						})
					} else {
						const terminal = history.find(
							(r) => r.kind === 'verification-gate-terminal' && r.payload.gateId === passed.gate.id,
						)!
						const consumed = history.find(
							(r) => r.kind === 'execution-attempt-consumed' && r.payload.attemptId === plan.attempt.id,
						)!
						const row = variant.startsWith('terminal') ? terminal : consumed
						const conflicting = { ...row, id: randomUUID(), payload: { ...row.payload } }
						if (variant.includes('foreign-domain')) conflicting.operationId = randomUUID()
						if (variant.startsWith('terminal')) conflicting.payload.outcome = 'failed'
						if (variant.startsWith('continued')) {
							conflicting.kind = 'execution-attempt-continued'
							conflicting.payload.priorExecutionId =
								variant === 'continued-missing-prior' ? randomUUID() : produced.execution.id
						}
						await f.store.insertImmutable(receiptSchema, conflicting)
						if (variant.startsWith('continued')) {
							const reservation = history.find(
								(r) =>
									r.kind === 'execution-resource-reserved' && r.payload.attemptId === plan.attempt.id,
							)!
							await f.store.insertImmutable(receiptSchema, {
								...reservation,
								id: randomUUID(),
								operationId: conflicting.operationId,
								kind: 'execution-resource-continuation-reserved',
								payload: {
									...reservation.payload,
									priorExecutionId: conflicting.payload.priorExecutionId,
								},
							})
						}
					}
					const before = await readFile(f.storePath)
					await expect(
						closeFailureEpisodeWithEvidence({
							store: f.store,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).rejects.toThrow()
					await expect(
						ensureFailureEpisode({
							store: f.store,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 1,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(before)
				}),
			)

			test(
				'forged second closure receipt cannot replenish a consumed default allowance',
				ownedBody(async () => {
					const real = (await f.store.read(receiptSchema, closureId))!
					const forged = {
						...real,
						id: randomUUID(),
						sourceId: 'forged-source',
						baseId: 'forged-base',
						payload: { episodeId: episode.id, kind: 'recovery' },
					}
					await f.store.insertImmutable(receiptSchema, forged)
					expect(later.gate.status).toBe('failed')
					expect(later.gate.createdAt > real.createdAt).toBe(true)
					const before = await readFile(f.storePath)
					await expect(
						ensureFailureEpisode({
							store: f.store,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 1,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: forged.id,
						}),
					).rejects.toThrow(/closure/i)
					expect(await readFile(f.storePath)).toEqual(before)
					expect(await f.store.list(failureEpisodeSchema)).toEqual([
						expect.objectContaining({ id: episode.id, used: '1', limit: '1', open: false }),
					])
				}),
			)

			let competingClosure: import('../storages/models.ts').ReceiptRecord
			let beforeCompetingRefusals: Buffer
			beforeEach(async (context) => {
				const match =
					/^competing (copy|foreign-domain|wrong-used|false-proof|different-time) closure history/.exec(
						context.task.name,
					)
				if (!match) return
				const variant = match[1]
				const real = (await f.store.read(receiptSchema, closureId))!
				const competing = { ...real, id: randomUUID() }
				if (variant === 'foreign-domain') competing.operationId = randomUUID()
				if (variant === 'wrong-used') competing.payload = { ...real.payload, used: '0' }
				if (variant === 'false-proof') competing.payload = { ...real.payload, gateId: later.gate.id }
				if (variant === 'different-time') competing.createdAt = stamp
				await f.store.insertImmutable(receiptSchema, competing)
				competingClosure = competing
				beforeCompetingRefusals = await readFile(f.storePath)
			})
			for (const target of ['real', 'competing']) {
				beforeEach(async (context) => {
					if (!context.task.name.startsWith('competing ')) return
					const id = target === 'real' ? closureId : competingClosure.id
					await expect(
						ensureFailureEpisode({
							store: f.store,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 1,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: id,
						}),
					).rejects.toThrow(/closure/i)
				})
				beforeEach(async (context) => {
					if (!context.task.name.startsWith('competing ')) return
					const id = target === 'real' ? closureId : competingClosure.id
					await expect(
						closeFailureEpisodeWithEvidence({
							store: f.store,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: id,
						}),
					).rejects.toThrow(/closure/i)
				})
			}
			test.each(['copy', 'foreign-domain', 'wrong-used', 'false-proof', 'different-time'])(
				'competing %s closure history holds even the real closure ID',
				ownedBody(async () => {
					expect(await readFile(f.storePath)).toEqual(beforeCompetingRefusals)
				}),
			)

			test(
				'sole backdated closure published after genuine failure cannot authenticate historical replay',
				ownedBody(async () => {
					// Retain genuine producer records and timestamps; corrupt only closure
					// publication order to reproduce historical data lacking a real cutoff.
					await f.store.close()
					const raw = JSON.parse(await readFile(f.storePath, 'utf8')) as Record<
						string,
						Record<string, import('../storages/models.ts').ReceiptRecord>
					>
					const receipts = raw[receiptSchema.name]!,
						closure = receipts[closureId]!
					delete receipts[closureId]
					receipts[closureId] = closure
					await writeFile(f.storePath, JSON.stringify(raw))
					const reopened = await WorkflowStore.open({
						filePath: f.storePath,
						projectRoot: f.repo.root,
						projectId: 'recovery-accounting',
					})
					try {
						const before = await readFile(f.storePath)
						await expect(
							ensureFailureEpisode({
								store: reopened,
								changeId: f.changeId,
								operationId: f.operation.id,
								revisionId: f.revisionId,
								kind: 'recovery',
								projectMaxAttempts: 1,
								failure: { kind: 'gate', id: later.gate.id },
								previousClosureReceiptId: closureId,
							}),
						).rejects.toThrow(/publication|closure/i)
						expect(await readFile(f.storePath)).toEqual(before)
						expect(await reopened.read(failureEpisodeSchema, episode.id)).toMatchObject({
							used: '1',
							limit: '1',
							open: false,
						})
					} finally {
						await reopened.close()
					}
				}),
			)

			const latePublicationKinds = [
				'candidate-admitted',
				'execution-terminal',
				'execution-resource-stopped',
				'execution-inputs-applied',
				'worktree-inputs-created',
				'execution-attempt-consumed',
				'execution-resource-reserved',
				'verification-gate-resource-reserved',
				'verification-gate-terminal',
				'failure-episode-opened',
				'failure-attempt-planned',
			]
			let latePublicationRow: import('../storages/models.ts').ReceiptRecord
			let latePublicationStore: WorkflowStore
			let latePublicationBefore: Buffer
			const latePublicationKind = (name: string): string | null =>
				/^required historical ([a-z-]+) published after closure refuses replay and new allowance$/.exec(
					name,
				)?.[1] ?? null
			beforeEach((context) =>
				proofStage(async () => {
					const kind = latePublicationKind(context.task.name)
					if (!kind) return
					// Move one genuine receipt only. Preserve every ID, payload, timestamp,
					// projection and later Gate; JSON property order is the real adapter seam.
					await f.store.close()
					const raw = JSON.parse(await readFile(f.storePath, 'utf8')) as Record<
						string,
						Record<string, import('../storages/models.ts').ReceiptRecord>
					>
					const receipts = raw[receiptSchema.name]!
					const row = Object.values(receipts).find(
						(r) =>
							r.kind === kind &&
							(kind.startsWith('failure-')
								? r.payload.episodeId === episode.id
								: kind.startsWith('verification-gate-')
									? r.payload.gateId === passed.gate.id
									: kind === 'candidate-admitted'
										? r.payload.candidateId === produced.candidate!.id
										: kind === 'worktree-inputs-created'
											? r.id === f.prepared.inputApplicationReceiptId
											: kind === 'execution-inputs-applied'
												? r.id === produced.execution.metadata.inputApplicationReceiptId
												: r.payload.executionId === produced.execution.id ||
													r.payload.attemptId === plan.attempt.id),
					)!
					expect(row).toBeDefined()
					const original = structuredClone(raw)
					delete receipts[row.id]
					receipts[row.id] = row
					expect(raw).toEqual(original)
					latePublicationRow = row
					await writeFile(f.storePath, JSON.stringify(raw))
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (!latePublicationKind(context.task.name)) return
					const reopened = await WorkflowStore.open({
						filePath: f.storePath,
						projectRoot: f.repo.root,
						projectId: 'recovery-accounting',
					})
					latePublicationStore = reopened
					addCleanup(() => reopened.close())
					const publications = await reopened.readReceiptPublicationHistory()
					expect(publications.at(-1)).toEqual(latePublicationRow)
					expect(publications.findIndex((r) => r.id === latePublicationRow.id)).toBeGreaterThan(
						publications.findIndex((r) => r.id === closureId),
					)
					latePublicationBefore = await readFile(f.storePath)
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (!latePublicationKind(context.task.name)) return
					await expect(
						closeFailureEpisodeWithEvidence({
							store: latePublicationStore,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(latePublicationBefore)
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (!latePublicationKind(context.task.name)) return
					await expect(
						ensureFailureEpisode({
							store: latePublicationStore,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 99,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(latePublicationBefore)
				}),
			)
			test.each(latePublicationKinds)(
				'required historical %s published after closure refuses replay and new allowance',
				ownedBody(async () => {
					expect(await readFile(f.storePath)).toEqual(latePublicationBefore)
					expect(await latePublicationStore.list(failureEpisodeSchema)).toEqual([
						expect.objectContaining({ id: episode.id, used: '1', limit: '1', open: false }),
					])
				}),
			)

			const causalOrderVariants = [
				'admission-after-terminal',
				'stop-after-gate',
				'stop-after-gate-reservation',
				'inputs-after-admission',
			]
			const causalOrderVariant = (name: string): string | null =>
				/^required historical causal order ([a-z-]+) refuses even inside closure cutoff$/.exec(name)?.[1] ??
				null
			let causalOrderMoved: import('../storages/models.ts').ReceiptRecord
			let causalOrderStore: WorkflowStore
			let causalOrderBefore: Buffer
			beforeEach(async (context) => {
				const variant = causalOrderVariant(context.task.name)
				if (!variant) return
				await f.store.close()
				const raw = JSON.parse(await readFile(f.storePath, 'utf8')) as Record<
					string,
					Record<string, import('../storages/models.ts').ReceiptRecord>
				>
				const receipts = raw[receiptSchema.name]!,
					rows = Object.values(receipts)
				const moved = rows.find((r) =>
					variant === 'admission-after-terminal'
						? r.kind === 'candidate-admitted' && r.payload.candidateId === produced.candidate!.id
						: variant.startsWith('stop-after-gate')
							? r.kind === 'execution-resource-stopped' && r.payload.executionId === produced.execution.id
							: r.id === produced.execution.metadata.inputApplicationReceiptId,
				)!
				const after = rows.find((r) =>
					variant === 'admission-after-terminal'
						? r.kind === 'execution-terminal' && r.payload.executionId === produced.execution.id
						: variant === 'stop-after-gate'
							? r.kind === 'verification-gate-terminal' && r.payload.gateId === passed.gate.id
							: variant === 'stop-after-gate-reservation'
								? r.kind === 'verification-gate-resource-reserved' &&
									r.payload.gateId === passed.gate.id
								: r.kind === 'candidate-admitted' && r.payload.candidateId === produced.candidate!.id,
				)!
				const reordered = rows.filter((r) => r.id !== moved.id)
				reordered.splice(reordered.findIndex((r) => r.id === after.id) + 1, 0, moved)
				raw[receiptSchema.name] = Object.fromEntries(reordered.map((r) => [r.id, r]))
				expect(raw).toEqual(JSON.parse(await readFile(f.storePath, 'utf8')))
				await writeFile(f.storePath, JSON.stringify(raw))
				causalOrderMoved = moved
			})
			beforeEach(async (context) => {
				if (!causalOrderVariant(context.task.name)) return
				const reopened = await WorkflowStore.open({
					filePath: f.storePath,
					projectRoot: f.repo.root,
					projectId: 'recovery-accounting',
				})
				causalOrderStore = reopened
				addCleanup(() => reopened.close())
				const moved = causalOrderMoved
				const publications = await reopened.readReceiptPublicationHistory()
				expect(publications.findIndex((r) => r.id === moved.id)).toBeLessThan(
					publications.findIndex((r) => r.id === closureId),
				)
				causalOrderBefore = await readFile(f.storePath)
			})
			beforeEach(async (context) => {
				if (!causalOrderVariant(context.task.name)) return
				const reopened = causalOrderStore
				await expect(
					closeFailureEpisodeWithEvidence({
						store: reopened,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
						closureReceiptId: closureId,
					}),
				).rejects.toThrow()
			})
			beforeEach(async (context) => {
				if (!causalOrderVariant(context.task.name)) return
				const reopened = causalOrderStore
				await expect(
					ensureFailureEpisode({
						store: reopened,
						changeId: f.changeId,
						operationId: f.operation.id,
						revisionId: f.revisionId,
						kind: 'recovery',
						projectMaxAttempts: 1,
						failure: { kind: 'gate', id: later.gate.id },
						previousClosureReceiptId: closureId,
					}),
				).rejects.toThrow()
			})
			test.each(causalOrderVariants)(
				'required historical causal order %s refuses even inside closure cutoff',
				ownedBody(async () => {
					const before = causalOrderBefore
					expect(await readFile(f.storePath)).toEqual(before)
				}),
			)

			let canonicalClosureStore: WorkflowStore
			let canonicalClosureBefore: Buffer
			let canonicalClosureNext: import('../storages/models.ts').FailureEpisodeRecord
			const canonicalClosureCase = (name: string) =>
				name === 'canonical closure publication survives JSON reopen before later-failure admission'
			beforeEach(async (context) => {
				if (!canonicalClosureCase(context.task.name)) return
				await f.store.close()
			})
			beforeEach(async (context) => {
				if (!canonicalClosureCase(context.task.name)) return
				const reopened = await WorkflowStore.open({
					filePath: f.storePath,
					projectRoot: f.repo.root,
					projectId: 'recovery-accounting',
				})
				canonicalClosureStore = reopened
				addCleanup(() => reopened.close())
				canonicalClosureBefore = await readFile(f.storePath)
			})
			beforeEach(async (context) => {
				if (!canonicalClosureCase(context.task.name)) return
				const reopened = canonicalClosureStore
				expect(
					await closeFailureEpisodeWithEvidence({
						store: reopened,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
						closureReceiptId: closureId,
					}),
				).toMatchObject({ used: '1', open: false })
			})
			beforeEach(async (context) => {
				if (!canonicalClosureCase(context.task.name)) return
				const before = canonicalClosureBefore
				expect(await readFile(f.storePath)).toEqual(before)
			})
			beforeEach(async (context) => {
				if (!canonicalClosureCase(context.task.name)) return
				const reopened = canonicalClosureStore
				canonicalClosureNext = await ensureFailureEpisode({
					store: reopened,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					projectMaxAttempts: 1,
					failure: { kind: 'gate', id: later.gate.id },
					previousClosureReceiptId: closureId,
				})
			})
			test(
				'canonical closure publication survives JSON reopen before later-failure admission',
				ownedBody(async () => {
					const next = canonicalClosureNext
					expect(next).toMatchObject({ used: '0', limit: '1', open: true })
				}),
			)

			const predecessorStopVariants = [
				'first-foreign-domain',
				'first-wrong-stop',
				'first-wrong-execution',
				'second-foreign-domain',
				'second-wrong-stop',
				'second-wrong-execution',
			]
			let predecessorStopStore: WorkflowStore | null = null
			let predecessorStopBefore: Buffer
			beforeEach((context) =>
				proofStage(async () => {
					const prefix = 'multiple real S3 continuations reject competing predecessor Resource stop '
					if (!context.task.name.startsWith(prefix)) return
					const variant = context.task.name.slice(prefix.length)
					const history = await f.store.readReceiptPublicationHistory()
					const reservations = history.filter(
						(r) =>
							(r.kind === 'execution-resource-reserved' ||
								r.kind === 'execution-resource-continuation-reserved') &&
							r.payload.attemptId === plan.attempt.id,
					)
					expect(reservations).toHaveLength(3)
					const predecessorId = reservations[variant.startsWith('first') ? 0 : 1]!.payload.executionId
					const stops = history.filter(
						(r) => r.kind === 'execution-resource-stopped' && r.payload.executionId === predecessorId,
					)
					expect(stops).toHaveLength(1)
					const original = stops[0]!,
						conflicting = { ...original, id: randomUUID(), payload: { ...original.payload } }
					if (variant.endsWith('foreign-domain')) conflicting.operationId = randomUUID()
					else if (variant.endsWith('wrong-execution')) conflicting.payload.executionId = randomUUID()
					else conflicting.payload.stopReceiptId = randomUUID()
					await f.store.insertImmutable(receiptSchema, conflicting)
					expect(await f.store.read(receiptSchema, original.id)).toEqual(original)
					expect(await f.store.read(receiptSchema, conflicting.id)).toEqual(conflicting)
					await f.store.close()
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (
						!context.task.name.startsWith(
							'multiple real S3 continuations reject competing predecessor Resource stop ',
						)
					)
						return
					const reopened = await WorkflowStore.open({
						filePath: f.storePath,
						projectRoot: f.repo.root,
						projectId: 'recovery-accounting',
					})
					predecessorStopStore = reopened
					addCleanup(async () => {
						await reopened.close()
						predecessorStopStore = null
					})
					predecessorStopBefore = await readFile(f.storePath)
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (
						!context.task.name.startsWith(
							'multiple real S3 continuations reject competing predecessor Resource stop ',
						)
					)
						return
					await expect(
						closeFailureEpisodeWithEvidence({
							store: predecessorStopStore!,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(predecessorStopBefore)
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (
						!context.task.name.startsWith(
							'multiple real S3 continuations reject competing predecessor Resource stop ',
						)
					)
						return
					await expect(
						ensureFailureEpisode({
							store: predecessorStopStore!,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 99,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(predecessorStopBefore)
				}),
			)
			test.each(predecessorStopVariants)(
				'multiple real S3 continuations reject competing predecessor Resource stop %s',
				ownedBody(async () => {
					expect(await readFile(f.storePath)).toEqual(predecessorStopBefore)
					expect(await predecessorStopStore!.list(failureEpisodeSchema)).toEqual([
						expect.objectContaining({ id: episode.id, used: '1', limit: '1', open: false }),
					])
				}),
			)

			const latePredecessorKinds = [
				'execution-attempt-continued',
				'execution-resource-continuation-reserved',
				'execution-resource-stopped',
			]
			let latePredecessorStore: WorkflowStore
			let latePredecessorBefore: Buffer
			const latePredecessorKind = (name: string): string | null =>
				/^multiple real S3 continuations reject predecessor ([a-z-]+) published after closure$/.exec(
					name,
				)?.[1] ?? null
			beforeEach((context) =>
				proofStage(async () => {
					const kind = latePredecessorKind(context.task.name)
					if (!kind) return
					await f.store.close()
					const raw = JSON.parse(await readFile(f.storePath, 'utf8')) as Record<
						string,
						Record<string, import('../storages/models.ts').ReceiptRecord>
					>
					const receipts = raw[receiptSchema.name]!,
						rows = Object.values(receipts)
					const reservation = rows.find(
						(r) => r.kind === 'execution-resource-reserved' && r.payload.attemptId === plan.attempt.id,
					)!
					const row = rows.find(
						(r) =>
							r.kind === kind &&
							(kind === 'execution-resource-stopped'
								? r.payload.executionId === reservation.payload.executionId
								: r.payload.attemptId === plan.attempt.id),
					)!
					const original = structuredClone(raw)
					delete receipts[row.id]
					receipts[row.id] = row
					expect(raw).toEqual(original)
					await writeFile(f.storePath, JSON.stringify(raw))
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (!latePredecessorKind(context.task.name)) return
					const reopened = await WorkflowStore.open({
						filePath: f.storePath,
						projectRoot: f.repo.root,
						projectId: 'recovery-accounting',
					})
					latePredecessorStore = reopened
					addCleanup(() => reopened.close())
					latePredecessorBefore = await readFile(f.storePath)
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (!latePredecessorKind(context.task.name)) return
					await expect(
						closeFailureEpisodeWithEvidence({
							store: latePredecessorStore,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).rejects.toThrow()
				}),
			)
			beforeEach((context) =>
				proofStage(async () => {
					if (!latePredecessorKind(context.task.name)) return
					await expect(
						ensureFailureEpisode({
							store: latePredecessorStore,
							changeId: f.changeId,
							operationId: f.operation.id,
							revisionId: f.revisionId,
							kind: 'recovery',
							projectMaxAttempts: 1,
							failure: { kind: 'gate', id: later.gate.id },
							previousClosureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(latePredecessorBefore)
				}),
			)
			test.each(latePredecessorKinds)(
				'multiple real S3 continuations reject predecessor %s published after closure',
				ownedBody(async () => {
					expect(await readFile(f.storePath)).toEqual(latePredecessorBefore)
				}),
			)

			test(
				'multiple real S3 continuations preserve a unique historical closure and consumed allowance',
				ownedBody(async () => {
					const history = await f.store.readReceiptPublicationHistory()
					const claims = history.filter(
						(r) =>
							(r.kind === 'execution-attempt-consumed' || r.kind === 'execution-attempt-continued') &&
							r.payload.attemptId === plan.attempt.id,
					)
					expect(claims.map((r) => r.kind)).toEqual([
						'execution-attempt-consumed',
						'execution-attempt-continued',
						'execution-attempt-continued',
					])
					const reservations = history.filter(
						(r) =>
							(r.kind === 'execution-resource-reserved' ||
								r.kind === 'execution-resource-continuation-reserved') &&
							r.payload.attemptId === plan.attempt.id,
					)
					expect(reservations).toHaveLength(3)
					for (const reservation of reservations) {
						const terminal = history.filter(
							(r) =>
								r.kind === 'execution-terminal' &&
								r.payload.executionId === reservation.payload.executionId,
						)
						const stops = history.filter(
							(r) =>
								r.kind === 'execution-resource-stopped' &&
								r.payload.executionId === reservation.payload.executionId,
						)
						expect(terminal).toHaveLength(1)
						expect(stops).toHaveLength(1)
						expect(stops[0]!.payload).toMatchObject({
							resourceId: produced.resource.id,
							stopReceiptId: terminal[0]!.id,
						})
					}
					const before = await readFile(f.storePath)
					expect(
						await closeFailureEpisodeWithEvidence({
							store: f.store,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).toMatchObject({ used: '1', limit: '1', open: false })
					expect(await readFile(f.storePath)).toEqual(before)
				}),
			)

			test(
				'exact historical closure replay remains read-only after later failure and source edit',
				ownedBody(async () => {
					await writeFile(
						path.join(f.worktreePath, 'README.md'),
						'later failing source must not revoke prior closure\n',
					)
					const before = await readFile(f.storePath)
					expect(
						await closeFailureEpisodeWithEvidence({
							store: f.store,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).toEqual(await f.store.read(failureEpisodeSchema, episode.id))
					expect(await readFile(f.storePath)).toEqual(before)
				}),
			)

			beforeEach(async (context) => {
				if (!context.task.name.includes('new identity/config cannot silently replenish')) return
				const args = {
					store: f.store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery' as const,
					projectMaxAttempts: 99,
					failure: { kind: 'gate' as const, id: later.gate.id },
				}
				await expect(ensureFailureEpisode(args)).rejects.toThrow(/explicit successful prior closure/)
			})
			beforeEach(async (context) => {
				if (!context.task.name.includes('new identity/config cannot silently replenish')) return
				explicitlyOpened = await ensureFailureEpisode({
					store: f.store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					projectMaxAttempts: 1,
					failure: { kind: 'gate', id: later.gate.id },
					previousClosureReceiptId: closureId,
				})
			})
			test(
				'new identity/config cannot silently replenish; explicit later-failure boundary may open new episode',
				ownedBody(async () => {
					const opened = explicitlyOpened
					expect(opened.id).not.toBe(episode.id)
					expect(opened).toMatchObject({ used: '0', limit: '1', open: true })
					expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({
						used: '1',
						limit: '1',
						open: false,
					})
					const creation = (await f.store.readHistory(receiptSchema)).find(
						(row) => row.kind === 'failure-episode-opened' && row.payload.episodeId === opened.id,
					)!
					expect(creation.payload.previousClosureReceiptId).toBe(closureId)
				}),
			)
		})

		test(
			'actual successful Gate closes consumed episode with no refund',
			ownedBody(async () => {
				const closureReceiptId = randomUUID()
				const closureArgs = {
					store: f.store,
					episodeId: episode.id,
					expectedUsed: '1',
					gateId: passed.gate.id,
					closureReceiptId,
				}
				const closed = await closeFailureEpisodeWithEvidence(closureArgs)
				expect(await closeFailureEpisodeWithEvidence(closureArgs)).toEqual(closed)
				expect(closed).toMatchObject({ used: '1', limit: '1', open: false })
				const receipt = (await f.store.readHistory(receiptSchema)).find(
					(row) => row.kind === 'failure-episode-closed',
				)!
				expect(receipt.payload).toMatchObject({
					episodeId: episode.id,
					used: '1',
					gateId: passed.gate.id,
					attemptId: plan.attempt.id,
				})
			}),
		)
	})

	describe('immutable rework Finding opening', () => {
		let audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
		let initial: Awaited<ReturnType<typeof persistAssessmentReportFindings>>[number]
		let episode: import('../storages/models.ts').FailureEpisodeRecord
		let plan: Awaited<ReturnType<typeof prepareRecoveryAttempt>>
		let produced: Awaited<ReturnType<typeof f.runAttempt>>
		let passed: Awaited<ReturnType<typeof runCandidateGates>>
		let closureId: string
		let review: Awaited<ReturnType<typeof runReadOnlyAssessment>>
		beforeEach(async () => {
			audit = await runReadOnlyAssessment({
				store: f.store,
				git: createRepoGit(f.repo.root),
				changeId: f.changeId,
				operationId: f.operation.id,
				candidateId: f.producer.candidate!.id,
				resourceId: f.producer.resource.id,
				workspacePath: f.worktreePath,
				role: 'audit',
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'rework opening',
						findings: [
							{ title: 'Original issue', detail: 'Verify independently.', severity: 'issue', paths: [] },
						],
					}),
				}),
			})
		})
		beforeEach(async () => {
			initial = (await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id }))[0]!
		})
		beforeEach(async () => {
			episode = await ensureFailureEpisode({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'rework',
				projectMaxAttempts: 1,
				failure: { kind: 'finding', id: initial.finding.id },
			})
			plan = await prepareRecoveryAttempt({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'rework',
				episodeId: episode.id,
				expectedUsed: '0',
				planId: randomUUID(),
				attemptId: randomUUID(),
				failure: { kind: 'finding', id: initial.finding.id },
			})
			await writeFile(
				path.join(f.repo.root, '.trowel/config.json'),
				JSON.stringify({
					storage: { type: 'json', path: f.storePath },
					harness: { type: 'claude' },
					work: { gate: [':'] },
				}),
			)
		})
		beforeEach(async () => {
			// The real verifier requires the Finding's original Candidate to remain current.
			// Verify before launching the new planned S3 Candidate; never restore a projection timestamp.
			review = await runReadOnlyAssessment({
				store: f.store,
				git: createRepoGit(f.repo.root),
				changeId: f.changeId,
				operationId: f.operation.id,
				candidateId: f.producer.candidate!.id,
				resourceId: f.producer.resource.id,
				workspacePath: f.worktreePath,
				role: 'review',
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'triage',
						summary: 'verify original issue',
						dispositions: [
							{
								findingId: initial.finding.id,
								disposition: 'verified',
								rationale: 'Independent Gate required.',
							},
						],
						targetedVerification: [
							{
								findingId: initial.finding.id,
								evidenceRefs: [],
								rationale: 'Verify current original Candidate.',
							},
						],
					}),
				}),
			})
		})
		beforeEach(async () => {
			const admitted = await admitTargetedVerification({
				store: f.store,
				git: createRepoGit(f.repo.root),
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: initial.finding.id, phase: 'change-assess' }],
			})
			expect(admitted[0]!.finding.disposition).toBe('verified')
			expect(admitted[0]!.finding.createdAt > episode.createdAt).toBe(true)
			expect(await f.store.read(receiptSchema, initial.receipt.id)).toEqual(initial.receipt)
		})
		beforeEach(async () => {
			produced = await f.runAttempt(plan.attempt, 'ready')
		})
		beforeEach(async () => {
			if (!produced.candidate) throw new Error(`Rework S3 producer refused: ${produced.execution.outcome}`)
			passed = await runCandidateGates({
				store: f.store,
				candidateId: produced.candidate.id,
				attemptId: plan.attempt.id,
				step: 'repair',
				projectRoot: f.repo.root,
				workspace: f.worktreePath,
			})
		})
		beforeEach(async () => {
			closureId = randomUUID()
			await closeFailureEpisodeWithEvidence({
				store: f.store,
				episodeId: episode.id,
				expectedUsed: '1',
				gateId: passed.gate.id,
				closureReceiptId: closureId,
			})
		})
		test(
			'real Finding disposition timestamp cannot revoke the rework historical closure',
			ownedBody(async () => {
				const before = await readFile(f.storePath)
				expect(
					await closeFailureEpisodeWithEvidence({
						store: f.store,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
						closureReceiptId: closureId,
					}),
				).toMatchObject({ kind: 'rework', used: '1', limit: '1', open: false })
				expect(await readFile(f.storePath)).toEqual(before)
			}),
		)
		let laterFinding: Awaited<ReturnType<typeof persistAssessmentReportFindings>>[number]
		let laterAudit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
		beforeEach(async (context) => {
			if (!context.task.name.includes('later genuine Finding opens')) return
			laterAudit = await runReadOnlyAssessment({
				store: f.store,
				git: createRepoGit(f.repo.root),
				changeId: f.changeId,
				operationId: f.operation.id,
				candidateId: produced.candidate!.id,
				resourceId: produced.resource.id,
				workspacePath: f.worktreePath,
				role: 'audit',
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'later issue',
						findings: [
							{ title: 'New issue', detail: 'Later independent failure.', severity: 'issue', paths: [] },
						],
					}),
				}),
			})
		})
		beforeEach(async (context) => {
			if (!context.task.name.includes('later genuine Finding opens')) return
			laterFinding = (
				await persistAssessmentReportFindings({ store: f.store, assessmentId: laterAudit.assessment.id })
			)[0]!
		})
		test(
			'later genuine Finding opens a fresh rework episode without revoking the resolved original closure',
			ownedBody(async () => {
				expect(laterFinding.receipt.createdAt > (await f.store.read(receiptSchema, closureId))!.createdAt).toBe(
					true,
				)
				const next = await ensureFailureEpisode({
					store: f.store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'rework',
					projectMaxAttempts: 1,
					failure: { kind: 'finding', id: laterFinding.finding.id },
					previousClosureReceiptId: closureId,
				})
				expect(next).toMatchObject({ kind: 'rework', used: '0', limit: '1', open: true })
				expect(next.id).not.toBe(episode.id)
				expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({
					used: '1',
					limit: '1',
					open: false,
				})
			}),
		)
		test.each(['source', 'assessment', 'payload', 'time'])(
			'sole malformed immutable rework Finding %s proof cannot authenticate closure',
			ownedBody(async (variant) => {
				// Corrupt only the persisted original receipt; retain the real producer chain
				// and genuine resolved Finding projection. Reopen through the actual reader.
				await f.store.close()
				const raw = JSON.parse(await readFile(f.storePath, 'utf8')) as Record<
					string,
					Record<string, import('../storages/models.ts').ReceiptRecord>
				>
				const row = raw[receiptSchema.name]![initial.receipt.id]!
				if (variant === 'source') row.sourceId = 'invented-source'
				if (variant === 'assessment') row.payload.assessmentId = randomUUID()
				if (variant === 'payload')
					row.payload.finding = { ...initial.payload, detail: 'Invented original detail' }
				if (variant === 'time') row.createdAt = raw[receiptSchema.name]![closureId]!.createdAt
				await writeFile(f.storePath, JSON.stringify(raw))
				const reopened = await WorkflowStore.open({
					filePath: f.storePath,
					projectRoot: f.repo.root,
					projectId: 'recovery-accounting',
				})
				try {
					const before = await readFile(f.storePath)
					await expect(
						closeFailureEpisodeWithEvidence({
							store: reopened,
							episodeId: episode.id,
							expectedUsed: '1',
							gateId: passed.gate.id,
							closureReceiptId: closureId,
						}),
					).rejects.toThrow()
					expect(await readFile(f.storePath)).toEqual(before)
				} finally {
					await reopened.close()
				}
			}),
		)
		test.each(['copy', 'foreign-domain', 'wrong-assessment', 'changed-payload'])(
			'conflicting original rework Finding %s cannot authenticate closure',
			ownedBody(async (variant) => {
				const row = { ...initial.receipt, id: randomUUID(), payload: { ...initial.receipt.payload } }
				if (variant === 'foreign-domain') row.operationId = randomUUID()
				if (variant === 'wrong-assessment') row.payload.assessmentId = randomUUID()
				if (variant === 'changed-payload')
					row.payload.finding = { ...initial.payload, title: 'Invented original' }
				await f.store.insertImmutable(receiptSchema, row)
				const before = await readFile(f.storePath)
				await expect(
					closeFailureEpisodeWithEvidence({
						store: f.store,
						episodeId: episode.id,
						expectedUsed: '1',
						gateId: passed.gate.id,
						closureReceiptId: closureId,
					}),
				).rejects.toThrow()
				expect(await readFile(f.storePath)).toEqual(before)
			}),
		)
	})

	test(
		'stopped Operation cannot consume or extend any allowance',
		ownedBody(async () => {
			const episode = await ensureFailureEpisode({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 1,
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
			const current = (await f.store.read(operationSchema, f.operation.id))!
			await f.store.appendReceiptAndTransition(
				operationSchema,
				current.id,
				{ desiredControl: 'running' },
				{
					id: randomUUID(),
					changeId: f.changeId,
					operationId: current.id,
					kind: 'test-stop',
					sourceId: current.expectedSource,
					baseId: current.expectedBase,
					payload: {},
					createdAt: stamp,
				},
				(row) => ({ ...row, desiredControl: 'stopping' as const }),
			)
			const before = await f.store.readHistory(receiptSchema)
			await expect(
				prepareRecoveryAttempt({
					store: f.store,
					changeId: f.changeId,
					operationId: f.operation.id,
					revisionId: f.revisionId,
					kind: 'recovery',
					episodeId: episode.id,
					expectedUsed: '0',
					planId: randomUUID(),
					attemptId: randomUUID(),
					failure: { kind: 'gate', id: f.gate!.gate.id },
				}),
			).rejects.toThrow(/stopped/)
			expect(await f.store.readHistory(receiptSchema)).toEqual(before)
			expect((await f.store.read(failureEpisodeSchema, episode.id))!.used).toBe('0')
		}),
	)

	test(
		'closure refuses bool/copied Gate assertions without exact passing producer evidence',
		ownedBody(async () => {
			const episode = await ensureFailureEpisode({
				store: f.store,
				changeId: f.changeId,
				operationId: f.operation.id,
				revisionId: f.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 1,
				failure: { kind: 'gate', id: f.gate!.gate.id },
			})
			await expect(
				closeFailureEpisodeWithEvidence({
					store: f.store,
					episodeId: episode.id,
					expectedUsed: '0',
					gateId: f.gate!.gate.id,
				}),
			).rejects.toThrow(/passed Gate/)
			await expect(
				closeFailureEpisodeWithEvidence({
					store: f.store,
					episodeId: episode.id,
					expectedUsed: '0',
					gateId: randomUUID(),
				}),
			).rejects.toThrow()
			expect(await f.store.read(failureEpisodeSchema, episode.id)).toMatchObject({ open: true, used: '0' })
		}),
	)
})
