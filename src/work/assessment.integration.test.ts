import { randomUUID } from 'node:crypto'
import { writeFileSync } from 'node:fs'
import { mkdtemp, mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterAll, beforeAll, beforeEach, describe, expect, test } from 'vitest'

import {
	assessmentSchema,
	changeSchema,
	executionSchema,
	findingSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { persistAssessmentFindings, persistAssessmentReportFindings } from './findings.ts'

const stores: WorkflowStore[] = []
const cleanups: Array<() => Promise<void>> = []

const timestamp = '2026-11-26T00:00:00.000Z'

afterAll(async () => {
	await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()))
	await Promise.all(stores.splice(0).map((store) => store.close().catch(() => undefined)))
})

async function prepareCandidate() {
	const repo = await setupTestRepo({ prefix: 'trowel-assessment-producer-' })
	const storeRoot = await mkdtemp(path.join(tmpdir(), 'trowel-assessment-store-'))
	const storePath = path.join(storeRoot, 'nested', 'workflow.json')
	await mkdir(path.dirname(storePath), { recursive: true })
	let store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: repo.root,
		projectId: 'assessment-producer-integration',
		initialize: true,
	})
	stores.push(store)
	cleanups.push(async () => {
		await Promise.all([
			exec('git', ['-C', repo.root, 'worktree', 'list', '--porcelain']).then(async ({ stdout }) => {
				for (const entry of stdout.split(/\n\n/)) {
					const worktreePath = /^worktree (.+)$/m.exec(entry)?.[1]
					if (worktreePath && worktreePath !== repo.root)
						await exec('git', ['-C', repo.root, 'worktree', 'remove', '--force', worktreePath])
				}
			}),
			store.close().catch(() => undefined),
		])
		await repo.cleanup()
		await rm(storeRoot, { recursive: true, force: true })
	})

	const changeId = '1'
	const revisionId = randomUUID()
	const operationId = randomUUID()
	const attemptId = randomUUID()
	const candidateBranch = `assessment-${randomUUID()}`
	const git = createRepoGit(repo.root)
	const sourceSha = await git.resolveRef('HEAD', repo.root)
	await exec('git', ['-C', repo.root, 'branch', candidateBranch, sourceSha])
	const change = {
		id: changeId,
		title: 'Producer assessment',
		body: 'Real S3 candidate.',
		targetBranch: 'main',
		changeBranch: candidateBranch,
		createdAt: timestamp,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const revision = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: { title: change.title },
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'integration fixture',
	}
	const operation = {
		id: operationId,
		changeId,
		revisionId,
		kind: 'implement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${candidateBranch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: timestamp,
	}
	const attempt = {
		id: attemptId,
		changeId,
		operationId,
		ordinal: '1',
		budget: '0',
		consumedAt: timestamp,
		recoveryEpisodeId: null,
		reworkEpisodeId: null,
		grantId: null,
	}
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: timestamp,
	})
	await store.insertImmutable(revisionSchema, revision)
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: timestamp,
	})
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: [] })
	const script = [
		"const fs=require('node:fs')",
		"const cp=require('node:child_process')",
		'const outputPath=process.argv[1]',
		"const output=JSON.parse(fs.readFileSync(outputPath,'utf8'))",
		"fs.writeFileSync('README.md','actual S3 candidate\\n')",
		"cp.execFileSync('git',['add','README.md'])",
		"cp.execFileSync('git',['-c','user.name=Assessment Fixture','-c','user.email=assessment@example.test','commit','-q','-m','actual S3 candidate'])",
		"output.verdict='ready';output.notes='Committed candidate.';fs.writeFileSync(outputPath,JSON.stringify(output))",
	].join(';')
	return {
		store,
		storePath,
		storeRoot,
		repo,
		git,
		operation,
		attempt,
		workspacePath: prepared.worktreePath,
		run: async () => {
			const result = await runOwnedExecution({
				store,
				git,
				operation,
				attempt,
				workspacePath: prepared.worktreePath,
				inputApplicationReceiptId: prepared.inputApplicationReceiptId,
				destinationKey: `assessment-${operationId}`,
				instructions: 'Implement the fixture candidate.',
				contextSnapshot: {},
				maxConcurrent: 1,
				commitCount: async (workspacePath) =>
					Number(
						(
							await exec('git', ['-C', workspacePath, 'rev-list', '--count', `${sourceSha}..HEAD`])
						).stdout.trim(),
					),
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					instructions: 'Implement the fixture candidate.',
					contextSnapshot: {},
					configIdentity: 'assessment-integration',
					launch: async ({ outputPath }) => {
						const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')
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
			if (!result.candidate)
				throw new Error(`Real S3 producer did not admit its Candidate: ${result.execution.outcome}`)
			return { candidate: result.candidate, resource: result.resource, execution: result.execution }
		},
		reopen: async () => {
			await store.close()
			store = await WorkflowStore.open({
				filePath: storePath,
				projectRoot: repo.root,
				projectId: 'assessment-producer-integration',
			})
			stores.push(store)
			return store
		},
	}
}

describe('S3 producer to read-only assessment integration', () => {
	let fixture: Awaited<ReturnType<typeof prepareCandidate>>
	let produced: Awaited<ReturnType<Awaited<ReturnType<typeof prepareCandidate>>['run']>>
	beforeAll(async () => {
		fixture = await prepareCandidate()
	})
	beforeAll(async () => {
		produced = await fixture.run()
	})
	const candidateFixture = () => ({
		...fixture,
		...produced,
		reopen: async () => {
			const reopened = await fixture.reopen()
			fixture.store = reopened
			return reopened
		},
	})
	test('admits the real producer-owned transport and reopens exact assessment evidence', async () => {
		const f = candidateFixture()
		let roleInvocations = 0
		const result = await runReadOnlyAssessment({
			store: f.store,
			git: f.git,
			changeId: f.operation.changeId,
			operationId: f.operation.id,
			candidateId: f.candidate.id,
			resourceId: f.resource.id,
			role: 'audit',
			workspacePath: f.workspacePath,
			now: () => timestamp,
			runRole: async (invocation) => {
				roleInvocations += 1
				expect(invocation.source.head).toBe(f.candidate.sourceSha)
				return { exitCode: 0, raw: '{"result":"pass","summary":"S3 candidate checked","findings":[]}' }
			},
		})
		expect(roleInvocations).toBe(1)
		expect(result.assessment).toMatchObject({
			candidateId: f.candidate.id,
			operationId: f.operation.id,
			role: 'audit',
			sourceKey: result.sourceKey,
		})
		expect(result.receipt).toMatchObject({
			kind: 'assessment-admitted',
			sourceId: f.candidate.sourceSha,
			baseId: f.candidate.baseSha,
			payload: {
				executionId: f.execution.id,
				candidateId: f.candidate.id,
				resourceId: f.resource.id,
				sourceKey: result.sourceKey,
			},
		})

		const reopened = await f.reopen()
		expect(await reopened.read(assessmentSchema, result.assessment.id)).toEqual(result.assessment)
		expect(await reopened.read(receiptSchema, result.receipt.id)).toEqual(result.receipt)
		expect(await reopened.read(executionSchema, f.execution.id)).toEqual(f.execution)
		expect(await reopened.read(resourceSchema, f.resource.id)).toEqual(f.resource)
		expect(await reopened.read(operationSchema, f.operation.id)).toMatchObject({
			id: f.operation.id,
			changeId: f.operation.changeId,
			expectedSource: f.operation.expectedSource,
			expectedBase: f.operation.expectedBase,
			attemptCount: '1',
		})
		expect(await reopened.read(changeSchema, f.operation.changeId)).not.toBeNull()
	})

	test.each(['digest', 'identity'] as const)(
		'refuses a real S3 transport with changed %s before role execution',
		async (change) => {
			const f = candidateFixture()
			const transport = f.resource.metadata.transport as { path: string }
			const previousBytes = await readFile(transport.path)
			let roleInvocations = 0
			const assessmentsBefore = await f.store.list(assessmentSchema)
			if (change === 'digest')
				await writeFile(transport.path, Buffer.concat([previousBytes, Buffer.from('\nmanual edit')]))
			else await rename(transport.path, `${transport.path}.preserved`)
			try {
				await expect(
					runReadOnlyAssessment({
						store: f.store,
						git: f.git,
						changeId: f.operation.changeId,
						operationId: f.operation.id,
						candidateId: f.candidate.id,
						resourceId: f.resource.id,
						role: 'classifier',
						workspacePath: f.workspacePath,
						runRole: async () => {
							roleInvocations += 1
							return {
								exitCode: 0,
								raw: '{"cause":"inconclusive","evidence":[],"proposal":"human","explanation":"ignored"}',
							}
						},
					}),
				).rejects.toThrow(/transport (bytes do not match|identity changed)|ENOENT/i)
				expect(roleInvocations).toBe(0)
				expect(await f.store.list(assessmentSchema)).toEqual(assessmentsBefore)
				if (change === 'digest')
					expect(await readFile(transport.path)).toEqual(
						Buffer.concat([previousBytes, Buffer.from('\nmanual edit')]),
					)
				else expect(await readFile(`${transport.path}.preserved`)).toEqual(previousBytes)
			} finally {
				if (change === 'digest') await writeFile(transport.path, previousBytes)
				else if (
					await readFile(`${transport.path}.preserved`).then(
						() => true,
						() => false,
					)
				)
					await rename(`${transport.path}.preserved`, transport.path)
			}
		},
	)

	test('does not exempt arbitrary .trowel report paths from candidate source observation', async () => {
		const f = candidateFixture()
		const reportPath = path.join(f.workspacePath, '.trowel', 'report.json')
		await writeFile(reportPath, '{"verdict":"ready"}')
		let roleInvocations = 0
		try {
			await expect(
				runReadOnlyAssessment({
					store: f.store,
					git: f.git,
					changeId: f.operation.changeId,
					operationId: f.operation.id,
					candidateId: f.candidate.id,
					resourceId: f.resource.id,
					role: 'audit',
					workspacePath: f.workspacePath,
					runRole: async () => {
						roleInvocations += 1
						return { exitCode: 0, raw: '{"result":"pass","summary":"ignored","findings":[]}' }
					},
				}),
			).rejects.toThrow(/execution transport identity changed|not a clean committed Candidate/i)
			expect(roleInvocations).toBe(0)
			expect(await readFile(reportPath, 'utf8')).toBe('{"verdict":"ready"}')
		} finally {
			await rm(reportPath, { force: true })
		}
	})
})

describe('real Audit findings require current source at admission', () => {
	let fixture: Awaited<ReturnType<typeof prepareCandidate>>
	let produced: Awaited<ReturnType<Awaited<ReturnType<typeof prepareCandidate>>['run']>>
	let audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
	beforeEach(async () => {
		fixture = await prepareCandidate()
	})
	beforeEach(async () => {
		produced = await fixture.run()
	})
	beforeEach(async () => {
		audit = await runReadOnlyAssessment({
			store: fixture.store,
			git: fixture.git,
			changeId: fixture.operation.changeId,
			operationId: fixture.operation.id,
			candidateId: produced.candidate.id,
			resourceId: produced.resource.id,
			role: 'audit',
			workspacePath: fixture.workspacePath,
			runRole: async () => ({
				exitCode: 0,
				raw: '{"result":"findings","summary":"source-bound finding","findings":[{"title":"issue","detail":"verify current source","severity":"issue","paths":["README.md"]}]}',
			}),
		})
	})
	test('refuses a source edit after initial observation at the final Finding write fence', async () => {
		const changed = 'late changed-after-observation bytes\n'
		const before = await fixture.store.readHistory(receiptSchema)
		await expect(
			persistAssessmentFindings({
				store: fixture.store,
				assessmentId: audit.assessment.id,
				findings: [
					{ title: 'issue', detail: 'verify current source', severity: 'issue', paths: ['README.md'] },
				],
				now: () => {
					writeFileSync(path.join(fixture.workspacePath, 'README.md'), changed)
					return timestamp
				},
			}),
		).rejects.toThrow(/source|clean committed/i)
		expect(await fixture.store.list(findingSchema)).toEqual([])
		expect(await fixture.store.readHistory(receiptSchema)).toEqual(before)
		expect(await readFile(path.join(fixture.workspacePath, 'README.md'), 'utf8')).toBe(changed)
	})

	test.each(['direct', 'report'] as const)(
		'refuses %s Finding admission after source drift with no Finding or receipt writes',
		async (entry) => {
			const changed = 'preserve changed-after-Audit bytes\n'
			await writeFile(path.join(fixture.workspacePath, 'README.md'), changed)
			const before = await fixture.store.readHistory(receiptSchema)
			const args = { store: fixture.store, assessmentId: audit.assessment.id }
			const admission =
				entry === 'report'
					? persistAssessmentReportFindings(args)
					: persistAssessmentFindings({
							...args,
							findings: [
								{
									title: 'issue',
									detail: 'verify current source',
									severity: 'issue',
									paths: ['README.md'],
								},
							],
						})
			await expect(admission).rejects.toThrow(/source|clean committed/i)
			expect(await fixture.store.list(findingSchema)).toEqual([])
			expect(await fixture.store.readHistory(receiptSchema)).toEqual(before)
			expect(await readFile(path.join(fixture.workspacePath, 'README.md'), 'utf8')).toBe(changed)
		},
	)
})
