import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from 'vitest'

import {
	assessmentSchema,
	candidateSchema,
	executionSchema,
	findingSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	revisionSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { admitTargetedVerification, listCurrentFindings, persistAssessmentReportFindings } from './findings.ts'

const stamp = '2026-11-26T00:00:00.000Z'
// Yield real ownership boundaries, not manufactured evidence or shared Candidates.
async function* prepareCandidate(policy: string[], cleanups: Array<() => Promise<void>>) {
	const repo = await setupTestRepo({ prefix: 'trowel-findings-producer-' })
	let root: string | null = null
	let workspacePath: string | null = null
	let store: WorkflowStore | null = null
	cleanups.push(
		async () => {
			await store?.close()
		},
		async () => {
			if (workspacePath) await exec('git', ['-C', repo.root, 'worktree', 'remove', '--force', workspacePath])
		},
		async () => {
			await repo.cleanup()
		},
		async () => {
			if (root) await rm(root, { recursive: true, force: true })
		},
	)
	yield 'repo-created'
	root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-findings-store-'))
	const storePath = path.join(root, 'workflow.json')
	await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
	await writeFile(
		path.join(repo.root, '.trowel/config.json'),
		JSON.stringify({
			storage: { type: 'json', path: storePath },
			harness: { type: 'claude' },
			work: { gate: policy },
		}),
	)
	await exec('git', ['-C', repo.root, 'add', '.trowel/config.json'])
	await exec('git', [
		'-C',
		repo.root,
		'-c',
		'user.name=Finding Fixture',
		'-c',
		'user.email=findings@example.test',
		'commit',
		'-q',
		'-m',
		'configure finding verification',
	])
	yield 'config-committed'
	store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: repo.root,
		projectId: 'finding-producer',
		initialize: true,
	})
	const git = createRepoGit(repo.root)
	const sourceSha = await git.resolveRef('HEAD', repo.root)
	const revisionId = randomUUID(),
		operationId = randomUUID(),
		branch = `finding-${randomUUID()}`
	await exec('git', ['-C', repo.root, 'branch', branch, sourceSha])
	const operation = {
		id: operationId,
		changeId: '1',
		revisionId,
		kind: 'implement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: stamp,
	}
	await store.admitChange(
		{
			id: '1',
			title: 'Finding verification',
			body: 'Real S3/S4 proof.',
			targetBranch: 'main',
			changeBranch: branch,
			createdAt: stamp,
			closedAt: null,
			activeRevisionId: revisionId,
			materialization: {},
		},
		{
			id: randomUUID(),
			changeId: '1',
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
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: stamp,
		approvedBy: 'fixture',
	})
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId: '1',
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: stamp,
	})
	yield 'operation-admitted'
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: [] })
	workspacePath = prepared.worktreePath
	yield 'worktree-prepared'
	const script =
		"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],out=JSON.parse(fs.readFileSync(p,'utf8'));fs.writeFileSync('README.md','actual findings candidate\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['-c','user.name=Finding Fixture','-c','user.email=findings@example.test','commit','-q','-m','real findings candidate']);out.verdict='ready';out.notes='Committed candidate.';fs.writeFileSync(p,JSON.stringify(out))"
	const produced = await runOwnedExecution({
		store,
		git,
		operation,
		workspacePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		attempt: {
			id: randomUUID(),
			changeId: '1',
			operationId,
			ordinal: '1',
			budget: '0',
			consumedAt: stamp,
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
		},
		destinationKey: `finding-${operationId}`,
		instructions: 'Produce committed candidate.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async (cwd) =>
			Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${sourceSha}..HEAD`])).stdout.trim()),
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'Produce committed candidate.',
			contextSnapshot: {},
			configIdentity: 'finding-fixture',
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
	if (!produced.candidate) throw new Error(`Real producer did not admit candidate: ${produced.execution.outcome}`)
	const candidate = produced.candidate
	return {
		store,
		git,
		repo,
		operation,
		candidate,
		workspacePath,
		produced,
		prepareAudit: () =>
			runReadOnlyAssessment({
				store: store!,
				git,
				changeId: '1',
				operationId,
				candidateId: candidate.id,
				resourceId: produced.resource.id,
				workspacePath: prepared.worktreePath,
				role: 'audit',
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'two scoped findings',
						findings: [
							{ title: 'one', detail: 'Must verify', severity: 'issue', paths: ['README.md'] },
							{ title: 'two', detail: 'Unrelated blocker', severity: 'blocker', paths: [] },
						],
					}),
				}),
			}),
		initializeFindings: async (audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>) => {
			const findings = await persistAssessmentReportFindings({
				store: store!,
				assessmentId: audit.assessment.id,
				now: () => stamp,
			})
			return { audit, findings }
		},
		review: (raw: unknown) =>
			runReadOnlyAssessment({
				store: store!,
				git,
				changeId: '1',
				operationId,
				candidateId: candidate.id,
				resourceId: produced.resource.id,
				workspacePath: prepared.worktreePath,
				role: 'review',
				runRole: async () => ({ exitCode: 0, raw: JSON.stringify(raw) }),
			}),
		reopen: async () => {
			await store!.close()
			store = await WorkflowStore.open({
				filePath: storePath,
				projectRoot: repo.root,
				projectId: 'finding-producer',
			})
			return store
		},
	}
}

type CandidateSetup = ReturnType<typeof prepareCandidate>
type CandidateFixture =
	Awaited<ReturnType<CandidateSetup['next']>> extends IteratorResult<string, infer Result> ? Result : never

function candidateSetup(
	register: typeof beforeEach,
	policy: () => string[],
	accept: (fixture: CandidateFixture) => void,
) {
	let setup: CandidateSetup | undefined
	const cleanups: Array<() => Promise<void>> = []
	const pending = new Set<Promise<unknown>>()
	async function run<T>(work: Promise<T>): Promise<T> {
		pending.add(work)
		try {
			return await work
		} finally {
			pending.delete(work)
		}
	}
	register(() => {
		setup = prepareCandidate(policy(), cleanups)
	})
	for (const stage of [
		'repo-created',
		'config-committed',
		'operation-admitted',
		'worktree-prepared',
		'candidate-produced',
	]) {
		register(async () => {
			const result = await run(setup!.next())
			if (stage === 'candidate-produced') {
				if (!result.done) throw new Error('Real Findings producer did not finish.')
				accept(result.value)
			} else if (result.done || result.value !== stage) throw new Error(`Findings setup did not finish ${stage}.`)
		})
	}
	const teardown = register === beforeAll ? afterAll : afterEach
	// Default Vitest stack teardown runs in reverse registration order.
	// Drain first, then close Store, remove worktree, delete Repo, delete Store root.
	for (const index of [3, 2, 1, 0])
		teardown(async () => {
			await cleanups[index]?.()
			if (index === 3) cleanups.length = 0
		})
	teardown(async () => {
		// Vitest timeouts do not cancel JS; settle owned work before deleting its Repo.
		await Promise.allSettled([...pending])
		await setup?.return(undefined as never)
		setup = undefined
	})
	return { run, test: (name: string, body: () => Promise<void>) => test(name, () => run(body())) }
}

function report(
	findingId: string,
	disposition: 'verified' | 'not-applicable' = 'verified',
): import('./verdict.ts').ReviewReport {
	return {
		result: 'triage',
		summary: 'host verification needed',
		dispositions: [{ findingId, disposition, rationale: 'Independent verification' }],
		targetedVerification:
			disposition === 'not-applicable' ? [] : [{ findingId, evidenceRefs: [], rationale: 'Verify candidate' }],
	}
}

describe('real S3 producer -> assessment -> finding -> S4 Gate', () => {
	let audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
	let base: CandidateFixture
	let f: CandidateFixture & Awaited<ReturnType<CandidateFixture['initializeFindings']>>
	let review: Awaited<ReturnType<CandidateFixture['review']>>
	const setup = candidateSetup(
		beforeEach,
		() => ['test -f README.md'],
		(fixture) => {
			base = fixture
		},
	)
	beforeEach(async () => {
		audit = await setup.run(base.prepareAudit())
	})
	beforeEach(async () => {
		f = { ...base, ...(await setup.run(base.initializeFindings(audit))) }
	})
	beforeEach(async (context) => {
		const requested = report(
			f.findings[0]!.finding.id,
			context.task.name.includes('agent-only') ? 'not-applicable' : 'verified',
		)
		if (context.task.name.includes('missing targeted')) requested.targetedVerification = []
		review = await setup.run(f.review(requested))
	})

	setup.test('persists original findings with null feedback and exact source evidence, then reopens', async () => {
		expect(f.findings[0]!.finding).toMatchObject({
			changeId: '1',
			operationId: f.operation.id,
			feedbackId: null,
			disposition: 'unresolved',
			verificationRefs: [],
		})
		const reopened = await f.reopen()
		const loaded = await listCurrentFindings({ store: reopened, changeId: '1', operationId: f.operation.id })
		expect(loaded).toHaveLength(2)
		expect(loaded[0]!.payload).toMatchObject({
			candidateId: f.candidate.id,
			revisionId: f.operation.revisionId,
			sourceKey: f.audit.sourceKey,
		})
		expect(await reopened.read(receiptSchema, f.findings[0]!.receipt.id)).toEqual(f.findings[0]!.receipt)
	})

	setup.test('refuses missing targeted proof for a verified disposition before any Gate or writes', async () => {
		const before = await f.store.readHistory(receiptSchema)
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [],
			}),
		).rejects.toThrow(/without an independently bound/i)
		expect(await f.store.readHistory(receiptSchema)).toEqual(before)
		expect(await f.store.readHistory(gateSchema)).toEqual([])
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
	})

	setup.test('rejects detached reports before executing any Gate or disposition effect', async () => {
		const before = await f.store.readHistory(receiptSchema)
		const legacy = { report: report(f.findings[1]!.finding.id) }
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
				...legacy,
			}),
		).rejects.toThrow(/detached|persisted.*report/i)
		expect(await f.store.readHistory(gateSchema)).toEqual([])
		expect(await f.store.readHistory(receiptSchema)).toEqual(before)
	})

	setup.test('rejects agent-only not-applicable and foreign plans without invoking opaque verifier', async () => {
		let calls = 0
		const legacy = {
			verifyTargeted: async () => {
				calls += 1
				return { passed: true, evidenceRefs: [randomUUID()] }
			},
		}
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [],
				...legacy,
			}),
		).rejects.toThrow(/not-applicable/i)
		expect(calls).toBe(0)
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
		expect(await f.store.readHistory(gateSchema)).toEqual([])
	})

	setup.test('refuses foreign host verification plans before any Gate', async () => {
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: randomUUID(), phase: 'change-assess' }],
			}),
		).rejects.toThrow(/exactly cover/i)
		expect(await f.store.readHistory(gateSchema)).toEqual([])
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
	})

	setup.test('refuses changed source before Gate launch and preserves source and unresolved findings', async () => {
		await writeFile(path.join(f.workspacePath, 'README.md'), 'changed after review\n')
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
			}),
		).rejects.toThrow(/source|clean committed/i)
		expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toBe('changed after review\n')
		expect(await f.store.readHistory(gateSchema)).toEqual([])
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
	})

	describe.each(['late source edit', 'duplicate terminal proof', 'late stop'] as const)(
		'final admission fence: %s',
		(race) => {
			let error: unknown
			beforeEach(async () => {
				let observations = 0
				const git = {
					...f.git,
					observeSourceState: async (...args: Parameters<NonNullable<typeof f.git.observeSourceState>>) => {
						const observed = await f.git.observeSourceState!(...args)
						observations += 1
						if (observations === 2 && race === 'late source edit')
							await writeFile(path.join(f.workspacePath, 'README.md'), 'late forbidden edit\n')
						if (observations === 2 && race === 'duplicate terminal proof') {
							const terminal = (await f.store.readHistory(receiptSchema)).find(
								(row) => row.kind === 'verification-gate-terminal',
							)!
							await f.store.insertImmutable(receiptSchema, { ...terminal, id: randomUUID() })
						}
						if (observations === 3 && race === 'late stop')
							await f.store.appendReceiptAndTransition(
								operationSchema,
								f.operation.id,
								{ desiredControl: 'running' },
								{
									id: randomUUID(),
									changeId: '1',
									operationId: f.operation.id,
									kind: 'fixture-late-stop',
									sourceId: f.operation.expectedSource,
									baseId: f.operation.expectedBase,
									payload: {},
									createdAt: stamp,
								},
								(row) => ({ ...row, desiredControl: 'stopping' as const }),
							)
						return observed
					},
				}
				try {
					await setup.run(
						admitTargetedVerification({
							store: f.store,
							git,
							assessmentId: review.assessment.id,
							verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
						}),
					)
				} catch (caught) {
					error = caught
				}
			})
			setup.test('retains real Gate history but refuses disposition without current unique proof', async () => {
				expect(error).toBeInstanceOf(Error)
				expect(String(error)).toMatch(/source|terminal|stale|clean committed/i)
				expect((await f.store.readHistory(gateSchema))[0]).toMatchObject({ status: 'passed' })
				expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
				expect(
					(await f.store.readHistory(receiptSchema)).some(
						(row) => row.kind === 'finding-targeted-verification',
					),
				).toBe(false)
				if (race === 'late source edit')
					expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toBe(
						'late forbidden edit\n',
					)
			})
		},
	)

	setup.test('refuses a newer Candidate and never selects an implicit latest Gate', async () => {
		const newerAt = new Date(new Date(f.candidate.createdAt).getTime() + 1).toISOString()
		await f.store.insertImmutable(candidateSchema, { ...f.candidate, id: randomUUID(), createdAt: newerAt })
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
			}),
		).rejects.toThrow(/stale/i)
		expect(await f.store.readHistory(gateSchema)).toEqual([])
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
	})

	setup.test('refuses stopped operation before disposition persistence', async () => {
		await f.store.appendReceiptAndTransition(
			operationSchema,
			f.operation.id,
			{ desiredControl: 'running' },
			{
				id: randomUUID(),
				changeId: '1',
				operationId: f.operation.id,
				kind: 'fixture-stop',
				sourceId: f.operation.expectedSource,
				baseId: f.operation.expectedBase,
				payload: {},
				createdAt: stamp,
			},
			(row) => ({ ...row, desiredControl: 'stopping' as const }),
		)
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
			}),
		).rejects.toThrow(/stale/i)
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
		expect(await f.store.readHistory(gateSchema)).toEqual([])
		expect(await f.store.read(assessmentSchema, review.assessment.id)).toEqual(review.assessment)
	})
})

describe.each([
	{ name: 'failed', policy: ['exit 7'] },
	{ name: 'empty', policy: [] },
	{ name: 'source-mutating', policy: ["printf 'forbidden edit\\n' >> README.md"] },
])('$name real Gate cannot clear a finding', ({ name, policy }) => {
	let audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
	let base: CandidateFixture
	let f: CandidateFixture & Awaited<ReturnType<CandidateFixture['initializeFindings']>>
	let review: Awaited<ReturnType<CandidateFixture['review']>>
	const setup = candidateSetup(
		beforeEach,
		() => policy,
		(fixture) => {
			base = fixture
		},
	)
	beforeEach(async () => {
		audit = await setup.run(base.prepareAudit())
	})
	beforeEach(async () => {
		f = { ...base, ...(await setup.run(base.initializeFindings(audit))) }
	})
	beforeEach(async () => {
		review = await setup.run(f.review(report(f.findings[0]!.finding.id)))
	})
	let error: unknown
	beforeEach(async () => {
		try {
			await setup.run(
				admitTargetedVerification({
					store: f.store,
					git: f.git,
					assessmentId: review.assessment.id,
					verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
				}),
			)
		} catch (caught) {
			error = caught
		}
	})
	setup.test('preserves unresolved disposition and does not issue verification receipts', async () => {
		expect(error).toBeInstanceOf(Error)
		expect(String(error)).toMatch(/passed Gate|source|current verification|clean committed/i)
		expect((await f.store.read(findingSchema, f.findings[0]!.finding.id))!.disposition).toBe('unresolved')
		expect(
			(await f.store.readHistory(receiptSchema)).some((row) => row.kind === 'finding-targeted-verification'),
		).toBe(false)
		if (name === 'source-mutating')
			expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toContain('forbidden edit')
	})
})

describe('successful real verification pipeline', () => {
	let audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
	let base: CandidateFixture
	let f: CandidateFixture & Awaited<ReturnType<CandidateFixture['initializeFindings']>>
	let review: Awaited<ReturnType<CandidateFixture['review']>>
	const setup = candidateSetup(
		beforeAll,
		() => ["printf 'checked λ\\n'; printf 'diagnostic\\n' >&2", 'test -f README.md'],
		(fixture) => {
			base = fixture
		},
	)
	beforeAll(async () => {
		audit = await setup.run(base.prepareAudit())
	})
	beforeAll(async () => {
		f = { ...base, ...(await setup.run(base.initializeFindings(audit))) }
	})
	beforeAll(async () => {
		review = await setup.run(f.review(report(f.findings[0]!.finding.id)))
	})
	let admitted: Awaited<ReturnType<typeof admitTargetedVerification>>
	// Gate processes, source observations and durable admission are fixture work.
	// Keep their own unchanged 10s hook budget separate from readback assertions.
	beforeAll(async () => {
		admitted = await setup.run(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
			}),
		)
	})

	setup.test('joins actual ordered Gate, terminal and output proof without clearing unrelated findings', async () => {
		expect(admitted[0]!.finding.disposition).toBe('verified')
		expect(admitted[0]!.finding.verificationRefs).toHaveLength(2)
		expect((await f.store.read(findingSchema, f.findings[1]!.finding.id))!.disposition).toBe('unresolved')
		const proof = (await f.store.readHistory(receiptSchema)).find(
			(row) => row.kind === 'finding-targeted-verification',
		)!
		const gate = await f.store.read(gateSchema, String(proof.payload.gateId))
		expect(gate).toMatchObject({
			candidateId: f.candidate.id,
			sourceKey: review.sourceKey,
			status: 'passed',
			step: 'change-assess',
		})
		expect(gate!.commands).toHaveLength(2)
		expect((await f.store.readOutputChunks(String(proof.payload.executionId))).length).toBeGreaterThan(0)
	})

	setup.test('refuses a repeated admission before launching a second Gate', async () => {
		const before = await f.store.readHistory(receiptSchema)
		await expect(
			admitTargetedVerification({
				store: f.store,
				git: f.git,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: f.findings[0]!.finding.id, phase: 'change-assess' }],
			}),
		).rejects.toThrow(/already verified/i)
		expect(await f.store.readHistory(gateSchema)).toHaveLength(1)
		expect(await f.store.readHistory(receiptSchema)).toEqual(before)
	})

	setup.test('reopens exact verification receipts, Gate execution and Finding projection', async () => {
		const proof = (await f.store.readHistory(receiptSchema)).find(
			(row) => row.kind === 'finding-targeted-verification',
		)!
		const reopened = await f.reopen()
		expect(await reopened.read(receiptSchema, proof.id)).toEqual(proof)
		expect(await reopened.read(executionSchema, String(proof.payload.executionId))).toMatchObject({
			outcome: 'passed',
		})
		expect(
			(await listCurrentFindings({ store: reopened, changeId: '1' })).find(
				(row) => row.finding.id === admitted[0]!.finding.id,
			)!.finding,
		).toEqual(admitted[0]!.finding)
	})
})
