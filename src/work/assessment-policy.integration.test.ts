import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { afterEach, beforeEach, describe, expect, test as registerTest, type TestContext } from 'vitest'

import { spawnHarness as spawnProcess, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	assessmentSchema,
	attemptSchema,
	executionSchema,
	gateSchema,
	failureEpisodeSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type OperationRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runConfiguredAssessment, verifyOperationCandidate } from './assessment-policy.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { runCandidateGates } from './gates.ts'

let fixture: Awaited<ReturnType<typeof prepare>>
let testContext: TestContext
const lifetime = new FixtureLifetime()

const withinOriginalBudget = (context: TestContext, body: () => Promise<void>) =>
	lifetime.run(async () => {
		const started = performance.now()
		await body()
		const elapsed = performance.now() - started
		Object.assign(context.task.meta, { callbackElapsedMs: elapsed })
		// Vitest's aggregate result duration includes beforeEach/afterEach. Measure
		// the complete behavior here independently of setup/drain, without relocation.
		expect(
			elapsed,
			`${context.task.name} exceeded its original 5000ms callback budget (${elapsed}ms)`,
		).toBeLessThanOrEqual(5000)
	})
const test = Object.assign(
	(name: string, body: () => Promise<void>) => registerTest(name, (context) => withinOriginalBudget(context, body)),
	{
		each:
			<T>(cases: T[]) =>
			(name: string, body: (value: T) => Promise<void>) =>
				registerTest.each(cases)(name, (value) => withinOriginalBudget(testContext, () => body(value))),
	},
)

function own<T>(work: Promise<T>): Promise<T> {
	return lifetime.retain(work)
}

function spawnHarness(...args: Parameters<typeof spawnProcess>) {
	lifetime.assertActive()
	const child = spawnProcess(...args)
	const closed = lifetime.retain(
		waitForChildClose(child).then(() => {
			if (!child.stdout?.readableEnded || !child.stderr?.readableEnded)
				throw new Error('Fixture child closed without drained output pipes.')
		}),
	)
	lifetime.cleanup(() => closed)
	return child
}

async function prepare(
	mechanicalFailure: 'none' | 'exit' | 'protocol' = 'none',
	kind: 'sliceImplement' | 'changeImplement' = 'sliceImplement',
) {
	const repo = await setupTestRepo({ prefix: 'assessment-policy-' })
	const storageRoot = await mkdtemp(path.join(tmpdir(), 'assessment-policy-store-'))
	const filePath = path.join(storageRoot, 'workflow.json'),
		operationId = randomUUID(),
		revisionId = randomUUID()
	const branch = `policy-${operationId}`
	const configPath = path.join(repo.root, '.trowel', 'config.json')
	const config = {
		storage: { type: 'json', path: filePath },
		harness: { type: 'claude', model: 'root' },
		harnessOverrides: {
			sliceAudit: { type: 'codex', model: 'slice' },
			changeAudit: { type: 'pi', model: 'change' },
		},
		work: { gate: ['exit 0'], audit: { slice: true, change: true } },
	}
	await mkdir(path.dirname(configPath), { recursive: true })
	await writeFile(configPath, JSON.stringify(config))
	await exec('git', ['-C', repo.root, 'add', '.trowel/config.json'])
	await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'policy fixture config'])
	const git = createRepoGit(repo.root),
		sourceSha = await git.resolveRef('HEAD', repo.root),
		now = new Date().toISOString()
	await exec('git', ['-C', repo.root, 'branch', branch, sourceSha])
	const store = await WorkflowStore.open({ filePath, projectRoot: repo.root, projectId: 'policy', initialize: true })
	lifetime.cleanup(() => store.close())
	const operation: OperationRecord = {
		id: operationId,
		changeId: '1',
		revisionId,
		kind,
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: now,
	}
	await store.admitChange(
		{
			id: '1',
			title: 'Policy',
			body: 'fixture',
			targetBranch: 'main',
			changeBranch: branch,
			createdAt: now,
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
			createdAt: now,
		},
	)
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: now,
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
		createdAt: now,
	})
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: [] })
	const attempt = {
		id: randomUUID(),
		changeId: '1',
		operationId,
		ordinal: '1',
		budget: '0',
		consumedAt: now,
		recoveryEpisodeId: null,
		reworkEpisodeId: null,
		grantId: null,
	}
	const produced = await runOwnedExecution({
		store,
		git,
		operation,
		attempt,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		destinationKey: operationId,
		instructions: 'No-change fixture.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async () => 0,
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'No-change fixture.',
			contextSnapshot: {},
			configIdentity: 'fixture',
			configuredInputSelection: [],
			launch: async ({ outputPath }) => {
				const script =
					mechanicalFailure === 'exit'
						? 'process.exit(7)'
						: mechanicalFailure === 'protocol'
							? "require('node:fs').writeFileSync(process.argv[1],'{malformed')"
							: "const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict='ready';o.notes='Unchanged fixture.';fs.writeFileSync(p,JSON.stringify(o))"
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
	if (!produced.candidate && mechanicalFailure === 'none')
		throw new Error(`Policy fixture failed: ${produced.execution.outcome}`)
	return {
		repo,
		store,
		git,
		config,
		configPath,
		candidate: produced.candidate!,
		resource: produced.resource,
		execution: produced.execution,
		attemptId: attempt.id,
		projectRoot: repo.root,
		operation: (await store.read(operationSchema, operationId))!,
		signal: lifetime.signal,
	}
}

beforeEach(async (context) => {
	testContext = context
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		fixture = await prepare(
			context.task.name.startsWith('mechanical retry')
				? context.task.name.includes('protocol')
					? 'protocol'
					: 'exit'
				: 'none',
			context.task.name.startsWith('Change scope') ? 'changeImplement' : 'sliceImplement',
		)
		const ownedFixture = fixture
		lifetime.cleanup(() => ownedFixture.store.close())
	})
})
afterEach(() => lifetime.drain())

describe('explicit current Gate reuse for separated assessment readiness', () => {
	let verified: Awaited<ReturnType<typeof verifyOperationCandidate>>
	let calls: number
	beforeEach(async () => {
		calls = 0
		verified = await prerequisite('first exact assessment', () =>
			verifyOperationCandidate({
				...fixture,
				phase: 'implement',
				runRole: async () => {
					calls++
					return { exitCode: 0, raw: '{"result":"pass","summary":"Exact source","findings":[]}' }
				},
			}),
		)
	})
	const resume = () => {
		const args = {
			...fixture,
			phase: 'implement' as const,
			reuseGateId: verified.gate.gate.id,
			runRole: async () => {
				calls++
				throw new Error('Retained exact Audit must not execute again')
			},
		}
		return verifyOperationCandidate(args)
	}
	test('current exact Gate and Audit resume without another Gate execution or Audit', async () => {
		const result = await resume()
		expect(result).toMatchObject({ accepted: true, gate: { reused: true, gate: { id: verified.gate.gate.id } } })
		expect(result.audit?.assessment.id).toBe(verified.audit!.assessment.id)
		expect(await fixture.store.list(gateSchema)).toHaveLength(1)
		expect(calls).toBe(1)
	})
	test('newer Gate prevents stale selection from reusing earlier successful Gate', async () => {
		await runCandidateGates({
			store: fixture.store,
			candidateId: fixture.candidate.id,
			attemptId: fixture.attemptId,
			projectRoot: fixture.projectRoot,
			workspace: fixture.resource.path,
			step: 'implement',
		})
		const result = await resume()
		expect(result).toMatchObject({ accepted: true, gate: { reused: false } })
		expect(result.gate.gate.id).not.toBe(verified.gate.gate.id)
		expect(await fixture.store.list(gateSchema)).toHaveLength(3)
		expect(calls).toBe(1)
	})
	test('changed physical source refuses retained verification instead of bypassing freshness', async () => {
		await writeFile(path.join(fixture.resource.path, 'README.md'), 'changed after exact assessment\n')
		await expect(resume()).rejects.toThrow()
		expect(await fixture.store.list(gateSchema)).toHaveLength(1)
		expect(calls).toBe(1)
	})
})

test('disabled slice audit still runs the actual Gate and does not call the role', async () => {
	const f = fixture
	await writeFile(
		f.configPath,
		JSON.stringify({ ...f.config, work: { ...f.config.work, audit: { slice: false, change: true } } }),
	)
	let calls = 0
	const result = await verifyOperationCandidate({
		...f,
		phase: 'implement',
		runRole: async () => {
			calls++
			throw new Error('Disabled audit must not run')
		},
	})
	expect(result).toMatchObject({
		auditSkipped: true,
		accepted: true,
		audit: null,
		gate: { gate: { status: 'passed' } },
	})
	expect(calls).toBe(0)
	expect((await f.store.readHistory(receiptSchema)).some((row) => row.kind === 'verification-gate-terminal')).toBe(
		true,
	)
})

test('slice audit uses its current operation override and persists read-only Findings', async () => {
	const f = fixture
	const result = await verifyOperationCandidate({
		...f,
		phase: 'implement',
		runRole: async (invocation) => {
			expect(invocation.harnessOperation).toBe('sliceAudit')
			expect(invocation.harness).toMatchObject({ type: 'codex', model: 'slice' })
			expect(invocation.instructions).toContain('Auditor')
			return {
				exitCode: 0,
				raw: '{"result":"findings","summary":"issue","findings":[{"title":"Issue","detail":"Fix","severity":"issue","paths":["README.md"]}]}',
			}
		},
	})
	expect(result).toMatchObject({ accepted: false, auditSkipped: false })
	expect(result.findings).toHaveLength(1)
})

test('invalid owning configuration refuses before role or state writes', async () => {
	const f = fixture,
		before = await readFile(f.store.identity.filePath)
	await writeFile(f.configPath, '{"harness":{"type":"invalid"}}')
	await expect(
		runConfiguredAssessment({
			...f,
			role: 'audit',
			runRole: async () => {
				throw new Error('Must not execute')
			},
		}),
	).rejects.toThrow()
	expect(await readFile(f.store.identity.filePath)).toEqual(before)
})

describe('independent Change assessment phases', () => {
	async function* exercise() {
		const f = fixture
		await writeFile(
			f.configPath,
			JSON.stringify({
				...f.config,
				harnessOverrides: {
					...f.config.harnessOverrides,
					changeReview: { type: 'hermes', model: 'change-review', profile: 'review' },
				},
				work: { ...f.config.work, audit: { slice: false, change: true } },
			}),
		)
		const audit = await verifyOperationCandidate({
			...f,
			phase: 'change-assess',
			runRole: async (invocation) => {
				expect(invocation.harnessOperation).toBe('changeAudit')
				expect(invocation.harness).toEqual({ type: 'pi', model: 'change' })
				return { exitCode: 0, raw: '{"result":"pass","summary":"Change audited","findings":[]}' }
			},
		})
		expect(audit).toMatchObject({
			accepted: true,
			auditSkipped: false,
			gate: { gate: { step: 'change-assess', status: 'passed' } },
		})
		yield 'configured Change Audit'
		const review = await runConfiguredAssessment({
			...f,
			role: 'review',
			runRole: async (invocation) => {
				expect(invocation.harnessOperation).toBe('changeReview')
				expect(invocation.harness).toEqual({ type: 'hermes', model: 'change-review', profile: 'review' })
				return {
					exitCode: 0,
					raw: '{"result":"triage","summary":"Change reviewed","dispositions":[],"targetedVerification":[]}',
				}
			},
		})
		expect(review.assessment.role).toBe('review')
		yield 'configured independent Change Review'
		await writeFile(
			f.configPath,
			JSON.stringify({ ...f.config, work: { ...f.config.work, audit: { slice: true, change: false } } }),
		)
		expect(
			await verifyOperationCandidate({
				...f,
				phase: 'change-assess',
				runRole: async () => {
					throw new Error('Disabled Change audit cannot run')
				},
			}),
		).toMatchObject({ accepted: true, auditSkipped: true, audit: null, gate: { gate: { status: 'passed' } } })
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (let phase = 0; phase < 2; phase++)
		beforeEach(() =>
			prerequisite('Change assessment phase', async () => {
				expect((await phases.next()).done).toBe(false)
			}),
		)
	test('Change scope uses changeAudit/changeReview overrides and independent audit configuration', async () => {
		expect((await phases.next()).done).toBe(true)
	})
})

describe('durable implementation dispute phases', () => {
	async function* exercise() {
		const f = fixture
		await writeFile(
			f.configPath,
			JSON.stringify({ ...f.config, work: { ...f.config.work, rework: { maxAttempts: 2 } } }),
		)
		const { reworkFinding } = await import('./rework.ts')
		const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts')
		const audit = await runConfiguredAssessment({
			...f,
			role: 'audit',
			runRole: async () => ({
				exitCode: 0,
				raw: '{"result":"findings","summary":"Unresolved","findings":[{"title":"Issue","detail":"Fix","severity":"issue","paths":["README.md"]}]}',
			}),
		})
		const { persistAssessmentReportFindings } = await import('./findings.ts')
		const finding = (
			await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id })
		)[0]!
		yield 'authentic unresolved Audit Finding'
		let launches = 0
		const args = {
			...f,
			findingId: finding.finding.id,
			planId: randomUUID(),
			attemptId: randomUUID(),
			instructions: 'Resolve exact Finding.',
			commitCount: async () => 0,
			buildLaunch:
				() =>
				async ({ outputPath }: { outputPath: string }) => {
					launches++
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict='disputed';o.explanation='Approved Finding cannot be safely resolved.';fs.writeFileSync(p,JSON.stringify(o))",
							outputPath,
						],
						{ cwd: f.resource.path, stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child) }
				},
			runRole: async () => {
				throw new Error('Dispute must not launch arbitration or corrective assessment')
			},
		}
		expect(await reworkFinding(args)).toMatchObject({ status: 'human', reason: expect.stringContaining('dispute') })
		const execution = (await f.store.readHistory(executionSchema)).find((row) => row.outcome === 'disputed')!
		expect(execution.metadata.implementationDispute).toEqual({
			verdict: 'disputed',
			explanation: 'Approved Finding cannot be safely resolved.',
		})
		const held = (await f.store.list(resourceSchema)).find((row) => row.executionId === execution.id)!
		expect(held).toMatchObject({
			state: 'held',
			metadata: {
				claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true },
			},
		})
		expect(await f.store.list(failureEpisodeSchema)).toMatchObject([
			{ kind: 'rework', used: '1', limit: '2', open: true },
		])
		yield 'actual disputed corrective writer'
		const before = await readFile(f.store.identity.filePath)
		await f.store.close()
		f.store = await WorkflowStore.open(f.store.identity)
		args.store = f.store
		expect(await reworkFinding(args)).toMatchObject({ status: 'human' })
		expect(await reworkFinding({ ...args, planId: randomUUID(), attemptId: randomUUID() })).toMatchObject({
			status: 'human',
			reason: expect.stringContaining('dispute'),
		})
		expect(
			await recoverMechanicalExecution({
				...f,
				operation: (await f.store.read(operationSchema, f.operation.id))!,
				executionId: execution.id,
				resourceId: held.id,
				planId: randomUUID(),
				instructions: 'No mechanical retry.',
				commitCount: async () => 0,
				buildLaunch: args.buildLaunch,
				runRole: args.runRole,
			}),
		).toMatchObject({ status: 'human' })
		expect(launches).toBe(1)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (let phase = 0; phase < 2; phase++)
		beforeEach(() =>
			prerequisite('implementation dispute phase', async () => {
				expect((await phases.next()).done).toBe(false)
			}),
		)
	test('implementation dispute remains human-held across rework replay and cannot enter mechanical recovery', async () => {
		expect((await phases.next()).done).toBe(true)
	})
})

test('invocation abort during assessment refuses report admission and removes its listener', async () => {
	const f = fixture,
		controller = new AbortController()
	const before = await readFile(f.store.identity.filePath),
		listeners = process.listenerCount('SIGINT')
	await expect(
		own(
			runConfiguredAssessment({
				...f,
				signal: controller.signal,
				role: 'audit',
				runRole: async () => {
					controller.abort()
					return { exitCode: 0, raw: '{"result":"pass","summary":"Aborted","findings":[]}' }
				},
			}),
		),
	).rejects.toThrow('Configured assessment stopped before report admission.')
	expect(await readFile(f.store.identity.filePath)).toEqual(before)
	expect(process.listenerCount('SIGINT')).toBe(listeners)
})

test('invocation abort during final real source proof rolls back assessment admission', async () => {
	const f = fixture,
		controller = new AbortController()
	const before = await readFile(f.store.identity.filePath)
	let observations = 0,
		roleCalls = 0,
		proofsAfterRole = 0
	const git = {
		...f.git,
		observeSourceState: async (...args: Parameters<NonNullable<typeof f.git.observeSourceState>>) => {
			const observed = await f.git.observeSourceState!(...args)
			observations++
			if (roleCalls && ++proofsAfterRole === 2) controller.abort()
			return observed
		},
	}
	await expect(
		own(
			runConfiguredAssessment({
				...f,
				git,
				signal: controller.signal,
				role: 'audit',
				runRole: async () => {
					roleCalls++
					return { exitCode: 0, raw: '{"result":"pass","summary":"Aborted at final proof","findings":[]}' }
				},
			}),
		),
	).rejects.toThrow('Read-only assessment invocation aborted; report not admitted.')
	expect(observations).toBe(4)
	expect(roleCalls).toBe(1)
	expect(proofsAfterRole).toBe(2)
	expect(await readFile(f.store.identity.filePath)).toEqual(before)
})

async function prerequisite<T>(name: string, call: () => Promise<T>): Promise<T> {
	return lifetime.run(async () => {
		const started = performance.now(),
			result = await call(),
			elapsed = performance.now() - started
		expect(elapsed, `${name} exceeded its original 5000ms call budget (${elapsed}ms)`).toBeLessThanOrEqual(5000)
		return result
	})
}

async function prepareFindingRework(auditEnabled: boolean) {
	const f = fixture
	const initial = await prerequisite('original Finding admission', () =>
		verifyOperationCandidate({
			...f,
			phase: 'implement',
			runRole: async () => ({
				exitCode: 0,
				raw: '{"result":"findings","summary":"issue","findings":[{"title":"Issue","detail":"Fix","severity":"issue","paths":["README.md"]}]}',
			}),
		}),
	)
	const findingId = initial.findings[0]!.finding.id
	await writeFile(
		f.configPath,
		JSON.stringify({ ...f.config, work: { ...f.config.work, audit: { slice: auditEnabled, change: true } } }),
	)
	const planId = randomUUID(),
		attemptId = randomUUID()
	let writers = 0
	const args = {
		...f,
		findingId,
		planId,
		attemptId,
		instructions: 'Fix the exact Finding.',
		commitCount: async () => 1,
		buildLaunch:
			() =>
			async ({ outputPath }: { outputPath: string }) => {
				writers++
				const script =
					"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));fs.writeFileSync('README.md','reworked source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','rework fixture']);o.verdict='ready';o.notes='Committed rework.';fs.writeFileSync(p,JSON.stringify(o))"
				const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
					cwd: f.resource.path,
					stdio: ['pipe', 'pipe', 'pipe'],
				})
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child) }
			},
		runRole: async (
			invocation: import('./assessment-policy.ts').ConfiguredAssessmentRunner extends (arg: infer A) => unknown
				? A
				: never,
		) => {
			if (invocation.role !== 'review')
				return { exitCode: 0, raw: '{"result":"pass","summary":"No findings","findings":[]}' }
			const original = invocation.findings[0]!
			expect(original).toMatchObject({ title: 'Issue', detail: 'Fix', disposition: 'unresolved' })
			return {
				exitCode: 0,
				raw: JSON.stringify({
					result: 'triage',
					summary: 'verified',
					dispositions: [
						{ findingId: original.id, disposition: 'verified', rationale: 'Corrected source inspected' },
					],
					targetedVerification: [
						{ findingId: original.id, evidenceRefs: [], rationale: 'Run the current repair Gate' },
					],
				}),
			}
		},
	}

	return { args, writers: () => writers }
}

for (const auditEnabled of [true, false])
	describe(`Finding rework audit ${auditEnabled}`, () => {
		let prepared: Awaited<ReturnType<typeof prepareFindingRework>>
		beforeEach(async () => {
			prepared = await prepareFindingRework(auditEnabled)
		})
		beforeEach(async () => {
			const { reworkFinding } = await import('./rework.ts')
			const produced = await prerequisite('actual corrective producer', () =>
				reworkFinding({ ...prepared.args, deferVerification: true }),
			)
			expect(produced).toMatchObject({ status: 'produced' })
			expect(prepared.writers()).toBe(1)
		})
		test('runs an implementation writer, targeted review and canonical closure', async () => {
			const { reworkFinding } = await import('./rework.ts')
			const outcome = await own(reworkFinding({ ...prepared.args, deferVerification: true }))
			expect(outcome, JSON.stringify(outcome)).toMatchObject({ status: 'corrected' })
			expect(prepared.writers()).toBe(1)
		})
		describe('closed replay', () => {
			let outcome: Awaited<ReturnType<(typeof import('./rework.ts'))['reworkFinding']>>
			beforeEach(async () => {
				const { reworkFinding } = await import('./rework.ts')
				outcome = await prerequisite('real corrective rework verification', () =>
					reworkFinding({ ...prepared.args, deferVerification: true }),
				)
				expect(outcome, JSON.stringify(outcome)).toMatchObject({ status: 'corrected' })
				expect(prepared.writers()).toBe(1)
			})
			test('returns canonical closure without a second writer or store rewrite', async () => {
				const { reworkFinding } = await import('./rework.ts'),
					f = fixture
				const before = await readFile(f.store.identity.filePath)
				expect(await own(reworkFinding(prepared.args))).toEqual(outcome)
				expect(await readFile(f.store.identity.filePath)).toEqual(before)
				expect(prepared.writers()).toBe(1)
			})
		})
	})

test.each(['exit', 'protocol'])(
	'mechanical retry %s uses the acknowledged stopped writer without a classifier and persists its allowance',
	async () => {
		const f = fixture
		const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts')
		let writers = 0
		const args = {
			...f,
			executionId: f.execution.id,
			resourceId: f.resource.id,
			planId: randomUUID(),
			instructions: 'Retry the mechanical failure.',
			commitCount: async () => 0,
			buildLaunch:
				() =>
				async ({ outputPath }: { outputPath: string }) => {
					writers++
					const script =
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict='ready';o.notes='Mechanical retry unchanged source.';fs.writeFileSync(p,JSON.stringify(o))"
					const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
						cwd: f.resource.path,
						stdio: ['pipe', 'pipe', 'pipe'],
					})
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child) }
				},
			runRole: async (invocation: Parameters<import('./assessment-policy.ts').ConfiguredAssessmentRunner>[0]) => {
				expect(invocation.role).toBe('audit')
				return { exitCode: 0, raw: '{"result":"pass","summary":"No findings","findings":[]}' }
			},
		}
		const result = await own(recoverMechanicalExecution(args))
		expect(result, JSON.stringify(result)).toMatchObject({ status: 'corrected' })
		expect(writers).toBe(1)
		const episodes = await f.store.list(failureEpisodeSchema)
		expect(episodes).toHaveLength(1)
		expect(episodes[0]).toMatchObject({ kind: 'recovery', used: '1', limit: '1', open: false })
		expect(await f.store.list(attemptSchema)).toHaveLength(1)
		const before = await readFile(f.store.identity.filePath)
		await f.store.close()
		f.store = await WorkflowStore.open({ ...f.store.identity, filePath: f.store.identity.filePath })
		args.store = f.store
		expect(await own(recoverMechanicalExecution(args))).toEqual(result)
		expect(writers).toBe(1)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
	},
)

test('mechanical retry abort during closure rolls back closure while retaining consumed allowance and successful verification', async () => {
	const f = fixture,
		controller = new AbortController(),
		close = f.store.closeFailureEpisode.bind(f.store)
	const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts')
	f.store.closeFailureEpisode = async (...args) => {
		const result = await close(...args)
		controller.abort()
		return result
	}
	try {
		const result = await own(
			recoverMechanicalExecution({
				...f,
				signal: controller.signal,
				executionId: f.execution.id,
				resourceId: f.resource.id,
				planId: randomUUID(),
				instructions: 'Retry mechanical failure.',
				commitCount: async () => 0,
				buildLaunch:
					() =>
					async ({ outputPath }) => {
						const child = spawnHarness(
							process.execPath,
							[
								'-e',
								"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.explanation='No change needed.';fs.writeFileSync(p,JSON.stringify(o))",
								outputPath,
							],
							{ cwd: f.resource.path, stdio: ['pipe', 'pipe', 'pipe'] },
						)
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						return { child, waitForExit: waitForChildExit(child) }
					},
				runRole: async () => ({ exitCode: 0, raw: '{"result":"pass","summary":"No issues","findings":[]}' }),
			}),
		)
		expect(result).toMatchObject({ status: 'held', reason: expect.stringContaining('stopped') })
	} finally {
		f.store.closeFailureEpisode = close
	}
	expect(controller.signal.aborted).toBe(true)
	expect(await f.store.list(failureEpisodeSchema)).toMatchObject([{ open: true, used: '1', limit: '1' }])
	expect(
		(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'mechanical-recovery-closed'),
	).toEqual([])
	expect(
		(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'verification-gate-terminal'),
	).toMatchObject([{ payload: { outcome: 'passed' } }])
})

async function prepareFailedMechanicalRetry() {
	const f = fixture
	let writers = 0
	const args = {
		...f,
		executionId: f.execution.id,
		resourceId: f.resource.id,
		planId: randomUUID(),
		instructions: 'Retry failed execution.',
		commitCount: async () => 0,
		buildLaunch: () => async () => {
			writers++
			const child = spawnHarness(process.execPath, ['-e', 'process.exit(9)'], {
				cwd: f.resource.path,
				stdio: ['pipe', 'pipe', 'pipe'],
			})
			child.stdout?.resume()
			child.stderr?.resume()
			child.stdin?.end()
			return { child, waitForExit: waitForChildExit(child) }
		},
		runRole: async () => {
			throw new Error('No classifier or audit for failed mechanical retry')
		},
	}
	return {
		args,
		writers: () => writers,
		writerLaunched: () => {
			writers++
		},
	}
}

describe('mechanical retry failed correction', () => {
	let prepared: Awaited<ReturnType<typeof prepareFailedMechanicalRetry>>
	beforeEach(async () => {
		prepared = await prepareFailedMechanicalRetry()
	})
	test('mechanical retry retains the spent allowance when correction fails', async () => {
		const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts')
		expect(await own(recoverMechanicalExecution(prepared.args))).toMatchObject({ status: 'held' })
		expect(prepared.writers()).toBe(1)
		expect((await fixture.store.list(failureEpisodeSchema))[0]).toMatchObject({ used: '1', limit: '1', open: true })
	})
	describe('after actual failed correction', () => {
		beforeEach(async () => {
			const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts')
			expect(
				await prerequisite('actual failed mechanical correction', () =>
					recoverMechanicalExecution(prepared.args),
				),
			).toMatchObject({ status: 'held' })
		})
		test('mechanical retry stays exhausted after reopen and config increase', async () => {
			const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts'),
				f = fixture
			const before = await readFile(f.store.identity.filePath)
			await f.store.close()
			f.store = await WorkflowStore.open({ ...f.store.identity, filePath: f.store.identity.filePath })
			prepared.args.store = f.store
			expect(await own(recoverMechanicalExecution(prepared.args))).toMatchObject({ status: 'reconcile' })
			await writeFile(
				f.configPath,
				JSON.stringify({ ...f.config, work: { ...f.config.work, recovery: { maxAttempts: 20 } } }),
			)
			const resource = (await f.store.read(resourceSchema, f.resource.id))!
			const operation = (await f.store.read(operationSchema, f.operation.id))!
			expect(
				await own(
					recoverMechanicalExecution({
						...prepared.args,
						operation,
						resourceId: resource.id,
						executionId: resource.executionId!,
						planId: randomUUID(),
					}),
				),
			).toMatchObject({ status: 'held', reason: expect.stringContaining('exhausted') })
			expect(prepared.writers()).toBe(1)
			expect((await f.store.list(failureEpisodeSchema))[0]).toMatchObject({ used: '1', limit: '1', open: true })
			expect(await f.store.list(attemptSchema)).toHaveLength(1)
			expect(
				(await f.store.readHistory(executionSchema)).filter((row) => row.metadata.gateId === undefined),
			).toHaveLength(2)
			expect(await readFile(f.store.identity.filePath)).toEqual(before)
		})
		describe('explicit Grant after reopen', () => {
			let resource: typeof fixture.resource
			let operation: OperationRecord
			beforeEach(async () =>
				prerequisite('reopen and explicit Grant', async () => {
					const f = fixture
					await f.store.close()
					f.store = await WorkflowStore.open(f.store.identity)
					prepared.args.store = f.store
					resource = (await f.store.read(resourceSchema, f.resource.id))!
					operation = (await f.store.read(operationSchema, f.operation.id))!
					const episode = (await f.store.list(failureEpisodeSchema))[0]!
					const grant = {
						id: randomUUID(),
						changeId: f.operation.changeId,
						operationId: f.operation.id,
						episodeId: episode.id,
						kind: 'recovery' as const,
						count: '1',
						grantedBy: 'fixture-authorized-control',
						createdAt: new Date().toISOString(),
					}
					const authorization = {
						id: randomUUID(),
						changeId: f.operation.changeId,
						operationId: f.operation.id,
						kind: 'failure-grant-authorized',
						sourceId: f.operation.expectedSource,
						baseId: f.operation.expectedBase,
						payload: { expectedLimit: episode.limit, grant },
						createdAt: grant.createdAt,
					}
					await f.store.insertImmutable(receiptSchema, authorization)
					const { applyAuthorizedFailureGrant } = await import('./recovery.ts')
					await applyAuthorizedFailureGrant({
						store: f.store,
						grant,
						authorizationReceiptId: authorization.id,
					})
				}),
			)
			test('mechanical retry only an explicit Grant admits another correction after reopen', async () => {
				const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts'),
					f = fixture
				const grantedResult = await own(
					recoverMechanicalExecution({
						...prepared.args,
						operation,
						executionId: resource.executionId!,
						planId: randomUUID(),
						buildLaunch:
							() =>
							async ({ outputPath }) => {
								prepared.writerLaunched()
								const child = spawnHarness(
									process.execPath,
									[
										'-e',
										"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict='ready';o.notes='Granted retry.';fs.writeFileSync(p,JSON.stringify(o))",
										outputPath,
									],
									{ cwd: f.resource.path, stdio: ['pipe', 'pipe', 'pipe'] },
								)
								child.stdout?.resume()
								child.stderr?.resume()
								child.stdin?.end()
								return { child, waitForExit: waitForChildExit(child) }
							},
						runRole: async () => ({
							exitCode: 0,
							raw: '{"result":"pass","summary":"No findings","findings":[]}',
						}),
					}),
				)
				expect(grantedResult, JSON.stringify(grantedResult)).toMatchObject({ status: 'corrected' })
				expect(prepared.writers()).toBe(2)
				expect((await f.store.list(failureEpisodeSchema))[0]).toMatchObject({
					used: '2',
					limit: '2',
					open: false,
				})
				expect(await f.store.list(attemptSchema)).toHaveLength(1)
			})
		})
	})
})

async function runStopFixture(mode: 'assessment' | 'mechanical' | 'mechanical-drain') {
	const f = fixture
	const resultPath = path.join(path.dirname(f.store.identity.filePath), `${mode}-stop-${randomUUID()}.json`)
	const script = fileURLToPath(new URL('../test-utils/assessment-stop-fixture.ts', import.meta.url))
	const child = spawnHarness(
		process.execPath,
		[
			script,
			JSON.stringify({
				mode,
				identity: f.store.identity,
				projectRoot: f.projectRoot,
				operation: f.operation,
				candidate: f.candidate,
				resource: f.resource,
				executionId: f.execution.id,
				planId: randomUUID(),
				resultPath,
			}),
		],
		{ cwd: process.cwd(), stdio: ['pipe', 'pipe', 'pipe'] },
	)
	let stderr = ''
	child.stdout?.resume()
	child.stderr?.on('data', (bytes: Buffer) => {
		stderr += bytes.toString()
	})
	child.stdin?.end()
	expect(await waitForChildClose(child), stderr).toMatchObject({ code: 0, signal: null })
	const evidence = JSON.parse(await readFile(resultPath, 'utf8')) as {
		result: unknown
		error: string | null
		signals: number
		launches: number
		listenersBefore: number
		listenersAfter: number
		drainListeners: number | null
		helperClosed: boolean
	}
	expect(evidence.signals).toBe(1)
	expect(evidence.listenersAfter).toBe(evidence.listenersBefore)
	return evidence
}

test('configured assessment Stop rejects its report without admitting success', async () => {
	const f = fixture
	const before = await f.store.readHistory(receiptSchema)
	const evidence = await own(runStopFixture('assessment'))
	expect(evidence.result).toBeNull()
	expect(evidence.error).toContain('stopped')
	expect((await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'assessment-admitted')).toEqual(
		before.filter((row) => row.kind === 'assessment-admitted'),
	)
})

test('mechanical retry zero allowance refuses before launch and does not adopt a config increase', async () => {
	const f = fixture
	const { recoverMechanicalExecution } = await import('./mechanical-recovery.ts')
	await writeFile(
		f.configPath,
		JSON.stringify({ ...f.config, work: { ...f.config.work, recovery: { maxAttempts: 0 } } }),
	)
	let launches = 0
	const args = {
		...f,
		executionId: f.execution.id,
		resourceId: f.resource.id,
		planId: randomUUID(),
		instructions: 'Retry.',
		commitCount: async () => 0,
		buildLaunch: () => async () => {
			launches++
			throw new Error('No launch authorized')
		},
		runRole: async () => {
			throw new Error('No classifier authorized')
		},
	}
	expect(await own(recoverMechanicalExecution(args))).toMatchObject({
		status: 'held',
		reason: expect.stringContaining('exhausted'),
	})
	const before = await readFile(f.store.identity.filePath)
	await writeFile(
		f.configPath,
		JSON.stringify({ ...f.config, work: { ...f.config.work, recovery: { maxAttempts: 5 } } }),
	)
	expect(await own(recoverMechanicalExecution({ ...args, planId: randomUUID() }))).toMatchObject({
		status: 'held',
		reason: expect.stringContaining('exhausted'),
	})
	expect(launches).toBe(0)
	expect(await readFile(f.store.identity.filePath)).toEqual(before)
	expect((await f.store.list(failureEpisodeSchema))[0]).toMatchObject({ used: '0', limit: '0', open: true })
})

test('mechanical retry Stop after plan consumption refuses launch and retains spent allowance', async () => {
	const f = fixture
	const evidence = await own(runStopFixture('mechanical'))
	expect(evidence.result).toMatchObject({ status: 'held', reason: expect.stringContaining('Stop') })
	expect(evidence.launches).toBe(0)
	expect((await f.store.list(failureEpisodeSchema))[0]).toMatchObject({ used: '1', limit: '1', open: true })
	expect(await f.store.list(attemptSchema)).toHaveLength(1)
	expect(await f.store.list(assessmentSchema)).toEqual([])
})

test('mechanical retry retains its Stop listener through actual Git helper drainage', async () => {
	const f = fixture
	await writeFile(
		f.configPath,
		JSON.stringify({ ...f.config, work: { ...f.config.work, recovery: { maxAttempts: 0 } } }),
	)
	const evidence = await own(runStopFixture('mechanical-drain'))
	expect(evidence.drainListeners).toBeGreaterThan(0)
	expect(evidence.helperClosed).toBe(true)
	expect(evidence.result).toMatchObject({ status: 'held', reason: expect.stringContaining('exhausted') })
	expect(evidence.launches).toBe(0)
	expect((await f.store.list(failureEpisodeSchema))[0]).toMatchObject({ used: '0', limit: '0', open: true })
	expect(await f.store.list(attemptSchema)).toHaveLength(1)
	expect(await f.store.list(assessmentSchema)).toEqual([])
})
