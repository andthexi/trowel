import { randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterAll, beforeAll, expect, test } from 'vitest'

import {
	attemptSchema,
	failureEpisodeSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type AttemptRecord,
	type OperationRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { observeCurrentAssessmentSource, runReadOnlyAssessment } from './assessment.ts'
import { sourceStateKey } from './candidate-source.ts'
import { producerTransportExemptions, readProducerTransportChain } from './execution-transports.ts'
import {
	prepareOwnedWorktree,
	resolveActualExecutionWorkspaceBinding,
	runOwnedExecution,
	type OwnedExecutionResult,
} from './execution.ts'
import { runCandidateGates } from './gates.ts'
import {
	closeFailureEpisodeWithEvidence,
	ensureFailureEpisode,
	prepareRecoveryAttempt,
	type RecoveryAttemptPlan,
} from './recovery.ts'

// This diagnostic owns only fresh physical fixtures. Keep paths and evidence;
// drain actual promises before closing the store, without signals or deletion.
let repo: Awaited<ReturnType<typeof setupTestRepo>>
let store: WorkflowStore | undefined
let storePath: string
let operation: OperationRecord
let prepared: Awaited<ReturnType<typeof prepareOwnedWorktree>>
let produced: OwnedExecutionResult
let failed: Awaited<ReturnType<typeof runCandidateGates>>
let passed: Awaited<ReturnType<typeof runCandidateGates>>
let plan: RecoveryAttemptPlan
const pending = new Set<Promise<unknown>>()
function owned<T>(body: () => Promise<T>): Promise<T> {
	const work = Promise.resolve().then(body)
	pending.add(work)
	return work.finally(() => {
		pending.delete(work)
	})
}
function stage(body: () => Promise<unknown>): void {
	beforeAll(() => owned(body))
}
afterAll(async () => {
	await Promise.allSettled([...pending])
	await store?.close()
	console.log(`Fresh closure-source fixture preserved: ${repo?.root}; ${storePath}`)
})

stage(async () => {
	repo = await setupTestRepo({ prefix: 'closure-source-repo-' })
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'closure-source-store-'))
	storePath = path.join(root, 'workflow.json')
	store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: repo.root,
		projectId: 'closure-source-proof',
		initialize: true,
	})
	await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
	await writeFile(
		path.join(repo.root, '.trowel/config.json'),
		JSON.stringify({
			storage: { type: 'json', path: storePath },
			harness: { type: 'claude' },
			work: { gate: ['exit 1'] },
		}),
	)
	await writeFile(path.join(repo.root, '.gitignore'), '.trowel/executions/\n')
	await exec('git', ['-C', repo.root, 'add', '.trowel/config.json', '.gitignore'])
	await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'fresh closure-source config'])
})
stage(async () => {
	const source = await createRepoGit(repo.root).resolveRef('HEAD', repo.root)
	const now = new Date().toISOString(),
		operationId = randomUUID(),
		revisionId = randomUUID(),
		branch = `closure-${operationId}`
	await exec('git', ['-C', repo.root, 'branch', branch, source])
	operation = {
		id: operationId,
		changeId: '1',
		revisionId,
		kind: 'implement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: source,
		expectedBase: source,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: now,
	}
	await store!.admitChange(
		{
			id: '1',
			title: 'Closure source',
			body: 'Fresh local canonical observation.',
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
	await store!.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: now,
		approvedBy: 'fixture',
	})
	await store!.admitOperation(operation, {
		id: randomUUID(),
		changeId: '1',
		operationId,
		kind: 'operation-admitted',
		sourceId: source,
		baseId: source,
		payload: {},
		createdAt: now,
	})
	prepared = await prepareOwnedWorktree({ store: store!, operation, copyToWorktree: [] })
})
async function run(attempt: AttemptRecord, verdict: 'partial' | 'ready', prior?: OwnedExecutionResult) {
	const current = (await store!.read(operationSchema, operation.id))!
	const terminal = prior
		? (await store!.readHistory(receiptSchema)).find(
				(r) => r.kind === 'execution-terminal' && r.payload.executionId === prior.execution.id,
			)!
		: null
	return runOwnedExecution({
		store: store!,
		git: createRepoGit(repo.root),
		operation: current,
		attempt,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prior ? undefined : prepared.inputApplicationReceiptId,
		continuation: prior
			? {
					kind: 'continue',
					resourceId: prior.resource.id,
					executionId: prior.execution.id,
					checkpointId: terminal!.id,
				}
			: undefined,
		destinationKey: operation.id,
		instructions: 'Fresh source proof.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async () => 0,
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'Fresh source proof.',
			contextSnapshot: {},
			configIdentity: 'closure-source',
			launch: async ({ outputPath }) => {
				const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')
				const script = `const fs=require('node:fs');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));o.verdict=${JSON.stringify(verdict)};o.notes='No source changes for fresh closure-source proof.';fs.writeFileSync(p,JSON.stringify(o))`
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
}
stage(async () => {
	produced = await run(
		{
			id: randomUUID(),
			changeId: '1',
			operationId: operation.id,
			ordinal: '1',
			budget: '0',
			consumedAt: new Date().toISOString(),
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
		},
		'ready',
	)
	expect(produced.candidate).not.toBeNull()
})
stage(async () => {
	failed = await runCandidateGates({
		store: store!,
		candidateId: produced.candidate!.id,
		attemptId: produced.execution.metadata.attemptId as string,
		step: 'implement',
		projectRoot: repo.root,
		workspace: prepared.worktreePath,
	})
	expect(failed.gate.status).toBe('failed')
	const episode = await ensureFailureEpisode({
		store: store!,
		changeId: '1',
		operationId: operation.id,
		revisionId: operation.revisionId,
		kind: 'recovery',
		projectMaxAttempts: 1,
		failure: { kind: 'gate', id: failed.gate.id },
	})
	plan = await prepareRecoveryAttempt({
		store: store!,
		changeId: '1',
		operationId: operation.id,
		revisionId: operation.revisionId,
		kind: 'recovery',
		episodeId: episode.id,
		expectedUsed: '0',
		planId: randomUUID(),
		attemptId: randomUUID(),
		failure: { kind: 'gate', id: failed.gate.id },
	})
})
stage(async () => {
	produced = await run(plan.attempt, 'partial')
	expect(produced.resource.state).toBe('held')
})
for (const verdict of ['partial', 'ready'] as const)
	stage(async () => {
		produced = await run((await store!.read(attemptSchema, plan.attempt.id))!, verdict, produced)
		expect(produced.execution.outcome).toBe(verdict === 'ready' ? 'completed:ready' : 'partial:partial')
	})
stage(async () => {
	await writeFile(
		path.join(repo.root, '.trowel/config.json'),
		JSON.stringify({
			storage: { type: 'json', path: storePath },
			harness: { type: 'claude' },
			work: { gate: [':'] },
		}),
	)
	passed = await runCandidateGates({
		store: store!,
		candidateId: produced.candidate!.id,
		attemptId: plan.attempt.id,
		step: 'repair',
		projectRoot: repo.root,
		workspace: prepared.worktreePath,
	})
	expect(passed.gate.status).toBe('passed')
})

test('fresh partial/partial/ready closure uses the exact independently validated Gate transport set', () =>
	owned(async () => {
		const current = (await store!.read(operationSchema, operation.id))!
		const workspaceBinding = await resolveActualExecutionWorkspaceBinding({
			store: store!,
			workspacePath: prepared.worktreePath,
			sourceRef: current.sourceRef,
		})
		const chain = await readProducerTransportChain({
			store: store!,
			candidate: produced.candidate!,
			operation: current,
			workspaceBinding,
			currentInputs: 'exact',
		})
		const git = createRepoGit(repo.root),
			canonical = await git.observeSourceState!(
				prepared.worktreePath,
				producerTransportExemptions(chain.transports),
			)
		const single = await git.observeSourceState!(
			prepared.worktreePath,
			producerTransportExemptions([chain.nodes.at(-1)!.transport]),
		)
		const evidence = {
			candidateId: produced.candidate!.id,
			gateId: passed.gate.id,
			gateSourceKey: passed.gate.sourceKey,
			canonicalKey: sourceStateKey(canonical),
			singleKey: sourceStateKey(single),
			transports: chain.transports,
			canonical,
			single,
		}
		console.log(`CLOSURE_SOURCE_EVIDENCE ${JSON.stringify(evidence)}`)
		await writeFile(
			path.join(path.dirname(storePath), 'source-observation.json'),
			JSON.stringify(evidence, null, 2),
		)
		expect(chain.transports).toHaveLength(3)
		expect(sourceStateKey(canonical)).toBe(passed.gate.sourceKey)
		expect(sourceStateKey(single)).not.toBe(passed.gate.sourceKey)
		expect(canonical.head).toBe(single.head)
		expect(canonical.transportExemptions).toHaveLength(3)
		expect(single.transportExemptions).toHaveLength(1)
		expect(single.ignored.length).toBeGreaterThan(canonical.ignored.length)
		const closed = await closeFailureEpisodeWithEvidence({
			store: store!,
			episodeId: plan.episode.id,
			expectedUsed: '1',
			gateId: passed.gate.id,
		})
		expect(closed).toMatchObject({ used: '1', limit: '1', open: false })
		expect((await store!.list(resourceSchema)).filter((r) => r.state !== 'released')).toEqual([])
		await store!.close()
		store = await WorkflowStore.open({
			filePath: storePath,
			projectRoot: repo.root,
			projectId: 'closure-source-proof',
		})
		expect(await store.read(failureEpisodeSchema, closed.id)).toEqual(closed)
	}))

test('assessment entry and current readback retain initial digest diagnostics for a real partial predecessor', () =>
	owned(async () => {
		const args = {
			store: store!,
			git: createRepoGit(repo.root),
			changeId: '1',
			operationId: operation.id,
			candidateId: produced.candidate!.id,
			resourceId: produced.resource.id,
			workspacePath: prepared.worktreePath,
			role: 'audit' as const,
		}
		const admission = await runReadOnlyAssessment({
			...args,
			runRole: async () => ({ exitCode: 0, raw: '{"result":"pass","summary":"fresh chain","findings":[]}' }),
		})
		const before = await store!.readHistory(receiptSchema)
		const current = (await store!.read(operationSchema, operation.id))!
		const workspaceBinding = await resolveActualExecutionWorkspaceBinding({
			store: store!,
			workspacePath: prepared.worktreePath,
			sourceRef: current.sourceRef,
		})
		const chain = await readProducerTransportChain({
			store: store!,
			candidate: produced.candidate!,
			operation: current,
			workspaceBinding,
		})
		const predecessor = chain.transports[0]!
		await writeFile(predecessor.path, 'damaged real partial predecessor')
		await expect(
			observeCurrentAssessmentSource({ store: store!, git: args.git, assessmentId: admission.assessment.id }),
		).rejects.toThrow(
			'Old continuation transport: transport bytes do not match the producer final digest; report not admitted.',
		)
		let called = false
		await expect(
			runReadOnlyAssessment({
				...args,
				runRole: async () => {
					called = true
					return { exitCode: 0, raw: null }
				},
			}),
		).rejects.toThrow(
			'Old continuation transport: transport bytes do not match the producer final digest; report not admitted.',
		)
		expect(called).toBe(false)
		expect(await store!.readHistory(receiptSchema)).toEqual(before)
		expect(await readFile(predecessor.path, 'utf8')).toBe('damaged real partial predecessor')
	}))
