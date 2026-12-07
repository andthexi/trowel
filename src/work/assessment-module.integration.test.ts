import { describe, test, expect, afterEach } from 'vitest'

import { sourceStateKey } from './candidate-source.ts'

const { mkdtemp, rm, mkdir, writeFile, readFile } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')
const path = await import('node:path')
const { randomUUID } = await import('node:crypto')
const { WorkflowStore } = await import('../storages/workflow-store.ts')
const { setupTestRepo } = await import('../test-utils/git-repo.ts')
const { exec } = await import('../utils/shell.ts')
const { createRepoGit } = await import('../utils/git-ops.ts')
const { assessmentSchema, candidateSchema, executionSchema, receiptSchema, revisionSchema } =
	await import('../storages/models.ts')
const { runReadOnlyAssessment } = await import('./assessment.ts')

const roots: Array<() => Promise<void>> = []
const timestamp = '2026-11-26T00:00:00.000Z'

async function fixture() {
	const repo = await setupTestRepo({ prefix: 'trowel-assessment-' })
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-assessment-store-'))
	const storePath = path.join(root, 'nested', 'workflow.json')
	await mkdir(path.dirname(storePath), { recursive: true })
	const store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: repo.root,
		projectId: 'assessment-project',
		initialize: true,
	})
	const changeId = '1'
	const revisionId = randomUUID()
	const operationId = randomUUID()
	const candidateId = randomUUID()
	const resourceId = randomUUID()
	const git = createRepoGit(repo.root)
	await writeFile(path.join(repo.root, 'README.md'), 'admitted candidate\n')
	await exec('git', ['-C', repo.root, 'add', 'README.md'])
	await exec('git', ['-C', repo.root, 'commit', '-m', 'candidate fixture'])
	const sourceSha = await git.resolveRef('HEAD', repo.root)
	const treeSha = await git.resolveRef('HEAD^{tree}', repo.root)
	const sourceObservation = await git.observeSourceState!(repo.root)
	const sourceKey = sourceStateKey(sourceObservation)
	const revision = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: timestamp,
		approvedBy: 'test',
	}
	const change = {
		id: changeId,
		title: 'Assessment',
		body: 'contract',
		targetBranch: 'main',
		changeBranch: 'main',
		createdAt: timestamp,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const operation = {
		id: operationId,
		changeId,
		revisionId,
		kind: 'sliceAudit',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: 'refs/heads/main',
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running' as const,
		status: 'active',
		attemptCount: '1',
		metadata: {},
		updatedAt: timestamp,
	}
	const candidate = {
		id: candidateId,
		changeId,
		operationId,
		revisionId,
		sourceSha,
		baseSha: sourceSha,
		treeSha,
		assembledTreeSha: null,
		createdAt: timestamp,
		evidenceRefs: [],
	}
	const executionId = randomUUID()
	const attemptId = randomUUID()
	const terminalReceiptId = randomUUID()
	const resource = {
		id: resourceId,
		changeId,
		operationId,
		executionId,
		kind: 'worktree',
		path: repo.root,
		branch: 'main',
		ownerInvocationId: null,
		state: 'released' as const,
		inventory: [],
		metadata: {
			transport: null,
			claim: {
				executionId,
				attemptId,
				phase: 'stopped',
				originalExitObserved: true,
				stdoutClosed: true,
				stderrClosed: true,
				stopReceiptId: terminalReceiptId,
			},
		},
		updatedAt: timestamp,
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
	await store.insertImmutable(candidateSchema, candidate)
	await store.insertImmutable(executionSchema, {
		id: executionId,
		changeId,
		operationId,
		revisionId,
		attempt: '1',
		harness: {},
		instructions: 'test',
		contextSnapshot: {},
		startedAt: timestamp,
		stoppedAt: timestamp,
		outcome: 'completed:ready',
		metadata: {
			attemptId,
			resourceId,
			candidateId,
			candidateSourceKey: sourceKey,
			writerSourceKey: sourceKey,
			freshEvidenceRequired: true,
			sourceAfter: sourceObservation,
			sourceComparison: { afterKey: sourceKey },
		},
	})
	await store.insertImmutable(receiptSchema, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'candidate-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {
			candidateId,
			executionId,
			attemptId,
			revisionId,
			resourceId,
			workspacePath: repo.root,
			branch: 'main',
			sourceAfterKey: sourceKey,
			writerSourceKey: sourceKey,
			candidateSourceKey: sourceKey,
			freshEvidenceRequired: true,
		},
		createdAt: timestamp,
	})
	await store.insertImmutable(receiptSchema, {
		id: terminalReceiptId,
		changeId,
		operationId,
		kind: 'execution-terminal',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {
			executionId,
			resourceId,
			attemptId,
			outcome: 'completed:ready',
			candidateId,
			candidateSourceKey: sourceKey,
			writerSourceKey: sourceKey,
			freshEvidenceRequired: true,
			stdoutClosed: true,
			stderrClosed: true,
		},
		createdAt: timestamp,
	})
	await store.admitResource(resource, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'resource-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: timestamp,
	})
	const close = async () => {
		await store.close()
		await repo.cleanup()
		await rm(root, { recursive: true, force: true })
	}
	roots.push(close)
	return { repo, root, storePath, store, git, changeId, operationId, candidateId, resourceId, candidate, operation }
}

afterEach(async () => {
	await Promise.all(roots.splice(0).map((cleanup) => cleanup()))
})

describe('runReadOnlyAssessment', () => {
	test('admits and reopens source-bound assessment plus exact report receipt', async () => {
		const f = await fixture()
		const result = await runReadOnlyAssessment({
			...f,
			role: 'audit',
			workspacePath: f.repo.root,
			now: () => timestamp,
			runRole: async () => ({
				exitCode: 0,
				raw: '{"result":"findings","summary":"one issue","findings":[{"title":"T","detail":"D","severity":"blocker","paths":["README.md"]}]}',
			}),
		})
		expect(result.assessment.sourceKey).toBe(result.sourceKey)
		await f.store.close()
		const reopened = await WorkflowStore.open({
			filePath: f.storePath,
			projectRoot: f.repo.root,
			projectId: 'assessment-project',
		})
		try {
			expect(await reopened.read(assessmentSchema, result.assessment.id)).toEqual(result.assessment)
			expect(await reopened.read(receiptSchema, result.receipt.id)).toEqual(result.receipt)
		} finally {
			await reopened.close()
		}
	})

	test('rejects nonzero, missing, malformed, and implementation-shaped reports without persistence', async () => {
		const f = await fixture()
		for (const response of [
			{ exitCode: 2, raw: '{"result":"pass","summary":"ok","findings":[]}' },
			{ exitCode: 0, raw: null },
			{ exitCode: 0, raw: '{bad' },
			{ exitCode: 0, raw: '{"verdict":"ready","commits":1}' },
		]) {
			await expect(
				runReadOnlyAssessment({
					...f,
					role: 'audit',
					workspacePath: f.repo.root,
					runRole: async () => response,
				}),
			).rejects.toThrow()
		}
		expect(await f.store.list(assessmentSchema)).toEqual([])
		expect(
			(await f.store.readHistory(receiptSchema)).filter((receipt) => receipt.kind === 'assessment-admitted'),
		).toEqual([])
	})

	const mutationCases: Array<{ mutate(root: string): Promise<unknown>; verify(root: string): Promise<void> }> = [
		{
			mutate: (root) => writeFile(path.join(root, 'README.md'), 'mutated tracked\n'),
			verify: async (root) => {
				const contents = await readFile(path.join(root, 'README.md'), 'utf8')
				expect(contents).toBe('mutated tracked\n')
			},
		},
		{
			mutate: (root) => writeFile(path.join(root, 'new-source.ts'), 'export {}\n'),
			verify: async (root) =>
				expect(await readFile(path.join(root, 'new-source.ts'), 'utf8')).toBe('export {}\n'),
		},
		{
			mutate: async (root) => {
				await writeFile(path.join(root, 'README.md'), 'staged mutation\n')
				await exec('git', ['-C', root, 'add', 'README.md'])
			},
			verify: async (root) =>
				expect((await exec('git', ['-C', root, 'diff', '--cached', '--', 'README.md'])).stdout).toContain(
					'staged mutation',
				),
		},
		{
			mutate: (root) => exec('git', ['-C', root, 'update-ref', 'refs/heads/assessment-mutated', 'HEAD']),
			verify: async (root) => {
				const result = await exec('git', ['-C', root, 'show-ref', '--verify', 'refs/heads/assessment-mutated'])
				expect(result.stdout).toContain('refs/heads/assessment-mutated')
			},
		},
		{
			mutate: async (root) => {
				await writeFile(path.join(root, '.gitignore'), 'ignored-*\n')
				await exec('git', ['-C', root, 'add', '.gitignore'])
				await exec('git', ['-C', root, 'commit', '-m', 'ignore fixture'])
				await writeFile(path.join(root, 'ignored-mutated.txt'), 'preserved')
			},
			verify: async (root) =>
				expect(await readFile(path.join(root, 'ignored-mutated.txt'), 'utf8')).toBe('preserved'),
		},
	]
	test.each(
		mutationCases.map((scenario, index) => ({
			...scenario,
			kind: ['tracked', 'new-source', 'index', 'ref', 'ignored'][index],
		})),
	)('refuses $kind mutation without reverting bytes', async (scenario) => {
		const fresh = await fixture()
		await expect(
			runReadOnlyAssessment({
				...fresh,
				role: 'audit',
				workspacePath: fresh.repo.root,
				runRole: async () => {
					await scenario.mutate(fresh.repo.root)
					return { exitCode: 0, raw: '{"result":"pass","summary":"clean","findings":[]}' }
				},
			}),
		).rejects.toThrow(/changed source|observation changed|HEAD\/ref|Candidate|current candidate/i)
		expect(await fresh.store.list(assessmentSchema)).toEqual([])
		await scenario.verify(fresh.repo.root)
	})

	test('refuses a candidate that advances while the asynchronous role is running', async () => {
		const f = await fixture()
		await expect(
			runReadOnlyAssessment({
				...f,
				role: 'audit',
				workspacePath: f.repo.root,
				runRole: async () => {
					await writeFile(path.join(f.repo.root, 'README.md'), 'concurrent source advancement')
					return { exitCode: 0, raw: '{"result":"pass","summary":"clean","findings":[]}' }
				},
			}),
		).rejects.toThrow(/changed source|source differs/i)
		expect(await f.store.list(assessmentSchema)).toEqual([])
		expect(await readFile(path.join(f.repo.root, 'README.md'), 'utf8')).toBe('concurrent source advancement')
	})
})
