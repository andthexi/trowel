import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	gateSchema,
	operationSchema,
	resourceSchema,
	revisionSchema,
	type ChangeRecord,
	type OperationRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { prepareOwnedWorktree, runOwnedExecution } from '../work/execution.ts'
import { runCandidateGates, type GatePhase } from '../work/gates.ts'
import { createRevisionSnapshot } from '../work/revisions.ts'
import { setupTestRepo } from './git-repo.ts'

export type OperationControlFixture = {
	root: string
	storageRoot: string
	filePath: string
	store: WorkflowStore
	operation: OperationRecord
	candidate: NonNullable<Awaited<ReturnType<typeof runOwnedExecution>>['candidate']>
	gateContext: {
		changeId: string
		projectRoot: string
		workspace: string
		attemptId: string
		step: GatePhase
		gateId: string
		candidateId: string
	}
	resourceId: string
	close(): Promise<void>
}

/** Real Git + Equipped JSON + owned local Node child + real Gate; no harness/provider call. */
export async function createOperationControlFixture(
	options: {
		gate?: boolean
		emptyGate?: boolean
		copiedInput?: boolean
		closedBlocker?: boolean
		committedSource?: boolean
		canonicalProjectIdentity?: boolean
	} = {},
): Promise<OperationControlFixture> {
	const owners: Array<() => Promise<void>> = []
	const preparation = prepareOperationControlFixture(options, (cleanup) => owners.push(cleanup))
	try {
		let next = await preparation.next()
		while (!next.done) next = await preparation.next()
		return next.value
	} catch (error) {
		const failures: unknown[] = []
		for (const cleanup of owners.reverse()) {
			try {
				await cleanup()
			} catch (cleanupError) {
				failures.push(cleanupError)
			}
		}
		if (failures.length)
			throw new AggregateError([error, ...failures], 'Operation fixture setup and owned cleanup failed.', {
				cause: error,
			})
		throw error
	}
}

export async function* prepareOperationControlFixture(
	options: {
		gate?: boolean
		emptyGate?: boolean
		copiedInput?: boolean
		closedBlocker?: boolean
		committedSource?: boolean
		canonicalProjectIdentity?: boolean
	} = {},
	cleanup?: (work: () => Promise<void>) => void,
	signal?: AbortSignal,
): AsyncGenerator<string, OperationControlFixture> {
	const repo = await setupTestRepo({ prefix: 'trowel-operation-admission-' })
	cleanup?.(() => repo.cleanup())
	const storageRoot = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-operation-storage-'))
	cleanup?.(() => rm(storageRoot, { recursive: true, force: true }))
	const filePath = path.join(storageRoot, 'workflow.json')
	const configRoot = path.join(repo.root, '.trowel')
	await mkdir(configRoot)
	const policy = options.gate === false || options.emptyGate ? [] : [':']
	if (options.copiedInput) {
		await writeFile(path.join(repo.root, 'verification-input.txt'), 'original copied input\n')
		const exclude = path.join(repo.root, '.git', 'info', 'exclude')
		await writeFile(exclude, `${await readFile(exclude, 'utf8')}\nverification-input.txt\n`)
	}
	const config = {
		storage: { type: 'json', path: filePath },
		harness: { type: 'claude' },
		...(options.copiedInput ? { turn: { copyToWorktree: ['verification-input.txt'], maxConcurrent: 1 } } : {}),
		work: { gate: policy },
	}
	const configPath = path.join(configRoot, 'config.json')
	await writeFile(configPath, JSON.stringify(config))
	await exec('git', ['-C', repo.root, 'add', '.'])
	await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'operation admission fixture'])
	await exec('git', ['-C', repo.root, 'branch', 'audit-operation'])
	const git = createRepoGit(repo.root)
	const sourceSha = await git.resolveRef('HEAD')
	const now = new Date().toISOString()
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: repo.root,
		projectId: options.canonicalProjectIdentity ? repo.root : 'operation-admission-test',
		initialize: true,
	})
	cleanup?.(() => store.close())
	const operationId = '10000000-0000-4000-8000-000000000002'
	const revisionId = '10000000-0000-4000-8000-000000000001'
	const operation: OperationRecord = {
		id: operationId,
		changeId: '1',
		revisionId,
		kind: 'sliceImplement',
		sliceIds: ['2'],
		expectedVersion: '1',
		sourceRef: 'refs/heads/audit-operation',
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: now,
	}
	const change: ChangeRecord = {
		id: '1',
		title: 'Operation admission',
		body: 'Native verification fixture',
		targetBranch: 'main',
		changeBranch: 'audit-operation',
		createdAt: now,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const slices: SliceRecord[] = [
		{
			id: '2',
			changeId: '1',
			title: 'Slice 2',
			body: 'fixture',
			blockedBy: [],
			readyForAgent: true,
			sliceBranch: 'audit-operation',
			createdAt: now,
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			materialization: {},
		},
	]
	if (options.closedBlocker) {
		slices[0]!.blockedBy = ['3']
		slices.push({ ...slices[0]!, id: '3', title: 'Closed without acceptance', blockedBy: [], closedAt: now })
	}
	const initialRevision = createRevisionSnapshot(change, slices)
	const receipt = (kind: string, id: string | null, source: string | null, base: string | null) => ({
		id: randomUUID(),
		changeId: '1',
		operationId: id,
		kind,
		sourceId: source,
		baseId: base,
		payload: {},
		createdAt: now,
	})
	await store.admitChange(change, receipt('change-admitted', null, null, null))
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: initialRevision.contract,
		blockerGraph: initialRevision.blockerGraph,
		approvedAt: now,
		approvedBy: 'fixture',
	})
	for (const slice of slices) await store.insertInitialSlice(slice)
	const admitted = await store.admitOperation(
		operation,
		receipt('operation-admitted', operationId, sourceSha, sourceSha),
	)
	yield 'native Repo admission'
	const prepared = await prepareOwnedWorktree({
		store,
		operation: admitted,
		copyToWorktree: options.copiedInput ? ['verification-input.txt'] : [],
	})
	const attemptId = randomUUID()
	yield 'owned worktree preparation'
	const produced = await runOwnedExecution({
		store,
		git,
		operation: admitted,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		attempt: {
			id: attemptId,
			changeId: '1',
			operationId,
			ordinal: '1',
			budget: '0',
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
			consumedAt: now,
		},
		destinationKey: operationId,
		instructions: 'unchanged',
		contextSnapshot: {},
		maxConcurrent: 1,
		checkControl: async () =>
			signal?.aborted
				? 'stopping'
				: ((await store.read(operationSchema, operationId))?.desiredControl ?? 'stopping'),
		commitCount: async () =>
			options.committedSource
				? Number(
						(
							await exec('git', [
								'-C',
								prepared.worktreePath,
								'rev-list',
								'--count',
								`${sourceSha}..HEAD`,
							])
						).stdout.trim(),
					)
				: 0,
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			...(options.copiedInput ? { configuredInputSelection: ['verification-input.txt'] } : {}),
			configIdentity: 'fixture-node',
			instructions: 'unchanged',
			contextSnapshot: {},
			launch: async ({ outputPath }) => {
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));if(process.argv[2]==='commit'){fs.writeFileSync('README.md','actual committed Slice work\\n');const cp=require('node:child_process');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','actual Slice fixture work'])}o.verdict='ready';o.explanation='Native candidate';fs.writeFileSync(p,JSON.stringify(o))",
						outputPath,
						options.committedSource ? 'commit' : 'unchanged',
					],
					{ cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
				)
				const closed = waitForChildClose(child)
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child), closed }
			},
		}),
	})
	if (!produced.candidate)
		throw new Error(
			`Real local producer did not admit a Candidate: ${produced.execution.outcome}; ${produced.execution.metadata.outputReason ?? 'no output reason'}`,
		)
	yield 'owned producer execution'
	if (options.gate !== false) {
		const gate = await runCandidateGates({
			store,
			projectRoot: repo.root,
			workspace: prepared.worktreePath,
			candidateId: produced.candidate.id,
			attemptId,
			step: 'implement',
			signal,
		})
		if (
			(options.emptyGate && gate.gate.status !== 'empty') ||
			(!options.emptyGate && gate.gate.status !== 'passed')
		)
			throw new Error(`Real verification Gate returned '${gate.gate.status}' unexpectedly.`)
	}
	yield 'exact candidate Gate'
	const gateRows = await store.list(gateSchema)
	const selectedGate = gateRows
		.filter((gate) => gate.candidateId === produced.candidate!.id && gate.step === 'implement')
		.sort((a, b) => b.createdAt.localeCompare(a.createdAt))[0]
	const gateContext = {
		changeId: '1',
		projectRoot: repo.root,
		workspace: prepared.worktreePath,
		attemptId,
		step: 'implement' as const,
		gateId: selectedGate?.id ?? randomUUID(),
		candidateId: produced.candidate.id,
	}
	const admittedOperation = await store.read(operationSchema, operationId)
	const ownedResource = (await store.list(resourceSchema)).find(
		(item) => item.operationId === operationId && item.kind === 'worktree',
	)
	if (!admittedOperation || !ownedResource)
		throw new Error('Native operation fixture lacks its authoritative Operation/Resource rows.')
	return {
		root: repo.root,
		storageRoot,
		filePath,
		store,
		operation: admittedOperation,
		candidate: produced.candidate,
		resourceId: ownedResource.id,
		gateContext,
		close: async () => {
			await store.close()
			await repo.cleanup()
			await rm(storageRoot, { recursive: true, force: true })
		},
	}
}
