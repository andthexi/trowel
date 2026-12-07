import { randomUUID } from 'node:crypto'
import { lstat, mkdir, mkdtemp, readFile, realpath, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'

import { v } from 'valleyed'
import { afterAll, afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import {
	attemptSchema,
	executionPipe,
	executionSchema,
	operationSchema,
	receiptPipe,
	receiptSchema,
	resourcePipe,
	resourceSchema,
	revisionSchema,
	type OperationRecord,
	type AttemptRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { validateJson } from '../utils/parse-json.ts'
import { exec } from '../utils/shell.ts'
import { observeCurrentAssessmentSource, runReadOnlyAssessment } from './assessment.ts'
import {
	readProducerTransportChain,
	readProducerTransport,
	readStoppedAttemptContinuation,
} from './execution-transports.ts'
import {
	continueOwnedExecution,
	prepareOwnedWorktree,
	resolveActualExecutionWorkspaceBinding,
	runOwnedExecution,
	type OwnedExecutionResult,
} from './execution.ts'
import { runCandidateGates } from './gates.ts'
import * as ownership from './ownership.ts'

let fixture: {
	repo: Awaited<ReturnType<typeof setupTestRepo>>
	store: WorkflowStore
	storageRoot: string
	filePath: string
	operation: OperationRecord
	producer: OwnedExecutionResult | null
	workspacePath: string
	originalInput: Buffer
} | null = null

let setupPending: Promise<void> | null = null
let drain: Promise<void> = Promise.resolve()
describe('existing canonical fixture', () => {
	beforeEach(() => {
		setupPending = drain.then(prepareProducer)
		return setupPending
	})
	afterAll(() => drain)
	async function prepareProducer() {
		const repo = await setupTestRepo({ prefix: 'canonical-producer-chain-' })
		const storageRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'canonical-producer-store-'))
		const filePath = path.join(storageRoot, 'workflow.json')
		await writeFile(path.join(repo.root, '.env.chain-fixture'), 'synthetic original copied input\n')
		const exclude = path.join(repo.root, '.git', 'info', 'exclude')
		await writeFile(exclude, `${await readFile(exclude, 'utf8')}\n.env.chain-fixture\n`)
		await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
		const git = createRepoGit(repo.root),
			sourceSha = await git.resolveRef('HEAD', repo.root)
		const now = new Date().toISOString(),
			operationId = randomUUID(),
			revisionId = randomUUID()
		const branch = `chain-${operationId}`
		await exec('git', ['-C', repo.root, 'branch', branch, sourceSha])
		const store = await WorkflowStore.open({
			filePath,
			projectRoot: repo.root,
			projectId: 'canonical-producer-chain',
			initialize: true,
		})
		const operation: OperationRecord = {
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'sliceImplement',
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
				title: 'Canonical producer',
				body: 'Offline actual producer.',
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
		const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: ['.env.chain-fixture'] })
		const workspacePath = prepared.worktreePath
		fixture = {
			repo,
			storageRoot,
			filePath,
			store,
			operation,
			workspacePath,
			producer: null,
			originalInput: await readFile(path.join(workspacePath, '.env.chain-fixture')),
		}
		const producer = await runOwnedExecution({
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
				consumedAt: now,
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
			},
			destinationKey: operationId,
			instructions: 'Actual chain producer.',
			contextSnapshot: {},
			maxConcurrent: 1,
			commitCount: async () => 1,
			resolveSelection: async () => ({
				harness: { name: 'fixture-node', model: null },
				instructions: 'Actual chain producer.',
				contextSnapshot: {},
				configIdentity: 'fixture',
				configuredInputSelection: ['.env.chain-fixture'],
				launch: async ({ outputPath }) => {
					const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')
					const script =
						"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));fs.writeFileSync('README.md','real canonical producer\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','canonical producer']);o.verdict='ready';o.notes='Actual committed source.';fs.writeFileSync(p,JSON.stringify(o))"
					const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
						cwd: workspacePath,
						stdio: ['pipe', 'pipe', 'pipe'],
					})
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child) }
				},
			}),
		})
		if (!producer.candidate || producer.resource.state !== 'released')
			throw new Error(`Actual producer did not settle: ${producer.execution.outcome}`)
		const current = await store.read(operationSchema, operationId)
		if (!current) throw new Error('Actual producer Operation missing.')
		fixture.producer = producer
		fixture.operation = current
	}
	afterEach(() => {
		drain = settleFixture()
		return drain
	})
	async function settleFixture() {
		await setupPending?.catch(() => undefined)
		if (!fixture) return
		const f = fixture
		fixture = null
		const resources = await f.store.list(resourceSchema)
		await f.store.close()
		if (resources.some((row) => row.state !== 'released'))
			throw new Error(`Preserve uncertain new chain fixture: ${f.repo.root}; ${f.storageRoot}`)
		await exec('git', ['-C', f.repo.root, 'worktree', 'remove', '--force', f.workspacePath])
		await f.repo.cleanup()
		await rm(f.storageRoot, { recursive: true, force: true })
	}

	async function readChain(currentInputs: 'safe' | 'exact' = 'exact') {
		if (!fixture?.producer?.candidate) throw new Error('Actual producer fixture missing.')
		const f = fixture
		const workspaceBinding = await resolveActualExecutionWorkspaceBinding({
			store: f.store,
			workspacePath: f.workspacePath,
			sourceRef: f.operation.sourceRef,
		})
		return readProducerTransportChain({
			store: f.store,
			candidate: f.producer!.candidate!,
			operation: f.operation,
			workspaceBinding,
			currentInputs,
		})
	}

	const privateStorePipe = v.merge(
		v.record(v.string(), v.any()),
		v.object({
			trowelReceipt: v.record(v.string(), receiptPipe),
			trowelExecution: v.record(v.string(), executionPipe),
			trowelResource: v.record(v.string(), resourcePipe),
		}),
	)
	async function damagePrivateStore(mutate: (rows: ReturnType<typeof readPrivateRows>) => void) {
		const f = fixture!
		await f.store.close()
		const rows = readPrivateRows(await readFile(f.filePath, 'utf8'))
		mutate(rows)
		await writeFile(f.filePath, JSON.stringify(rows))
		f.store = await WorkflowStore.open({
			filePath: f.filePath,
			projectRoot: f.repo.root,
			projectId: 'canonical-producer-chain',
		})
	}
	function readPrivateRows(bytes: string) {
		return validateJson(privateStorePipe, bytes, 'Private native fixture mutation rejected')
	}

	describe('canonical actual producer transport/input readback', () => {
		test('single producer preserves ordered transport, original copied-input creation, and started source', async () => {
			const f = fixture!,
				chain = await readChain()
			expect(chain.transports.map((item) => item.executionId)).toEqual([f.producer!.execution.id])
			expect(chain.nodes[0]?.startedSourceSha).toBe(f.operation.expectedSource)
			expect(chain.nodes[0]?.inputs.boundary).toBe('worktree-creation')
			expect(chain.nodes[0]?.inputs.configuredSelection).toEqual(['.env.chain-fixture'])
			const creation = await f.store.read(receiptSchema, chain.nodes[0]!.creationReceiptId!)
			expect(creation?.kind).toBe('worktree-inputs-created')
			expect(creation?.payload.snapshot).toEqual(chain.nodes[0]!.inputs)
			expect(await f.store.read(executionSchema, f.producer!.execution.id)).toEqual(f.producer!.execution)
			expect(await f.store.list(attemptSchema)).toHaveLength(1)
		})
		test('current copied-input alteration refuses exact authority but safe retained provenance never recopies', async () => {
			const f = fixture!,
				input = path.join(f.workspacePath, '.env.chain-fixture')
			await writeFile(input, 'safe retained edit\n')
			await expect(readChain()).rejects.toThrow(/copied input observations changed/)
			const chain = await readChain('safe')
			expect(chain.nodes[0]?.inputs.entries[0]?.destinationDigest).not.toBeNull()
			expect(await readFile(input, 'utf8')).toBe('safe retained edit\n')
		})
		test('old producer transport byte alteration fails physical authority', async () => {
			const file = fixture!.producer!.transport.path
			await writeFile(file, 'damaged original transport')
			await expect(readChain()).rejects.toThrow(/transport final bytes changed/)
			expect(await readFile(file, 'utf8')).toBe('damaged original transport')
		})
		test('missing immutable stopped transition refuses historical authority', async () => {
			await damagePrivateStore((rows) => {
				for (const [id, row] of Object.entries(rows.trowelReceipt))
					if (row.kind === 'execution-resource-stopped') delete rows.trowelReceipt[id]
			})
			await expect(readChain()).rejects.toThrow(/stopped Resource receipt missing/)
		})
		test('duplicate Candidate edge refuses historical authority', async () => {
			await damagePrivateStore((rows) => {
				const admission = Object.values(rows.trowelReceipt).find((row) => row.kind === 'candidate-admitted')!
				const id = randomUUID()
				rows.trowelReceipt[id] = { ...admission, id }
			})
			await expect(readChain()).rejects.toThrow(/Candidate admission missing\/duplicate/)
		})
		test('self retained edge is rejected as a cycle before accepting metadata transport lists', async () => {
			const f = fixture!,
				producer = f.producer!
			await damagePrivateStore((rows) => {
				const admission = Object.values(rows.trowelReceipt).find((row) => row.kind === 'candidate-admitted')!
				const terminal = Object.values(rows.trowelReceipt).find((row) => row.kind === 'execution-terminal')!
				const planId = randomUUID(),
					id = randomUUID()
				admission.payload.retainedCandidateId = producer.candidate!.id
				admission.payload.retainedPlanId = planId
				const execution = rows.trowelExecution[producer.execution.id]!
				execution.metadata.retainedCandidateId = producer.candidate!.id
				execution.metadata.retainedPlanId = planId
				rows.trowelReceipt[id] = {
					...admission,
					id,
					kind: 'execution-retained-candidate-bound',
					payload: {
						kind: 'retained-candidate',
						candidateId: producer.candidate!.id,
						producerExecutionId: producer.execution.id,
						producerResourceId: producer.resource.id,
						producerTerminalReceiptId: terminal.id,
						candidateReceiptId: admission.id,
						planId,
						assessmentId: randomUUID(),
						assessmentReceiptId: randomUUID(),
						attemptId: execution.metadata.attemptId,
						episodeId: randomUUID(),
						executionId: execution.id,
						resourceId: producer.resource.id,
						invocationId: execution.metadata.invocationId,
						retainedSourceSha: producer.candidate!.sourceSha,
						retainedSourceKey: admission.payload.candidateSourceKey,
						originalAppliedReceiptId: admission.payload.inputApplicationReceiptId,
						creationReceiptId: null,
						currentAppliedInputObservations: execution.metadata.currentAppliedInputObservations,
						inputObservationKey: admission.payload.inputObservationKey,
						retainedTransports: [],
					},
				}
			})
			await expect(readChain()).rejects.toThrow(/cycle\/duplicate Candidate edge/)
		})
		test('damaged original creation link cannot be relabeled empty', async () => {
			await damagePrivateStore((rows) => {
				for (const row of Object.values(rows.trowelReceipt))
					if (row.kind === 'execution-inputs-applied') row.payload.creationReceiptId = null
			})
			await expect(readChain()).rejects.toThrow(/manufactured empty input provenance/)
		})
		test('producer transport symlink refuses physical authority without deleting replacement', async () => {
			const f = fixture!,
				file = f.producer!.transport.path,
				replacement = path.join(f.storageRoot, 'replacement.json')
			await writeFile(replacement, await readFile(file))
			await rm(file)
			await symlink(replacement, file)
			await expect(readChain()).rejects.toThrow(/physical path\/dev\/ino changed/)
			expect((await lstat(file)).isSymbolicLink()).toBe(true)
			expect(await realpath(file)).toBe(replacement)
		})
	})
})

describe('stopped continuation admission', () => {
	let stopped: {
		repo: Awaited<ReturnType<typeof setupTestRepo>>
		store: WorkflowStore
		args: Parameters<typeof runOwnedExecution>[0]
		result: OwnedExecutionResult
		attempt: AttemptRecord
		binding: Awaited<ReturnType<typeof resolveActualExecutionWorkspaceBinding>>
		launches: number
	}
	let pending: Promise<unknown> | null = null
	const calls: Set<Promise<unknown>> = new Set()
	beforeEach(async (context) => {
		const repo = await setupTestRepo({ prefix: 'continuation-admission-repo-' }),
			storageRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'continuation-admission-store-'))
		const store = await WorkflowStore.open({
			filePath: path.join(storageRoot, 'workflow.json'),
			projectRoot: repo.root,
			projectId: 'continuation-admission',
			initialize: true,
		})
		await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
		await writeFile(
			path.join(repo.root, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: store.identity.filePath },
				harness: { type: 'claude' },
				turn: { copyToWorktree: [], maxConcurrent: 1 },
				work: { gate: ['test -f README.md'] },
			}),
		)
		await exec('git', ['-C', repo.root, 'add', '.trowel/config.json'])
		await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'stopped fixture config'])
		const git = createRepoGit(repo.root),
			source = await git.resolveRef('HEAD', repo.root),
			now = new Date().toISOString(),
			operationId = randomUUID(),
			revisionId = randomUUID()
		const operation: OperationRecord = {
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'sliceImplement',
			sliceIds: [],
			expectedVersion: '1',
			sourceRef: 'refs/heads/main',
			destinationRef: 'refs/heads/main',
			expectedSource: source,
			expectedBase: source,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: now,
		}
		await store.withSession(async () => {
			await store.admitChange(
				{
					id: '1',
					title: 'Stopped continuation',
					body: 'Actual stopped writer.',
					targetBranch: 'main',
					changeBranch: 'main',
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
				sourceId: source,
				baseId: source,
				payload: {},
				createdAt: now,
			})
		})
		let launches = 0
		const args: Parameters<typeof runOwnedExecution>[0] = {
			store,
			git,
			operation,
			attempt: {
				id: randomUUID(),
				changeId: '1',
				operationId,
				ordinal: '1',
				budget: '0',
				consumedAt: now,
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
			},
			workspacePath: repo.root,
			destinationKey: operationId,
			instructions: 'Actual stopped writer.',
			contextSnapshot: {},
			maxConcurrent: 1,
			commitCount: async () => 0,
			resolveSelection: async () => ({
				harness: { name: 'fixture-node', model: null },
				instructions: 'Actual stopped writer.',
				contextSnapshot: {},
				configIdentity: 'fixture',
				launch: async ({ outputPath }) => {
					if (context.signal.aborted) throw new Error('Expired fixture cannot spawn.')
					launches++
					const { spawnHarness, waitForChildClose, waitForChildExit } =
						await import('../harnesses/process.ts')
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Real failed child final output';fs.writeFileSync(p,JSON.stringify(o));process.exit(1)",
							outputPath,
						],
						{ cwd: repo.root, stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					pending = waitForChildClose(child)
					return { child, waitForExit: waitForChildExit(child) }
				},
			}),
		}
		if (context.task.name.includes('natural insufficient')) {
			let controlReads = 0
			args.checkControl = async () => (++controlReads === 5 ? 'stopping' : 'running')
		}
		const result = await runOwnedExecution(args),
			attempt = (await store.read(attemptSchema, args.attempt.id))!,
			binding = await resolveActualExecutionWorkspaceBinding({
				store,
				workspacePath: repo.root,
				sourceRef: operation.sourceRef,
			})
		expect(result.resource.state).toBe('held')
		expect(result.candidate).toBeNull()
		expect(launches).toBe(context.task.name.includes('natural insufficient') ? 0 : 1)
		stopped = { repo, store, args, result, attempt, binding, launches }
	})
	afterEach(async () => {
		while (calls.size) await Promise.allSettled([...calls])
		vi.restoreAllMocks()
		await pending
		pending = null
		if (stopped) await stopped.store.close()
	})
	function ownedCall<T>(fn: () => Promise<T>) {
		const promise = fn()
		calls.add(promise)
		void promise.then(
			() => calls.delete(promise),
			() => calls.delete(promise),
		)
		return promise
	}
	async function variant(mutate: (rows: Record<string, Record<string, any>>) => void) {
		const s = stopped,
			identity = s.store.identity
		await s.store.close()
		const rows = JSON.parse(await readFile(identity.filePath, 'utf8')) as Record<string, Record<string, any>>
		mutate(rows)
		await writeFile(identity.filePath, JSON.stringify(rows))
		s.store = await WorkflowStore.open(identity)
		s.args.store = s.store
		s.result.resource = (await s.store.read(resourceSchema, s.result.resource.id))!
	}
	const read = () =>
		readStoppedAttemptContinuation({
			store: stopped.store,
			operation: stopped.args.operation,
			attempt: stopped.attempt,
			resource: stopped.result.resource,
			binding: stopped.binding,
		})
	test('insufficient immutable digest preserves exact stopped claim and native JSON bytes/devino', async () => {
		await variant((rows) => {
			delete rows.trowelExecution![stopped.result.execution.id]!.metadata.transport.finalSha256
			for (const row of Object.values(rows.trowelReceipt!))
				if (row.kind === 'execution-terminal') delete row.payload.transport.finalSha256
		})
		const s = stopped,
			file = s.store.identity.filePath,
			bytes = await readFile(file),
			info = await lstat(file)
		const claim = ownership.readWriterClaim(s.result.resource)!
		await expect(
			continueOwnedExecution({
				...s.args,
				attempt: s.attempt,
				resourceId: s.result.resource.id,
				executionId: s.result.execution.id,
				checkpointId: claim.checkpointId!,
			}),
		).rejects.toThrow(/historical-provenance-unavailable/)
		expect(await readFile(file)).toEqual(bytes)
		const after = await lstat(file)
		expect([after.dev, after.ino, after.mtimeMs]).toEqual([info.dev, info.ino, info.mtimeMs])
		const rows = JSON.parse((await readFile(file)).toString()) as Record<string, Record<string, any>>
		expect(rows.trowelResource![s.result.resource.id]).toEqual(s.result.resource)
		expect(rows.trowelAttempt![s.attempt.id]).toEqual(s.attempt)
		expect(Object.values(rows.trowelReceipt!).filter((r) => r.kind === 'execution-attempt-continued')).toEqual([])
		expect(s.launches).toBe(1)
	})
	test('compatible earlier identity-only and authentic terminal digest compose without future receipt', async () => {
		await variant((rows) => {
			delete rows.trowelExecution![stopped.result.execution.id]!.metadata.transport.finalSha256
		})
		const proof = await read()
		expect(proof.transports).toEqual([
			{
				path: stopped.result.transport.path,
				identity: stopped.result.transport.identity,
				executionId: stopped.result.execution.id,
				finalSha256: stopped.result.transport.finalSha256,
			},
		])
		expect(proof.reservations).toHaveLength(1)
		expect(proof.consumed.kind).toBe('execution-attempt-consumed')
		const claim = ownership.readWriterClaim(stopped.result.resource)!
		await expect(
			continueOwnedExecution({
				...stopped.args,
				attempt: stopped.attempt,
				resourceId: stopped.result.resource.id,
				executionId: stopped.result.execution.id,
				checkpointId: claim.checkpointId!,
				beforeDispatch: async () => {
					throw new Error('Complete proof reached public preflight dispatch boundary')
				},
			}),
		).rejects.toThrow(/Complete proof reached public preflight/)
		expect(
			(await stopped.store.readHistory(receiptSchema)).filter(
				(r) => r.kind === 'execution-resource-continuation-reserved',
			),
		).toEqual([])
	})
	test('reservation rechecks exact selected full Resource before any continuation receipt', async () => {
		const s = stopped,
			selected = s.result.resource,
			claim = ownership.readWriterClaim(selected)!
		let drifted = selected
		await expect(
			continueOwnedExecution({
				...s.args,
				attempt: s.attempt,
				resourceId: selected.id,
				executionId: s.result.execution.id,
				checkpointId: claim.checkpointId!,
				beforeDispatch: async () => {
					drifted = { ...selected, inventory: ['actual-same-owner-inventory-drift'] }
					await s.store.appendReceiptAndTransition(
						resourceSchema,
						selected.id,
						selected,
						{
							id: randomUUID(),
							changeId: selected.changeId,
							operationId: selected.operationId,
							kind: 'fixture-selected-resource-drift',
							sourceId: s.args.operation.expectedSource,
							baseId: s.args.operation.expectedBase,
							payload: {},
							createdAt: new Date().toISOString(),
						},
						() => drifted,
					)
				},
			}),
		).rejects.toThrow(/selected Resource\/Operation changed/)
		expect(await s.store.read(resourceSchema, selected.id)).toEqual(drifted)
		expect(await s.store.read(attemptSchema, s.attempt.id)).toEqual(s.attempt)
		expect(
			(await s.store.readHistory(receiptSchema)).filter(
				(r) =>
					r.kind === 'execution-attempt-continued' || r.kind === 'execution-resource-continuation-reserved',
			),
		).toEqual([])
	})
	test('every present immutable digest must agree even when a complete terminal exists', async () => {
		await variant((rows) => {
			rows.trowelExecution![stopped.result.execution.id]!.metadata.transport.finalSha256 = '0'.repeat(64)
		})
		await expect(read()).rejects.toThrow(/conflicting immutable historical transport/)
	})
	for (const kind of ['old-continuation', 'ready-producer'] as const)
		test(`${kind} final real same-inode mutation is refused`, async () => {
			const s = stopped,
				file = s.result.transport.path,
				before = await lstat(file),
				original = ownership.readPhysicalTransport
			let finalStages = 0
			vi.spyOn(ownership, 'readPhysicalTransport').mockImplementation((args, validate) =>
				original(args, async (bytes) => {
					const value = await validate(bytes)
					if (args.path === file) {
						finalStages++
						await writeFile(file, 'real same-inode final-stage edit')
					}
					return value
				}),
			)
			const reading =
				kind === 'old-continuation'
					? read()
					: readProducerTransport({
							value: s.result.resource.metadata.transport,
							execution: s.result.execution,
							operation: s.args.operation,
							workspacePath: s.repo.root,
						})
			await expect(reading).rejects.toThrow(
				kind === 'old-continuation'
					? /final bytes changed during final readback/
					: /final bytes changed during final readback/,
			)
			expect(finalStages).toBe(1)
			const after = await lstat(file)
			expect([after.dev, after.ino]).toEqual([before.dev, before.ino])
		})

	test('natural insufficient interrupted-before-launch immutable history preserves byte-exact stopped checkpoint', async () => {
		const s = stopped,
			file = s.store.identity.filePath,
			bytes = await readFile(file),
			info = await lstat(file),
			claim = ownership.readWriterClaim(s.result.resource)!
		expect(s.result.execution.outcome).toBe('interrupted-before-launch')
		expect(s.launches).toBe(0)
		expect(s.result.execution.metadata.transport).toBeUndefined()
		await expect(
			continueOwnedExecution({
				...s.args,
				checkControl: undefined,
				attempt: s.attempt,
				resourceId: s.result.resource.id,
				executionId: s.result.execution.id,
				checkpointId: claim.checkpointId!,
			}),
		).rejects.toThrow(/historical-provenance-unavailable/)
		expect(await readFile(file)).toEqual(bytes)
		const after = await lstat(file)
		expect([after.dev, after.ino, after.mtimeMs]).toEqual([info.dev, info.ino, info.mtimeMs])
	})
	describe('complete stopped continuation phases', () => {
		async function* exercise() {
			const s = stopped,
				claim = ownership.readWriterClaim(s.result.resource)!,
				originalExecution = await s.store.read(executionSchema, s.result.execution.id)
			const originalHistory = await s.store.readHistory(receiptSchema)
			let stage = 'continuation'
			const counts: Record<string, number> = {}
			const checkpoint = async (entering: string) => {
				if (process.env.CONTINUATION_PROGRESS)
					await import('node:fs/promises').then(({ appendFile }) =>
						appendFile(
							process.env.CONTINUATION_PROGRESS!,
							JSON.stringify({
								stage,
								entering,
								counts: { ...counts },
								at: performance.now(),
								launches: s.launches,
							}) + '\n',
						),
					)
			}
			for (const name of ['read', 'list', 'withSession'] as const) {
				const original = s.store[name].bind(s.store)
				Object.defineProperty(s.store, name, {
					configurable: true,
					value: async (...args: unknown[]) => {
						counts[name] = (counts[name] ?? 0) + 1
						await checkpoint(name)
						return (original as (...args: unknown[]) => Promise<unknown>)(...args)
					},
				})
			}
			await checkpoint('before-real-continuation')
			const result = await continueOwnedExecution({
				...s.args,
				attempt: s.attempt,
				resourceId: s.result.resource.id,
				executionId: s.result.execution.id,
				checkpointId: claim.checkpointId!,
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					instructions: s.args.instructions,
					contextSnapshot: {},
					configIdentity: 'actual-continued',
					launch: async ({ outputPath }) => {
						const { spawnHarness, waitForChildClose, waitForChildExit } =
							await import('../harnesses/process.ts')
						const child = spawnHarness(
							process.execPath,
							[
								'-e',
								"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','actual continued source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','actual continuation']);o.verdict='ready';o.notes='Real continuation committed source';fs.writeFileSync(p,JSON.stringify(o))",
								outputPath,
							],
							{ cwd: s.repo.root, stdio: ['pipe', 'pipe', 'pipe'] },
						)
						s.launches++
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						pending = waitForChildClose(child)
						return { child, waitForExit: waitForChildExit(child) }
					},
				}),
				commitCount: async () => 1,
			})
			yield 'same Attempt actual continuation'
			expect(result.candidate).not.toBeNull()
			expect(result.execution.outcome).toBe('completed:ready')
			expect(result.resource.state).toBe('released')
			expect(s.launches).toBe(2)
			expect(await s.store.read(executionSchema, s.result.execution.id)).toEqual(originalExecution)
			expect(await s.store.read(attemptSchema, s.attempt.id)).toEqual(s.attempt)
			expect((await s.store.read(operationSchema, s.args.operation.id))!.attemptCount).toBe('1')
			const history = await s.store.readHistory(receiptSchema)
			expect(history.filter((r) => originalHistory.some((old) => old.id === r.id))).toEqual(originalHistory)
			const operation = (await s.store.read(operationSchema, s.args.operation.id))!
			const proof = await readProducerTransportChain({
				store: s.store,
				operation,
				candidate: result.candidate!,
				workspaceBinding: s.binding,
				currentInputs: 'exact',
			})
			expect(proof.transports.map((t) => t.executionId)).toEqual([s.result.execution.id, result.execution.id])
			yield 'complete stopped history and current transport proof'
			stage = 'gate'
			await checkpoint('before-real-gate')
			const gate = await runCandidateGates({
				store: s.store,
				candidateId: result.candidate!.id,
				attemptId: s.attempt.id,
				step: 'implement',
				projectRoot: s.repo.root,
				workspace: s.repo.root,
			})
			expect(gate.gate.status).toBe('passed')
			expect(gate.gate.candidateId).toBe(result.candidate!.id)
			yield 'actual continued Candidate Gate'
			stage = 'assessment'
			await checkpoint('before-current-source-assessment')
			const assessment = await runReadOnlyAssessment({
				store: s.store,
				git: s.args.git,
				changeId: '1',
				operationId: operation.id,
				candidateId: result.candidate!.id,
				resourceId: result.resource.id,
				role: 'audit',
				workspacePath: s.repo.root,
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({ result: 'pass', summary: 'Actual continued current source', findings: [] }),
				}),
			})
			const current = await observeCurrentAssessmentSource({
				store: s.store,
				assessmentId: assessment.assessment.id,
				git: s.args.git,
			})
			expect(current.sourceKey).toBe(assessment.sourceKey)
			expect(current.source.head).toBe(result.candidate!.sourceSha)
			await checkpoint('real-contract-assertions-completed')
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		for (const phase of [
			'same Attempt actual continuation',
			'complete stopped history and current transport proof',
			'actual continued Candidate Gate',
		])
			beforeEach(() =>
				ownedCall(async () => {
					const started = performance.now()
					expect(await phases.next()).toMatchObject({ done: false, value: phase })
					expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
				}),
			)
		test('complete stopped history continues actual child Candidate and real Gate/current source', () =>
			ownedCall(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	})
})
