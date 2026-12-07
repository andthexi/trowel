import type { ChildProcess } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import { appendFile, lstat, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'
import { Writable } from 'node:stream'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import { loadConfig } from '../config/config.ts'
import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	attemptSchema,
	candidateSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { readProducerTransportChain } from './execution-transports.ts'
import {
	continueOwnedExecution,
	resolveActualExecutionWorkspaceBinding,
	runOwnedExecution,
	type OwnedExecutionArgs,
	type OwnedExecutionResult,
} from './execution.ts'
import { runCandidateGates } from './gates.ts'
import {
	readHistoricalGateProducer,
	readNeverLaunchedCessation,
	readNeverLaunchedTransport,
	readWriterClaim,
} from './ownership.ts'
import { ensureFailureEpisode, prepareRecoveryAttempt, readHistoricalFailedGate } from './recovery.ts'

type Fixture = {
	repo: Awaited<ReturnType<typeof setupTestRepo>>
	storageRoot: string
	store: WorkflowStore
	args: OwnedExecutionArgs
	first?: OwnedExecutionResult
	gate?: Awaited<ReturnType<typeof runCandidateGates>>
	assessment?: Awaited<ReturnType<typeof runReadOnlyAssessment>>
	episode?: Awaited<ReturnType<typeof ensureFailureEpisode>>
	plan?: Awaited<ReturnType<typeof prepareRecoveryAttempt>>
	launches: number
}
let fixture: Fixture | null = null
let owner: {
	signal: AbortSignal
	pending: Set<Promise<unknown>>
	children: Array<{ child: ChildProcess; close: Promise<unknown> }>
} | null = null
let drain: Promise<void> = Promise.resolve()
async function mark(phase: string, facts: Record<string, unknown> = {}) {
	if (process.env.EXECUTION_CONTROL_PROGRESS)
		await appendFile(
			process.env.EXECUTION_CONTROL_PROGRESS,
			JSON.stringify({ phase, at: performance.now(), ...facts }) + '\n',
		)
}
function owned<T>(phase: string, fn: () => Promise<T>): Promise<T> {
	const current = owner
	if (!current || current.signal.aborted) throw new Error('Historical fixture expired before allocation.')
	const pending = Promise.resolve().then(async () => {
		await mark(`${phase}:enter`)
		try {
			const result = await fn()
			await mark(`${phase}:done`)
			return result
		} catch (error) {
			await mark(`${phase}:error`, { error: error instanceof Error ? error.message : String(error) })
			throw error
		}
	})
	current.pending.add(pending)
	void pending.then(
		() => current.pending.delete(pending),
		() => current.pending.delete(pending),
	)
	return pending
}
function f(): Fixture {
	if (!fixture) throw new Error('Historical fixture missing.')
	return fixture
}
function receipt(operation: OperationRecord, kind: string, payload: Record<string, unknown>): ReceiptRecord {
	return {
		id: randomUUID(),
		changeId: operation.changeId,
		operationId: operation.id,
		kind,
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload,
		createdAt: new Date().toISOString(),
	}
}
async function launch({
	outputPath,
	writeOutput,
}: Parameters<Awaited<ReturnType<OwnedExecutionArgs['resolveSelection']>>['launch']>[0]) {
	const actual = f(),
		current = owner!
	if (current.signal.aborted) throw new Error('Expired historical fixture cannot spawn.')
	actual.launches++
	const script =
		"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));process.stdout.write('historical real stdout');process.stderr.write('historical real stderr');fs.writeFileSync('README.md','real source '+o.executionId+'\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','actual historical producer']);o.verdict='ready';o.notes='Actual committed source.';fs.writeFileSync(p,JSON.stringify(o))"
	const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
		cwd: actual.args.workspacePath,
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	const appends: Promise<void>[] = []
	const sink = (stream: 'stdout' | 'stderr') =>
		new Writable({
			write(chunk, _encoding, callback) {
				const pending = writeOutput(stream, chunk)
				appends.push(pending)

				void pending.then(
					() => callback(),
					(error: Error) => callback(error),
				)
			},
		})
	const stdout = sink('stdout'),
		stderr = sink('stderr')
	stdout.on('error', () => {})
	stderr.on('error', () => {})
	const close = waitForChildClose(child).then(async () => {
		await Promise.all(appends)
		if (!child.stdout?.readableEnded || !child.stderr?.readableEnded)
			throw new Error('Historical actual child pipes incomplete.')
	})
	current.children.push({ child, close })
	void close.catch(() => undefined)
	child.stdout?.pipe(stdout)
	child.stderr?.pipe(stderr)
	child.stdin?.end()
	return { child, waitForExit: waitForChildExit(child) }
}
beforeEach(async (context) => {
	await drain
	owner = { signal: context.signal, pending: new Set(), children: [] }
})
beforeEach(() =>
	owned('bootstrap', async () => {
		const repo = await setupTestRepo({ prefix: 'historical-proof-repo-' })
		const storageRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'historical-proof-store-')),
			filePath = path.join(storageRoot, 'workflow.json')
		await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
		await writeFile(
			path.join(repo.root, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: filePath },
				harness: { type: 'claude' },
				turn: { copyToWorktree: [], maxConcurrent: 1 },
				work: { gate: ['node -e "process.stdout.write(\'failed Gate stdout\');process.exit(1)"'] },
			}),
		)
		await exec('git', ['-C', repo.root, 'add', '.trowel/config.json'])
		await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'historical fixture config'])
		const git = createRepoGit(repo.root),
			source = await git.resolveRef('HEAD', repo.root)
		const store = await WorkflowStore.open({
			filePath,
			projectRoot: repo.root,
			projectId: 'historical-proof',
			initialize: true,
		})
		const now = new Date().toISOString(),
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
		const args: OwnedExecutionArgs = {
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
			instructions: 'Actual historical producer.',
			contextSnapshot: {},
			maxConcurrent: 1,
			commitCount: async (cwd) =>
				Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${source}..HEAD`])).stdout.trim()),
			resolveSelection: async () => ({
				harness: { name: 'fixture-node', model: null },
				instructions: 'Actual historical producer.',
				contextSnapshot: {},
				configIdentity: 'historical',
				launch,
			}),
		}
		fixture = { repo, storageRoot, store, args, launches: 0 }
		await mark('registered-new-fixture', { root: repo.root, storageRoot, filePath })
	}),
)
beforeEach(() =>
	owned('domain', async () => {
		const actual = f(),
			operation = actual.args.operation,
			now = operation.updatedAt
		await actual.store.withSession(async () => {
			await actual.store.admitChange(
				{
					id: '1',
					title: 'Historical proof',
					body: 'Authentic producer history.',
					targetBranch: 'main',
					changeBranch: 'main',
					createdAt: now,
					closedAt: null,
					activeRevisionId: operation.revisionId,
					materialization: {},
				},
				{ ...receipt(operation, 'change-admitted', {}), operationId: null },
			)
			await actual.store.insertImmutable(revisionSchema, {
				id: operation.revisionId,
				changeId: '1',
				revision: '1',
				parentRevisionId: null,
				contract: {},
				blockerGraph: {},
				approvedAt: now,
				approvedBy: 'fixture',
			})
			await actual.store.admitOperation(operation, receipt(operation, 'operation-admitted', {}))
		})
	}),
)
beforeEach(() =>
	owned('actual-first-producer', async () => {
		const actual = f()
		actual.first = await runOwnedExecution(actual.args)
		expect(actual.first.candidate).not.toBeNull()
	}),
)
beforeEach(() =>
	owned('actual-failed-gate', async () => {
		const actual = f()
		actual.gate = await runCandidateGates({
			store: actual.store,
			candidateId: actual.first!.candidate!.id,
			attemptId: actual.args.attempt.id,
			step: 'implement',
			projectRoot: actual.repo.root,
			workspace: actual.repo.root,
		})
		expect(actual.gate.gate.status).toBe('failed')
	}),
)
afterEach(() => {
	const current = owner
	if (!current) return drain
	drain = (async () => {
		while (current.pending.size) await Promise.allSettled([...current.pending])
		await Promise.all(current.children.map((item) => item.close))
		if (fixture) {
			await mark('preserved', { root: fixture.repo.root, storageRoot: fixture.storageRoot })
			await fixture.store.close()
		}
		fixture = null
		owner = null
	})()
	return drain
})
async function ownershipFileIdentity(file: string) {
	const info = await lstat(file)
	return { dev: info.dev, ino: info.ino }
}
async function chain() {
	const actual = f(),
		operation = (await actual.store.read(operationSchema, actual.args.operation.id))!
	const workspaceBinding = await resolveActualExecutionWorkspaceBinding({
		store: actual.store,
		workspacePath: actual.repo.root,
		sourceRef: operation.sourceRef,
	})
	return readProducerTransportChain({
		store: actual.store,
		operation,
		candidate: actual.first!.candidate!,
		workspaceBinding,
		currentInputs: 'safe',
	})
}
async function privateVariant(bytes: string, mutate: (rows: Record<string, Record<string, any>>) => void) {
	const actual = f(),
		identity = actual.store.identity
	await actual.store.close()
	const rows = JSON.parse(bytes) as Record<string, Record<string, any>>
	mutate(rows)
	await writeFile(identity.filePath, JSON.stringify(rows))
	actual.store = await WorkflowStore.open(identity)
	actual.args.store = actual.store
}
describe('actual released failed Gate historical producer snapshot', () => {
	test('authenticates complete snapshot after owner/count evolution', () =>
		owned('historical-released-owner-readback', async () => {
			const actual = f(),
				producer = (await chain()).nodes.at(-1)!
			const proof = await readHistoricalFailedGate({
				store: actual.store,
				gateId: actual.gate!.gate.id,
				producer,
			})
			expect(proof.resource.ownerInvocationId).toBeNull()
			expect(readWriterClaim(proof.resource)?.invocationId).toBe(proof.reservation.payload.invocationId)
			const captured = await readHistoricalGateProducer(actual.store, actual.gate!.gate.id)
			expect(captured.projection.operation.attemptCount).toBe('1')
			const before = (await actual.store.read(operationSchema, actual.args.operation.id))!
			await actual.store.appendReceiptAndTransition(
				operationSchema,
				before.id,
				before,
				receipt(before, 'fixture-owner-evolution', {}),
				(current) => ({ ...current, attemptCount: '2', updatedAt: new Date().toISOString() }),
			)
			expect((await readHistoricalGateProducer(actual.store, actual.gate!.gate.id)).key).toBe(captured.key)
		}))
	test('tampered immutable preimage refuses exact digest reconstruction', () =>
		owned('historical-tampered-preimage', async () => {
			const actual = f(),
				bytes = await readFile(actual.store.identity.filePath, 'utf8')
			await privateVariant(bytes, (rows) => {
				const row = Object.values(rows.trowelReceipt!).find(
					(r) => r.kind === 'verification-gate-resource-reserved',
				)!
				row.payload.producerAdmissionSnapshot.projection.change.title = 'tampered preimage'
			})
			await expect(readHistoricalGateProducer(actual.store, actual.gate!.gate.id)).rejects.toThrow(
				/projection\/key differs/,
			)
		}))
	test('absent preimage is explicitly unavailable without historical migration', () =>
		owned('historical-absent-preimage', async () => {
			const actual = f(),
				bytes = await readFile(actual.store.identity.filePath, 'utf8')
			await privateVariant(bytes, (rows) => {
				const row = Object.values(rows.trowelReceipt!).find(
					(r) => r.kind === 'verification-gate-resource-reserved',
				)!
				delete row.payload.producerAdmissionSnapshot
			})
			const damaged = await readFile(actual.store.identity.filePath)
			await expect(readHistoricalGateProducer(actual.store, actual.gate!.gate.id)).rejects.toThrow(
				/historical-producer-projection-unavailable/,
			)
			expect(await readFile(actual.store.identity.filePath)).toEqual(damaged)
		}))
})
describe('authentic retained refusal own initial transport', () => {
	beforeEach(() =>
		owned('actual-classifier', async () => {
			const actual = f()
			actual.assessment = await runReadOnlyAssessment({
				store: actual.store,
				git: actual.args.git,
				changeId: '1',
				operationId: actual.args.operation.id,
				candidateId: actual.first!.candidate!.id,
				resourceId: actual.first!.resource.id,
				role: 'classifier',
				workspacePath: actual.repo.root,
				context: { kind: 'gate', gateId: actual.gate!.gate.id, phase: 'implement' },
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						cause: 'gate',
						evidence: [`gate:${actual.gate!.gate.id}`, `execution:${actual.gate!.executionId}`],
						proposal: 'repair',
						explanation: 'Actual failed command.',
					}),
				}),
			})
		}),
	)
	beforeEach(() =>
		owned('actual-episode', async () => {
			const actual = f()
			actual.episode = await ensureFailureEpisode({
				store: actual.store,
				changeId: '1',
				operationId: actual.args.operation.id,
				revisionId: actual.args.operation.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 1,
				failure: { kind: 'gate', id: actual.gate!.gate.id },
			})
		}),
	)
	beforeEach(() =>
		owned('actual-plan', async () => {
			const actual = f()
			actual.plan = await prepareRecoveryAttempt({
				store: actual.store,
				changeId: '1',
				operationId: actual.args.operation.id,
				revisionId: actual.args.operation.revisionId,
				kind: 'recovery',
				episodeId: actual.episode!.id,
				expectedUsed: '0',
				planId: randomUUID(),
				attemptId: randomUUID(),
				failure: { kind: 'gate', id: actual.gate!.gate.id },
			})
		}),
	)
	beforeEach(() =>
		owned('retained-entry', async () => {
			const actual = f(),
				history = await actual.store.readHistory(receiptSchema),
				first = actual.first!,
				effectiveConfig = (await loadConfig(actual.repo.root)).config
			actual.args = {
				...actual.args,
				operation: (await actual.store.read(operationSchema, actual.args.operation.id))!,
				attempt: actual.plan!.attempt,
				retainedCandidate: {
					kind: 'retained-candidate',
					candidateId: first.candidate!.id,
					producerExecutionId: first.execution.id,
					producerResourceId: first.resource.id,
					producerTerminalReceiptId: history.find(
						(r) => r.kind === 'execution-terminal' && r.payload.executionId === first.execution.id,
					)!.id,
					candidateReceiptId: history.find(
						(r) => r.kind === 'candidate-admitted' && r.payload.executionId === first.execution.id,
					)!.id,
					planId: actual.plan!.planId,
					assessmentId: actual.assessment!.assessment.id,
					assessmentReceiptId: actual.assessment!.receipt.id,
				},
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					instructions: actual.args.instructions,
					contextSnapshot: { owningProjectRoot: actual.repo.root, effectiveConfig },
					configIdentity: 'actual-retained',
					configuredInputSelection: [],
					launch,
				}),
			}
		}),
	)
	test('refusal after initial transport creation derives immutable transport and rejects altered bytes', () =>
		owned('actual-own-transport-refusal', async () => {
			const actual = f(),
				observe = actual.args.git.observeSourceState!
			actual.args.git = {
				...actual.args.git,
				observeSourceState: async (cwd, exemptions) => {
					if (exemptions?.some((item) => item.executionId !== actual.first!.execution.id)) {
						await mark('actual-before-active-source-fault', { exemptions })
						throw new Error('Actual source preparation refusal before active transition')
					}
					return observe(cwd, exemptions)
				},
			}
			let failure: unknown
			try {
				await runOwnedExecution(actual.args)
			} catch (error) {
				failure = error
			}
			await mark('own-refusal-settlement', {
				error: failure instanceof Error ? failure.message : String(failure),
				errors: failure instanceof AggregateError ? failure.errors.map((e: Error) => e.message) : [],
			})
			expect(failure).toBeInstanceOf(Error)
			expect((failure as Error).message).toMatch(/Actual source preparation refusal/)
			actual.args.git = { ...actual.args.git, observeSourceState: observe }
			expect(actual.launches).toBe(1)
			const refused = (await actual.store.readHistory(executionSchema)).find(
				(e) => e.outcome === 'never-launched',
			)!
			const held = (await actual.store.list(resourceSchema)).find((r) => r.executionId === refused.id)!
			expect(held.state).toBe('held')
			expect(held.metadata.transport).toBeUndefined()
			expect(await actual.store.readOutputChunks(refused.id)).toEqual([])
			const own = await readNeverLaunchedTransport({
				execution: refused,
				operation: actual.args.operation,
				workspacePath: actual.repo.root,
				resourceTransport: held.metadata.transport,
			})
			expect(own?.executionId).toBe(refused.id)
			expect(await readNeverLaunchedCessation(actual.store, held)).toEqual({})
			const original = await readFile(own!.path)
			expect(createHash('sha256').update(original).digest('hex')).toBe(own!.finalSha256)
			await writeFile(own!.path, 'damaged pending output')
			await expect(readNeverLaunchedCessation(actual.store, held)).rejects.toThrow(
				/initial transport physical identity\/bytes changed/,
			)
			await writeFile(own!.path, original)
			expect((await actual.store.list(attemptSchema)).map((a) => a.ordinal)).toEqual(['1', '2'])
			expect(await actual.store.list(candidateSchema)).toHaveLength(1)
		}))
	test('selection refusal before transport creation has authentic absence', () =>
		owned('actual-no-transport-refusal', async () => {
			const actual = f()
			actual.args.resolveSelection = async () => {
				throw new Error('Actual early selection refusal')
			}
			await expect(runOwnedExecution(actual.args)).rejects.toThrow(/Actual early selection refusal/)
			const refused = (await actual.store.readHistory(executionSchema)).find(
				(e) => e.outcome === 'never-launched',
			)!
			const held = (await actual.store.list(resourceSchema)).find((r) => r.executionId === refused.id)!
			expect(refused.metadata.transport).toBeUndefined()
			expect(actual.launches).toBe(1)
			expect(
				await readNeverLaunchedTransport({
					execution: refused,
					operation: actual.args.operation,
					workspacePath: actual.repo.root,
				}),
			).toBeNull()
			expect(await readNeverLaunchedCessation(actual.store, held)).toEqual({})
		}))

	describe('prepared authentic own-pending cessation continuation', () => {
		let held: import('../storages/models.ts').ResourceRecord
		let refused: import('../storages/models.ts').ExecutionRecord
		beforeEach(() =>
			owned('prepare-own-pending-cessation', async () => {
				const actual = f(),
					observe = actual.args.git.observeSourceState!
				actual.args.git = {
					...actual.args.git,
					observeSourceState: async (cwd, exemptions) => {
						if (exemptions?.some((item) => item.executionId !== actual.first!.execution.id))
							throw new Error('Actual fresh preactive continuation fixture refusal')
						return observe(cwd, exemptions)
					},
				}
				await expect(runOwnedExecution(actual.args)).rejects.toThrow(/Actual fresh preactive/)
				actual.args.git = { ...actual.args.git, observeSourceState: observe }
				refused = (await actual.store.readHistory(executionSchema)).find((e) => e.outcome === 'never-launched')!
				held = (await actual.store.list(resourceSchema)).find((r) => r.executionId === refused.id)!
				expect(refused.metadata.transport).toBeDefined()
				expect(held.metadata.transport).toBeUndefined()
				expect(actual.launches).toBe(1)
			}),
		)
		afterEach(() => {
			vi.restoreAllMocks()
		})
		test('pending initial final-stage same-inode edit refuses real physical reader', () =>
			owned('pending-final-mutation', async () => {
				const actual = f(),
					transport = refused.metadata.transport as { path: string },
					before = await ownershipFileIdentity(transport.path)
				let stages = 0
				await expect(
					readNeverLaunchedTransport({
						execution: refused,
						operation: actual.args.operation,
						workspacePath: actual.repo.root,
						resourceTransport: held.metadata.transport,
						beforeFinalReadback: async () => {
							stages++
							await writeFile(transport.path, 'real same-inode pending final edit')
						},
					}),
				).rejects.toThrow(/final bytes changed during final readback/)
				expect(stages).toBe(1)
				expect(await ownershipFileIdentity(transport.path)).toEqual(before)
			}))
		describe('separately admitted continuation phases', () => {
			async function* exercise() {
				const actual = f(),
					consumed = (await actual.store.read(attemptSchema, actual.args.attempt.id))!,
					claim = readWriterClaim(held)!
				const { retainedCandidate: _entry, ...args } = actual.args
				const counts: Record<string, number> = {}
				for (const name of [
					'withSession',
					'read',
					'list',
					'readHistory',
					'readReceiptPublicationHistory',
				] as const) {
					const original = actual.store[name].bind(actual.store)
					Object.defineProperty(actual.store, name, {
						configurable: true,
						value: async (...callArgs: unknown[]) => {
							counts[name] = (counts[name] ?? 0) + 1
							await mark('continuation-store-partial', {
								entering: name,
								counts: { ...counts },
								childCount: owner!.children.length,
								launches: actual.launches,
							})
							return (original as (...args: unknown[]) => Promise<unknown>)(...callArgs)
						},
					})
				}
				await mark('continuation-before-await', {
					resourceId: held.id,
					executionId: refused.id,
					attemptId: consumed.id,
					childCount: owner!.children.length,
					launches: actual.launches,
				})
				const continued = await continueOwnedExecution({
					...args,
					attempt: consumed,
					resourceId: held.id,
					executionId: refused.id,
					checkpointId: claim.checkpointId!,
				})
				yield 'real same Attempt continuation'
				await mark('continuation-settled', {
					candidateId: continued.candidate?.id,
					childCount: owner!.children.length,
					launches: actual.launches,
				})
				expect(continued.candidate).not.toBeNull()
				expect(continued.execution.outcome).toBe('completed:ready')
				expect(continued.resource.id).toBe(held.id)
				expect(actual.launches).toBe(2)
				expect(await actual.store.read(attemptSchema, consumed.id)).toEqual(consumed)
				expect(await actual.store.read(executionSchema, refused.id)).toEqual(refused)
				expect((await actual.store.read(operationSchema, actual.args.operation.id))!.attemptCount).toBe(
					consumed.ordinal,
				)
				const operation = (await actual.store.read(operationSchema, actual.args.operation.id))!,
					workspaceBinding = await resolveActualExecutionWorkspaceBinding({
						store: actual.store,
						workspacePath: actual.repo.root,
						sourceRef: operation.sourceRef,
					})
				await mark('continued-chain-before-await', { candidateId: continued.candidate!.id })
				const proof = await readProducerTransportChain({
					store: actual.store,
					operation,
					candidate: continued.candidate!,
					workspaceBinding,
					currentInputs: 'exact',
				})
				expect(proof.nodes.map((n) => n.execution.id)).toEqual([
					actual.first!.execution.id,
					continued.execution.id,
				])
				expect(proof.transports.map((t) => t.executionId)).toEqual([
					actual.first!.execution.id,
					refused.id,
					continued.execution.id,
				])
				yield 'current original and continued producer proof'
				await mark('continued-gate-before-await', { candidateId: continued.candidate!.id })
				const gate = await runCandidateGates({
					store: actual.store,
					candidateId: continued.candidate!.id,
					attemptId: consumed.id,
					step: 'implement',
					projectRoot: actual.repo.root,
					workspace: actual.repo.root,
				})
				expect(gate.gate.status).toBe('failed')
				expect(gate.gate.candidateId).toBe(continued.candidate!.id)
				await mark('integrated-own-pending-contract-complete', {
					candidateId: continued.candidate!.id,
					gateId: gate.gate.id,
				})
			}
			let phases: ReturnType<typeof exercise>
			beforeEach(() => {
				phases = exercise()
			})
			for (const phase of ['real same Attempt continuation', 'current original and continued producer proof'])
				beforeEach(() =>
					owned(phase, async () => {
						const started = performance.now()
						expect(await phases.next()).toMatchObject({ done: false, value: phase })
						expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(
							5000,
						)
					}),
				)
			test('separately admitted same Attempt continues real child Candidate then Gate/current source', () =>
				owned('integrated-own-pending-continuation', async () => {
					expect((await phases.next()).done).toBe(true)
				}))
		})
	})
})
