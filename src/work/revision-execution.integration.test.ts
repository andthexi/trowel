import { randomUUID } from 'node:crypto'
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	candidateSchema,
	changeSchema,
	executionSchema,
	failureEpisodeSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type ChangeRecord,
	type OperationRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { runCandidateGates } from './gates.ts'
import {
	approveOperationCheckpoint,
	createOperationCheckpoint,
	grantOperationAllowance,
	selectStoredActionableOperation,
} from './operations.ts'
import { confirmWriterStopped, readWriterClaim } from './ownership.ts'
import {
	activateRevisionProposal,
	admitRevisionProposal,
	approveRevisionProposal,
	createRevisionSnapshot,
	requestRevisionStop,
	type ActivateRevisionProposalArgs,
} from './revisions.ts'

const stores: WorkflowStore[] = []
const roots: string[] = []
const pending = new Set<Promise<unknown>>()
afterEach(async () => {
	await Promise.allSettled([...pending])
	await Promise.all(stores.splice(0).map((store) => store.close()))
	await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
})

async function fixture() {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-revision-stop-'))
	roots.push(root)
	const store = await WorkflowStore.open({
		filePath: path.join(root, 'workflow.json'),
		projectRoot: root,
		projectId: 'revision-stop',
		initialize: true,
	})
	stores.push(store)
	const createdAt = new Date().toISOString(),
		revisionId = randomUUID()
	const change: ChangeRecord = {
		id: '1',
		title: 'Stop scope',
		body: 'Before',
		targetBranch: 'main',
		changeBranch: null,
		activeRevisionId: revisionId,
		createdAt,
		closedAt: null,
		materialization: {},
	}
	const slices: SliceRecord[] = ['2', '3', '4'].map((id) => ({
		id,
		changeId: change.id,
		title: id,
		body: 'Before',
		blockedBy: id === '3' ? ['2'] : [],
		readyForAgent: true,
		sliceBranch: null,
		createdAt,
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		materialization: {},
	}))
	const before = createRevisionSnapshot(change, slices)
	await store.admitChange(change, {
		id: randomUUID(),
		changeId: change.id,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: change.id,
		revision: '1',
		parentRevisionId: null,
		contract: before.contract,
		blockerGraph: before.blockerGraph,
		approvedBy: 'human',
		approvedAt: createdAt,
	})
	for (const slice of slices) await store.insertInitialSlice(slice)
	const operations: OperationRecord[] = []
	for (const slice of slices) {
		const operation: OperationRecord = {
			id: randomUUID(),
			changeId: change.id,
			revisionId,
			kind: 'sliceImplement',
			sliceIds: [slice.id],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: createdAt,
		}
		operations.push(
			await store.admitOperation(operation, {
				id: randomUUID(),
				changeId: change.id,
				operationId: operation.id,
				kind: 'operation-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt,
			}),
		)
	}
	const after = createRevisionSnapshot(
		change,
		slices.map((slice) => (slice.id === '2' ? { ...slice, body: 'After' } : slice)),
	)
	const admission = await admitRevisionProposal({
		store,
		changeId: change.id,
		expectedRevisionId: revisionId,
		requestId: randomUUID(),
		after,
		directlyAffected: ['2'],
		crossAffected: [],
		existingWorkDisposition: 'reuse',
	})
	const approval = await approveRevisionProposal({
		store,
		changeId: change.id,
		expectedRevisionId: revisionId,
		proposalId: admission.proposal.id,
		digest: admission.proposal.digest,
		existingWorkDisposition: 'reuse',
		decisionId: randomUUID(),
		decidedBy: 'human',
	})
	const args = {
		store,
		changeId: change.id,
		expectedRevisionId: revisionId,
		proposalId: admission.proposal.id,
		digest: admission.proposal.digest,
		decisionId: approval.decision.id,
		requestId: randomUUID(),
	}
	return { store, root, change, operations, args }
}

test('revision stop intent fences the dependent scope without changing unrelated work or activating', async () => {
	const f = await fixture()
	const result = await requestRevisionStop(f.args)
	expect(result.replayed).toBe(false)
	expect(result.operations.map((operation) => operation.id)).toEqual(
		f.operations.slice(0, 2).map((operation) => operation.id),
	)
	for (const prior of f.operations.slice(0, 2))
		expect(await f.store.read(operationSchema, prior.id)).toMatchObject({
			desiredControl: 'stopping',
			attemptCount: prior.attemptCount,
		})
	expect(await f.store.read(operationSchema, f.operations[2]!.id)).toEqual(f.operations[2])
	expect(await f.store.read(changeSchema, f.change.id)).toEqual(f.change)
	expect(await f.store.read(receiptSchema, result.receipt.id)).toEqual(result.receipt)
	const bytes = await readFile(f.store.identity.filePath)
	await f.store.close()
	const reopened = await WorkflowStore.open({ ...f.store.identity })
	stores.push(reopened)
	const replay = await requestRevisionStop({ ...f.args, store: reopened })
	expect(replay.replayed).toBe(true)
	expect(replay.receipt).toEqual(result.receipt)
	expect(await readFile(reopened.identity.filePath)).toEqual(bytes)
	await expect(requestRevisionStop({ ...f.args, store: reopened, digest: 'stale' })).rejects.toThrow()
	expect(await readFile(reopened.identity.filePath)).toEqual(bytes)
})

test('a stop-intent append failure rolls back all scoped controls and receipts', async () => {
	const f = await fixture(),
		bytes = await readFile(f.store.identity.filePath)
	const insert = f.store.insertImmutable.bind(f.store)
	f.store.insertImmutable = (async (schema, record) => {
		if (schema === receiptSchema && (record as { id: string }).id === f.args.requestId)
			throw new Error('stop-intent append failed')
		return insert(schema, record)
	}) as typeof f.store.insertImmutable
	await expect(requestRevisionStop(f.args)).rejects.toThrow('stop-intent append failed')
	expect(await readFile(f.store.identity.filePath)).toEqual(bytes)
	expect(await f.store.list(operationSchema)).toEqual(f.operations)
})

async function prepareLiveRevisionWriter() {
	const repo = await setupTestRepo({ prefix: 'trowel-revision-live-stop-' })
	const filePath = path.join(repo.root, '.trowel', 'workflow.json')
	await mkdir(path.join(repo.root, '.trowel'))
	await writeFile(
		path.join(repo.root, '.trowel', 'config.json'),
		JSON.stringify({ storage: { type: 'json', path: filePath }, harness: { type: 'claude' }, work: { gate: [] } }),
	)
	await exec('git', ['-C', repo.root, 'add', '.'])
	await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'revision stop fixture'])
	await exec('git', ['-C', repo.root, 'branch', 'revision-writer'])
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: repo.root,
		projectId: 'revision-live-stop',
		initialize: true,
	})
	stores.push(store)
	const git = createRepoGit(repo.root),
		source = await git.resolveRef('HEAD'),
		createdAt = new Date().toISOString()
	const revisionId = randomUUID(),
		operationId = randomUUID(),
		attemptId = randomUUID()
	const change: ChangeRecord = {
		id: '1',
		title: 'Live stop',
		body: 'Before',
		targetBranch: 'main',
		changeBranch: 'revision-writer',
		activeRevisionId: revisionId,
		createdAt,
		closedAt: null,
		materialization: {},
	}
	const slice: SliceRecord = {
		id: '2',
		changeId: '1',
		title: 'Writer',
		body: 'Before',
		blockedBy: [],
		readyForAgent: true,
		sliceBranch: 'revision-writer',
		createdAt,
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		materialization: {},
	}
	const unrelated: SliceRecord = { ...slice, id: '3', title: 'Other scope' }
	const before = createRevisionSnapshot(change, [slice, unrelated])
	await store.admitChange(change, {
		id: randomUUID(),
		changeId: '1',
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt,
	})
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: before.contract,
		blockerGraph: before.blockerGraph,
		approvedAt: createdAt,
		approvedBy: 'human',
	})
	await store.insertInitialSlice(slice)
	await store.insertInitialSlice(unrelated)
	const operation = await store.admitOperation(
		{
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'sliceImplement',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: 'refs/heads/revision-writer',
			destinationRef: 'refs/heads/main',
			expectedSource: source,
			expectedBase: source,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: createdAt,
		},
		{
			id: randomUUID(),
			changeId: '1',
			operationId,
			kind: 'operation-admitted',
			sourceId: source,
			baseId: source,
			payload: {},
			createdAt,
		},
	)
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: [] })
	return {
		repo,
		filePath,
		store,
		git,
		source,
		createdAt,
		revisionId,
		operationId,
		attemptId,
		change,
		slice,
		unrelated,
		operation,
		prepared,
	}
}

describe.each(['affected', 'unchanged', 'redo', 'missing-terminal'] as const)(
	'existing owner %s writer contract across revision activation',
	(scope) => {
		let fixture: Awaited<ReturnType<typeof prepareLiveRevisionWriter>>
		beforeEach(async () => {
			const start = performance.now(),
				work = prepareLiveRevisionWriter()
			pending.add(work)
			try {
				fixture = await work
				expect(
					performance.now() - start,
					'Native revision prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			} finally {
				pending.delete(work)
			}
		})
		async function* exerciseWriter() {
			const {
				repo,
				filePath,
				store,
				git,
				source,
				createdAt,
				revisionId,
				operationId,
				attemptId,
				change,
				slice,
				unrelated,
				prepared,
			} = fixture
			const operation = fixture.operation
			const ready = path.join(repo.root, '.trowel', 'writer-ready')
			let stopReceiptId: string | null = null
			let activation: ActivateRevisionProposalArgs | null = null
			let redoEpisodeId: string | null = null
			const insert = store.insertImmutable.bind(store)
			if (scope === 'missing-terminal')
				store.insertImmutable = (async (schema, record) => {
					if (schema === executionSchema && (record as { operationId?: string }).operationId === operationId)
						throw new Error('Actual terminal Execution insertion failed')
					return insert(schema, record)
				}) as typeof store.insertImmutable
			const result = await runOwnedExecution({
				store,
				git,
				operation,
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
					consumedAt: createdAt,
				},
				destinationKey: operationId,
				instructions: 'Wait for scoped revision stop',
				contextSnapshot: {},
				maxConcurrent: 1,
				commitCount: async () =>
					Number(
						(
							await exec('git', ['-C', prepared.worktreePath, 'rev-list', '--count', `${source}..HEAD`])
						).stdout.trim(),
					),
				checkControl: async () => {
					if (stopReceiptId) return 'running'
					try {
						await access(ready)
					} catch {
						return 'running'
					}
					if (scope === 'redo') {
						const episode = {
							id: randomUUID(),
							changeId: '1',
							operationId,
							kind: 'recovery' as const,
							used: '1',
							limit: '1',
							open: true,
							createdAt,
							closedAt: null,
						}
						const checkpoint = {
							id: randomUUID(),
							changeId: '1',
							operationId,
							kind: 'failure-episode-opened',
							sourceId: source,
							baseId: source,
							payload: { episodeId: episode.id, kind: episode.kind, limit: episode.limit, revisionId },
							createdAt,
						}
						await store.admitFailureEpisode(episode, checkpoint)
						redoEpisodeId = episode.id
						const current = (await store.read(operationSchema, operationId))!
						const request = {
							store,
							changeId: '1',
							operationId,
							episodeId: episode.id,
							checkpointId: checkpoint.id,
							expectedLimit: episode.limit,
							expectedOperation: current,
							requestId: randomUUID(),
							decidedBy: 'human',
							mode: 'redo' as const,
						}
						const intent = await grantOperationAllowance(request)
						expect(intent.status).toBe('stopping')
						expect(intent.receipt.id).toBe(request.requestId)
						const bytes = await readFile(filePath)
						expect((await grantOperationAllowance(request)).replayed).toBe(true)
						expect(await readFile(filePath)).toEqual(bytes)
						stopReceiptId = checkpoint.id
						return 'running'
					}
					const affectedId = scope === 'unchanged' ? unrelated.id : slice.id
					const admission = await admitRevisionProposal({
						store,
						changeId: '1',
						expectedRevisionId: revisionId,
						requestId: randomUUID(),
						after: createRevisionSnapshot(
							change,
							[slice, unrelated].map((row) => (row.id === affectedId ? { ...row, body: 'After' } : row)),
						),
						directlyAffected: [affectedId],
						crossAffected: [],
						existingWorkDisposition: 'reuse',
					})
					const approval = await approveRevisionProposal({
						store,
						changeId: '1',
						proposalId: admission.proposal.id,
						expectedRevisionId: revisionId,
						digest: admission.proposal.digest,
						existingWorkDisposition: 'reuse',
						decisionId: randomUUID(),
						decidedBy: 'human',
					})
					const stopped = await requestRevisionStop({
						store,
						changeId: '1',
						proposalId: admission.proposal.id,
						expectedRevisionId: revisionId,
						digest: admission.proposal.digest,
						decisionId: approval.decision.id,
						requestId: randomUUID(),
					})
					stopReceiptId = stopped.receipt.id
					activation = {
						store,
						changeId: '1',
						proposalId: admission.proposal.id,
						expectedRevisionId: revisionId,
						digest: admission.proposal.digest,
						decisionId: approval.decision.id,
						activationRequestId: randomUUID(),
						newRevisionId: randomUUID(),
					}
					if (scope !== 'unchanged')
						await expect(activateRevisionProposal(activation)).rejects.toThrow(/cessation|mapping/)
					else {
						await activateRevisionProposal(activation)
						await writeFile(`${ready}-release`, 'release')
					}
					// The runner must observe persisted desiredControl itself.
					return 'running'
				},
				resolveSelection: async () => ({
					harness: { name: 'local-node', model: null },
					configIdentity: 'local-node',
					instructions: 'Wait for scoped revision stop',
					contextSnapshot: {},
					launch: async ({ outputPath, writeOutput }) => {
						const script =
							"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],r=process.argv[2],mapped=process.argv[3]==='unchanged';const finish=()=>{const o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Actual local writer work';fs.writeFileSync(p,JSON.stringify(o));process.stdout.write('stopped stdout');process.stderr.write('stopped stderr');clearInterval(timer)};const timer=setInterval(()=>{if(fs.existsSync(r+'-release'))finish()},10);process.on('SIGINT',finish);fs.writeFileSync('README.md','preserved unfinished writer work\\n');if(mapped){cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','actual unchanged-contract writer'])}fs.writeFileSync(r,'ready')"
						const child = spawnHarness(process.execPath, ['-e', script, outputPath, ready, scope], {
							cwd: prepared.worktreePath,
							stdio: ['pipe', 'pipe', 'pipe'],
						})
						const writes: Promise<void>[] = []
						child.stdout!.on('data', (chunk: Buffer) => {
							writes.push(writeOutput('stdout', chunk))
						})
						child.stderr!.on('data', (chunk: Buffer) => {
							writes.push(writeOutput('stderr', chunk))
						})
						child.stdin!.end()
						const closed = waitForChildClose(child)
						return {
							child,
							waitForExit: waitForChildExit(child).then(async (code) => {
								await closed
								await Promise.all(writes)
								return code
							}),
						}
					},
				}),
			}).catch((error: unknown) => {
				if (scope !== 'missing-terminal') throw error
				expect(error).toBeInstanceOf(Error)
				expect((error as Error).message).toContain('Actual terminal Execution insertion failed')
				return null
			})
			yield 'real writer and scoped revision controls'
			store.insertImmutable = insert
			if (scope === 'missing-terminal') {
				expect(result).toBeNull()
				expect(await store.list(executionSchema)).toEqual([])
				expect(await store.list(candidateSchema)).toEqual([])
				const resource = (await store.list(resourceSchema)).find((row) => row.operationId === operationId)!
				const claim = readWriterClaim(resource)!
				expect(claim).toMatchObject({
					phase: 'unknown',
					originalExitObserved: true,
					stdoutClosed: true,
					stderrClosed: true,
				})
				await expect(activateRevisionProposal(activation!)).rejects.toThrow(/unknown|writer/)
				await confirmWriterStopped({
					store,
					resourceId: resource.id,
					executionId: claim.executionId!,
					checkpointId: claim.checkpointId!,
					confirmedBy: 'human',
					evidence: 'Exact owned child exited and captured streams closed; terminal insertion failed.',
				})
				const activated = await activateRevisionProposal(activation!)
				expect(activated.revision.parentRevisionId).toBe(revisionId)
				expect((await store.read(operationSchema, operationId))?.attemptCount).toBe('1')
				expect(await store.list(executionSchema)).toEqual([])
				expect(await store.list(candidateSchema)).toEqual([])
				const bytes = await readFile(filePath)
				expect((await activateRevisionProposal(activation!)).replayed).toBe(true)
				expect(await readFile(filePath)).toEqual(bytes)
				return
			}
			if (!result) throw new Error('Owned writer result missing')
			expect(stopReceiptId).not.toBeNull()
			expect(result.stopRequested).toBe(scope !== 'unchanged')
			expect(result.execution.outcome).toBe(scope !== 'unchanged' ? 'interrupted' : 'completed:ready')
			if (scope !== 'unchanged') {
				expect(result.candidate).toBeNull()
				expect(await store.list(candidateSchema)).toEqual([])
			} else {
				expect(result.candidate).not.toBeNull()
				expect(result.candidate?.revisionId).toBe(revisionId)
				expect((await store.read(changeSchema, '1'))?.activeRevisionId).toBe(activation!.newRevisionId)
				expect((await store.read(operationSchema, operationId))?.desiredControl).toBe('running')
				const gate = await runCandidateGates({
					store,
					projectRoot: repo.root,
					workspace: prepared.worktreePath,
					candidateId: result.candidate!.id,
					attemptId,
					step: 'implement',
				})
				expect(gate.gate.status).toBe('empty')
				yield 'mapped writer current Gate'
				const gateContext = {
					changeId: '1',
					projectRoot: repo.root,
					workspace: prepared.worktreePath,
					attemptId,
					step: 'implement' as const,
					candidateId: result.candidate!.id,
					gateId: gate.gate.id,
				}
				const displayed = await createOperationCheckpoint({
					store,
					changeId: '1',
					operationId,
					candidateId: result.candidate!.id,
					gateContext,
				})
				yield 'mapped writer checkpoint display'
				const approved = await approveOperationCheckpoint({
					store,
					changeId: '1',
					operationId,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				yield 'mapped writer exact approval'
				const selected = await selectStoredActionableOperation({
					store,
					changeId: '1',
					operationId,
					activeRevisionId: activation!.newRevisionId,
					expectedRevisionId: revisionId,
					expectedOperation: approved,
					gateContext,
					sliceScope: {
						changeId: '1',
						revisionId: activation!.newRevisionId,
						graph: [
							{ id: '2', blockedBy: [] },
							{ id: '3', blockedBy: [] },
						],
					},
				})
				expect(selected.holds).toEqual([])
				expect(selected.operation).toEqual(approved)
				return
			}
			const claim = readWriterClaim(result.resource)!
			expect(claim).toMatchObject({
				phase: 'stopped',
				originalExitObserved: true,
				stdoutClosed: true,
				stderrClosed: true,
			})
			const terminal = await store.read(receiptSchema, claim.stopReceiptId!)
			expect(terminal).toMatchObject({
				kind: 'execution-terminal',
				payload: {
					executionId: result.execution.id,
					attemptId,
					stdoutClosed: true,
					stderrClosed: true,
					candidateId: null,
				},
			})
			expect(await store.readHistory(receiptSchema)).toContainEqual(
				expect.objectContaining({
					kind: 'execution-resource-stopped',
					payload: expect.objectContaining({
						stopReceiptId: terminal!.id,
						executionId: result.execution.id,
						resourceId: result.resource.id,
					}),
				}),
			)
			expect(await store.read(changeSchema, '1')).toEqual(change)
			expect((await store.read(operationSchema, operationId))?.attemptCount).toBe('1')
			expect(await readFile(path.join(prepared.worktreePath, 'README.md'), 'utf8')).toBe(
				'preserved unfinished writer work\n',
			)
			if (scope === 'redo') {
				const current = (await store.read(operationSchema, operationId))!
				const episode = (await store.read(failureEpisodeSchema, redoEpisodeId!))!
				const grant = await grantOperationAllowance({
					store,
					changeId: '1',
					operationId,
					episodeId: episode.id,
					checkpointId: terminal!.id,
					expectedLimit: episode.limit,
					expectedOperation: current,
					requestId: randomUUID(),
					decidedBy: 'human',
					mode: 'redo',
				})
				expect(grant.status).toBe('granted')
				expect((await store.read(operationSchema, operationId))?.desiredControl).toBe('running')
				expect((await store.read(failureEpisodeSchema, episode.id))?.used).toBe('1')
				return
			}
			const activationBytes = await readFile(filePath)
			const stoppedReceipts = (await store.readReceiptPublicationHistory()).filter(
				(row) => row.kind === 'execution-resource-stopped',
			)
			await store.close()
			const missingStop = JSON.parse(activationBytes.toString())
			for (const row of stoppedReceipts) delete missingStop.trowelReceipt[row.id]
			await writeFile(filePath, JSON.stringify(missingStop))
			let currentStore = await WorkflowStore.open({ ...store.identity })
			stores.push(currentStore)
			expect(await currentStore.readReceiptPublicationHistory()).not.toEqual(
				expect.arrayContaining(stoppedReceipts),
			)
			const missingStopBytes = await readFile(filePath)
			await expect(activateRevisionProposal({ ...activation!, store: currentStore })).rejects.toThrow(
				/stop missing|cessation|predecessor/i,
			)
			expect(await readFile(filePath)).toEqual(missingStopBytes)
			await currentStore.close()
			const unacknowledged = JSON.parse(activationBytes.toString())
			unacknowledged.trowelResource[result.resource.id].metadata.claim.stdoutClosed = false
			await writeFile(filePath, JSON.stringify(unacknowledged))
			currentStore = await WorkflowStore.open({ ...store.identity })
			stores.push(currentStore)
			expect(readWriterClaim((await currentStore.read(resourceSchema, result.resource.id))!)?.stdoutClosed).toBe(
				false,
			)
			const unacknowledgedBytes = await readFile(filePath)
			await expect(activateRevisionProposal({ ...activation!, store: currentStore })).rejects.toThrow(
				/not acknowledged|stop/i,
			)
			expect(await readFile(filePath)).toEqual(unacknowledgedBytes)
			await currentStore.close()
			await writeFile(filePath, activationBytes)
			currentStore = await WorkflowStore.open({ ...store.identity })
			stores.push(currentStore)
			const activated = await activateRevisionProposal({ ...activation!, store: currentStore })
			expect(activated.revision.parentRevisionId).toBe(revisionId)
			expect((await currentStore.read(changeSchema, '1'))?.activeRevisionId).toBe(activated.revision.id)
			expect(result.execution.revisionId).toBe(revisionId)
			expect((await currentStore.read(operationSchema, operationId))?.attemptCount).toBe('1')
			expect(await currentStore.list(candidateSchema)).toEqual([])
			await currentStore.close()
			const reopened = await WorkflowStore.open({ ...currentStore.identity })
			stores.push(reopened)
			const replayBytes = await readFile(filePath)
			expect((await activateRevisionProposal({ ...activation!, store: reopened })).replayed).toBe(true)
			expect(await readFile(filePath)).toEqual(replayBytes)
			// Retain this stopped/held workspace, source and transport for inspection.
		}
		let exercise: ReturnType<typeof exerciseWriter>
		let complete: boolean
		beforeEach(() => {
			exercise = exerciseWriter()
			complete = false
		})
		for (let phase = 0; phase < 4; phase++)
			beforeEach(async () => {
				if (complete) return
				const started = performance.now(),
					work = exercise.next()
				pending.add(work)
				try {
					const next = await work
					complete = Boolean(next.done)
					expect(
						performance.now() - started,
						`${next.value ?? 'writer readback'} exceeded original 5000ms`,
					).toBeLessThanOrEqual(5_000)
				} finally {
					pending.delete(work)
				}
			})
		test('admits only the exact current writer contract and retained history', async () => {
			if (complete) return
			const work = exercise.next()
			pending.add(work)
			try {
				expect((await work).done).toBe(true)
			} finally {
				pending.delete(work)
			}
		})
	},
)
