import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

import { expect, test } from 'vitest'

import { parseConfigJson } from '../../config/index.ts'
import {
	attemptSchema,
	candidateSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type OperationRecord,
} from '../../storages/models.ts'
import { getStorage, storagePathFromConfig } from '../../storages/registry.ts'
import { prepareCli } from '../../test-utils/prepared-cli.ts'
import { admitWorkflowChange } from '../../test-utils/workflow-store-fixture.ts'
import {
	admitRevisionProposal,
	approveRevisionProposal,
	createRevisionSnapshot,
	readRevisionCessation,
	readRevisionProposal,
	rejectRevisionProposal,
	requestRevisionStop,
} from '../../work/revisions.ts'

const entry = path.resolve(import.meta.dirname, '../../main.ts')
const cliModule = path.resolve(import.meta.dirname, '../../cli.ts')
const repoConfig = parseConfigJson(
	JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	'Revision controls E2E config',
)

type RevisionFixture = Awaited<ReturnType<typeof admitWorkflowChange>>

async function runCli(cwd: string, args: string[]): Promise<{ code: number | null; stdout: string; stderr: string }> {
	const controller = new AbortController()
	const child = prepareCli({
		commandModule: pathToFileURL(cliModule),
		entry: pathToFileURL(entry),
		argv: args,
		cwd,
		env: process.env,
		signal: controller.signal,
	})
	let timedOut = false
	const deadline = setTimeout(() => {
		timedOut = true
		controller.abort()
	}, 4_500)
	try {
		await child.ready
		child.release()
		const result = await child.result
		if (timedOut) throw new Error(`Actual CLI exceeded its 4500ms owned-child guard: ${args.join(' ')}`)
		return { code: result.code, stdout: result.stdout, stderr: result.stderr }
	} catch (error) {
		child.stop()
		const drained = await child.result.then(
			(result) => ({ result }),
			(drainError: unknown) => ({ drainError }),
		)
		if ('drainError' in drained)
			throw new AggregateError(
				[error, drained.drainError],
				'CLI failed and its owned child did not drain cleanly.',
				{
					cause: error,
				},
			)
		throw error
	} finally {
		clearTimeout(deadline)
	}
}

async function withRepo(
	fn: (root: string, storePath: string, fixture: RevisionFixture) => Promise<void>,
): Promise<void> {
	const root = await realpath(await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-revision-cli-')))
	try {
		const configPath = path.join(root, '.trowel', 'config.json')
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(path.join(root, 'package.json'), '{"type":"module"}')
		await writeFile(configPath, JSON.stringify(repoConfig))
		const storePath = storagePathFromConfig(repoConfig.storage, root)
		const store = await getStorage(repoConfig.storage, root, root, true)
		let fixture: RevisionFixture
		try {
			fixture = await admitWorkflowChange(store)
		} finally {
			await store.close()
		}
		await fn(root, storePath, fixture)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
}

async function withStore<T>(
	root: string,
	fn: (store: Awaited<ReturnType<typeof getStorage>>) => Promise<T>,
): Promise<T> {
	const store = await getStorage(repoConfig.storage, root, root)
	try {
		return await fn(store)
	} finally {
		await store.close()
	}
}

function proposalSnapshot(fixture: RevisionFixture) {
	return createRevisionSnapshot(fixture.change, [
		{ ...fixture.slice, body: 'Revised Slice contract supplied by the operator.' },
	])
}

async function seedProposal(root: string, fixture: RevisionFixture) {
	return withStore(root, (store) =>
		admitRevisionProposal({
			store,
			changeId: fixture.change.id,
			expectedRevisionId: fixture.change.activeRevisionId!,
			requestId: randomUUID(),
			after: proposalSnapshot(fixture),
			directlyAffected: [fixture.slice.id],
			crossAffected: [],
			existingWorkDisposition: 'reuse',
		}),
	)
}

async function seedApproval(root: string, fixture: RevisionFixture) {
	const admission = await seedProposal(root, fixture)
	const approval = await withStore(root, (store) =>
		approveRevisionProposal({
			store,
			changeId: fixture.change.id,
			proposalId: admission.proposal.id,
			expectedRevisionId: fixture.change.activeRevisionId!,
			digest: admission.proposal.digest,
			existingWorkDisposition: 'reuse',
			decisionId: randomUUID(),
			decidedBy: 'fixture-operator',
		}),
	)
	return { admission, approval }
}

function decisionArgs(fixture: RevisionFixture, proposalId: string, digest: string, decisionId: string) {
	return [
		fixture.change.id,
		proposalId,
		'--revision',
		fixture.change.activeRevisionId!,
		'--digest',
		digest,
		'--existing-work',
		'reuse',
		'--decision',
		decisionId,
		'--by',
		'operator exact',
	]
}

async function assertNoRunnerHistory(root: string) {
	await withStore(root, async (store) => {
		expect(await store.list(operationSchema)).toEqual([])
		expect(await store.list(attemptSchema)).toEqual([])
		expect(await store.list(candidateSchema)).toEqual([])
		expect(await store.list(executionSchema)).toEqual([])
		expect(await store.list(resourceSchema)).toEqual([])
	})
}

test('actual revision propose accepts a complete admitted snapshot and show reads its exact durable proposal', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const requestId = randomUUID()
		const input = JSON.stringify({
			revision: fixture.change.activeRevisionId,
			after: proposalSnapshot(fixture),
			directlyAffected: [fixture.slice.id],
			crossAffected: [],
			existingWorkDisposition: 'reuse',
		})
		const proposalArgs = ['revision', 'propose', fixture.change.id, input, '--request', requestId]
		const proposed = await runCli(root, proposalArgs)
		expect(proposed.code, proposed.stderr).toBe(0)
		expect(proposed.stderr).toBe('')
		expect(proposed.stdout).toContain('admitted pending human decision')
		const match = proposed.stdout.match(
			/^Proposal ([0-9a-f-]{36}): admitted pending human decision; digest ([0-9a-f]{64})$/m,
		)
		expect(match).not.toBeNull()
		const proposalId = match![1]!
		const digest = match![2]!
		const shown = await runCli(root, ['revision', 'show', fixture.change.id, proposalId, '--json'])
		expect(shown.code, shown.stderr).toBe(0)
		expect(shown.stderr).toBe('')
		const projection = JSON.parse(shown.stdout)
		expect(projection).toMatchObject({
			state: 'pending',
			validity: 'current',
			proposal: {
				id: proposalId,
				changeId: fixture.change.id,
				expectedRevisionId: fixture.change.activeRevisionId,
				digest,
				existingWorkDisposition: 'reuse',
			},
			ownedHoldSliceIds: [fixture.slice.id],
		})
		await withStore(root, async (store) => {
			expect(await readRevisionProposal(store, fixture.change.id, proposalId)).toMatchObject(projection)
			expect(await store.readHistory(receiptSchema)).toEqual(
				expect.arrayContaining([
					expect.objectContaining({
						id: requestId,
						kind: 'revision-proposal-admitted',
						changeId: fixture.change.id,
						payload: expect.objectContaining({ proposalId, digest }),
					}),
				]),
			)
			expect(await store.read(changeSchema, fixture.change.id)).toEqual(fixture.change)
			expect(await store.read(revisionSchema, fixture.change.activeRevisionId!)).toMatchObject({
				id: fixture.change.activeRevisionId,
				parentRevisionId: null,
			})
		})
		await assertNoRunnerHistory(root)
		expect(await readFile(storePath)).not.toEqual(Buffer.alloc(0))
	})
})

test('actual revision proposal replay refuses changed complete content and preserves Repo bytes', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const requestId = randomUUID()
		const input = (after: ReturnType<typeof proposalSnapshot>) =>
			JSON.stringify({
				revision: fixture.change.activeRevisionId,
				after,
				directlyAffected: [fixture.slice.id],
				crossAffected: [],
				existingWorkDisposition: 'reuse',
			})
		const args = [
			'revision',
			'propose',
			fixture.change.id,
			input(proposalSnapshot(fixture)),
			'--request',
			requestId,
		]
		const proposed = await runCli(root, args)
		expect(proposed.code, proposed.stderr).toBe(0)
		const before = await readFile(storePath)
		const changedAfter = createRevisionSnapshot(fixture.change, [
			{ ...fixture.slice, body: 'Different complete operator snapshot.' },
		])
		const refused = await runCli(root, [
			'revision',
			'propose',
			fixture.change.id,
			input(changedAfter),
			'--request',
			requestId,
		])
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/conflicts with its original body/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.list(proposalSchema)).toHaveLength(1)
			expect(await store.readHistory(receiptSchema)).toEqual(
				expect.arrayContaining([
					expect.objectContaining({ id: requestId, kind: 'revision-proposal-admitted' }),
				]),
			)
		})
		await assertNoRunnerHistory(root)
	})
})

test('actual revision approve records exact authority, stays pending activation, and exact replay is read-only', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const admitted = await seedProposal(root, fixture)
		const decisionId = randomUUID()
		const args = [
			'revision',
			'approve',
			...decisionArgs(fixture, admitted.proposal.id, admitted.proposal.digest, decisionId),
		]
		const approved = await runCli(root, args)
		expect(approved.code, approved.stderr).toBe(0)
		expect(approved.stdout).toContain('approved; pending explicit activation')
		const afterApproval = await readFile(storePath)
		const replay = await runCli(root, args)
		expect(replay.code, replay.stderr).toBe(0)
		expect(replay.stdout).toContain('approved; pending explicit activation')
		expect(await readFile(storePath)).toEqual(afterApproval)
		await withStore(root, async (store) => {
			expect(await store.readHistory(decisionSchema)).toEqual([
				expect.objectContaining({
					id: decisionId,
					kind: 'revision-approved',
					changeId: fixture.change.id,
					checkpointId: admitted.proposal.id,
					digest: admitted.proposal.digest,
					disposition: 'reuse',
					decidedBy: 'operator exact',
				}),
			])
			expect(await store.readHistory(receiptSchema)).toEqual(
				expect.arrayContaining([
					expect.objectContaining({
						kind: 'revision-proposal-approved',
						changeId: fixture.change.id,
						payload: expect.objectContaining({ proposalId: admitted.proposal.id, decisionId }),
					}),
				]),
			)
			expect(await readRevisionProposal(store, fixture.change.id, admitted.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
				validity: 'current',
			})
			expect(await store.read(changeSchema, fixture.change.id)).toEqual(fixture.change)
			expect(await store.list(revisionSchema)).toHaveLength(1)
		})
		await assertNoRunnerHistory(root)
	})
})

test('actual revision approve refuses an unrelated Decision identity without changing history', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const admitted = await seedProposal(root, fixture)
		const existingDecision = randomUUID()
		await withStore(root, (store) =>
			rejectRevisionProposal({
				store,
				changeId: fixture.change.id,
				proposalId: admitted.proposal.id,
				expectedRevisionId: fixture.change.activeRevisionId!,
				digest: admitted.proposal.digest,
				decisionId: existingDecision,
				decidedBy: 'existing-operator',
			}),
		)
		const before = await readFile(storePath)
		const refused = await runCli(root, [
			'revision',
			'approve',
			...decisionArgs(fixture, admitted.proposal.id, admitted.proposal.digest, randomUUID()),
		])
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/conflicting or ambiguous decision history/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.readHistory(decisionSchema)).toHaveLength(1)
			expect((await store.readHistory(decisionSchema))[0]?.id).toBe(existingDecision)
			expect(await readRevisionProposal(store, fixture.change.id, admitted.proposal.id)).toMatchObject({
				state: 'rejected',
				validity: 'current',
			})
		})
	})
})

test('actual revision approve refuses replay with a different exact decision-maker identity', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const admitted = await seedProposal(root, fixture)
		const decisionId = randomUUID()
		const args = [
			'revision',
			'approve',
			...decisionArgs(fixture, admitted.proposal.id, admitted.proposal.digest, decisionId),
		]
		const approved = await runCli(root, args)
		expect(approved.code, approved.stderr).toBe(0)
		const before = await readFile(storePath)
		const refused = await runCli(root, [...args.slice(0, -1), 'operator changed'])
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/conflicting or ambiguous decision history/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.readHistory(decisionSchema)).toEqual([
				expect.objectContaining({
					id: decisionId,
					checkpointId: admitted.proposal.id,
					decidedBy: 'operator exact',
				}),
			])
			expect(await readRevisionProposal(store, fixture.change.id, admitted.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
			})
		})
	})
})

test('actual revision approve refuses a changed digest without appending a Decision or receipt', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const admitted = await seedProposal(root, fixture)
		const before = await readFile(storePath)
		const changedDigest = `${admitted.proposal.digest.slice(0, -1)}${admitted.proposal.digest.endsWith('0') ? '1' : '0'}`
		const refused = await runCli(root, [
			'revision',
			'approve',
			...decisionArgs(fixture, admitted.proposal.id, changedDigest, randomUUID()),
		])
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/exact digest token is missing or stale/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.readHistory(decisionSchema)).toEqual([])
			expect(await store.readHistory(receiptSchema)).toEqual(expect.arrayContaining([admitted.receipt]))
			expect(await readRevisionProposal(store, fixture.change.id, admitted.proposal.id)).toMatchObject({
				state: 'pending',
				validity: 'current',
			})
		})
		await assertNoRunnerHistory(root)
	})
})

test('actual revision reject preserves proposal and exact replay does not append history', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const admitted = await seedProposal(root, fixture)
		const proposalBytes = JSON.stringify(admitted.proposal)
		const decisionId = randomUUID()
		const args = [
			'revision',
			'reject',
			fixture.change.id,
			admitted.proposal.id,
			'--revision',
			fixture.change.activeRevisionId!,
			'--digest',
			admitted.proposal.digest,
			'--decision',
			decisionId,
			'--by',
			'operator exact',
		]
		const rejected = await runCli(root, args)
		expect(rejected.code, rejected.stderr).toBe(0)
		expect(rejected.stdout).toContain('rejected; no Work was started')
		const afterReject = await readFile(storePath)
		const replay = await runCli(root, args)
		expect(replay.code, replay.stderr).toBe(0)
		expect(await readFile(storePath)).toEqual(afterReject)
		await withStore(root, async (store) => {
			expect(JSON.stringify(await store.read(proposalSchema, admitted.proposal.id))).toBe(proposalBytes)
			expect(await store.readHistory(decisionSchema)).toEqual([
				expect.objectContaining({
					id: decisionId,
					kind: 'revision-rejected',
					changeId: fixture.change.id,
					checkpointId: admitted.proposal.id,
					digest: admitted.proposal.digest,
					disposition: 'rejected',
					decidedBy: 'operator exact',
				}),
			])
			expect(await readRevisionProposal(store, fixture.change.id, admitted.proposal.id)).toMatchObject({
				state: 'rejected',
				validity: 'current',
				ownedHoldSliceIds: [],
			})
			expect(await store.read(changeSchema, fixture.change.id)).toEqual(fixture.change)
			expect(await store.list(revisionSchema)).toHaveLength(1)
		})
		await assertNoRunnerHistory(root)
	})
})

test('actual revision reject refuses an unrelated Decision identity without changing history', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const admitted = await seedProposal(root, fixture)
		const existingDecision = randomUUID()
		await withStore(root, (store) =>
			rejectRevisionProposal({
				store,
				changeId: fixture.change.id,
				proposalId: admitted.proposal.id,
				expectedRevisionId: fixture.change.activeRevisionId!,
				digest: admitted.proposal.digest,
				decisionId: existingDecision,
				decidedBy: 'existing-operator',
			}),
		)
		const before = await readFile(storePath)
		const refused = await runCli(root, [
			'revision',
			'reject',
			fixture.change.id,
			admitted.proposal.id,
			'--revision',
			fixture.change.activeRevisionId!,
			'--digest',
			admitted.proposal.digest,
			'--decision',
			randomUUID(),
			'--by',
			'operator exact',
		])
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/conflicting or ambiguous decision history/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.readHistory(decisionSchema)).toHaveLength(1)
			expect((await store.readHistory(decisionSchema))[0]?.id).toBe(existingDecision)
			expect(await readRevisionProposal(store, fixture.change.id, admitted.proposal.id)).toMatchObject({
				state: 'rejected',
			})
		})
	})
})

test('actual revision stop records exact no-writer intent and replay preserves the Repo', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval } = await seedApproval(root, fixture)
		const requestId = randomUUID()
		const args = [
			'revision',
			'stop',
			fixture.change.id,
			admission.proposal.id,
			'--revision',
			fixture.change.activeRevisionId!,
			'--digest',
			admission.proposal.digest,
			'--decision',
			approval.decision.id,
			'--request',
			requestId,
		]
		const stopped = await runCli(root, args)
		expect(stopped.code, stopped.stderr).toBe(0)
		expect(stopped.stdout).toContain(`Stop intent ${requestId}: 0 Operation(s) requested to stop`)
		const afterStop = await readFile(storePath)
		const replay = await runCli(root, args)
		expect(replay.code, replay.stderr).toBe(0)
		expect(await readFile(storePath)).toEqual(afterStop)
		await withStore(root, async (store) => {
			expect(await store.read(receiptSchema, requestId)).toMatchObject({
				id: requestId,
				kind: 'revision-stop-requested',
				changeId: fixture.change.id,
				payload: {
					revisionProposalId: admission.proposal.id,
					expectedRevisionId: fixture.change.activeRevisionId,
					digest: admission.proposal.digest,
					approvalDecisionId: approval.decision.id,
					targets: [],
				},
			})
			expect(await store.list(operationSchema)).toEqual([])
			expect(await store.read(changeSchema, fixture.change.id)).toEqual(fixture.change)
			expect(await readRevisionProposal(store, fixture.change.id, admission.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
			})
		})
		await assertNoRunnerHistory(root)
	})
})

async function seedNoWriterStop(root: string, fixture: RevisionFixture) {
	const { admission, approval } = await seedApproval(root, fixture)
	const stop = await withStore(root, (store) =>
		requestRevisionStop({
			store,
			changeId: fixture.change.id,
			proposalId: admission.proposal.id,
			expectedRevisionId: fixture.change.activeRevisionId!,
			digest: admission.proposal.digest,
			decisionId: approval.decision.id,
			requestId: randomUUID(),
		}),
	)
	return { admission, approval, stop }
}

function cessationArgs(fixture: RevisionFixture, proposalId: string, digest: string, decisionId: string) {
	return [
		'revision',
		'cessation',
		fixture.change.id,
		proposalId,
		'--revision',
		fixture.change.activeRevisionId!,
		'--digest',
		digest,
		'--decision',
		decisionId,
		'--json',
	]
}

function activationArgs(
	fixture: RevisionFixture,
	proposalId: string,
	digest: string,
	decisionId: string,
	requestId: string,
	newRevisionId: string,
) {
	return [
		'revision',
		'activate',
		fixture.change.id,
		proposalId,
		'--revision',
		fixture.change.activeRevisionId!,
		'--digest',
		digest,
		'--decision',
		decisionId,
		'--request',
		requestId,
		'--new-revision',
		newRevisionId,
	]
}

test('actual revision cessation refuses without one exact Stop intent and leaves the approved proposal held', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval } = await seedApproval(root, fixture)
		const before = await readFile(storePath)
		const result = await runCli(
			root,
			cessationArgs(fixture, admission.proposal.id, admission.proposal.digest, approval.decision.id),
		)
		expect(result.code).toBe(1)
		expect(result.stdout).toBe('')
		expect(result.stderr).toContain('Affected writer cessation requires one exact scoped stop intent.')
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await readRevisionProposal(store, fixture.change.id, admission.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
				validity: 'current',
			})
			expect(await store.readHistory(receiptSchema)).not.toEqual(
				expect.arrayContaining([expect.objectContaining({ kind: 'revision-stop-requested' })]),
			)
		})
		await assertNoRunnerHistory(root)
	})
})

test('actual revision cessation authenticates an approved no-writer Stop without manufacturing acknowledgements', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval, stop } = await seedNoWriterStop(root, fixture)
		const before = await readFile(storePath)
		const result = await runCli(
			root,
			cessationArgs(fixture, admission.proposal.id, admission.proposal.digest, approval.decision.id),
		)
		expect(result.code, result.stderr).toBe(0)
		expect(result.stderr).toBe('')
		expect(JSON.parse(result.stdout)).toEqual({ stopRequestId: stop.receipt.id, resources: [] })
		expect(await readFile(storePath)).toEqual(before)
		await assertNoRunnerHistory(root)
	})
})

test('actual revision activate refuses unresolved stored writer authority after exact Stop intent', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval } = await seedApproval(root, fixture)
		const now = new Date().toISOString()
		const invocationId = randomUUID()
		const operationId = randomUUID()
		const attemptId = randomUUID()
		const executionId = randomUUID()
		const resourceId = randomUUID()
		const operation: OperationRecord = {
			id: operationId,
			changeId: fixture.change.id,
			revisionId: fixture.change.activeRevisionId!,
			kind: 'sliceImplement',
			sliceIds: [fixture.slice.id],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'running',
			status: 'running',
			attemptCount: '1',
			metadata: {},
			updatedAt: now,
		}
		await withStore(root, async (store) => {
			await store.admitOperation(operation, {
				id: randomUUID(),
				changeId: fixture.change.id,
				operationId,
				kind: 'operation-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: now,
			})
			await store.insertImmutable(attemptSchema, {
				id: attemptId,
				changeId: fixture.change.id,
				operationId,
				ordinal: '1',
				budget: '1',
				consumedAt: now,
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
			})
			await store.insertImmutable(executionSchema, {
				id: executionId,
				changeId: fixture.change.id,
				operationId,
				revisionId: fixture.change.activeRevisionId!,
				attempt: '1',
				harness: { name: 'stored-fixture' },
				instructions: 'Stored writer authority without controller cessation evidence.',
				contextSnapshot: {},
				startedAt: now,
				stoppedAt: null,
				outcome: null,
				metadata: { attemptId, invocationId, resourceId },
			})
			await store.admitResource(
				{
					id: resourceId,
					changeId: fixture.change.id,
					operationId,
					executionId,
					kind: 'worktree',
					path: root,
					branch: 'stored-writer-authority',
					ownerInvocationId: invocationId,
					state: 'active',
					inventory: [],
					metadata: {
						claim: {
							invocationId,
							ownerPid: process.pid,
							ownerStartedAt: now,
							executionId,
							revisionId: fixture.change.activeRevisionId!,
							resourceId,
							operationId,
							attemptId,
							workspacePath: root,
							destinationKey: operationId,
							phase: 'unknown',
							originalExitObserved: false,
							stdoutClosed: false,
							stderrClosed: false,
							stopReceiptId: null,
						},
					},
					updatedAt: now,
				},
				{
					id: randomUUID(),
					changeId: fixture.change.id,
					operationId,
					kind: 'resource-admitted',
					sourceId: null,
					baseId: null,
					payload: { resourceId, executionId, invocationId, attemptId },
					createdAt: now,
				},
			)
		})
		const stop = await withStore(root, (store) =>
			requestRevisionStop({
				store,
				changeId: fixture.change.id,
				proposalId: admission.proposal.id,
				expectedRevisionId: fixture.change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				requestId: randomUUID(),
			}),
		)
		expect(stop.operations).toHaveLength(1)
		expect(stop.operations[0]).toMatchObject({ id: operationId, desiredControl: 'stopping' })
		const before = await readFile(storePath)
		const beforeRecords = await withStore(root, async (store) => ({
			change: await store.read(changeSchema, fixture.change.id),
			revisions: await store.list(revisionSchema),
			proposals: await store.list(proposalSchema),
			operations: await store.list(operationSchema),
			attempts: await store.list(attemptSchema),
			executions: await store.list(executionSchema),
			resources: await store.list(resourceSchema),
			candidates: await store.list(candidateSchema),
			receipts: await store.readHistory(receiptSchema),
			decisions: await store.readHistory(decisionSchema),
		}))
		expect(beforeRecords.operations).toEqual([stop.operations[0]])
		expect(beforeRecords.attempts.map(({ id }) => id)).toEqual([attemptId])
		expect(beforeRecords.executions.map(({ id }) => id)).toEqual([executionId])
		expect(beforeRecords.resources).toEqual([
			expect.objectContaining({
				id: resourceId,
				operationId,
				executionId,
				ownerInvocationId: invocationId,
				state: 'active',
				metadata: { claim: expect.objectContaining({ invocationId, phase: 'unknown', attemptId }) },
			}),
		])
		expect(beforeRecords.receipts).toContainEqual(
			expect.objectContaining({
				id: stop.receipt.id,
				kind: 'revision-stop-requested',
				changeId: fixture.change.id,
				payload: expect.objectContaining({
					revisionProposalId: admission.proposal.id,
					approvalDecisionId: approval.decision.id,
					expectedRevisionId: fixture.change.activeRevisionId,
					digest: admission.proposal.digest,
					targets: [expect.objectContaining({ after: expect.objectContaining({ id: operationId }) })],
				}),
			}),
		)
		const refused = await runCli(
			root,
			activationArgs(
				fixture,
				admission.proposal.id,
				admission.proposal.digest,
				approval.decision.id,
				randomUUID(),
				randomUUID(),
			),
		)
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/Revision writer cessation is not acknowledged by the original controller/)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect({
				change: await store.read(changeSchema, fixture.change.id),
				revisions: await store.list(revisionSchema),
				proposals: await store.list(proposalSchema),
				operations: await store.list(operationSchema),
				attempts: await store.list(attemptSchema),
				executions: await store.list(executionSchema),
				resources: await store.list(resourceSchema),
				candidates: await store.list(candidateSchema),
				receipts: await store.readHistory(receiptSchema),
				decisions: await store.readHistory(decisionSchema),
			}).toEqual(beforeRecords)
			expect(await readRevisionProposal(store, fixture.change.id, admission.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
				validity: 'current',
			})
		})
	})
})

test('actual revision activate explicitly activates a no-writer approved proposal and exact replay is read-only', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval } = await seedNoWriterStop(root, fixture)
		await withStore(root, (store) =>
			readRevisionCessation({
				store,
				changeId: fixture.change.id,
				proposalId: admission.proposal.id,
				expectedRevisionId: fixture.change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
			}),
		)
		const requestId = randomUUID()
		const newRevisionId = randomUUID()
		const args = activationArgs(
			fixture,
			admission.proposal.id,
			admission.proposal.digest,
			approval.decision.id,
			requestId,
			newRevisionId,
		)
		const activated = await runCli(root, args)
		expect(activated.code, activated.stderr).toBe(0)
		expect(activated.stdout).toContain(`Revision ${newRevisionId} activated for Change ${fixture.change.id}`)
		const afterActivation = await readFile(storePath)
		const replay = await runCli(root, args)
		expect(replay.code, replay.stderr).toBe(0)
		expect(await readFile(storePath)).toEqual(afterActivation)
		await withStore(root, async (store) => {
			expect(await store.read(changeSchema, fixture.change.id)).toMatchObject({
				...fixture.change,
				activeRevisionId: newRevisionId,
				title: 'Ship',
				body: 'Approved contract',
			})
			expect(await store.read(revisionSchema, newRevisionId)).toMatchObject({
				id: newRevisionId,
				changeId: fixture.change.id,
				parentRevisionId: fixture.change.activeRevisionId,
				revision: '2',
			})
			expect(await store.readHistory(receiptSchema)).toEqual(
				expect.arrayContaining([
					expect.objectContaining({
						id: requestId,
						kind: 'revision-activated',
						changeId: fixture.change.id,
						payload: expect.objectContaining({
							proposalId: admission.proposal.id,
							decisionId: approval.decision.id,
							expectedRevisionId: fixture.change.activeRevisionId,
							revisionId: newRevisionId,
						}),
					}),
				]),
			)
			expect(await readRevisionProposal(store, fixture.change.id, admission.proposal.id)).toMatchObject({
				state: 'activated',
				validity: 'current',
				ownedHoldSliceIds: [],
			})
			expect(await store.list(revisionSchema)).toHaveLength(2)
		})
		await assertNoRunnerHistory(root)
	})
})

test('actual revision activate refuses a stale Revision token without changing Repo bytes', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval } = await seedNoWriterStop(root, fixture)
		await withStore(root, (store) =>
			readRevisionCessation({
				store,
				changeId: fixture.change.id,
				proposalId: admission.proposal.id,
				expectedRevisionId: fixture.change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
			}),
		)
		const before = await readFile(storePath)
		const refused = await runCli(root, [
			'revision',
			'activate',
			fixture.change.id,
			admission.proposal.id,
			'--revision',
			randomUUID(),
			'--digest',
			admission.proposal.digest,
			'--decision',
			approval.decision.id,
			'--request',
			randomUUID(),
			'--new-revision',
			randomUUID(),
		])
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/current Revision, or exact digest token is missing or stale/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.read(changeSchema, fixture.change.id)).toEqual(fixture.change)
			expect(await store.list(revisionSchema)).toHaveLength(1)
			expect(await readRevisionProposal(store, fixture.change.id, admission.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
			})
		})
	})
})

test('actual revision activate refuses an unrelated approval Decision without changing Repo bytes', async () => {
	await withRepo(async (root, storePath, fixture) => {
		const { admission, approval } = await seedNoWriterStop(root, fixture)
		await withStore(root, (store) =>
			readRevisionCessation({
				store,
				changeId: fixture.change.id,
				proposalId: admission.proposal.id,
				expectedRevisionId: fixture.change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
			}),
		)
		const before = await readFile(storePath)
		const refused = await runCli(
			root,
			activationArgs(
				fixture,
				admission.proposal.id,
				admission.proposal.digest,
				randomUUID(),
				randomUUID(),
				randomUUID(),
			),
		)
		expect(refused.code).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).toMatch(/not the exact authenticated pending human approval/i)
		expect(await readFile(storePath)).toEqual(before)
		await withStore(root, async (store) => {
			expect(await store.read(changeSchema, fixture.change.id)).toEqual(fixture.change)
			expect(await store.list(revisionSchema)).toHaveLength(1)
			expect(await readRevisionProposal(store, fixture.change.id, admission.proposal.id)).toMatchObject({
				state: 'approved-pending-activation',
			})
		})
		await assertNoRunnerHistory(root)
	})
})
