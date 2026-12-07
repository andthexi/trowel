import { randomUUID } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import {
	attemptSchema,
	decisionSchema,
	executionSchema,
	failureEpisodeSchema,
	grantSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	type OperationRecord,
} from '../../storages/models.ts'
import type { WorkflowStore } from '../../storages/workflow-store.ts'
import { FixtureLifetime } from '../../test-utils/fixture-lifetime.ts'
import {
	prepareOperationControlFixture,
	type OperationControlFixture,
} from '../../test-utils/operation-control-fixtures.ts'
import { operationControlTest, type OperationControlTestOwner } from '../../test-utils/operation-control-test.ts'
import { prepareCli } from '../../test-utils/prepared-cli.ts'
import { runCandidateGates } from '../../work/gates.ts'
import {
	createOperationCheckpoint,
	approveOperationCheckpoint,
	readExactOperationCheckpointProducer,
} from '../../work/operations.ts'
import { holdUnacknowledgedClaims, readWriterClaim } from '../../work/ownership.ts'
import { ensureFailureEpisode } from '../../work/recovery.ts'

const entry = path.resolve(import.meta.dirname, '../../main.ts')
const cliModule = path.resolve(import.meta.dirname, '../../cli.ts')

type OperationCliOwner = OperationControlTestOwner

function runCli(
	cwd: string,
	args: string[],
	owner: OperationCliOwner,
): Promise<{ code: number | null; stdout: string; stderr: string }> {
	owner.lifetime.assertActive()
	if (owner.signal.aborted) throw new Error('Expired Operation test cannot spawn a CLI child.')
	const pending = (async () => {
		const controller = new AbortController()
		const abort = () => controller.abort(owner.signal.reason)
		owner.signal.addEventListener('abort', abort, { once: true })
		let timedOut = false
		const deadline = setTimeout(() => {
			timedOut = true
			controller.abort()
		}, 4_500)
		let child: ReturnType<typeof prepareCli> | undefined
		try {
			owner.lifetime.assertActive()
			if (owner.signal.aborted) throw new Error('Expired Operation test cannot spawn a CLI child.')
			child = prepareCli({
				commandModule: pathToFileURL(cliModule),
				entry: pathToFileURL(entry),
				argv: args,
				cwd,
				env: {
					...(process.env.HOME === undefined ? {} : { HOME: process.env.HOME }),
					...(process.env.TMPDIR === undefined ? {} : { TMPDIR: process.env.TMPDIR }),
				},
				signal: controller.signal,
			})
			if (owner.signal.aborted) abort()
			await child.ready
			owner.lifetime.assertActive()
			if (owner.signal.aborted) throw new Error('Expired Operation test cannot release a CLI child.')
			child.release()
			const result = await child.result
			if (timedOut) throw new Error(`Actual Operation CLI exceeded its 4500ms guard: ${args.join(' ')}`)
			if (owner.signal.aborted) throw new Error('Operation test expired before its CLI child drained.')
			return { code: result.code, stdout: result.stdout, stderr: result.stderr }
		} catch (error) {
			child?.stop()
			if (!child) throw error
			const drained = await child.result.then(
				(result) => ({ result }),
				(drainError: unknown) => ({ drainError }),
			)
			if ('drainError' in drained)
				throw new AggregateError(
					[error, drained.drainError],
					'Operation CLI failed before owned child drainage.',
					{
						cause: error,
					},
				)
			throw error
		} finally {
			clearTimeout(deadline)
			owner.signal.removeEventListener('abort', abort)
		}
	})()
	return owner.lifetime.retain(pending)
}

function assertOperationCliActive(owner: OperationCliOwner): void {
	owner.lifetime.assertActive()
	if (owner.signal.aborted) throw new Error('Expired Operation test cannot continue.')
}

function approvalControlTest(
	name: string,
	seedApprovedCheckpoint: boolean,
	body: (fixture: OperationControlFixture, checkpointId: string, owner: OperationCliOwner) => Promise<void>,
): void {
	describe(name, () => {
		const lifetime = new FixtureLifetime()
		let preparation: ReturnType<typeof prepareOperationControlFixture>
		let fixture: OperationControlFixture
		let checkpointId: string
		let setupController: AbortController
		let setupSignal: AbortSignal
		let abortSetup = () => {}
		beforeEach(async (context) => {
			setupController = new AbortController()
			setupSignal = context.signal
			abortSetup = () => setupController.abort(context.signal.reason)
			context.signal.addEventListener('abort', abortSetup, { once: true })
			if (context.signal.aborted) abortSetup()
			await lifetime.begin(setupController.signal)
			preparation = prepareOperationControlFixture(
				{ gate: true, canonicalProjectIdentity: true },
				(cleanup) => lifetime.cleanup(cleanup),
				lifetime.signal,
			)
		})
		for (let phase = 0; phase < 5; phase++)
			beforeEach(async () => {
				assertOperationCliActive({ lifetime, signal: setupSignal })
				const started = performance.now()
				const next = await lifetime.run(() => preparation.next())
				expect(
					performance.now() - started,
					`${name}: ${next.done ? 'fixture readback' : next.value} exceeded original 5000ms`,
				).toBeLessThanOrEqual(5000)
				if (next.done) fixture = next.value
			})
		beforeEach(async () =>
			lifetime.run(async () => {
				const owner = { lifetime, signal: setupSignal }
				assertOperationCliActive(owner)
				const checkpointStarted = performance.now()
				const displayed = await createOperationCheckpoint({
					store: fixture.store,
					changeId: fixture.operation.changeId,
					operationId: fixture.operation.id,
					candidateId: fixture.candidate.id,
					gateContext: fixture.gateContext,
				})
				checkpointId = displayed.checkpoint.id
				expect(
					performance.now() - checkpointStarted,
					`${name}: production Operation checkpoint exceeded original 5000ms`,
				).toBeLessThanOrEqual(5000)
				assertOperationCliActive(owner)
				expect(await fixture.store.read(receiptSchema, checkpointId)).toEqual(
					expect.objectContaining({
						id: checkpointId,
						kind: 'operation-checkpoint',
						changeId: fixture.operation.changeId,
						operationId: fixture.operation.id,
						sourceId: fixture.operation.expectedSource,
						baseId: fixture.operation.expectedBase,
						payload: { digest: displayed.checkpoint.digest, binding: displayed.checkpoint.binding },
					}),
				)
				expect(displayed.checkpoint.binding).toMatchObject({
					candidate: { id: fixture.candidate.id },
					gateContext: fixture.gateContext,
				})
				if (seedApprovedCheckpoint) {
					const approvalStarted = performance.now()
					await approveOperationCheckpoint({
						store: fixture.store,
						changeId: fixture.operation.changeId,
						operationId: fixture.operation.id,
						checkpointId,
						decidedBy: 'operator exact',
					})
					expect(
						performance.now() - approvalStarted,
						`${name}: production Operation approval exceeded original 5000ms`,
					).toBeLessThanOrEqual(5000)
				}
			}),
		)
		afterEach(async (context) => {
			try {
				await lifetime.drain()
			} finally {
				context.signal.removeEventListener('abort', abortSetup)
			}
		})
		test(name, ({ signal }) => {
			const owner = { lifetime, signal }
			const abort = () => abortSetup()
			signal.addEventListener('abort', abort, { once: true })
			if (signal.aborted) abort()
			assertOperationCliActive(owner)
			return lifetime.run(async () => {
				try {
					await body(fixture, checkpointId, owner)
				} finally {
					signal.removeEventListener('abort', abort)
				}
			})
		})
	})
}

async function approvedAuthority(fixture: OperationControlFixture) {
	const decisions = await fixture.store.readHistory(decisionSchema)
	const receipts = await fixture.store.readHistory(receiptSchema)
	return {
		decisions,
		receipts,
		operation: await persistedOperation(fixture.store, fixture.operation.id),
		grants: await fixture.store.list(grantSchema),
		attempts: await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id),
	}
}

function checkpointArgs(fixture: OperationControlFixture): string[] {
	return [
		'operation',
		'checkpoint',
		fixture.operation.changeId,
		fixture.operation.id,
		fixture.candidate.id,
		'--attempt',
		fixture.gateContext.attemptId,
		'--step',
		fixture.gateContext.step,
		'--gate',
		fixture.gateContext.gateId,
	]
}

function decisionArgs(
	fixture: OperationControlFixture,
	disposition: 'approve' | 'reject',
	checkpointId: string,
	feedback?: string,
): string[] {
	return [
		'operation',
		disposition,
		fixture.operation.changeId,
		fixture.operation.id,
		checkpointId,
		'--by',
		'operator exact',
		...(feedback === undefined ? [] : ['--feedback', feedback]),
	]
}

function checkpointIdFrom(output: string): string {
	const match = output.match(/^Checkpoint ([0-9a-f-]{36}):/m)
	if (!match) throw new Error(`Operation checkpoint command did not print a checkpoint ID: ${output}`)
	return match[1]!
}

async function persistedOperation(store: WorkflowStore, id: string): Promise<OperationRecord> {
	const operation = await store.read(operationSchema, id)
	if (!operation) throw new Error('Operation fixture disappeared.')
	return operation
}

async function failedAllowanceFixture(fixture: OperationControlFixture, owner: OperationCliOwner) {
	const configPath = path.join(fixture.root, '.trowel', 'config.json')
	const config = JSON.parse(await readFile(configPath, 'utf8'))
	assertOperationCliActive(owner)
	config.work.gate = ['exit 9']
	config.work.recovery = { maxAttempts: 2 }
	await writeFile(configPath, JSON.stringify(config))
	const failure = await runCandidateGates({
		store: fixture.store,
		projectRoot: fixture.root,
		workspace: fixture.gateContext.workspace,
		candidateId: fixture.candidate.id,
		attemptId: fixture.gateContext.attemptId,
		step: fixture.gateContext.step,
		signal: owner.signal,
	})
	assertOperationCliActive(owner)
	if (failure.gate.status !== 'failed') throw new Error('Native failure Gate did not fail.')
	const episode = await ensureFailureEpisode({
		store: fixture.store,
		changeId: fixture.operation.changeId,
		operationId: fixture.operation.id,
		revisionId: fixture.operation.revisionId,
		kind: 'recovery',
		projectMaxAttempts: 0,
		failure: { kind: 'gate', id: failure.gate.id },
	})
	assertOperationCliActive(owner)
	const checkpoint = (await fixture.store.readHistory(receiptSchema)).find(
		(row) => row.kind === 'failure-episode-opened' && row.payload.episodeId === episode.id,
	)
	if (!checkpoint) throw new Error('Authentic failure-episode checkpoint receipt is missing.')
	return { episode, checkpoint }
}

operationControlTest(
	'actual operation checkpoint displays and persists the first authentic producer/Gate token',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const beforeOperation = await persistedOperation(fixture.store, fixture.operation.id)
		const result = await runCli(fixture.root, checkpointArgs(fixture), owner)
		expect(result.code, result.stderr).toBe(0)
		expect(result.stderr).toBe('')
		expect(result.stdout).toMatch(
			/^Checkpoint [0-9a-f-]{36}: ready for human decision; digest [0-9a-f]{64}\nNext: trowel operation approve 1 [0-9a-f-]{36} [0-9a-f-]{36} --by <operator>\n$/,
		)
		const checkpointId = checkpointIdFrom(result.stdout)
		const checkpoint = await fixture.store.read(receiptSchema, checkpointId)
		expect(checkpoint).toMatchObject({
			id: checkpointId,
			kind: 'operation-checkpoint',
			changeId: fixture.operation.changeId,
			operationId: fixture.operation.id,
			sourceId: fixture.operation.expectedSource,
			baseId: fixture.operation.expectedBase,
			payload: { digest: result.stdout.match(/digest ([0-9a-f]{64})/)?.[1] },
		})
		expect(checkpoint?.payload.binding).toMatchObject({
			candidate: { id: fixture.candidate.id },
			gateContext: fixture.gateContext,
		})
		expect(await fixture.store.readHistory(receiptSchema)).toContainEqual(
			expect.objectContaining({
				kind: 'operation-checkpoint-displayed',
				payload: { checkpointId, digest: checkpoint?.payload.digest },
			}),
		)
		expect(await persistedOperation(fixture.store, fixture.operation.id)).toMatchObject({
			attemptCount: beforeOperation.attemptCount,
			desiredControl: 'running',
			status: 'pending',
			metadata: { approvalCheckpoint: { checkpointId, disposition: 'pending' } },
		})
		expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
		expect(await fixture.store.readHistory(grantSchema)).toEqual([])
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toHaveLength(1)
	},
)

approvalControlTest(
	'actual operation approve reads back exact authority without starting work',
	false,
	async (fixture, checkpointId, owner) => {
		assertOperationCliActive(owner)
		const approvalStarted = performance.now()
		const args = decisionArgs(fixture, 'approve', checkpointId)
		const approved = await runCli(fixture.root, args, owner)
		expect(approved.code, approved.stderr).toBe(0)
		expect(approved.stdout).toContain('checkpoint approved; no work was started')
		expect(
			performance.now() - approvalStarted,
			'actual Operation approval exceeded original 5000ms',
		).toBeLessThanOrEqual(5000)
		const authority = await approvedAuthority(fixture)
		expect(authority.decisions).toHaveLength(1)
		const decision = authority.decisions[0]!
		const checkpoint = await fixture.store.read(receiptSchema, checkpointId)
		expect(decision).toMatchObject({
			kind: 'operation-approved',
			changeId: fixture.operation.changeId,
			checkpointId,
			digest: checkpoint?.payload.digest,
			disposition: 'approved',
			decidedBy: 'operator exact',
		})
		expect(authority.receipts).toContainEqual(
			expect.objectContaining({
				kind: 'operation-checkpoint-approved',
				payload: {
					checkpointId,
					digest: decision.digest,
					decisionId: decision.id,
					feedback: null,
				},
			}),
		)
		expect(authority.operation).toMatchObject({
			attemptCount: fixture.operation.attemptCount,
			metadata: {
				approvalCheckpoint: { checkpointId, disposition: 'approved', decisionId: decision.id },
			},
		})
		expect(authority.grants).toEqual([])
		expect(authority.attempts).toHaveLength(1)
	},
)

approvalControlTest(
	'actual operation stale approval replay is read-only',
	true,
	async (fixture, checkpointId, owner) => {
		assertOperationCliActive(owner)
		const authority = await approvedAuthority(fixture)
		const approvalBytes = await readFile(fixture.filePath)
		const operationProducer = await readExactOperationCheckpointProducer({
			store: fixture.store,
			currentOperation: authority.operation,
			gateContext: fixture.gateContext,
		})
		expect(operationProducer).toEqual(fixture.operation)
		assertOperationCliActive(owner)
		const replayStarted = performance.now()
		const replay = await runCli(fixture.root, decisionArgs(fixture, 'approve', checkpointId), owner)
		expect(replay.code).toBe(1)
		expect(replay.stdout).toBe('')
		expect(replay.stderr).toMatch(/stale or already decided/i)
		expect(
			performance.now() - replayStarted,
			'stale Operation approval replay exceeded original 5000ms',
		).toBeLessThanOrEqual(5000)
		expect(await readFile(fixture.filePath)).toEqual(approvalBytes)
		expect(await approvedAuthority(fixture)).toEqual(authority)
		expect(await fixture.store.readHistory(grantSchema)).toEqual([])
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toHaveLength(1)
	},
)

operationControlTest(
	'actual operation reject records exact feedback and refuses replay without new writes',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const displayed = await runCli(fixture.root, checkpointArgs(fixture), owner)
		expect(displayed.code, displayed.stderr).toBe(0)
		const checkpointId = checkpointIdFrom(displayed.stdout)
		const feedback = 'Please address this exact issue.'
		const args = decisionArgs(fixture, 'reject', checkpointId, feedback)
		const rejected = await runCli(fixture.root, args, owner)
		expect(rejected.code, rejected.stderr).toBe(0)
		expect(rejected.stdout).toContain('checkpoint rejected; no work was started')
		const rejectedBytes = await readFile(fixture.filePath)
		const replay = await runCli(fixture.root, args, owner)
		expect(replay.code).toBe(1)
		expect(replay.stdout).toBe('')
		expect(replay.stderr).toMatch(/stale or already decided/i)
		expect(await readFile(fixture.filePath)).toEqual(rejectedBytes)
		const decisions = await fixture.store.readHistory(decisionSchema)
		expect(decisions).toHaveLength(1)
		expect(decisions[0]).toMatchObject({
			kind: 'operation-rejected',
			changeId: fixture.operation.changeId,
			checkpointId,
			disposition: 'rejected',
			decidedBy: 'operator exact',
		})
		expect(await fixture.store.readHistory(receiptSchema)).toContainEqual(
			expect.objectContaining({
				kind: 'operation-checkpoint-rejected',
				payload: { checkpointId, digest: decisions[0]!.digest, decisionId: decisions[0]!.id, feedback },
			}),
		)
		expect(await persistedOperation(fixture.store, fixture.operation.id)).toMatchObject({
			attemptCount: fixture.operation.attemptCount,
			metadata: { approvalCheckpoint: { checkpointId, disposition: 'rejected', feedback } },
		})
		expect(await fixture.store.readHistory(grantSchema)).toEqual([])
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toHaveLength(1)
	},
)

let allowanceFixture: Awaited<ReturnType<typeof failedAllowanceFixture>>
operationControlTest(
	'actual operation allowance grants from a genuine failure checkpoint and replays without writes',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const requestId = randomUUID()
		const args = [
			'operation',
			'allowance',
			fixture.operation.changeId,
			fixture.operation.id,
			allowanceFixture.episode.id,
			allowanceFixture.checkpoint.id,
			'--mode',
			'retry',
			'--limit',
			allowanceFixture.episode.limit,
			'--request',
			requestId,
			'--by',
			'operator exact',
		]
		const granted = await runCli(fixture.root, args, owner)
		expect(granted.code, granted.stderr).toBe(0)
		expect(granted.stdout).toContain('allowance granted; work was not started')
		const bytes = await readFile(fixture.filePath)
		const replay = await runCli(fixture.root, args, owner)
		expect(replay.code, replay.stderr).toBe(0)
		expect(replay.stdout).toContain('allowance granted; work was not started')
		expect(await readFile(fixture.filePath)).toEqual(bytes)
		const changedActor = await runCli(fixture.root, [...args.slice(0, -1), 'other operator'], owner)
		expect(changedActor.code).toBe(1)
		expect(changedActor.stdout).toBe('')
		expect(await readFile(fixture.filePath)).toEqual(bytes)
		const operation = await persistedOperation(fixture.store, fixture.operation.id)
		const grants = await fixture.store.list(grantSchema)
		const decisions = await fixture.store.readHistory(decisionSchema)
		expect(grants).toHaveLength(1)
		expect(grants[0]).toMatchObject({
			operationId: fixture.operation.id,
			episodeId: allowanceFixture.episode.id,
			kind: 'recovery',
			count: '2',
			grantedBy: 'operator exact',
		})
		expect(decisions).toHaveLength(1)
		expect(decisions[0]).toMatchObject({
			kind: 'operation-retry',
			checkpointId: allowanceFixture.checkpoint.id,
			disposition: 'granted',
			decidedBy: 'operator exact',
		})
		expect(await fixture.store.read(receiptSchema, requestId)).toMatchObject({
			kind: 'operation-allowance-granted',
			changeId: fixture.operation.changeId,
			operationId: fixture.operation.id,
			payload: {
				mode: 'retry',
				checkpointId: allowanceFixture.checkpoint.id,
				grantId: grants[0]!.id,
				decisionId: decisions[0]!.id,
			},
		})
		expect(operation).toEqual(fixture.operation)
		expect(await fixture.store.read(failureEpisodeSchema, allowanceFixture.episode.id)).toMatchObject({
			limit: '2',
			used: '0',
			open: true,
		})
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toHaveLength(1)
	},
	[
		async (fixture, owner) => {
			allowanceFixture = await failedAllowanceFixture(fixture, owner)
			assertOperationCliActive(owner)
		},
	],
)

operationControlTest(
	'actual redo allowance replays the exact active Stop request without another write',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const { episode, checkpoint } = await failedAllowanceFixture(fixture, owner)
		assertOperationCliActive(owner)
		const resource = await fixture.store.read(resourceSchema, fixture.resourceId)
		if (!resource) throw new Error('Native producer Resource is missing.')
		assertOperationCliActive(owner)
		await fixture.store.appendReceiptAndTransition(
			resourceSchema,
			resource.id,
			resource,
			{
				id: randomUUID(),
				changeId: fixture.operation.changeId,
				operationId: fixture.operation.id,
				kind: 'fixture-active-resource',
				sourceId: fixture.operation.expectedSource,
				baseId: fixture.operation.expectedBase,
				payload: { resourceId: resource.id, executionId: resource.executionId },
				createdAt: new Date().toISOString(),
			},
			(current) => ({ ...current, state: 'active' as const }),
		)
		const requestId = randomUUID()
		const args = [
			'operation',
			'allowance',
			fixture.operation.changeId,
			fixture.operation.id,
			episode.id,
			checkpoint.id,
			'--mode',
			'redo',
			'--limit',
			episode.limit,
			'--request',
			requestId,
			'--by',
			'operator exact',
		]
		const first = await runCli(fixture.root, args, owner)
		expect(first.code, first.stderr).toBe(0)
		expect(first.stdout).toContain('allowance stopping; work was not started')
		expect(first.stdout).toContain('replaying this exact request only reads Stop intent')
		expect(first.stdout).toContain('distinct exact allowance request')
		expect(first.stdout).toContain('no retry or grant is implied.')
		const stoppedBytes = await readFile(fixture.filePath)
		const stoppedOperation = await persistedOperation(fixture.store, fixture.operation.id)
		const replay = await runCli(fixture.root, args, owner)
		expect(replay.code, replay.stderr).toBe(0)
		expect(replay.stdout).toContain('allowance stopping; work was not started')
		expect(await readFile(fixture.filePath)).toEqual(stoppedBytes)
		expect(await persistedOperation(fixture.store, fixture.operation.id)).toEqual(stoppedOperation)
		expect(stoppedOperation).toMatchObject({ desiredControl: 'stopping', status: 'pending' })
		expect(await fixture.store.read(receiptSchema, requestId)).toMatchObject({
			kind: 'operation-redo-stop-requested',
			changeId: fixture.operation.changeId,
			operationId: fixture.operation.id,
			payload: {
				mode: 'redo',
				checkpointId: checkpoint.id,
				episodeId: episode.id,
				expectedOperation: fixture.operation,
			},
		})
		expect(await fixture.store.list(grantSchema)).toEqual([])
		expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toHaveLength(1)
	},
	[
		async (fixture, owner) => {
			allowanceFixture = await failedAllowanceFixture(fixture, owner)
			assertOperationCliActive(owner)
		},
	],
)

async function expectCheckpointRefusals(
	fixture: OperationControlFixture,
	cases: Array<[string, string[]]>,
	expectedExecutionCount: number,
	owner: OperationCliOwner,
): Promise<void> {
	assertOperationCliActive(owner)
	const before = await readFile(fixture.filePath)
	const operation = await persistedOperation(fixture.store, fixture.operation.id)
	assertOperationCliActive(owner)
	for (const [binding, args] of cases) {
		assertOperationCliActive(owner)
		const refused = await runCli(fixture.root, args, owner)
		assertOperationCliActive(owner)
		expect(refused.code, `${binding} binding was accepted`).toBe(1)
		expect(refused.stdout).toBe('')
		expect(refused.stderr).not.toBe('')
		expect(await readFile(fixture.filePath)).toEqual(before)
		expect(await persistedOperation(fixture.store, fixture.operation.id)).toEqual(operation)
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toHaveLength(1)
		expect(await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).toHaveLength(
			expectedExecutionCount,
		)
	}
	expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
}

operationControlTest(
	'actual checkpoint refuses foreign Change, Operation and Candidate bindings without writes',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const original = checkpointArgs(fixture)
		const foreign = randomUUID()
		const cases = [
			['Change', [...original.slice(0, 2), '2', ...original.slice(3)]],
			['Operation', [...original.slice(0, 3), foreign, ...original.slice(4)]],
			['Candidate', [...original.slice(0, 4), foreign, ...original.slice(5)]],
		] as Array<[string, string[]]>
		await expectCheckpointRefusals(fixture, cases, 2, owner)
	},
)

operationControlTest(
	'actual checkpoint refuses foreign and stale Attempt and Gate bindings without writes',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const original = checkpointArgs(fixture)
		const foreign = randomUUID()
		const attemptAndGateCases = [
			['Attempt', [...original.slice(0, 6), foreign, ...original.slice(7)]],
			['Gate', [...original.slice(0, -1), foreign]],
		] as Array<[string, string[]]>
		await expectCheckpointRefusals(fixture, attemptAndGateCases, 2, owner)
		assertOperationCliActive(owner)
		const staleGate = await runCandidateGates({
			store: fixture.store,
			projectRoot: fixture.root,
			workspace: fixture.gateContext.workspace,
			candidateId: fixture.candidate.id,
			attemptId: fixture.gateContext.attemptId,
			step: fixture.gateContext.step,
			signal: owner.signal,
		})
		assertOperationCliActive(owner)
		expect(staleGate.gate.id).not.toBe(fixture.gateContext.gateId)
		const staleGateCases = [['stale Gate', [...original.slice(0, -1), fixture.gateContext.gateId]]] as Array<
			[string, string[]]
		>
		assertOperationCliActive(owner)
		await expectCheckpointRefusals(fixture, staleGateCases, 3, owner)
	},
)

async function seedConfirmStoppedContract(fixture: OperationControlFixture, owner: OperationCliOwner) {
	assertOperationCliActive(owner)
	const execution = (await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).find(
		(row) => row.metadata.gateKind !== 'verification',
	)
	if (!execution) throw new Error('Native producer Execution is missing.')
	const resourceId = execution.metadata.resourceId
	if (typeof resourceId !== 'string' || resourceId !== fixture.resourceId)
		throw new Error('Native producer Execution has no exact Resource binding.')
	const resource = await fixture.store.read(resourceSchema, resourceId)
	if (!resource) throw new Error('Native producer Resource is missing.')
	const claim = readWriterClaim(resource)
	if (!claim?.executionId || claim.executionId !== execution.id)
		throw new Error('Native producer Resource has no exact Execution claim.')
	expect(execution.outcome).toBe('completed:ready')
	expect(execution.stoppedAt).not.toBeNull()
	expect(claim).toMatchObject({
		phase: 'stopped',
		originalExitObserved: true,
		stdoutClosed: true,
		stderrClosed: true,
	})
	const receipts = await fixture.store.readHistory(receiptSchema)
	const terminal = receipts.find(
		(row) => row.kind === 'execution-terminal' && row.payload.executionId === execution.id,
	)
	expect(terminal?.payload).toMatchObject({
		stdoutClosed: true,
		stderrClosed: true,
	})
	const lostAcknowledgement = {
		...claim,
		phase: 'running' as const,
		originalExitObserved: false,
		stdoutClosed: false,
		stderrClosed: false,
		stopReceiptId: null,
	}
	assertOperationCliActive(owner)
	await fixture.store.appendReceiptAndTransition(
		resourceSchema,
		resource.id,
		{ state: resource.state, ownerInvocationId: resource.ownerInvocationId, metadata: resource.metadata },
		{
			id: randomUUID(),
			changeId: fixture.operation.changeId,
			operationId: fixture.operation.id,
			kind: 'fixture-controller-loss',
			sourceId: fixture.operation.expectedSource,
			baseId: fixture.operation.expectedBase,
			payload: { executionId: execution.id, lostAcknowledgementOf: claim.stopReceiptId },
			createdAt: new Date().toISOString(),
		},
		(current) => ({
			...current,
			state: 'active' as const,
			metadata: { ...current.metadata, claim: lostAcknowledgement },
		}),
	)
	assertOperationCliActive(owner)
	const [held] = await holdUnacknowledgedClaims(fixture.store, 'replacement-invocation')
	assertOperationCliActive(owner)
	if (!held) throw new Error('Production reconciliation did not hold the unacknowledged producer claim.')
	const heldClaim = readWriterClaim(held)
	if (!heldClaim?.executionId || !heldClaim.checkpointId)
		throw new Error('Production reconciliation did not bind the unknown writer checkpoint.')
	const checkpointId = heldClaim.checkpointId
	const checkpoint = await fixture.store.read(receiptSchema, checkpointId)
	expect(checkpoint).toMatchObject({
		kind: 'execution-writer-unknown',
		changeId: fixture.operation.changeId,
		operationId: fixture.operation.id,
		sourceId: fixture.operation.expectedSource,
		baseId: fixture.operation.expectedBase,
		payload: {
			resourceId: resource.id,
			executionId: execution.id,
			invocationId: claim.invocationId,
			revisionId: claim.revisionId,
			attemptId: claim.attemptId,
			workspacePath: claim.workspacePath,
			destinationKey: claim.destinationKey,
			reason: 'original writer exit and stream-close receipt unavailable',
			previousClaim: lostAcknowledgement,
		},
	})
	expect(await fixture.store.read(receiptSchema, claim.stopReceiptId!)).toEqual(
		expect.objectContaining({ kind: 'execution-terminal', id: claim.stopReceiptId }),
	)
	return { resource, execution, checkpointId, checkpoint, before: await readFile(fixture.filePath) }
}

operationControlTest(
	'actual confirm-stopped refuses an unrelated checkpoint after controller acknowledgement-loss reconciliation',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		const { resource, execution, checkpointId, checkpoint, before } = await seedConfirmStoppedContract(
			fixture,
			owner,
		)
		const refusedArgs = [
			[
				resource.id,
				execution.id,
				randomUUID(),
				'Not claiming a physical stop; this is an intentionally unrelated checkpoint refusal.',
			],
			[
				resource.id,
				randomUUID(),
				checkpointId,
				'Not claiming a physical stop; this is an intentionally unrelated execution refusal.',
			],
			[
				randomUUID(),
				execution.id,
				checkpointId,
				'Not claiming a physical stop; this is an intentionally unrelated resource refusal.',
			],
		] as const
		for (const [refusedResourceId, refusedExecutionId, refusedCheckpointId, refusalEvidence] of refusedArgs) {
			assertOperationCliActive(owner)
			const refused = await runCli(
				fixture.root,
				[
					'operation',
					'confirm-stopped',
					refusedResourceId,
					'--execution',
					refusedExecutionId,
					'--checkpoint',
					refusedCheckpointId,
					'--by',
					'operator exact',
					'--evidence',
					refusalEvidence,
				],
				owner,
			)
			expect(refused.code).toBe(1)
			expect(refused.stdout).toBe('')
			expect(refused.stderr).not.toBe('')
			expect(await readFile(fixture.filePath)).toEqual(before)
			expect(await fixture.store.read(resourceSchema, resource.id)).toMatchObject({
				state: 'held',
				metadata: { claim: { phase: 'unknown', checkpointId } },
			})
			expect(await fixture.store.read(receiptSchema, checkpointId)).toEqual(checkpoint)
			expect(
				(await fixture.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'human-stopped-writer-confirmed',
				),
			).toEqual([])
		}
		assertOperationCliActive(owner)
	},
)

operationControlTest(
	'actual confirm-stopped records exact human evidence for an independently reconciled checkpoint',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		const { resource, execution, checkpointId, before } = await seedConfirmStoppedContract(fixture, owner)
		assertOperationCliActive(owner)
		const heldBefore = await fixture.store.readResourceStates(['held'])
		const operationBeforeConfirmation = await persistedOperation(fixture.store, fixture.operation.id)
		const executionsBeforeConfirmation = await fixture.store.readOperationRecords(
			executionSchema,
			fixture.operation.id,
		)
		const attemptsBeforeConfirmation = await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)
		assertOperationCliActive(owner)
		const evidence =
			'The owned local fixture child completed; its terminal Execution receipt records original exit and both stdout/stderr streams closed.'
		const confirmed = await runCli(
			fixture.root,
			[
				'operation',
				'confirm-stopped',
				resource.id,
				'--execution',
				execution.id,
				'--checkpoint',
				checkpointId,
				'--by',
				'operator exact',
				'--evidence',
				evidence,
			],
			owner,
		)
		assertOperationCliActive(owner)
		expect(confirmed.code, confirmed.stderr).toBe(0)
		expect(confirmed.stdout).toContain('stopped-writer confirmation recorded')
		const confirmedResource = await fixture.store.read(resourceSchema, resource.id)
		assertOperationCliActive(owner)
		expect(confirmedResource).toMatchObject({
			state: 'held',
			metadata: {
				claim: {
					phase: 'stopped',
					stopReceiptId: expect.any(String),
					humanStoppedConfirmed: true,
					humanConfirmationReceiptId: expect.any(String),
				},
			},
		})
		expect(confirmedResource?.metadata.claim).toMatchObject({ checkpointId, executionId: execution.id })
		const confirmations = (await fixture.store.readHistory(receiptSchema)).filter(
			(row) => row.kind === 'human-stopped-writer-confirmed',
		)
		expect(confirmations).toHaveLength(1)
		expect(confirmations[0]).toMatchObject({
			changeId: fixture.operation.changeId,
			operationId: fixture.operation.id,
			payload: {
				resourceId: resource.id,
				executionId: execution.id,
				checkpointId,
				confirmedBy: 'operator exact',
				evidence,
			},
		})
		expect((await fixture.store.readResourceStates(['held'])).map((row) => row.id).sort()).toEqual(
			heldBefore.map((row) => row.id).sort(),
		)
		expect(await persistedOperation(fixture.store, fixture.operation.id)).toEqual(operationBeforeConfirmation)
		expect(await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).toEqual(
			executionsBeforeConfirmation,
		)
		expect(await fixture.store.readOperationRecords(attemptSchema, fixture.operation.id)).toEqual(
			attemptsBeforeConfirmation,
		)
		expect(await readFile(fixture.filePath)).not.toEqual(before)
	},
)

operationControlTest(
	'actual operation show omits stored output by default',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const execution = (await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).find(
			(row) => row.metadata.gateKind !== 'verification',
		)
		if (!execution) throw new Error('Native producer Execution is missing.')
		assertOperationCliActive(owner)
		const existing = await fixture.store.readOutputChunks(execution.id)
		assertOperationCliActive(owner)
		const chunk = {
			id: randomUUID(),
			changeId: fixture.operation.changeId,
			executionId: execution.id,
			stream: 'stdout' as const,
			sequence: (
				BigInt(existing.filter((row) => row.stream === 'stdout').at(-1)?.sequence ?? '0') + 1n
			).toString(),
			payload: 'safe captured producer result',
			encodedBytes: Buffer.byteLength('safe captured producer result'),
			createdAt: new Date().toISOString(),
		}
		assertOperationCliActive(owner)
		await fixture.store.appendOutputChunk(chunk)
		expect(await fixture.store.readOutputChunks(execution.id)).toContainEqual(chunk)
		const storedBytes = await readFile(fixture.filePath)
		assertOperationCliActive(owner)
		const plain = await runCli(fixture.root, ['operation', 'show', fixture.operation.id], owner)
		assertOperationCliActive(owner)
		expect(plain.code, plain.stderr).toBe(0)
		expect(plain.stdout).toContain('Stored output chunks: 1; bodies omitted')
		expect(plain.stdout).not.toContain('safe captured producer result')
		expect(plain.stdout).not.toContain('unchanged')
		expect(await readFile(fixture.filePath)).toEqual(storedBytes)
	},
)

operationControlTest(
	'actual operation show renders opted-in text output only',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const execution = (await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).find(
			(row) => row.metadata.gateKind !== 'verification',
		)
		if (!execution) throw new Error('Native producer Execution is missing.')
		assertOperationCliActive(owner)
		const chunk = {
			id: randomUUID(),
			changeId: fixture.operation.changeId,
			executionId: execution.id,
			stream: 'stdout' as const,
			sequence: '1',
			payload: 'safe captured producer result',
			encodedBytes: Buffer.byteLength('safe captured producer result'),
			createdAt: new Date().toISOString(),
		}
		assertOperationCliActive(owner)
		await fixture.store.appendOutputChunk(chunk)
		const storedBytes = await readFile(fixture.filePath)
		const included = await runCli(
			fixture.root,
			['operation', 'show', fixture.operation.id, '--include-output'],
			owner,
		)
		assertOperationCliActive(owner)
		expect(included.code, included.stderr).toBe(0)
		expect(included.stdout).toContain('Output stdout[1]: safe captured producer result')
		expect(included.stdout).not.toContain('unchanged')
		expect(await readFile(fixture.filePath)).toEqual(storedBytes)
	},
)

operationControlTest(
	'actual operation show keeps JSON output private by default',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const execution = (await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).find(
			(row) => row.metadata.gateKind !== 'verification',
		)
		if (!execution) throw new Error('Native producer Execution is missing.')
		assertOperationCliActive(owner)
		const chunk = {
			id: randomUUID(),
			changeId: fixture.operation.changeId,
			executionId: execution.id,
			stream: 'stdout' as const,
			sequence: '1',
			payload: 'safe captured producer result',
			encodedBytes: Buffer.byteLength('safe captured producer result'),
			createdAt: new Date().toISOString(),
		}
		assertOperationCliActive(owner)
		await fixture.store.appendOutputChunk(chunk)
		const storedBytes = await readFile(fixture.filePath)
		assertOperationCliActive(owner)
		const projection = await runCli(fixture.root, ['operation', 'show', fixture.operation.id, '--json'], owner)
		assertOperationCliActive(owner)
		expect(projection.code, projection.stderr).toBe(0)
		const json = JSON.parse(projection.stdout) as Record<string, unknown>
		expect(json).toHaveProperty('outputChunks', 1)
		expect(json).not.toHaveProperty('output')
		expect(projection.stdout).not.toContain('safe captured producer result')
		expect(projection.stdout).not.toContain('unchanged')
		expect(await readFile(fixture.filePath)).toEqual(storedBytes)
	},
)

operationControlTest(
	'actual operation show includes opted-in JSON output bodies',
	{ gate: true, canonicalProjectIdentity: true },
	async (fixture, owner) => {
		assertOperationCliActive(owner)
		const execution = (await fixture.store.readOperationRecords(executionSchema, fixture.operation.id)).find(
			(row) => row.metadata.gateKind !== 'verification',
		)
		if (!execution) throw new Error('Native producer Execution is missing.')
		assertOperationCliActive(owner)
		const chunk = {
			id: randomUUID(),
			changeId: fixture.operation.changeId,
			executionId: execution.id,
			stream: 'stdout' as const,
			sequence: '1',
			payload: 'safe captured producer result',
			encodedBytes: Buffer.byteLength('safe captured producer result'),
			createdAt: new Date().toISOString(),
		}
		assertOperationCliActive(owner)
		await fixture.store.appendOutputChunk(chunk)
		const storedBytes = await readFile(fixture.filePath)
		assertOperationCliActive(owner)
		const includedJson = await runCli(
			fixture.root,
			['operation', 'show', fixture.operation.id, '--include-output', '--json'],
			owner,
		)
		assertOperationCliActive(owner)
		expect(includedJson.code, includedJson.stderr).toBe(0)
		expect(JSON.parse(includedJson.stdout)).toMatchObject({
			output: [expect.objectContaining({ payload: 'safe captured producer result', stream: 'stdout' })],
		})
		expect(includedJson.stdout).not.toContain('unchanged')
		expect(await readFile(fixture.filePath)).toEqual(storedBytes)
	},
)
