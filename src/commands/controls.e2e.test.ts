import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { parseConfigJson } from '../config/index.ts'
import {
	attemptSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	type OperationRecord,
} from '../storages/models.ts'
import { getStorage, storagePathFromConfig } from '../storages/registry.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { prepareCli, type PreparedCli } from '../test-utils/prepared-cli.ts'
import { admitWorkflowChange, workflowReceipt } from '../test-utils/workflow-store-fixture.ts'
import { requestShipping } from '../work/shipping.ts'

const entry = path.resolve(import.meta.dirname, '../main.ts')
const cliModule = path.resolve(import.meta.dirname, '../cli.ts')
const repoConfig = parseConfigJson(
	JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	'CLI control E2E config',
)

type CliOwner = { lifetime: FixtureLifetime; children: PreparedCli[] }

async function runCli(
	cwd: string,
	args: string[],
	owner?: CliOwner,
): Promise<{ code: number | null; stdout: string; stderr: string }> {
	owner?.lifetime.assertActive()
	const controller = new AbortController()
	const signal = owner?.lifetime.signal
	const abort = () => controller.abort()
	signal?.addEventListener('abort', abort, { once: true })
	if (signal?.aborted) controller.abort()
	const child = prepareCli({
		commandModule: pathToFileURL(cliModule),
		entry: pathToFileURL(entry),
		argv: args,
		cwd,
		env: process.env,
		signal: controller.signal,
	})
	if (owner) {
		owner.children.push(child)
		owner.lifetime.retain(child.ready)
		owner.lifetime.retain(child.result)
	}
	let timedOut = false
	const deadline = setTimeout(() => {
		timedOut = true
		controller.abort()
	}, 4_500)
	try {
		await child.ready
		owner?.lifetime.assertActive()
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
				{ cause: error },
			)
		throw error
	} finally {
		clearTimeout(deadline)
		signal?.removeEventListener('abort', abort)
	}
}

async function withRepo<T>(fn: (root: string, storePath: string) => Promise<T>): Promise<T> {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? '/tmp', 'trowel-cli-control-'))
	try {
		await writeFile(path.join(root, 'package.json'), '{"type":"module"}')
		await mkdir(path.join(root, '.trowel'), { recursive: true })
		await writeFile(path.join(root, '.trowel/config.json'), JSON.stringify(repoConfig))
		const storePath = storagePathFromConfig(repoConfig.storage, root)
		const store = await getStorage(repoConfig.storage, root, root, true)
		await store.close()
		return await fn(root, storePath)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
}

async function withForeignIdentityRepo<T>(fn: (root: string, storePath: string) => Promise<T>): Promise<T> {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? '/tmp', 'trowel-cli-foreign-identity-'))
	try {
		await writeFile(path.join(root, 'package.json'), '{"type":"module"}')
		await mkdir(path.join(root, '.trowel'), { recursive: true })
		await writeFile(path.join(root, '.trowel/config.json'), JSON.stringify(repoConfig))
		const storePath = storagePathFromConfig(repoConfig.storage, root)
		const store = await getStorage(repoConfig.storage, root, 'foreign-project-identity', true)
		await store.close()
		return await fn(root, storePath)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
}

async function assertRepoReadbackUnchanged(root: string, storePath: string, args: string[], message: RegExp) {
	const before = await readFile(storePath)
	const store = await getStorage(repoConfig.storage, root, root)
	const receiptsBefore = await store.readHistory(receiptSchema)
	await store.close()
	const result = await runCli(root, args)
	expect(result.code).toBe(1)
	expect(result.stderr).toMatch(message)
	const after = await readFile(storePath)
	const readback = await getStorage(repoConfig.storage, root, root)
	expect(await readback.readHistory(receiptSchema)).toEqual(receiptsBefore)
	await readback.close()
	expect(after).toEqual(before)
	return result
}

test('actual populated Operation projection omits private bodies and remains read-only with runner claim held', async () => {
	await withRepo(async (root, storePath) => {
		const store = await getStorage(repoConfig.storage, root, root)
		try {
			const { change, slice } = await admitWorkflowChange(store)
			const now = new Date().toISOString()
			const sentinel = 'private-operation-prompt-sentinel'
			const operation: OperationRecord = {
				id: '10000000-0000-4000-8000-000000000002',
				changeId: change.id,
				revisionId: change.activeRevisionId!,
				kind: 'sliceImplement',
				sliceIds: [slice.id],
				expectedVersion: '1',
				sourceRef: 'refs/heads/change-1',
				destinationRef: 'refs/heads/main',
				expectedSource: 'source-sha',
				expectedBase: 'base-sha',
				desiredControl: 'running',
				status: 'pending',
				attemptCount: '1',
				metadata: { privatePrompt: sentinel, providerToken: 'private-operation-token-sentinel' },
				updatedAt: now,
			}
			await store.admitOperation(operation, {
				...workflowReceipt(change.id, 'operation-admitted'),
				operationId: operation.id,
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
			})
			const executionId = '10000000-0000-4000-8000-000000000003'
			const attemptId = '10000000-0000-4000-8000-000000000004'
			const resourceId = '10000000-0000-4000-8000-000000000005'
			await store.insertImmutable(attemptSchema, {
				id: attemptId,
				changeId: change.id,
				operationId: operation.id,
				ordinal: '1',
				budget: '2',
				consumedAt: now,
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
			})
			await store.insertImmutable(executionSchema, {
				id: executionId,
				changeId: change.id,
				operationId: operation.id,
				revisionId: operation.revisionId,
				attempt: '1',
				harness: { name: 'claude', env: { TOKEN: 'private-harness-token-sentinel' } },
				instructions: sentinel,
				contextSnapshot: { prompt: sentinel, credentials: 'private-context-secret-sentinel' },
				startedAt: now,
				stoppedAt: null,
				outcome: null,
				metadata: {},
			})
			await store.admitResource(
				{
					id: resourceId,
					changeId: change.id,
					operationId: operation.id,
					executionId,
					kind: 'worktree',
					path: path.join(root, '.trowel/worktrees/changes/1/operations/2'),
					branch: 'change-1',
					ownerInvocationId: '10000000-0000-4000-8000-000000000006',
					state: 'held',
					inventory: [],
					metadata: {
						privateDetails: sentinel,
						claim: {
							resourceId,
							invocationId: '10000000-0000-4000-8000-000000000006',
							privatePrompt: sentinel,
						},
					},
					updatedAt: now,
				},
				{
					...workflowReceipt(change.id, 'resource-admitted'),
					operationId: operation.id,
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
				},
			)
			const capturedOutput = 'private-captured-output-sentinel'
			await store.appendOutputChunk({
				id: '10000000-0000-4000-8000-000000000007',
				changeId: change.id,
				executionId,
				stream: 'stdout',
				sequence: '1',
				payload: capturedOutput,
				encodedBytes: Buffer.byteLength(capturedOutput, 'utf8'),
				createdAt: now,
			})
			const before = await readFile(storePath)
			await store.withRunnerLock(async () => {
				const listed = await runCli(root, ['operation', 'list', change.id, '--json'])
				expect(listed.code).toBe(0)
				expect(listed.stderr).toBe('')
				expect(JSON.parse(listed.stdout)).toContainEqual(
					expect.objectContaining({ id: operation.id, changeId: change.id, status: operation.status }),
				)
				const shown = await runCli(root, ['operation', 'show', operation.id, '--json'])
				expect(shown.code).toBe(0)
				expect(shown.stderr).toBe('')
				const projection = JSON.parse(shown.stdout)
				expect(projection.operation).toMatchObject({
					id: operation.id,
					changeId: change.id,
					revisionId: operation.revisionId,
					status: operation.status,
					desiredControl: operation.desiredControl,
				})
				expect(projection.operation).not.toHaveProperty('metadata')
				expect(projection.executions).toEqual([
					expect.objectContaining({ id: executionId, operationId: operation.id, attempt: '1' }),
				])
				expect(projection.executions[0]).not.toHaveProperty('instructions')
				expect(projection.executions[0]).not.toHaveProperty('contextSnapshot')
				expect(projection.executions[0].harness).toEqual({ name: 'claude' })
				expect(projection.executions[0].harness).not.toHaveProperty('env')
				expect(projection.resources).toEqual([
					expect.objectContaining({
						id: resourceId,
						operationId: operation.id,
						state: 'held',
						path: expect.any(String),
					}),
				])
				expect(projection.resources[0]).not.toHaveProperty('metadata')
				expect(projection.attempts).toEqual([
					expect.objectContaining({ id: attemptId, operationId: operation.id, ordinal: '1', budget: '2' }),
				])
				expect(projection.gates).toEqual([])
				expect(projection.output).toBeUndefined()
				expect(projection.outputChunks).toBe(1)
				expect(shown.stdout).not.toContain(sentinel)
				expect(shown.stdout).not.toContain('private-operation-token-sentinel')
				expect(shown.stdout).not.toContain('private-harness-token-sentinel')
				expect(shown.stdout).not.toContain('private-context-secret-sentinel')
				expect(shown.stdout).not.toContain(capturedOutput)
				const requestedOutput = await runCli(root, [
					'operation',
					'show',
					operation.id,
					'--json',
					'--include-output',
				])
				expect(requestedOutput.code).toBe(0)
				expect(JSON.parse(requestedOutput.stdout).output).toEqual([
					expect.objectContaining({ id: '10000000-0000-4000-8000-000000000007', payload: capturedOutput }),
				])
				expect(await readFile(storePath)).toEqual(before)
			})
			const reopened = await getStorage(repoConfig.storage, root, root)
			try {
				expect(await reopened.readHistory(receiptSchema)).toEqual(await store.readHistory(receiptSchema))
				expect(await reopened.read(operationSchema, operation.id)).toEqual(operation)
			} finally {
				await reopened.close()
			}
		} finally {
			await store.close()
		}
	})
})

test('actual CLI refuses an existing foreign-identity store without changing its marker or bytes', async () => {
	await withForeignIdentityRepo(async (root, storePath) => {
		const before = await readFile(storePath)
		const result = await runCli(root, ['operation', 'list', '--json'])
		expect(result.code).toBe(1)
		expect(result.stdout).toBe('')
		expect(result.stderr).toContain('belongs to a different project identity')
		expect(result.stderr).toContain('no automatic import or reset is allowed')
		expect(await readFile(storePath)).toEqual(before)
	})
})

async function prepareShippingFixture(owner: CliOwner, seedActive: boolean) {
	const { lifetime, children } = owner
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? '/tmp', 'trowel-cli-shipping-'))
	const stores: Array<Awaited<ReturnType<typeof getStorage>>> = []
	lifetime.cleanup(async () => {
		await Promise.all(children.map((child) => child.result))
		for (const { child } of children) {
			expect(child.exitCode !== null || child.signalCode !== null).toBe(true)
			expect(child.stdout!.readableEnded).toBe(true)
			expect(child.stderr!.readableEnded).toBe(true)
		}
		for (const store of stores) await store.close()
		await rm(root, { recursive: true, force: true })
	})
	const openStore = async (initialize = false) => {
		lifetime.assertActive()
		const store = await getStorage(repoConfig.storage, root, root, initialize)
		stores.push(store)
		return store
	}
	await writeFile(path.join(root, 'package.json'), '{"type":"module"}')
	await mkdir(path.join(root, '.trowel'), { recursive: true })
	await writeFile(path.join(root, '.trowel/config.json'), JSON.stringify(repoConfig))
	const storePath = storagePathFromConfig(repoConfig.storage, root)
	const store = await openStore(true)
	const requestId = '10000000-0000-4000-8000-000000000021'
	const { change } = await admitWorkflowChange(store)
	lifetime.assertActive()
	if (seedActive) await requestShipping({ store, changeId: change.id, requestId })
	await store.close()
	const readback = async () => {
		const store = await openStore()
		try {
			return {
				request: await store.read(shippingRequestSchema, requestId),
				requests: await store.list(shippingRequestSchema),
				receipts: await store.readHistory(receiptSchema),
				operations: await store.list(operationSchema),
				executions: await store.list(executionSchema),
			}
		} finally {
			await store.close()
		}
	}
	return { root, storePath, change, requestId, readback, cli: (args: string[]) => runCli(root, args, owner) }
}

function shippingContract(
	name: string,
	seedActive: boolean,
	body: (fixture: Awaited<ReturnType<typeof prepareShippingFixture>>) => Promise<void>,
) {
	describe(name, () => {
		const lifetime = new FixtureLifetime()
		let fixture: Awaited<ReturnType<typeof prepareShippingFixture>>
		beforeEach(async (context) => {
			await lifetime.begin(context.signal)
			await lifetime.run(async () => {
				const started = performance.now()
				fixture = await prepareShippingFixture({ lifetime, children: [] }, seedActive)
				expect(
					performance.now() - started,
					'shipping prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			})
		})
		afterEach(() => lifetime.drain())
		test(name, () => lifetime.run(() => body(fixture)))
	})
}

shippingContract(
	'actual shipping request and exact replay persist one durable intent without a runner',
	false,
	async (f) => {
		const { change, requestId, storePath, cli, readback } = f
		const requestArgs = ['shipping', 'request', change.id, '--request', requestId]
		const request = await cli(requestArgs)
		expect(request.code).toBe(0)
		expect(request.stderr).toBe('')
		expect(request.stdout).toContain(`Ship request ${requestId}: active; no runner or publication was started.`)
		const afterRequest = await readFile(storePath)
		const saved = await readback()
		expect(saved.request).toMatchObject({ id: requestId, changeId: change.id, state: 'active' })
		expect(saved.requests).toEqual([saved.request])
		expect(saved.receipts.filter((row) => row.kind === 'shipping-requested')).toHaveLength(1)
		expect(saved.operations).toEqual([])
		expect(saved.executions).toEqual([])
		expect((await cli(requestArgs)).code).toBe(0)
		expect(await readFile(storePath)).toEqual(afterRequest)
		expect(await readback()).toEqual(saved)
	},
)

shippingContract(
	'actual shipping list and show read exact active intent without changing JSON or receipts',
	true,
	async (f) => {
		const { change, requestId, storePath, cli, readback } = f
		const before = await readFile(storePath)
		const saved = await readback()
		expect(saved.request).toMatchObject({ id: requestId, changeId: change.id, state: 'active' })
		expect(saved.requests).toEqual([saved.request])
		const list = await cli(['shipping', 'list', change.id, '--json'])
		expect(list.code).toBe(0)
		expect(list.stderr).toBe('')
		expect(JSON.parse(list.stdout)).toMatchObject([{ id: requestId, state: 'active' }])
		expect(JSON.parse(list.stdout)).toEqual(saved.requests)
		expect(await readFile(storePath)).toEqual(before)
		expect(await readback()).toEqual(saved)
		const show = await cli(['shipping', 'show', change.id, requestId, '--json'])
		expect(show.code).toBe(0)
		expect(show.stderr).toBe('')
		expect(JSON.parse(show.stdout)).toMatchObject({ request: { id: requestId, state: 'active' } })
		expect(JSON.parse(show.stdout).request).toEqual(saved.request)
		expect(await readFile(storePath)).toEqual(before)
		expect(await readback()).toEqual(saved)
		expect(saved.operations).toEqual([])
		expect(saved.executions).toEqual([])
	},
)

shippingContract('actual shipping cancel and exact replay persist one control without a runner', true, async (f) => {
	const { change, requestId, storePath, cli, readback } = f
	const saved = await readback()
	expect(saved.request).toMatchObject({ id: requestId, changeId: change.id, state: 'active' })
	const receipts = saved.receipts
	const controlId = '10000000-0000-4000-8000-000000000022'
	const cancelArgs = ['shipping', 'cancel', change.id, requestId, '--control', controlId]
	expect((await cli(cancelArgs)).code).toBe(0)
	const afterCancel = await readFile(storePath)
	const cancelled = await readback()
	expect(cancelled.receipts).toHaveLength(receipts.length + 1)
	expect(cancelled.receipts.filter((row) => row.id !== controlId)).toEqual(receipts)
	expect(cancelled.receipts.find((row) => row.id === controlId)).toMatchObject({
		id: controlId,
		changeId: change.id,
		kind: 'shipping-cancelled',
		payload: { requestId },
	})
	expect((await cli(cancelArgs)).code).toBe(0)
	expect(await readFile(storePath)).toEqual(afterCancel)
	const replay = await readback()
	expect(replay).toEqual(cancelled)
	expect(replay.receipts).toHaveLength(receipts.length + 1)
	expect(replay.requests).toMatchObject([{ id: requestId, state: 'cancelled' }])
	expect(replay.requests).toEqual([replay.request])
	expect(replay.operations).toEqual([])
	expect(replay.executions).toEqual([])
})

test('actual malformed revision proposal and missing proposal refuse with exact readback and zero Repo changes', async () => {
	await withRepo(async (root, storePath) => {
		const store = await getStorage(repoConfig.storage, root, root)
		await admitWorkflowChange(store)
		await store.close()
		await assertRepoReadbackUnchanged(
			root,
			storePath,
			['revision', 'propose', '1', 'null', '--request', '10000000-0000-4000-8000-000000000031'],
			/Invalid proposal input/,
		)
		const missingId = '10000000-0000-4000-8000-000000000099'
		await assertRepoReadbackUnchanged(
			root,
			storePath,
			['revision', 'show', '1', missingId, '--json'],
			new RegExp(missingId),
		)
	})
})
