import { randomUUID } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { beforeEach, expect, test } from 'vitest'

import {
	decisionSchema,
	failureEpisodeSchema,
	grantSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import type { OperationControlFixture } from '../test-utils/operation-control-fixtures.ts'
import { operationControlFixture } from '../test-utils/operation-control-test.ts'
import { runCandidateGates } from './gates.ts'
import { grantOperationAllowance } from './operations.ts'
import { readWriterClaim } from './ownership.ts'
import { ensureFailureEpisode } from './recovery.ts'

const native = operationControlFixture('recovery control native prerequisite', {})
let failed: Awaited<ReturnType<typeof failureFixture>>
beforeEach(async () => {
	const started = performance.now()
	failed = await native.run(failureFixture)
	expect(
		performance.now() - started,
		'Failed Gate/episode prerequisite exceeded original 5000ms',
	).toBeLessThanOrEqual(5_000)
})

async function failureFixture(f: OperationControlFixture) {
	const configPath = path.join(f.root, '.trowel', 'config.json')
	const config = JSON.parse(await readFile(configPath, 'utf8'))
	config.work.gate = ['exit 9']
	config.work.recovery = { maxAttempts: 2 }
	await writeFile(configPath, JSON.stringify(config))
	const gate = await runCandidateGates({
		store: f.store,
		projectRoot: f.root,
		workspace: f.gateContext.workspace,
		candidateId: f.candidate.id,
		attemptId: f.gateContext.attemptId,
		step: 'implement',
	})
	expect(gate.gate.status).toBe('failed')
	const episode = await ensureFailureEpisode({
		store: f.store,
		changeId: f.operation.changeId,
		operationId: f.operation.id,
		revisionId: f.operation.revisionId,
		kind: 'recovery',
		projectMaxAttempts: 0,
		failure: { kind: 'gate', id: gate.gate.id },
	})
	const checkpoint = (await f.store.readHistory(receiptSchema)).find(
		(row) => row.kind === 'failure-episode-opened' && row.payload.episodeId === episode.id,
	)!
	const operation = (await f.store.read(operationSchema, f.operation.id))!
	return {
		f,
		episode,
		checkpoint,
		operation,
		args: {
			store: f.store,
			changeId: operation.changeId,
			operationId: operation.id,
			episodeId: episode.id,
			expectedLimit: episode.limit,
			expectedOperation: operation,
			checkpointId: checkpoint.id,
			requestId: randomUUID(),
			decidedBy: 'human',
			mode: 'retry' as const,
		},
	}
}

test('retry authorizes exactly one current configured allowance and replays without dispatch or refund', async () => {
	const { f, args, episode, operation } = failed
	const result = await grantOperationAllowance(args)
	expect(result.status).toBe('granted')
	if (result.status !== 'granted') throw new Error('Expected grant')
	expect(result.episode.limit).toBe('2')
	expect(result.episode.used).toBe(episode.used)
	expect(await f.store.read(operationSchema, operation.id)).toEqual(operation)
	expect(await f.store.list(grantSchema)).toEqual([result.grant])
	expect(await f.store.readHistory(decisionSchema)).toEqual([result.decision])
	const bytes = await readFile(f.filePath)
	expect((await grantOperationAllowance(args)).replayed).toBe(true)
	expect(await readFile(f.filePath)).toEqual(bytes)
	await expect(grantOperationAllowance({ ...args, decidedBy: 'someone else' })).rejects.toThrow()
	expect(await readFile(f.filePath)).toEqual(bytes)
	expect((await f.store.read(failureEpisodeSchema, episode.id))?.used).toBe('0')
})

test('allowance authorization survives reopen and rejects a changed immutable Decision digest', async () => {
	const { f, args } = failed
	const result = await grantOperationAllowance(args)
	if (result.status !== 'granted') throw new Error('Expected grant')
	await f.store.close()
	const reopened = await WorkflowStore.open({ ...f.store.identity })
	try {
		const bytes = await readFile(f.filePath)
		expect((await grantOperationAllowance({ ...args, store: reopened })).replayed).toBe(true)
		expect(await readFile(f.filePath)).toEqual(bytes)
		const read = reopened.read.bind(reopened)
		reopened.read = (async (schema, id) => {
			const row = await read(schema, id)
			return schema === decisionSchema && id === result.decision.id
				? { ...result.decision, digest: 'different-digest' }
				: row
		}) as typeof reopened.read
		await expect(grantOperationAllowance({ ...args, store: reopened })).rejects.toThrow(/immutable authorization/)
		expect(await readFile(f.filePath)).toEqual(bytes)
	} finally {
		await reopened.close()
	}
})

test('a failed allowance receipt append rolls back Decision, Grant and episode limit together', async () => {
	const { f, args, episode } = failed
	const bytes = await readFile(f.filePath)
	const insert = f.store.insertImmutable.bind(f.store)
	f.store.insertImmutable = (async (schema, record) => {
		if (schema === receiptSchema && (record as { kind?: string }).kind === 'operation-allowance-granted')
			throw new Error('allowance append failure')
		return insert(schema, record)
	}) as typeof f.store.insertImmutable
	await expect(grantOperationAllowance(args)).rejects.toThrow('allowance append failure')
	expect(await readFile(f.filePath)).toEqual(bytes)
	expect(await f.store.read(failureEpisodeSchema, episode.id)).toEqual(episode)
	expect(await f.store.list(grantSchema)).toEqual([])
	expect(await f.store.readHistory(decisionSchema)).toEqual([])
})

test('zero configured allowance refuses active redo before creating any stop intent', async () => {
	const { f, args } = failed
	const resource = (await f.store.list(resourceSchema)).find((row) => row.id === f.resourceId)!
	await f.store.appendReceiptAndTransition(
		resourceSchema,
		resource.id,
		resource,
		{
			id: randomUUID(),
			changeId: '1',
			operationId: f.operation.id,
			kind: 'test-active-resource',
			sourceId: f.operation.expectedSource,
			baseId: f.operation.expectedBase,
			payload: {},
			createdAt: new Date().toISOString(),
		},
		(current) => ({ ...current, state: 'active' as const }),
	)
	const configPath = path.join(f.root, '.trowel', 'config.json')
	const config = JSON.parse(await readFile(configPath, 'utf8'))
	config.work.recovery.maxAttempts = 0
	await writeFile(configPath, JSON.stringify(config))
	const bytes = await readFile(f.filePath)
	await expect(grantOperationAllowance({ ...args, mode: 'redo' })).rejects.toThrow(/zero/)
	expect(await readFile(f.filePath)).toEqual(bytes)
})

test('active redo stop intent replays its exact request after reopen without writes or allowance', async () => {
	const { f, args } = failed
	const resource = (await f.store.read(resourceSchema, f.resourceId))!
	await f.store.appendReceiptAndTransition(
		resourceSchema,
		resource.id,
		resource,
		{
			id: randomUUID(),
			changeId: '1',
			operationId: f.operation.id,
			kind: 'test-active-resource',
			sourceId: f.operation.expectedSource,
			baseId: f.operation.expectedBase,
			payload: {},
			createdAt: new Date().toISOString(),
		},
		(current) => ({ ...current, state: 'active' as const }),
	)
	const request = { ...args, mode: 'redo' as const }
	const stopped = await grantOperationAllowance(request)
	expect(stopped.status).toBe('stopping')
	const bytes = await readFile(f.filePath)
	const replay = await grantOperationAllowance(request)
	expect(replay.replayed).toBe(true)
	expect(replay.operation).toEqual(stopped.operation)
	expect(await readFile(f.filePath)).toEqual(bytes)
	await f.store.close()
	const reopened = await WorkflowStore.open({ ...f.store.identity })
	try {
		expect((await grantOperationAllowance({ ...request, store: reopened })).replayed).toBe(true)
		for (const changed of [
			{ decidedBy: 'another actor' },
			{ mode: 'retry' as const },
			{ expectedLimit: '9' },
			{ expectedOperation: stopped.operation },
		])
			await expect(grantOperationAllowance({ ...request, ...changed, store: reopened })).rejects.toThrow()
		await expect(
			grantOperationAllowance({
				...request,
				store: reopened,
				requestId: randomUUID(),
				expectedOperation: stopped.operation,
			}),
		).rejects.toThrow()
		const read = reopened.read.bind(reopened)
		for (const changed of [
			{ sourceId: 'foreign-source' },
			{ payload: { ...stopped.receipt.payload, decidedBy: 'another actor' } },
			{ payload: { ...stopped.receipt.payload, extra: true } },
		]) {
			reopened.read = (async (schema, id) => {
				const row = await read(schema, id)
				return schema === receiptSchema && id === request.requestId ? { ...stopped.receipt, ...changed } : row
			}) as typeof reopened.read
			try {
				await expect(grantOperationAllowance({ ...request, store: reopened })).rejects.toThrow(
					/immutable intent/,
				)
			} finally {
				reopened.read = read
			}
		}
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(
			(await reopened.readHistory(receiptSchema)).filter((row) => row.kind === 'operation-redo-stop-requested'),
		).toHaveLength(1)
		expect(await reopened.list(grantSchema)).toEqual([])
		expect(await reopened.readHistory(decisionSchema)).toEqual([])
	} finally {
		await reopened.close()
	}
})

test('active redo Stop append failure rolls back the request and Operation control', async () => {
	const { f, args } = failed
	const resource = (await f.store.read(resourceSchema, f.resourceId))!
	await f.store.appendReceiptAndTransition(
		resourceSchema,
		resource.id,
		resource,
		{
			id: randomUUID(),
			changeId: '1',
			operationId: f.operation.id,
			kind: 'test-active-resource',
			sourceId: f.operation.expectedSource,
			baseId: f.operation.expectedBase,
			payload: {},
			createdAt: new Date().toISOString(),
		},
		(current) => ({ ...current, state: 'active' as const }),
	)
	const bytes = await readFile(f.filePath)
	const insert = f.store.insertImmutable.bind(f.store)
	f.store.insertImmutable = (async (schema, record) => {
		if (schema === receiptSchema && (record as { id: string }).id === args.requestId)
			throw new Error('redo Stop append failure')
		return insert(schema, record)
	}) as typeof f.store.insertImmutable
	try {
		await expect(grantOperationAllowance({ ...args, mode: 'redo' })).rejects.toThrow('redo Stop append failure')
	} finally {
		f.store.insertImmutable = insert
	}
	expect(await readFile(f.filePath)).toEqual(bytes)
	expect(await f.store.read(receiptSchema, args.requestId)).toBeNull()
	expect(await f.store.read(operationSchema, f.operation.id)).toEqual(args.expectedOperation)
})

test('plain retry adds allowance but never confirms or releases an unknown writer', async () => {
	const { f, args } = failed
	const resource = (await f.store.read(resourceSchema, f.resourceId))!
	const claim = readWriterClaim(resource)!
	const checkpointId = randomUUID()
	const unknown = await f.store.appendReceiptAndTransition(
		resourceSchema,
		resource.id,
		resource,
		{
			id: checkpointId,
			changeId: '1',
			operationId: f.operation.id,
			kind: 'execution-writer-unknown',
			sourceId: f.operation.expectedSource,
			baseId: f.operation.expectedBase,
			createdAt: new Date().toISOString(),
			payload: {
				resourceId: resource.id,
				executionId: claim.executionId,
				invocationId: claim.invocationId,
				revisionId: claim.revisionId,
				attemptId: claim.attemptId,
				workspacePath: resource.path,
				destinationKey: claim.destinationKey,
				previousClaim: claim,
			},
		},
		(current) => ({
			...current,
			state: 'held' as const,
			metadata: { ...current.metadata, claim: { ...claim, phase: 'unknown', checkpointId } },
		}),
	)
	const result = await grantOperationAllowance({ ...args, checkpointId })
	expect(result.status).toBe('granted')
	expect(await f.store.read(resourceSchema, resource.id)).toEqual(unknown)
	expect(readWriterClaim((await f.store.read(resourceSchema, resource.id))!)?.phase).toBe('unknown')
	expect(
		(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'human-stopped-writer-confirmed'),
	).toEqual([])
})

test('stale checkpoint, limit and zero configured allowance refuse without writes', async () => {
	const { f, args } = failed
	const bytes = await readFile(f.filePath)
	await expect(grantOperationAllowance({ ...args, checkpointId: randomUUID() })).rejects.toThrow()
	await expect(grantOperationAllowance({ ...args, expectedLimit: '9' })).rejects.toThrow()
	expect(await readFile(f.filePath)).toEqual(bytes)
	const configPath = path.join(f.root, '.trowel', 'config.json')
	const config = JSON.parse(await readFile(configPath, 'utf8'))
	config.work.recovery.maxAttempts = 0
	await writeFile(configPath, JSON.stringify(config))
	await expect(grantOperationAllowance(args)).rejects.toThrow(/zero/)
	expect(await readFile(f.filePath)).toEqual(bytes)
})
