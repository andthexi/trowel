import { mkdtemp, mkdir, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { Repo } from 'equipped/orm'
import { JsonAdapter } from 'equipped/orm/adapters/json'
import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { admitWorkflowChange, workflowReceipt } from '../test-utils/workflow-store-fixture.ts'
import { createWorkflowStore, workflowStorePath } from './implementations/json/index.ts'
import {
	assessmentSchema,
	attemptSchema,
	candidateSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	failureEpisodeSchema,
	feedbackSchema,
	findingSchema,
	gateSchema,
	grantSchema,
	grillSchema,
	laneSchema,
	operationSchema,
	proposalSchema,
	pullRequestSchema,
	receiptSchema,
	replySchema,
	resourceSchema,
	revisionSchema,
	shippingRequestSchema,
	sliceSchema,
	storageSchemas,
} from './models.ts'
import { WorkflowStore } from './workflow-store.ts'

const lifetime = new FixtureLifetime()
beforeEach((context) => lifetime.begin(context.signal))
afterEach(() => lifetime.drain())

const timestamp = '2026-11-24T00:00:00.000Z'
async function fixture(): Promise<{ root: string; storePath: string }> {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-workflow-store-'))
	lifetime.cleanup(() => rm(root, { recursive: true, force: true }))
	const storePath = path.join(root, 'nested', 'workflow.db')
	await mkdir(path.dirname(storePath), { recursive: true })
	return { root, storePath }
}
async function storeFixture() {
	const { root, storePath } = await fixture()
	const store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: root,
		projectId: 'project-1',
		initialize: true,
	})
	lifetime.cleanup(() => store.close())
	return { root, storePath, store }
}
const changeRecord = (id: string, overrides: Record<string, unknown> = {}) => ({
	id,
	title: `Change ${id}`,
	body: 'change contract',
	targetBranch: 'main',
	changeBranch: null,
	createdAt: timestamp,
	closedAt: null,
	activeRevisionId: null,
	materialization: {},
	...overrides,
})
const sliceRecord = (id: string, overrides: Record<string, unknown> = {}) => ({
	id,
	changeId: '1',
	title: `Slice ${id}`,
	body: 'slice contract',
	blockedBy: [],
	readyForAgent: true,
	sliceBranch: null,
	createdAt: timestamp,
	closedAt: null,
	implementedAt: null,
	auditedAt: null,
	materialization: {},
	...overrides,
})

test('runtime family records create, read and reopen through typed immutable/projection admission', () =>
	lifetime.run(async () => {
		const { root, storePath, store } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const id = () => randomUUID()
		const revisionId = id()
		const operationId = id()
		const candidateId = id()
		const executionId = id()
		const lane = {
			id: '1',
			title: 'Lane',
			targetBranch: 'main',
			branch: 'lane/topic',
			worktreePath: root,
			createdAt: timestamp,
			closedAt: null,
			mergedAt: null,
			metadata: {},
		}
		const grill = {
			id: id(),
			initialRequest: 'Add feature',
			acceptedOutcome: 'create-change',
			resumeDisposition: 'accepted' as const,
			materializedChangeId: '1',
			createdAt: timestamp,
			updatedAt: timestamp,
			snapshot: { answer: true },
		}
		const revision = {
			id: revisionId,
			changeId: '1',
			revision: '1',
			parentRevisionId: null,
			contract: { title: 'Change 1' },
			blockerGraph: {},
			approvedAt: timestamp,
			approvedBy: 'human',
		}
		const proposal = {
			id: id(),
			changeId: '1',
			expectedRevisionId: revisionId,
			diff: 'diff',
			digest: 'sha256',
			impact: { sliceIds: ['2'] },
			existingWorkDisposition: 'preserve',
			decision: 'approved' as const,
			createdAt: timestamp,
			decidedAt: timestamp,
		}
		const operation = {
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'implement',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: 'refs/heads/topic',
			destinationRef: 'refs/heads/main',
			expectedSource: 'sha1',
			expectedBase: 'sha0',
			desiredControl: 'running' as const,
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: timestamp,
		}
		const resource = {
			id: id(),
			changeId: '1',
			operationId,
			executionId: null,
			kind: 'worktree',
			path: root,
			branch: 'lane/topic',
			ownerInvocationId: id(),
			state: 'reserved' as const,
			inventory: ['src'],
			metadata: {},
			updatedAt: timestamp,
		}
		const execution = {
			id: executionId,
			changeId: '1',
			operationId,
			revisionId,
			attempt: '1',
			harness: { type: 'codex' },
			instructions: 'snapshot',
			contextSnapshot: {},
			startedAt: timestamp,
			stoppedAt: null,
			outcome: null,
			metadata: {},
		}
		const attempt = {
			id: id(),
			changeId: '1',
			operationId,
			ordinal: '1',
			budget: '0',
			consumedAt: timestamp,
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
		}
		const episode = {
			id: id(),
			changeId: '1',
			operationId,
			kind: 'recovery' as const,
			used: '0',
			limit: '0',
			open: true,
			createdAt: timestamp,
			closedAt: null,
		}
		const grant = {
			id: id(),
			changeId: '1',
			operationId,
			episodeId: episode.id,
			kind: 'retry' as const,
			count: '0',
			grantedBy: 'human',
			createdAt: timestamp,
		}
		const candidate = {
			id: candidateId,
			changeId: '1',
			operationId,
			revisionId,
			sourceSha: 'sha1',
			baseSha: 'sha0',
			treeSha: 'tree1',
			assembledTreeSha: null,
			createdAt: timestamp,
			evidenceRefs: [],
		}
		const gate = {
			id: id(),
			changeId: '1',
			candidateId,
			step: 'implement',
			policy: ['pnpm test'],
			status: 'passed' as const,
			commands: [{ command: 'pnpm test', exitCode: 0 }],
			sourceKey: 'source',
			baseSha: 'sha0',
			inputKey: 'input',
			createdAt: timestamp,
		}
		const assessment = {
			id: id(),
			changeId: '1',
			operationId,
			candidateId,
			role: 'audit' as const,
			report: { result: 'pass' },
			sourceKey: 'source',
			createdAt: timestamp,
		}
		const finding = {
			id: id(),
			changeId: '1',
			operationId,
			feedbackId: null,
			version: 'v1',
			disposition: 'verified',
			verificationRefs: ['gate'],
			createdAt: timestamp,
		}
		const feedback = {
			id: id(),
			changeId: '1',
			providerRepo: 'o/r',
			pullRequest: '1',
			kind: 'comment',
			externalId: 'comment-1',
			version: 'v1',
			state: 'open',
			content: 'Please fix',
			updatedAt: timestamp,
			processedAt: null,
		}
		const reply = {
			id: id(),
			changeId: '1',
			findingId: finding.id,
			providerRepo: 'o/r',
			pullRequest: '1',
			externalId: 'reply-1',
			contentDigest: 'sha256',
			createdAt: timestamp,
		}
		const pullRequest = {
			id: id(),
			changeId: '1',
			sliceId: '2',
			providerRepo: 'o/r',
			number: '1',
			sourceBranch: 'topic',
			destinationBranch: 'main',
			draft: true,
			state: 'open',
			observedHead: 'sha1',
			observedBase: 'sha0',
			updatedAt: timestamp,
		}
		const receipt = {
			id: id(),
			changeId: '1',
			operationId,
			kind: 'candidate-admitted',
			sourceId: 'sha1',
			baseId: 'sha0',
			payload: { candidateId },
			createdAt: timestamp,
		}
		const decision = {
			id: id(),
			changeId: '1',
			kind: 'approve',
			checkpointId: id(),
			digest: 'sha256',
			disposition: 'approved',
			decidedBy: 'human',
			createdAt: timestamp,
		}
		const shipping = {
			id: id(),
			changeId: '1',
			revisionId,
			scope: { sliceIds: ['2'] },
			state: 'active' as const,
			createdAt: timestamp,
			updatedAt: timestamp,
		}
		const output = {
			id: id(),
			changeId: '1',
			executionId,
			stream: 'stderr' as const,
			sequence: '1',
			payload: 'warning',
			encodedBytes: 7,
			createdAt: timestamp,
		}
		await store.insertLane(lane)
		await store.insertGrill(grill)
		await store.insertImmutable(revisionSchema, revision)
		await store.admitChange(changeRecord('1', { activeRevisionId: revisionId }), {
			id: id(),
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.insertImmutable(proposalSchema, proposal)
		await store.admitOperation(operation, {
			id: id(),
			changeId: '1',
			operationId,
			kind: 'operation-admitted',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {},
			createdAt: timestamp,
		})
		await store.admitResource(resource, {
			id: id(),
			changeId: '1',
			operationId,
			kind: 'resource-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.insertImmutable(executionSchema, execution)
		await store.insertImmutable(attemptSchema, attempt)
		await store.admitFailureEpisode(episode, {
			id: id(),
			changeId: episode.changeId,
			operationId: episode.operationId,
			kind: 'episode-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.insertImmutable(grantSchema, grant)
		await store.insertImmutable(candidateSchema, candidate)
		await store.insertImmutable(gateSchema, gate)
		await store.insertImmutable(assessmentSchema, assessment)
		await store.insertFinding(finding)
		await store.insertImmutable(feedbackSchema, feedback)
		await store.insertImmutable(replySchema, reply)
		await store.insertProjection(pullRequestSchema, pullRequest)
		await store.insertImmutable(receiptSchema, receipt)
		await store.insertImmutable(decisionSchema, decision)
		await store.insertShippingRequest(shipping)
		await store.appendOutputChunk(output)
		await store.close()
		const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
		expect(await reopened.read(laneSchema, lane.id)).toEqual(lane)
		expect(await reopened.read(grillSchema, grill.id)).toEqual(grill)
		expect(await reopened.read(revisionSchema, revision.id)).toEqual(revision)
		expect(await reopened.read(proposalSchema, proposal.id)).toEqual(proposal)
		expect(await reopened.read(operationSchema, operation.id)).toEqual(operation)
		expect(await reopened.read(resourceSchema, resource.id)).toEqual(resource)
		expect(await reopened.read(executionSchema, execution.id)).toEqual(execution)
		expect(await reopened.read(attemptSchema, attempt.id)).toEqual(attempt)
		expect(await reopened.read(failureEpisodeSchema, episode.id)).toEqual(episode)
		expect(await reopened.read(grantSchema, grant.id)).toEqual(grant)
		expect(await reopened.read(candidateSchema, candidate.id)).toEqual(candidate)
		expect(await reopened.read(gateSchema, gate.id)).toEqual(gate)
		expect(await reopened.read(assessmentSchema, assessment.id)).toEqual(assessment)
		expect(await reopened.read(findingSchema, finding.id)).toEqual(finding)
		expect(await reopened.read(feedbackSchema, feedback.id)).toEqual(feedback)
		expect(await reopened.read(replySchema, reply.id)).toEqual(reply)
		expect(await reopened.read(pullRequestSchema, pullRequest.id)).toEqual(pullRequest)
		expect(await reopened.read(receiptSchema, receipt.id)).toEqual(receipt)
		expect(await reopened.read(decisionSchema, decision.id)).toEqual(decision)
		expect(await reopened.read(shippingRequestSchema, shipping.id)).toEqual(shipping)
		expect(await reopened.readOutputChunks(executionId)).toEqual([output])
		await reopened.close()
	}))

test('public read-only opening does not create absent parent directories', () =>
	lifetime.run(async () => {
		const { root } = await fixture()
		const missingPath = path.join(root, 'not-created', 'store.json')
		await expect(
			createWorkflowStore({ type: 'json', path: 'not-created/store.json' }, root, 'project-1'),
		).rejects.toMatchObject({
			code: 'ENOENT',
		})
		await expect(stat(path.dirname(missingPath))).rejects.toMatchObject({ code: 'ENOENT' })
	}))

test('missing-store reads do not initialize records or create the data JSON', () =>
	lifetime.run(async () => {
		const { root, storePath } = await fixture()
		const store = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
		try {
			await expect(store.readMarker()).rejects.toMatchObject({ code: 'not-initialized' })
			expect((await readdir(path.dirname(storePath))).sort()).toContain('workflow.db.transaction-lock')
			await expect(stat(storePath)).rejects.toMatchObject({ code: 'ENOENT' })
		} finally {
			await store.close()
		}
	}))

test('fresh store initializes and reopen preserves identity; foreign identity and corrupt JSON refuse', () =>
	lifetime.run(async () => {
		const fresh = await storeFixture()
		expect(await fresh.store.readMarker()).toMatchObject({
			projectId: 'project-1',
			nextEntityId: '1',
			nextLaneId: '1',
		})
		await fresh.store.close()
		const reopened = await WorkflowStore.open({
			filePath: fresh.storePath,
			projectRoot: fresh.root,
			projectId: 'project-1',
		})
		await reopened.close()
		await expect(
			WorkflowStore.open({ filePath: fresh.storePath, projectRoot: fresh.root, projectId: 'different' }),
		).rejects.toMatchObject({ code: 'foreign-store' })
		const corrupt = await fixture()
		await writeFile(corrupt.storePath, '{broken', 'utf8')
		await expect(
			WorkflowStore.open({
				filePath: corrupt.storePath,
				projectRoot: corrupt.root,
				projectId: 'project-1',
				initialize: true,
			}),
		).rejects.toThrow()
	}))

test('session rollback restores file and reverses projection with appended receipt', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		await store.admitChange(changeRecord('1'), {
			id: '10000000-0000-4000-8000-000000000095',
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.insertInitialSlice(sliceRecord('2'))
		const bytes = await readFile(storePath, 'utf8')
		await expect(
			store.appendReceiptAndTransition(
				sliceSchema,
				'2',
				{ readyForAgent: true },
				{
					id: '10000000-0000-4000-8000-000000000011',
					changeId: '1',
					operationId: null,
					kind: 'uncertain',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: timestamp,
				},
				() => {
					throw new Error('session rollback')
				},
			),
		).rejects.toThrow('session rollback')
		expect(await readFile(storePath, 'utf8')).toBe(bytes)
		expect(await store.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true })
		expect(await store.read(receiptSchema, '10000000-0000-4000-8000-000000000011')).toBeNull()
	}))

test('malformed persisted fields fail read admission through workflow schemas', () =>
	lifetime.run(async () => {
		const { root, storePath } = await fixture()
		const adapter = JsonAdapter.create({ filePath: storePath })
		const repo = Repo.from(adapter)
			.resolve((name: string) => ({ table: name }))
			.build()
		try {
			await adapter.connect()
			await repo.on(storageSchemas[0]).one().create({
				id: 'singleton',
				formatVersion: 1,
				projectRoot: root,
				projectId: 'project-1',
				nextEntityId: '1',
				nextLaneId: '1',
				createdAt: timestamp,
			})
			await repo.on(changeSchema).one().create(changeRecord('1'))
		} finally {
			await adapter.disconnect()
		}
		const persisted = JSON.parse(await readFile(storePath, 'utf8')) as Record<
			string,
			Record<string, Record<string, unknown>>
		>
		const validRecord = persisted.trowelChange['1']!
		delete persisted.trowelChange['1']
		persisted.trowelChange['01'] = { ...validRecord, id: '01' }
		await writeFile(storePath, JSON.stringify(persisted), 'utf8')
		const malformedBytes = await readFile(storePath, 'utf8')
		await expect(
			WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' }),
		).rejects.toMatchObject({
			code: 'invalid-record',
		})
		expect(await readFile(storePath, 'utf8')).toBe(malformedBytes)
	}))

test('workflow record key rules reject unknown persisted fields through schema admission', () =>
	lifetime.run(async () => {
		const { root, storePath, store } = await storeFixture()
		await store.admitChange(changeRecord('1'), {
			id: '10000000-0000-4000-8000-000000000170',
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.close()
		const persisted = JSON.parse(await readFile(storePath, 'utf8')) as Record<
			string,
			Record<string, Record<string, unknown>>
		>
		persisted.trowelChange['1'].invented = null
		await writeFile(storePath, JSON.stringify(persisted), 'utf8')
		await expect(
			WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' }),
		).rejects.toMatchObject({
			code: 'invalid-record',
		})
	}))

test('configured paths resolve against owning project root and keep absolute paths', () =>
	lifetime.run(async () => {
		const { root, storePath } = await fixture()
		const relative = await createWorkflowStore({ type: 'json', path: '.trowel/workflow.json' }, root, 'p2', true)
		expect(relative.identity.filePath).toBe(path.resolve(root, '.trowel/workflow.json'))
		await relative.close()
		const absolutePath = path.join(root, 'custom.data')
		const absolute = await createWorkflowStore({ type: 'json', path: absolutePath }, root, 'p3', true)
		expect(absolute.identity.filePath).toBe(absolutePath)
		await absolute.close()
		expect(workflowStorePath({ type: 'json', path: '/tmp/external.data' }, root)).toBe('/tmp/external.data')
		expect(storePath).toContain('workflow.db')
	}))

test('foreign top-level tables are rejected without modifying original bytes', () =>
	lifetime.run(async () => {
		const { root, storePath } = await fixture()
		const foreign = '{"foreign":{"row":{"id":"row","value":1}}}'
		await writeFile(storePath, foreign, 'utf8')
		await expect(
			WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true }),
		).rejects.toMatchObject({ code: 'foreign-store' })
		expect(await readFile(storePath, 'utf8')).toBe(foreign)
	}))

test('foreign empty schema metadata is rejected without changing file bytes', () =>
	lifetime.run(async () => {
		const { root, storePath } = await fixture()
		const foreign = JSON.stringify({ __tables: { unrelated: { pk: 'id', fields: { id: { type: 'string' } } } } })
		await writeFile(storePath, foreign, 'utf8')
		await expect(
			WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true }),
		).rejects.toMatchObject({ code: 'foreign-store' })
		expect(await readFile(storePath, 'utf8')).toBe(foreign)
	}))

test('a marker table under the wrong key is rejected before initialization', () =>
	lifetime.run(async () => {
		const { root, storePath } = await fixture()
		const wrongMarker = JSON.stringify({ trowelStore: { other: { id: 'other' } } })
		await writeFile(storePath, wrongMarker, 'utf8')
		await expect(
			WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1', initialize: true }),
		).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await readFile(storePath, 'utf8')).toBe(wrongMarker)
	}))

async function prepareStoreChild(source: string, args: string[], root?: string) {
	const { spawn } = await import('node:child_process')
	const child = spawn(process.execPath, ['--input-type=module', '-e', source, ...args], {
		cwd: process.cwd(),
		...(root ? { env: { ...process.env, TMPDIR: root } } : {}),
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	let stdout = '',
		stderr = '',
		markReady!: () => void,
		rejectReady!: (error: Error) => void
	const ready = new Promise<void>((resolve, reject) => {
		markReady = resolve
		rejectReady = reject
	})
	child.stdout.setEncoding('utf8').on('data', (chunk: string) => {
		stdout += chunk
		if (stdout.startsWith('READY\n')) markReady()
	})
	child.stderr.setEncoding('utf8').on('data', (chunk: string) => {
		stderr += chunk
	})
	const stop = () => {
		if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL')
	}
	lifetime.signal.addEventListener('abort', stop, { once: true })
	const closed = new Promise<string>((resolve, reject) => {
		child.once('error', (error) => {
			rejectReady(error)
			reject(error)
		})
		child.once('close', (code) => {
			if (code !== 0 || !stdout.startsWith('READY\n')) {
				const error = new Error(`Store subprocess failed (${code}): ${stderr}`)
				rejectReady(error)
				reject(error)
			} else resolve(stdout.slice('READY\n'.length))
		})
	}).finally(() => lifetime.signal.removeEventListener('abort', stop))
	void closed.catch(() => undefined)
	lifetime.cleanup(async () => {
		stop()
		await closed.catch(() => undefined)
	})
	await ready
	return {
		run: () => {
			child.stdin.end('run\n')
			return closed
		},
	}
}

describe('cooperating subprocess readiness and allocation', () => {
	async function* exercise() {
		const { root, storePath, store } = await storeFixture()
		await store.close()
		yield 'initialized shared JSON fixture'
		const source = `import { WorkflowStore } from './src/storages/workflow-store.ts'; const [filePath, projectRoot] = process.argv.slice(1); const store = await WorkflowStore.open({ filePath, projectRoot, projectId: 'project-1' }); process.stdout.write('READY\\n'); for await (const _ of process.stdin) break; const ids = []; for (let i = 0; i < 20; i++) ids.push(await store.allocateEntityId()); await store.close(); console.log(JSON.stringify(ids));`
		const children = await Promise.all([
			prepareStoreChild(source, [storePath, root]),
			prepareStoreChild(source, [storePath, root]),
		])
		yield 'two real subprocess imports and current store opens'
		const outputs = await Promise.all(children.map((child) => child.run()))
		const allocated = outputs
			.flatMap((output) => JSON.parse(output) as string[])
			.sort((left, right) => Number(left) - Number(right))
		expect(allocated).toEqual(Array.from({ length: 40 }, (_, index) => String(index + 1)))
		const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
		expect((await reopened.readMarker()).nextEntityId).toBe('41')
		await reopened.close()
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (let phase = 0; phase < 2; phase++)
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now(),
					result = await phases.next()
				expect(result.done).toBe(false)
				expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
					5000,
				)
			}),
		)
	test('cooperating subprocess sessions allocate distinct contiguous IDs in one store', () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

test('output workload retains every bounded chunk and reports actual file size', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const startedAt = performance.now()
		const executionId = randomUUID()
		const expected = Array.from({ length: 64 }, (_, index) => ({
			id: randomUUID(),
			changeId: '1',
			executionId,
			stream: 'stdout' as const,
			sequence: String(index + 1),
			payload: `chunk-${index + 1}:` + 'x'.repeat(256),
			encodedBytes: Buffer.byteLength(`chunk-${index + 1}:` + 'x'.repeat(256)),
			createdAt: timestamp,
		}))
		for (const chunk of expected) await store.appendOutputChunk(chunk)
		const actual = await store.readOutputChunks(executionId)
		const elapsedMs = performance.now() - startedAt
		const fileBytes = (await stat(storePath)).size
		expect(actual).toEqual(expected)
		expect(fileBytes).toBeGreaterThan(expected.reduce((total, chunk) => total + chunk.encodedBytes, 0))
		expect(elapsedMs).toBeGreaterThan(0)
		expect(fileBytes).toBeGreaterThan(expected.reduce((total, chunk) => total + chunk.encodedBytes, 0))
		process.stdout.write(
			`[workflow-output-workload] chunks=${actual.length} payloadBytes=${actual.reduce((total, chunk) => total + chunk.encodedBytes, 0)} fileBytes=${fileBytes} elapsedMs=${elapsedMs.toFixed(1)}\n`,
		)
	}))

test('failed adapter publication preserves prior bytes and publishes neither receipt nor projection', () =>
	lifetime.run(async () => {
		const { root, storePath, store } = await storeFixture()
		await store.admitChange(changeRecord('1'), {
			id: '10000000-0000-4000-8000-000000000090',
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.insertInitialSlice(sliceRecord('2'))
		const before = await readFile(storePath)
		const directoryMode = (await stat(path.dirname(storePath))).mode & 0o777
		await import('node:fs/promises').then(({ chmod }) => chmod(path.dirname(storePath), 0o555))
		let failure: unknown
		try {
			await store.appendReceiptAndTransition(
				sliceSchema,
				'2',
				{ readyForAgent: true },
				{
					id: '10000000-0000-4000-8000-000000000091',
					changeId: '1',
					operationId: null,
					kind: 'write-failure-probe',
					sourceId: null,
					baseId: null,
					payload: {},
					createdAt: timestamp,
				},
				(current) => ({ ...current, readyForAgent: false }),
			)
		} catch (error) {
			failure = error
		} finally {
			await import('node:fs/promises').then(({ chmod }) => chmod(path.dirname(storePath), directoryMode))
		}
		expect(failure).toMatchObject({ code: 'EACCES' })
		expect(await readFile(storePath)).toEqual(before)
		await store.close()
		const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
		expect(await reopened.read(sliceSchema, '2')).toMatchObject({ readyForAgent: true })
		expect(await reopened.read(receiptSchema, '10000000-0000-4000-8000-000000000091')).toBeNull()
		await reopened.close()
	}))

describe('linked subprocess output readiness and concurrent writes', () => {
	async function* exercise() {
		const { root, storePath, store } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const changeId = '1'
		await store.admitChange(changeRecord(changeId), {
			id: randomUUID(),
			changeId,
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		const revisionId = '10000000-0000-4000-8000-000000000092'
		await store.insertImmutable(revisionSchema, {
			id: revisionId,
			changeId,
			revision: '1',
			parentRevisionId: null,
			contract: {},
			blockerGraph: {},
			approvedAt: timestamp,
			approvedBy: 'human',
		})
		const operationId = randomUUID()
		await store.admitOperation(
			{
				id: operationId,
				changeId,
				revisionId,
				kind: 'parallel-output',
				sliceIds: [],
				expectedVersion: '1',
				sourceRef: null,
				destinationRef: null,
				expectedSource: null,
				expectedBase: null,
				desiredControl: 'running',
				status: 'pending',
				attemptCount: '0',
				metadata: {},
				updatedAt: timestamp,
			},
			{
				id: randomUUID(),
				changeId,
				operationId,
				kind: 'operation-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		)
		await store.close()
		yield 'initialized shared execution JSON fixture'
		const startedAt = performance.now()
		const source = `import { randomUUID } from 'node:crypto'; import { WorkflowStore } from './src/storages/workflow-store.ts'; const [filePath, projectRoot, operationId, changeId, worker] = process.argv.slice(1); const store = await WorkflowStore.open({ filePath, projectRoot, projectId: 'project-1' }); process.stdout.write('READY\\n'); for await (const _ of process.stdin) break; const executionId = randomUUID(); const entityId = await store.allocateEntityId(); await store.insertImmutable((await import('./src/storages/models.ts')).executionSchema, { id: executionId, changeId, operationId, revisionId: '10000000-0000-4000-8000-000000000092', attempt: '1', harness: { type: 'fixture' }, instructions: 'parallel-output', contextSnapshot: {}, startedAt: '2026-11-24T00:00:00.000Z', stoppedAt: null, outcome: null, metadata: {} }); await store.insertImmutable((await import('./src/storages/models.ts')).receiptSchema, { id: randomUUID(), changeId, operationId, kind: 'parallel-output-counter', sourceId: null, baseId: null, payload: { worker, entityId, executionId }, createdAt: '2026-11-24T00:00:00.000Z' }); for (const stream of ['stdout', 'stderr']) for (let i = 1; i <= 8; i++) { const payload = worker + ':' + stream + ':' + i + ':λ🙂' + 'x'.repeat(96); await store.appendOutputChunk({ id: randomUUID(), changeId, executionId, stream, sequence: String(i), payload, encodedBytes: Buffer.byteLength(payload), createdAt: '2026-11-24T00:00:00.000Z' }); } await store.close(); console.log(JSON.stringify({ worker, entityId, executionId }));`
		const children = await Promise.all(
			['A', 'B'].map((worker) =>
				prepareStoreChild(source, [storePath, root, operationId, changeId, worker], root),
			),
		)
		yield 'two real subprocess imports and current store opens'
		const workers = await Promise.all(
			children.map(
				async (child) =>
					JSON.parse(await child.run()) as { worker: string; entityId: string; executionId: string },
			),
		)
		const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
		const view = await reopened.readOperationView(operationId)
		const chunks = workers.flatMap(
			(worker) => view?.output.filter((chunk) => chunk.executionId === worker.executionId) ?? [],
		)
		const counts = workers.map(
			(worker) => chunks.filter((chunk) => chunk.executionId === worker.executionId).length,
		)
		const entityIds = workers.map((worker) => worker.entityId).sort((a, b) => Number(a) - Number(b))
		const receipts = view?.receipts.filter((receipt) => receipt.kind === 'parallel-output-counter') ?? []
		const payloadBytes = chunks.reduce((total, chunk) => total + chunk.encodedBytes, 0)
		const fileBytes = (await stat(storePath)).size
		const elapsedMs = performance.now() - startedAt
		expect(workers.map((worker) => worker.worker).sort()).toEqual(['A', 'B'])
		expect(entityIds).toEqual(['1', '2'])
		expect(counts).toEqual([16, 16])
		expect(
			chunks.every(
				(chunk) => chunk.payload.includes('λ🙂') && chunk.encodedBytes === Buffer.byteLength(chunk.payload),
			),
		).toBe(true)
		expect(receipts.map((receipt) => receipt.payload.entityId).sort((a, b) => Number(a) - Number(b))).toEqual([
			'1',
			'2',
		])
		expect((await reopened.readMarker()).nextEntityId).toBe('3')
		process.stdout.write(
			`[workflow-parallel-output] children=${workers.length} chunks=${chunks.length} receipts=${receipts.length} payloadBytes=${payloadBytes} fileBytes=${fileBytes} elapsedMs=${elapsedMs.toFixed(1)}\n`,
		)
		await reopened.close()
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (let phase = 0; phase < 2; phase++)
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now(),
					result = await phases.next()
				expect(result.done).toBe(false)
				expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
					5000,
				)
			}),
		)
	test('two child processes preserve linked execution output, receipts and allocated counter values', () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

test('stored reads reject malformed nested typed fields instead of silently accepting them', () =>
	lifetime.run(async () => {
		const { root, storePath, store } = await storeFixture()
		await store.admitChange(changeRecord('1'), {
			id: '10000000-0000-4000-8000-000000000102',
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: timestamp,
		})
		await store.insertInitialSlice(sliceRecord('2'))
		await store.close()
		const persisted = JSON.parse(await readFile(storePath, 'utf8')) as Record<
			string,
			Record<string, Record<string, unknown>>
		>
		persisted.trowelSlice['2'].blockedBy = ['1', 42]
		await writeFile(storePath, JSON.stringify(persisted), 'utf8')
		await expect(
			WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' }),
		).rejects.toMatchObject({
			code: 'invalid-record',
		})
	}))

test('receipt-kind queries reopen current JSON and reject malformed selected records', () =>
	lifetime.run(async () => {
		const { store, root, storePath } = await storeFixture()
		const first = workflowReceipt('1', 'selected'),
			other = workflowReceipt('1', 'other'),
			last = workflowReceipt('1', 'selected')
		await store.insertImmutable(receiptSchema, first)
		await store.insertImmutable(receiptSchema, other)
		await store.close()
		const reopened = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 'project-1' })
		lifetime.cleanup(() => reopened.close())
		expect(await reopened.readReceiptKinds(['selected'])).toEqual([first])
		await reopened.withSession(async () => {
			await reopened.insertImmutable(receiptSchema, last)
			expect(await reopened.readReceiptKinds(['selected'])).toEqual([first, last])
		})
		await expect(
			reopened.withSession(async () => {
				await reopened.insertImmutable(receiptSchema, workflowReceipt('1', 'selected'))
				throw new Error('rollback selected receipt')
			}),
		).rejects.toThrow('rollback selected receipt')
		expect(await reopened.readReceiptKinds(['selected'])).toEqual([first, last])
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelReceipt[first.id].createdAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(reopened.readReceiptKinds(['selected'])).rejects.toThrow()
	}))

test('native id selection reloads current records and retains duplicate and malformed selected evidence', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const selected = workflowReceipt('1', 'selected-id')
		await store.insertImmutable(receiptSchema, selected)
		expect(await store.readRecordsById(receiptSchema, selected.id)).toEqual([selected])
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelReceipt['duplicate-key'] = { ...persisted.trowelReceipt[selected.id] }
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readRecordsById(receiptSchema, selected.id)).toEqual([selected, selected])
		persisted.trowelReceipt[selected.id].createdAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(store.readRecordsById(receiptSchema, selected.id)).rejects.toThrow()
	}))

test('Gate execution selection preserves exact multi-Gate history, duplicates and malformed current JSON', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const gateIds = [randomUUID(), randomUUID(), randomUUID()]
		const executions = gateIds.map((gateId) => ({
			id: randomUUID(),
			changeId: '1',
			operationId: randomUUID(),
			revisionId: randomUUID(),
			attempt: '1',
			harness: { name: 'native-query-contract' },
			instructions: 'Gate execution query contract',
			contextSnapshot: {},
			startedAt: timestamp,
			stoppedAt: null,
			outcome: null,
			metadata: { gateId },
		}))
		for (const execution of executions) await store.insertImmutable(executionSchema, execution)
		expect(await store.readGateExecutions([])).toEqual([])
		expect(await store.readGateExecutions(gateIds[0]!)).toEqual([executions[0]])
		expect(await store.readGateExecutions([gateIds[1]!, gateIds[0]!])).toEqual(executions.slice(0, 2))
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelExecution['duplicate-key'] = { ...persisted.trowelExecution[executions[0]!.id] }
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readGateExecutions(gateIds[0]!)).toEqual([executions[0], executions[0]])
		persisted.trowelExecution[executions[1]!.id].startedAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(store.readGateExecutions([gateIds[0]!, gateIds[1]!])).rejects.toMatchObject({
			code: 'invalid-record',
		})
	}))

test('resource queries reload selected kinds and states and reject malformed current ownership', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const resources = ['verification-gate', 'worktree'].map((kind) => ({
			id: randomUUID(),
			changeId: '1',
			operationId: randomUUID(),
			executionId: null,
			kind,
			path: storePath,
			branch: null,
			ownerInvocationId: null,
			state: 'held' as const,
			inventory: [],
			metadata: {},
			updatedAt: timestamp,
		}))
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelResource = Object.fromEntries(resources.map((resource) => [resource.id, resource]))
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readResourceKinds(['verification-gate'])).toEqual([resources[0]])
		expect(await store.readResourceStates(['held'])).toEqual(resources)
		expect(await store.readResourceKinds([])).toEqual([])
		persisted.trowelResource[resources[0]!.id].updatedAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(store.readResourceKinds(['verification-gate'])).rejects.toMatchObject({ code: 'invalid-record' })
		await expect(store.readResourceStates(['held'])).rejects.toMatchObject({ code: 'invalid-record' })
	}))

test.each(['invalid-state', null, 'missing'])(
	'unreleased Resource lookup refuses malformed %s instead of hiding current claims',
	(state) =>
		lifetime.run(async () => {
			const { store, storePath } = await storeFixture()
			const { randomUUID } = await import('node:crypto')
			const resources = ['reserved', 'active', 'held', 'released'].map((state) => ({
				id: randomUUID(),
				changeId: '1',
				operationId: randomUUID(),
				executionId: null,
				kind: 'worktree',
				path: storePath,
				branch: null,
				ownerInvocationId: null,
				state,
				inventory: [],
				metadata: {},
				updatedAt: timestamp,
			}))
			const persisted = JSON.parse(await readFile(storePath, 'utf8'))
			persisted.trowelResource = Object.fromEntries(resources.map((resource) => [resource.id, resource]))
			await writeFile(storePath, JSON.stringify(persisted))
			expect(await store.readUnreleasedResources()).toEqual(resources.slice(0, 3))
			persisted.trowelResource['duplicate-key'] = { ...resources[0] }
			await writeFile(storePath, JSON.stringify(persisted))
			expect(await store.readUnreleasedResources()).toEqual([...resources.slice(0, 3), resources[0]])
			persisted.trowelResource[resources[1]!.id].state = state
			if (state === 'missing') delete persisted.trowelResource[resources[1]!.id].state
			await writeFile(storePath, JSON.stringify(persisted))
			const before = await readFile(storePath)
			await expect(store.readUnreleasedResources()).rejects.toMatchObject({ code: 'invalid-record' })
			expect(await readFile(storePath)).toEqual(before)
		}),
)

test('Gate resource selection reloads both identity links and retains duplicate and malformed selected ownership', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const gateId = randomUUID(),
			executionId = randomUUID()
		const resources = [
			{ kind: 'verification-gate', metadata: { gateId, executionId: randomUUID() } },
			{ kind: 'verification-gate', metadata: { gateId: randomUUID(), executionId } },
			{ kind: 'verification-gate', metadata: { gateId: randomUUID(), executionId: randomUUID() } },
			{ kind: 'worktree', metadata: { gateId, executionId } },
		].map((links) => ({
			id: randomUUID(),
			changeId: '1',
			operationId: randomUUID(),
			executionId: null,
			path: storePath,
			branch: null,
			ownerInvocationId: null,
			state: 'held' as const,
			inventory: [],
			updatedAt: timestamp,
			...links,
		}))
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelResource = Object.fromEntries(resources.map((resource) => [resource.id, resource]))
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readGateResources(gateId)).toEqual([resources[0]])
		expect(await store.readGateResources(gateId, executionId)).toEqual(resources.slice(0, 2))
		persisted.trowelResource['duplicate-key'] = { ...persisted.trowelResource[resources[0]!.id] }
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readGateResources(gateId, executionId)).toEqual([resources[0], resources[1], resources[0]])
		persisted.trowelResource[resources[1]!.id].updatedAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(store.readGateResources(gateId, executionId)).rejects.toMatchObject({ code: 'invalid-record' })
	}))

test('Operation and Candidate queries retain current native order, duplicates and malformed selected JSON', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const operationId = randomUUID(),
			candidateId = randomUUID()
		const executions = [operationId, randomUUID(), operationId].map((owner, index) => ({
			id: randomUUID(),
			changeId: '1',
			operationId: owner,
			revisionId: randomUUID(),
			attempt: '1',
			harness: {},
			instructions: '',
			contextSnapshot: {},
			startedAt: timestamp,
			stoppedAt: null,
			outcome: null,
			metadata: { candidateId: index === 1 ? randomUUID() : candidateId },
		}))
		for (const execution of executions) await store.insertImmutable(executionSchema, execution)
		expect(await store.readOperationRecords(executionSchema, operationId)).toEqual([executions[0], executions[2]])
		expect(await store.readCandidateExecutions(candidateId)).toEqual([executions[0], executions[2]])
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelExecution['duplicate-key'] = { ...persisted.trowelExecution[executions[0]!.id] }
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readOperationRecords(executionSchema, operationId)).toEqual([
			executions[0],
			executions[2],
			executions[0],
		])
		expect(await store.readCandidateExecutions(candidateId)).toEqual([executions[0], executions[2], executions[0]])
		persisted.trowelExecution[executions[2]!.id].startedAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(store.readOperationRecords(executionSchema, operationId)).rejects.toMatchObject({
			code: 'invalid-record',
		})
		await expect(store.readCandidateExecutions(candidateId)).rejects.toMatchObject({ code: 'invalid-record' })
	}))

test('Candidate Gate selection preserves phases, requested foreign identity and malformed current duplicates', () =>
	lifetime.run(async () => {
		const { store, storePath } = await storeFixture()
		const { randomUUID } = await import('node:crypto')
		const candidateId = randomUUID()
		const gates = ['implement', 'repair', 'implement'].map((step, index) => ({
			id: randomUUID(),
			changeId: '1',
			candidateId: index === 2 ? randomUUID() : candidateId,
			step,
			policy: [],
			status: 'empty' as const,
			commands: [],
			sourceKey: 'source',
			baseSha: null,
			inputKey: 'input',
			createdAt: timestamp,
		}))
		for (const gate of gates) await store.insertImmutable(gateSchema, gate)
		expect(await store.readCandidateGates(candidateId)).toEqual(gates.slice(0, 2))
		expect(await store.readCandidateGates(candidateId, gates[2]!.id)).toEqual(gates)
		const persisted = JSON.parse(await readFile(storePath, 'utf8'))
		persisted.trowelGate['duplicate-key'] = { ...persisted.trowelGate[gates[0]!.id] }
		await writeFile(storePath, JSON.stringify(persisted))
		expect(await store.readCandidateGates(candidateId)).toEqual([gates[0], gates[1], gates[0]])
		persisted.trowelGate[gates[1]!.id].createdAt = 7
		await writeFile(storePath, JSON.stringify(persisted))
		await expect(store.readCandidateGates(candidateId)).rejects.toMatchObject({ code: 'invalid-record' })
	}))

test('json repository admission and receipt transition roll back together', () =>
	lifetime.run(async () => {
		const { store } = await storeFixture()
		const { change } = await admitWorkflowChange(store)
		const receipt = workflowReceipt(change.id, 'contract-title-changed')
		await expect(
			store.withSession(async () => {
				await store.appendReceiptAndTransition(changeSchema, change.id, change, receipt, (current) => ({
					...current,
					title: 'Uncommitted title',
				}))
				throw new Error('abort transaction')
			}),
		).rejects.toThrow('abort transaction')
		expect(await store.read(changeSchema, change.id)).toEqual(change)
		expect(await store.read(receiptSchema, receipt.id)).toBeNull()
		await store.appendReceiptAndTransition(changeSchema, change.id, change, receipt, (current) => ({
			...current,
			title: 'Committed title',
		}))
		expect(await store.read(changeSchema, change.id)).toEqual({ ...change, title: 'Committed title' })
		expect(await store.read(receiptSchema, receipt.id)).toEqual(receipt)
	}))
