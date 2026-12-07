import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, expect, test } from 'vitest'

import { runChangeCreate } from '../commands/change-create.ts'
import { shippingRequestSchema, sliceSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { readChangeLifecycle } from './lifecycle.ts'

let store: WorkflowStore
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		const fixture = await setupTestRepoWithBare({ prefix: 'trowel-lifecycle-scope-' })
		lifetime.cleanup(async () => {
			await store?.close()
			await fixture.cleanup()
		})
		await mkdir(path.join(fixture.work, '.trowel'))
		await writeFile(
			path.join(fixture.work, '.trowel/config.json'),
			JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
		)
		store = await WorkflowStore.open({
			filePath: path.join(fixture.work, '.trowel/workflow.json'),
			projectRoot: fixture.work,
			projectId: fixture.work,
			initialize: true,
		})
		await runChangeCreate(
			{ projectRoot: fixture.work, store, git: createRepoGit(fixture.work), stdout: () => {} },
			JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Ship', body: 'Approved contract' },
				slices: [{ title: 'Slice', body: 'Approved Slice', readyForAgent: true, blockedBy: [] }],
			}),
		)
	})
})
afterEach(() => lifetime.drain())

test('initial current Work scope is actionable without manufacturing shipping intent or accepting raw closed flags', async () => {
	const before = await readFile(store.identity.filePath)
	expect(await readChangeLifecycle(store, '1')).toMatchObject({
		state: 'open',
		acceptedSliceIds: [],
		actionableSliceIds: ['2'],
		holds: [],
	})
	expect(await store.list(shippingRequestSchema)).toEqual([])
	expect(await readFile(store.identity.filePath)).toEqual(before)
	const slice = (await store.read(sliceSchema, '2'))!
	await store.appendReceiptAndTransition(
		sliceSchema,
		slice.id,
		slice,
		{
			id: randomUUID(),
			changeId: '1',
			operationId: null,
			kind: 'fixture-unbacked-close',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: new Date().toISOString(),
		},
		(s) => ({ ...s, closedAt: new Date().toISOString() }),
	)
	expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'open', acceptedSliceIds: [] })
})
