import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { runChangeCreate } from '../commands/change-create.ts'
import {
	changeSchema,
	executionSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	type ChangeRecord,
	type PullRequestRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import type { DeliveryPr } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { prepareOwnedWorktree } from './execution.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { readLocalEffect, runLocalEffect } from './local-effects.ts'
import { createRevisionSnapshot } from './revisions.ts'
import { reserveSliceImplementation, runWorkflow } from './runner.ts'
import { cleanupWorkflowResources } from './terminal-resources.ts'
import { finishWorkflowAbort, requestWorkflowAbort, type WorkflowAbortRuntime } from './workflow-abort.ts'

let f: Awaited<ReturnType<typeof setupTestRepoWithBare>>, store: WorkflowStore
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		const fixture = await setupTestRepoWithBare({ prefix: 'trowel-s9-abort-' })
		f = fixture
		lifetime.cleanup(() => fixture.cleanup())
		await mkdir(path.join(f.work, '.trowel'))
		await writeFile(
			path.join(f.work, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				abort: { deleteBranch: 'never' },
			}),
		)
		store = await openOwnedStore({
			filePath: path.join(f.work, '.trowel/workflow.json'),
			projectRoot: f.work,
			projectId: f.work,
			initialize: true,
		})
		if (context.task.name.startsWith('Slice branch advancement ')) return
		await runChangeCreate(
			{ projectRoot: f.work, store, git: createRepoGit(f.work), stdout: () => {} },
			JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Abort', body: 'Approved contract' },
				slices: [{ title: 'Slice', body: 'Approved Slice', readyForAgent: true, blockedBy: [] }],
			}),
		)
	})
})
afterEach(() => lifetime.drain())

async function openOwnedStore(identity: Parameters<typeof WorkflowStore.open>[0]): Promise<WorkflowStore> {
	const opened = await WorkflowStore.open(identity)
	lifetime.cleanup(() => opened.close())
	return opened
}

async function admitHistoricalMaterializedSlice(): Promise<{ branch: string; base: string; slice: SliceRecord }> {
	const git = createRepoGit(f.work),
		base = await git.resolveRef('HEAD'),
		now = new Date().toISOString(),
		revisionId = randomUUID(),
		changeId = await store.allocateEntityId(),
		sliceId = await store.allocateEntityId(),
		branch = `change-${changeId}/slice-${sliceId}-slice`
	const change: ChangeRecord = {
		id: changeId,
		title: 'Abort',
		body: 'Approved contract',
		targetBranch: 'main',
		changeBranch: `change-${changeId}-abort`,
		createdAt: now,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: { state: 'complete', base, reservedSliceIds: [sliceId], revisionId },
	}
	const slice: SliceRecord = {
		id: sliceId,
		changeId,
		title: 'Slice',
		body: 'Approved Slice',
		blockedBy: [],
		readyForAgent: true,
		sliceBranch: branch,
		createdAt: now,
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		materialization: { state: 'reserved' },
	}
	expect(await store.list(changeSchema)).toEqual([])
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'historical-change-admitted',
		sourceId: base,
		baseId: base,
		payload: { change },
		createdAt: now,
	})
	await store.admitSlice(slice, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'historical-slice-admitted',
		sourceId: base,
		baseId: base,
		payload: { slice },
		createdAt: now,
	})
	const snapshot = createRevisionSnapshot(change, [slice])
	await store.insertImmutable(revisionSchema, {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: snapshot.contract,
		blockerGraph: snapshot.blockerGraph,
		approvedAt: now,
		approvedBy: 'explicit-historical-fixture-input',
	})
	for (const ref of [change.changeBranch!, branch]) {
		await git.createBranchRef(ref, base)
		await git.publishNewBranch(ref, base)
	}
	await git.checkout(change.changeBranch!)
	expect((await store.readChangeView(changeId))!.activeRevision).toMatchObject(snapshot)
	expect(await store.read(sliceSchema, sliceId)).toEqual(slice)
	expect(await git.resolveRef(`refs/heads/${branch}`)).toBe(base)
	expect(await git.readRemoteBranch(branch)).toBe(base)
	expect(await store.list(operationSchema)).toEqual([])
	return { branch, base, slice }
}

function runtime(overrides: Partial<WorkflowAbortRuntime> = {}): WorkflowAbortRuntime {
	return {
		store,
		mode: 'abort',
		interactive: true,
		stdout: () => {},
		confirm: async () => false,
		confirmExact: async () => true,
		provider: {
			readPr: async () => {
				throw new Error('No PR discovery authorized')
			},
		},
		closePr: async () => {
			throw new Error('No PR effect authorized')
		},
		...overrides,
	}
}

for (const boundary of ['runner-selection', 'slice-reservation', 'worktree-effect'] as const)
	test(`Abort after ${boundary} stops selected work before new effects`, () =>
		lifetime.run(async () => {
			const controls = await WorkflowStore.open(store.identity)
			lifetime.cleanup(() => controls.close())
			const git = createRepoGit(f.work),
				beforeRefs = await git.readRefInventory(),
				beforeTrees = await git.worktreeList()
			let persisted = false,
				dispatches = 0
			const abort = async () => {
				if (!persisted) {
					persisted = true
					await requestWorkflowAbort({ store: controls, changeId: '1', requestId: randomUUID() })
				}
			}
			if (boundary === 'runner-selection') {
				const list = store.list.bind(store),
					spy = vi.spyOn(store, 'list').mockImplementation(async (schema) => {
						const result = await list(schema)
						if (schema === pullRequestSchema) await abort()
						return result
					})
				try {
					await runWorkflow(
						{
							store,
							step: async () => {
								dispatches++
								return { progress: false, reasons: [] }
							},
							sleep: async () => {},
							stdout: () => {},
						},
						{ mode: 'work', changeId: '1' },
					)
				} finally {
					spy.mockRestore()
				}
				expect(dispatches).toBe(0)
				expect(await store.list(operationSchema)).toHaveLength(0)
			} else if (boundary === 'slice-reservation') {
				const session = store.withSession.bind(store),
					spy = vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
						const value = await session(fn)
						if ((value as { view?: unknown })?.view) await abort()
						return value
					})
				try {
					await expect(reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })).rejects.toThrow(
						/Abort requested/,
					)
				} finally {
					spy.mockRestore()
				}
				expect(await store.list(operationSchema)).toHaveLength(0)
			} else {
				const operation = await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })
				const afterReservationRefs = await git.readRefInventory(),
					afterReservationTrees = await git.worktreeList(),
					beforeOperationEffects = await store.readHistory(receiptSchema)
				await abort()
				await expect(prepareOwnedWorktree({ store, operation, copyToWorktree: [] })).rejects.toThrow(
					/Abort requested|changed|stopped/,
				)
				expect((await store.read(operationSchema, operation.id))?.desiredControl).toBe('stopping')
				if (boundary === 'worktree-effect') {
					expect(await git.readRefInventory()).toEqual(afterReservationRefs)
					expect(await git.worktreeList()).toEqual(afterReservationTrees)
					expect(
						(await store.readHistory(receiptSchema)).filter((row) => row.kind === 'local-effect-admitted'),
					).toEqual(beforeOperationEffects.filter((row) => row.kind === 'local-effect-admitted'))
				}
			}
			expect(persisted).toBe(true)
			if (boundary !== 'worktree-effect') {
				expect(await git.readRefInventory()).toEqual(beforeRefs)
				expect(await git.worktreeList()).toEqual(beforeTrees)
			}
			expect(await store.list(executionSchema)).toHaveLength(0)
			expect((await store.read(changeSchema, '1'))!.closedAt).toBeNull()
			await store.close()
			store = await openOwnedStore(store.identity)
			expect(
				(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'change-abort-requested'),
			).toHaveLength(1)
		}))

for (const kind of ['branch', 'worktree'] as const)
	test(`Abort after admitted local ${kind} effect records exact resource before terminal closure`, () =>
		lifetime.run(async () => {
			const controls = await WorkflowStore.open(store.identity)
			lifetime.cleanup(() => controls.close())
			const git = createRepoGit(f.work),
				abortId = randomUUID()
			let persisted = false
			const session = store.withSession.bind(store),
				spy = vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
					const value = await session(fn)
					if (!persisted && (value as { kind?: string })?.kind === 'local-effect-admitted') {
						persisted = true
						await requestWorkflowAbort({ store: controls, changeId: '1', requestId: abortId })
					}
					return value
				})
			let operation: Awaited<ReturnType<typeof reserveSliceImplementation>>
			try {
				if (kind === 'branch') {
					await expect(reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })).rejects.toThrow(
						/Abort requested|stopped/,
					)
					operation = (await store.list(operationSchema))[0]!
				} else {
					spy.mockRestore()
					operation = await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })
					const worktreeSpy = vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
						const value = await session(fn)
						if (!persisted && (value as { kind?: string })?.kind === 'local-effect-admitted') {
							persisted = true
							await requestWorkflowAbort({ store: controls, changeId: '1', requestId: abortId })
						}
						return value
					})
					try {
						await expect(prepareOwnedWorktree({ store, operation, copyToWorktree: [] })).rejects.toThrow()
					} finally {
						worktreeSpy.mockRestore()
					}
				}
			} finally {
				spy.mockRestore()
			}
			expect(persisted).toBe(true)
			const history = await store.readHistory(receiptSchema),
				effectAdmissions = history.filter(
					(r) =>
						r.kind === 'local-effect-admitted' &&
						r.operationId === operation!.id &&
						readLocalEffect(r.payload.effect).kind === `${kind}-create`,
				)
			expect(effectAdmissions).toHaveLength(1)
			const admitted = effectAdmissions[0]!,
				plan = history.find((row) => row.id === admitted.payload.planId)!
			expect(admitted).toBeDefined()
			expect(plan).toMatchObject({ changeId: '1', operationId: operation!.id })
			expect(
				history.filter((r) => r.kind === 'local-effect-completed' && r.payload.admissionId === admitted.id),
			).toHaveLength(1)
			expect(
				history.filter((r) => r.kind === 'local-effect-uncertain' && r.payload.admissionId === admitted.id),
			).toEqual([])
			expect(await store.list(executionSchema)).toHaveLength(0)
			await store.close()
			store = await openOwnedStore(store.identity)
			await finishWorkflowAbort(runtime(), '1', abortId)
			expect((await store.read(changeSchema, '1'))!.closedAt).not.toBeNull()
			if (kind === 'worktree') {
				const resource = (await store.list(resourceSchema)).find((r) => r.operationId === operation!.id)!
				expect(resource).toMatchObject({
					kind: 'workspace-preparation',
					executionId: null,
					metadata: { localEffectAdmissionId: admitted.id, cleanupRemoved: true },
				})
				expect(readLocalEffect(admitted.payload.effect)).toMatchObject({
					kind: 'worktree-create',
					path: resource.path,
					branch: resource.branch,
				})
				expect((await git.worktreeList()).some((w) => w.path === resource.path)).toBe(false)
			} else {
				expect(await git.resolveRef(operation!.sourceRef!)).toBe(operation!.expectedSource)
				expect(
					(await store.readHistory(receiptSchema)).filter(
						(r) => r.kind === 'local-effect-completed' && r.operationId === operation!.id,
					),
				).toHaveLength(1)
			}
		}))

test('in-flight admitted local effect holds Abort until exact completion without a second Git dispatch', (context) =>
	lifetime.run(async () => {
		const view = (await store.readChangeView('1'))!,
			git = createRepoGit(f.work),
			source = await git.resolveRef('HEAD'),
			id = randomUUID(),
			branch = `inflight-local-${id}`
		const operation = {
			id,
			changeId: '1',
			revisionId: view.activeRevision!.id,
			kind: 'sliceImplement',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: `refs/heads/${branch}`,
			destinationRef: null,
			expectedSource: source,
			expectedBase: source,
			desiredControl: 'running' as const,
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: new Date().toISOString(),
		}
		await store.admitOperation(operation, {
			id: randomUUID(),
			changeId: '1',
			operationId: id,
			kind: 'operation-admitted',
			sourceId: source,
			baseId: source,
			payload: {},
			createdAt: operation.updatedAt,
		})
		const plan = await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: '1',
			operationId: id,
			kind: 'fixture-local-branch-planned',
			sourceId: source,
			baseId: source,
			payload: { branch, operation },
			createdAt: operation.updatedAt,
		})
		let release!: () => void,
			started!: () => void,
			effects = 0
		const barrier = new Promise<void>((resolve) => {
				release = resolve
			}),
			entered = new Promise<void>((resolve) => {
				started = resolve
			})
		context.signal.addEventListener('abort', () => release(), { once: true })
		const effect = lifetime.retain(
			runLocalEffect({
				store,
				operation,
				plan,
				effect: { kind: 'branch-create', branch, expected: source, path: null },
				run: async () => {
					effects++
					started()
					await barrier
					await git.createBranchRef(branch, source)
					expect(await git.resolveRef(operation.sourceRef)).toBe(source)
				},
			}),
		)
		await Promise.race([
			entered,
			effect.then(() => {
				throw new Error('Effect ended before boundary')
			}),
		])
		const requestId = randomUUID()
		await requestWorkflowAbort({ store, changeId: '1', requestId })
		await expect(finishWorkflowAbort(runtime(), '1', requestId)).rejects.toThrow(
			'Local Git effect outcome unresolved',
		)
		expect((await store.read(changeSchema, '1'))!.closedAt).toBeNull()
		expect(await git.branchExists(branch)).toBe(false)
		release()
		await effect
		await finishWorkflowAbort(runtime(), '1', requestId)
		expect(effects).toBe(1)
		expect((await store.read(changeSchema, '1'))!.closedAt).not.toBeNull()
		expect(await git.resolveRef(operation.sourceRef)).toBe(source)
	}))

test('unknown admitted branch effect keeps Abort open after reopen without repeated Git or cleanup', () =>
	lifetime.run(async () => {
		const view = (await store.readChangeView('1'))!,
			git = createRepoGit(f.work),
			source = await git.resolveRef('HEAD'),
			id = randomUUID(),
			branch = `unknown-local-${id}`
		const operation = {
			id,
			changeId: '1',
			revisionId: view.activeRevision!.id,
			kind: 'sliceImplement',
			sliceIds: ['2'],
			expectedVersion: '1',
			sourceRef: `refs/heads/${branch}`,
			destinationRef: null,
			expectedSource: source,
			expectedBase: source,
			desiredControl: 'running' as const,
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: new Date().toISOString(),
		}
		await store.admitOperation(operation, {
			id: randomUUID(),
			changeId: '1',
			operationId: id,
			kind: 'operation-admitted',
			sourceId: source,
			baseId: source,
			payload: {},
			createdAt: operation.updatedAt,
		})
		const plan = await store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: '1',
			operationId: id,
			kind: 'fixture-local-branch-planned',
			sourceId: source,
			baseId: source,
			payload: { branch, operation },
			createdAt: operation.updatedAt,
		})
		let effects = 0
		const invoke = () =>
			runLocalEffect({
				store,
				operation,
				plan,
				effect: { kind: 'branch-create' as const, branch, expected: source, path: null },
				run: async () => {
					effects++
					await git.createBranchRef(branch, source)
					throw new Error('Local ref response lost')
				},
			})
		await expect(invoke()).rejects.toThrow('Local ref response lost')
		await store.close()
		store = await openOwnedStore(store.identity)
		const requestId = randomUUID()
		await requestWorkflowAbort({ store, changeId: '1', requestId })
		const bytes = await readFile(store.identity.filePath),
			refs = await git.readRefInventory()
		await expect(finishWorkflowAbort(runtime(), '1', requestId)).rejects.toThrow(
			'Local Git effect outcome unresolved',
		)
		await expect(invoke()).rejects.toThrow(/Abort requested|already admitted/)
		expect(effects).toBe(1)
		expect(await readFile(store.identity.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
		expect((await store.read(changeSchema, '1'))!.closedAt).toBeNull()
	}))

for (const boundary of ['final-check', 'admitted', 'lost-response'] as const)
	test(`Slice branch advancement ${boundary} Abort retains exact effect authority`, () =>
		lifetime.run(async () => {
			const original = await admitHistoricalMaterializedSlice(),
				view = (await store.readChangeView('1'))!,
				git = createRepoGit(f.work),
				branch = original.branch,
				controls = await openOwnedStore(store.identity)
			const advanced = (
				await exec('git', [
					'-C',
					f.work,
					'commit-tree',
					(await git.readCommit(original.base)).tree,
					'-p',
					original.base,
					'-m',
					'fixture accepted Change advance',
				])
			).stdout.trim()
			await git.pushExactWithLease({
				commit: advanced,
				expectedBase: original.base,
				destinationBranch: view.change.changeBranch!,
				worktreePath: f.work,
			})

			const requestId = randomUUID(),
				session = store.withSession.bind(store),
				check = store.assertChangeDispatchable.bind(store),
				insert = store.insertImmutable.bind(store)
			let aborted = false
			const abort = async () => {
				if (!aborted) {
					aborted = true
					await requestWorkflowAbort({ store: controls, changeId: '1', requestId })
				}
			}
			const checkSpy =
				boundary === 'final-check'
					? vi.spyOn(store, 'assertChangeDispatchable').mockImplementation(async (id) => {
							const value = await check(id)
							await abort()
							return value
						})
					: null
			const sessionSpy =
				boundary === 'admitted'
					? vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
							const value = await session(fn)
							if ((value as { kind?: string })?.kind === 'local-effect-admitted') await abort()
							return value
						})
					: null
			const insertSpy =
				boundary === 'lost-response'
					? vi.spyOn(store, 'insertImmutable').mockImplementation(async (schema, value) => {
							if (
								schema === receiptSchema &&
								(value as { kind?: string }).kind === 'local-effect-completed'
							)
								throw new Error('Slice ref completion receipt lost')
							return insert(schema, value)
						})
					: null
			try {
				await expect(reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })).rejects.toThrow()
			} finally {
				checkSpy?.mockRestore()
				sessionSpy?.mockRestore()
				insertSpy?.mockRestore()
			}
			expect(await git.resolveRef(`refs/heads/${branch}`)).toBe(
				boundary === 'final-check' ? original.base : advanced,
			)
			expect(await store.list(operationSchema)).toEqual([])
			expect(await store.list(executionSchema)).toEqual([])
			await store.close()
			store = await openOwnedStore(store.identity)
			if (boundary === 'lost-response') {
				await requestWorkflowAbort({ store, changeId: '1', requestId })
				const bytes = await readFile(store.identity.filePath)
				await expect(finishWorkflowAbort(runtime(), '1', requestId)).rejects.toThrow(
					'Local Git effect outcome unresolved',
				)
				await expect(reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })).rejects.toThrow()
				expect(await readFile(store.identity.filePath)).toEqual(bytes)
				expect((await store.read(changeSchema, '1'))!.closedAt).toBeNull()
			} else {
				await finishWorkflowAbort(runtime(), '1', requestId)
				expect((await store.read(changeSchema, '1'))!.closedAt).not.toBeNull()
				const bytes = await readFile(store.identity.filePath),
					refs = await git.readRefInventory()
				await expect(reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })).rejects.toThrow()
				expect(await readFile(store.identity.filePath)).toEqual(bytes)
				expect(await git.readRefInventory()).toEqual(refs)
			}
			expect(
				(await store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'local-effect-admitted' && row.payload.sliceId === '2',
				),
			).toHaveLength(boundary === 'final-check' ? 0 : 1)
		}))

for (const condition of ['clean', 'dirty', 'unowned', 'remote-mismatch', 'current-branch'] as const)
	test(`terminal materialized no-Resource ${condition} branch cleanup uses stored exact identities`, () =>
		lifetime.run(async () => {
			const operation = await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' }),
				view = (await store.readChangeView('1'))!,
				changeBranch = view.change.changeBranch!,
				git = createRepoGit(f.work),
				sliceBranch = view.slices[0]!.sliceBranch!,
				original = operation.expectedSource!
			expect(await store.list(resourceSchema)).toHaveLength(0)
			if (condition !== 'current-branch') await git.checkout(view.change.targetBranch)
			const configPath = path.join(f.work, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			config.abort.deleteBranch = 'always'
			await writeFile(configPath, JSON.stringify(config))
			let workspace: string | null = null
			if (condition === 'dirty') {
				workspace = path.join(f.work, '.trowel/worktrees/dirty-materialized')
				await git.worktreeAdd(workspace, sliceBranch)
				await writeFile(path.join(workspace, 'manual.txt'), 'owned manual bytes\n')
			}
			if (condition === 'unowned') {
				const data = JSON.parse(await readFile(store.identity.filePath, 'utf8'))
				for (const row of Object.values(data.trowelReceipt) as Array<{
					kind: string
					payload: { branch?: string }
				}>)
					if (row.kind === 'workflow-slice-branch-bound' && row.payload.branch === sliceBranch)
						row.kind = 'fixture-unproven-branch'
				await writeFile(store.identity.filePath, JSON.stringify(data))
			}
			if (condition === 'remote-mismatch') {
				const commit = await git.readCommit(original),
					advanced = (
						await exec('git', [
							'-C',
							f.work,
							'commit-tree',
							commit.tree,
							'-p',
							original,
							'-m',
							'fixture remote disagreement',
						])
					).stdout.trim()
				await git.pushExactWithLease({
					commit: advanced,
					expectedBase: original,
					destinationBranch: sliceBranch,
					worktreePath: f.work,
				})
			}
			const requestId = randomUUID(),
				refs = await git.readRefInventory()
			if (condition === 'current-branch') {
				await expect(finishWorkflowAbort(runtime(), '1', requestId)).rejects.toThrow('switch branches first')
				expect((await store.read(changeSchema, '1'))!.closedAt).toBeNull()
				expect(await git.readRefInventory()).toEqual(refs)
			} else {
				await finishWorkflowAbort(runtime(), '1', requestId)
				expect(await git.localBranchExists(changeBranch)).toBe(false)
				expect(await git.localBranchExists(sliceBranch)).toBe(condition !== 'clean')
				if (workspace)
					expect(await readFile(path.join(workspace, 'manual.txt'), 'utf8')).toBe('owned manual bytes\n')
			}
			expect(await git.localBranchExists(view.change.targetBranch)).toBe(true)
			expect(await git.readRemoteBranch(changeBranch)).not.toBeNull()
			expect(await git.readRemoteBranch(sliceBranch)).not.toBeNull()
			expect(await store.list(resourceSchema)).toHaveLength(0)
		}))

test('lazy terminal ownership survives permitted Operation and Slice lifecycle transitions and cleanup replay', () =>
	lifetime.run(async () => {
		const operation = await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' }),
			view = (await store.readChangeView('1'))!,
			slice = view.slices[0]!,
			git = createRepoGit(f.work),
			now = new Date().toISOString()
		await store.appendReceiptAndTransition(
			operationSchema,
			operation.id,
			operation,
			{
				id: randomUUID(),
				changeId: '1',
				operationId: operation.id,
				kind: 'fixture-lifecycle-observed',
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				payload: {},
				createdAt: now,
			},
			(current) => ({
				...current,
				status: 'completed',
				attemptCount: '1',
				metadata: { ...current.metadata, lifecycleObservation: 'completed' },
				updatedAt: now,
			}),
		)
		await store.appendReceiptAndTransition(
			sliceSchema,
			slice.id,
			slice,
			{
				id: randomUUID(),
				changeId: '1',
				operationId: null,
				kind: 'fixture-slice-lifecycle-observed',
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				payload: {},
				createdAt: now,
			},
			(current) => ({
				...current,
				implementedAt: now,
				auditedAt: now,
				closedAt: now,
				materialization: { ...current.materialization, lifecycleObservation: 'closed' },
			}),
		)
		await git.checkout(view.change.targetBranch)
		await setAbortBranchPolicy('always')
		const requestId = randomUUID()
		await finishWorkflowAbort(runtime(), '1', requestId)
		expect(await git.localBranchExists(slice.sliceBranch!)).toBe(false)
		expect(await git.readRemoteBranch(slice.sliceBranch!)).toBe(operation.expectedSource)
		expect(await git.localBranchExists(view.change.targetBranch)).toBe(true)
		expect((await store.read(operationSchema, operation.id))?.desiredControl).toBe('stopped')
		expect((await store.read(operationSchema, operation.id))?.expectedVersion).toBe(operation.expectedVersion)
		await store.close()
		store = await openOwnedStore(store.identity)
		const bytes = await readFile(store.identity.filePath),
			refs = await git.readRefInventory()
		await finishWorkflowAbort(runtime(), '1', requestId)
		expect(await readFile(store.identity.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
	}))

async function setAbortBranchPolicy(policy: 'always' | 'never'): Promise<void> {
	const configPath = path.join(f.work, '.trowel/config.json'),
		config = JSON.parse(await readFile(configPath, 'utf8'))
	config.abort.deleteBranch = policy
	await writeFile(configPath, JSON.stringify(config))
}

for (const defect of [
	'missing-binding',
	'binding-identity',
	'binding-source',
	'missing-plan',
	'malformed-plan',
	'plan-change',
	'plan-slice',
	'plan-revision',
	'missing-operation-admission',
	'missing-operation',
	'operation-source',
	'operation-version',
	'effect-operation',
	'completion-source',
	'missing-completion',
	'uncertain-effect',
	'publication-order',
	'competing-plan',
	'competing-binding',
	'current-slice-branch',
] as const)
	test(`lazy terminal ownership ${defect} preserves branch and tampered proof without repeated cleanup`, () =>
		lifetime.run(async () => {
			const operation = await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' }),
				view = (await store.readChangeView('1'))!,
				branch = view.slices[0]!.sliceBranch!,
				git = createRepoGit(f.work)
			await git.checkout(view.change.targetBranch)
			const requestId = randomUUID()
			await finishWorkflowAbort(runtime(), '1', requestId)
			await store.close()
			const data = JSON.parse(await readFile(store.identity.filePath, 'utf8')),
				receipts = data.trowelReceipt as Record<string, import('../storages/models.ts').ReceiptRecord>,
				rows = Object.values(receipts),
				plan = rows.find((row) => row.kind === 'workflow-slice-branch-planned')!,
				binding = rows.find((row) => row.kind === 'workflow-slice-branch-bound')!,
				admission = rows.find((row) => row.kind === 'local-effect-admitted' && row.payload.planId === plan.id)!,
				completion = rows.find(
					(row) => row.kind === 'local-effect-completed' && row.payload.admissionId === admission.id,
				)!,
				operationAdmission = rows.find(
					(row) => row.kind === 'operation-admitted' && row.operationId === operation.id,
				)!
			switch (defect) {
				case 'missing-binding':
					delete receipts[binding.id]
					break
				case 'binding-identity':
					binding.payload.sliceId = '99'
					break
				case 'binding-source':
					binding.sourceId = 'foreign-source'
					break
				case 'missing-plan':
					delete receipts[plan.id]
					break
				case 'malformed-plan':
					plan.payload.slice = {}
					break
				case 'plan-change':
					;(plan.payload.change as ChangeRecord).changeBranch = 'foreign-change'
					break
				case 'plan-slice':
					;(plan.payload.slice as SliceRecord).changeId = '99'
					break
				case 'plan-revision':
					;(plan.payload.revision as import('../storages/models.ts').RevisionRecord).approvedBy =
						'foreign-approval'
					break
				case 'missing-operation-admission':
					delete receipts[operationAdmission.id]
					break
				case 'missing-operation':
					delete data.trowelOperation[operation.id]
					break
				case 'operation-source':
					data.trowelOperation[operation.id].expectedSource = 'foreign-source'
					break
				case 'operation-version':
					data.trowelOperation[operation.id].expectedVersion = '2'
					break
				case 'effect-operation':
					admission.operationId = randomUUID()
					completion.operationId = admission.operationId
					break
				case 'completion-source':
					completion.sourceId = 'foreign-source'
					break
				case 'missing-completion':
					delete receipts[completion.id]
					break
				case 'uncertain-effect': {
					const id = randomUUID()
					receipts[id] = { ...completion, id, kind: 'local-effect-uncertain' }
					break
				}
				case 'publication-order': {
					delete receipts[plan.id]
					receipts[plan.id] = plan
					break
				}
				case 'competing-plan':
				case 'competing-binding': {
					const id = randomUUID()
					receipts[id] = { ...(defect === 'competing-plan' ? plan : binding), id }
					break
				}
				case 'current-slice-branch':
					data.trowelSlice['2'].sliceBranch = null
					break
			}
			await writeFile(store.identity.filePath, JSON.stringify(data))
			store = await openOwnedStore(store.identity)
			await setAbortBranchPolicy('always')
			const proof = await store.readReceiptPublicationHistory(),
				before = await readFile(store.identity.filePath),
				refs = await git.readRefInventory(),
				unsettled = defect === 'missing-completion' || defect === 'uncertain-effect'
			if (unsettled)
				await expect(cleanupWorkflowResources(runtime(), '1')).rejects.toThrow(
					'Local Git effect outcome unresolved',
				)
			else await cleanupWorkflowResources(runtime(), '1')
			expect(await git.localBranchExists(branch)).toBe(true)
			expect(await git.readRemoteBranch(branch)).toBe(operation.expectedSource)
			expect(await git.localBranchExists(view.change.targetBranch)).toBe(true)
			expect(
				(await store.readReceiptPublicationHistory()).filter((row) =>
					proof.some((saved) => saved.id === row.id),
				),
			).toEqual(proof)
			expect(
				(await store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'terminal-branch-removed' && row.payload.branch === branch,
				),
			).toEqual([])
			if (unsettled) {
				expect(await readFile(store.identity.filePath)).toEqual(before)
				expect(await git.readRefInventory()).toEqual(refs)
			}
			const replayBytes = await readFile(store.identity.filePath),
				replayRefs = await git.readRefInventory()
			if (unsettled)
				await expect(cleanupWorkflowResources(runtime(), '1')).rejects.toThrow(
					'Local Git effect outcome unresolved',
				)
			else await cleanupWorkflowResources(runtime(), '1')
			expect(await readFile(store.identity.filePath)).toEqual(replayBytes)
			expect(await git.readRefInventory()).toEqual(replayRefs)
		}))

test('Abort request works during native runner ownership, stops exact Change, and prevents new Work without closing it', () =>
	lifetime.run(async () => {
		const revisionId = (await store.readChangeView('1'))!.activeRevision!.id,
			operationId = randomUUID(),
			now = new Date().toISOString()
		await store.admitOperation(
			{
				id: operationId,
				changeId: '1',
				revisionId,
				kind: 'sliceImplement',
				sliceIds: ['2'],
				expectedVersion: '1',
				sourceRef: null,
				destinationRef: null,
				expectedSource: null,
				expectedBase: null,
				desiredControl: 'running',
				status: 'pending',
				attemptCount: '0',
				metadata: {},
				updatedAt: now,
			},
			{
				id: randomUUID(),
				changeId: '1',
				operationId,
				kind: 'operation-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: now,
			},
		)
		const requestId = randomUUID()
		await store.withRunnerLock(() => requestWorkflowAbort({ store, changeId: '1', requestId }))
		expect((await store.read(operationSchema, operationId))?.desiredControl).toBe('stopping')
		expect((await store.read(changeSchema, '1'))?.closedAt).toBeNull()
		const bytes = await readFile(store.identity.filePath)
		await runWorkflow(
			{
				store,
				step: async () => {
					throw new Error('Abort-requested Change must not dispatch')
				},
				sleep: async () => {},
				stdout: () => {},
			},
			{ mode: 'work', changeId: '1' },
		)
		expect(await readFile(store.identity.filePath)).toEqual(bytes)
		await finishWorkflowAbort(runtime(), '1', requestId)
		expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'aborted' })
	}))

test('terminal Abort closes only exact recorded open unmerged PR after confirmation and readback; merged Slice history remains', () =>
	lifetime.run(async () => {
		await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })
		const view = (await store.readChangeView('1'))!,
			sha = await createRepoGit(f.work).readRemoteBranch('main')
		const make = (id: string, number: string): PullRequestRecord => ({
			id,
			changeId: '1',
			sliceId: '2',
			providerRepo: 'fixture/project',
			number,
			sourceBranch: view.slices[0]!.sliceBranch!,
			destinationBranch: view.change.changeBranch!,
			observedHead: sha,
			observedBase: sha,
			draft: true,
			state: 'open',
			updatedAt: new Date().toISOString(),
		})
		const open = make(randomUUID(), '11'),
			merged = make(randomUUID(), '12')
		for (const record of [open, merged]) await store.insertProjection(pullRequestSchema, record)
		const state = new Map<string, DeliveryPr>(
			[open, merged].map((r) => [
				r.number,
				{
					repo: r.providerRepo,
					number: Number(r.number),
					sourceBranch: r.sourceBranch,
					destinationBranch: r.destinationBranch,
					sourceRepo: r.providerRepo,
					destinationRepo: r.providerRepo,
					head: sha!,
					base: sha!,
					state: r === merged ? ('merged' as const) : ('open' as const),
					draft: true,
					mergeCommit: r === merged ? sha : null,
					mergedBy: r === merged ? 'human' : null,
					updatedAt: r.updatedAt!,
					url: 'https://example.test/pr',
					mergeable: true,
				},
			]),
		)
		const closes: string[] = [],
			confirms: string[] = []
		await finishWorkflowAbort(
			runtime({
				provider: {
					readPr: async (repo, number) => {
						expect(repo).toBe('fixture/project')
						return structuredClone(state.get(String(number))!)
					},
				},
				confirmExact: async (_message, expected) => {
					confirms.push(expected)
					return true
				},
				closePr: async (record) => {
					closes.push(record.number)
					state.get(record.number)!.state = 'closed'
					return structuredClone(state.get(record.number)!)
				},
			}),
			'1',
			randomUUID(),
		)
		expect(confirms).toEqual(['1'])
		expect(closes).toEqual(['11'])
		expect((await store.read(pullRequestSchema, open.id))?.state).toBe('closed')
		expect(state.get('12')?.state).toBe('merged')
		expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'aborted' })
		expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'abort-pr-closed')).toHaveLength(1)
	}))

test('unknown PR closure preserves request and open Change; retry never closes the exact target again', () =>
	lifetime.run(async () => {
		const view = (await store.readChangeView('1'))!,
			sha = await createRepoGit(f.work).readRemoteBranch('main')
		const record: PullRequestRecord = {
			id: randomUUID(),
			changeId: '1',
			sliceId: null,
			providerRepo: 'fixture/project',
			number: '11',
			sourceBranch: view.change.changeBranch!,
			destinationBranch: 'main',
			observedHead: sha,
			observedBase: sha,
			draft: true,
			state: 'open',
			updatedAt: new Date().toISOString(),
		}
		await store.insertProjection(pullRequestSchema, record)
		const actual: DeliveryPr = {
			repo: record.providerRepo,
			number: 11,
			state: 'open',
			draft: true,
			head: sha!,
			base: sha!,
			sourceBranch: record.sourceBranch,
			destinationBranch: 'main',
			sourceRepo: record.providerRepo,
			destinationRepo: record.providerRepo,
			mergeCommit: null,
			mergedBy: null,
			updatedAt: record.updatedAt!,
			url: 'https://example.test/pr',
			mergeable: true,
		}
		let closes = 0
		const rt = runtime({
				provider: { readPr: async () => structuredClone(actual) },
				closePr: async () => {
					closes++
					throw new Error('response lost')
				},
			}),
			id = randomUUID()
		await expect(finishWorkflowAbort(rt, '1', id)).rejects.toThrow('response lost')
		await expect(finishWorkflowAbort(rt, '1', id)).rejects.toThrow('unresolved')
		expect(closes).toBe(1)
		expect((await store.read(changeSchema, '1'))?.closedAt).toBeNull()
	}))

for (const retryMode of ['request-only', 'confirmation-held'] as const)
	test(`Abort ${retryMode} reopen with a new retry id retains original durable request in terminal history`, () =>
		lifetime.run(async () => {
			const originalId = randomUUID(),
				retryId = randomUUID()
			if (retryMode === 'confirmation-held')
				await reserveSliceImplementation({ store, changeId: '1', sliceId: '2' })
			await requestWorkflowAbort({ store, changeId: '1', requestId: originalId })
			let actual: DeliveryPr | null = null
			if (retryMode === 'confirmation-held') {
				const view = (await store.readChangeView('1'))!,
					sha = (await createRepoGit(f.work).readRemoteBranch('main'))!
				const record: PullRequestRecord = {
					id: randomUUID(),
					changeId: '1',
					sliceId: '2',
					providerRepo: 'fixture/project',
					number: '11',
					sourceBranch: view.slices[0]!.sliceBranch!,
					destinationBranch: view.change.changeBranch!,
					observedHead: sha,
					observedBase: sha,
					draft: true,
					state: 'open',
					updatedAt: new Date().toISOString(),
				}
				actual = {
					repo: record.providerRepo,
					number: 11,
					state: 'open',
					draft: true,
					head: sha,
					base: sha,
					sourceBranch: record.sourceBranch,
					destinationBranch: record.destinationBranch,
					sourceRepo: record.providerRepo,
					destinationRepo: record.providerRepo,
					mergeCommit: null,
					mergedBy: null,
					updatedAt: record.updatedAt!,
					url: 'https://example.test/pr/11',
					mergeable: true,
				}
				await store.insertProjection(pullRequestSchema, record)
				await expect(
					finishWorkflowAbort(
						runtime({
							confirmExact: async () => false,
							provider: { readPr: async () => structuredClone(actual!) },
						}),
						'1',
						originalId,
					),
				).rejects.toThrow('confirmation required')
			}
			await store.close()
			store = await openOwnedStore({
				filePath: path.join(f.work, '.trowel/workflow.json'),
				projectRoot: f.work,
				projectId: f.work,
			})
			let closes = 0
			await finishWorkflowAbort(
				runtime({
					provider: { readPr: async () => structuredClone(actual!) },
					closePr: async () => {
						closes++
						actual!.state = 'closed'
						return structuredClone(actual!)
					},
				}),
				'1',
				retryId,
			)
			const history = await store.readHistory(receiptSchema),
				requests = history.filter((r) => r.kind === 'change-abort-requested'),
				abandoned = history.filter((r) => r.kind === 'change-abandoned')
			expect(requests.map((r) => r.id)).toEqual([originalId])
			expect(abandoned).toHaveLength(1)
			expect(abandoned[0]!.payload.requestId).toBe(originalId)
			expect(history.some((r) => r.id === retryId)).toBe(false)
			expect(closes).toBe(retryMode === 'confirmation-held' ? 1 : 0)
			expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'aborted' })
			const bytes = await readFile(store.identity.filePath)
			await expect(finishWorkflowAbort(runtime(), '1', randomUUID())).rejects.toThrow('original request id')
			expect(await readFile(store.identity.filePath)).toEqual(bytes)
			await finishWorkflowAbort(runtime(), '1', originalId)
			expect(await readFile(store.identity.filePath)).toEqual(bytes)
		}))
