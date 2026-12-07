import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'

import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { operationSchema, receiptSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { createOperationControlFixture } from '../test-utils/operation-control-fixtures.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { admitPlannedBranchOperation } from './branch-intent.ts'
import { requestWorkflowAbort } from './workflow-abort.ts'

let f: Awaited<ReturnType<typeof createOperationControlFixture>>, store: WorkflowStore
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		f = await createOperationControlFixture({ committedSource: true })
		store = f.store
		lifetime.cleanup(() => f.close())
		lifetime.cleanup(() => store.close())
	})
})
afterEach(() => lifetime.drain())

for (const boundary of ['intent', 'ref', 'admitted'] as const)
	test(`branch ${boundary} response loss reopens exact intent without a new ref or owner`, () =>
		lifetime.run(async () => {
			const id = randomUUID(),
				branch = `trowel-integration-${id}`,
				operation = {
					...f.operation,
					id,
					sourceRef: `refs/heads/${branch}`,
					attemptCount: '0',
					metadata: {},
					updatedAt: new Date().toISOString(),
				}
			const git = createRepoGit(f.root),
				args = {
					store,
					operation,
					commit: operation.expectedSource!,
					purpose: 'integration',
					effect: { sourceCandidateId: f.candidate.id, method: 'merge' },
				}
			const session = store.withSession.bind(store)
			const spy =
				boundary !== 'ref'
					? vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
							const saved = await session(fn)
							if (
								boundary === 'intent'
									? (saved as { kind?: string })?.kind === 'operation-branch-planned'
									: (saved as { id?: string })?.id === operation.id
							)
								throw new Error('Boundary response lost')
							return saved
						})
					: vi.spyOn(store, 'admitOperation').mockImplementation(async () => {
							throw new Error('Boundary response lost')
						})
			try {
				await expect(admitPlannedBranchOperation(args)).rejects.toThrow('Boundary response lost')
			} finally {
				spy.mockRestore()
			}
			expect(await git.branchExists(branch)).toBe(boundary !== 'intent')
			const plans = (await store.readHistory(receiptSchema)).filter(
				(r) => r.kind === 'operation-branch-planned' && r.operationId === id,
			)
			expect(plans).toHaveLength(1)
			await store.close()
			store = await WorkflowStore.open(f.store.identity)
			const first = await admitPlannedBranchOperation({ ...args, store })
			expect(first).toEqual(operation)
			expect(await git.resolveRef(operation.sourceRef)).toBe(args.commit)
			expect(
				(await store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'operation-branch-planned' && r.operationId === id,
				),
			).toHaveLength(1)
			expect(
				(await store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'operation-admitted' && r.operationId === id,
				),
			).toHaveLength(1)
			const bytes = await readFile(store.identity.filePath)
			expect(await admitPlannedBranchOperation({ ...args, store })).toEqual(first)
			expect(await readFile(store.identity.filePath)).toEqual(bytes)
		}))

for (const drift of ['source', 'method', 'ref'] as const)
	test(`recorded branch intent refuses changed ${drift} without replacement`, () =>
		lifetime.run(async () => {
			const id = randomUUID(),
				branch = `trowel-integration-${id}`,
				operation = { ...f.operation, id, sourceRef: `refs/heads/${branch}`, attemptCount: '0', metadata: {} }
			const args = {
				store,
				operation,
				commit: operation.expectedSource!,
				purpose: 'integration',
				effect: { sourceCandidateId: f.candidate.id, method: 'merge' },
			}
			const spy = vi.spyOn(store, 'admitOperation').mockImplementation(async () => {
				throw new Error('Retain branch before admission')
			})
			try {
				await expect(admitPlannedBranchOperation(args)).rejects.toThrow('Retain branch before admission')
			} finally {
				spy.mockRestore()
			}
			const git = createRepoGit(f.root)
			if (drift === 'ref') await git.deleteBranch(branch)
			if (drift === 'ref') {
				expect(f.candidate.sourceSha).not.toBe(args.commit)
				await git.createBranchRef(branch, f.candidate.sourceSha)
			}
			const bytes = await readFile(store.identity.filePath),
				ref = await git.resolveRef(operation.sourceRef)
			const changed =
				drift === 'source'
					? { ...args, effect: { ...args.effect, sourceCandidateId: randomUUID() } }
					: drift === 'method'
						? { ...args, effect: { ...args.effect, method: 'squash' } }
						: args
			await expect(admitPlannedBranchOperation(changed)).rejects.toThrow(/differs|diverged/)
			expect(await readFile(store.identity.filePath)).toEqual(bytes)
			expect(await git.resolveRef(operation.sourceRef)).toBe(ref)
			expect(await store.read(operationSchema, id)).toBeNull()
		}))

test('Abort after branch intent commit refuses local ref effect and retains exact intent', () =>
	lifetime.run(async () => {
		const id = randomUUID(),
			branch = `trowel-integration-${id}`,
			operation = { ...f.operation, id, sourceRef: `refs/heads/${branch}`, attemptCount: '0', metadata: {} }
		const controls = await WorkflowStore.open(store.identity)
		lifetime.cleanup(() => controls.close())
		const refs = await createRepoGit(f.root).readRefInventory(),
			session = store.withSession.bind(store)
		const spy = vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
			const value = await session(fn)
			if ((value as { kind?: string })?.kind === 'operation-branch-planned')
				await requestWorkflowAbort({ store: controls, changeId: '1', requestId: randomUUID() })
			return value
		})
		try {
			await expect(
				admitPlannedBranchOperation({
					store,
					operation,
					commit: operation.expectedSource!,
					purpose: 'integration',
					effect: { sourceCandidateId: f.candidate.id, method: 'merge' },
				}),
			).rejects.toThrow(/Abort requested/)
		} finally {
			spy.mockRestore()
		}
		expect(await createRepoGit(f.root).readRefInventory()).toEqual(refs)
		expect(await store.read(operationSchema, id)).toBeNull()
		expect(
			(await store.readHistory(receiptSchema)).filter(
				(r) => r.kind === 'operation-branch-planned' && r.operationId === id,
			),
		).toHaveLength(1)
	}))

test('Abort after the final branch dispatchability read prevents an untracked ref and permits terminal reconciliation', () =>
	lifetime.run(async () => {
		const id = randomUUID(),
			branch = `trowel-integration-${id}`,
			operation = { ...f.operation, id, sourceRef: `refs/heads/${branch}`, attemptCount: '0', metadata: {} }
		const controls = await WorkflowStore.open(store.identity)
		lifetime.cleanup(() => controls.close())
		const check = store.assertChangeDispatchable.bind(store),
			refs = await createRepoGit(f.root).readRefInventory()
		let aborted = false
		const spy = vi.spyOn(store, 'assertChangeDispatchable').mockImplementation(async (changeId) => {
			const value = await check(changeId)
			if (!aborted) {
				aborted = true
				await requestWorkflowAbort({ store: controls, changeId, requestId: randomUUID() })
			}
			return value
		})
		try {
			await expect(
				admitPlannedBranchOperation({
					store,
					operation,
					commit: operation.expectedSource!,
					purpose: 'integration',
					effect: { sourceCandidateId: f.candidate.id, method: 'merge' },
				}),
			).rejects.toThrow()
		} finally {
			spy.mockRestore()
		}
		expect(aborted).toBe(true)
		expect(await store.read(operationSchema, id)).toBeNull()
		expect(await createRepoGit(f.root).readRefInventory()).toEqual(refs)
	}))

test('unrecorded existing branch is never adopted or overwritten', () =>
	lifetime.run(async () => {
		const id = randomUUID(),
			branch = `trowel-integration-${id}`,
			operation = { ...f.operation, id, sourceRef: `refs/heads/${branch}`, attemptCount: '0', metadata: {} }
		const git = createRepoGit(f.root)
		await git.createBranchRef(branch, operation.expectedSource!)
		const bytes = await readFile(store.identity.filePath)
		await expect(
			admitPlannedBranchOperation({
				store,
				operation,
				commit: operation.expectedSource!,
				purpose: 'integration',
				effect: { sourceCandidateId: f.candidate.id, method: 'merge' },
			}),
		).rejects.toThrow('no adoption')
		expect(await store.read(operationSchema, id)).toBeNull()
		expect(await readFile(store.identity.filePath)).toEqual(bytes)
		expect(await git.resolveRef(operation.sourceRef)).toBe(operation.expectedSource)
	}))
