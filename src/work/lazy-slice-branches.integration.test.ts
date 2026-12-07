import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	changeSchema,
	decisionSchema,
	operationSchema,
	revisionSchema,
	receiptSchema,
	resourceSchema,
	sliceSchema,
	type ChangeRecord,
	type OperationRecord,
	type ReceiptRecord,
	type RevisionRecord,
	type ShippingRequestRecord,
	type SliceRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { admitPlannedBranchOperation } from './branch-intent.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { listCurrentFindings, persistAssessmentReportFindings } from './findings.ts'
import { runCandidateGates } from './gates.ts'
import {
	assertLocalEffectsSettled,
	prepareLazySliceBranch,
	reconcileLocalEffectInventory,
	runLocalEffect,
} from './local-effects.ts'
import { approveOperationCheckpoint, createOperationCheckpoint } from './operations.ts'
import { admitRevisionProposal, createRevisionSnapshot } from './revisions.ts'

const lifetime = new FixtureLifetime()
let f: Awaited<ReturnType<typeof setupFixture>>

async function setupFixture(options: { blocked?: boolean; readyForAgent?: boolean } = {}) {
	const repo = await setupTestRepoWithBare({ prefix: 'trowel-lazy-slice-' })
	lifetime.cleanup(() => repo.cleanup())
	const configRoot = path.join(repo.work, '.trowel')
	await mkdir(configRoot)
	const filePath = path.join(configRoot, 'workflow.json')
	await writeFile(
		path.join(configRoot, 'config.json'),
		JSON.stringify({ storage: { type: 'json', path: filePath }, harness: { type: 'claude' } }),
	)
	await exec('git', ['-C', repo.work, 'checkout', '-q', '-b', 'change-1-lazy-branches'])
	await exec('git', ['-C', repo.work, 'push', '-q', '-u', 'origin', 'change-1-lazy-branches'])
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: repo.work,
		projectId: repo.work,
		initialize: true,
	})
	lifetime.cleanup(() => store.close())
	const createdAt = new Date().toISOString()
	const changeId = '1'
	const change: ChangeRecord = {
		id: changeId,
		title: 'Lazy branches',
		body: 'Approved contract',
		targetBranch: 'main',
		changeBranch: 'change-1-lazy-branches',
		createdAt,
		closedAt: null,
		activeRevisionId: randomUUID(),
		materialization: { state: 'complete' },
	}
	const slices: SliceRecord[] = [
		{
			id: '2',
			changeId,
			title: 'First Slice',
			body: 'Approved Slice',
			blockedBy: options.blocked ? ['3'] : [],
			readyForAgent: options.readyForAgent ?? true,
			sliceBranch: null,
			createdAt,
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			materialization: {},
		},
	]
	if (options.blocked)
		slices.push({
			...slices[0]!,
			id: '3',
			title: 'Unaccepted blocker',
			blockedBy: [],
			readyForAgent: true,
		})
	const revision = {
		id: change.activeRevisionId!,
		changeId,
		revision: '1',
		parentRevisionId: null,
		...createRevisionSnapshot(change, slices),
		approvedAt: createdAt,
		approvedBy: 'fixture',
	} satisfies RevisionRecord
	const receipt = (kind: string, operationId: string | null = null): ReceiptRecord => ({
		id: randomUUID(),
		changeId,
		operationId,
		kind,
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt,
	})
	await store.admitChange(change, receipt('change-admitted'))
	await store.insertImmutable(revisionSchema, revision)
	for (const slice of slices) await store.insertInitialSlice(slice)
	const slice = slices[0]!
	const base = (await createRepoGit(repo.work).readRemoteBranch(change.changeBranch!))!
	const branch = `change-${change.id}/slice-${slice.id}-first-slice`
	const operation: OperationRecord = {
		id: randomUUID(),
		changeId,
		revisionId: revision.id,
		kind: 'sliceImplement',
		sliceIds: [slice.id],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: `refs/heads/${change.changeBranch}`,
		expectedSource: base,
		expectedBase: base,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: createdAt,
	}
	const snapshot = createRevisionSnapshot(change, slices, revision)
	if (
		!isDeepStrictEqual(snapshot.contract, revision.contract) ||
		!isDeepStrictEqual(snapshot.blockerGraph, revision.blockerGraph)
	)
		throw new Error('Fixture Revision contract does not match the admitted Slice scope.')
	return { repo, store, filePath, change, slice, slices, revision, base, branch, operation, receipt }
}

beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		f = await setupFixture()
	})
})
afterEach(() => lifetime.drain())

function prepare(overrides: Partial<Parameters<typeof prepareLazySliceBranch>[0]> = {}, fixture = f) {
	const operation = {
		...fixture.operation,
		sourceRef: `refs/heads/${fixture.branch}`,
		expectedSource: fixture.base,
		expectedBase: fixture.base,
	}
	return prepareLazySliceBranch({
		store: fixture.store,
		change: fixture.change,
		slice: fixture.slice,
		revision: fixture.revision,
		base: fixture.base,
		operation,
		...overrides,
	})
}

test('prepares and reopens an exact JSON/Git branch with one bound Operation', () =>
	lifetime.run(async () => {
		const result = await prepare()
		const git = createRepoGit(f.repo.work)
		expect(result.branch).toBe(f.branch)
		expect(await git.resolveRef(`refs/heads/${f.branch}`)).toBe(f.base)
		expect(await git.readRemoteBranch(f.branch)).toBe(f.base)
		expect(result.slice.sliceBranch).toBe(f.branch)
		expect(result.operation).toEqual(f.operation)
		const history = await f.store.readHistory(receiptSchema)
		expect(history.map((row) => row.kind)).toEqual(
			expect.arrayContaining([
				'workflow-slice-branch-planned',
				'operation-admitted',
				'local-effect-admitted',
				'local-effect-completed',
				'workflow-slice-branch-bound',
			]),
		)
		expect(history.filter((row) => row.kind === 'workflow-slice-branch-planned')).toHaveLength(1)
		expect(
			history.filter((row) => row.kind === 'operation-admitted' && row.operationId === f.operation.id),
		).toHaveLength(1)
		expect((await f.store.list(sliceSchema)).find((row) => row.id === f.slice.id)?.sliceBranch).toBe(f.branch)
		assertLocalEffectsSettled(history, f.change.id)
		const bytes = await readFile(f.filePath)
		const refs = await git.readRefInventory()
		await f.store.close()
		const reopenedStore = await WorkflowStore.open({
			filePath: f.filePath,
			projectRoot: f.repo.work,
			projectId: f.repo.work,
		})
		lifetime.cleanup(() => reopenedStore.close())
		f.store = reopenedStore
		const reopened = await prepare()
		expect(reopened.replayed).toBe(true)
		expect(await prepare({ slice: reopened.slice })).toMatchObject({ replayed: true })
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
		expect(
			(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'workflow-slice-branch-planned'),
		).toHaveLength(1)
	}))

test('refuses an unaccepted blocker before any JSON or Git mutation', () =>
	lifetime.run(async () => {
		const blocked = await setupFixture({ blocked: true })
		const bytes = await readFile(blocked.filePath)
		const refs = await createRepoGit(blocked.repo.work).readRefInventory()
		await expect(prepare({}, blocked)).rejects.toThrow(/blocked|accepted proof/i)
		expect(await readFile(blocked.filePath)).toEqual(bytes)
		expect(await createRepoGit(blocked.repo.work).readRefInventory()).toEqual(refs)
	}))

test('refuses a not-ready Slice before any JSON or Git mutation', () =>
	lifetime.run(async () => {
		const notReady = await setupFixture({ readyForAgent: false })
		const bytes = await readFile(notReady.filePath)
		const refs = await createRepoGit(notReady.repo.work).readRefInventory()
		await expect(prepare({}, notReady)).rejects.toThrow(/ready/)
		expect(await readFile(notReady.filePath)).toEqual(bytes)
		expect(await createRepoGit(notReady.repo.work).readRefInventory()).toEqual(refs)
	}))

test('refuses a stale Revision without creating refs or admitting an Operation', () =>
	lifetime.run(async () => {
		const bytes = await readFile(f.filePath)
		const refs = await createRepoGit(f.repo.work).readRefInventory()
		await expect(prepare({ revision: { ...f.revision, id: randomUUID() } })).rejects.toThrow(/Revision/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await createRepoGit(f.repo.work).readRefInventory()).toEqual(refs)
		expect(await f.store.read(changeSchema, f.change.id)).toEqual(f.change)
	}))

test('Abort admission blocks preparation before any branch effect', () =>
	lifetime.run(async () => {
		await f.store.insertImmutable(receiptSchema, f.receipt('change-abort-requested'))
		const bytes = await readFile(f.filePath)
		const refs = await createRepoGit(f.repo.work).readRefInventory()
		await expect(prepare()).rejects.toThrow(/Abort/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await createRepoGit(f.repo.work).readRefInventory()).toEqual(refs)
	}))

test('refuses changed exact Ship intent before any branch effect', () =>
	lifetime.run(async () => {
		const request: ShippingRequestRecord = {
			id: randomUUID(),
			changeId: f.change.id,
			revisionId: f.revision.id,
			scope: createRevisionSnapshot(f.change, f.slices, f.revision),
			state: 'active',
			createdAt: f.change.createdAt,
			updatedAt: f.change.createdAt,
		}
		await f.store.insertShippingRequest(request)
		const replacement = { ...request, id: randomUUID() }
		const bytes = await readFile(f.filePath)
		const refs = await createRepoGit(f.repo.work).readRefInventory()
		await expect(prepare({ shippingRequest: replacement })).rejects.toThrow(/Ship|shipping/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await createRepoGit(f.repo.work).readRefInventory()).toEqual(refs)
	}))

test('holds an unknown pre-existing branch without adopting it', () =>
	lifetime.run(async () => {
		const git = createRepoGit(f.repo.work)
		await exec('git', ['-C', f.repo.work, 'branch', f.branch, f.base])
		await exec('git', ['-C', f.repo.work, 'push', '-q', 'origin', f.branch])
		const bytes = await readFile(f.filePath)
		const refs = await git.readRefInventory()
		await expect(prepare()).rejects.toThrow(/exist|owner|adopt/i)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
		expect(await f.store.read(operationSchema, f.operation.id)).toBeNull()
	}))

for (const observation of ['localSlice', 'remoteSlice', 'remoteChangebase'] as const)
	test(`completion-to-binding ${observation} drift holds exact intent and refuses direct binding`, () =>
		lifetime.run(async () => {
			const git = createRepoGit(f.repo.work)
			const remoteGit = createRepoGit(f.repo.bare)
			const bind = f.store.bindLazySliceBranch.bind(f.store)
			let binding: Parameters<WorkflowStore['bindLazySliceBranch']>[0] | null = null
			let bytes: Buffer | null = null
			let refs: Awaited<ReturnType<typeof git.readRefInventory>> | null = null
			let remoteRefs: Awaited<ReturnType<typeof git.readRefInventory>> | null = null
			let history: ReceiptRecord[] = []
			let drift = ''
			f.store.bindLazySliceBranch = async (args) => {
				binding = args
				history = await f.store.readReceiptPublicationHistory()
				expect(history.filter((row) => row.kind === 'local-effect-completed')).toHaveLength(1)
				expect(await git.resolveRef(`refs/heads/${f.branch}`)).toBe(f.base)
				expect(await git.readRemoteBranch(f.branch)).toBe(f.base)
				expect(await git.readRemoteBranch(f.change.changeBranch!)).toBe(f.base)
				await exec('git', ['-C', f.repo.work, 'commit', '-q', '--allow-empty', '-m', 'fixture binding gap'])
				drift = await git.resolveRef('HEAD')
				expect(drift).not.toBe(f.base)
				if (observation === 'localSlice')
					await exec('git', ['-C', f.repo.work, 'update-ref', `refs/heads/${f.branch}`, drift, f.base])
				else
					await exec('git', [
						'-C',
						f.repo.work,
						'push',
						'-q',
						'origin',
						`${drift}:refs/heads/${observation === 'remoteSlice' ? f.branch : f.change.changeBranch}`,
					])
				bytes = await readFile(f.filePath)
				refs = await git.readRefInventory()
				remoteRefs = await remoteGit.readRefInventory()
				return bind(args)
			}
			try {
				await expect(prepare()).rejects.toThrow(/ref.*evidence|binding.*Git/i)
			} finally {
				f.store.bindLazySliceBranch = bind
			}
			expect(binding).not.toBeNull()
			if (!binding) throw new Error('Genuine completion did not reach named binding.')
			expect(await f.store.read(sliceSchema, f.slice.id)).toEqual(f.slice)
			expect(await f.store.read(operationSchema, f.operation.id)).toEqual(f.operation)
			expect(await f.store.readReceiptPublicationHistory()).toEqual(history)
			expect(history.filter((row) => row.kind === 'workflow-slice-branch-planned')).toHaveLength(1)
			expect(history.filter((row) => row.kind === 'operation-admitted')).toHaveLength(1)
			expect(history.filter((row) => row.kind === 'local-effect-admitted')).toHaveLength(1)
			expect(history.filter((row) => row.kind === 'workflow-slice-branch-bound')).toHaveLength(0)
			await expect(bind(binding)).rejects.toThrow(/ref.*evidence|binding.*Git/i)
			await expect(prepare()).rejects.toThrow(/incomplete|preserve/i)
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await git.readRefInventory()).toEqual(refs)
			expect(await remoteGit.readRefInventory()).toEqual(remoteRefs)
			expect(await git.resolveRef(`refs/heads/${f.branch}`)).toBe(observation === 'localSlice' ? drift : f.base)
			expect(await git.readRemoteBranch(f.branch)).toBe(observation === 'remoteSlice' ? drift : f.base)
			expect(await git.readRemoteBranch(f.change.changeBranch!)).toBe(
				observation === 'remoteChangebase' ? drift : f.base,
			)
		}))

test('remote publish acknowledgement loss stays unknown and Abort inventory holds it', () =>
	lifetime.run(async () => {
		const insert = f.store.insertImmutable.bind(f.store)
		let lost = false
		f.store.insertImmutable = async (schema, record) => {
			const result = await insert(schema, record)
			if (!lost && schema === receiptSchema && (record as ReceiptRecord).kind === 'local-effect-completed') {
				lost = true
				throw new Error('simulated completion acknowledgement loss')
			}
			return result
		}
		try {
			await expect(prepare()).rejects.toThrow(/acknowledgement loss/)
		} finally {
			f.store.insertImmutable = insert
		}
		expect(lost).toBe(true)
		const git = createRepoGit(f.repo.work)
		expect(await git.resolveRef(`refs/heads/${f.branch}`)).toBe(f.base)
		expect(await git.readRemoteBranch(f.branch)).toBe(f.base)
		const history = await f.store.readHistory(receiptSchema)
		expect(history.filter((row) => row.kind === 'local-effect-admitted')).toHaveLength(1)
		expect(history.filter((row) => row.kind === 'local-effect-uncertain')).toHaveLength(1)
		expect(history.filter((row) => row.kind === 'local-effect-completed')).toHaveLength(1)
		expect(history.some((row) => row.kind === 'workflow-slice-branch-bound')).toBe(false)
		expect(await f.store.read(operationSchema, f.operation.id)).not.toBeNull()
		expect((await f.store.list(sliceSchema)).find((row) => row.id === f.slice.id)?.sliceBranch).toBeNull()
		expect(() => assertLocalEffectsSettled(history, f.change.id)).toThrow(/unresolved|uncertain/i)
		const bytes = await readFile(f.filePath)
		const refs = await git.readRefInventory()
		await expect(prepare()).rejects.toThrow(/uncertain|unresolved|preserve/i)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
	}))

test('binds exact active Ship intent and refuses omitted or changed bindings without writes', () =>
	lifetime.run(async () => {
		const request: ShippingRequestRecord = {
			id: randomUUID(),
			changeId: f.change.id,
			revisionId: f.revision.id,
			scope: createRevisionSnapshot(f.change, f.slices, f.revision),
			state: 'active',
			createdAt: f.change.createdAt,
			updatedAt: f.change.createdAt,
		}
		await f.store.insertShippingRequest(request)
		const bytes = await readFile(f.filePath)
		const git = createRepoGit(f.repo.work)
		const refs = await git.readRefInventory()
		await expect(prepare()).rejects.toThrow(/Ship/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
		expect(await prepare({ shippingRequest: request })).toMatchObject({ replayed: false, branch: f.branch })
		const boundBytes = await readFile(f.filePath)
		const boundRefs = await git.readRefInventory()
		expect(await prepare({ shippingRequest: request })).toMatchObject({ replayed: true })
		await expect(prepare({ shippingRequest: { ...request, state: 'waiting' } })).rejects.toThrow(/Ship/)
		expect(await readFile(f.filePath)).toEqual(boundBytes)
		expect(await git.readRefInventory()).toEqual(boundRefs)
	}))

test('rejects literal malformed IDs and caller projection or Operation changes before effects', () =>
	lifetime.run(async () => {
		const bytes = await readFile(f.filePath)
		const git = createRepoGit(f.repo.work)
		const refs = await git.readRefInventory()
		for (const override of [
			{ slice: { ...f.slice, id: '02' } },
			{ change: { ...f.change, id: '01' } },
			{ slice: { ...f.slice, title: 'Caller title' } },
			{ slice: { ...f.slice, sliceBranch: f.branch } },
			{ slice: { ...f.slice, changeId: '3' } },
			{ operation: { ...f.operation, expectedSource: `${f.base}x` } },
			{ operation: { ...f.operation, expectedBase: `${f.base}x` } },
			{ operation: { ...f.operation, desiredControl: 'stopping' as const } },
			{ operation: { ...f.operation, metadata: { approvalCheckpoint: { disposition: 'approved' } } } },
		]) {
			await expect(prepare(override)).rejects.toThrow()
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await git.readRefInventory()).toEqual(refs)
		}
	}))

test('pending human Revision proposal holds the lazy Slice before admission', () =>
	lifetime.run(async () => {
		await admitRevisionProposal({
			store: f.store,
			changeId: f.change.id,
			expectedRevisionId: f.revision.id,
			requestId: randomUUID(),
			after: createRevisionSnapshot(f.change, [{ ...f.slice, body: 'Proposed contract' }], f.revision),
			directlyAffected: [f.slice.id],
			crossAffected: [],
			existingWorkDisposition: 'preserve',
		})
		const bytes = await readFile(f.filePath)
		const git = createRepoGit(f.repo.work)
		const refs = await git.readRefInventory()
		await expect(prepare()).rejects.toThrow(/hold/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
	}))

test('re-proves stored ready authority after Operation admission before any local effect', () =>
	lifetime.run(async () => {
		const admit = f.store.admitOperation.bind(f.store)
		f.store.admitOperation = async (operation, receipt) => {
			const saved = await admit(operation, receipt)
			await f.store.appendReceiptAndTransition(
				sliceSchema,
				f.slice.id,
				f.slice,
				f.receipt('fixture-ready-withdrawn'),
				(slice) => ({ ...slice, readyForAgent: false }),
			)
			return saved
		}
		const git = createRepoGit(f.repo.work)
		const refs = await git.readRefInventory()
		try {
			await expect(prepare()).rejects.toThrow(/ready/)
		} finally {
			f.store.admitOperation = admit
		}
		expect(await git.readRefInventory()).toEqual(refs)
		const history = await f.store.readHistory(receiptSchema)
		expect(history.filter((row) => row.kind === 'workflow-slice-branch-planned')).toHaveLength(1)
		expect(history.filter((row) => row.kind === 'operation-admitted')).toHaveLength(1)
		expect(history.filter((row) => row.kind === 'local-effect-admitted')).toHaveLength(0)
	}))

test('named binding refuses a caller receipt before genuine completed effects', () =>
	lifetime.run(async () => {
		const admit = f.store.admitOperation.bind(f.store)
		let planId = ''
		f.store.admitOperation = async (operation, receipt) => {
			await admit(operation, receipt)
			planId = String(receipt.payload.lazyBranchPlanId)
			throw new Error('simulated stop before local effect')
		}
		try {
			await expect(prepare()).rejects.toThrow(/simulated stop/)
		} finally {
			f.store.admitOperation = admit
		}
		const bytes = await readFile(f.filePath)
		const git = createRepoGit(f.repo.work)
		const refs = await git.readRefInventory()
		await expect(
			f.store.bindLazySliceBranch({
				expected: f.slice,
				branch: f.branch,
				planId,
				operation: f.operation,
				receipt: {
					...f.receipt('workflow-slice-branch-bound', f.operation.id),
					sourceId: f.base,
					baseId: f.base,
					payload: { planId, sliceId: f.slice.id, branch: f.branch, operation: f.operation },
				},
			}),
		).rejects.toThrow(/effect/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
	}))

test('completed replay refuses changed IDs, source, base, Slice and competing completion unchanged', () =>
	lifetime.run(async () => {
		await prepare()
		const git = createRepoGit(f.repo.work)
		let bytes = await readFile(f.filePath)
		const refs = await git.readRefInventory()
		for (const override of [
			{ operation: { ...f.operation, id: randomUUID() } },
			{ operation: { ...f.operation, expectedVersion: '2' } },
			{ base: `${f.base}x` },
			{ operation: { ...f.operation, expectedBase: `${f.base}x` } },
			{ slice: { ...f.slice, body: 'Changed caller contract' } },
		]) {
			await expect(prepare(override)).rejects.toThrow()
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await git.readRefInventory()).toEqual(refs)
		}
		const completion = (await f.store.readHistory(receiptSchema)).find(
			(row) => row.kind === 'local-effect-completed',
		)!
		await f.store.insertImmutable(receiptSchema, { ...completion, id: randomUUID(), sourceId: `${f.base}x` })
		bytes = await readFile(f.filePath)
		await expect(prepare()).rejects.toThrow(/completed|effect|authority/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
	}))

for (const field of ['sourceId', 'baseId', 'operationId', 'planId', 'effect', 'publication-order'] as const)
	test(`completed replay refuses tampered persisted completion ${field} without writes`, () =>
		lifetime.run(async () => {
			await prepare()
			const completion = (await f.store.readHistory(receiptSchema)).find(
				(row) => row.kind === 'local-effect-completed',
			)!
			await f.store.close()
			const value: unknown = JSON.parse(await readFile(f.filePath, 'utf8'))
			let changed = 0
			function visit(node: unknown): void {
				if (Array.isArray(node)) {
					for (const item of node) visit(item)
					return
				}
				if (!node || typeof node !== 'object') return
				const record = node as Record<string, unknown>
				if (field === 'publication-order' && Object.hasOwn(record, completion.id)) {
					const entries = Object.entries(record)
					for (const [key] of entries) delete record[key]
					record[completion.id] = entries.find(([key]) => key === completion.id)![1]
					for (const [key, row] of entries) if (key !== completion.id) record[key] = row
					changed++
					return
				}
				if (record.id === completion.id && record.kind === completion.kind) {
					if (field === 'planId' || field === 'effect') {
						const payload = record.payload as Record<string, unknown>
						payload[field] =
							field === 'planId'
								? randomUUID()
								: { kind: 'branch-create', branch: 'foreign', expected: f.base, path: null }
					} else if (field !== 'publication-order')
						record[field] = field === 'operationId' ? randomUUID() : `${f.base}x`
					changed++
					return
				}
				for (const child of Object.values(record)) visit(child)
			}
			visit(value)
			expect(changed).toBe(1)
			await writeFile(f.filePath, JSON.stringify(value))
			const reopenedStore = await WorkflowStore.open({
				filePath: f.filePath,
				projectRoot: f.repo.work,
				projectId: f.repo.work,
			})
			lifetime.cleanup(() => reopenedStore.close())
			f.store = reopenedStore
			const bytes = await readFile(f.filePath)
			const git = createRepoGit(f.repo.work)
			const refs = await git.readRefInventory()
			await expect(prepare()).rejects.toThrow(/completed|effect|authority/)
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await git.readRefInventory()).toEqual(refs)
		}))

for (const location of ['local', 'remote'] as const)
	test(`unowned ${location}-only branch refuses unchanged`, () =>
		lifetime.run(async () => {
			const git = createRepoGit(f.repo.work)
			if (location === 'local') await exec('git', ['-C', f.repo.work, 'branch', f.branch, f.base])
			else await exec('git', ['-C', f.repo.work, 'push', '-q', 'origin', `${f.base}:refs/heads/${f.branch}`])
			const bytes = await readFile(f.filePath)
			const refs = await git.readRefInventory()
			const remote = await git.readRemoteBranch(f.branch)
			await expect(prepare()).rejects.toThrow(/owner|adopt/)
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await git.readRefInventory()).toEqual(refs)
			expect(await git.readRemoteBranch(f.branch)).toBe(remote)
		}))

test('real changed accepted base refuses completed replay without moving owned Slice refs', () =>
	lifetime.run(async () => {
		await prepare()
		await exec('git', ['-C', f.repo.work, 'commit', '-q', '--allow-empty', '-m', 'fixture base advancement'])
		await exec('git', ['-C', f.repo.work, 'push', '-q', 'origin', f.change.changeBranch!])
		const bytes = await readFile(f.filePath)
		const git = createRepoGit(f.repo.work)
		const refs = await git.readRefInventory()
		await expect(prepare()).rejects.toThrow(/ref|owner|evidence/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
		expect(await git.readRemoteBranch(f.branch)).toBe(f.base)
	}))

test('local effect does not accept an unadmitted lazy Operation or a caller-forged effect', () =>
	lifetime.run(async () => {
		const plan = await f.store.insertImmutable(receiptSchema, {
			...f.receipt('workflow-slice-branch-planned', f.operation.id),
			sourceId: f.base,
			baseId: f.base,
			payload: {
				change: f.change,
				slice: f.slice,
				revision: f.revision,
				sliceId: f.slice.id,
				revisionId: f.revision.id,
				branch: f.branch,
				operation: f.operation,
				shippingRequest: null,
			},
		})
		let ran = false
		const run = async () => {
			ran = true
		}
		const effect = { kind: 'branch-create' as const, branch: f.branch, expected: f.base, path: null }
		let bytes = await readFile(f.filePath)
		await expect(runLocalEffect({ store: f.store, operation: f.operation, plan, effect, run })).rejects.toThrow(
			/Unadmitted/,
		)
		expect(ran).toBe(false)
		expect(await readFile(f.filePath)).toEqual(bytes)
		await f.store.admitOperation(f.operation, {
			...f.receipt('operation-admitted', f.operation.id),
			sourceId: f.base,
			baseId: f.base,
			payload: { lazyBranchPlanId: plan.id },
		})
		bytes = await readFile(f.filePath)
		await expect(
			runLocalEffect({
				store: f.store,
				operation: f.operation,
				plan,
				effect: { ...effect, branch: 'unowned' },
				run,
			}),
		).rejects.toThrow(/effect/)
		expect(ran).toBe(false)
		expect(await readFile(f.filePath)).toEqual(bytes)
	}))

describe('relevant Resource admission holds from real owned workspace', () => {
	let owner: OperationRecord
	let workspace: Awaited<ReturnType<typeof prepareOwnedWorktree>>
	beforeEach(() =>
		lifetime.run(async () => {
			owner = await admitPlannedBranchOperation({
				store: f.store,
				operation: {
					...f.operation,
					id: randomUUID(),
					kind: 'implement',
					sliceIds: [],
					sourceRef: 'refs/heads/fixture-change-writer',
				},
				commit: f.base,
				purpose: 'Change-wide owned fixture',
				effect: {},
			})
			workspace = await prepareOwnedWorktree({ store: f.store, operation: owner, copyToWorktree: [] })
		}),
	)
	async function assertResourceHold(state: 'active' | 'held') {
		const resources = (await f.store.list(resourceSchema)).filter((row) => row.operationId === owner.id)
		expect(resources).toHaveLength(1)
		expect(resources[0]).toMatchObject({ state, path: workspace.worktreePath, branch: 'fixture-change-writer' })
		const bytes = await readFile(f.filePath)
		const git = createRepoGit(f.repo.work)
		const remoteGit = createRepoGit(f.repo.bare)
		const refs = await git.readRefInventory()
		const remoteRefs = await remoteGit.readRefInventory()
		await expect(prepare()).rejects.toThrow(/relevant holds: active-resource/)
		expect(await readFile(f.filePath)).toEqual(bytes)
		expect(await git.readRefInventory()).toEqual(refs)
		expect(await remoteGit.readRefInventory()).toEqual(remoteRefs)
		expect(await f.store.read(operationSchema, f.operation.id)).toBeNull()
		expect(await f.store.read(sliceSchema, f.slice.id)).toEqual(f.slice)
		expect(
			(await f.store.readHistory(receiptSchema)).filter((row) => row.kind === 'workflow-slice-branch-planned'),
		).toHaveLength(0)
	}
	test('held reconciled Resource refuses lazy admission without JSON or ref changes', () =>
		lifetime.run(async () => {
			await reconcileLocalEffectInventory(f.store, f.change.id)
			await assertResourceHold('held')
		}))
	test('active execution Resource refuses lazy admission without JSON or ref changes', () =>
		lifetime.run(async () => {
			let checked = false
			const produced = await runOwnedExecution({
				store: f.store,
				git: createRepoGit(f.repo.work),
				operation: owner,
				workspacePath: workspace.worktreePath,
				inputApplicationReceiptId: workspace.inputApplicationReceiptId,
				attempt: {
					id: randomUUID(),
					changeId: f.change.id,
					operationId: owner.id,
					ordinal: '1',
					budget: '0',
					recoveryEpisodeId: null,
					reworkEpisodeId: null,
					grantId: null,
					consumedAt: new Date().toISOString(),
				},
				destinationKey: owner.id,
				instructions: 'Unchanged actual Resource fixture',
				contextSnapshot: {},
				maxConcurrent: 1,
				commitCount: async () => 0,
				checkControl: async () => (lifetime.signal.aborted ? 'stopping' : 'running'),
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					configIdentity: 'fixture-node',
					instructions: 'Unchanged actual Resource fixture',
					contextSnapshot: {},
					launch: async ({ outputPath }) => {
						await assertResourceHold('active')
						checked = true
						const child = spawnHarness(
							process.execPath,
							[
								'-e',
								"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.explanation='Actual unchanged Resource fixture';fs.writeFileSync(p,JSON.stringify(o))",
								outputPath,
							],
							{ cwd: workspace.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
						)
						const closed = lifetime.retain(waitForChildClose(child))
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						return { child, closed, waitForExit: waitForChildExit(child) }
					},
				}),
			})
			expect(checked).toBe(true)
			expect(produced.candidate).not.toBeNull()
		}))
})

for (const observation of ['localSlice', 'remoteSlice', 'remoteChangebase'] as const)
	test(`bound replay and direct binder refuse real ${observation} drift without writes`, () =>
		lifetime.run(async () => {
			await prepare()
			const history = await f.store.readReceiptPublicationHistory()
			const receipt = history.find((row) => row.kind === 'workflow-slice-branch-bound')!
			const git = createRepoGit(f.repo.work)
			await exec('git', ['-C', f.repo.work, 'commit', '-q', '--allow-empty', '-m', 'fixture bound drift'])
			const drift = await git.resolveRef('HEAD')
			if (observation === 'localSlice')
				await exec('git', ['-C', f.repo.work, 'update-ref', `refs/heads/${f.branch}`, drift, f.base])
			else
				await exec('git', [
					'-C',
					f.repo.work,
					'push',
					'-q',
					'origin',
					`${drift}:refs/heads/${observation === 'remoteSlice' ? f.branch : f.change.changeBranch}`,
				])
			const bytes = await readFile(f.filePath)
			const refs = await git.readRefInventory()
			const remoteGit = createRepoGit(f.repo.bare)
			const remoteRefs = await remoteGit.readRefInventory()
			await expect(
				f.store.bindLazySliceBranch({
					expected: f.slice,
					branch: f.branch,
					planId: String(receipt.payload.planId),
					operation: f.operation,
					receipt,
				}),
			).rejects.toThrow(/binding Git refs/)
			await expect(prepare()).rejects.toThrow(/ref.*evidence/i)
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await f.store.readReceiptPublicationHistory()).toEqual(history)
			expect(await git.readRefInventory()).toEqual(refs)
			expect(await remoteGit.readRefInventory()).toEqual(remoteRefs)
			expect(await f.store.read(sliceSchema, f.slice.id)).toEqual({ ...f.slice, sliceBranch: f.branch })
		}))

describe('accepted blocker from actual JSON producer, Gate and human checkpoint', () => {
	let blocked: Awaited<ReturnType<typeof setupFixture>>
	let blocker: Awaited<ReturnType<typeof prepareLazySliceBranch>>
	let workspace: Awaited<ReturnType<typeof prepareOwnedWorktree>>
	let produced: Awaited<ReturnType<typeof runOwnedExecution>>
	let checkpoint: Awaited<ReturnType<typeof createOperationCheckpoint>>
	let gate: Awaited<ReturnType<typeof runCandidateGates>>
	let attemptId: string
	function bounded<T>(label: string, run: () => Promise<T>): Promise<T> {
		return lifetime.run(async () => {
			const started = performance.now()
			const value = await run()
			expect(
				performance.now() - started,
				`${label} exceeded original 5000ms operation guard`,
			).toBeLessThanOrEqual(5000)
			return value
		})
	}
	beforeEach(() =>
		bounded('Blocker branch and workspace', async () => {
			attemptId = randomUUID()
			blocked = await setupFixture({ blocked: true })
			const slice = blocked.slices[1]!
			const operation = {
				...blocked.operation,
				id: randomUUID(),
				sliceIds: [slice.id],
				sourceRef: `refs/heads/change-${blocked.change.id}/slice-${slice.id}-unaccepted-blocker`,
			}
			blocker = await prepareLazySliceBranch({
				store: blocked.store,
				change: blocked.change,
				slice,
				revision: blocked.revision,
				base: blocked.base,
				operation,
			})
			workspace = await prepareOwnedWorktree({
				store: blocked.store,
				operation: blocker.operation,
				copyToWorktree: [],
			})
		}),
	)
	beforeEach(() =>
		bounded('Blocker actual child', async () => {
			const now = new Date().toISOString()
			produced = await runOwnedExecution({
				store: blocked.store,
				git: createRepoGit(blocked.repo.work),
				operation: blocker.operation,
				workspacePath: workspace.worktreePath,
				inputApplicationReceiptId: workspace.inputApplicationReceiptId,
				attempt: {
					id: attemptId,
					changeId: blocked.change.id,
					operationId: blocker.operation.id,
					ordinal: '1',
					budget: '0',
					recoveryEpisodeId: null,
					reworkEpisodeId: null,
					grantId: null,
					consumedAt: now,
				},
				destinationKey: blocker.operation.id,
				instructions: 'unchanged blocker',
				contextSnapshot: {},
				maxConcurrent: 1,
				commitCount: async () => 0,
				checkControl: async () => (lifetime.signal.aborted ? 'stopping' : 'running'),
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					configIdentity: 'fixture-node',
					instructions: 'unchanged blocker',
					contextSnapshot: {},
					launch: async ({ outputPath }) => {
						const child = spawnHarness(
							process.execPath,
							[
								'-e',
								"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.explanation='Actual unchanged blocker';fs.writeFileSync(p,JSON.stringify(o))",
								outputPath,
							],
							{ cwd: workspace.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
						)
						const closed = lifetime.retain(waitForChildClose(child))
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						return { child, closed, waitForExit: waitForChildExit(child) }
					},
				}),
			})
			expect(produced.candidate).not.toBeNull()
		}),
	)
	beforeEach(() =>
		bounded('Blocker Gate', async () => {
			if (!produced.candidate) throw new Error('Real blocker producer did not admit a Candidate.')
			gate = await runCandidateGates({
				store: blocked.store,
				projectRoot: blocked.repo.work,
				workspace: workspace.worktreePath,
				candidateId: produced.candidate.id,
				attemptId,
				step: 'implement',
				signal: lifetime.signal,
			})
			expect(gate.gate.status).toBe('empty')
		}),
	)
	beforeEach(() =>
		bounded('Blocker checkpoint', async () => {
			if (!produced.candidate) throw new Error('Blocker Candidate missing.')
			checkpoint = await createOperationCheckpoint({
				store: blocked.store,
				changeId: blocked.change.id,
				operationId: blocker.operation.id,
				candidateId: produced.candidate.id,
				gateContext: {
					changeId: blocked.change.id,
					projectRoot: blocked.repo.work,
					workspace: workspace.worktreePath,
					candidateId: produced.candidate.id,
					attemptId,
					step: 'implement',
					gateId: gate.gate.id,
				},
			})
		}),
	)
	beforeEach(() =>
		bounded('Blocker human approval', async () => {
			const approved = await approveOperationCheckpoint({
				store: blocked.store,
				changeId: blocked.change.id,
				operationId: blocker.operation.id,
				checkpointId: checkpoint.checkpoint.id,
				decidedBy: 'fixture-human',
			})
			const decision = (await blocked.store.readHistory(decisionSchema)).find(
				(row) => row.checkpointId === checkpoint.checkpoint.id,
			)!
			if (!produced.candidate || !decision) throw new Error('Actual blocker approval proof missing.')
			await blocked.store.insertImmutable(receiptSchema, {
				...blocked.receipt('slice-accepted', approved.id),
				sourceId: approved.expectedSource,
				baseId: approved.expectedBase,
				payload: {
					sliceId: blocked.slices[1]!.id,
					revisionId: approved.revisionId,
					operationId: approved.id,
					candidateId: produced.candidate.id,
					checkpointId: checkpoint.checkpoint.id,
					decisionId: decision.id,
				},
			})
		}),
	)
	test('accepted current blocker permits the exact dependent branch and read-only replay', () =>
		lifetime.run(async () => {
			const result = await prepare({}, blocked)
			expect(result).toMatchObject({ branch: blocked.branch, replayed: false })
			const bytes = await readFile(blocked.filePath)
			const git = createRepoGit(blocked.repo.work)
			const refs = await git.readRefInventory()
			expect(await prepare({}, blocked)).toMatchObject({ replayed: true })
			expect(await readFile(blocked.filePath)).toEqual(bytes)
			expect(await git.readRefInventory()).toEqual(refs)
		}))

	describe('unresolved Finding from actual current Audit', () => {
		let audit: Awaited<ReturnType<typeof runReadOnlyAssessment>>
		let findings: Awaited<ReturnType<typeof persistAssessmentReportFindings>>
		beforeEach(() =>
			bounded('Original Audit', async () => {
				if (!produced.candidate) throw new Error('Actual Finding producer Candidate missing.')
				audit = await runReadOnlyAssessment({
					store: blocked.store,
					git: createRepoGit(blocked.repo.work),
					changeId: blocked.change.id,
					operationId: blocker.operation.id,
					candidateId: produced.candidate.id,
					resourceId: produced.resource.id,
					workspacePath: workspace.worktreePath,
					role: 'audit',
					signal: lifetime.signal,
					runRole: async () => ({
						exitCode: 0,
						raw: JSON.stringify({
							result: 'findings',
							summary: 'Current unresolved Finding',
							findings: [
								{
									title: 'Review hold',
									detail: 'Requires independent verification',
									severity: 'blocker',
									paths: [],
								},
							],
						}),
					}),
				})
			}),
		)
		beforeEach(() =>
			bounded('Original Finding persistence', async () => {
				findings = await persistAssessmentReportFindings({
					store: blocked.store,
					assessmentId: audit.assessment.id,
					signal: lifetime.signal,
				})
				expect(findings).toHaveLength(1)
			}),
		)
		test('unresolved current Finding refuses dependent admission without JSON or ref changes', () =>
			lifetime.run(async () => {
				expect(await listCurrentFindings({ store: blocked.store, changeId: blocked.change.id })).toEqual(
					findings,
				)
				expect(findings[0]!.finding).toMatchObject({
					operationId: blocker.operation.id,
					disposition: 'unresolved',
				})
				expect(findings[0]!.payload).toMatchObject({
					candidateId: produced.candidate!.id,
					revisionId: blocked.revision.id,
					sourceKey: audit.assessment.sourceKey,
				})
				const bytes = await readFile(blocked.filePath)
				const git = createRepoGit(blocked.repo.work)
				const remoteGit = createRepoGit(blocked.repo.bare)
				const refs = await git.readRefInventory()
				const remoteRefs = await remoteGit.readRefInventory()
				await expect(prepare({}, blocked)).rejects.toThrow('Lazy Slice has unresolved Finding holds.')
				expect(await readFile(blocked.filePath)).toEqual(bytes)
				expect(await git.readRefInventory()).toEqual(refs)
				expect(await remoteGit.readRefInventory()).toEqual(remoteRefs)
				expect(await blocked.store.read(operationSchema, blocked.operation.id)).toBeNull()
				expect(await blocked.store.read(sliceSchema, blocked.slice.id)).toEqual(blocked.slice)
				expect(
					(await blocked.store.readHistory(receiptSchema)).filter(
						(row) =>
							row.kind === 'workflow-slice-branch-planned' && row.payload.sliceId === blocked.slice.id,
					),
				).toHaveLength(0)
			}))
	})
})
