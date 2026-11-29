import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, describe, expect, test, vi } from 'vitest'

import { laneSchema, receiptSchema, type LaneRecord, type ReceiptRecord } from './models.ts'
import { WorkflowStore } from './workflow-store.ts'

const stores: WorkflowStore[] = []
afterEach(async () => { vi.restoreAllMocks(); await Promise.all(stores.map((store) => store.close())); stores.length = 0 })

async function fixture() {
	const root = await mkdtemp(path.join(process.env.TMPDIR!, 'workflow-validation-'))
	const identity = { projectRoot: root, projectId: 'validation-regression', filePath: path.join(root, 'workflow.json') }
	const store = await WorkflowStore.open({ ...identity, initialize: true }); stores.push(store)
	const lane: LaneRecord = { id: '1', title: 'Lane', targetBranch: 'main', branch: 'lane-1', worktreePath: root, createdAt: '2026-11-24T00:00:00.000Z', closedAt: null, mergedAt: null, metadata: {} }
	return { identity, store, lane }
}
function receipt(): ReceiptRecord {
	return { id: randomUUID(), changeId: '1', operationId: null, kind: 'validation-test', sourceId: null, baseId: null, payload: {}, createdAt: '2026-11-24T00:00:00.000Z' }
}
const unknownMessage = "Invalid 'trowelLane' record: is not in the list: [id,title,targetBranch,branch,worktreePath,createdAt,closedAt,mergedAt,metadata]; is not in the list: [id,title,targetBranch,branch,worktreePath,createdAt,closedAt,mergedAt,metadata]"

describe('WorkflowStore compiled validation', () => {
	test('standalone reads reload current rows without rewriting the backing file or returning aliases', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane)
		const before = await readFile(f.identity.filePath), inode = await stat(f.identity.filePath)
		const found = (await f.store.read(laneSchema, '1'))!
		found.metadata.caller = true
		expect(await f.store.list(laneSchema)).toEqual([f.lane])
		expect(await f.store.readMarker()).toMatchObject({ projectId: f.identity.projectId })
		expect(await readFile(f.identity.filePath)).toEqual(before)
		expect((await stat(f.identity.filePath)).ino).toBe(inode.ino)
		const other = await WorkflowStore.open(f.identity); stores.push(other)
		await other.appendReceiptAndTransition(laneSchema, '1', { title: 'Lane' }, receipt(), (row) => ({ ...row, title: 'Fresh native write' }))
		const after = await readFile(f.identity.filePath), updated = await stat(f.identity.filePath)
		expect(await f.store.read(laneSchema, '1')).toEqual({ ...f.lane, title: 'Fresh native write' })
		expect(await f.store.readHistory(laneSchema)).toEqual([{ ...f.lane, title: 'Fresh native write' }])
		expect(await readFile(f.identity.filePath)).toEqual(after)
		expect((await stat(f.identity.filePath)).ino).toBe(updated.ino)
	})

	test('session reads stay detached and revalidate current adapter values after each write and reopen', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane)
		await f.store.withSession(async () => {
			const row = (await f.store.read(laneSchema, f.lane.id))!
			row.metadata.injected = 'caller-only'
			expect(await f.store.read(laneSchema, f.lane.id)).toEqual(f.lane)
			const listed = await f.store.list(laneSchema)
			listed[0]!.metadata.injected = 'list-caller-only'
			expect(await f.store.list(laneSchema)).toEqual([f.lane])
			await f.store.appendReceiptAndTransition(laneSchema, f.lane.id, { title: f.lane.title }, receipt(), (current) => ({ ...current, title: 'Current' }))
			expect(await f.store.read(laneSchema, f.lane.id)).toEqual({ ...f.lane, title: 'Current' })
			expect(await f.store.list(laneSchema)).toEqual([{ ...f.lane, title: 'Current' }])
		})
		await f.store.close()
		const reopened = await WorkflowStore.open(f.identity); stores.push(reopened)
		await reopened.withSession(async () => {
			expect(await reopened.read(laneSchema, f.lane.id)).toEqual({ ...f.lane, title: 'Current' })
			await expect(reopened.read(laneSchema, '01')).rejects.toMatchObject({ code: 'invalid-record' })
		})
	})

	test('a warmed session read rejects newly loaded malformed rows without rewriting their bytes', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane)
		await f.store.withSession(async () => { expect(await f.store.read(laneSchema, '1')).toEqual(f.lane) })
		const data = JSON.parse(await readFile(f.identity.filePath, 'utf8'))
		data.trowelLane['1'].title = 42
		const bytes = JSON.stringify(data)
		await writeFile(f.identity.filePath, bytes)
		await expect(f.store.withSession(() => f.store.read(laneSchema, '1'))).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await readFile(f.identity.filePath, 'utf8')).toBe(bytes)
		await expect(f.store.withSession(() => f.store.list(laneSchema))).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await readFile(f.identity.filePath, 'utf8')).toBe(bytes)
	})

	test('expired async session context refuses stale reads and writes after another Repo handle changes', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane)
		const other = await WorkflowStore.open(f.identity); stores.push(other)
		let release!: () => void
		const released = new Promise<void>((resolve) => { release = resolve })
		let escaped!: Promise<LaneRecord | null>
		let escapedWrite!: Promise<LaneRecord>
		await f.store.withSession(async () => {
			escaped = released.then(() => f.store.read(laneSchema, f.lane.id))
			escapedWrite = released.then(() => f.store.appendReceiptAndTransition(laneSchema, f.lane.id,
				{ title: 'Lane' }, receipt(), (row) => ({ ...row, title: 'Escaped stale write' })))
			expect(await f.store.read(laneSchema, f.lane.id)).toEqual(f.lane)
		})
		await other.appendReceiptAndTransition(laneSchema, f.lane.id, { title: 'Lane' }, receipt(), (row) => ({ ...row, title: 'Other Repo current' }))
		const bytes = await readFile(f.identity.filePath)
		release()
		await Promise.all([escaped, escapedWrite].map(async (work) => {
			await expect(work).rejects.toMatchObject({ code: 'stale-transition', message: expect.stringContaining('session has ended') })
		}))
		expect(await readFile(f.identity.filePath)).toEqual(bytes)
		expect(await f.store.read(laneSchema, f.lane.id)).toEqual({ ...f.lane, title: 'Other Repo current' })
	})

	test('nested scoped sessions roll back together and restore parent current reads', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane)
		const before = await readFile(f.identity.filePath)
		await expect(f.store.withSession(async () => {
			await f.store.withSession(async () => {
				await f.store.appendReceiptAndTransition(laneSchema, f.lane.id, { title: 'Lane' }, receipt(), (row) => ({ ...row, title: 'Nested' }))
			})
			expect(await f.store.read(laneSchema, f.lane.id)).toEqual({ ...f.lane, title: 'Nested' })
			throw new Error('Rollback outer session')
		})).rejects.toThrow('Rollback outer session')
		expect(await readFile(f.identity.filePath)).toEqual(before)
		expect(await f.store.read(laneSchema, f.lane.id)).toEqual(f.lane)
		expect(await f.store.readHistory(receiptSchema)).toEqual([])
	})

	test('checks every lookup and admitted value across reopen', async () => {
		const f = await fixture()
		await f.store.insertLane(f.lane)
		await expect(f.store.read(laneSchema, '1')).resolves.toEqual(f.lane)
		for (const id of ['01', '0', '-1', '1 ', '01']) {
			await expect(f.store.read(laneSchema, id)).rejects.toMatchObject({ code: 'invalid-record', message: 'Invalid trowelLane row identifier: must be a positive decimal identifier' })
			await expect(f.store.read(laneSchema, '1')).resolves.toEqual(f.lane)
		}
		for (const id of ['2', '3']) {
			await expect(f.store.insertLane({ ...f.lane, id, invented: undefined, other: true } as LaneRecord)).rejects.toMatchObject({ code: 'invalid-record', message: unknownMessage })
			await expect(f.store.insertLane({ ...f.lane, id, title: 42 } as unknown as LaneRecord)).rejects.toMatchObject({ code: 'invalid-record', message: expect.stringContaining("Invalid persisted 'trowelLane' record:") })
			await expect(f.store.insertLane({ ...f.lane, id, createdAt: 'bad' })).rejects.toMatchObject({ code: 'invalid-record', message: expect.stringContaining('must be an ISO UTC timestamp') })
		}
		expect(await f.store.list(laneSchema)).toEqual([f.lane])
		await f.store.close()
		const reopened = await WorkflowStore.open(f.identity); stores.push(reopened)
		await expect(reopened.read(laneSchema, '1')).resolves.toEqual(f.lane)
		await expect(reopened.read(laneSchema, '01')).rejects.toMatchObject({ code: 'invalid-record', message: 'Invalid trowelLane row identifier: must be a positive decimal identifier' })
	})

	test('repeated persisted unknown-key and known-value tamper refusal preserves exact JSON bytes', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane); await f.store.close()
		const original = await readFile(f.identity.filePath, 'utf8')
		for (const tamper of [{ invented: true, other: true }, { title: 42 }, { createdAt: 'bad' }]) {
			const rows = JSON.parse(original) as Record<string, Record<string, unknown>>
			rows.trowelLane!['1'] = { ...f.lane, ...tamper }
			const bytes = JSON.stringify(rows); await writeFile(f.identity.filePath, bytes)
			for (let repeat = 0; repeat < 2; repeat++) {
				await expect(WorkflowStore.open(f.identity)).rejects.toMatchObject({ code: 'invalid-record', message: 'invented' in tamper ? unknownMessage : expect.stringContaining("Invalid persisted 'trowelLane' record:") })
				expect(await readFile(f.identity.filePath, 'utf8')).toBe(bytes)
			}
		}
	})

	test('cached validators preserve immutable conflict, CAS and rollback boundaries', async () => {
		const f = await fixture(); await f.store.insertLane(f.lane)
		const immutable = receipt(); await f.store.insertImmutable(receiptSchema, immutable)
		const transition = receipt()
		await f.store.appendReceiptAndTransition(laneSchema, '1', { title: 'Lane' }, transition, (current) => ({ ...current, title: 'Updated' }))
		const bytes = await readFile(f.identity.filePath)
		await expect(f.store.insertImmutable(receiptSchema, immutable)).rejects.toMatchObject({ code: 'record-conflict' })
		await expect(f.store.appendReceiptAndTransition(laneSchema, '1', { title: 'Lane' }, receipt(), (current) => ({ ...current, title: 'Stale' }))).rejects.toMatchObject({ code: 'stale-transition' })
		await expect(f.store.appendReceiptAndTransition(laneSchema, '1', { title: 'Updated' }, receipt(), (current) => ({ ...current, invented: true }))).rejects.toMatchObject({ code: 'invalid-record' })
		expect(await readFile(f.identity.filePath)).toEqual(bytes)
		await expect(f.store.read(receiptSchema, immutable.id)).resolves.toEqual(immutable)
		await expect(f.store.read(laneSchema, '1')).resolves.toEqual({ ...f.lane, title: 'Updated' })
		await expect(f.store.list(receiptSchema)).resolves.toEqual([immutable, transition])
	})
})
