import { mkdir, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { describe, test, expect, beforeEach, afterEach } from 'vitest'

import {
	type Lane,
	allocateNextLaneId,
	computeLaneState,
	laneBranchName,
	laneWorktreePath,
	listLanes,
	markLaneClosed,
	readLane,
	writeLane,
} from './lanes.ts'

const { mkdtemp, rm, readFile } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')
const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')

function lane(overrides: Partial<Lane> = {}): Lane {
	const id = '1'
	const title = 'Add cache invalidation'
	const defaults: Lane = {
		schemaVersion: 1,
		id,
		title,
		branch: laneBranchName(id, title),
		targetBranch: 'main',
		worktreePath: laneWorktreePath('/tmp/project', id),
		createdAt: '2026-01-01T00:00:00.000Z',
		closedAt: null,
		mergedAt: null,
	}
	return { ...defaults, ...overrides }
}

describe('lanes', () => {
	let root: string

	beforeEach(async () => {
		root = await mkdtemp(path.join(tmpdir(), 'trowel-lanes-'))
		await mkdir(path.join(root, '.trowel'))
		await writeFile(
			path.join(root, '.trowel/config.json'),
			JSON.stringify({ storage: { type: 'json', path: 'state.json' }, harness: { type: 'claude' } }),
		)
	})

	afterEach(async () => {
		await rm(root, { recursive: true, force: true })
	})

	test('laneBranchName matches lane-<id>-<slug(title)> and allows empty slug', () => {
		expect(laneBranchName('17', 'Add cache invalidation')).toBe('lane-17-add-cache-invalidation')
		expect(laneBranchName('17', '!!!')).toBe('lane-17-')
	})

	test('allocateNextLaneId uses Repo counter, independent of old open/closed metadata', async () => {
		await writeLane(root, lane({ id: '1', closedAt: null }))
		await writeLane(root, lane({ id: '2', closedAt: '2026-01-02T00:00:00.000Z', mergedAt: '2026-01-02T00:00:00.000Z' }))
		expect(await allocateNextLaneId(root)).toBe('1')
		expect(await allocateNextLaneId(root)).toBe('2')
	})

	test('listLanes returns newest first by createdAt and includes closed lanes', async () => {
		await writeLane(root, lane({ id: '1', createdAt: '2026-01-01T00:00:00.000Z' }))
		await writeLane(
			root,
			lane({
				id: '2',
				createdAt: '2026-01-02T00:00:00.000Z',
				closedAt: '2026-01-03T00:00:00.000Z',
				mergedAt: '2026-01-03T00:00:00.000Z',
			}),
		)
		expect((await listLanes(root)).map((l) => l.id)).toEqual(['2', '1'])
	})

	test('readLane ignores preserved malformed legacy metadata, using only Repo authority', async () => {
		await mkdir(path.join(root, '.trowel', 'lanes'), { recursive: true })
		await writeFile(path.join(root, '.trowel', 'lanes', '1.json'), '{"id":1}', 'utf8')
		await allocateNextLaneId(root)
		expect(await readLane(root, '1')).toBeNull()
		expect(await readFile(path.join(root, '.trowel', 'lanes', '1.json'), 'utf8')).toBe('{"id":1}')
	})

	test('readLane ignores obsolete baseRef metadata from older Lane records', async () => {
		await writeLane(root, lane({ id: '1' }))
		await mkdir(path.join(root, '.trowel', 'lanes'), { recursive: true })
		await writeFile(
			path.join(root, '.trowel', 'lanes', '1.json'),
			`${JSON.stringify({ ...lane({ id: '1' }), baseRef: 'HEAD' }, null, 2)}\n`,
			'utf8',
		)

		const parsed = await readLane(root, '1')

		expect(parsed).toMatchObject({ id: '1', targetBranch: 'main' })
		expect(parsed).not.toHaveProperty('baseRef')
	})

	test('markLaneClosed records closedAt and mergedAt without deleting metadata', async () => {
		await writeLane(root, lane({ id: '1' }))
		await markLaneClosed(root, '1', '2026-01-04T00:00:00.000Z')
		expect(await readLane(root, '1')).toMatchObject({ closedAt: '2026-01-04T00:00:00.000Z', mergedAt: '2026-01-04T00:00:00.000Z' })
	})

	test('computeLaneState distinguishes closed, dirty, missing branch, and missing worktree', async () => {
		const open = lane({ id: '1', branch: 'lane-1-x', worktreePath: '/tmp/lane-1' })
		await expect(computeLaneState(root, { ...open, closedAt: '2026-01-01T00:00:00.000Z' }, noopGitOps())).resolves.toBe('closed')
		await expect(computeLaneState(root, open, noopGitOps({ localBranchExists: async () => false }))).resolves.toBe('missing-branch')
		await expect(computeLaneState(root, open, noopGitOps({ worktreeList: async () => [] }))).resolves.toBe('missing-worktree')
		await expect(
			computeLaneState(
				root,
				open,
				noopGitOps({
					worktreeList: async () => [{ path: '/tmp/lane-1', branch: 'lane-1-x', head: '1' }],
					isWorkingTreeCleanIn: async () => false,
				}),
			),
		).resolves.toBe('dirty')
	})
})
