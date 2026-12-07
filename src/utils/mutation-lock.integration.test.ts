import path from 'node:path'

import { describe, test, expect, afterEach } from 'vitest'

import { withMutationLock } from './mutation-lock.ts'

const { mkdtemp, rm, readdir } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')

const tempDirs: string[] = []

async function makeProjectRoot(): Promise<string> {
	const dir = await mkdtemp(path.join(tmpdir(), 'trowel-lock-'))
	tempDirs.push(dir)
	return dir
}

afterEach(async () => {
	while (tempDirs.length > 0) {
		const d = tempDirs.pop()!
		await rm(d, { recursive: true, force: true })
	}
})

describe('withMutationLock', () => {
	test('runs fn and returns its result when uncontended', async () => {
		const root = await makeProjectRoot()
		const result = await withMutationLock(root, async () => 42)
		expect(result).toBe(42)
		// `.trowel/lock` file is left behind (target of the lock); the `.lock` sibling is cleared.
		const after = await readdir(path.join(root, '.trowel'))
		expect(after).toContain('lock')
		expect(after).not.toContain('lock.lock')
	})

	test('releases the lock even when fn throws', async () => {
		const root = await makeProjectRoot()
		await expect(
			withMutationLock(root, async () => {
				throw new Error('boom')
			}),
		).rejects.toThrow(/boom/)
		// A second acquisition succeeds → release ran in finally.
		const result = await withMutationLock(root, async () => 'ok')
		expect(result).toBe('ok')
	})

	test('serialises overlapping invocations against the same project root', async () => {
		const root = await makeProjectRoot()
		const log: string[] = []
		const slow = withMutationLock(root, async () => {
			log.push('A-start')
			await new Promise((r) => setTimeout(r, 80))
			log.push('A-end')
		})
		// Fire the second one slightly after so it definitely finds the lock held.
		await new Promise((r) => setTimeout(r, 10))
		const fast = withMutationLock(root, async () => {
			log.push('B-start')
			log.push('B-end')
		})
		await Promise.all([slow, fast])
		expect(log).toEqual(['A-start', 'A-end', 'B-start', 'B-end'])
	})
})
