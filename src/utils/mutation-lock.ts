import { mkdir, writeFile } from 'node:fs/promises'
import path from 'node:path'

import lockfile from 'proper-lockfile'

/**
 * Run `fn` while holding trowel's project-wide mutation lock at
 * `<projectRoot>/.trowel/lock`. Mutating orchestrators acquire this around the smallest coherent
 * operation that mutates trowel-managed state; read-only commands (`status`, `list`, `config`,
 * `doctor`) do not.
 *
 * The lock is not reentrant. Storage implementations do not acquire it; callers must avoid nested
 * lock acquisition by placing the lock at the coherent operation boundary. Cross-process and
 * cross-async-context contention uses `proper-lockfile`: on contention, retries with backoff for
 * ~5 s and then throws `Error('trowel busy: another command holds the lock')`. Stale locks (no
 * mtime refresh for 30 s) are reclaimed transparently. See ADR
 * `2026-05-17-file-storage-deterministic-shared-ids.md` and later amendments.
 */
export async function withMutationLock<T>(projectRoot: string, fn: () => Promise<T>): Promise<T> {
	const key = path.resolve(projectRoot)
	const release = await acquireMutationLock(key)
	try {
		return await fn()
	} finally {
		await release()
	}
}

async function acquireMutationLock(key: string): Promise<() => Promise<void>> {
	const trowelDir = path.join(key, '.trowel')
	const lockPath = path.join(trowelDir, 'lock')
	await mkdir(trowelDir, { recursive: true })
	// proper-lockfile locks against an existing path; ensure the target file exists so the lock can
	// pin to it without us racing the create step.
	await ensureFile(lockPath)
	try {
		return await lockfile.lock(lockPath, {
			retries: { retries: 50, minTimeout: 50, maxTimeout: 200, factor: 1.2 },
			stale: 30_000,
		})
	} catch (err) {
		throw mutationLockError(err)
	}
}

function mutationLockError(err: unknown): Error {
	if ((err as { code?: string }).code === 'ELOCKED') return new Error('trowel busy: another command holds the lock')
	return err as Error
}

async function ensureFile(p: string): Promise<void> {
	try {
		await writeFile(p, '', { flag: 'wx' })
	} catch (err) {
		if ((err as { code?: string }).code === 'EEXIST') return
		throw err
	}
}
