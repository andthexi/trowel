import { spawn, type ChildProcess } from 'node:child_process'
import { chmod, link, lstat, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'

import { afterEach, describe, expect, test } from 'vitest'

import { withJobLifecycleLock } from './repository.ts'

type ChildExit = { code: number | null; signal: string | null }
type ChildWaiter = { resolve: () => void; reject: (error: Error) => void; timer: ReturnType<typeof setTimeout> }
type ManagedChild = {
	process: ChildProcess
	closed: Promise<ChildExit>
	stdout: string
	stderr: string
	fatalMessage: string | undefined
	events: Set<string>
	waiters: Map<string, ChildWaiter[]>
	waitForEvent: (event: string) => Promise<void>
}

const roots = new Set<string>()
const children = new Set<ManagedChild>()
const jobId = '40000000-0000-4000-8000-000000000001'
const otherJobId = '40000000-0000-4000-8000-000000000002'

async function createRoot(): Promise<string> {
	const tempDirectory = process.env.TMPDIR
	if (!tempDirectory) throw new Error('TMPDIR must be set for lifecycle lock tests.')
	const root = await mkdtemp(join(tempDirectory, 'trowel-lifecycle-lock-'))
	roots.add(root)
	return root
}

function startChild(stateFile: string, childJobId: string, behavior: 'hold' | 'complete'): ManagedChild {
	const repositoryUrl = new URL('./repository.ts', import.meta.url).href
	const script = `
process.umask(0o077)
const [stateFile, jobId, behavior] = process.argv.slice(1)
try {
  const { withJobLifecycleLock } = await import(${JSON.stringify(repositoryUrl)})
  await withJobLifecycleLock(stateFile, jobId, async () => {
    console.log(JSON.stringify({ event: 'acquired' }))
    if (behavior === 'hold') await new Promise(() => { setInterval(() => {}, 1000) })
    return 'complete'
  })
  console.log(JSON.stringify({ event: 'completed' }))
} catch (error) {
  console.log(JSON.stringify({ event: 'error', message: String(error) }))
  process.exitCode = 1
}
`
	const processHandle = spawn(
		process.execPath,
		['--no-warnings', '--import', 'tsx/esm', '--input-type=module', '-e', script, stateFile, childJobId, behavior],
		{
			cwd: process.cwd(),
			env: { PATH: process.env.PATH ?? '', TMPDIR: process.env.TMPDIR ?? '' },
			stdio: ['ignore', 'pipe', 'pipe'],
		},
	)
	const managed: ManagedChild = {
		process: processHandle,
		closed: Promise.resolve({ code: null, signal: null }),
		stdout: '',
		stderr: '',
		fatalMessage: undefined,
		events: new Set(),
		waiters: new Map(),
		waitForEvent: async () => undefined,
	}
	managed.closed = new Promise((resolve) => {
		processHandle.once('close', (code, signal) => resolve({ code, signal }))
	})
	const rejectWaiters = (error: Error): void => {
		for (const waiters of managed.waiters.values()) {
			for (const waiter of waiters) {
				clearTimeout(waiter.timer)
				waiter.reject(error)
			}
		}
		managed.waiters.clear()
	}
	const deliver = (event: string): void => {
		managed.events.add(event)
		for (const waiter of managed.waiters.get(event) ?? []) {
			clearTimeout(waiter.timer)
			waiter.resolve()
		}
		managed.waiters.delete(event)
	}
	managed.waitForEvent = (event) => {
		if (managed.events.has(event)) return Promise.resolve()
		if (managed.fatalMessage) return Promise.reject(new Error(managed.fatalMessage))
		return new Promise((resolve, reject) => {
			const timer = setTimeout(() => {
				const waiters = managed.waiters.get(event) ?? []
				managed.waiters.set(
					event,
					waiters.filter((waiter) => waiter.timer !== timer),
				)
				reject(new Error(`Child did not emit '${event}' within 5000 ms. stdout=${managed.stdout} stderr=${managed.stderr}`))
			}, 5000)
			const waiters = managed.waiters.get(event) ?? []
			waiters.push({ resolve, reject, timer })
			managed.waiters.set(event, waiters)
		})
	}
	let partialLine = ''
	processHandle.stdout?.on('data', (chunk: Buffer) => {
		managed.stdout += chunk.toString()
		partialLine += chunk.toString()
		const lines = partialLine.split('\n')
		partialLine = lines.pop() ?? ''
		for (const line of lines) {
			try {
				const message = JSON.parse(line) as { event?: string; message?: string }
				if (message.event === 'error') {
					managed.fatalMessage = message.message ?? 'Child reported an error.'
					rejectWaiters(new Error(managed.fatalMessage))
				} else if (message.event) deliver(message.event)
			} catch {
				void 0
			}
		}
	})
	processHandle.stderr?.on('data', (chunk: Buffer) => {
		managed.stderr += chunk.toString()
	})
	processHandle.once('error', (error) => {
		managed.fatalMessage = error.message
		rejectWaiters(error)
	})
	processHandle.once('close', () => {
		if (partialLine) {
			try {
				const message = JSON.parse(partialLine) as { event?: string; message?: string }
				if (message.event === 'error') managed.fatalMessage = message.message ?? 'Child reported an error.'
				else if (message.event) deliver(message.event)
			} catch {
				void 0
			}
		}
		if (managed.waiters.size > 0)
			rejectWaiters(new Error(`Child closed before emitting an expected event. stdout=${managed.stdout} stderr=${managed.stderr}`))
	})
	children.add(managed)
	return managed
}

async function terminateChild(child: ManagedChild): Promise<void> {
	if (child.process.exitCode === null && child.process.signalCode === null && child.process.pid !== undefined)
		child.process.kill('SIGKILL')
	await child.closed
}

afterEach(async () => {
	const failures: unknown[] = []
	for (const child of children) {
		try {
			await terminateChild(child)
		} catch (error) {
			failures.push(error)
		}
	}
	children.clear()
	for (const root of roots) {
		try {
			await rm(root, { recursive: true, force: true })
		} catch (error) {
			failures.push(error)
		}
	}
	roots.clear()
	if (failures.length > 0) throw new AggregateError(failures, 'Lifecycle lock test cleanup failed.')
}, 10_000)

describe('native per-job lifecycle lock process boundary', () => {
	test('rejects independent contention, permits distinct jobs, and survives owner death without replacing the lockfile', async () => {
		const root = await createRoot()
		const stateFile = join(root, 'private', 'state.json')
		const child = startChild(stateFile, jobId, 'hold')
		await child.waitForEvent('acquired')
		const lockDirectory = join(root, 'private', 'locks')
		const lockPath = join(lockDirectory, `job-${jobId}.lock`)
		const before = await lstat(lockPath)
		expect(before.isFile()).toBe(true)
		expect(before.nlink).toBe(1)
		expect(before.mode & 0o777).toBe(0o600)

		let contendedCallbackRan = false
		await expect(
			withJobLifecycleLock(stateFile, jobId, async () => {
				contendedCallbackRan = true
			}),
		).rejects.toMatchObject({ code: 'operation-conflict' })
		expect(contendedCallbackRan).toBe(false)

		let independentCallbackRan = false
		await withJobLifecycleLock(stateFile, otherJobId, async () => {
			independentCallbackRan = true
		})
		expect(independentCallbackRan).toBe(true)
		expect((await lstat(join(lockDirectory, `job-${otherJobId}.lock`))).isFile()).toBe(true)

		expect(child.process.kill('SIGKILL')).toBe(true)
		const childExit = await child.closed
		expect(childExit).toEqual({ code: null, signal: 'SIGKILL' })
		let reacquired = false
		await withJobLifecycleLock(stateFile, jobId, async () => {
			reacquired = true
		})
		expect(reacquired).toBe(true)
		const after = await lstat(lockPath)
		expect({ dev: after.dev, ino: after.ino, nlink: after.nlink, mode: after.mode & 0o777 }).toEqual({
			dev: before.dev,
			ino: before.ino,
			nlink: before.nlink,
			mode: before.mode & 0o777,
		})
		process.stdout.write(
			JSON.stringify({
				evidence: 'synthetic-test-fixture-only',
				readinessEvent: 'acquired',
				childPid: child.process.pid,
				childExit,
				lockBefore: { dev: before.dev, ino: before.ino, nlink: before.nlink, mode: before.mode & 0o777 },
				lockAfter: { dev: after.dev, ino: after.ino, nlink: after.nlink, mode: after.mode & 0o777 },
			}) + '\n',
		)
	}, 5000)

	test('releases the native lock on normal child exit', async () => {
		const root = await createRoot()
		const stateFile = join(root, 'private', 'state.json')
		const child = startChild(stateFile, jobId, 'complete')
		await child.waitForEvent('acquired')
		await child.waitForEvent('completed')
		expect(await child.closed).toEqual({ code: 0, signal: null })
		let reacquired = false
		await withJobLifecycleLock(stateFile, jobId, async () => {
			reacquired = true
		})
		expect(reacquired).toBe(true)
	}, 5000)

	test('releases the native lock when the callback throws', async () => {
		const root = await createRoot()
		const stateFile = join(root, 'private', 'state.json')
		const failure = new Error('callback failure')
		await expect(
			withJobLifecycleLock(stateFile, jobId, async () => {
				throw failure
			}),
		).rejects.toBe(failure)
		let reacquired = false
		await withJobLifecycleLock(stateFile, jobId, async () => {
			reacquired = true
		})
		expect(reacquired).toBe(true)
	}, 5000)

	test('rejects foreign symbolic links, hard links, and permissive lockfiles before callbacks', async () => {
		const root = await createRoot()
		const privateDirectory = join(root, 'private')
		const lockDirectory = join(privateDirectory, 'locks')
		const stateFile = join(privateDirectory, 'state.json')
		const lockPath = join(lockDirectory, `job-${jobId}.lock`)
		const foreignPath = join(root, 'foreign-data')
		const foreignBytes = 'keep this exact content'
		await mkdir(lockDirectory, { recursive: true, mode: 0o700 })
		await writeFile(foreignPath, foreignBytes, { mode: 0o600 })
		let callbackRan = false
		const run = async (): Promise<void> => {
			await withJobLifecycleLock(stateFile, jobId, async () => {
				callbackRan = true
			})
		}
		let positiveControlCallbackRan = false
		await withJobLifecycleLock(stateFile, otherJobId, async () => {
			positiveControlCallbackRan = true
		})
		expect(positiveControlCallbackRan).toBe(true)

		await symlink(foreignPath, lockPath)
		await expect(run()).rejects.toBeDefined()
		expect(callbackRan).toBe(false)
		expect(await readFile(foreignPath, 'utf8')).toBe(foreignBytes)

		await rm(lockPath)
		await link(foreignPath, lockPath)
		await expect(run()).rejects.toMatchObject({ code: 'permission-denied' })
		expect(callbackRan).toBe(false)
		expect((await lstat(lockPath)).nlink).toBe(2)
		expect(await readFile(foreignPath, 'utf8')).toBe(foreignBytes)

		await rm(lockPath)
		await writeFile(lockPath, foreignBytes, { mode: 0o600 })
		await chmod(lockPath, 0o640)
		await expect(run()).rejects.toMatchObject({ code: 'permission-denied' })
		expect(callbackRan).toBe(false)
		expect(await readFile(lockPath, 'utf8')).toBe(foreignBytes)
	}, 5000)
})
