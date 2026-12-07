import { type ChildProcess, spawn } from 'node:child_process'
import type { Writable } from 'node:stream'

import { tryExec } from '../utils/shell.ts'
import type { HarnessSpawnHandle } from './types.ts'

export type HarnessChannel = 'stdout' | 'stderr'
export type ChildCloseStatus = { code: number; signal: string | null }
type RetainedProcessWaits = { exit: Promise<number>; close: Promise<ChildCloseStatus> }
type HarnessChannelRouter = { channel(stream: HarnessChannel): Writable; finish(): Promise<void> }

const retainedWaits = new WeakMap<ChildProcess, RetainedProcessWaits>()
const outputFlushers = new WeakMap<ChildProcess, () => Promise<void>>()

export function registerOutputFlusher(child: ChildProcess, flush: () => Promise<void>): void {
	outputFlushers.set(child, flush)
}

function retainProcessWaits(child: ChildProcess): RetainedProcessWaits {
	const existing = retainedWaits.get(child)
	if (existing) return existing
	const waits: RetainedProcessWaits = {
		exit: new Promise<number>((resolve, reject) => {
			child.once('error', reject)
			child.once('exit', (code) => resolve(code ?? -1))
		}),
		close: new Promise<ChildCloseStatus>((resolve, reject) => {
			child.once('error', reject)
			child.once('close', (code, signal) => resolve({ code: code ?? -1, signal }))
		}),
	}
	void waits.exit.catch(() => undefined)
	void waits.close.catch(() => undefined)
	retainedWaits.set(child, waits)
	return waits
}

export function waitForChildExit(child: ChildProcess): Promise<number> {
	return retainProcessWaits(child).exit
}

export function waitForChildClose(child: ChildProcess): Promise<ChildCloseStatus> {
	return retainProcessWaits(child).close
}

export function spawnHarness(
	command: string,
	args: string[],
	opts: { cwd: string; stdio: 'inherit' | ['pipe', 'pipe', 'pipe']; env?: Record<string, string | undefined> },
): ChildProcess {
	const child = spawn(command, args, { cwd: opts.cwd, env: opts.env ?? process.env, stdio: opts.stdio })
	retainProcessWaits(child)
	return child
}

function pipeHarnessOutput(child: ChildProcess, logStream: Writable): void {
	const router = logStream as Partial<HarnessChannelRouter>
	if (typeof router.channel === 'function') {
		child.stdout?.pipe(router.channel('stdout'), { end: false })
		child.stderr?.pipe(router.channel('stderr'), { end: false })
		return
	}
	child.stdout?.pipe(logStream, { end: false })
	child.stderr?.pipe(logStream, { end: false })
}

export function flushOutputStreams(child: ChildProcess, logStream: Writable): Promise<void> {
	const waits = retainProcessWaits(child)
	return waits.close.then(async () => {
		const registered = outputFlushers.get(child)
		if (registered) return registered()
		const router = logStream as Partial<HarnessChannelRouter>
		if (typeof router.finish === 'function') return router.finish()
		if (logStream.writableFinished) return
		if (logStream.destroyed) throw new Error('captured output stream was destroyed before flush')
		await new Promise<void>((resolve, reject) => {
			const onError = (error: Error): void => reject(error)
			logStream.once('error', onError)
			logStream.write('', (error?: Error | null) => {
				logStream.removeListener('error', onError)
				if (error) reject(error)
				else resolve()
			})
		})
	})
}

function printSpawnHandle(child: ChildProcess, logStream: Writable, prompt?: string): HarnessSpawnHandle {
	if (prompt !== undefined) child.stdin?.write(prompt)
	child.stdin?.end()
	const waitForExit = waitForChildExit(child).then(async (code) => {
		await flushOutputStreams(child, logStream)
		return code
	})
	void waitForExit.catch(() => undefined)
	return { child, waitForExit }
}

export function spawnPrintCommand(
	command: string,
	commandArgs: string[],
	opts: { cwd: string; prompt?: string; logStream: Writable },
): HarnessSpawnHandle {
	const child = spawnHarness(command, commandArgs, { cwd: opts.cwd, stdio: ['pipe', 'pipe', 'pipe'] })
	pipeHarnessOutput(child, opts.logStream)
	return printSpawnHandle(child, opts.logStream, opts.prompt)
}

export async function detectCliVersion(
	command: string,
	flags: string[],
): Promise<{ installed: boolean; version?: string }> {
	for (const flag of flags) {
		const r = await tryExec(command, [flag])
		if (!r.ok) continue
		const m = `${r.stdout}\n${r.stderr}`.match(/(\d+\.\d+\.\d+)/)
		return { installed: true, version: m?.[1] }
	}
	return { installed: false }
}
