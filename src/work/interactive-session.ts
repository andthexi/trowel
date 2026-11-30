import { randomUUID } from 'node:crypto'

import { PipeError, v } from 'valleyed'

import { createHarnessOutputBridge, RepoOutputRouter } from './execution.ts'
import { waitForChildClose, type ChildCloseStatus } from '../harnesses/process.ts'
import type { HarnessSpawnHandle } from '../harnesses/types.ts'
import { maximumOutputChunkBytes } from '../storages/models.ts'

const chunkPipe = v.object({
	kind: v.is('output-chunk' as const), sessionId: v.string(), stream: v.in(['stdout', 'stderr'] as const), sequence: v.string(),
	payload: v.string().pipe(v.custom((s) => Buffer.byteLength(s, 'utf8') <= maximumOutputChunkBytes, 'interactive output chunk too large')),
	encodedBytes: v.number().pipe(v.int()).pipe(v.gte(0)).pipe(v.lte(maximumOutputChunkBytes)),
}).pipe(v.custom((c) => c.encodedBytes === Buffer.byteLength(c.payload, 'utf8'), 'interactive output encoded size differs'))
export type InteractiveOutputEvent = { kind: 'output-chunk'; sessionId: string; stream: 'stdout' | 'stderr'; sequence: string; payload: string; encodedBytes: number }
const parseChunk = v.compile(chunkPipe)

/** Reuse the S3 UTF-8/coalescing/backpressure bridge. Each bounded chunk is
 * durable in its owning Grill/Lane history before accepting more pipe data.
 * Inherited terminals expose no public pipes; no private transcript is claimed.
 * On persistence failure retain the failing bounded payload in memory, drain
 * physical streams without claiming capture, and block result admission. */
export async function observeInteractiveChild(handle: HarnessSpawnHandle, callbacks: {
	append(event: InteractiveOutputEvent): Promise<void>
	stopRequested(): Promise<void>
	terminalObserved(terminal: ChildCloseStatus): void
}): Promise<{ code: number; terminal: ChildCloseStatus; sessionId: string; interrupted: boolean; captured: boolean; failure: unknown; failedChunks: InteractiveOutputEvent[] }> {
	const sessionId = randomUUID(), child = handle.child, closed = waitForChildClose(child)
	const failedChunks: InteractiveOutputEvent[] = []
	let interrupted = false, failure: unknown = null
	const retainFailure = (error: unknown) => { failure ??= error }
	const bridge = createHarnessOutputBridge(new RepoOutputRouter(async (stream, sequence, payload) => {
		const raw = { kind: 'output-chunk' as const, sessionId, stream, sequence, payload, encodedBytes: Buffer.byteLength(payload, 'utf8') }
		const event = parseChunk(raw)
		if (event instanceof PipeError) throw new Error(`Invalid interactive output: ${JSON.stringify(event.messages)}`)
		try { await callbacks.append(event) }
		catch (error) { failedChunks.push(event); throw error }
	}))
	for (const stream of ['stdout', 'stderr'] as const) {
		const source = child[stream], destination = bridge.channel(stream)
		destination.on('error', (error) => {
			retainFailure(error)
			// Failed persistence is a hold, not a capture success. Consume pipes
			// to observe real close rather than deadlock the original child.
			source?.unpipe(destination); source?.resume()
		})
		source?.pipe(destination, { end: false })
	}
	let stopRecord: Promise<void> = Promise.resolve()
	const stop = () => {
		if (interrupted) return
		interrupted = true
		stopRecord = callbacks.stopRequested().catch(retainFailure)
		// Only this exact retained live child; no PID inference or escalation.
		if (child.exitCode === null && child.signalCode === null) child.kill('SIGINT')
	}
	process.on('SIGINT', stop)
	try {
		let code = -1
		try { code = await handle.waitForExit } catch (error) { retainFailure(error) }
		const terminal = await closed
		callbacks.terminalObserved(terminal)
		await stopRecord
		try { await bridge.finish() } catch (error) { retainFailure(error) }
		return { code, terminal, sessionId, interrupted, captured: Boolean(child.stdout || child.stderr), failure, failedChunks }
	} finally { process.removeListener('SIGINT', stop) }
}
