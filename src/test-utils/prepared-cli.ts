import { spawn, type ChildProcess } from 'node:child_process'
import type { Writable } from 'node:stream'
import { fileURLToPath } from 'node:url'

export type CliOutcome = { code: number | null; signal: string | null; stdout: string; stderr: string }
export type PreparedCli = {
	child: ChildProcess
	ready: Promise<void>
	result: Promise<CliOutcome>
	release(input?: string): void
	stop(): void
}

export function prepareCli(args: {
	commandModule: URL
	entry: URL
	argv: string[]
	cwd: string
	env: Record<string, string | undefined>
	signal?: AbortSignal
}): PreparedCli {
	const script = `import { writeSync, createReadStream } from 'node:fs'; import { fileURLToPath } from 'node:url'; const entry=process.argv[2],argv=process.argv.slice(3); await import(process.argv[1]); writeSync(3, 'READY'+String.fromCharCode(10)); for await (const _ of createReadStream(null, {fd:4,autoClose:false})) break; process.argv=[process.execPath,fileURLToPath(entry),...argv]; await import(entry);`
	const child = spawn(
		process.execPath,
		[
			'--import',
			import.meta.resolve('tsx'),
			'--input-type=module',
			'-e',
			script,
			args.commandModule.href,
			args.entry.href,
			...args.argv,
		],
		{ cwd: args.cwd, env: args.env, stdio: ['pipe', 'pipe', 'pipe', 'pipe', 'pipe'] },
	)
	let stdout = '',
		stderr = '',
		stdoutEnded = false,
		stderrEnded = false,
		released = false,
		acknowledged = false
	child.stdout!.setEncoding('utf8').on('data', (chunk: string) => {
		stdout += chunk
	})
	child.stderr!.setEncoding('utf8').on('data', (chunk: string) => {
		stderr += chunk
	})
	child.stdout!.on('end', () => {
		stdoutEnded = true
	})
	child.stderr!.on('end', () => {
		stderrEnded = true
	})
	const control = child.stdio[4] as Writable
	const release = (input = '') => {
		if (released) return
		if (!acknowledged) throw new Error('CLI cannot run before actual imports acknowledge readiness.')
		released = true
		child.stdin!.end(input)
		control.end('run')
	}
	const abort = () => {
		if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM')
	}
	args.signal?.addEventListener('abort', abort, { once: true })
	child.stdin!.on('error', () => {})
	control.on('error', () => {})
	const result = new Promise<CliOutcome>((resolve, reject) => {
		child.once('error', reject)
		child.once('close', (code, signal) => {
			args.signal?.removeEventListener('abort', abort)
			if (!stdoutEnded || !stderrEnded) reject(new Error('Actual CLI closed before both output streams ended.'))
			else resolve({ code, signal, stdout, stderr })
		})
	})
	const ready = new Promise<void>((resolve, reject) => {
		const deadline = setTimeout(() => {
			abort()
			reject(new Error('Actual CLI imports exceeded original 5000ms operation guard.'))
		}, 5_000)
		let acknowledgment = ''
		const stream = child.stdio[3]
		if (!stream || !('on' in stream)) {
			clearTimeout(deadline)
			abort()
			reject(new Error('CLI readiness pipe is missing.'))
			return
		}
		stream.on('data', (chunk: Buffer) => {
			acknowledgment += chunk.toString()
			if (acknowledgment === 'READY\n') {
				acknowledged = true
				clearTimeout(deadline)
				resolve()
			}
		})
		stream.on('error', (error) => {
			clearTimeout(deadline)
			abort()
			reject(error)
		})
		void result.then(
			(outcome) => {
				clearTimeout(deadline)
				reject(
					new Error(
						`CLI imports failed before readiness (${fileURLToPath(args.commandModule)}): ${outcome.stderr}`,
					),
				)
			},
			(error) => {
				clearTimeout(deadline)
				reject(error)
			},
		)
	})
	void result.catch(() => undefined)
	void ready.catch(() => undefined)
	if (args.signal?.aborted) abort()
	return { child, ready, result, release, stop: abort }
}
