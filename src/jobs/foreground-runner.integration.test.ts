import { spawn } from 'node:child_process'
import type { ChildProcess } from 'node:child_process'
import { chmod, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { Duplex } from 'node:stream'
import { fileURLToPath } from 'node:url'

import { describe, expect, test } from 'vitest'
import type { TestContext } from 'vitest'

type OuterNodeResult = { exitCode: number | null; signal: ChildProcess['signalCode']; stdout: string; stderr: string }
type OwnedOuterNode = {
	pid: number | undefined
	canSignal: (pid: number) => boolean
	ready: Promise<void>
	lifetime: Duplex
	result: Promise<OuterNodeResult>
	stopAndDrain: () => Promise<void>
}

async function privateRoot(prefix = 'trowel-foreground-runner-'): Promise<string> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), prefix))
	await chmod(root, 0o700)
	return root
}

function runOuterNode(script: string, context: TestContext, readyMarker?: string, readyStderrMarker?: string): OwnedOuterNode {
	const supervisor = `
		const { spawn } = await import('node:child_process')
		const { closeSync } = await import('node:fs')
		process.on('SIGTERM', () => {})
		const scriptChild = spawn(process.execPath, ['--import', ${JSON.stringify(tsxLoader)}, '--input-type=module', '--eval', ${JSON.stringify(script)}], { stdio: ['ignore', 'inherit', 'inherit', 'ignore', 4] })
		closeSync(4)
		let spawnError
		const send = (message) => { if (process.connected) process.send(message, () => {}) }
		scriptChild.on('error', (error) => { spawnError = error.message })
		scriptChild.once('close', (exitCode, signal) => {
			closeSync(1); closeSync(2)
			send({ type: 'result', exitCode, signal, spawnError })
		})
		process.on('message', (message) => {
			if (message === 'kill-script' && scriptChild.exitCode === null && scriptChild.signalCode === null) scriptChild.kill('SIGKILL')
		})
		send({ type: 'anchor-ready' })
		setInterval(() => {}, 1000)
	`
	const anchor = spawn(process.execPath, ['--input-type=module', '--eval', supervisor], {
		cwd: process.cwd(),
		detached: true,
		env: { HOME: process.env.HOME ?? tmpdir(), PATH: process.env.PATH ?? '/usr/bin:/bin', TMPDIR: process.env.TMPDIR ?? tmpdir() },
		stdio: ['ignore', 'pipe', 'pipe', 'ipc', 'pipe'],
	})
	const lifetime = anchor.stdio[4] as Duplex
	lifetime.resume()
	const lifetimeEnd = new Promise<void>((resolve) => lifetime.once('close', resolve))
	let stdout = ''
	let stderr = ''
	let anchorClosed = false
	let scriptClosed = false
	let anchorError: Error | undefined
	let resolveAnchorClose!: () => void
	let resolveScriptClose!: () => void
	let resolveAnchorReady!: () => void
	let rejectAnchorReady!: (error: Error) => void
	let resolveReady!: () => void
	let rejectReady!: (error: Error) => void
	let resolveResult!: (result: OuterNodeResult) => void
	let rejectResult!: (error: Error) => void
	const anchorClose = new Promise<void>((resolve) => (resolveAnchorClose = resolve))
	const scriptClose = new Promise<void>((resolve) => (resolveScriptClose = resolve))
	const anchorReady = new Promise<void>((resolve, reject) => {
		resolveAnchorReady = resolve
		rejectAnchorReady = reject
	})
	const ready = new Promise<void>((resolve, reject) => {
		resolveReady = resolve
		rejectReady = reject
	})
	const result = new Promise<OuterNodeResult>((resolve, reject) => {
		resolveResult = resolve
		rejectResult = reject
	})
	void anchorReady.catch(() => {})
	void ready.catch(() => {})
	void result.catch(() => {})
	const checkReady = () => {
		if ((!readyMarker || stdout.includes(readyMarker)) && (!readyStderrMarker || stderr.includes(readyStderrMarker))) resolveReady()
	}
	const stdoutEnd = new Promise<void>((resolve) => anchor.stdout?.once('close', resolve))
	const stderrEnd = new Promise<void>((resolve) => anchor.stderr?.once('close', resolve))
	const outputDrain = Promise.all([stdoutEnd, stderrEnd])
	anchor.stdout?.setEncoding('utf8').on('data', (chunk: string) => {
		stdout += chunk
		checkReady()
	})
	anchor.stderr?.setEncoding('utf8').on('data', (chunk: string) => {
		stderr += chunk
		checkReady()
	})
	anchor.on('error', (error) => (anchorError = error))
	anchor.on('message', (message: { type: string; spawnError?: string } & OuterNodeResult) => {
		if (message.type === 'anchor-ready') {
			resolveAnchorReady()
			checkReady()
		}
		if (message.type === 'result') {
			scriptClosed = true
			resolveScriptClose()
			void outputDrain.then(() => {
				checkReady()
				rejectReady(new Error('Fixture script closed before readiness'))
				if (message.spawnError) rejectResult(new Error(message.spawnError))
				else resolveResult({ exitCode: message.exitCode, signal: message.signal, stdout, stderr })
			})
		}
	})
	anchor.once('close', () => {
		anchorClosed = true
		resolveAnchorClose()
		const error = anchorError ?? new Error(`Fixture anchor closed${stderr ? `: ${stderr}` : ''}`)
		rejectAnchorReady(error)
		rejectReady(error)
		if (!scriptClosed) {
			rejectResult(error)
			resolveScriptClose()
		}
	})
	const canSignal = (pid: number) => !anchorClosed && anchor.pid === pid && anchor.exitCode === null && anchor.signalCode === null
	let cleanup: Promise<void> | undefined
	const stopAndDrain = (): Promise<void> => {
		cleanup ??= (async () => {
			await anchorReady.catch(() => {})
			let signalError: unknown
			const signalOwnedGroup = (signal: 'SIGTERM' | 'SIGKILL') => {
				if (anchor.pid === undefined || !canSignal(anchor.pid)) return
				try {
					process.kill(-anchor.pid, signal)
				} catch (error) {
					if (!(error instanceof Error && 'code' in error && error.code === 'ESRCH')) signalError ??= error
				}
			}
			let killScript: Promise<void> = Promise.resolve()
			if (anchor.pid !== undefined && canSignal(anchor.pid)) {
				signalOwnedGroup('SIGTERM')
				await new Promise<void>((resolve) => setTimeout(resolve, 250))
				if (!scriptClosed && anchor.connected) {
					killScript = new Promise<void>((resolve) => {
						anchor.send('kill-script', (error) => {
							signalError ??= error ?? undefined
							resolve()
						})
					})
				}
				await killScript
				await scriptClose
				signalOwnedGroup('SIGKILL')
			}
			await anchorClose
			await Promise.all([scriptClose, outputDrain, lifetimeEnd])
			if (signalError !== undefined) throw signalError
			if (!scriptClosed) throw anchorError ?? new Error('Fixture script close was not observed; preserve fixture resources')
		})()
		return cleanup
	}
	const abortOwnedProcessGroup = () => {
		void stopAndDrain().catch(() => {})
	}
	anchor.once('close', () => context.signal.removeEventListener('abort', abortOwnedProcessGroup))
	context.onTestFinished(() => stopAndDrain())
	context.signal.addEventListener('abort', abortOwnedProcessGroup, { once: true })
	if (context.signal.aborted) abortOwnedProcessGroup()
	return {
		get pid() {
			return anchor.pid
		},
		canSignal,
		ready,
		lifetime,
		result,
		stopAndDrain,
	}
}

const nodeModules = fileURLToPath(new URL('../../node_modules/', import.meta.url))
const tsxLoader = join(nodeModules, 'tsx/dist/loader.mjs')
const runnerUrl = new URL('./runner.ts', import.meta.url).href

describe('foreground job command execution', () => {
	test('inherits output, preserves prepared values, and resolves only after exact child close results', async (context) => {
		const root = await privateRoot()
		const secretFile = join(root, 'fixture.env')
		const fileValue = 'from-file-$HOME-$(printf not-evaluated)'
		const override = 'explicit-$HOME-$(printf also-not-evaluated)'
		let child: OwnedOuterNode | undefined
		try {
			await writeFile(secretFile, `FILE_VALUE=${fileValue}\nOVERRIDE=from-file\n`, { mode: 0o400 })
			await chmod(secretFile, 0o400)
			const command = `printf '%s\\n' "$FILE_VALUE"; printf '%s\\n' "$OVERRIDE" >&2; printf '\\n%s' "\${HERMES_HOME-unset}"; exit 7   \n`
			const script = `
				const { runForegroundJobCommand } = await import(${JSON.stringify(runnerUrl)})
				const first = await runForegroundJobCommand({ name: 'foreground-fixture', command: ${JSON.stringify(command)}, cwd: ${JSON.stringify(root)}, env: { OVERRIDE: ${JSON.stringify(override)} }, secretFiles: [${JSON.stringify(secretFile)}] })
				const second = await runForegroundJobCommand({ name: 'foreground-fixture', command: "printf '%s\\n' 'quick-exit'; exit 0", cwd: ${JSON.stringify(root)}, env: {}, secretFiles: [] })
				process.stdout.write('RESULT:' + JSON.stringify([first, second]))
			`
			child = runOuterNode(script, context)
			const result = await child.result
			expect(result).toMatchObject({
				exitCode: 0,
				signal: null,
				stdout: `${fileValue}\n\nunsetquick-exit\nRESULT:${JSON.stringify([
					{ exitCode: 7, signal: null },
					{ exitCode: 0, signal: null },
				])}`,
				stderr: `${override}\n`,
			})
		} finally {
			if (child) {
				await child.stopAndDrain()
				const result = await child.result
				if (result.exitCode === 0 && result.signal === null) await rm(root, { recursive: true, force: true })
			} else await rm(root, { recursive: true, force: true })
		}
	})

	test('terminates and drains a captured hanging outer Node process before teardown', async (context) => {
		const child = runOuterNode(
			"process.stdout.write('READY\\n'); process.stderr.write('STDERR-READY\\n'); setInterval(() => {}, 1000)",
			context,
			'READY',
			'STDERR-READY',
		)
		await child.ready
		await child.stopAndDrain()
		const result = await child.result
		expect(result).toMatchObject({ exitCode: null, signal: 'SIGTERM' })
		expect(result.stdout).toContain('READY\n')
		expect(result.stderr).toContain('STDERR-READY\n')
	})

	test('kills and drains a captured TERM-resistant outer Node process after observing SIGTERM', async (context) => {
		const child = runOuterNode(
			"process.on('SIGTERM', () => { process.stdout.write('TERM-SEEN\\n'); process.stderr.write('TERM-STDERR\\n') }); process.stdout.write('READY\\n'); setInterval(() => {}, 1000)",
			context,
			'READY',
		)
		let emergencyKill = false
		let emergencyError: unknown
		const emergencyTimer = setTimeout(() => {
			emergencyKill = true
			if (child.pid !== undefined) {
				const ownedPid = child.pid
				if (child.canSignal(ownedPid)) {
					try {
						process.kill(-ownedPid, 'SIGKILL')
					} catch (error) {
						if (!(error instanceof Error && 'code' in error && error.code === 'ESRCH')) emergencyError = error
					}
				}
			}
		}, 2500)
		try {
			await child.ready
			await child.stopAndDrain()
			const result = await child.result
			expect(emergencyKill).toBe(false)
			expect(emergencyError).toBeUndefined()
			expect(result).toMatchObject({ exitCode: null, signal: 'SIGKILL', stdout: 'READY\nTERM-SEEN\n', stderr: 'TERM-STDERR\n' })
		} finally {
			clearTimeout(emergencyTimer)
			await child.stopAndDrain()
		}
	})

	test('keeps cleanup ownership after a TERM-responsive script closes while its redirected TERM-resistant descendant lives', async (context) => {
		const descendant = `
			const { Socket } = await import('node:net')
			const lifetime = new Socket({ fd: 4, readable: true, writable: true })
			process.on('SIGTERM', () => lifetime.write('TERM-SEEN\\n'))
			lifetime.on('data', () => lifetime.write('ALIVE-AFTER-CLOSE\\n'))
			process.send('ready')
		`
		const script = `
			const { spawn } = await import('node:child_process')
			const descendant = spawn(process.execPath, ['--input-type=module', '--eval', ${JSON.stringify(descendant)}], { stdio: ['ignore', 'ignore', 'ignore', 'ipc', 4] })
			descendant.once('message', (message) => {
				if (message === 'ready') { process.stdout.write('READY\\n'); process.stderr.write('STDERR-READY\\n') }
			})
			setInterval(() => {}, 1000)
		`
		const child = runOuterNode(script, context, 'READY', 'STDERR-READY')
		let lifetimeOutput = ''
		child.lifetime.setEncoding('utf8').on('data', (chunk: string) => (lifetimeOutput += chunk))
		try {
			await child.ready
			const cleanup = child.stopAndDrain()
			const result = await child.result
			expect(result).toEqual({ exitCode: null, signal: 'SIGTERM', stdout: 'READY\n', stderr: 'STDERR-READY\n' })
			expect(child.pid !== undefined && child.canSignal(child.pid)).toBe(true)
			expect(child.lifetime.readableEnded).toBe(false)
			let postCloseOutput = ''
			const aliveAfterClose = new Promise<string>((resolve, reject) => {
				const onData = (chunk: string) => {
					postCloseOutput += chunk
					if (!postCloseOutput.includes('ALIVE-AFTER-CLOSE\n')) return
					child.lifetime.removeListener('data', onData)
					child.lifetime.removeListener('end', onEnd)
					resolve(postCloseOutput)
				}
				const onEnd = () => {
					child.lifetime.removeListener('data', onData)
					reject(new Error('Descendant lifetime ended before post-script-close liveness'))
				}
				child.lifetime.on('data', onData).once('end', onEnd)
			})
			child.lifetime.write('probe-after-script-close\n')
			expect(await aliveAfterClose).toContain('ALIVE-AFTER-CLOSE\n')
			await cleanup
			expect(lifetimeOutput).toContain('TERM-SEEN\n')
			expect(child.lifetime.readableEnded).toBe(true)
			expect(child.pid !== undefined && child.canSignal(child.pid)).toBe(false)
		} finally {
			await child.stopAndDrain()
		}
	})

	test('resolves file URLs without double-encoding spaces or percent characters', () => {
		const checkoutUrl = new URL('file:///private%20checkout%25/jobs/foreground-runner.integration.test.ts')
		expect(new URL('./runner.ts', checkoutUrl).href).toBe('file:///private%20checkout%25/jobs/runner.ts')
	})

	test('refuses invalid definitions, cwd, and secret files before a command can create a marker', async (context) => {
		const root = await privateRoot("trowel foreground % ' ; $ ")
		const marker = join(root, 'must-not-exist')
		const positiveMarker = join(root, 'positive-control')
		let child: OwnedOuterNode | undefined
		try {
			const script = `
				const { runForegroundJobCommand } = await import(${JSON.stringify(runnerUrl)})
				const base = { name: 'foreground-fixture', command: ': > "$MARKER_PATH"', cwd: ${JSON.stringify(root)}, env: { MARKER_PATH: ${JSON.stringify(marker)} }, secretFiles: [] }
				await runForegroundJobCommand({ ...base, env: { MARKER_PATH: ${JSON.stringify(positiveMarker)} } })
				const outcomes = []
				for (const definition of [
					{ ...base, env: { ...base.env, 'BAD-KEY': 'fixture' } },
					{ ...base, cwd: ${JSON.stringify(join(root, 'missing-cwd'))} },
					{ ...base, secretFiles: [${JSON.stringify(join(root, 'missing-secret.env'))}] },
				]) {
					try { await runForegroundJobCommand(definition); outcomes.push('spawned') }
					catch (error) { outcomes.push(error.code ?? error.name) }
				}
				process.stdout.write(JSON.stringify(outcomes))
			`
			child = runOuterNode(script, context)
			const result = await child.result
			expect(result).toMatchObject({
				exitCode: 0,
				signal: null,
				stdout: JSON.stringify(['invalid-definition', 'invalid-definition', 'invalid-definition']),
				stderr: '',
			})
			expect(await readFile(positiveMarker, 'utf8')).toBe('')
			await expect(readFile(marker)).rejects.toMatchObject({ code: 'ENOENT' })
		} finally {
			if (child) {
				await child.stopAndDrain()
				const result = await child.result
				if (result.exitCode === 0 && result.signal === null) await rm(root, { recursive: true, force: true })
			} else await rm(root, { recursive: true, force: true })
		}
	})
})
