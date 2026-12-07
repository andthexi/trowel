import { describe, test, expect, afterEach } from 'vitest'

import {
	assertNoConflictingClaims,
	confirmWriterStopped,
	holdUnacknowledgedClaims,
	newWriterClaim,
	readWriterClaim,
} from './ownership.ts'

const { mkdtemp, mkdir, readFile, rm, access } = await import('node:fs/promises')
const { spawn } = await import('node:child_process')
const { createConnection } = await import('node:net')
const { tmpdir } = await import('node:os')
const path = await import('node:path')
const { performance } = await import('node:perf_hooks')
const { randomUUID } = await import('node:crypto')
const { WorkflowStore } = await import('../storages/workflow-store.ts')
const { attemptSchema, executionSchema, operationSchema, receiptSchema, resourceSchema, revisionSchema } =
	await import('../storages/models.ts')
const { setupTestRepo } = await import('../test-utils/git-repo.ts')
const { createRepoGit } = await import('../utils/git-ops.ts')
const { exec } = await import('../utils/shell.ts')
const { runOwnedExecution } = await import('./execution.ts')

describe('execution writer ownership', () => {
	const roots: string[] = []
	const ownedFixtures: Array<{ close: () => Promise<void> }> = []
	const workers: Array<{
		child: ReturnType<typeof spawn>
		stdout: string
		stderr: string
		closed: Promise<{ code: number | null; signal: string | null }>
		waitFor: (text: string, timeoutMs?: number) => Promise<void>
	}> = []
	const childSource = `
		import { randomUUID } from 'node:crypto'
		import { writeFile } from 'node:fs/promises'
		import { WorkflowStore } from './src/storages/workflow-store.ts'
		import { operationSchema, receiptSchema } from './src/storages/models.ts'
		import { OwnershipError, withInvocationClaim } from './src/work/ownership.ts'
		const [filePath, projectRoot, operationId, changeId, markerPath, mode] = process.argv.slice(1)
		const store = await WorkflowStore.open({ filePath, projectRoot, projectId: 'invocation-lock-project' })
		let callbackCount = 0
		try {
			try {
				await withInvocationClaim(store, async (context) => {
					callbackCount += 1
					if (mode === 'hold') {
						const released = new Promise((resolve) => process.stdin.once('data', resolve))
					process.stdout.write('LOCKED\\n')
					await released
					process.stdin.pause()
				}
				await writeFile(markerPath, context.invocationId, 'utf8')
				const operation = await store.read(operationSchema, operationId)
				if (!operation) throw new Error('Invocation-lock operation disappeared')
				const receipt = {
					id: randomUUID(), changeId, operationId, kind: 'invocation-callback-effect',
					sourceId: operation.expectedSource, baseId: operation.expectedBase,
					payload: { callbackCount, invocationId: context.invocationId, storeIdentity: context.storeIdentity },
					createdAt: new Date().toISOString(),
				}
				await store.insertImmutable(receiptSchema, receipt)
				process.stdout.write('EFFECT ' + receipt.id + ' ' + callbackCount + '\\n')
			})
			} catch (error) {
				if (!(error instanceof OwnershipError) || error.code !== 'runner-busy') throw error
				process.stdout.write('BUSY\\n')
			}
			if (mode === 'contend-and-control') {
				if (callbackCount !== 0) throw new Error('Busy contender callback unexpectedly ran')
				const current = await store.read(operationSchema, operationId)
				if (!current) throw new Error('Control target operation disappeared')
				const controlReceipt = {
					id: randomUUID(), changeId, operationId, kind: 'operation-control-requested',
					sourceId: current.expectedSource, baseId: current.expectedBase,
					payload: { desiredControl: 'stopping' }, createdAt: new Date().toISOString(),
				}
				await store.appendReceiptAndTransition(operationSchema, operationId, { desiredControl: current.desiredControl }, controlReceipt, (operation) => ({ ...operation, desiredControl: 'stopping', updatedAt: new Date().toISOString() }))
				const readback = await store.read(operationSchema, operationId)
				const proof = await store.read(receiptSchema, controlReceipt.id)
				if (readback?.desiredControl !== 'stopping' || proof?.kind !== 'operation-control-requested') throw new Error('Durable control request did not read back')
				process.stdout.write('CONTROL_DONE ' + controlReceipt.id + '\\n')
			}
		} finally {
			await store.close()
		}
	`

	async function ownedFixture() {
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-unknown-writer-'))
		roots.push(root)
		const repo = await setupTestRepo({ prefix: 'trowel-unknown-writer-repo-' })
		const storePath = path.join(root, 'workflow.json')
		const store = await WorkflowStore.open({
			filePath: storePath,
			projectRoot: repo.root,
			projectId: 'unknown-writer-test',
			initialize: true,
		})
		expect(store.identity.projectRoot).toBe(repo.root)
		const timestamp = new Date().toISOString()
		const changeId = '1'
		const revisionId = randomUUID()
		const operationId = randomUUID()
		const source = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD'])).stdout.trim()
		const operation = {
			id: operationId,
			changeId,
			revisionId,
			kind: 'implement',
			sliceIds: [],
			expectedVersion: '1',
			sourceRef: 'refs/heads/main',
			destinationRef: 'refs/heads/main',
			expectedSource: source,
			expectedBase: source,
			desiredControl: 'running' as const,
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: timestamp,
		}
		await store.admitChange(
			{
				id: changeId,
				title: 'Unknown writer',
				body: 'fixture',
				targetBranch: 'main',
				changeBranch: 'main',
				createdAt: timestamp,
				closedAt: null,
				activeRevisionId: revisionId,
				materialization: {},
			},
			{
				id: randomUUID(),
				changeId,
				operationId: null,
				kind: 'change-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		)
		await store.insertImmutable(revisionSchema, {
			id: revisionId,
			changeId,
			revision: '1',
			parentRevisionId: null,
			contract: {},
			blockerGraph: {},
			approvedAt: timestamp,
			approvedBy: 'fixture',
		})
		await store.admitOperation(operation, {
			id: randomUUID(),
			changeId,
			operationId,
			kind: 'operation-admitted',
			sourceId: source,
			baseId: source,
			payload: {},
			createdAt: timestamp,
		})
		const attempt = {
			id: randomUUID(),
			changeId,
			operationId,
			ordinal: '1',
			budget: '0',
			consumedAt: timestamp,
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
		}
		const childHandles: Array<{ child: ReturnType<typeof spawn>; close: Promise<void> }> = []
		const writerScript = "process.stdout.write('writer alive\\n'); setInterval(()=>{},1000)"
		const args = {
			store,
			git: createRepoGit(repo.root),
			operation,
			attempt,
			workspacePath: repo.root,
			destinationKey: 'main',
			instructions: 'Use the fixture writer.',
			contextSnapshot: { fixture: true },
			maxConcurrent: 1,
			commitCount: async () => 0,
			resolveSelection: async () => ({
				harness: { name: 'owned-test', model: null },
				instructions: 'Use the fixture writer.',
				contextSnapshot: {},
				configIdentity: 'fixture',
				launch: async () => {
					const child = spawn(process.execPath, ['-e', writerScript], {
						cwd: repo.root,
						stdio: ['ignore', 'pipe', 'pipe'],
					})
					childHandles.push({ child, close: new Promise<void>((resolve) => child.once('close', resolve)) })
					return { child, waitForExit: new Promise<number>(() => {}) }
				},
			}),
		}
		const close = async () => {
			for (const ownedChild of childHandles)
				if (ownedChild.child.exitCode === null && ownedChild.child.signalCode === null)
					ownedChild.child.kill('SIGKILL')
			await Promise.all(childHandles.map((ownedChild) => ownedChild.close))
			await store.close()
			await repo.cleanup()
			await rm(root, { recursive: true, force: true })
		}
		ownedFixtures.push({ close })
		return {
			root,
			repo,
			store,
			storePath,
			operation,
			attempt,
			args,
			close,
			get launchCount() {
				return childHandles.length
			},
		}
	}

	async function fixture(fileName = 'workflow.db', projectRoot?: string) {
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-invocation-lock-'))
		roots.push(root)
		const storePath = path.join(root, fileName)
		const identityRoot = projectRoot ?? root
		await mkdir(path.dirname(storePath), { recursive: true })
		const store = await WorkflowStore.open({
			filePath: storePath,
			projectRoot: identityRoot,
			projectId: 'invocation-lock-project',
			initialize: true,
		})
		const timestamp = new Date().toISOString()
		const revisionId = randomUUID()
		const operationId = randomUUID()
		await store.admitChange(
			{
				id: '1',
				title: 'Invocation lock',
				body: 'fixture',
				targetBranch: 'main',
				changeBranch: 'topic',
				createdAt: timestamp,
				closedAt: null,
				activeRevisionId: revisionId,
				materialization: {},
			},
			{
				id: randomUUID(),
				changeId: '1',
				operationId: null,
				kind: 'change-admitted',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: timestamp,
			},
		)
		await store.insertImmutable(revisionSchema, {
			id: revisionId,
			changeId: '1',
			revision: '1',
			parentRevisionId: null,
			contract: {},
			blockerGraph: {},
			approvedAt: timestamp,
			approvedBy: 'test',
		})
		await store.admitOperation(
			{
				id: operationId,
				changeId: '1',
				revisionId,
				kind: 'invocation-lock-test',
				sliceIds: [],
				expectedVersion: '1',
				sourceRef: 'refs/heads/topic',
				destinationRef: 'refs/heads/main',
				expectedSource: 'source-sha',
				expectedBase: 'base-sha',
				desiredControl: 'running',
				status: 'pending',
				attemptCount: '0',
				metadata: {},
				updatedAt: timestamp,
			},
			{
				id: randomUUID(),
				changeId: '1',
				operationId,
				kind: 'operation-admitted',
				sourceId: 'source-sha',
				baseId: 'base-sha',
				payload: {},
				createdAt: timestamp,
			},
		)
		await store.close()
		return { root, storePath, operationId, changeId: '1' }
	}

	function startWorker(args: {
		root: string
		storePath: string
		operationId: string
		changeId: string
		markerPath: string
		mode: string
	}) {
		const child = spawn(
			process.execPath,
			[
				'--input-type=module',
				'-e',
				childSource,
				args.storePath,
				args.root,
				args.operationId,
				args.changeId,
				args.markerPath,
				args.mode,
			],
			{
				cwd: process.cwd(),
				env: { ...process.env, TMPDIR: args.root },
				stdio: ['pipe', 'pipe', 'pipe'],
			},
		)
		const worker = {
			child,
			stdout: '',
			stderr: '',
			closed: Promise.resolve({ code: null, signal: null }) as Promise<{
				code: number | null
				signal: string | null
			}>,
			waitFor: async (_text: string, _timeoutMs = 10_000): Promise<void> => {},
		}
		let notify: (() => void) | undefined
		child.stdout.setEncoding('utf8').on('data', (chunk: string) => {
			worker.stdout += chunk
			notify?.()
			notify = undefined
		})
		child.stderr.setEncoding('utf8').on('data', (chunk: string) => {
			worker.stderr += chunk
		})
		worker.closed = new Promise((resolve) => child.once('close', (code, signal) => resolve({ code, signal })))
		worker.waitFor = async (text, timeoutMs = 10_000) => {
			const deadline = performance.now() + timeoutMs
			while (!worker.stdout.includes(text)) {
				const remaining = deadline - performance.now()
				if (remaining <= 0)
					throw new Error(
						`Timed out waiting for fixture process output '${text}': ${worker.stdout}; ${worker.stderr}`,
					)
				await Promise.race([
					new Promise<void>((resolve) => {
						notify = resolve
					}),
					new Promise<void>((resolve) => setTimeout(resolve, remaining)),
				])
			}
		}
		workers.push(worker)
		return worker
	}

	afterEach(async () => {
		for (const fixture of ownedFixtures.splice(0)) await fixture.close()
		for (const worker of workers.splice(0)) {
			if (worker.child.exitCode === null && worker.child.signalCode === null) worker.child.kill('SIGKILL')
			await Promise.race([
				worker.closed,
				new Promise((_, reject) =>
					setTimeout(() => reject(new Error('Owned invocation-lock fixture process did not close')), 5_000),
				),
			])
		}
		await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })))
	})

	test('a native cross-process claim excludes effects while separate reads/control work, then releases for one reacquisition', async () => {
		const fixtureData = await fixture()
		const ownerMarker = path.join(fixtureData.root, 'owner-launch.marker')
		const contenderMarker = path.join(fixtureData.root, 'contender-launch.marker')
		const owner = startWorker({ ...fixtureData, markerPath: ownerMarker, mode: 'hold' })
		await owner.waitFor('LOCKED\n')

		const contenderStarted = performance.now()
		const contender = startWorker({ ...fixtureData, markerPath: contenderMarker, mode: 'contend-and-control' })
		await contender.waitFor('CONTROL_DONE ', 10_000)
		const contenderExit = await Promise.race([
			contender.closed,
			new Promise<never>((_, reject) =>
				setTimeout(() => reject(new Error('Busy contender did not exit promptly')), 10_000),
			),
		])
		expect(contenderExit.code).toBe(0)
		expect(performance.now() - contenderStarted).toBeLessThan(10_000)
		expect(contender.stdout).toContain('BUSY\n')
		expect(contender.stdout).toContain('CONTROL_DONE ')
		expect(contender.stdout).not.toContain('EFFECT ')
		expect(contender.stderr).toBe('')
		expect(owner.child.exitCode).toBeNull()
		await expect(access(contenderMarker)).rejects.toMatchObject({ code: 'ENOENT' })

		const controlReceiptId = contender.stdout.match(/CONTROL_DONE ([0-9a-f-]+)/)?.[1]
		expect(controlReceiptId).toBeTruthy()
		const duringLock = await WorkflowStore.open({
			filePath: fixtureData.storePath,
			projectRoot: fixtureData.root,
			projectId: 'invocation-lock-project',
		})
		expect(await duringLock.read(operationSchema, fixtureData.operationId)).toMatchObject({
			desiredControl: 'stopping',
		})
		expect(await duringLock.read(receiptSchema, controlReceiptId!)).toMatchObject({
			kind: 'operation-control-requested',
			operationId: fixtureData.operationId,
			payload: { desiredControl: 'stopping' },
		})
		expect(
			(await duringLock.readHistory(receiptSchema)).filter(
				(receipt) => receipt.kind === 'invocation-callback-effect',
			),
		).toHaveLength(0)
		await duringLock.close()

		const alternate = await fixture('alternate/workflow.db', fixtureData.root)
		const alternateMarker = path.join(alternate.root, 'alternate-launch.marker')
		const independent = startWorker({
			...alternate,
			root: fixtureData.root,
			markerPath: alternateMarker,
			mode: 'independent',
		})
		const independentExit = await Promise.race([
			independent.closed,
			new Promise<never>((_, reject) =>
				setTimeout(() => reject(new Error('Different store path was incorrectly fenced')), 10_000),
			),
		])
		expect(independentExit.code).toBe(0)
		expect(independent.stdout).toContain('EFFECT ')
		expect(await readFile(alternateMarker, 'utf8')).toMatch(/^[0-9a-f-]+$/)
		expect(owner.child.exitCode).toBeNull()

		owner.child.stdin.write('release\n')
		const ownerExit = await Promise.race([
			owner.closed,
			new Promise<never>((_, reject) =>
				setTimeout(() => reject(new Error('Invocation owner did not release and exit')), 10_000),
			),
		])
		expect(ownerExit.code).toBe(0)
		expect(owner.stdout).toContain('EFFECT ')
		expect(owner.stdout).toContain(' 1\n')
		expect(await readFile(ownerMarker, 'utf8')).toMatch(/^[0-9a-f-]+$/)

		const reacquireMarker = path.join(fixtureData.root, 'reacquire-launch.marker')
		const reacquire = startWorker({ ...fixtureData, markerPath: reacquireMarker, mode: 'independent' })
		const reacquireExit = await Promise.race([
			reacquire.closed,
			new Promise<never>((_, reject) =>
				setTimeout(() => reject(new Error('Invocation claim did not reacquire after orderly release')), 10_000),
			),
		])
		expect(reacquireExit.code).toBe(0)
		expect(reacquire.stdout).toContain('EFFECT ')
		expect(reacquire.stdout).toContain(' 1\n')
		expect(await readFile(reacquireMarker, 'utf8')).toMatch(/^[0-9a-f-]+$/)

		const reopened = await WorkflowStore.open({
			filePath: fixtureData.storePath,
			projectRoot: fixtureData.root,
			projectId: 'invocation-lock-project',
		})
		const effects = (await reopened.readHistory(receiptSchema)).filter(
			(receipt) => receipt.kind === 'invocation-callback-effect',
		)
		expect(effects).toHaveLength(2)
		expect(effects.map((receipt) => receipt.payload.callbackCount)).toEqual([1, 1])
		expect(new Set(effects.map((receipt) => receipt.payload.invocationId)).size).toBe(2)
		expect((await reopened.read(operationSchema, fixtureData.operationId))?.desiredControl).toBe('stopping')
		await reopened.close()

		const alternateStore = await WorkflowStore.open({
			filePath: alternate.storePath,
			projectRoot: fixtureData.root,
			projectId: 'invocation-lock-project',
		})
		expect(
			(await alternateStore.readHistory(receiptSchema)).filter(
				(receipt) => receipt.kind === 'invocation-callback-effect',
			),
		).toHaveLength(1)
		await alternateStore.close()
	}, 30_000)

	test('lost controller and surviving writer stay unknown until exact human confirmation', async () => {
		const fixture = await ownedFixture()
		const socketPath = path.join(fixture.root, 'writer.sock')
		const stopToken = randomUUID()
		const pingToken = randomUUID()
		const writerScript = [
			"const net = require('node:net')",
			'const [socketPath, stopToken] = process.argv.slice(1)',
			"const server = net.createServer((socket) => { let received = ''; socket.on('data', (chunk) => { received += chunk.toString(); if (received.trimEnd() === stopToken) { process.stdout.write('WRITER_STOPPED ' + stopToken, () => { socket.end(); server.close(() => process.exit(0)) }); return } if (received.startsWith('PING:')) socket.end('PONG:' + received.slice(5).trim()) }) })",
			"server.listen(socketPath, () => process.stdout.write('WRITER_READY'))",
		].join(';')
		const controllerScript = `
			import { spawn } from 'node:child_process'
			import { WorkflowStore } from ${JSON.stringify(new URL('../storages/workflow-store.ts', import.meta.url).href)}
			import { operationSchema } from ${JSON.stringify(new URL('../storages/models.ts', import.meta.url).href)}
			import { runOwnedExecution } from ${JSON.stringify(new URL('./execution.ts', import.meta.url).href)}
			import { createRepoGit } from ${JSON.stringify(new URL('../utils/git-ops.ts', import.meta.url).href)}
			import { waitForChildExit } from ${JSON.stringify(new URL('../harnesses/process.ts', import.meta.url).href)}
			const p = JSON.parse(process.argv[1])
			const store = await WorkflowStore.open({ filePath: p.storePath, projectRoot: p.repoRoot, projectId: 'unknown-writer-test' })
			const operation = await store.read(operationSchema, p.operationId)
			if (!operation) throw new Error('controller cannot read admitted operation')
			const writerScript = ${JSON.stringify(writerScript)}
			await runOwnedExecution({
				store, git: createRepoGit(p.repoRoot), operation, attempt: p.attempt, workspacePath: p.repoRoot, destinationKey: 'main',
				instructions: 'Use the fixture writer.', contextSnapshot: { fixture: true }, maxConcurrent: 1, commitCount: async () => 0,
				resolveSelection: async () => ({ harness: { name: 'owned-test', model: null }, instructions: 'Use the fixture writer.', contextSnapshot: {}, configIdentity: 'fixture', launch: async () => {
					const child = spawn(process.execPath, ['-e', writerScript, p.socketPath, p.stopToken], { cwd: p.repoRoot, stdio: ['ignore', process.stdout, process.stderr] })
					process.stdout.write('WRITER_PID ' + child.pid + ' PID_END')
					return { child, waitForExit: waitForChildExit(child) }
				} }),
			})
			await store.close()
		`
		const controller = spawn(
			process.execPath,
			[
				'--input-type=module',
				'-e',
				controllerScript,
				JSON.stringify({
					storePath: fixture.storePath,
					repoRoot: fixture.repo.root,
					operationId: fixture.operation.id,
					attempt: fixture.attempt,
					socketPath,
					stopToken,
				}),
			],
			{ cwd: process.cwd(), env: { ...process.env, TMPDIR: fixture.root }, stdio: ['ignore', 'pipe', 'pipe'] },
		)
		let stdout = ''
		let stderr = ''
		let wakeOutputWaiter: (() => void) | undefined
		let controllerClosed = false
		const wakeOutput = () => {
			const wake = wakeOutputWaiter
			wakeOutputWaiter = undefined
			wake?.()
		}
		const controllerExitPromise = new Promise<{ code: number | null; signal: string | null }>((resolve) =>
			controller.once('exit', (code, signal) => {
				wakeOutput()
				resolve({ code, signal })
			}),
		)
		const controllerClosePromise = new Promise<{ code: number | null; signal: string | null }>((resolve) =>
			controller.once('close', (code, signal) => {
				controllerClosed = true
				resolve({ code, signal })
			}),
		)
		controller.stdout.setEncoding('utf8').on('data', (chunk: string) => {
			stdout += chunk
			wakeOutput()
		})
		controller.stderr.setEncoding('utf8').on('data', (chunk: string) => {
			stderr += chunk
			wakeOutput()
		})
		let writerStopped = false
		let humanReceiptId: string | null
		const withTimeout = async <T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> => {
			let timer: ReturnType<typeof setTimeout> | undefined
			try {
				return await Promise.race([
					promise,
					new Promise<never>((_resolve, reject) => {
						timer = setTimeout(() => reject(new Error(message)), timeoutMs)
					}),
				])
			} finally {
				if (timer !== undefined) clearTimeout(timer)
			}
		}
		const waitForWriterReady = async () => {
			if (stdout.includes('WRITER_READY') && stdout.includes('WRITER_PID ')) return
			await withTimeout(
				new Promise<void>((resolve, reject) => {
					const check = () => {
						if (stdout.includes('WRITER_READY') && stdout.includes('WRITER_PID ')) {
							wakeOutputWaiter = undefined
							resolve()
						} else if (controller.exitCode !== null || controller.signalCode !== null) {
							wakeOutputWaiter = undefined
							reject(new Error(`Test controller exited before writer readiness: ${stdout}; ${stderr}`))
						} else wakeOutputWaiter = check
					}
					check()
				}),
				20_000,
				`Timed out waiting for the controller's real writer readiness output: ${stdout}; ${stderr}`,
			)
		}
		const exchangeWithWriter = async (message: string, expectedResponse?: string) =>
			withTimeout(
				new Promise<void>((resolve, reject) => {
					const socket = createConnection(socketPath)
					let response = ''
					let settled = false
					const finish = (error?: Error) => {
						if (settled) return
						settled = true
						if (error) {
							socket.destroy()
							reject(error)
						} else resolve()
					}
					socket.setEncoding('utf8')
					socket.on('data', (chunk: string) => {
						response += chunk
					})
					socket.once('connect', () => socket.end(message))
					socket.once('error', (error) => finish(error))
					socket.once('close', () =>
						finish(
							expectedResponse !== undefined && response !== expectedResponse
								? new Error(`Writer socket response mismatch: ${JSON.stringify(response)}`)
								: undefined,
						),
					)
				}),
				5_000,
				`Timed out exchanging a message with the owned writer socket: ${socketPath}`,
			)
		const stopWriter = async () => {
			if (writerStopped) return
			await exchangeWithWriter(stopToken)
			writerStopped = true
		}
		const loseController = async () => {
			if (controller.exitCode === null && controller.signalCode === null) controller.kill('SIGKILL')
			return withTimeout(controllerExitPromise, 5_000, 'Exact owned controller did not emit its exit event')
		}
		try {
			await waitForWriterReady()
			const reportedWriterPid = Number(stdout.match(/WRITER_PID ([0-9]+)/)?.[1])
			expect(Number.isInteger(reportedWriterPid) && reportedWriterPid > 0).toBe(true)
			const active = (await fixture.store.list(resourceSchema)).find((row) => row.state === 'active')!
			const firstClaim = readWriterClaim(active)!
			expect(firstClaim).toMatchObject({
				phase: 'running',
				invocationId: active.ownerInvocationId,
				revisionId: fixture.operation.revisionId,
				attemptId: fixture.attempt.id,
				resourceId: active.id,
				workspacePath: fixture.repo.root,
				destinationKey: 'main',
			})
			const controllerExit = await loseController()
			expect(controllerExit).toMatchObject({ code: null, signal: 'SIGKILL' })
			await exchangeWithWriter(`PING:${pingToken}`, `PONG:${pingToken}`)
			expect(controllerClosed).toBe(false)
			const held = await holdUnacknowledgedClaims(fixture.store, 'replacement-controller')
			expect(held).toHaveLength(1)
			const checkpointId = readWriterClaim(held[0])!.checkpointId!
			expect(held[0]).toMatchObject({
				state: 'held',
				executionId: active.executionId,
				metadata: { claim: { phase: 'unknown', executionId: firstClaim.executionId, checkpointId } },
			})
			expect(
				(await fixture.store.readHistory(receiptSchema)).find((row) => row.id === checkpointId),
			).toMatchObject({
				kind: 'execution-writer-unknown',
				operationId: fixture.operation.id,
				sourceId: fixture.operation.expectedSource,
				baseId: fixture.operation.expectedBase,
				payload: {
					resourceId: active.id,
					executionId: firstClaim.executionId,
					invocationId: firstClaim.invocationId,
					revisionId: fixture.operation.revisionId,
					attemptId: fixture.attempt.id,
					workspacePath: fixture.repo.root,
					destinationKey: 'main',
				},
			})
			const reopened = await WorkflowStore.open({
				filePath: fixture.storePath,
				projectRoot: fixture.repo.root,
				projectId: 'unknown-writer-test',
			})
			expect(reopened.identity.projectRoot).toBe(fixture.repo.root)
			try {
				const persisted = await reopened.read(resourceSchema, active.id)
				expect(persisted).toMatchObject({
					state: 'held',
					executionId: active.executionId,
					metadata: { claim: { phase: 'unknown', executionId: firstClaim.executionId, checkpointId } },
				})
				const attemptCountBefore = (await reopened.list(attemptSchema)).length
				await expect(runOwnedExecution({ ...fixture.args, store: reopened })).rejects.toThrow(
					/held writer resource/,
				)
				expect(await reopened.list(attemptSchema)).toHaveLength(attemptCountBefore)
				expect(fixture.launchCount).toBe(0)
				const confirmArgs = {
					store: reopened,
					resourceId: active.id,
					executionId: firstClaim.executionId!,
					checkpointId,
					confirmedBy: 'operator@example.test',
					evidence:
						'Controller lost; writer remained alive and was stopped only through its exact fixture socket.',
				}
				await expect(
					confirmWriterStopped({ ...confirmArgs, resourceId: '00000000-0000-4000-8000-000000000099' }),
				).rejects.toMatchObject({ code: 'invalid-claim' })
				await expect(
					confirmWriterStopped({ ...confirmArgs, executionId: '00000000-0000-4000-8000-000000000099' }),
				).rejects.toMatchObject({ code: 'invalid-claim' })
				await expect(
					confirmWriterStopped({ ...confirmArgs, checkpointId: '00000000-0000-4000-8000-000000000099' }),
				).rejects.toMatchObject({ code: 'invalid-claim' })
				await expect(confirmWriterStopped({ ...confirmArgs, confirmedBy: '  ' })).rejects.toMatchObject({
					code: 'invalid-claim',
				})
				expect(
					(await reopened.readHistory(receiptSchema)).filter(
						(row) => row.kind === 'human-stopped-writer-confirmed',
					),
				).toHaveLength(0)
				await stopWriter()
				await withTimeout(
					controllerClosePromise,
					10_000,
					'Controller output pipes did not close after exact writer shutdown',
				)
				expect(stdout).toContain(`WRITER_STOPPED ${stopToken}`)
				expect(controllerClosed).toBe(true)
				const confirmation = await confirmWriterStopped(confirmArgs)
				humanReceiptId = readWriterClaim(confirmation)!.humanConfirmationReceiptId!
				const confirmed = confirmation
				expect(confirmed).toMatchObject({
					state: 'held',
					executionId: active.executionId,
					metadata: {
						claim: {
							phase: 'stopped',
							humanStoppedConfirmed: true,
							executionId: firstClaim.executionId,
							checkpointId,
						},
					},
				})
				expect(await reopened.readHistory(receiptSchema)).toEqual(
					expect.arrayContaining([
						expect.objectContaining({
							id: humanReceiptId,
							kind: 'human-stopped-writer-confirmed',
							operationId: fixture.operation.id,
							sourceId: fixture.operation.expectedSource,
							baseId: fixture.operation.expectedBase,
							payload: {
								resourceId: active.id,
								executionId: firstClaim.executionId,
								checkpointId,
								invocationId: firstClaim.invocationId,
								revisionId: fixture.operation.revisionId,
								attemptId: fixture.attempt.id,
								workspacePath: fixture.repo.root,
								destinationKey: 'main',
								confirmedBy: 'operator@example.test',
								evidence: confirmArgs.evidence,
							},
						}),
					]),
				)
				await reopened.close()
				const confirmationReadback = await WorkflowStore.open({
					filePath: fixture.storePath,
					projectRoot: fixture.repo.root,
					projectId: 'unknown-writer-test',
				})
				try {
					expect(await confirmationReadback.read(resourceSchema, active.id)).toMatchObject({
						state: 'held',
						executionId: active.executionId,
						metadata: {
							claim: {
								phase: 'stopped',
								humanStoppedConfirmed: true,
								checkpointId,
								humanConfirmationReceiptId: humanReceiptId,
							},
						},
					})
					expect(await confirmationReadback.read(receiptSchema, humanReceiptId)).toMatchObject({
						kind: 'human-stopped-writer-confirmed',
						payload: {
							resourceId: active.id,
							executionId: firstClaim.executionId,
							checkpointId,
							invocationId: firstClaim.invocationId,
							attemptId: fixture.attempt.id,
							workspacePath: fixture.repo.root,
							destinationKey: 'main',
						},
					})
				} finally {
					await confirmationReadback.close()
				}
			} finally {
				await reopened.close()
			}
			const postStop = await WorkflowStore.open({
				filePath: fixture.storePath,
				projectRoot: fixture.repo.root,
				projectId: 'unknown-writer-test',
			})
			try {
				expect(await postStop.read(resourceSchema, active.id)).toMatchObject({
					state: 'held',
					metadata: {
						claim: {
							phase: 'stopped',
							humanStoppedConfirmed: true,
							humanConfirmationReceiptId: humanReceiptId,
						},
					},
				})
			} finally {
				await postStop.close()
			}
		} finally {
			if (stdout.includes('WRITER_READY') && !writerStopped) await stopWriter()
			if (controller.exitCode === null && controller.signalCode === null) controller.kill('SIGKILL')
			await withTimeout(controllerExitPromise, 5_000, 'Test controller did not exit during fixture cleanup')
			await withTimeout(
				controllerClosePromise,
				10_000,
				'Test controller pipes did not close during fixture cleanup',
			)
		}
	}, 30_000)

	test('refuses human confirmation when the held resource workspace changed since the checkpoint', async () => {
		const fixture = await ownedFixture()
		const claim = newWriterClaim({
			invocationId: randomUUID(),
			ownerPid: 999999999,
			ownerStartedAt: new Date().toISOString(),
			executionId: randomUUID(),
			revisionId: fixture.operation.revisionId,
			resourceId: randomUUID(),
			operationId: fixture.operation.id,
			attemptId: randomUUID(),
			workspacePath: fixture.repo.root,
			destinationKey: 'main',
		})
		const executionId = claim.executionId!
		const attempt = { ...fixture.attempt, id: claim.attemptId, consumedAt: new Date().toISOString() }
		await fixture.store.insertImmutable(attemptSchema, attempt)
		const execution = {
			id: executionId,
			changeId: '1',
			operationId: fixture.operation.id,
			revisionId: fixture.operation.revisionId,
			attempt: '1',
			harness: { name: 'test', model: null },
			instructions: 'test',
			contextSnapshot: {},
			startedAt: claim.ownerStartedAt,
			stoppedAt: null,
			outcome: null,
			metadata: { invocationId: claim.invocationId, resourceId: claim.resourceId, attemptId: claim.attemptId },
		}
		await fixture.store.insertImmutable(executionSchema, execution)
		const resource = {
			id: claim.resourceId,
			changeId: '1',
			operationId: fixture.operation.id,
			executionId,
			kind: 'worktree',
			path: claim.workspacePath,
			branch: 'main',
			ownerInvocationId: claim.invocationId,
			state: 'active' as const,
			inventory: [],
			metadata: { claim: { ...claim, phase: 'running' as const }, destinationKey: claim.destinationKey },
			updatedAt: new Date().toISOString(),
		}
		await fixture.store.admitResource(resource, {
			id: randomUUID(),
			changeId: '1',
			operationId: fixture.operation.id,
			kind: 'execution-resource-reserved',
			sourceId: fixture.operation.expectedSource,
			baseId: fixture.operation.expectedBase,
			payload: {},
			createdAt: new Date().toISOString(),
		})
		const held = (await holdUnacknowledgedClaims(fixture.store, 'new-invocation'))[0]
		const checkpointId = readWriterClaim(held)!.checkpointId!
		await fixture.store.appendReceiptAndTransition(
			resourceSchema,
			held.id,
			{ state: 'held', ownerInvocationId: held.ownerInvocationId },
			{
				id: randomUUID(),
				changeId: '1',
				operationId: fixture.operation.id,
				kind: 'workspace-mutated',
				sourceId: fixture.operation.expectedSource,
				baseId: fixture.operation.expectedBase,
				payload: {},
				createdAt: new Date().toISOString(),
			},
			(current) => ({ ...current, path: `${current.path}-changed` }),
		)
		await expect(
			confirmWriterStopped({
				store: fixture.store,
				resourceId: held.id,
				executionId,
				checkpointId,
				confirmedBy: 'operator@example.test',
				evidence: 'The controller and writer are stopped.',
			}),
		).rejects.toMatchObject({ code: 'invalid-claim' })
		expect(
			(await fixture.store.readHistory(receiptSchema)).filter(
				(row) => row.kind === 'human-stopped-writer-confirmed',
			),
		).toHaveLength(0)
	})

	test('confirmation leaves unrelated held writer resource untouched', async () => {
		const fixture = await ownedFixture()
		const claim = newWriterClaim({
			invocationId: randomUUID(),
			ownerPid: 999999998,
			ownerStartedAt: new Date().toISOString(),
			executionId: randomUUID(),
			revisionId: fixture.operation.revisionId,
			resourceId: randomUUID(),
			operationId: fixture.operation.id,
			attemptId: randomUUID(),
			workspacePath: fixture.repo.root,
			destinationKey: 'main',
		})
		const attempt = { ...fixture.attempt, id: claim.attemptId, consumedAt: new Date().toISOString() }
		await fixture.store.insertImmutable(attemptSchema, attempt)
		await fixture.store.insertImmutable(executionSchema, {
			id: claim.executionId!,
			changeId: '1',
			operationId: fixture.operation.id,
			revisionId: fixture.operation.revisionId,
			attempt: '1',
			harness: { name: 'test', model: null },
			instructions: 'test',
			contextSnapshot: {},
			startedAt: claim.ownerStartedAt,
			stoppedAt: null,
			outcome: null,
			metadata: { invocationId: claim.invocationId, resourceId: claim.resourceId, attemptId: claim.attemptId },
		})
		const target = {
			id: claim.resourceId,
			changeId: '1',
			operationId: fixture.operation.id,
			executionId: claim.executionId,
			kind: 'worktree',
			path: claim.workspacePath,
			branch: 'main',
			ownerInvocationId: claim.invocationId,
			state: 'active' as const,
			inventory: [],
			metadata: { claim: { ...claim, phase: 'running' as const }, destinationKey: claim.destinationKey },
			updatedAt: new Date().toISOString(),
		}
		await fixture.store.admitResource(target, {
			id: randomUUID(),
			changeId: '1',
			operationId: fixture.operation.id,
			kind: 'execution-resource-reserved',
			sourceId: fixture.operation.expectedSource,
			baseId: fixture.operation.expectedBase,
			payload: {},
			createdAt: new Date().toISOString(),
		})
		const held = (await holdUnacknowledgedClaims(fixture.store, 'replacement'))[0]
		const checkpointId = readWriterClaim(held)!.checkpointId!
		const unrelatedOperationId = randomUUID()
		const unrelatedClaim = newWriterClaim({
			invocationId: randomUUID(),
			ownerPid: 999999997,
			ownerStartedAt: new Date().toISOString(),
			executionId: null,
			revisionId: fixture.operation.revisionId,
			resourceId: randomUUID(),
			operationId: unrelatedOperationId,
			attemptId: randomUUID(),
			workspacePath: `${fixture.repo.root}-other`,
			destinationKey: 'other-destination',
		})
		await fixture.store.admitOperation(
			{ ...fixture.operation, id: unrelatedOperationId, expectedVersion: '2' },
			{
				id: randomUUID(),
				changeId: '1',
				operationId: unrelatedOperationId,
				kind: 'operation-admitted',
				sourceId: fixture.operation.expectedSource,
				baseId: fixture.operation.expectedBase,
				payload: {},
				createdAt: new Date().toISOString(),
			},
		)
		await fixture.store.admitResource(
			{
				id: unrelatedClaim.resourceId,
				changeId: '1',
				operationId: unrelatedOperationId,
				executionId: null,
				kind: 'worktree',
				path: unrelatedClaim.workspacePath,
				branch: 'other',
				ownerInvocationId: unrelatedClaim.invocationId,
				state: 'held',
				inventory: [],
				metadata: {
					claim: { ...unrelatedClaim, phase: 'unknown', checkpointId: randomUUID() },
					destinationKey: unrelatedClaim.destinationKey,
				},
				updatedAt: new Date().toISOString(),
			},
			{
				id: randomUUID(),
				changeId: '1',
				operationId: unrelatedOperationId,
				kind: 'resource-held-fixture',
				sourceId: fixture.operation.expectedSource,
				baseId: fixture.operation.expectedBase,
				payload: {},
				createdAt: new Date().toISOString(),
			},
		)
		await confirmWriterStopped({
			store: fixture.store,
			resourceId: held.id,
			executionId: held.executionId!,
			checkpointId,
			confirmedBy: 'operator@example.test',
			evidence: 'The controller and writer are stopped.',
		})
		expect(await fixture.store.read(resourceSchema, unrelatedClaim.resourceId)).toMatchObject({
			state: 'held',
			metadata: {
				claim: { phase: 'unknown', resourceId: unrelatedClaim.resourceId, operationId: unrelatedOperationId },
			},
		})
	})
	test('parallel operations in one invocation cannot self-claim a workspace or destination', () => {
		const first = newWriterClaim({
			invocationId: 'invocation-a',
			ownerPid: 1,
			ownerStartedAt: 'started',
			executionId: null,
			revisionId: 'revision-a',
			resourceId: 'resource-a',
			operationId: 'operation-a',
			attemptId: 'attempt-a',
			workspacePath: '/workspace/a',
			destinationKey: 'main',
		})
		const second = newWriterClaim({
			invocationId: 'invocation-a',
			ownerPid: 1,
			ownerStartedAt: 'started',
			executionId: null,
			revisionId: 'revision-a',
			resourceId: 'resource-b',
			operationId: 'operation-b',
			attemptId: 'attempt-b',
			workspacePath: '/workspace/b',
			destinationKey: 'main',
		})
		expect(() => assertNoConflictingClaims([first], second)).toThrow(/conflicts/)
	})
})
