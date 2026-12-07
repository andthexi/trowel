import type { ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { appendFile, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'
import { Writable } from 'node:stream'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	attemptSchema,
	candidateSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { runOwnedExecution, type OwnedExecutionArgs, type OwnedExecutionResult } from './execution.ts'
import { runCandidateGates } from './gates.ts'
import { readWriterClaim } from './ownership.ts'
import { ensureFailureEpisode, prepareRecoveryAttempt, readRecoveryReservation } from './recovery.ts'

type Owner = {
	signal: AbortSignal
	pending: Set<Promise<unknown>>
	children: Array<{ child: ChildProcess; close: Promise<unknown> }>
	cleanups: Array<() => Promise<void>>
}
type Fixture = {
	repo: Awaited<ReturnType<typeof setupTestRepo>>
	store: WorkflowStore
	args: OwnedExecutionArgs
	launches: number
	mode: 'ready' | 'malformed'
	first?: OwnedExecutionResult
	gate?: Awaited<ReturnType<typeof runCandidateGates>>
	assessment?: Awaited<ReturnType<typeof runReadOnlyAssessment>>
	episode?: Awaited<ReturnType<typeof ensureFailureEpisode>>
	plan?: Awaited<ReturnType<typeof prepareRecoveryAttempt>>
}
let owner: Owner | null = null,
	fixture: Fixture | null = null
let drain: Promise<void> = Promise.resolve()

async function progress(phase: string, facts: Record<string, unknown> = {}) {
	if (process.env.EXECUTION_CONTROL_PROGRESS)
		await appendFile(
			process.env.EXECUTION_CONTROL_PROGRESS,
			JSON.stringify({ phase, at: performance.now(), ...facts }) + '\n',
		)
}
function owned<T>(phase: string, fn: () => Promise<T>): Promise<T> {
	const current = owner
	if (!current || current.signal.aborted) throw new Error('Direct runner has no live fixture owner.')
	// Register before fn can allocate a file, adapter or child.
	const promise = Promise.resolve().then(async () => {
		await progress(`${phase}:enter`)
		const result = await fn()
		await progress(`${phase}:done`)
		return result
	})
	current.pending.add(promise)
	void promise.then(
		() => current.pending.delete(promise),
		() => current.pending.delete(promise),
	)
	return promise
}
function f(): Fixture {
	if (!fixture) throw new Error('Direct fixture missing.')
	return fixture
}
function receipt(operation: OperationRecord, kind: string, payload: Record<string, unknown>): ReceiptRecord {
	return {
		id: randomUUID(),
		changeId: operation.changeId,
		operationId: operation.id,
		kind,
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload,
		createdAt: new Date().toISOString(),
	}
}
async function persistStopping() {
	const { store, args } = f()
	const current = await store.read(operationSchema, args.operation.id)
	if (!current) throw new Error('Operation missing at external control boundary.')
	await store.appendReceiptAndTransition(
		operationSchema,
		current.id,
		current,
		receipt(current, 'test-external-control-stopping', {}),
		(actual) => ({ ...actual, desiredControl: 'stopping' as const, updatedAt: new Date().toISOString() }),
	)
	expect((await store.read(operationSchema, current.id))?.desiredControl).toBe('stopping')
}
async function launch({
	outputPath,
	writeOutput,
}: Parameters<Awaited<ReturnType<OwnedExecutionArgs['resolveSelection']>>['launch']>[0]) {
	const current = owner,
		actual = f()
	if (!current || current.signal.aborted) throw new Error('Expired fixture cannot launch a child.')
	actual.launches += 1
	const script =
		"const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));process.stdout.write('actual stdout');process.stderr.write('actual stderr');fs.writeFileSync('README.md','child source '+o.executionId+'\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','actual direct runner child']);o.verdict='ready';o.notes='Committed source.';fs.writeFileSync(p,process.argv[2]==='malformed'?'{bad json':JSON.stringify(o))"
	const child = spawnHarness(process.execPath, ['-e', script, outputPath, actual.mode], {
		cwd: actual.args.workspacePath,
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	const outputTasks: Promise<void>[] = []
	const sink = (stream: 'stdout' | 'stderr') =>
		new Writable({
			write(chunk, _encoding, callback) {
				const work = writeOutput(stream, chunk)
				outputTasks.push(work)

				void work.then(
					() => callback(),
					(error: Error) => callback(error),
				)
			},
		})
	const stdout = sink('stdout'),
		stderr = sink('stderr')
	stdout.on('error', () => {})
	stderr.on('error', () => {})
	const close = waitForChildClose(child).then(async () => {
		await Promise.all(outputTasks)
		if (!child.stdout?.readableEnded || !child.stderr?.readableEnded)
			throw new Error('Actual child pipes did not drain.')
	})
	current.children.push({ child, close })
	void close.catch(() => undefined)
	child.stdout?.pipe(stdout)
	child.stderr?.pipe(stderr)
	child.stdin?.end()
	return { child, waitForExit: waitForChildExit(child) }
}

beforeEach(async (context) => {
	await drain
	if (owner || fixture) throw new Error('Prior direct runner did not drain.')
	owner = { signal: context.signal, pending: new Set(), children: [], cleanups: [] }
})
beforeEach(() =>
	owned('repo-bootstrap', async () => {
		const current = owner!
		const repo = await setupTestRepo({ prefix: 'trowel-control-repo-' })
		let store: WorkflowStore | null = null,
			storageRoot: string | null = null
		current.cleanups.push(async () => {
			// This fixture never deletes its own held/unknown/control-refused work.
			const uncertain = store && (await store.list(resourceSchema)).some((r) => r.state !== 'released')
			await store?.close()
			await progress('fixture-preserved', { root: repo.root, storageRoot, uncertain: Boolean(uncertain) })
		})
		storageRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-control-store-'))
		const filePath = path.join(storageRoot, 'workflow.json')
		await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
		await writeFile(
			path.join(repo.root, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: filePath },
				harness: { type: 'claude' },
				turn: { copyToWorktree: [], maxConcurrent: 1 },
				work: { gate: ['node -e "process.exit(1)"'] },
			}),
		)
		await exec('git', ['-C', repo.root, 'add', '.trowel/config.json'])
		await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'direct runner config'])
		const git = createRepoGit(repo.root),
			source = await git.resolveRef('HEAD', repo.root)
		store = await WorkflowStore.open({
			filePath,
			projectRoot: repo.root,
			projectId: 'execution-control',
			initialize: true,
		})
		const now = new Date().toISOString(),
			operationId = randomUUID(),
			revisionId = randomUUID()
		const operation: OperationRecord = {
			id: operationId,
			changeId: '1',
			revisionId,
			kind: 'sliceImplement',
			sliceIds: [],
			expectedVersion: '1',
			sourceRef: 'refs/heads/main',
			destinationRef: 'refs/heads/main',
			expectedSource: source,
			expectedBase: source,
			desiredControl: 'running',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: now,
		}
		const args: OwnedExecutionArgs = {
			store,
			git,
			operation,
			attempt: {
				id: randomUUID(),
				changeId: '1',
				operationId,
				ordinal: '1',
				budget: '0',
				consumedAt: now,
				recoveryEpisodeId: null,
				reworkEpisodeId: null,
				grantId: null,
			},
			workspacePath: repo.root,
			destinationKey: operationId,
			instructions: 'Actual direct runner.',
			contextSnapshot: {},
			maxConcurrent: 1,
			commitCount: async (cwd) =>
				Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${source}..HEAD`])).stdout.trim()),
			resolveSelection: async () => ({
				harness: { name: 'fixture-node', model: null },
				instructions: 'Actual direct runner.',
				contextSnapshot: {},
				configIdentity: 'direct-runner',
				launch,
			}),
		}
		fixture = { repo, store, args, launches: 0, mode: 'ready' }
	}),
)
beforeEach(() =>
	owned('domain-admission', async () => {
		const { store, args } = f(),
			operation = args.operation,
			now = operation.updatedAt
		await store.withSession(async () => {
			await store.admitChange(
				{
					id: '1',
					title: 'Actual direct runner',
					body: 'Control admission boundary.',
					targetBranch: 'main',
					changeBranch: 'main',
					createdAt: now,
					closedAt: null,
					activeRevisionId: operation.revisionId,
					materialization: {},
				},
				{ ...receipt(operation, 'change-admitted', {}), operationId: null },
			)
			await store.insertImmutable(revisionSchema, {
				id: operation.revisionId,
				changeId: '1',
				revision: '1',
				parentRevisionId: null,
				contract: {},
				blockerGraph: {},
				approvedAt: now,
				approvedBy: 'fixture',
			})
			await store.admitOperation(operation, receipt(operation, 'operation-admitted', {}))
		})
	}),
)
afterEach(() => {
	const current = owner
	if (!current) return drain
	drain = (async () => {
		while (current.pending.size) await Promise.allSettled([...current.pending])
		for (const child of pendingSignalRunners) child.stdin?.end()
		pendingSignalRunners.clear()
		preparedSignalRunner = null
		const errors = (await Promise.allSettled(current.children.map((c) => c.close))).flatMap((r) =>
			r.status === 'rejected' ? [r.reason] : [],
		)
		for (const cleanup of current.cleanups.reverse())
			try {
				await cleanup()
			} catch (error) {
				errors.push(error)
			}
		owner = null
		fixture = null
		if (errors.length) throw new AggregateError(errors, 'Direct runner drain failed; fixture preserved.')
	})()
	return drain
})

async function assertStopped(result: OwnedExecutionResult) {
	const actual = f(),
		claim = readWriterClaim(result.resource)
	expect(result.stopRequested).toBe(true)
	expect(result.candidate).toBeNull()
	expect(result.verdict).toBeNull()
	expect(result.execution.outcome).toBe('interrupted')
	expect(result.execution.metadata.exitCode).toBe(0)
	expect(result.execution.metadata.signal).toBeNull()
	expect(result.resource.state).toBe('held')
	expect(claim).toMatchObject({
		phase: 'stopped',
		originalExitObserved: true,
		stdoutClosed: true,
		stderrClosed: true,
	})
	expect(await actual.store.list(candidateSchema)).toEqual([])
	expect(await actual.store.read(executionSchema, result.execution.id)).toEqual(result.execution)
	expect(await actual.store.read(resourceSchema, result.resource.id)).toEqual(result.resource)
	expect(
		(await actual.store.readHistory(receiptSchema)).find(
			(r) => r.kind === 'execution-terminal' && r.payload.executionId === result.execution.id,
		)?.payload,
	).toMatchObject({ outcome: 'interrupted', stdoutClosed: true, stderrClosed: true, candidateId: null })
	expect((await actual.store.readOutputChunks(result.execution.id)).map((r) => r.payload)).toEqual(
		expect.arrayContaining(['actual stdout', 'actual stderr']),
	)
}

const pendingSignalRunners = new Set<ChildProcess>()
async function prepareSignalRunner() {
	const script = `
import { writeFile } from 'node:fs/promises';
import { Writable } from 'node:stream';
import { ChildProcess } from 'node:child_process';
import { WorkflowStore } from './src/storages/workflow-store.ts';
import { attemptSchema } from './src/storages/models.ts';
import { createRepoGit } from './src/utils/git-ops.ts';
import { exec } from './src/utils/shell.ts';
import { spawnHarness, waitForChildExit } from './src/harnesses/process.ts';
import { runOwnedExecution, continueOwnedExecution } from './src/work/execution.ts';
process.stdout.write('RUNNER_MODULES_READY\\n');
const inputLine=await new Promise(resolve=>{let text='';process.stdin.setEncoding('utf8');process.stdin.on('data',chunk=>{text+=chunk;if(text.includes('\\n'))resolve(text.slice(0,text.indexOf('\\n')))});process.stdin.on('end',()=>{if(!text)resolve(null)})});
if(inputLine===null)process.exit(0);
const input=JSON.parse(inputLine);
const store=await WorkflowStore.open(input.identity),git=createRepoGit(input.workspacePath);
// Continuation must supply the actual consumed record, not request-time consumedAt.
if(input.continuation)input.attempt=await store.read(attemptSchema,input.attempt.id);
let treeReads=0,signals=0;
const interrupt=async()=>{const keepAlive=setInterval(()=>{},100);try{const delivered=new Promise(resolve=>process.once('SIGINT',resolve));process.kill(process.pid,'SIGINT');await delivered;signals++}finally{clearInterval(keepAlive)}};
// Public session wrapper delegates every write to the real adapter first.
// Hold only completion delivery, then deliver a real OS signal after commit.
if(input.boundary==='terminal-completion'){const realSession=store.withSession.bind(store);store.withSession=async fn=>{const result=await realSession(fn);if(result?.candidate&&result?.execution)await interrupt();return result}};
// Await the original real lock result: the actual unlock precedes this signal.
let unlockedResult=null;
if(input.boundary==='runner-return'){const realLock=store.withRunnerLock.bind(store);store.withRunnerLock=async fn=>{const result=await realLock(fn);unlockedResult=JSON.parse(JSON.stringify(result));await interrupt();return result}};
// Hold only stdin-close request delivery while delivering actual SIGINT. The
// actual helper/pipe close still occurs and is awaited by production drainage.
if(input.boundary==='controller-drain'){const realLock=store.withRunnerLock.bind(store);store.withRunnerLock=async fn=>{const result=await realLock(fn);unlockedResult=JSON.parse(JSON.stringify(result));const helper=process._getActiveHandles().find(h=>h instanceof ChildProcess&&h.spawnargs.includes('--input-type=module'));if(!helper)throw Error('Actual Git helper missing');const end=helper.stdin.end.bind(helper.stdin);helper.stdin.end=(...args)=>{interrupt().then(()=>end(...args));return helper.stdin};return result}};
const childScript=${JSON.stringify("const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));process.stdout.write('actual stdout');process.stderr.write('actual stderr');fs.writeFileSync('README.md','actual signal child source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','signal child']);o.verdict='ready';o.notes='Committed source.';fs.writeFileSync(p,JSON.stringify(o))")};
const args={store,git:{...git,resolveRef:async(ref,cwd)=>{const value=await git.resolveRef(ref,cwd);if(input.boundary==='source'&&ref==='HEAD^{tree}'&&++treeReads===2)await interrupt();return value}},operation:input.operation,attempt:input.attempt,workspacePath:input.workspacePath,destinationKey:input.destinationKey,instructions:input.instructions,contextSnapshot:{},maxConcurrent:1,
commitCount:async(cwd)=>{if(input.boundary==='commit')await interrupt();return Number((await exec('git',['-C',cwd,'rev-list','--count',input.operation.expectedSource+'..HEAD'])).stdout.trim())},
resolveSelection:async()=>({harness:{name:'fixture-node',model:null},instructions:input.instructions,contextSnapshot:{},configIdentity:'actual-process-signal',launch:async({outputPath,writeOutput})=>{const script=input.continuation?childScript.replace('actual signal child source','actual continuation signal child source'):childScript;const child=spawnHarness(process.execPath,['-e',script,outputPath],{cwd:input.workspacePath,stdio:['pipe','pipe','pipe']});const sink=stream=>new Writable({write(chunk,encoding,callback){writeOutput(stream,chunk).then(()=>callback(),callback)}});child.stdout.pipe(sink('stdout'));child.stderr.pipe(sink('stderr'));child.stdin.end();return {child,waitForExit:waitForChildExit(child)}}})};
try{const result=input.continuation?await continueOwnedExecution({...args,...input.continuation}):await runOwnedExecution(args);await writeFile(input.resultPath,JSON.stringify({result,signals,treeReads,unlockedResult}));}finally{await store.close()}
`
	const current = owner!
	const child = spawnHarness(process.execPath, ['--input-type=module', '-e', script], {
		cwd: process.cwd(),
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	pendingSignalRunners.add(child)
	const abortStartup = () => {
		child.stdin?.end()
	}
	current.signal.addEventListener('abort', abortStartup, { once: true })
	let stderr = '',
		stdout = ''
	child.stderr?.on('data', (chunk: Buffer) => {
		stderr += chunk.toString()
	})
	const close = waitForChildClose(child)
	current.children.push({ child, close })
	void close.catch(() => undefined)
	void close
		.finally(() => {
			pendingSignalRunners.delete(child)
			current.signal.removeEventListener('abort', abortStartup)
		})
		.catch(() => undefined)
	// Startup only: module imports complete before the real input/entry exists.
	await new Promise<void>((resolve, reject) => {
		child.stdout?.on('data', (chunk: Buffer) => {
			stdout += chunk.toString()
			if (stdout.includes('RUNNER_MODULES_READY\n')) resolve()
		})
		void close.then(() => reject(new Error(`Dedicated runner closed before readiness: ${stderr}`)), reject)
	})
	return { child, close, stderr: () => stderr }
}
let preparedSignalRunner: Awaited<ReturnType<typeof prepareSignalRunner>> | null = null

async function signalInActualRunner(
	boundary: 'commit' | 'source' | 'terminal-completion' | 'runner-return' | 'controller-drain',
	continuation?: OwnedExecutionResult,
): Promise<OwnedExecutionResult> {
	// Vitest threads share the supervisor PID; target a dedicated real runner.
	const actual = f()
	const resultPath = path.join(path.dirname(actual.store.identity.filePath), `signal-result-${randomUUID()}.json`)

	await progress(`actual-process-sigint:${boundary}:enter`, { resultPath })
	const runner = preparedSignalRunner ?? (await prepareSignalRunner())
	preparedSignalRunner = null
	const { child, close } = runner
	pendingSignalRunners.delete(child)
	child.stdin?.end(
		JSON.stringify({
			identity: actual.store.identity,
			operation: actual.args.operation,
			attempt: actual.args.attempt,
			workspacePath: actual.args.workspacePath,
			destinationKey: actual.args.destinationKey,
			instructions: actual.args.instructions,
			resultPath,
			boundary,
			...(continuation
				? {
						continuation: {
							resourceId: continuation.resource.id,
							executionId: continuation.execution.id,
							checkpointId: readWriterClaim(continuation.resource)!.checkpointId,
						},
					}
				: {}),
		}) + '\n',
	)
	const exit = await close
	expect(exit, runner.stderr()).toMatchObject({ code: 0, signal: null })
	const evidence = JSON.parse(await readFile(resultPath, 'utf8')) as {
		result: OwnedExecutionResult
		signals: number
		treeReads: number
		unlockedResult: OwnedExecutionResult | null
	}
	expect(evidence.signals).toBe(1)
	if (boundary === 'runner-return') {
		expect(evidence.unlockedResult?.stopRequested).toBe(false)
		expect(evidence.result).toEqual({ ...evidence.unlockedResult, stopRequested: true })
	}
	if (boundary === 'controller-drain') {
		expect(evidence.unlockedResult?.stopRequested).toBe(false)
		expect(evidence.result).toEqual({ ...evidence.unlockedResult, stopRequested: true })
	}
	if (boundary === 'source') expect(evidence.treeReads).toBe(2)
	await progress(`actual-process-sigint:${boundary}:done`, { executionId: evidence.result.execution.id })
	return evidence.result
}

describe('direct runner control fences', () => {
	beforeEach(async (context) => {
		if (context.task.name.startsWith('actual SIGINT'))
			preparedSignalRunner = await owned('signal-module-startup', prepareSignalRunner)
	})
	test('actual SIGINT during outer Git helper drain retains listener and joins immutable result', () =>
		owned('controller-drain-sigint', async () => {
			await assertCommittedStop(await signalInActualRunner('controller-drain'))
		}))
	test('actual SIGINT after actual runner unlock preserves committed facts and joins final stop notification', () =>
		owned('runner-return-sigint', async () => {
			await assertCommittedStop(await signalInActualRunner('runner-return'))
		}))
	test('actual SIGINT after real terminal commit returns immutable Candidate truthfully with stop intent', () =>
		owned('terminal-completion-sigint', async () => {
			const actual = f(),
				result = await signalInActualRunner('terminal-completion')
			expect(result.stopRequested).toBe(true)
			expect(result.candidate).not.toBeNull()
			expect(result.execution.outcome).toBe('completed:ready')
			expect(result.resource.state).toBe('released')
			expect(result.verdict?.verdict).toBe('ready')
			expect(await actual.store.read(candidateSchema, result.candidate!.id)).toEqual(result.candidate)
			expect(await actual.store.read(executionSchema, result.execution.id)).toEqual(result.execution)
			expect(await actual.store.read(resourceSchema, result.resource.id)).toEqual(result.resource)
			expect(
				(await actual.store.readHistory(receiptSchema)).find(
					(r) => r.kind === 'execution-terminal' && r.payload.executionId === result.execution.id,
				)?.payload,
			).toMatchObject({
				outcome: 'completed:ready',
				candidateId: result.candidate!.id,
				stdoutClosed: true,
				stderrClosed: true,
			})
		}))
	test('external callback persists stopping but returns running before reservation; no launch or counter overwrite', () =>
		owned('callback-inverse', async () => {
			const actual = f(),
				listeners = process.listenerCount('SIGINT')
			let callbacks = 0
			actual.args.checkControl = async () => {
				callbacks += 1
				await persistStopping()
				return 'running'
			}
			await expect(runOwnedExecution(actual.args)).rejects.toThrow(/before reservation/)
			expect(callbacks).toBe(1)
			expect(actual.launches).toBe(0)
			expect(process.listenerCount('SIGINT')).toBe(listeners)
			expect((await actual.store.read(operationSchema, actual.args.operation.id))?.attemptCount).toBe('0')
			expect((await actual.store.read(operationSchema, actual.args.operation.id))?.desiredControl).toBe(
				'stopping',
			)
			expect(await actual.store.list(attemptSchema)).toEqual([])
			expect(await actual.store.list(resourceSchema)).toEqual([])
			expect(await actual.store.list(executionSchema)).toEqual([])
			expect(await actual.store.list(candidateSchema)).toEqual([])
		}))
	test('external callback persists stopping at final launch fence but returns running; zero launch and consumed counter retained', () =>
		owned('final-callback-inverse', async () => {
			const actual = f(),
				resolve = actual.args.resolveSelection
			let final = false
			actual.args.checkControl = async () => {
				if (final) await persistStopping()
				return 'running'
			}
			actual.args.resolveSelection = async () => ({
				...(await resolve()),
				beforeLaunch: async () => {
					final = true
				},
			})
			await expect(runOwnedExecution(actual.args)).rejects.toThrow(/final launch fence/)
			expect(actual.launches).toBe(0)
			expect(await actual.store.read(operationSchema, actual.args.operation.id)).toMatchObject({
				desiredControl: 'stopping',
				attemptCount: '1',
			})
			expect(await actual.store.list(attemptSchema)).toHaveLength(1)
			expect(await actual.store.list(candidateSchema)).toEqual([])
		}))
	test('actual SIGINT during post-child commitCount withholds Candidate and retains real exit and pipe facts', () =>
		owned('postchild-commit-sigint', async () => {
			await assertStopped(await signalInActualRunner('commit'))
		}))
	test('actual SIGINT during final source proof rolls back Candidate admission before release', () =>
		owned('postchild-final-source-sigint', async () => {
			await assertStopped(await signalInActualRunner('source'))
		}))
})

async function assertCommittedStop(result: OwnedExecutionResult) {
	const actual = f()
	expect(result.stopRequested).toBe(true)
	expect(result.candidate).not.toBeNull()
	expect(result.execution.outcome).toBe('completed:ready')
	expect(result.resource.state).toBe('released')
	expect(result.verdict?.verdict).toBe('ready')
	expect(await actual.store.read(candidateSchema, result.candidate!.id)).toEqual(result.candidate)
	expect(await actual.store.read(executionSchema, result.execution.id)).toEqual(result.execution)
	expect(await actual.store.read(resourceSchema, result.resource.id)).toEqual(result.resource)
	expect(
		(await actual.store.readHistory(receiptSchema)).find(
			(r) => r.kind === 'execution-terminal' && r.payload.executionId === result.execution.id,
		)?.payload,
	).toMatchObject({
		outcome: 'completed:ready',
		candidateId: result.candidate!.id,
		stdoutClosed: true,
		stderrClosed: true,
	})
}

describe('actual continuation runner return', () => {
	beforeEach(() =>
		owned('actual-interrupted-continuation-origin', async () => {
			f().first = await signalInActualRunner('commit')
			await assertStopped(f().first!)
		}),
	)
	beforeEach(() =>
		owned('continuation-module-startup', async () => {
			preparedSignalRunner = await prepareSignalRunner()
		}),
	)
	test('continueOwnedExecution retains stop listener through outer Git helper drain', () =>
		owned('continuation-controller-drain-sigint', async () => {
			await assertCommittedStop(await signalInActualRunner('controller-drain', f().first))
		}))
	test('continueOwnedExecution joins actual unlock SIGINT without rewriting committed Candidate', () =>
		owned('continuation-runner-return-sigint', async () => {
			await assertCommittedStop(await signalInActualRunner('runner-return', f().first!))
		}))
})

describe('authentic retained attempted-child refusal', () => {
	beforeEach(() =>
		owned('retained-real-producer', async () => {
			const actual = f()
			actual.first = await runOwnedExecution(actual.args)
			expect(actual.first.candidate).not.toBeNull()
		}),
	)
	beforeEach(() =>
		owned('retained-real-failed-gate', async () => {
			const actual = f()
			actual.gate = await runCandidateGates({
				store: actual.store,
				candidateId: actual.first!.candidate!.id,
				attemptId: actual.args.attempt.id,
				step: 'implement',
				projectRoot: actual.repo.root,
				workspace: actual.args.workspacePath,
			})
			expect(actual.gate.gate.status).toBe('failed')
		}),
	)
	beforeEach(() =>
		owned('retained-real-classifier', async () => {
			const actual = f()
			actual.assessment = await runReadOnlyAssessment({
				store: actual.store,
				git: actual.args.git,
				changeId: '1',
				operationId: actual.args.operation.id,
				candidateId: actual.first!.candidate!.id,
				resourceId: actual.first!.resource.id,
				role: 'classifier',
				workspacePath: actual.args.workspacePath,
				context: { kind: 'gate', gateId: actual.gate!.gate.id, phase: 'implement' },
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						cause: 'gate',
						evidence: [`gate:${actual.gate!.gate.id}`, `execution:${actual.gate!.executionId}`],
						proposal: 'repair',
						explanation: 'Actual Gate command failed.',
					}),
				}),
			})
		}),
	)
	beforeEach(() =>
		owned('retained-real-episode', async () => {
			const actual = f()
			actual.episode = await ensureFailureEpisode({
				store: actual.store,
				changeId: '1',
				operationId: actual.args.operation.id,
				revisionId: actual.args.operation.revisionId,
				kind: 'recovery',
				projectMaxAttempts: 1,
				failure: { kind: 'gate', id: actual.gate!.gate.id },
			})
		}),
	)
	beforeEach(() =>
		owned('retained-real-plan', async () => {
			const actual = f()
			actual.plan = await prepareRecoveryAttempt({
				store: actual.store,
				changeId: '1',
				operationId: actual.args.operation.id,
				revisionId: actual.args.operation.revisionId,
				kind: 'recovery',
				episodeId: actual.episode!.id,
				expectedUsed: '0',
				planId: randomUUID(),
				attemptId: randomUUID(),
				failure: { kind: 'gate', id: actual.gate!.gate.id },
			})
		}),
	)
	beforeEach(() =>
		owned('retained-entry-from-actual-history', async () => {
			const actual = f(),
				first = actual.first!,
				history = await actual.store.readHistory(receiptSchema)
			const operation = await actual.store.read(operationSchema, actual.args.operation.id)
			if (!operation) throw new Error('Actual retained Operation missing.')
			actual.args = {
				...actual.args,
				operation,
				attempt: actual.plan!.attempt,
				retainedCandidate: {
					kind: 'retained-candidate',
					candidateId: first.candidate!.id,
					producerExecutionId: first.execution.id,
					producerResourceId: first.resource.id,
					producerTerminalReceiptId: history.find(
						(r) => r.kind === 'execution-terminal' && r.payload.executionId === first.execution.id,
					)!.id,
					candidateReceiptId: history.find(
						(r) => r.kind === 'candidate-admitted' && r.payload.executionId === first.execution.id,
					)!.id,
					planId: actual.plan!.planId,
					assessmentId: actual.assessment!.assessment.id,
					assessmentReceiptId: actual.assessment!.receipt.id,
				},
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null },
					instructions: actual.args.instructions,
					contextSnapshot: { owningProjectRoot: actual.repo.root },
					configIdentity: 'actual-retained',
					configuredInputSelection: [],
					launch,
				}),
			}
			// Use the resolved complete effective config, not an invented positive proof.
			const { loadConfig } = await import('../config/config.ts')
			const effective = (await loadConfig(actual.repo.root)).config
			const select = actual.args.resolveSelection
			actual.args.resolveSelection = async () => {
				const selection = await select()
				return { ...selection, contextSnapshot: { ...selection.contextSnapshot, effectiveConfig: effective } }
			}
			await progress('retained-entry-ready', {
				root: actual.repo.root,
				store: actual.store.identity.filePath,
				candidateId: first.candidate!.id,
				attemptId: actual.args.attempt.id,
			})
		}),
	)
	let inventoryRunner: Awaited<ReturnType<typeof prepareInventoryRunner>> | null = null
	async function prepareInventoryRunner() {
		const actual = f(),
			selected = await actual.args.resolveSelection()
		const resultPath = path.join(
			path.dirname(actual.store.identity.filePath),
			`inventory-signal-${randomUUID()}.json`,
		)
		const script = `
import { writeFile, appendFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { Writable } from 'node:stream';
import { WorkflowStore } from './src/storages/workflow-store.ts';
import { resourceSchema, receiptSchema } from './src/storages/models.ts';
import { createRepoGit } from './src/utils/git-ops.ts';
import { exec } from './src/utils/shell.ts';
import { spawnHarness, waitForChildExit } from './src/harnesses/process.ts';
import { runOwnedExecution } from './src/work/execution.ts';
process.stdout.write('RUNNER_MODULES_READY\\n');
const inputLine=await new Promise(resolve=>{let text='';process.stdin.setEncoding('utf8');process.stdin.on('data',chunk=>{text+=chunk;if(text.includes('\\n'))resolve(text.slice(0,text.indexOf('\\n')))});process.stdin.on('end',()=>{if(!text)resolve(null)})});
if(inputLine===null)process.exit(0);
const input=JSON.parse(inputLine),store=await WorkflowStore.open(input.identity),git=createRepoGit(input.args.workspacePath);
let snapshot=null,signals=0,launches=0,result=null,failure=null;
const progress=async phase=>{if(input.progressPath)await appendFile(input.progressPath,JSON.stringify({phase,at:performance.now(),resultPath:input.resultPath})+'\\n')};
const childScript=${JSON.stringify("const fs=require('node:fs'),cp=require('node:child_process');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p,'utf8'));process.stdout.write('actual stdout');process.stderr.write('actual stderr');fs.writeFileSync('README.md','actual retained inventory child '+o.executionId+'\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','retained inventory signal child']);o.verdict='ready';o.notes='Committed source.';fs.writeFileSync(p,JSON.stringify(o))")};
const args={...input.args,store,git,commitCount:async cwd=>{
await progress('retained-inventory-sigint:actual-postchild-boundary');
const resource=(await store.list(resourceSchema)).find(r=>r.state==='active');
if(!resource)throw new Error('Actual retained child has no active Resource');
const receipt={id:randomUUID(),changeId:resource.changeId,operationId:resource.operationId,kind:'test-same-owner-inventory-drift',sourceId:input.args.operation.expectedSource,baseId:input.args.operation.expectedBase,payload:{resourceId:resource.id},createdAt:new Date().toISOString()};
snapshot=await store.appendReceiptAndTransition(resourceSchema,resource.id,resource,receipt,current=>({...current,inventory:['same-owner-inventory-drift']}));
await progress('retained-inventory-sigint:inventory-persisted');
const keepAlive=setInterval(()=>{},100);try{const delivered=new Promise(resolve=>process.once('SIGINT',resolve));process.kill(process.pid,'SIGINT');await delivered;signals++}finally{clearInterval(keepAlive)};
return Number((await exec('git',['-C',cwd,'rev-list','--count',input.args.operation.expectedSource+'..HEAD'])).stdout.trim())},
resolveSelection:async()=>({...input.selection,launch:async({outputPath,writeOutput})=>{launches++;const child=spawnHarness(process.execPath,['-e',childScript,outputPath],{cwd:input.args.workspacePath,stdio:['pipe','pipe','pipe']});const sink=stream=>new Writable({write(chunk,encoding,callback){writeOutput(stream,chunk).then(()=>callback(),callback)}});child.stdout.pipe(sink('stdout'));child.stderr.pipe(sink('stderr'));child.stdin.end();return {child,waitForExit:waitForChildExit(child)}}})};
try{await progress('retained-inventory-sigint:real-entry');try{result=await runOwnedExecution(args)}catch(error){failure={name:error.name,message:error.message,errors:error.errors?.map(e=>({name:e.name,message:e.message}))}}await writeFile(input.resultPath,JSON.stringify({result,failure,snapshot,signals,launches}));await progress('retained-inventory-sigint:actual-settlement')}finally{await store.close()}
`
		await progress('retained-inventory-sigint:dedicated-runner-start', { resultPath })
		const { store: _store, git: _git, resolveSelection: _select, commitCount: _count, ...args } = actual.args
		const { launch: _launch, ...selection } = selected
		const current = owner!
		const child = spawnHarness(process.execPath, ['--input-type=module', '-e', script], {
			cwd: process.cwd(),
			stdio: ['pipe', 'pipe', 'pipe'],
		})
		pendingSignalRunners.add(child)
		const abortStartup = () => {
			child.stdin?.end()
		}
		current.signal.addEventListener('abort', abortStartup, { once: true })
		let stderr = '',
			stdout = ''
		child.stderr?.on('data', (chunk: Buffer) => {
			stderr += chunk.toString()
		})
		const close = waitForChildClose(child)
		current.children.push({ child, close })
		void close.catch(() => undefined)
		void close
			.finally(() => {
				pendingSignalRunners.delete(child)
				current.signal.removeEventListener('abort', abortStartup)
			})
			.catch(() => undefined)
		await new Promise<void>((resolve, reject) => {
			child.stdout?.on('data', (chunk: Buffer) => {
				stdout += chunk.toString()
				if (stdout.includes('RUNNER_MODULES_READY\n')) resolve()
			})
			void close.then(() => reject(new Error(`Inventory runner closed before readiness: ${stderr}`)), reject)
		})
		return {
			child,
			close,
			resultPath,
			stderr: () => stderr,
			input: JSON.stringify({
				identity: actual.store.identity,
				args,
				selection,
				resultPath,
				progressPath: process.env.EXECUTION_CONTROL_PROGRESS,
			}),
		}
	}
	beforeEach(async (context) => {
		inventoryRunner = null
		if (context.task.name.startsWith('retained real post-child inventory drift'))
			inventoryRunner = await owned('inventory-module-startup', prepareInventoryRunner)
	})
	test('retained real post-child inventory drift then actual SIGINT refuses terminal overwrite through exact unknown', () =>
		owned('retained-inventory-sigint', async () => {
			const actual = f(),
				runner = inventoryRunner!
			if (!runner) throw new Error('Actual preloaded inventory runner missing.')
			const { child, close, resultPath } = runner
			pendingSignalRunners.delete(child)
			child.stdin?.end(runner.input + '\n')
			expect(await close, runner.stderr()).toMatchObject({ code: 0, signal: null })
			const evidence = JSON.parse(await readFile(resultPath, 'utf8')) as {
				result: unknown
				failure: { name: string; message: string; errors: Array<{ message: string }> }
				snapshot: import('../storages/models.ts').ResourceRecord
				signals: number
				launches: number
			}
			expect(evidence.signals).toBe(1)
			expect(evidence.launches).toBe(1)
			expect(evidence.result).toBeNull()
			expect(evidence.failure.name).toBe('AggregateError')
			expect(evidence.failure.message).toMatch(/held transition unproven/)
			expect(evidence.failure.errors.map((e) => e.message)).toEqual([
				expect.stringMatching(/Retained terminal admission lost the exact active Resource projection/),
				expect.stringMatching(/lost the exact current owner/),
			])
			expect(await actual.store.read(resourceSchema, evidence.snapshot.id)).toEqual(evidence.snapshot)
			expect(evidence.snapshot.state).toBe('active')
			expect(evidence.snapshot.inventory).toEqual(['same-owner-inventory-drift'])
			const history = await actual.store.readHistory(receiptSchema)
			expect(
				history.filter(
					(r) =>
						r.payload.executionId === evidence.snapshot.executionId &&
						['execution-terminal', 'execution-resource-stopped', 'execution-writer-unknown'].includes(
							r.kind,
						),
				),
			).toEqual([])
			expect(await actual.store.read(executionSchema, evidence.snapshot.executionId!)).toBeNull()
			expect(await actual.store.list(candidateSchema)).toEqual([actual.first!.candidate])
			expect((await actual.store.read(operationSchema, actual.args.operation.id))?.attemptCount).toBe('2')
		}))
	for (const drift of [false, true])
		test(`retained source read fault after real child; exact unknown${drift ? ' refuses changed current claim without overwrite' : ' retains observed exit and pipe facts'}`, () =>
			owned('retained-source-fault', async () => {
				const actual = f(),
					observe = actual.args.git.observeSourceState!
				let changed = false,
					snapshot: unknown = null
				actual.args.git = {
					...actual.args.git,
					observeSourceState: async (cwd, exemptions) => {
						if (actual.launches === 2) {
							await progress('retained-source-fault:actual-postchild-boundary', { drift })
							await owner!.children[1]!.close
							if (drift && !changed) {
								const resource = (await actual.store.list(resourceSchema)).find(
									(r) => r.state === 'active' && r.executionId !== actual.first!.execution.id,
								)!
								const claim = readWriterClaim(resource)!
								snapshot = await actual.store.appendReceiptAndTransition(
									resourceSchema,
									resource.id,
									resource,
									receipt(actual.args.operation, 'test-external-current-claim-drift', {}),
									(current) => ({
										...current,
										metadata: {
											...current.metadata,
											claim: { ...claim, checkpointId: randomUUID() },
										},
										updatedAt: new Date().toISOString(),
									}),
								)
								changed = true
							}
							throw new Error('Actual post-child source read fault')
						}
						return observe(cwd, exemptions)
					},
				}
				let failure: unknown
				try {
					await runOwnedExecution(actual.args)
				} catch (error) {
					failure = error
				}
				await progress('retained-source-fault:actual-settlement', {
					drift,
					launches: actual.launches,
					failure: failure instanceof Error ? failure.message : String(failure),
				})
				expect(actual.launches).toBe(2)
				const resources = await actual.store.list(resourceSchema),
					current = resources.find(
						(r) =>
							r.kind === 'worktree' &&
							r.metadata.claim &&
							readWriterClaim(r)?.attemptId === actual.args.attempt.id,
					)!
				const unknowns = (await actual.store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'execution-writer-unknown' && r.payload.executionId === current.executionId,
				)
				if (drift) {
					expect(failure).toBeInstanceOf(AggregateError)
					expect((failure as AggregateError).message).toMatch(/held transition unproven/)
					expect((failure as AggregateError).errors.map((e: Error) => e.message)).toEqual([
						expect.stringMatching(/Actual post-child source read fault/),
						expect.stringMatching(/lost the exact current owner/),
					])
					expect(current).toEqual(snapshot)
					expect(unknowns).toEqual([])
					expect(current.state).toBe('active')
				} else {
					expect((failure as Error).message).toMatch(/Actual post-child source read fault/)
					expect(current.state).toBe('held')
					expect(unknowns).toHaveLength(1)
					expect(unknowns[0]!.payload.childFacts).toEqual({
						launchInvoked: true,
						childHandleObserved: true,
						exitCode: 0,
						signal: null,
					})
					expect(readWriterClaim(current)).toMatchObject({
						phase: 'unknown',
						originalExitObserved: true,
						stdoutClosed: true,
						stderrClosed: true,
						stopReceiptId: null,
					})
				}
				expect(current.metadata.cessationEvidence).toBeUndefined()
				expect(await actual.store.list(candidateSchema)).toEqual([actual.first!.candidate])
				expect(
					(await actual.store.readHistory(executionSchema)).filter(
						(e) => e.metadata.attemptId === actual.args.attempt.id,
					),
				).toEqual([])
				expect((await actual.store.read(operationSchema, actual.args.operation.id))?.attemptCount).toBe('2')
			}))
	test('competing same-owner open recovery Episode rejects canonical reservation before selected proof consumption', () =>
		owned('competing-episode', async () => {
			const actual = f(),
				competing = { ...actual.episode!, id: randomUUID() },
				operation = actual.args.operation
			await actual.store.admitFailureEpisode(
				competing,
				receipt(operation, 'failure-episode-opened', {
					episodeId: competing.id,
					kind: 'recovery',
					limit: competing.limit,
					initialFailure: actual.plan!.failure,
					revisionId: operation.revisionId,
					previousClosureReceiptId: null,
				}),
			)
			const bytes = await readFile(actual.store.identity.filePath)
			await expect(
				readRecoveryReservation({
					store: actual.store,
					changeId: '1',
					operationId: operation.id,
					revisionId: operation.revisionId,
					planId: actual.plan!.planId,
					attempt: actual.args.attempt,
					consumed: false,
				}),
			).rejects.toThrow(/Ambiguous open failure episodes/)
			expect(await readFile(actual.store.identity.filePath)).toEqual(bytes)
			expect(actual.launches).toBe(1)
			expect((await actual.store.read(operationSchema, operation.id))?.attemptCount).toBe('1')
		}))
})
