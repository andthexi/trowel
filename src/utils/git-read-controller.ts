import { AsyncLocalStorage } from 'node:async_hooks'
import { spawn, type ChildProcess } from 'node:child_process'
import { createInterface } from 'node:readline'

// An invocation owns a small read-only process, not cached observations. Git
// forks from that process instead of the thread-heavy test/runner address space.
const helperSource = `
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
import { createInterface } from 'node:readline';
const exec = promisify(execFile);
const lines = createInterface({ input: process.stdin });
const pending = new Set();
const metadata = [
 ['rev-parse','HEAD','HEAD^{tree}','--symbolic-full-name','HEAD'],
 ['for-each-ref','--format=%(refname)%00%(objectname)%00%(symref)'],
 ['status','--porcelain','-z','--untracked-files=all'],
 ['ls-files','--stage','-z'], ['ls-files','-v','-z'],
 ['ls-files','--others','--exclude-standard','-z'],
 ['ls-files','--others','--ignored','--exclude-standard','-z']
];
const readMetadata = cwd => new Promise((resolve, reject) => {
 const script = metadata.map((args, index) => 'git -C "$1" ' + args.map(arg => "'" + arg.replaceAll("'", "'\\\\''") + "'").join(' ') + ' >&' + (index + 3) + ' || exit $?').join('\\n');
 const child = spawn('sh', ['-c', script, 'trowel-source-observation', cwd], {
  stdio: ['ignore', 'ignore', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe']
 });
 const outputs = metadata.map(() => []), lengths = metadata.map(() => 0);
 let failure = null, stderr = '';
 child.stderr.on('data', bytes => { if (stderr.length < 65536) stderr += bytes.toString('utf8'); });
 child.on('error', error => { failure = error; });
 for (const [index, stream] of child.stdio.slice(3).entries()) {
  stream.on('error', error => { failure = error; });
  stream.on('data', bytes => {
   lengths[index] += bytes.length;
   if (lengths[index] > 64 * 1024 * 1024) failure = new Error('Git source observation exceeds its output bound.');
   else outputs[index].push(bytes);
  });
 }
 child.once('close', (code, signal) => {
  if (failure) reject(failure);
  else if (code !== 0 || signal !== null) reject(new Error('Git source observation failed (' + (code ?? signal) + '): ' + stderr));
  else resolve(outputs.map(chunks => Buffer.concat(chunks)));
 });
});
for await (const line of lines) {
 const request = JSON.parse(line);
 const task = (async () => {
  try {
   const commands = request.kind === 'metadata' ? metadata
    : request.kind === 'worktrees' ? [['worktree','list','--porcelain']]
    : request.kind === 'ref' ? [['rev-parse','--verify',request.ref]]
    : request.kind === 'commit' ? [['show','-s','--format=%H%n%T%n%P','--end-of-options',request.ref+'^{commit}']]
    : request.kind === 'refs' ? [['for-each-ref','--format=%(refname) %(objectname)']]
    : request.kind === 'common' ? [['rev-parse','--path-format=absolute','--git-common-dir']]
    : request.kind === 'remote' ? [['check-ref-format',request.ref],['ls-remote','--heads','origin',request.ref]] : null;
   if (!commands) throw new Error('Unsupported read-only Git request');
   if(request.kind==='remote'){await exec('git',['-C',request.cwd,...commands[0]],{encoding:'buffer',maxBuffer:64*1024*1024});commands.shift();}
   const results = request.kind === 'metadata'
    ? (await readMetadata(request.cwd)).map(stdout => ({ status: 'fulfilled', value: { stdout } }))
    : await Promise.allSettled(commands.map(args => exec('git',['-C',request.cwd,...args],{encoding:'buffer',maxBuffer:64*1024*1024})));
   const failure = results.find(result => result.status === 'rejected');
   if (failure) throw failure.reason;
   const outputs = results.map(result => result.value.stdout.toString('base64'));
   process.stdout.write(JSON.stringify({id:request.id,outputs})+'\\n');
  } catch (error) { process.stdout.write(JSON.stringify({id:request.id,error:error.message})+'\\n'); }
 })();
 pending.add(task); task.finally(() => pending.delete(task));
}
await Promise.allSettled([...pending]);
`
type Request = {
	kind: 'metadata' | 'worktrees' | 'ref' | 'commit' | 'refs' | 'common' | 'remote'
	cwd: string
	ref?: string
}
type Controller = {
	open: boolean
	child: ChildProcess | null
	pending: Map<number, { resolve: (outputs: Buffer[]) => void; reject: (error: Error) => void }>
	sequence: number
	close: Promise<void> | null
}
const controllers = new AsyncLocalStorage<Controller>()

function start(controller: Controller): ChildProcess {
	const child = spawn(process.execPath, ['--input-type=module', '-e', helperSource], {
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	controller.child = child
	let failure: Error | null = null
	let stderr = ''
	const rejectPending = (error: Error) => {
		for (const request of controller.pending.values()) request.reject(error)
		controller.pending.clear()
	}
	child.stderr!.on('data', (bytes: Buffer) => {
		if (stderr.length < 65536) stderr += bytes.toString('utf8')
	})
	child.on('error', (error) => {
		failure = error
		rejectPending(error)
	})
	child.stdin!.on('error', (error) => {
		failure = error
		rejectPending(error)
	})
	const lines = createInterface({ input: child.stdout! })
	lines.on('line', (line) => {
		try {
			const response = JSON.parse(line) as { id: number; outputs?: string[]; error?: string }
			const request = controller.pending.get(response.id)
			if (!request) throw new Error('Read-only Git controller returned an unknown request')
			controller.pending.delete(response.id)
			if (response.error !== undefined) request.reject(new Error(response.error))
			else request.resolve(response.outputs!.map((bytes) => Buffer.from(bytes, 'base64')))
		} catch (error) {
			failure = error as Error
			rejectPending(failure)
		}
	})
	controller.close = new Promise<void>((resolve, reject) =>
		child.once('close', (code, signal) => {
			const error =
				failure ??
				(code !== 0 || signal !== null
					? new Error(`Read-only Git controller failed (${code ?? signal}): ${stderr}`)
					: null)
			rejectPending(error ?? new Error('Read-only Git controller closed before request completion'))
			if (error) reject(error)
			else resolve()
		}),
	)
	void controller.close.catch(() => undefined)
	return child
}

/** null means no invocation controller; callers keep their standalone boundary. */
export function readControlledGit(request: Request): Promise<Buffer[]> | null {
	const controller = controllers.getStore()
	if (!controller) return null
	if (!controller.open) return Promise.reject(new Error('Read-only Git invocation has ended'))
	const child = controller.child ?? start(controller)
	const id = ++controller.sequence
	return new Promise((resolve, reject) => {
		controller.pending.set(id, { resolve, reject })
		child.stdin!.write(`${JSON.stringify({ ...request, id })}\n`, (error) => {
			if (error) {
				controller.pending.delete(id)
				reject(error)
			}
		})
	})
}

export async function withGitReadController<T>(fn: () => Promise<T>): Promise<T> {
	const current = controllers.getStore()
	if (current) {
		if (!current.open) throw new Error('Read-only Git invocation has ended')
		return fn()
	}
	const controller: Controller = { open: true, child: null, pending: new Map(), sequence: 0, close: null }
	let result: T | undefined
	let callbackFailed = false
	let callbackError: unknown
	try {
		result = await controllers.run(controller, fn)
	} catch (error) {
		callbackFailed = true
		callbackError = error
	}
	controller.open = false
	controller.child?.stdin?.end()
	try {
		await controller.close
	} catch (error) {
		if (callbackFailed) throw callbackAndDrainFailure(callbackError, error)
		throw error
	}
	if (callbackFailed) throw callbackError
	return result as T
}

function callbackAndDrainFailure(callbackError: unknown, drainError: unknown): AggregateError {
	return new AggregateError([callbackError, drainError], 'Read-only Git invocation and child drainage failed', {
		cause: callbackError,
	})
}

if (import.meta.vitest) {
	const { expect, test } = import.meta.vitest

	test('callback and drain failure retains the callback as primary cause', () => {
		const callbackError = new Error('callback failed'),
			drainError = new Error('drain failed'),
			aggregate = callbackAndDrainFailure(callbackError, drainError)
		expect(aggregate.message).toBe('Read-only Git invocation and child drainage failed')
		expect(aggregate.errors).toEqual([callbackError, drainError])
		expect(aggregate.errors[0]).toBe(callbackError)
		expect(aggregate.errors[1]).toBe(drainError)
		expect(aggregate.cause).toBe(callbackError)
	})
}
