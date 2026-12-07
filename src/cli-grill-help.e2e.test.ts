import { spawn, execFile } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
	access,
	chmod,
	cp,
	lstat,
	mkdir,
	mkdtemp,
	readFile,
	readdir,
	readlink,
	rm,
	symlink,
	writeFile,
} from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

import { expect, test } from 'vitest'

import { parseConfigJson } from './config/index.ts'
import { receiptSchema } from './storages/models.ts'
import { getStorage, storagePathFromConfig } from './storages/registry.ts'
import { setupTestRepo } from './test-utils/git-repo.ts'

const execFileAsync = promisify(execFile)
const projectRoot = path.resolve(import.meta.dirname, '..')
const entry = path.resolve(import.meta.dirname, 'main.ts')
const repoConfig = parseConfigJson(
	JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	'CLI help boundary test config',
)
const repoConfigPath = path.join('.trowel', 'config.json')
const userFilePath = 'user-work.txt'
const guidanceFiles = ['external-grilling.md', 'grill-process.md', 'grill-handoff.md']

interface CliResult {
	code: number | null
	signal: NodeJS.Signals | null
	stdout: string
	stderr: string
	stdoutEnded: boolean
	stderrEnded: boolean
	stdinWritableEndedAtClose: boolean
	stdinFinishedAtClose: boolean
	timedOut: boolean
}

interface EffectGuard {
	root: string
	marker: string
	env: NodeJS.ProcessEnv
	cleanup(): Promise<void>
}

async function runActualCli(cliEntry: string, cwd: string, args: string[], env: NodeJS.ProcessEnv): Promise<CliResult> {
	const child = spawn(process.execPath, ['--import', import.meta.resolve('tsx'), cliEntry, ...args], {
		cwd,
		env,
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	let stdout = ''
	let stderr = ''
	let stdoutEnded = false
	let stderrEnded = false
	let stdinFinished = false
	let timedOut = false
	let spawnError: Error | undefined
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
	child.stdin!.on('finish', () => {
		stdinFinished = true
	})
	child.on('error', (error) => {
		spawnError = error
	})

	let escalation: NodeJS.Timeout | undefined
	const deadline = setTimeout(() => {
		timedOut = true
		child.kill('SIGTERM')
		escalation = setTimeout(() => child.kill('SIGKILL'), 150)
	}, 4_500)
	const result = await new Promise<CliResult>((resolve) => {
		child.once('close', (code, signal) => {
			clearTimeout(deadline)
			clearTimeout(escalation)
			resolve({
				code,
				signal,
				stdout,
				stderr,
				stdoutEnded,
				stderrEnded,
				stdinWritableEndedAtClose: child.stdin!.writableEnded,
				stdinFinishedAtClose: stdinFinished,
				timedOut,
			})
		})
	})
	if (spawnError) throw spawnError
	return result
}

async function createEffectGuard(): Promise<EffectGuard> {
	const root = await mkdtemp(path.join(tmpdir(), 'trowel-cli-help-effects-'))
	const bin = path.join(root, 'bin')
	const cache = path.join(root, 'runtime-cache')
	const marker = path.join(root, 'invoked-external-command')
	await mkdir(bin)
	await mkdir(cache)
	for (const name of ['claude', 'hermes', 'gh']) {
		const executable = path.join(bin, name)
		await writeFile(executable, '#!/bin/sh\nprintf "%s\\n" "$0" >> "$TROWEL_HELP_EFFECTS"\nexit 97\n')
		await chmod(executable, 0o755)
	}
	return {
		root,
		marker,
		env: {
			...process.env,
			PATH: `${bin}${path.delimiter}${process.env.PATH ?? ''}`,
			TMPDIR: cache,
			TROWEL_HELP_EFFECTS: marker,
		},
		cleanup: () => rm(root, { recursive: true, force: true }),
	}
}

async function withEmptyProject(run: (cwd: string, guard: EffectGuard) => Promise<void>): Promise<void> {
	const cwd = await mkdtemp(path.join(tmpdir(), 'trowel-cli-help-empty-project-'))
	const guard = await createEffectGuard()
	try {
		await run(cwd, guard)
	} finally {
		await rm(cwd, { recursive: true, force: true })
		await guard.cleanup()
	}
}

async function withInitializedProject(
	run: (root: string, storePath: string, guard: EffectGuard) => Promise<void>,
): Promise<void> {
	const repo = await setupTestRepo({ prefix: 'trowel-cli-help-repo-' })
	const guard = await createEffectGuard()
	try {
		const configPath = path.join(repo.root, repoConfigPath)
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(configPath, JSON.stringify(repoConfig))
		await writeFile(path.join(repo.root, userFilePath), 'uncommitted user work\n')
		const storePath = storagePathFromConfig(repoConfig.storage, repo.root)
		const store = await getStorage(repoConfig.storage, repo.root, repo.root, true)
		try {
			await store.readMarker()
			await store.readHistory(receiptSchema)
		} finally {
			await store.close()
		}
		await run(repo.root, storePath, guard)
	} finally {
		await repo.cleanup()
		await guard.cleanup()
	}
}

async function gitOutput(root: string, ...args: string[]): Promise<string> {
	const env = { ...process.env, GIT_OPTIONAL_LOCKS: '0' }
	const result = await execFileAsync('git', ['-C', root, ...args], { env, encoding: 'utf8' })
	return result.stdout
}

async function treeSnapshot(root: string): Promise<Record<string, object>> {
	const snapshot: Record<string, object> = {}
	async function visit(directory: string, relative: string): Promise<void> {
		const names = await readdir(directory)
		names.sort()
		for (const name of names) {
			const location = path.join(directory, name)
			const itemPath = relative ? `${relative}/${name}` : name
			const stat = await lstat(location, { bigint: true })
			const metadata = {
				mode: stat.mode.toString(),
				size: stat.size.toString(),
				...(relative === '.git' && name === 'index' ? {} : { mtimeNs: stat.mtimeNs.toString() }),
			}
			if (relative === '' && name === '.git') {
				snapshot[itemPath] = { kind: 'directory', ...metadata }
				await visit(location, itemPath)
			} else if (stat.isDirectory()) {
				snapshot[itemPath] = { kind: 'directory', ...metadata }
				await visit(location, itemPath)
			} else if (stat.isFile()) {
				const bytes = await readFile(location)
				snapshot[itemPath] = {
					kind: 'file',
					...metadata,
					sha256: createHash('sha256').update(bytes).digest('hex'),
				}
			} else if (stat.isSymbolicLink()) {
				snapshot[itemPath] = { kind: 'symlink', ...metadata, target: await readlink(location) }
			} else {
				snapshot[itemPath] = { kind: 'other', ...metadata }
			}
		}
	}
	await visit(root, '')
	return snapshot
}

async function nativeProjectState(root: string, storePath: string): Promise<object> {
	const [head, headRef, status, refs] = await Promise.all([
		gitOutput(root, 'rev-parse', 'HEAD'),
		gitOutput(root, 'symbolic-ref', 'HEAD'),
		gitOutput(root, 'status', '--porcelain=v1', '-z', '--untracked-files=all'),
		gitOutput(root, 'for-each-ref', '--format=%(refname)%00%(objectname)'),
	])
	const git = { head, headRef, status, refs }
	const [config, repo, dirtyFile] = await Promise.all([
		readFile(path.join(root, repoConfigPath)),
		readFile(storePath),
		readFile(path.join(root, userFilePath)),
	])
	return {
		files: await treeSnapshot(root),
		git,
		config: config.toString('hex'),
		repo: repo.toString('hex'),
		dirtyFile: dirtyFile.toString('hex'),
	}
}

async function expectNativeStateUnchanged(root: string, storePath: string, before: object): Promise<void> {
	const after = await nativeProjectState(root, storePath)
	const differences: string[] = []
	function compare(left: unknown, right: unknown, location: string): void {
		if (JSON.stringify(left) === JSON.stringify(right)) return
		if (
			typeof left === 'object' &&
			left !== null &&
			typeof right === 'object' &&
			right !== null &&
			!Array.isArray(left) &&
			!Array.isArray(right)
		) {
			for (const key of new Set([...Object.keys(left), ...Object.keys(right)]))
				compare(
					(left as Record<string, unknown>)[key],
					(right as Record<string, unknown>)[key],
					`${location}.${key}`,
				)
			return
		}
		differences.push(`${location}: ${JSON.stringify(left)} -> ${JSON.stringify(right)}`)
	}
	compare(before, after, 'project')
	expect(differences, differences.join('\n')).toEqual([])
}

async function expectNoExternalInvocation(guard: EffectGuard): Promise<void> {
	await expect(
		access(guard.marker).then(
			() => true,
			() => false,
		),
	).resolves.toBe(false)
}

function expectDrained(result: CliResult): void {
	expect(result.timedOut, `actual CLI exceeded 4500ms: ${result.stderr}`).toBe(false)
	expect(result.signal, result.stderr).toBeNull()
	expect(result.stdoutEnded).toBe(true)
	expect(result.stderrEnded).toBe(true)
	expect(result.stdinWritableEndedAtClose).toBe(false)
	expect(result.stdinFinishedAtClose).toBe(false)
}

async function expectCompleteStartHelp(result: CliResult): Promise<void> {
	expectDrained(result)
	expect(result.code, result.stderr).toBe(0)
	expect(result.stderr).toBe('')
	expect(result.stdout).toContain('Usage: trowel change start')
	for (const guidanceFile of guidanceFiles) {
		const guidance = await readFile(path.join(import.meta.dirname, 'prompts', guidanceFile), 'utf8')
		expect(result.stdout).toContain(guidance.trim())
	}
}

async function withDisposableCli(run: (cliEntry: string, sourceRoot: string) => Promise<void>): Promise<void> {
	const root = await mkdtemp(path.join(tmpdir(), 'trowel-cli-help-source-copy-'))
	try {
		const sourceRoot = path.join(root, 'checkout')
		await mkdir(sourceRoot)
		await cp(path.join(projectRoot, 'src'), path.join(sourceRoot, 'src'), { recursive: true })
		await cp(path.join(projectRoot, 'package.json'), path.join(sourceRoot, 'package.json'))
		await symlink(path.join(projectRoot, 'node_modules'), path.join(sourceRoot, 'node_modules'), 'dir')
		await run(path.join(sourceRoot, 'src', 'main.ts'), sourceRoot)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
}

async function expectPromptFailureAndUsableHelp(
	cliEntry: string,
	sourceRoot: string,
	promptFile: string,
	failureCode: 'ENOENT' | 'EISDIR',
): Promise<void> {
	await withInitializedProject(async (root, storePath, guard) => {
		const promptPath = path.join(sourceRoot, 'src', 'prompts', promptFile)
		if (failureCode === 'ENOENT') await rm(promptPath)
		else {
			await rm(promptPath)
			await mkdir(promptPath)
		}
		const before = await nativeProjectState(root, storePath)
		const failed = await runActualCli(cliEntry, root, ['change', 'start', '--help'], guard.env)
		expectDrained(failed)
		expect(failed.code, failed.stderr).toBe(1)
		expect(failed.stderr).toContain(`Prompt template not found: ${promptPath}`)
		expect(failed.stderr).toContain(failureCode)
		expect(failed.stdout).not.toContain('Step 1 — orient yourself before asking anything')

		const rootHelp = await runActualCli(cliEntry, root, ['--help'], guard.env)
		expectDrained(rootHelp)
		expect(rootHelp.code, rootHelp.stderr).toBe(0)
		expect(rootHelp.stderr).toBe('')
		expect(rootHelp.stdout).toContain('trowel change start --help')

		const unrelatedHelp = await runActualCli(cliEntry, root, ['change', '--help'], guard.env)
		expectDrained(unrelatedHelp)
		expect(unrelatedHelp.code, unrelatedHelp.stderr).toBe(0)
		expect(unrelatedHelp.stderr).toBe('')
		expect(unrelatedHelp.stdout).toContain('Usage: trowel change')
		await expectNativeStateUnchanged(root, storePath, before)
		await expectNoExternalInvocation(guard)
	})
}

test('actual change start help exits with stdin held open and complete guidance', async () => {
	await withEmptyProject(async (cwd, guard) => {
		const result = await runActualCli(entry, cwd, ['change', 'start', '--help'], guard.env)
		await expectCompleteStartHelp(result)
		await expectNoExternalInvocation(guard)
	})
})

test('actual change start help leaves initialized Repo and dirty Git project unchanged', async () => {
	await withInitializedProject(async (root, storePath, guard) => {
		const before = await nativeProjectState(root, storePath)
		const result = await runActualCli(entry, root, ['change', 'start', '--help'], guard.env)
		await expectCompleteStartHelp(result)
		await expectNativeStateUnchanged(root, storePath, before)
		await expectNoExternalInvocation(guard)
	})
})

test('missing copied shared guidance fails help without fallback and preserves other help', async () => {
	await withDisposableCli(async (cliEntry, sourceRoot) => {
		await expectPromptFailureAndUsableHelp(cliEntry, sourceRoot, 'grill-process.md', 'ENOENT')
	})
})

test('unreadable copied external guidance fails help without fallback and preserves other help', async () => {
	await withDisposableCli(async (cliEntry, sourceRoot) => {
		await expectPromptFailureAndUsableHelp(cliEntry, sourceRoot, 'external-grilling.md', 'EISDIR')
	})
})
