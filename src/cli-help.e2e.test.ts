import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

import { expect, test } from 'vitest'

import { parseConfigJson } from './config/index.ts'
import { receiptSchema } from './storages/models.ts'
import { getStorage, storagePathFromConfig } from './storages/registry.ts'
import { prepareCli } from './test-utils/prepared-cli.ts'

const entry = path.resolve(import.meta.dirname, 'main.ts')
const cliModule = path.resolve(import.meta.dirname, 'cli.ts')
const repoConfig = parseConfigJson(
	JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' } }),
	'CLI test config',
)
const operationId = '00000000-0000-4000-8000-000000000002'
const helpCases: [string, string[]][] = [
	['root', ['--help']],
	['change', ['change', '--help']],
	['change start', ['change', 'start', '--help']],
	['change create', ['change', 'create', '--help']],
	['change list', ['change', 'list', '--help']],
	['change status', ['change', 'status', '--help']],
	['change work', ['change', 'work', '--help']],
	['change ship', ['change', 'ship', '--help']],
	['change abort', ['change', 'abort', '--help']],
	['lane', ['lane', '--help']],
	['lane start', ['lane', 'start', '--help']],
	['lane continue', ['lane', 'continue', '--help']],
	['lane close', ['lane', 'close', '--help']],
	['lane list', ['lane', 'list', '--help']],
	['init', ['init', '--help']],
	['doctor', ['doctor', '--help']],
	['config', ['config', '--help']],
	['operation', ['operation', '--help']],
	['operation list', ['operation', 'list', '--help']],
	['operation show', ['operation', 'show', '--help']],
	['operation checkpoint', ['operation', 'checkpoint', '--help']],
	['operation approve', ['operation', 'approve', '--help']],
	['operation reject', ['operation', 'reject', '--help']],
	['operation allowance', ['operation', 'allowance', '--help']],
	['operation confirm-stopped', ['operation', 'confirm-stopped', '--help']],
	['revision', ['revision', '--help']],
	['revision show', ['revision', 'show', '--help']],
	['revision propose', ['revision', 'propose', '--help']],
	['revision approve', ['revision', 'approve', '--help']],
	['revision reject', ['revision', 'reject', '--help']],
	['revision stop', ['revision', 'stop', '--help']],
	['revision cessation', ['revision', 'cessation', '--help']],
	['revision activate', ['revision', 'activate', '--help']],
	['shipping', ['shipping', '--help']],
	['shipping request', ['shipping', 'request', '--help']],
	['shipping list', ['shipping', 'list', '--help']],
	['shipping show', ['shipping', 'show', '--help']],
	['shipping cancel', ['shipping', 'cancel', '--help']],
]

function assertHelpContent(label: string, stdout: string): void {
	const content = stdout.replace(/\s+/g, ' ')
	if (label === 'root') {
		expect(content).toContain('Print the resolved project config')
		expect(content).toContain('config reference')
		expect(content).not.toContain('loaded layers')
	}
	if (label === 'change start') {
		expect(content).toContain('initialized project/config and installed configured `changeStart` harness')
		expect(content).toContain('create-change outcome additionally needs usable origin and remote Target branch')
		expect(content).not.toContain('gh auth')
		expect(content).toContain('exact pending-Grill resume/discard flow')
		expect(content).toContain('If prior writer cessation is unproven, it holds without relaunch')
		expect(content).toContain('Do not interpret or edit `.trowel/start-change-out.json`')
	}
	if (label === 'change create') {
		expect(content).toContain('successful creation leaves you on the new Change branch')
		expect(content).toContain('restores captured dirty user work when possible')
		expect(content).toContain('exact stash')
		expect(content).toContain('never retry')
		expect(content).toContain('Schematic example only (ellipsis and placeholders are not valid JSON)')
	}
	if (label === 'lane start') {
		expect(content).toContain('a checked-out local Target branch')
		expect(content).toContain(
			'If the tree is dirty, Lane start asks before proceeding and leaves that user work untouched',
		)
		expect(content).not.toContain('clean Git state')
	}
	if (label === 'lane close') {
		expect(content).toContain('squash-merges into the captured Target branch')
		expect(content).toContain('removes the managed Lane worktree')
		expect(content).toContain('the Lane branch is retained')
		expect(content).not.toContain('branch cleanup policy')
	}
	if (label === 'doctor') {
		expect(stdout).toContain('\nEffects: read-only diagnostics')
		expect(content).not.toContain('\\nEffects: read-only diagnostics')
	}
	if (label === 'config') {
		expect(content).toContain('resolved project config path')
		expect(content).toContain('Project values override schema defaults')
		expect(content).toContain('config reference/defaults')
		expect(content).toContain('does not discover or merge global config')
		expect(content).not.toContain('layer provenance')
	}
	if (label === 'operation allowance') {
		expect(content).toContain('inactive eligible cases append a durable Grant only')
		expect(content).toContain('active Operation')
		expect(content).toContain('first request records Stop intent only')
		expect(content).toContain('Replay that exact request ID only to read its Stop intent')
		expect(content).toContain('wait for owner cessation')
		expect(content).toContain('fresh exact cessation evidence')
		expect(content).toContain('distinct request ID')
		expect(content).toContain('Stop intent implies neither retry nor Grant')
	}
	if (label === 'revision') {
		expect(content).toContain('append exact immutable decisions/intents or admit/activate an exact Revision')
		expect(content).toContain('none starts a runner')
	}
	if (label === 'revision propose') {
		expect(content).toContain('Schematic example only (ellipsis and placeholders are not valid JSON)')
		expect(stdout).toContain('\nPrerequisite: exact current Change')
		expect(content).not.toContain('\\nPrerequisite: exact current Change')
	}
	if (label === 'revision approve') {
		expect(content).toContain('approval waits for explicit activation')
		expect(content).not.toContain('records immutable rejection')
	}
	if (label === 'revision reject') {
		expect(content).toContain('records immutable rejection without approval or activation')
		expect(content).not.toContain('approval waits for explicit activation')
	}
	if (label === 'revision cessation') {
		expect(content).toContain('first issue `trowel revision stop`')
		expect(content).toContain('exact revision, digest and decision identities')
		expect(content).toContain('then use the same identities here')
		expect(content).toContain('Missing, incomplete or competing owner evidence stays held')
	}
}

async function runCli(cwd: string, args: string[], afterRelease?: (cancel: () => void) => void) {
	const controller = new AbortController()
	let timedOut = false
	let deadline: NodeJS.Timeout | undefined
	const cli = prepareCli({
		commandModule: pathToFileURL(cliModule),
		entry: pathToFileURL(entry),
		argv: args,
		cwd,
		env: process.env,
		signal: controller.signal,
	})
	try {
		await cli.ready
		cli.release()
		deadline = setTimeout(() => {
			timedOut = true
			controller.abort()
		}, 4_500)
		afterRelease?.(() => controller.abort())
		const result = await cli.result
		if (timedOut) throw new Error(`Actual CLI exceeded its 4500ms guard: ${args.join(' ')}`)
		return { status: result.code, signal: result.signal, stdout: result.stdout, stderr: result.stderr }
	} catch (error) {
		cli.stop()
		const drained = await cli.result.then(
			(result) => ({ result }),
			(drainError: unknown) => ({ drainError }),
		)
		if ('drainError' in drained)
			throw new AggregateError(
				[error, drained.drainError],
				'CLI failed and its owned child did not drain cleanly.',
				{ cause: error },
			)
		throw error
	} finally {
		clearTimeout(deadline)
	}
}

async function withTempProject(run: (root: string) => Promise<void>): Promise<void> {
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-cli-boundary-'))
	try {
		await run(root)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
}

async function withInitializedRepo(run: (root: string, storePath: string) => Promise<void>): Promise<void> {
	await withTempProject(async (root) => {
		const configPath = path.join(root, '.trowel', 'config.json')
		await writeFile(path.join(root, 'package.json'), '{"type":"module"}')
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(configPath, JSON.stringify(repoConfig))
		const storePath = storagePathFromConfig(repoConfig.storage, root)
		const store = await getStorage(repoConfig.storage, root, root, true)
		await store.close()
		await run(root, storePath)
	})
}

async function expectReadOnlyCli(
	root: string,
	storePath: string,
	args: string[],
	assertResult: (result: Awaited<ReturnType<typeof runCli>>) => void,
): Promise<void> {
	const callerCwd = process.cwd()
	const storeBefore = await readFile(storePath)
	const store = await getStorage(repoConfig.storage, root, root)
	const receiptsBefore = await store.readHistory(receiptSchema)
	await store.close()

	const result = await runCli(root, args)
	assertResult(result)
	const after = await readFile(storePath)
	const readback = await getStorage(repoConfig.storage, root, root)
	const receiptsAfter = await readback.readHistory(receiptSchema)
	await readback.close()

	expect(after).toEqual(storeBefore)
	expect(receiptsAfter).toEqual(receiptsBefore)
	expect(process.cwd()).toBe(callerCwd)
}

test('actual help child abort guard terminates and drains the owned process', async () => {
	await withTempProject(async (cwd) => {
		let cancelTimer: NodeJS.Timeout | undefined
		const result = await runCli(cwd, ['--help'], (cancel) => {
			cancelTimer = setTimeout(cancel, 0)
		})
		clearTimeout(cancelTimer)
		expect(result.status).toBeNull()
		expect(result.signal).toBe('SIGTERM')
		expect(result.stderr).toBe('')
	})
})

test('actual root help works outside a project without creating project state', async () => {
	await withTempProject(async (cwd) => {
		const before = await readdir(cwd)
		const result = await runCli(cwd, ['--help'])
		expect(result.status, result.stderr).toBe(0)
		expect(result.stderr).toBe('')
		expect(result.stdout).toContain('operation')
		expect(result.stdout).toContain('trowel change start --help')
		expect(result.stdout).toContain('revision')
		expect(result.stdout).toContain('shipping')
		assertHelpContent('root', result.stdout)
		expect(await readdir(cwd)).toEqual(before)
	})
})

test.each(helpCases)('actual %s help succeeds without config', async (label, args) => {
	await withTempProject(async (cwd) => {
		const before = await readdir(cwd)
		const result = await runCli(cwd, args)
		expect(result.status, `${label} outside config: ${result.stderr}`).toBe(0)
		expect(result.stderr, `${label} wrote stderr`).toBe('')
		expect(result.stdout, `${label} had incomplete command help`).toContain('Usage:')
		assertHelpContent(label, result.stdout)
		expect(await readdir(cwd)).toEqual(before)
	})
})

test.each(helpCases)('actual %s help succeeds with malformed config', async (label, args) => {
	await withTempProject(async (cwd) => {
		const configDir = path.join(cwd, '.trowel')
		const configPath = path.join(configDir, 'config.json')
		const malformed = Buffer.from('{ malformed config')
		await mkdir(configDir)
		await writeFile(configPath, malformed)
		const result = await runCli(cwd, args)
		expect(result.status, `${label} with malformed config: ${result.stderr}`).toBe(0)
		expect(result.stderr, `${label} wrote stderr with malformed config`).toBe('')
		expect(result.stdout, `${label} had incomplete command help`).toContain('Usage:')
		assertHelpContent(label, result.stdout)
		expect(await readFile(configPath)).toEqual(malformed)
		expect(await readdir(configDir)).toEqual(['config.json'])
		expect(await readdir(cwd)).toEqual(['.trowel'])
	})
})

test('actual external change start help contains complete session guidance without managed transport', async () => {
	await withTempProject(async (cwd) => {
		const before = await readdir(cwd)
		const result = await runCli(cwd, ['change', 'start', '--help'])
		expect(result.status, result.stderr).toBe(0)
		expect(result.stderr).toBe('')
		for (const guidanceFile of ['grill-process.md', 'external-grilling.md', 'grill-handoff.md']) {
			const guidance = await readFile(path.join(import.meta.dirname, 'prompts', guidanceFile), 'utf8')
			expect(result.stdout).toContain(guidance.trim())
		}
		for (const section of [
			'Step 1 — orient yourself before asking anything',
			'Step 2 — grilling discipline',
			'Step 6 — Phase 2: implementation-detail decision table',
			'Step 7 — Phase 3a: draft the Change body',
			'Step 8 — final decision-tree audit, then slice planning',
			'Step 9 — draft the slices',
			'Step 10 — Slice body template',
			"outcome: 'create-change'",
			"outcome: 'existing-change'",
			"outcome: 'no-change'",
			'Supply the complete JSON object as one argument or raw stdin, never both.',
		]) {
			expect(result.stdout).toContain(section)
		}
		expect(result.stdout).not.toContain('Final outcome transport')
		expect(result.stdout).not.toContain("ready — exit when you're done")
		expect(result.stdout).not.toContain('host then reads the JSON')
		expect(await readdir(cwd)).toEqual(before)
	})
})

test('actual operation list reads an initialized JSON Repo and emits an empty JSON list', async () => {
	await withInitializedRepo(async (root, storePath) => {
		await expectReadOnlyCli(root, storePath, ['operation', 'list', '--json'], (result) => {
			expect(result.status, result.stderr).toBe(0)
			expect(result.stderr).toBe('')
			expect(JSON.parse(result.stdout)).toEqual([])
		})
	})
})

test('actual operation show refuses a missing Operation without changing the Repo', async () => {
	await withInitializedRepo(async (root, storePath) => {
		await expectReadOnlyCli(root, storePath, ['operation', 'show', operationId, '--json'], (result) => {
			expect(result.status).toBe(1)
			expect(result.stderr).toContain(`Operation '${operationId}' not found.`)
		})
	})
})

test.each([
	['null', /Invalid proposal input/],
	['{}', /Invalid proposal input/],
])('actual revision propose refuses malformed JSON payload %j without changing the Repo', async (payload, refusal) => {
	await withInitializedRepo(async (root, storePath) => {
		await expectReadOnlyCli(
			root,
			storePath,
			['revision', 'propose', '1', payload, '--request', '00000000-0000-4000-8000-000000000001'],
			(result) => {
				expect(result.status).toBe(1)
				expect(result.stderr).toMatch(refusal)
			},
		)
	})
})
