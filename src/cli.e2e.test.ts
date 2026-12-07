import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { runChangeCreate } from './commands/change-create.ts'
import { changeSchema, operationSchema, receiptSchema, shippingRequestSchema } from './storages/models.ts'
import { getStorage } from './storages/registry.ts'
import type { WorkflowStore } from './storages/workflow-store.ts'
import { setupTestRepoWithBare } from './test-utils/git-repo.ts'
import { workflowReceipt } from './test-utils/workflow-store-fixture.ts'
import { createRepoGit } from './utils/git-ops.ts'

const exec = promisify((await import('node:child_process')).execFile)
const cli = path.resolve(import.meta.dirname, 'main.ts')
const tsxLoader = import.meta.resolve('tsx')
const noHarnessConfig = JSON.stringify({
	storage: { type: 'json', path: '.trowel/workflow.json' },
	harness: { type: 'claude' },
})

type CliClose = { code: number | null; signal: string | null; stdoutEnded: boolean; stderrEnded: boolean }
type CliProcess = {
	child: ChildProcessWithoutNullStreams
	stdout(): string
	stderr(): string
	closed: Promise<CliClose>
	timedOut(): boolean
}

function startCli(root: string, args: string[], input = ''): CliProcess {
	const child = spawn(process.execPath, ['--import', tsxLoader, cli, ...args], {
		cwd: root,
		stdio: ['pipe', 'pipe', 'pipe'],
	})
	let stdout = ''
	let stderr = ''
	let stdoutEnded = false
	let stderrEnded = false
	let timedOut = false
	child.stdout.setEncoding('utf8').on('data', (chunk: string) => {
		stdout += chunk
	})
	child.stderr.setEncoding('utf8').on('data', (chunk: string) => {
		stderr += chunk
	})
	child.stdout.on('end', () => {
		stdoutEnded = true
	})
	child.stderr.on('end', () => {
		stderrEnded = true
	})
	child.stdin.end(input)
	const timer = setTimeout(() => {
		timedOut = true
		child.kill('SIGKILL')
	}, 5_000)
	const closed = new Promise<CliClose>((resolve, reject) => {
		child.once('error', reject)
		child.once('close', (code, signal) => resolve({ code, signal, stdoutEnded, stderrEnded }))
	}).finally(() => clearTimeout(timer))
	return { child, stdout: () => stdout, stderr: () => stderr, closed, timedOut: () => timedOut }
}

async function runCli(
	root: string,
	args: string[],
	input = '',
): Promise<{ status: number | null; stderr: string; stdout: string }> {
	const command = startCli(root, args, input)
	const outcome = await command.closed
	if (command.timedOut())
		throw new Error(
			`CLI process exceeded its original 5000ms guard; exit=${outcome.code}/${outcome.signal}; stdout=${command.stdout()}; stderr=${command.stderr()}`,
		)
	return { status: outcome.code, stderr: command.stderr(), stdout: command.stdout() }
}

async function withProject(run: (root: string) => Promise<void>): Promise<void> {
	const root = await mkdtemp(path.join(tmpdir(), 'trowel-cli-process-'))
	try {
		await run(root)
	} finally {
		await rm(root, { recursive: true, force: true })
	}
}

function createSpec(title: string) {
	return JSON.stringify({ outcome: 'create-change', change: { title, body: 'body' }, slices: [] })
}

test('actual CLI piped JSON creates a durable Change in the selected Equipped JSON store', async () => {
	const fixture = await setupTestRepoWithBare({ prefix: 'trowel-cli-create-e2e-' })
	try {
		const configPath = path.join(fixture.work, '.trowel', 'config.json')
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(configPath, noHarnessConfig)
		const raw = createSpec('piped input Change')
		const result = await runCli(fixture.work, ['change', 'create'], ` ${raw}\n`)
		expect(result.status, result.stderr).toBe(0)
		expect(result.stdout).toContain('Created Change 1')
		const config = JSON.parse(await readFile(configPath, 'utf8')) as { storage: { type: 'json'; path: string } }
		const store = await getStorage(config.storage, fixture.work, fixture.work)
		try {
			expect(await store.read(changeSchema, '1')).toMatchObject({
				title: 'piped input Change',
				body: 'body',
				changeBranch: 'change-1-piped-input-change',
			})
		} finally {
			await store.close()
		}
		expect((await exec('git', ['-C', fixture.work, 'branch', '--show-current'])).stdout.trim()).toBe(
			'change-1-piped-input-change',
		)
	} finally {
		await fixture.cleanup()
	}
})

test.each([
	[[], ''],
	[[], '  \n'],
	[[''], ''],
	[['  '], ''],
])('rejects missing or empty JSON via actual CLI: %j', async (args, input) => {
	await withProject(async (root) => {
		const result = await runCli(root, ['change', 'create', ...args], input)
		expect(result.status).toBe(1)
		expect(result.stderr).toMatch(/non-empty JSON/)
	})
})

test.each([
	['{}', '{}'],
	['', '{}'],
	[' ', '{}'],
])('rejects both JSON channels via actual CLI with argument %j and stdin %j', async (argument, input) => {
	await withProject(async (root) => {
		const result = await runCli(root, ['change', 'create', argument], input)
		expect(result.status).toBe(1)
		expect(result.stderr).toMatch(/either as an argument or via stdin, not both/)
	})
})

test('Commander rejects more than one create JSON argument before dispatch', async () => {
	await withProject(async (root) => {
		const result = await runCli(root, ['change', 'create', '{}', '{}'])
		expect(result.status).toBe(1)
		expect(result.stderr).toMatch(/too many arguments for 'create'.*Expected 1 argument but got 2/)
		expect(result.stderr).not.toMatch(/no project root found/)
	})
})

test.each([
	[['change', 'start', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'start', '--harness', 'pi'], /unknown option.*--harness/],
	[['change', 'create', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'list', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'status', '1', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'work', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'work', '--harness', 'pi'], /unknown option.*--harness/],
	[['change', 'ship', '1', '--storage', 'file'], /unknown option.*--storage/],
	[['change', 'abort', '1', '--storage', 'file'], /unknown option.*--storage/],
	[['lane', 'start', 'feature', '--harness', 'pi'], /unknown option.*--harness/],
	[['lane', 'continue', '1', '--harness', 'pi'], /unknown option.*--harness/],
])('rejects removed selection options at the actual CLI boundary: %j', async (args, error) => {
	await withProject(async (root) => {
		const result = await runCli(root, args)
		expect(result.status).toBe(1)
		expect(result.stderr).toMatch(error)
		expect(result.stderr).not.toMatch(/no project root found/)
	})
})

describe('actual change work --loop propagation', () => {
	let fixture: Awaited<ReturnType<typeof setupTestRepoWithBare>>
	let store: WorkflowStore | undefined
	let command: CliProcess | undefined
	beforeEach(async () => {
		fixture = await setupTestRepoWithBare({ prefix: 'trowel-cli-loop-e2e-' })
		const configPath = path.join(fixture.work, '.trowel', 'config.json')
		await mkdir(path.dirname(configPath), { recursive: true })
		await writeFile(
			configPath,
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				work: { loopPollSeconds: 1 },
			}),
		)
		store = await getStorage({ type: 'json', path: '.trowel/workflow.json' }, fixture.work, fixture.work, true)
		await store.admitChange(
			{
				id: '1',
				title: 'Held incomplete Change',
				body: '',
				targetBranch: 'main',
				changeBranch: null,
				createdAt: '2026-01-01T00:00:00.000Z',
				closedAt: null,
				activeRevisionId: null,
				materialization: {},
			},
			workflowReceipt('1', 'change-admitted'),
		)
		await store.close()
		store = undefined
	})
	afterEach(async () => {
		if (command) {
			if (command.child.exitCode === null && command.child.signalCode === null) command.child.kill('SIGINT')
			await command.closed
			command = undefined
		}
		await store?.close()
		await fixture?.cleanup()
	})

	test('keeps a durable incomplete Change polling until physical SIGINT drain', async () => {
		command = startCli(fixture.work, ['change', 'work', '1', '--loop'])
		try {
			const started = Date.now()
			while (
				command.stdout().split('Approved complete initial Revision is missing.').length - 1 < 2 &&
				Date.now() - started < 3_600
			) {
				await new Promise((resolve) => setTimeout(resolve, 30))
			}
			expect(
				command.stdout().split('Approved complete initial Revision is missing.').length - 1,
			).toBeGreaterThanOrEqual(2)
			expect(command.child.exitCode).toBeNull()
		} finally {
			if (command.child.exitCode === null && command.child.signalCode === null) command.child.kill('SIGINT')
			const outcome = await command.closed
			expect(command.timedOut()).toBe(false)
			expect(outcome.signal === 'SIGINT' || outcome.code === 0).toBe(true)
			if (outcome.signal === null) expect(outcome.code).toBe(0)
			expect(outcome.stdoutEnded).toBe(true)
			expect(outcome.stderrEnded).toBe(true)
			command = undefined
		}
	})
})

for (const scope of ['scoped', 'project'] as const)
	describe(`actual one-shot Work command ${scope} branch binding`, () => {
		let fixture: Awaited<ReturnType<typeof setupTestRepoWithBare>>
		let store: WorkflowStore | undefined
		let expected: Array<{ id: string; target: string; branch: string; head: string; base: string }>
		beforeEach(async () => {
			fixture = await setupTestRepoWithBare({ prefix: 'trowel-cli-work-binding-' })
			const configPath = path.join(fixture.work, '.trowel/config.json')
			await mkdir(path.dirname(configPath))
			await writeFile(
				configPath,
				JSON.stringify({
					storage: { type: 'json', path: '.trowel/workflow.json' },
					harness: { type: 'claude' },
					work: { gate: [], audit: { slice: false, change: false } },
					ship: { pr: { slice: false, change: false }, review: { slice: false, change: false } },
					turn: { maxConcurrent: 2 },
				}),
			)
			store = await getStorage({ type: 'json', path: '.trowel/workflow.json' }, fixture.work, fixture.work, true)
			expected = []
		})
		for (const [id, target, title] of [
			['1', 'release/1.2', 'Release work'],
			['2', 'main', 'Main work'],
		] as const)
			beforeEach(async () => {
				const git = createRepoGit(fixture.work)
				if (target !== 'main') {
					const base = (await git.readCommit('main')).sha
					await git.createBranchRef(target, base)
					await git.publishNewBranch(target, base)
				}
				await git.checkout(target)
				await runChangeCreate(
					{ projectRoot: fixture.work, store: store!, git, stdout: () => {} },
					createSpec(title),
				)
				const change = (await store!.read(changeSchema, id))!
				expected.push({
					id,
					target,
					branch: change.changeBranch!,
					head: (await git.readRemoteBranch(change.changeBranch!))!,
					base: (await git.readRemoteBranch(target))!,
				})
			})
		afterEach(async () => {
			await store?.close()
			await fixture?.cleanup()
		})
		test('actual CLI preserves stored source and Target for precisely the requested scope', async () => {
			const before = await store!.readHistory(receiptSchema)
			await store!.close()
			store = undefined
			const result = await runCli(fixture.work, ['change', 'work', ...(scope === 'scoped' ? ['1'] : [])])
			expect(result.status, result.stderr).toBe(0)
			store = await getStorage({ type: 'json', path: '.trowel/workflow.json' }, fixture.work, fixture.work)
			const operations = await store.list(operationSchema)
			const selected = expected.filter((e) => scope === 'project' || e.id === '1')
			expect(operations.map((op) => op.changeId).sort()).toEqual(selected.map((e) => e.id))
			const git = createRepoGit(fixture.work)
			for (const entry of selected) {
				expect(operations.find((op) => op.changeId === entry.id)).toMatchObject({
					kind: 'changeImplement',
					expectedSource: entry.head,
					expectedBase: entry.base,
					destinationRef: `refs/heads/${entry.target}`,
					metadata: { workflowAssessment: true, publicationSourceRef: `refs/heads/${entry.branch}` },
				})
				expect(await git.readRemoteBranch(entry.branch)).toBe(entry.head)
				expect(await git.readRemoteBranch(entry.target)).toBe(entry.base)
			}
			expect(await store.list(shippingRequestSchema)).toEqual([])
			expect(await store.readHistory(receiptSchema)).toEqual(expect.arrayContaining(before))
			expect(result.stderr).toBe('')
		})
	})
