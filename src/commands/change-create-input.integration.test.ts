import { execFile, spawnSync } from 'node:child_process'
import { mkdtemp, mkdir, readFile, readdir, readlink, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'

const exec = promisify(execFile)
const cli = path.resolve(import.meta.dirname, '../main.ts')
const tsxLoader = import.meta.resolve('tsx')
const defaultConfig = JSON.stringify({
	storage: { type: 'json', path: '.trowel/workflow.json' },
	harness: { type: 'hermes', model: null, profile: 'must-not-run' },
})

function createSpec(slices: unknown[]) {
	return JSON.stringify({ outcome: 'create-change', change: { title: 'T', body: 'B' }, slices })
}

async function snapshotTree(root: string): Promise<Record<string, string>> {
	const snapshot: Record<string, string> = {}
	async function visit(dir: string, prefix = ''): Promise<void> {
		for (const entry of await readdir(dir, { withFileTypes: true })) {
			const relative = path.join(prefix, entry.name)
			const fullPath = path.join(dir, entry.name)
			if (entry.isDirectory()) {
				snapshot[relative] = 'directory'
				await visit(fullPath, relative)
			} else if (entry.isSymbolicLink()) snapshot[relative] = `symlink:${await readlink(fullPath)}`
			else snapshot[relative] = (await readFile(fullPath)).toString('base64')
		}
	}
	await visit(root)
	return snapshot
}

async function createPublicRunnerFixture(config: string, lifetime: FixtureLifetime) {
	const root = await mkdtemp(path.join(tmpdir(), 'trowel-create-input-public-'))
	lifetime.cleanup(() => rm(root, { recursive: true, force: true }))
	const projectRoot = path.join(root, 'project')
	const home = path.join(root, 'home')
	const harnessBin = path.join(root, 'harness-bin')
	const harnessMarker = path.join(root, 'harness-was-invoked')
	await mkdir(projectRoot)
	await mkdir(home)
	await mkdir(path.join(projectRoot, '.trowel'))
	await mkdir(harnessBin)
	await writeFile(path.join(projectRoot, '.trowel', 'config.json'), config)
	await writeFile(path.join(projectRoot, '.trowel', 'workflow.json'), 'preserve configured store bytes\n')
	await writeFile(path.join(projectRoot, '.trowel', 'lock'), 'preserve existing coordination bytes\n')
	const harness = path.join(harnessBin, 'hermes')
	await writeFile(harness, `#!/bin/sh\nprintf invoked > ${JSON.stringify(harnessMarker)}\nexit 91\n`)
	await exec('chmod', ['+x', harness])
	const git = async (...args: string[]) => (await exec('git', ['-C', projectRoot, ...args])).stdout.trim()
	await git('init', '-b', 'input-test')
	await git('config', 'user.email', 'test@example.com')
	await git('config', 'user.name', 'Input Test')
	await writeFile(path.join(projectRoot, 'tracked.txt'), 'baseline\n')
	await git('add', 'tracked.txt')
	await git('commit', '-m', 'fixture')
	return {
		root,
		projectRoot,
		home,
		harnessBin,
		harnessMarker,
		git,
		cleanup: () => rm(root, { recursive: true, force: true }),
	}
}

function runPublicCreate(
	fixture: Awaited<ReturnType<typeof createPublicRunnerFixture>>,
	raw: string,
	channel: 'positional' | 'stdin',
) {
	return spawnSync(
		process.execPath,
		['--import', tsxLoader, cli, 'change', 'create', ...(channel === 'positional' ? [raw] : [])],
		{
			cwd: fixture.projectRoot,
			env: { ...process.env, HOME: fixture.home, PATH: `${fixture.harnessBin}:${process.env.PATH ?? ''}` },
			input: channel === 'stdin' ? raw : '',
			encoding: 'utf8',
			timeout: 15_000,
		},
	)
}

// Parser variants belong in the unit suite. These cases cover the real CLI boundaries.
const cliCases = [
	{
		name: 'malformed JSON',
		raw: '{invalid input',
		error: /change create JSON/i,
		config: defaultConfig,
		channel: 'positional' as const,
	},
	{
		name: 'self-cycle',
		raw: createSpec([{ title: 'A', body: 'a', blockedBy: [0], readyForAgent: true }]),
		error: /self-reference/i,
		config: defaultConfig,
		channel: 'stdin' as const,
	},
]

describe('change create input (integration)', () => {
	describe.each(cliCases)('public input $name via $channel', ({ name, raw, error, config, channel }) => {
		const lifetime = new FixtureLifetime()
		let fixture: Awaited<ReturnType<typeof createPublicRunnerFixture>>,
			before: Awaited<ReturnType<typeof snapshotTree>>,
			branchBefore: string,
			headBefore: string
		beforeEach(async (context) => {
			await lifetime.begin(context.signal)
			await lifetime.run(async () => {
				const started = performance.now()
				fixture = await createPublicRunnerFixture(config, lifetime)
				expect(
					performance.now() - started,
					'real CLI rejection fixture exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			})
		})
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now()
				before = await snapshotTree(fixture.projectRoot)
				branchBefore = await fixture.git('branch', '--show-current')
				headBefore = await fixture.git('rev-parse', 'HEAD')
				expect(
					performance.now() - started,
					'original rejection snapshot exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		afterEach(() => lifetime.drain())
		test(`public create rejects ${name} via ${channel} without writing project, config, store, git, or harness state`, () =>
			lifetime.run(async () => {
				const result = runPublicCreate(fixture, raw, channel)

				expect(result.status, result.stderr).toBe(1)
				expect(result.stderr).toMatch(error)
				expect(await snapshotTree(fixture.projectRoot)).toEqual(before)
				expect(await fixture.git('branch', '--show-current')).toBe(branchBefore)
				expect(await fixture.git('rev-parse', 'HEAD')).toBe(headBefore)
				expect(await readFile(path.join(fixture.projectRoot, '.trowel', 'workflow.json'), 'utf8')).toBe(
					'preserve configured store bytes\n',
				)
				expect(await readFile(path.join(fixture.projectRoot, '.trowel', 'lock'), 'utf8')).toBe(
					'preserve existing coordination bytes\n',
				)
				await expect(readFile(fixture.harnessMarker, 'utf8')).rejects.toMatchObject({ code: 'ENOENT' })
			}))
	})
})
