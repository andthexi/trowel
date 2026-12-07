import { execFile } from 'node:child_process'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'

import { afterAll, beforeAll, describe, expect, test } from 'vitest'

import { receiptSchema } from '../storages/models.ts'
import { workflowStorage } from '../storages/workflow-storage.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { prepareCli, type PreparedCli, type CliOutcome } from '../test-utils/prepared-cli.ts'
import { createRepoGit } from '../utils/git-ops'

const exec = promisify(execFile)

async function fixture(lifetime?: FixtureLifetime) {
	const root = await mkdtemp(path.join(tmpdir(), 'trowel-create-integration-'))
	lifetime?.cleanup(() => rm(root, { recursive: true, force: true }))
	lifetime?.assertActive()
	try {
		const projectRoot = path.join(root, 'project')
		const remote = path.join(root, 'remote.git')
		await mkdir(projectRoot)
		lifetime?.assertActive()
		const git = async (...args: string[]) => (await exec('git', ['-C', projectRoot, ...args])).stdout.trim()
		await exec('git', ['init', '--bare', remote])
		lifetime?.assertActive()
		await git('init', '-b', 'develop')
		lifetime?.assertActive()
		await git('config', 'user.email', 'test@example.com')
		lifetime?.assertActive()
		await git('config', 'user.name', 'Test')
		lifetime?.assertActive()
		await writeFile(path.join(projectRoot, 'tracked.txt'), 'original\n')
		lifetime?.assertActive()
		await git('add', 'tracked.txt')
		lifetime?.assertActive()
		await git('commit', '-m', 'fixture')
		lifetime?.assertActive()
		await git('remote', 'add', 'origin', remote)
		lifetime?.assertActive()
		await git('push', '-u', 'origin', 'develop')
		lifetime?.assertActive()
		const ops = createRepoGit(projectRoot)
		return {
			root,
			projectRoot,
			git: async (...args: string[]) => (await exec('git', ['-C', projectRoot, ...args])).stdout.trim(),
			gitBytes: (...args: string[]) =>
				new Promise<Buffer>((resolve, reject) => {
					execFile('git', ['-C', projectRoot, ...args], { encoding: 'buffer' }, (error, stdout) => {
						if (error) reject(error)
						else resolve(stdout)
					})
				}),
			ops,
		}
	} catch (error) {
		if (!lifetime) await rm(root, { recursive: true, force: true })
		throw error
	}
}

const raw = JSON.stringify({
	outcome: 'create-change',
	change: { title: 'Real Git', body: 'body' },
	slices: [
		{ title: 'First', body: 'one', blockedBy: [1], readyForAgent: true },
		{ title: 'Second', body: 'two', blockedBy: [], readyForAgent: false },
	],
})

describe.each(['positional', 'stdin'])('CLI create via %s (integration)', (channel) => {
	let preparation: Promise<Awaited<ReturnType<typeof fixture>>> | undefined
	let prepared: Awaited<ReturnType<typeof fixture>> | undefined
	let pending: Promise<void> | undefined
	let home: string
	let result: CliOutcome
	let cli: PreparedCli
	beforeAll(async () => {
		const started = performance.now()
		preparation = fixture()
		prepared = await preparation
		expect(performance.now() - started, 'Create Repo prerequisite exceeded original 5000ms').toBeLessThanOrEqual(
			5_000,
		)
	})
	beforeAll(async () => {
		const started = performance.now()
		const f = prepared!
		home = path.join(f.root, 'home')
		await mkdir(home)
		await mkdir(path.join(f.projectRoot, '.trowel'))
		await writeFile(
			path.join(f.projectRoot, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'hermes', model: null, profile: 'work' },
			}),
		)
		expect(performance.now() - started, 'Create config prerequisite exceeded original 5000ms').toBeLessThanOrEqual(
			5_000,
		)
	})
	afterAll(async () => {
		if (cli) {
			cli.stop()
			await cli.result
		}
		await preparation?.catch(() => undefined)
		await pending?.catch(() => undefined)
		if (prepared) await rm(prepared.root, { recursive: true, force: true })
	})
	beforeAll(async () => {
		const started = performance.now()
		cli = prepareCli({
			commandModule: new URL('./change-create.ts', import.meta.url),
			entry: new URL('../main.ts', import.meta.url),
			argv: ['change', 'create', ...(channel === 'positional' ? [raw] : [])],
			cwd: prepared!.projectRoot,
			env: { ...process.env, HOME: home },
		})
		await cli.ready
		expect(performance.now() - started, 'Actual Create CLI imports exceeded original 5000ms').toBeLessThanOrEqual(
			5_000,
		)
	})
	beforeAll(async () => {
		const started = performance.now()
		pending = (async () => {
			cli.release(channel === 'stdin' ? raw : '')
			result = await cli.result
		})()
		await pending
		expect(performance.now() - started, 'Actual Create CLI exceeded original 5000ms').toBeLessThanOrEqual(5_000)
	})
	test('creates Equipped records without launching configured harness', async () => {
		pending = (async () => {
			const f = prepared!
			expect(result.code, result.stderr).toBe(0)
			expect(result.stdout).toContain('Created Change 1')
			expect(
				await workflowStorage({ type: 'json', path: '.trowel/workflow.json' }, f.projectRoot, f.ops).findChange(
					'1',
				),
			).toMatchObject({ title: 'Real Git', targetBranch: 'develop' })
			expect(await f.git('branch', '--show-current')).toBe('change-1-real-git')
		})()
		await pending
	})
})

test('actual JSON CLI creation preserves exact list, dirty bytes, and recorded stashes', async (context) => {
	const lifetime = new FixtureLifetime()
	context.onTestFinished(() => lifetime.drain(), 10_000)
	await lifetime.begin(context.signal)
	const body = lifetime.run(async () => {
		const f = await fixture(lifetime)
		let cli: PreparedCli | undefined
		try {
			lifetime.assertActive()
			const home = path.join(f.root, 'home')
			await mkdir(home)
			lifetime.assertActive()
			await mkdir(path.join(f.projectRoot, '.trowel'))
			lifetime.assertActive()
			await writeFile(
				path.join(f.projectRoot, '.trowel/config.json'),
				JSON.stringify({
					storage: { type: 'json', path: '.trowel/workflow.json' },
					harness: { type: 'hermes', model: null, profile: 'work' },
				}),
			)
			const outputPath = path.join(f.projectRoot, '.trowel/start-change-out.json')
			const sentinel = Buffer.from('{ malformed unrelated Grill output\n\u0000caller bytes\n')
			const externalOldFile = path.join(f.projectRoot, 'unrelated-old-malformed.json')
			const externalOldBytes = Buffer.from('{ old malformed, out of scope\n\u0000keep exact bytes\n')
			lifetime.assertActive()
			await writeFile(outputPath, sentinel)
			lifetime.assertActive()
			await writeFile(externalOldFile, externalOldBytes)
			const head = await f.git('rev-parse', 'HEAD')
			lifetime.assertActive()
			await f.git('branch', 'target-two')
			lifetime.assertActive()
			await f.git('push', 'origin', 'target-two')
			const initialRefs = (await f.git('for-each-ref', '--format=%(refname)', 'refs/heads')).split('\n').sort()
			let firstStash: string | undefined
			const started = performance.now()
			for (let index = 0; index < 2; index++) {
				lifetime.assertActive()
				const targetBranch = index === 0 ? 'develop' : 'target-two'
				const changeId = index === 0 ? '1' : '4'
				const changeBranch = `change-${changeId}-real-git`
				const expectedSlices = index === 0 ? ['2', '3'] : ['5', '6']
				const trackedBytes = index === 0 ? 'caller edits\n' : 'caller edits second\n'
				const untrackedBytes = index === 0 ? 'untracked caller work\n' : 'untracked caller work second\n'
				if (index === 1) await f.git('checkout', targetBranch)
				lifetime.assertActive()
				await writeFile(path.join(f.projectRoot, 'tracked.txt'), trackedBytes)
				lifetime.assertActive()
				await writeFile(path.join(f.projectRoot, 'untracked.txt'), untrackedBytes)
				const refsBefore = (await f.git('for-each-ref', '--format=%(refname)', 'refs/heads')).split('\n').sort()
				const stashesBefore = (await f.git('stash', 'list', '--format=%H')).split('\n').filter(Boolean)
				expect(stashesBefore).toEqual(index === 0 ? [] : [firstStash!])
				lifetime.assertActive()
				cli = prepareCli({
					commandModule: new URL('./change-create.ts', import.meta.url),
					entry: new URL('../main.ts', import.meta.url),
					argv: ['change', 'create', raw],
					cwd: f.projectRoot,
					env: { ...process.env, HOME: home },
					signal: lifetime.signal,
				})
				lifetime.retain(cli.result)
				lifetime.retain(cli.ready)
				await cli.ready
				lifetime.assertActive()
				cli.release('')
				const result = await cli.result
				cli = undefined
				lifetime.assertActive()
				expect(result.code, result.stderr).toBe(0)
				expect(result.stdout).toContain(`Created Change ${changeId}`)

				lifetime.assertActive()
				const store = await WorkflowStore.open({
					filePath: path.join(f.projectRoot, '.trowel/workflow.json'),
					projectRoot: f.projectRoot,
					projectId: f.projectRoot,
				})
				let stash: string
				try {
					const projection = workflowStorage(
						{ type: 'json', path: '.trowel/workflow.json' },
						f.projectRoot,
						f.ops,
					)
					const change = await projection.findChange(changeId)
					const slices = await projection.findSlices(changeId)
					const changes = await projection.listChanges()
					const receipts = (await store.readHistory(receiptSchema)).filter(
						(receipt) => receipt.changeId === changeId,
					)
					expect(change).toMatchObject({
						id: changeId,
						title: 'Real Git',
						body: 'body',
						targetBranch,
						changeBranch,
					})
					expect(changes.map(({ id }) => id).sort()).toEqual(index === 0 ? ['1'] : ['1', '4'])
					expect(slices.map(({ id }) => id)).toEqual(expectedSlices)
					expect(
						slices.map(({ id, title, body, readyForAgent, blockedBy, sliceBranch }) => ({
							id,
							title,
							body,
							readyForAgent,
							blockedBy,
							sliceBranch,
						})),
					).toEqual([
						{
							id: expectedSlices[0],
							title: 'First',
							body: 'one',
							readyForAgent: true,
							blockedBy: [expectedSlices[1]],
							sliceBranch: null,
						},
						{
							id: expectedSlices[1],
							title: 'Second',
							body: 'two',
							readyForAgent: false,
							blockedBy: [],
							sliceBranch: null,
						},
					])
					const stashReceipt = receipts.find(({ kind }) => kind === 'creation-stash-recorded')
					const restoreReceipt = receipts.find(({ kind }) => kind === 'creation-stash-restored')
					expect(stashReceipt?.payload.paths).toEqual(
						expect.arrayContaining([
							'tracked.txt',
							'untracked.txt',
							'.trowel/start-change-out.json',
							'unrelated-old-malformed.json',
						]),
					)
					expect(restoreReceipt?.payload.stash).toBe(stashReceipt?.payload.stash)
					stash = stashReceipt!.payload.stash as string
				} finally {
					await store.close()
				}

				if (index === 0) firstStash = stash
				const changeRef = `refs/heads/${changeBranch}`
				const refsAfter = (await f.git('for-each-ref', '--format=%(refname)', 'refs/heads')).split('\n').sort()
				expect(refsAfter.filter((ref) => !refsBefore.includes(ref))).toEqual([changeRef])
				expect(await f.git('branch', '--show-current')).toBe(changeBranch)
				expect(await f.git('rev-parse', 'HEAD')).toBe(head)
				const remoteRefs = (await f.git('ls-remote', '--heads', 'origin')).split('\n').filter(Boolean).sort()
				const remoteRefNames = remoteRefs.map((ref) => ref.slice(ref.indexOf('	') + 1))
				expect(remoteRefs).toEqual(
					[
						`${head}	refs/heads/develop`,
						`${head}	refs/heads/target-two`,
						`${head}	${changeRef}`,
						...(index === 1 ? [`${head}	refs/heads/change-1-real-git`] : []),
					].sort(),
				)
				expect(await f.git('rev-parse', changeRef)).toBe(head)
				for (const branch of expectedSlices.map(
					(id, slice) => `change-${changeId}/slice-${id}-${slice === 0 ? 'first' : 'second'}`,
				)) {
					const ref = `refs/heads/${branch}`
					expect(refsBefore).not.toContain(ref)
					expect(refsAfter).not.toContain(ref)
					expect(remoteRefNames).not.toContain(ref)
				}
				const stashList = (await f.git('stash', 'list', '--format=%H')).split('\n').filter(Boolean)
				expect(stashList).toEqual(index === 0 ? [stash] : [stash, firstStash])
				expect(await f.gitBytes('show', `${stash}:tracked.txt`)).toEqual(Buffer.from(trackedBytes))
				expect(await f.gitBytes('show', `${stash}^3:untracked.txt`)).toEqual(Buffer.from(untrackedBytes))
				expect(await f.gitBytes('show', `${stash}^3:.trowel/start-change-out.json`)).toEqual(sentinel)
				expect(await f.gitBytes('show', `${stash}^3:unrelated-old-malformed.json`)).toEqual(externalOldBytes)
				expect(await readFile(outputPath)).toEqual(sentinel)
				expect(await readFile(path.join(f.projectRoot, 'tracked.txt'), 'utf8')).toBe(trackedBytes)
				expect(await readFile(path.join(f.projectRoot, 'untracked.txt'), 'utf8')).toBe(untrackedBytes)
				expect(await readFile(externalOldFile)).toEqual(externalOldBytes)
				if (index === 0) {
					lifetime.assertActive()
					await f.git('checkout', 'target-two')
				}
			}
			expect((await f.git('for-each-ref', '--format=%(refname)', 'refs/heads')).split('\n').sort()).toEqual(
				[...initialRefs, 'refs/heads/change-1-real-git', 'refs/heads/change-4-real-git'].sort(),
			)
			expect(
				performance.now() - started,
				'Two actual Create CLI steps and readbacks exceeded original 5000ms',
			).toBeLessThanOrEqual(5_000)
		} finally {
			if (cli) {
				cli.stop()
				await cli.result
			}
		}
	})
	await body
})
