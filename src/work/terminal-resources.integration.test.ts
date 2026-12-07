import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { runChangeCreate } from '../commands/change-create.ts'
import { spawnHarness, waitForChildClose } from '../harnesses/process.ts'
import { changeSchema, executionSchema, receiptSchema, resourceSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { runConfiguredWorkflow } from './runtime.ts'
import { cleanupWorkflowResources } from './terminal-resources.ts'
import { finishWorkflowAbort } from './workflow-abort.ts'

let f: Awaited<ReturnType<typeof setupTestRepoWithBare>>,
	store: WorkflowStore,
	cleanId: string,
	dirtyId: string,
	cleanPath: string,
	dirtyPath: string,
	foreignPath: string
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		f = await setupTestRepoWithBare({ prefix: 'trowel-s9-cleanup-' })
		lifetime.cleanup(() => f.cleanup())
		await mkdir(path.join(f.work, '.trowel'))
		await writeFile(
			path.join(f.work, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				ship: { deleteBranch: 'never' },
			}),
		)
		store = await WorkflowStore.open({
			filePath: path.join(f.work, '.trowel/workflow.json'),
			projectRoot: f.work,
			projectId: f.work,
			initialize: true,
		})
		lifetime.cleanup(() => store.close())
		await runChangeCreate(
			{ store, projectRoot: f.work, git: createRepoGit(f.work), stdout: () => {} },
			JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Cleanup', body: 'Approved' },
				slices: [{ title: 'Slice', body: 'Approved', blockedBy: [], readyForAgent: true }],
			}),
		)
		const git = createRepoGit(f.work),
			base = await git.resolveRef('HEAD'),
			change = (await store.read(changeSchema, '1'))!
		for (const kind of ['clean', 'dirty'] as const) {
			const id = randomUUID(),
				executionId = randomUUID(),
				invocationId = randomUUID(),
				attemptId = randomUUID(),
				terminalId = randomUUID(),
				branch = `cleanup-${id}`,
				workspace = path.join(f.work, '.trowel/worktrees', id),
				now = new Date().toISOString()
			await git.createBranchRef(branch, base)
			await git.worktreeAdd(workspace, branch)
			await store.admitOperation(
				{
					id,
					changeId: '1',
					revisionId: change.activeRevisionId!,
					kind: 'sliceImplement',
					sliceIds: ['2'],
					expectedVersion: '1',
					sourceRef: `refs/heads/${branch}`,
					destinationRef: null,
					expectedSource: base,
					expectedBase: base,
					desiredControl: 'running',
					status: 'pending',
					attemptCount: '0',
					metadata: {},
					updatedAt: now,
				},
				{
					id: randomUUID(),
					changeId: '1',
					operationId: id,
					kind: 'operation-admitted',
					sourceId: base,
					baseId: base,
					payload: {},
					createdAt: now,
				},
			)
			const child = spawnHarness(
				process.execPath,
				['-e', 'process.stdout.write("observed exit");process.stderr.write("observed stderr")'],
				{ cwd: workspace, stdio: ['pipe', 'pipe', 'pipe'] },
			)
			child.stdout?.resume()
			child.stderr?.resume()
			child.stdin?.end()
			const terminal = await lifetime.retain(waitForChildClose(child)),
				stoppedAt = new Date().toISOString()
			expect(terminal).toMatchObject({ code: 0, signal: null })
			expect(child.stdout?.readableEnded).toBe(true)
			expect(child.stderr?.readableEnded).toBe(true)
			await store.insertImmutable(executionSchema, {
				id: executionId,
				changeId: '1',
				operationId: id,
				revisionId: change.activeRevisionId!,
				attempt: '1',
				harness: { name: 'fixture-node', model: null },
				instructions: 'Owned cleanup fixture',
				contextSnapshot: {},
				startedAt: now,
				stoppedAt,
				outcome: 'completed',
				metadata: { terminal, resourceId: id, attemptId },
			})
			await store.insertImmutable(receiptSchema, {
				id: terminalId,
				changeId: '1',
				operationId: id,
				kind: 'execution-terminal',
				sourceId: base,
				baseId: base,
				payload: {
					executionId,
					resourceId: id,
					attemptId,
					invocationId,
					stdoutClosed: true,
					stderrClosed: true,
					terminal,
				},
				createdAt: stoppedAt,
			})
			await store.admitResource(
				{
					id,
					changeId: '1',
					operationId: id,
					executionId,
					kind: 'worktree',
					path: workspace,
					branch,
					ownerInvocationId: invocationId,
					state: 'released',
					inventory: [],
					metadata: {
						claim: {
							invocationId,
							ownerPid: process.pid,
							ownerStartedAt: now,
							executionId,
							revisionId: change.activeRevisionId!,
							resourceId: id,
							operationId: id,
							attemptId,
							workspacePath: workspace,
							destinationKey: branch,
							phase: 'stopped',
							originalExitObserved: true,
							stdoutClosed: true,
							stderrClosed: true,
							stopReceiptId: terminalId,
						},
					},
					updatedAt: stoppedAt,
				},
				{
					id: randomUUID(),
					changeId: '1',
					operationId: id,
					kind: 'resource-admitted',
					sourceId: base,
					baseId: base,
					payload: {},
					createdAt: stoppedAt,
				},
			)
			if (kind === 'clean') {
				cleanId = id
				cleanPath = workspace
			} else {
				dirtyId = id
				dirtyPath = workspace
				await writeFile(path.join(workspace, 'manual.txt'), 'preserve exact manual work\n')
			}
		}
		foreignPath = path.join(f.work, '.trowel/worktrees/foreign')
		await git.worktreeAddNewBranch(foreignPath, 'foreign-cleanup-fixture', base)
		const now = new Date().toISOString()
		await store.appendReceiptAndTransition(
			changeSchema,
			change.id,
			change,
			{
				id: randomUUID(),
				changeId: '1',
				operationId: null,
				kind: 'change-accepted',
				sourceId: base,
				baseId: base,
				payload: {},
				createdAt: now,
			},
			(c) => ({ ...c, closedAt: now }),
		)
	})
})
afterEach(() => lifetime.drain())

test('terminal cleanup removes only exact clean stopped resource; dirty/unregistered inventory and history remain; replay does not repeat removal', async () => {
	const out: string[] = [],
		runtime = {
			store,
			mode: 'ship' as const,
			interactive: false,
			confirm: async () => false,
			stdout: (s: string) => {
				out.push(s)
			},
		}
	await cleanupWorkflowResources(runtime, '1')
	const git = createRepoGit(f.work),
		worktrees = await git.worktreeList()
	expect(worktrees.some((w) => w.path === cleanPath)).toBe(false)
	expect(worktrees.some((w) => w.path === dirtyPath)).toBe(true)
	expect(worktrees.some((w) => w.path === foreignPath)).toBe(true)
	expect(await readFile(path.join(dirtyPath, 'manual.txt'), 'utf8')).toBe('preserve exact manual work\n')
	expect((await store.read(resourceSchema, cleanId))?.metadata.cleanupRemoved).toBe(true)
	expect((await store.read(resourceSchema, dirtyId))?.metadata.cleanupRemoved).toBeUndefined()
	expect(out.join('')).toContain('dirty')
	const first = (await store.readHistory(receiptSchema)).filter((r) => r.kind === 'terminal-resource-removed')
	expect(first).toHaveLength(1)
	await cleanupWorkflowResources(runtime, '1')
	expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'terminal-resource-removed')).toEqual(
		first,
	)
	expect(await git.readRemoteBranch('main')).not.toBeNull()
})

test('public workflow cleanup preserves manual and unrecorded Git worktrees beneath the legacy Change root', async () => {
	const root = path.join(f.work, '.trowel/worktrees/changes/1'),
		manual = path.join(root, 'manual'),
		unrecorded = path.join(root, 'unrecorded-worktree'),
		git = createRepoGit(f.work)
	await mkdir(manual, { recursive: true })
	await writeFile(path.join(manual, 'keep.txt'), 'manual legacy-root data\n')
	await git.worktreeAddNewBranch(unrecorded, 'manual-unrecorded-cleanup', await git.resolveRef('HEAD'))
	await writeFile(path.join(unrecorded, 'keep.txt'), 'unrecorded worktree user data\n')
	const registered = (await git.worktreeList()).find((item) => item.path === unrecorded),
		remote = (await exec('git', ['--git-dir', f.bare, 'show-ref'])).stdout
	const runtime = { store, mode: 'ship' as const, interactive: false, confirm: async () => false, stdout: () => {} }
	await cleanupWorkflowResources(runtime, '1')
	await runConfiguredWorkflow(store, { mode: 'ship', changeId: '1' }, () => {})
	expect((await git.worktreeList()).find((item) => item.path === unrecorded)).toEqual(registered)
	expect((await git.worktreeList()).some((item) => item.path === dirtyPath)).toBe(true)
	expect(await readFile(path.join(manual, 'keep.txt'), 'utf8')).toBe('manual legacy-root data\n')
	expect(await readFile(path.join(unrecorded, 'keep.txt'), 'utf8')).toBe('unrecorded worktree user data\n')
	expect(await readFile(path.join(dirtyPath, 'manual.txt'), 'utf8')).toBe('preserve exact manual work\n')
	expect((await store.read(resourceSchema, dirtyId))?.metadata.cleanupRemoved).toBeUndefined()
	expect(
		(await store.readHistory(receiptSchema)).filter((item) => item.kind === 'terminal-resource-removed'),
	).toHaveLength(1)
	expect((await exec('git', ['--git-dir', f.bare, 'show-ref'])).stdout).toBe(remote)
})

for (const fault of ['missing', 'competing', 'mismatched-time', 'foreign-operation', 'open-projection'] as const)
	test(`terminal ${fault} evidence holds lifecycle and every cleanup entry without removing work`, async () => {
		const terminal = (await store.readHistory(receiptSchema)).find((r) => r.kind === 'change-accepted')!
		if (fault === 'missing') {
			const data = JSON.parse(await readFile(store.identity.filePath, 'utf8'))
			const alter = (value: unknown): void => {
				if (!value || typeof value !== 'object') return
				if ('id' in value && value.id === terminal.id && 'kind' in value)
					Object.assign(value, { kind: 'fixture-unbacked-close' })
				for (const nested of Object.values(value)) alter(nested)
			}
			alter(data)
			await writeFile(store.identity.filePath, JSON.stringify(data))
		} else if (fault === 'competing') {
			await store.insertImmutable(receiptSchema, { ...terminal, id: randomUUID(), kind: 'change-abandoned' })
		} else {
			const change = (await store.read(changeSchema, '1'))!
			if (fault === 'foreign-operation') {
				const data = JSON.parse(await readFile(store.identity.filePath, 'utf8'))
				const alter = (value: unknown): void => {
					if (!value || typeof value !== 'object') return
					if ('id' in value && value.id === terminal.id && 'kind' in value)
						Object.assign(value, { operationId: cleanId })
					for (const nested of Object.values(value)) alter(nested)
				}
				alter(data)
				await writeFile(store.identity.filePath, JSON.stringify(data))
			} else
				await store.appendReceiptAndTransition(
					changeSchema,
					'1',
					change,
					{ ...terminal, id: randomUUID(), kind: 'fixture-projection-changed' },
					(c) => ({ ...c, closedAt: fault === 'open-projection' ? null : '2000-01-01T00:00:00.000Z' }),
				)
		}
		await store.close()
		store = await WorkflowStore.open({ ...store.identity })
		const bytes = await readFile(store.identity.filePath),
			refs = await createRepoGit(f.work).readRefInventory()
		expect(await readChangeLifecycle(store, '1')).toMatchObject({
			state: 'held',
			holds: [{ reason: 'terminal-evidence' }],
		})
		for (const mode of ['ship', 'abort'] as const)
			await expect(
				cleanupWorkflowResources(
					{ store, mode, interactive: false, confirm: async () => false, stdout: () => {} },
					'1',
				),
			).rejects.toThrow(/terminal.*evidence/i)
		await expect(runConfiguredWorkflow(store, { mode: 'ship', changeId: '1' }, () => {})).rejects.toThrow(
			/terminal.*evidence/i,
		)
		await expect(
			finishWorkflowAbort(
				{
					store,
					mode: 'abort',
					interactive: false,
					confirm: async () => false,
					confirmExact: async () => false,
					stdout: () => {},
					provider: {
						readPr: async () => {
							throw new Error('No terminal provider discovery')
						},
					},
					closePr: async () => {
						throw new Error('No terminal PR effect')
					},
				},
				'1',
				randomUUID(),
			),
		).rejects.toThrow(/terminal.*evidence/i)
		expect(await readFile(store.identity.filePath)).toEqual(bytes)
		expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
		expect((await createRepoGit(f.work).worktreeList()).some((w) => w.path === cleanPath)).toBe(true)
		expect(await readFile(path.join(dirtyPath, 'manual.txt'), 'utf8')).toBe('preserve exact manual work\n')
	})

test('Abort cleanup cannot use Ship acceptance as abandonment authority', async () => {
	const bytes = await readFile(store.identity.filePath)
	await expect(
		cleanupWorkflowResources(
			{ store, mode: 'abort', interactive: false, confirm: async () => false, stdout: () => {} },
			'1',
		),
	).rejects.toThrow(/mode-matching.*evidence/)
	expect(await readFile(store.identity.filePath)).toEqual(bytes)
	expect((await createRepoGit(f.work).worktreeList()).some((w) => w.path === cleanPath)).toBe(true)
})

for (const replay of ['wrong-id', 'original-id', 'cli'] as const)
	describe(`terminal Abort ${replay} preparation`, () => {
		async function* exercise() {
			const change = (await store.read(changeSchema, '1'))!,
				terminal = (await store.readHistory(receiptSchema)).find((r) => r.kind === 'change-accepted')!,
				requestId = randomUUID()
			await store.insertImmutable(receiptSchema, {
				id: requestId,
				changeId: '1',
				operationId: null,
				kind: 'change-abort-requested',
				sourceId: null,
				baseId: null,
				payload: { activeRevisionId: change.activeRevisionId },
				createdAt: change.closedAt!,
			})
			const data = JSON.parse(await readFile(store.identity.filePath, 'utf8')) as {
				trowelReceipt: Record<string, Record<string, unknown>>
			}
			data.trowelReceipt[terminal.id] = {
				...data.trowelReceipt[terminal.id],
				kind: 'change-abandoned',
				payload: { requestId },
			}
			await writeFile(store.identity.filePath, JSON.stringify(data))
			await store.close()
			store = await WorkflowStore.open({ ...store.identity })
			await createRepoGit(f.work).checkout(change.targetBranch)
			const bytes = await readFile(store.identity.filePath),
				refs = await createRepoGit(f.work).readRefInventory()
			yield 'exact terminal abandonment fixture and preserved inventory'
			let providerCalls = 0,
				prompts = 0
			const rt = {
				store,
				mode: 'abort' as const,
				interactive: false,
				confirm: async () => {
					prompts++
					return false
				},
				confirmExact: async () => {
					prompts++
					return false
				},
				stdout: () => {},
				provider: {
					readPr: async () => {
						providerCalls++
						throw new Error('No terminal PR discovery')
					},
				},
				closePr: async () => {
					providerCalls++
					throw new Error('No terminal PR effect')
				},
			}
			if (replay === 'wrong-id') {
				await expect(finishWorkflowAbort(rt, '1', randomUUID())).rejects.toThrow('original request id')
				expect(await readFile(store.identity.filePath)).toEqual(bytes)
				expect((await createRepoGit(f.work).worktreeList()).some((w) => w.path === cleanPath)).toBe(true)
				expect((await store.read(resourceSchema, cleanId))!.metadata.cleanupRemoved).toBeUndefined()
			} else {
				if (replay === 'cli') {
					const module = new URL('../commands/abort/index.ts', import.meta.url).href
					const result = await exec(
						process.execPath,
						[
							'--import',
							import.meta.resolve('tsx'),
							'--input-type=module',
							'-e',
							`import(${JSON.stringify(module)}).then(async (module) => { process.chdir(process.argv[1]); await module.abortChange('1') })`,
							f.work,
						],
						{ cwd: path.resolve(new URL('../..', import.meta.url).pathname) },
					)
					expect(result.stderr).toBe('')
				} else await finishWorkflowAbort(rt, '1', requestId)
				expect((await createRepoGit(f.work).worktreeList()).some((w) => w.path === cleanPath)).toBe(false)
				expect((await store.read(resourceSchema, cleanId))!.metadata.cleanupRemoved).toBe(true)
			}
			expect(providerCalls).toBe(0)
			expect(prompts).toBe(0)
			expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
			expect(await readFile(path.join(dirtyPath, 'manual.txt'), 'utf8')).toBe('preserve exact manual work\n')
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now(),
					result = await phases.next()
				expect(result.done).toBe(false)
				expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
					5000,
				)
			}),
		)
		test(`terminal Abort ${replay} replay uses exact stored request before eligible resource cleanup`, () =>
			lifetime.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	})
