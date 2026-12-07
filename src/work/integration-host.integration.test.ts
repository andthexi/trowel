import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import { changeSchema, operationSchema, executionSchema, receiptSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import {
	prepareOperationControlFixture,
	type OperationControlFixture,
} from '../test-utils/operation-control-fixtures.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runCandidateGates } from './gates.ts'
import { prepareIntegration, publishHostIntegration } from './integration.ts'
import { cancelShippingRequest, requestShipping } from './shipping.ts'

type HostFixture = OperationControlFixture & { bare: string }

async function* prepareFixture(lifetime: FixtureLifetime) {
	const f = yield* prepareOperationControlFixture(
		{ committedSource: true },
		(cleanup) => lifetime.cleanup(cleanup),
		lifetime.signal,
	)
	const bare = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-s7-origin-'))
	lifetime.cleanup(() => rm(bare, { recursive: true, force: true }))
	return { ...f, bare }
}

async function configureRemote(f: HostFixture) {
	const bare = f.bare
	await exec('git', ['init', '--bare', '-q', '-b', 'main', bare])
	await exec('git', ['-C', f.root, 'remote', 'add', 'origin', bare])
	await exec('git', ['-C', f.root, 'push', '-q', 'origin', 'main'])
	const configPath = path.join(f.root, '.trowel', 'config.json'),
		config = JSON.parse(await readFile(configPath, 'utf8'))
	config.work.audit = { slice: false, change: false }
	config.ship = { review: { slice: false, change: false } }
	await writeFile(configPath, JSON.stringify(config))
	const verified = await runCandidateGates({
		store: f.store,
		projectRoot: f.root,
		workspace: f.gateContext.workspace,
		candidateId: f.candidate.id,
		attemptId: f.gateContext.attemptId,
		step: 'implement',
	})
	f.gateContext.gateId = verified.gate.id
}

for (const boundary of ['intent', 'ref', 'admitted'] as const)
	describe(`public integration branch ${boundary} interruption`, () => {
		const lifetime = new FixtureLifetime()
		let f: HostFixture,
			setup: ReturnType<typeof prepareFixture>,
			args: Parameters<typeof prepareIntegration>[0],
			branch: string,
			target: string | null
		beforeEach(async (context) => {
			await lifetime.begin(context.signal)
			setup = prepareFixture(lifetime)
		})
		for (let phase = 0; phase < 5; phase++)
			beforeEach(() =>
				lifetime.run(async () => {
					const started = performance.now(),
						result = await setup.next()
					if (result.done) f = result.value
					expect(
						performance.now() - started,
						`${result.done ? 'Host fixture readback' : result.value} exceeded original 5000ms`,
					).toBeLessThanOrEqual(5000)
				}),
			)
		beforeEach(() =>
			lifetime.run(async () => {
				await configureRemote(f)
				target = await createRepoGit(f.root).readRemoteBranch('main')
				const operationId = randomUUID()
				branch = `trowel-integration-${operationId}`
				args = {
					store: f.store,
					implementation: {
						store: f.store,
						projectRoot: f.root,
						workspace: f.gateContext.workspace,
						candidateId: f.candidate.id,
						attemptId: f.gateContext.attemptId,
						step: 'implement',
						gateId: f.gateContext.gateId,
					},
					operationId,
					method: 'merge',
					destinationRef: 'refs/heads/main',
				}
			}),
		)
		beforeEach(() =>
			lifetime.run(async () => {
				const session = f.store.withSession.bind(f.store)
				const spy =
					boundary !== 'ref'
						? vi.spyOn(f.store, 'withSession').mockImplementation(async (fn) => {
								const saved = await session(fn)
								if (
									boundary === 'intent'
										? (saved as { kind?: string })?.kind === 'operation-branch-planned'
										: (saved as { id?: string })?.id === args.operationId
								)
									throw new Error('Public assembly boundary response lost')
								return saved
							})
						: vi.spyOn(f.store, 'admitOperation').mockImplementation(async () => {
								throw new Error('Public assembly boundary response lost')
							})
				try {
					await expect(prepareIntegration(args)).rejects.toThrow('Public assembly boundary response lost')
				} finally {
					spy.mockRestore()
				}
				expect(
					(await f.store.readHistory(receiptSchema)).filter(
						(r) => r.kind === 'operation-branch-planned' && r.operationId === args.operationId,
					),
				).toHaveLength(1)
				expect(await createRepoGit(f.root).branchExists(branch)).toBe(boundary !== 'intent')
				expect((await f.store.list(executionSchema)).filter((e) => e.operationId === args.operationId)).toEqual(
					[],
				)
				const identity = f.store.identity
				await f.store.close()
				f.store = await WorkflowStore.open(identity)
				args.store = f.store
				args.implementation.store = f.store
				lifetime.cleanup(() => f.store.close())
			}),
		)
		afterEach(() => lifetime.drain())
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now()
				const { gateId: _oldGate, ...currentRequest } = args.implementation
				const current = await runCandidateGates(currentRequest)
				args.implementation.gateId = current.gate.id
				expect(
					performance.now() - started,
					'Reopened implementation Gate prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		test('exact branch intent reconciles or conservatively holds admitted owner without a second assembly', () =>
			lifetime.run(async () => {
				if (boundary === 'admitted') {
					const bytes = await readFile(f.store.identity.filePath)
					await expect(prepareIntegration(args)).rejects.toThrow('Integration Operation already exists')
					expect(await readFile(f.store.identity.filePath)).toEqual(bytes)
					expect(
						(await f.store.list(executionSchema)).filter((e) => e.operationId === args.operationId),
					).toEqual([])
				} else {
					const prepared = await prepareIntegration(args)
					expect(prepared.operation.id).toBe(args.operationId)
					expect(
						(await f.store.list(executionSchema)).filter((e) => e.operationId === args.operationId),
					).toHaveLength(1)
				}
				expect(
					(await f.store.readHistory(receiptSchema)).filter(
						(r) => r.kind === 'operation-branch-planned' && r.operationId === args.operationId,
					),
				).toHaveLength(1)
				expect((await f.store.list(operationSchema)).filter((op) => op.id === args.operationId)).toHaveLength(1)
				expect(await createRepoGit(f.root).readRemoteBranch('main')).toBe(target)
			}))
	})

describe('S7 integration real producer/Gate/store/bare-origin boundary', () => {
	const lifetime = new FixtureLifetime()
	let f: HostFixture, setup: ReturnType<typeof prepareFixture>
	let prepared: Awaited<ReturnType<typeof prepareIntegration>>
	let before: string | null
	beforeEach(async (context) => {
		await lifetime.begin(context.signal)
		setup = prepareFixture(lifetime)
	})
	for (let phase = 0; phase < 5; phase++)
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now(),
					result = await setup.next()
				if (result.done) f = result.value
				expect(
					performance.now() - started,
					`${result.done ? 'Host fixture readback' : result.value} exceeded original 5000ms`,
				).toBeLessThanOrEqual(5000)
			}),
		)
	beforeEach(() =>
		lifetime.run(async () => {
			const started = performance.now()
			await configureRemote(f)
			expect(
				performance.now() - started,
				'Remote/implementation Gate prerequisite exceeded original 5000ms',
			).toBeLessThanOrEqual(5000)
			before = await createRepoGit(f.root).readRemoteBranch('main')
		}),
	)
	beforeEach(() =>
		lifetime.run(async () => {
			const started = performance.now()
			prepared = await prepareIntegration({
				store: f.store,
				implementation: {
					store: f.store,
					projectRoot: f.root,
					workspace: f.gateContext.workspace,
					candidateId: f.candidate.id,
					attemptId: f.gateContext.attemptId,
					step: 'implement',
					gateId: f.gateContext.gateId,
				},
				operationId: randomUUID(),
				method: 'merge',
				destinationRef: 'refs/heads/main',
			})
			expect(performance.now() - started, 'Assembly operation exceeded original 5000ms').toBeLessThanOrEqual(5000)
		}),
	)
	afterEach(() => lifetime.drain())
	test('assembly produces authentic candidate without publishing the destination', () =>
		lifetime.run(async () => {
			expect(await createRepoGit(f.root).readRemoteBranch('main')).toBe(before)
			expect(await readFile(path.join(prepared.workspace, 'README.md'), 'utf8')).toBe(
				'actual committed Slice work\n',
			)
		}))

	describe('fresh publication and immutable unknown intent', () => {
		let args: Parameters<typeof publishHostIntegration>[0]
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now()
				const gate = await runCandidateGates({
					store: f.store,
					projectRoot: f.root,
					workspace: prepared.workspace,
					candidateId: prepared.candidate.id,
					attemptId: prepared.attemptId,
					step: 'slice-merge',
				})
				expect(
					performance.now() - started,
					'Assembled Gate prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
				expect(gate.gate.status).toBe('passed')
				args = {
					store: f.store,
					prepared,
					requireApproval: false,
					requestId: randomUUID(),
					gate: {
						store: f.store,
						projectRoot: f.root,
						workspace: prepared.workspace,
						candidateId: prepared.candidate.id,
						attemptId: prepared.attemptId,
						step: 'slice-merge',
						gateId: gate.gate.id,
					},
				}
			}),
		)
		test('exact phase Gate then publication replay reads back without another push', () =>
			lifetime.run(async () => {
				const result = await publishHostIntegration(args)
				expect(await createRepoGit(f.root).readRemoteBranch('main')).toBe(prepared.candidate.sourceSha)
				expect(await publishHostIntegration(args)).toEqual(result)
			}))
		test('cancellation after host plan admission refuses the final real push and settles only from exact refusal', () =>
			lifetime.run(async () => {
				const change = (await f.store.read(changeSchema, '1'))!
				await f.store.appendReceiptAndTransition(
					changeSchema,
					change.id,
					change,
					{
						id: randomUUID(),
						changeId: change.id,
						operationId: null,
						kind: 'fixture-materialization-completed',
						sourceId: null,
						baseId: null,
						payload: {},
						createdAt: new Date().toISOString(),
					},
					(c) => ({ ...c, materialization: { state: 'complete' } }),
				)
				const ship = await requestShipping({ store: f.store, changeId: '1' }),
					controlId = randomUUID()
				await f.store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: '1',
					operationId: prepared.operation.id,
					kind: 'workflow-shipment-selected',
					sourceId: null,
					baseId: null,
					payload: { operationId: prepared.operation.id, shippingRequestId: ship.id },
					createdAt: new Date().toISOString(),
				})
				const insert = f.store.insertImmutable.bind(f.store),
					spy = vi.spyOn(f.store, 'insertImmutable')
				spy.mockImplementation(async (schema, value) => {
					const saved = await insert(schema, value)
					if (
						schema === receiptSchema &&
						(value as { kind?: string }).kind === 'integration-publication-planned'
					)
						await cancelShippingRequest({ store: f.store, changeId: '1', requestId: ship.id, controlId })
					return saved
				})
				try {
					await expect(publishHostIntegration({ ...args, shippingRequestId: ship.id })).rejects.toThrow(
						/cancel|stopped|advanced/,
					)
				} finally {
					spy.mockRestore()
				}
				expect(await createRepoGit(f.root).readRemoteBranch('main')).toBe(before)
				expect(
					(await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'integration-published'),
				).toHaveLength(0)
				expect(
					(await cancelShippingRequest({ store: f.store, changeId: '1', requestId: ship.id, controlId }))
						.state,
				).toBe('cancelled')
			}))
		test('dirty assembled source refuses with preserved workspace and unchanged destination', () =>
			lifetime.run(async () => {
				const git = createRepoGit(f.root),
					before = await git.readRemoteBranch('main')
				await writeFile(path.join(prepared.workspace, 'README.md'), 'unfinished mutation\n')
				await expect(publishHostIntegration(args)).rejects.toThrow()
				expect(await readFile(path.join(prepared.workspace, 'README.md'), 'utf8')).toBe('unfinished mutation\n')
				expect(await git.readRemoteBranch('main')).toBe(before)
			}))
		test('pre-push failure retains intent; same or different request cannot repeat publication', () =>
			lifetime.run(async () => {
				const hook = path.join(f.root, '.git', 'hooks', 'pre-push')
				await writeFile(hook, '#!/bin/sh\nexit 1\n', { mode: 0o755 })
				await expect(publishHostIntegration(args)).rejects.toThrow()
				expect(
					(await f.store.readHistory(receiptSchema)).filter(
						(r) => r.kind === 'integration-publication-planned',
					),
				).toHaveLength(1)
				await expect(publishHostIntegration(args)).rejects.toThrow(/unknown/)
				await expect(publishHostIntegration({ ...args, requestId: randomUUID() })).rejects.toThrow(
					/Another publication intent/,
				)
			}))
		test('destination advance invalidates publication without rewriting destination or resetting candidate', () =>
			lifetime.run(async () => {
				const git = createRepoGit(f.root),
					before = await git.readRemoteBranch('main')
				const base = await git.readCommit(before!)
				const advanced = (
					await exec('git', [
						'-C',
						f.root,
						'commit-tree',
						base.tree,
						'-p',
						base.sha,
						'-m',
						'destination drift',
					])
				).stdout.trim()
				await exec('git', ['-C', f.root, 'push', '-q', 'origin', `${advanced}:refs/heads/main`])
				await expect(publishHostIntegration(args)).rejects.toThrow()
				expect(await git.readRemoteBranch('main')).toBe(advanced)
				expect(await git.readCommit('HEAD', prepared.workspace)).toMatchObject({
					sha: prepared.candidate.sourceSha,
				})
			}))
	})
})
