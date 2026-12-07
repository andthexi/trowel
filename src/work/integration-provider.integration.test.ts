import { randomUUID } from 'node:crypto'
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import {
	changeSchema,
	feedbackSchema,
	executionSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	type PullRequestRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { prepareOperationControlFixture } from '../test-utils/operation-control-fixtures.ts'
import { createGhDelivery, type DeliveryFeedback, type DeliveryPr, type GhDeliveryOps } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { persistAssessmentReportFindings } from './findings.ts'
import { runCandidateGates } from './gates.ts'
import {
	acceptLandedIntegration,
	decideLandedAcceptance,
	displayLandedAcceptance,
	mergeProviderIntegration,
	prepareIntegration,
	prepareLandedVerification,
} from './integration.ts'
import { approveOperationCheckpoint, createOperationCheckpoint } from './operations.ts'
import {
	bindManagedFeedbackFinding,
	collectManagedFeedback,
	createManagedDraft,
	disposeManagedFeedback,
	managedFeedbackHolds,
	observeManagedPr,
	postManagedReply,
	readyManagedPr,
} from './pr-flow.ts'
import { createRevisionSnapshot } from './revisions.ts'
import { cancelShippingRequest, requestShipping } from './shipping.ts'
import { finishWorkflowAbort } from './workflow-abort.ts'

async function* createFixture(method: 'merge' | 'squash' | 'rebase' = 'merge', owners: Array<() => Promise<void>>) {
	const f = yield* prepareOperationControlFixture({ committedSource: true }, (cleanup) => owners.push(cleanup))
	const bare = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-s7-provider-origin-'))
	owners.push(() => rm(bare, { recursive: true, force: true }))
	await exec('git', ['init', '--bare', '-q', '-b', 'main', bare])
	await exec('git', ['-C', f.root, 'remote', 'add', 'origin', bare])
	await exec('git', ['-C', f.root, 'push', '-q', 'origin', 'main'])
	const configPath = path.join(f.root, '.trowel', 'config.json'),
		config = JSON.parse(await readFile(configPath, 'utf8'))
	config.work.audit = { slice: false, change: false }
	config.ship = { mergeMethod: method, review: { slice: false, change: false } }
	await writeFile(configPath, JSON.stringify(config))
	const implementation = await runCandidateGates({
		store: f.store,
		projectRoot: f.root,
		workspace: f.gateContext.workspace,
		candidateId: f.candidate.id,
		attemptId: f.gateContext.attemptId,
		step: 'implement',
	})
	yield 'remote-and-implementation-gate'
	const prepared = await prepareIntegration({
		store: f.store,
		implementation: {
			store: f.store,
			projectRoot: f.root,
			workspace: f.gateContext.workspace,
			candidateId: f.candidate.id,
			attemptId: f.gateContext.attemptId,
			step: 'implement',
			gateId: implementation.gate.id,
		},
		operationId: randomUUID(),
		method,
		destinationRef: 'refs/heads/main',
	})
	yield 'assembled-candidate'
	const verification = await runCandidateGates({
		store: f.store,
		projectRoot: f.root,
		workspace: prepared.workspace,
		candidateId: prepared.candidate.id,
		attemptId: prepared.attemptId,
		step: 'slice-merge',
	})
	yield 'assembled-gate'
	const assembly = prepared.receipt.payload.assembly as unknown as {
		source: { sha: string }
		base: { sha: string }
		commit: { sha: string }
	}
	const providerTestCommit =
		method === 'merge'
			? assembly.commit.sha
			: (
					await exec('git', [
						'-C',
						f.root,
						'commit-tree',
						prepared.candidate.treeSha,
						'-p',
						assembly.base.sha,
						'-p',
						assembly.source.sha,
						'-m',
						'provider test merge',
					])
				).stdout.trim()
	const record: PullRequestRecord = {
		id: randomUUID(),
		changeId: '1',
		sliceId: '2',
		providerRepo: 'fixture/project',
		number: '11',
		sourceBranch: 'audit-operation',
		destinationBranch: 'main',
		draft: false,
		state: 'open',
		observedHead: assembly.source.sha,
		observedBase: assembly.base.sha,
		updatedAt: new Date().toISOString(),
	}
	await f.store.insertProjection(pullRequestSchema, record)
	const state = {
		pr: {
			repo: record.providerRepo,
			number: 11,
			state: 'open',
			draft: false,
			head: assembly.source.sha,
			base: assembly.base.sha,
			sourceBranch: record.sourceBranch,
			destinationBranch: 'main',
			sourceRepo: record.providerRepo,
			destinationRepo: record.providerRepo,
			mergeCommit: providerTestCommit,
			mergedBy: null,
			updatedAt: record.updatedAt!,
			url: 'https://example.test/pr/11',
			mergeable: true,
		} as DeliveryPr,
		feedback: [] as DeliveryFeedback[],
		merges: 0,
		draftWrites: 0,
		queue: false,
		failResponse: false,
		creates: 0,
		replies: 0,
	}
	const provider: GhDeliveryOps = {
		readPr: async () => structuredClone(state.pr),
		createDraftPr: async () => {
			throw new Error('Unexpected replacement')
		},
		setPrDraft: async (_repo, _number, draft) => {
			state.draftWrites++
			state.pr.draft = draft
			return structuredClone(state.pr)
		},
		readFeedback: async () => structuredClone(state.feedback),
		readRules: async () => ({ queueRequired: state.queue, requiredChecks: [], requiredApprovals: 0 }),
		readChecks: async () => [],
		mergeExactPr: async (_repo, _number, head) => {
			state.merges++
			expect(head).toBe(assembly.source.sha)
			state.pr = {
				...state.pr,
				state: 'merged',
				mergeCommit: assembly.commit.sha,
				mergedBy: 'same-account',
				base: assembly.commit.sha,
			}
			if (state.failResponse) throw new Error('Response lost')
			return { merged: true, sha: assembly.commit.sha, message: 'merged' }
		},
		postReply: async () => {
			throw new Error('Not configured')
		},
		readReply: async () => {
			throw new Error('Not configured')
		},
	}
	const args = {
		store: f.store,
		provider,
		prepared,
		pullRequestId: record.id,
		requestId: randomUUID(),
		providerTestCommit,
		requireNativeApproval: false,
		gate: {
			store: f.store,
			projectRoot: f.root,
			workspace: prepared.workspace,
			candidateId: prepared.candidate.id,
			attemptId: prepared.attemptId,
			step: 'slice-merge' as const,
			gateId: verification.gate.id,
		},
	}
	return {
		...f,
		bare,
		state,
		provider,
		record,
		args,
		prepared,
		assembly,
		close: async () => {
			await f.close()
			await rm(bare, { recursive: true, force: true })
		},
	}
}

describe('S7 provider admission and immutable feedback', () => {
	type FixtureGenerator = ReturnType<typeof createFixture>
	type Fixture = Awaited<ReturnType<FixtureGenerator['next']>> extends IteratorResult<string, infer T> ? T : never
	let f: Fixture
	let setup: FixtureGenerator
	const owners: Array<() => Promise<void>> = [],
		pending = new Set<Promise<unknown>>()
	beforeEach((context) => {
		setup = createFixture(
			context.task.name.includes('squash method')
				? 'squash'
				: context.task.name.includes('rebase method')
					? 'rebase'
					: 'merge',
			owners,
		)
	})
	for (const stage of [
		'native Repo admission',
		'owned worktree preparation',
		'owned producer execution',
		'exact candidate Gate',
		'remote-and-implementation-gate',
		'assembled-candidate',
		'assembled-gate',
		'ready',
	])
		beforeEach(async () => {
			const work = setup.next()
			pending.add(work)
			try {
				const result = await work
				if (stage === 'ready') {
					if (!result.done) throw new Error('Provider setup incomplete')
					f = result.value
				} else if (result.done || result.value !== stage)
					throw new Error(`Provider setup stage differs: ${stage}`)
			} finally {
				pending.delete(work)
			}
		})
	afterEach(async () => {
		await Promise.allSettled([...pending])
		await setup.return(undefined as never)
		for (const close of owners.splice(0).reverse()) await close()
	})

	describe.each(['intent', 'ref', 'admitted'] as const)('landed public branch %s interruption', (boundary) => {
		let integrationId: string, observerId: string
		beforeEach(async () => {
			integrationId = (await mergeProviderIntegration(f.args)).receipt.id
			observerId = randomUUID()
		})
		beforeEach(async () => {
			const session = f.store.withSession.bind(f.store)
			const spy =
				boundary !== 'ref'
					? vi.spyOn(f.store, 'withSession').mockImplementation(async (fn) => {
							const saved = await session(fn)
							if (
								boundary === 'intent'
									? (saved as { kind?: string })?.kind === 'operation-branch-planned'
									: (saved as { id?: string })?.id === observerId
							)
								throw new Error('Landed branch response lost')
							return saved
						})
					: vi.spyOn(f.store, 'admitOperation').mockImplementation(async () => {
							throw new Error('Landed branch response lost')
						})
			try {
				await expect(
					prepareLandedVerification({ store: f.store, integrationId, operationId: observerId }),
				).rejects.toThrow('Landed branch response lost')
			} finally {
				spy.mockRestore()
			}
			expect(
				(await f.store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'operation-branch-planned' && r.operationId === observerId,
				),
			).toHaveLength(1)
			expect(await createRepoGit(f.root).branchExists(`trowel-landed-${observerId}`)).toBe(boundary !== 'intent')
			expect((await f.store.list(executionSchema)).filter((e) => e.operationId === observerId)).toHaveLength(0)
			const identity = f.store.identity
			await f.store.close()
			f.store = await WorkflowStore.open(identity)
			owners.push(() => f.store.close())
		})
		test('reopens recorded landed ref/owner without second observer or provider merge', async () => {
			if (boundary === 'admitted') {
				const bytes = await readFile(f.store.identity.filePath)
				await expect(
					prepareLandedVerification({ store: f.store, integrationId, operationId: observerId }),
				).rejects.toThrow('Landed Operation already admitted')
				expect(await readFile(f.store.identity.filePath)).toEqual(bytes)
				expect((await f.store.list(executionSchema)).filter((e) => e.operationId === observerId)).toHaveLength(
					0,
				)
			} else {
				const post = await prepareLandedVerification({ store: f.store, integrationId, operationId: observerId })
				expect(post.operation.id).toBe(observerId)
				expect(post.candidate.sourceSha).toBe(f.assembly.commit.sha)
				expect((await f.store.list(executionSchema)).filter((e) => e.operationId === observerId)).toHaveLength(
					1,
				)
			}
			expect(
				(await f.store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'operation-branch-planned' && r.operationId === observerId,
				),
			).toHaveLength(1)
			expect(f.state.merges).toBe(1)
			expect(f.state.creates).toBe(0)
		})
	})
	test('expected-head merge records proven approved base once; replay never calls provider merge twice', async () => {
		const result = await mergeProviderIntegration(f.args)
		expect(result.baseProven).toBe(true)
		expect(result.external).toBe(false)
		expect(result.acceptanceHeld).toBe(false)
		expect(result.receipt.payload.postMergeGateRequired).toBe(true)
		expect(await mergeProviderIntegration(f.args)).toEqual(result)
		expect(f.state.merges).toBe(1)
	})

	test('cancellation after provider merge plan admission refuses external merge dispatch', async () => {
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
			operationId: f.prepared.operation.id,
			kind: 'workflow-shipment-selected',
			sourceId: null,
			baseId: null,
			payload: { operationId: f.prepared.operation.id, shippingRequestId: ship.id },
			createdAt: new Date().toISOString(),
		})
		const freshGate = await runCandidateGates({ ...f.args.gate })
		f.args.gate.gateId = freshGate.gate.id
		const insert = f.store.insertImmutable.bind(f.store),
			spy = vi.spyOn(f.store, 'insertImmutable')
		spy.mockImplementation(async (schema, value) => {
			const saved = await insert(schema, value)
			if (schema === receiptSchema && (value as { kind?: string }).kind === 'provider-merge-planned')
				await cancelShippingRequest({ store: f.store, changeId: '1', requestId: ship.id, controlId })
			return saved
		})
		try {
			await expect(mergeProviderIntegration({ ...f.args, shippingRequestId: ship.id })).rejects.toThrow(
				'Publication cancelled/stopped or changed before final effect dispatch.',
			)
		} finally {
			spy.mockRestore()
		}
		expect(f.state.merges).toBe(0)
		expect(
			(await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'publication-effect-refused'),
		).toHaveLength(1)
		expect(
			(await cancelShippingRequest({ store: f.store, changeId: '1', requestId: ship.id, controlId })).state,
		).toBe('cancelled')
	})

	test('exact provider refusal settles cancellation and permits Abort without retrying merge', async () => {
		const change = (await f.store.read(changeSchema, '1'))!
		await f.store.appendReceiptAndTransition(
			changeSchema,
			change.id,
			change,
			{
				id: randomUUID(),
				changeId: '1',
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
		f.args.gate.gateId = (await runCandidateGates(f.args.gate)).gate.id
		const response = { merged: false as const, sha: null, message: 'Exact provider refused merge' }
		f.provider.mergeExactPr = async () => {
			f.state.merges++
			return response
		}
		await expect(mergeProviderIntegration({ ...f.args, shippingRequestId: ship.id })).rejects.toThrow('refused')
		const history = await f.store.readHistory(receiptSchema),
			plan = history.find((r) => r.kind === 'provider-merge-planned')!
		expect(
			history.filter((r) => r.kind === 'publication-effect-refused' && r.payload.planId === plan.id),
		).toMatchObject([{ payload: { evidence: { response } } }])
		expect(
			history.filter((r) => r.kind === 'publication-effect-uncertain' && r.payload.planId === plan.id),
		).toHaveLength(0)
		expect(
			(await cancelShippingRequest({ store: f.store, changeId: '1', requestId: ship.id, controlId })).state,
		).toBe('cancelled')
		await expect(mergeProviderIntegration({ ...f.args, shippingRequestId: ship.id })).rejects.toThrow()
		expect(f.state.merges).toBe(1)
		await finishWorkflowAbort(
			{
				store: f.store,
				mode: 'abort',
				interactive: true,
				confirm: async () => false,
				confirmExact: async () => true,
				stdout: () => {},
				provider: f.provider,
				closePr: async () => {
					f.state.pr = { ...f.state.pr, state: 'closed' }
					return structuredClone(f.state.pr)
				},
			},
			'1',
			randomUUID(),
		)
		expect((await f.store.read(changeSchema, '1'))!.closedAt).not.toBeNull()
	})

	test.each(['approval', 'kind', 'sliceIds', 'plan'] as const)(
		'publication admission refuses concurrent %s binding drift after current Gate verification',
		async (field) => {
			const insert = f.store.insertImmutable.bind(f.store),
				spy = vi.spyOn(f.store, 'insertImmutable')
			spy.mockImplementation(async (schema, value) => {
				const saved = await insert(schema, value)
				if (schema === receiptSchema && (value as { kind?: string }).kind === 'provider-merge-planned') {
					const owner = (await f.store.read(operationSchema, f.prepared.operation.id))!
					if (field === 'approval')
						await f.store.appendReceiptAndTransition(
							operationSchema,
							owner.id,
							owner,
							{
								id: randomUUID(),
								changeId: owner.changeId,
								operationId: owner.id,
								kind: 'fixture-approval-withdrawn',
								sourceId: owner.expectedSource,
								baseId: owner.expectedBase,
								payload: {},
								createdAt: new Date().toISOString(),
							},
							(current) => ({
								...current,
								metadata: { ...current.metadata, approvalCheckpoint: { disposition: 'rejected' } },
							}),
						)
					else {
						const data = JSON.parse(await readFile(f.store.identity.filePath, 'utf8')) as {
							trowelOperation: Record<string, Record<string, unknown>>
							trowelReceipt: Record<string, Record<string, unknown>>
						}
						if (field === 'plan')
							data.trowelReceipt[(value as { id: string }).id]!.payload = {
								...(saved as unknown as { payload: object }).payload,
								head: '1111111111111111111111111111111111111111',
							}
						else data.trowelOperation[owner.id]![field] = field === 'kind' ? 'changeMerge' : []
						await writeFile(f.store.identity.filePath, JSON.stringify(data))
					}
				}
				return saved
			})
			try {
				await expect(mergeProviderIntegration(f.args)).rejects.toThrow()
			} finally {
				spy.mockRestore()
			}
			expect(f.state.merges).toBe(0)
			expect(
				(await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'publication-effect-admitted'),
			).toHaveLength(0)
		},
	)

	test.each(['closed', 'draft', 'head', 'base', 'mergeability', 'check', 'approval', 'feedback', 'queue'] as const)(
		'admitted provider merge refuses final %s drift before external dispatch',
		async (field) => {
			const insert = f.store.insertImmutable.bind(f.store),
				spy = vi.spyOn(f.store, 'insertImmutable')
			spy.mockImplementation(async (schema, value) => {
				const saved = await insert(schema, value)
				if (schema === receiptSchema && (value as { kind?: string }).kind === 'publication-effect-admitted') {
					if (field === 'closed') f.state.pr.state = 'closed'
					if (field === 'draft') f.state.pr.draft = true
					if (field === 'head') f.state.pr.head = '1111111111111111111111111111111111111111'
					if (field === 'base') f.state.pr.base = '1111111111111111111111111111111111111111'
					if (field === 'mergeability') f.state.pr.mergeable = false
					if (field === 'check')
						f.provider.readChecks = async () => [
							{ name: 'late failure', head: f.state.pr.head, status: 'completed', conclusion: 'failure' },
						]
					if (field === 'queue') f.state.queue = true
					if (field === 'approval' || field === 'feedback')
						f.state.feedback.push({
							kind: field === 'approval' ? 'review' : 'thread',
							externalId: 'late-manual-1',
							author: 'human',
							actorType: 'User',
							content: 'New blocking feedback',
							state: field === 'approval' ? 'CHANGES_REQUESTED' : 'open',
							createdAt: '2026-12-01T03:00:00.000Z',
							updatedAt: '2026-12-01T03:00:00.000Z',
							commit: f.state.pr.head,
							path: null,
							line: null,
							replyTo: null,
						})
				}
				return saved
			})
			try {
				await expect(mergeProviderIntegration(f.args)).rejects.toThrow(
					'Provider readiness changed immediately before merge',
				)
			} finally {
				spy.mockRestore()
			}
			expect(f.state.merges).toBe(0)
			const history = await f.store.readHistory(receiptSchema),
				plan = history.find((r) => r.kind === 'provider-merge-planned')!
			expect(
				history.filter((r) => r.kind === 'publication-effect-refused' && r.payload.planId === plan.id),
			).toHaveLength(1)
			expect(
				history.filter((r) => r.kind === 'publication-effect-uncertain' && r.payload.planId === plan.id),
			).toHaveLength(0)
		},
	)
	test('merge queue requirement holds before provider mutation', async () => {
		f.state.queue = true
		await expect(mergeProviderIntegration(f.args)).rejects.toThrow(/merge queue/)
		expect(f.state.merges).toBe(0)
	})

	test.each(['squash method', 'rebase method'] as const)(
		'%s verifies method-specific landed history without local SHA equality',
		async (method) => {
			const assembly = f.prepared.receipt.payload.assembly as unknown as {
				base: { sha: string }
				tree: string
				method: string
			}
			const commit = (
				await exec('git', [
					'-C',
					f.root,
					'commit-tree',
					assembly.tree,
					'-p',
					assembly.base.sha,
					'-m',
					'provider different commit metadata',
				])
			).stdout.trim()
			expect(commit).not.toBe(f.assembly.commit.sha)
			f.provider.mergeExactPr = async (_repo, _number, _head, selected) => {
				expect(selected).toBe(method.split(' ')[0])
				f.state.merges++
				f.state.pr = { ...f.state.pr, state: 'merged', mergeCommit: commit, base: commit, mergedBy: 'human' }
				return { merged: true, sha: commit, message: 'merged' }
			}
			const result = await mergeProviderIntegration(f.args)
			expect(result.baseProven).toBe(true)
			expect(result.acceptanceHeld).toBe(false)
		},
	)

	test('unprovable rebase method starting base holds even when terminal tree matches', async () => {
		const assembly = f.prepared.receipt.payload.assembly as unknown as {
			base: { sha: string; tree: string }
			tree: string
		}
		const drift = (
			await exec('git', ['-C', f.root, 'commit-tree', assembly.base.tree, '-p', assembly.base.sha, '-m', 'drift'])
		).stdout.trim()
		const commit = (
			await exec('git', ['-C', f.root, 'commit-tree', assembly.tree, '-p', drift, '-m', 'provider rebase'])
		).stdout.trim()
		f.provider.mergeExactPr = async () => {
			f.state.merges++
			f.state.pr = { ...f.state.pr, state: 'merged', mergeCommit: commit, base: commit, mergedBy: 'human' }
			return { merged: true, sha: commit, message: 'merged' }
		}
		const result = await mergeProviderIntegration(f.args)
		expect(result.baseProven).toBe(false)
		expect(result.acceptanceHeld).toBe(true)
	})

	describe('exact native provider approval', () => {
		let gate: typeof f.args.gate
		let checkpoint: Awaited<ReturnType<typeof createOperationCheckpoint>>
		async function owned<T>(work: () => Promise<T>) {
			const task = Promise.resolve().then(work)
			pending.add(task)
			try {
				return await task
			} finally {
				pending.delete(task)
			}
		}
		beforeEach(() =>
			owned(async () => {
				const started = performance.now()
				const configPath = path.join(f.root, '.trowel', 'config.json'),
					config = JSON.parse(await readFile(configPath, 'utf8'))
				config.ship.review.slice = true
				await writeFile(configPath, JSON.stringify(config))
				const fresh = await runCandidateGates(f.args.gate)
				gate = { ...f.args.gate, gateId: fresh.gate.id }
				expect(
					performance.now() - started,
					'Native policy/Gate prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		beforeEach(() =>
			owned(async () => {
				const started = performance.now()
				checkpoint = await createOperationCheckpoint({
					store: f.store,
					changeId: '1',
					operationId: f.prepared.operation.id,
					candidateId: f.prepared.candidate.id,
					gateContext: {
						changeId: '1',
						projectRoot: gate.projectRoot,
						workspace: gate.workspace,
						candidateId: gate.candidateId,
						attemptId: gate.attemptId,
						step: gate.step,
						gateId: gate.gateId,
					},
				})
				expect(
					performance.now() - started,
					'Native checkpoint prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		test('pending native checkpoint is not approval and cannot merge', () =>
			owned(async () => {
				await expect(
					mergeProviderIntegration({ ...f.args, gate, requireNativeApproval: true }),
				).rejects.toThrow()
				expect(f.state.merges).toBe(0)
			}))
		describe('human Decision admitted', () => {
			beforeEach(() =>
				owned(async () => {
					const started = performance.now()
					await approveOperationCheckpoint({
						store: f.store,
						changeId: '1',
						operationId: f.prepared.operation.id,
						checkpointId: checkpoint.checkpoint.id,
						decidedBy: 'human',
					})
					expect(
						performance.now() - started,
						'Native approval prerequisite exceeded original 5000ms',
					).toBeLessThanOrEqual(5000)
				}),
			)
			test('exact human Decision admits owned provider merge', () =>
				owned(async () => {
					expect(
						(await mergeProviderIntegration({ ...f.args, gate, requireNativeApproval: true })).baseProven,
					).toBe(true)
					expect(f.state.merges).toBe(1)
				}))
		})
	})

	test.each([
		'missing-test',
		'foreign-head',
		'foreign-base',
		'draft',
		'checks',
		'reviews',
		'feedback',
		'final-refresh',
	] as const)('refuses %s before merge with no provider mutation', async (scenario) => {
		if (scenario === 'missing-test') f.state.pr.mergeCommit = 'e'.repeat(40)
		if (scenario === 'foreign-head') f.state.pr.head = 'e'.repeat(40)
		if (scenario === 'foreign-base') f.state.pr.base = 'e'.repeat(40)
		if (scenario === 'draft') f.state.pr.draft = true
		if (scenario === 'checks')
			f.provider.readRules = async () => ({
				queueRequired: false,
				requiredChecks: ['required'],
				requiredApprovals: 0,
			})
		if (scenario === 'reviews')
			f.provider.readRules = async () => ({ queueRequired: false, requiredChecks: [], requiredApprovals: 1 })
		if (scenario === 'feedback')
			f.state.feedback = [
				{
					kind: 'thread',
					externalId: '123',
					author: 'human',
					actorType: 'User',
					content: 'untriaged',
					state: 'COMMENTED',
					createdAt: null,
					updatedAt: null,
					commit: null,
					path: null,
					line: null,
					replyTo: null,
				},
			]
		if (scenario === 'final-refresh') {
			let calls = 0
			f.provider.readPr = async () => {
				calls++
				return { ...f.state.pr, ...(calls > 1 ? { base: 'e'.repeat(40) } : {}) }
			}
		}
		await expect(mergeProviderIntegration(f.args)).rejects.toThrow()
		expect(f.state.merges).toBe(0)
	})

	test('proven approved-base merge followed by later destination advance is not an in-flight base race', async () => {
		const later = (
			await exec('git', [
				'-C',
				f.root,
				'commit-tree',
				f.prepared.candidate.treeSha,
				'-p',
				f.assembly.commit.sha,
				'-m',
				'later advance',
			])
		).stdout.trim()
		f.provider.mergeExactPr = async () => {
			f.state.merges++
			f.state.pr = {
				...f.state.pr,
				state: 'merged',
				mergeCommit: f.assembly.commit.sha,
				base: later,
				mergedBy: 'human',
			}
			return { merged: true, sha: f.assembly.commit.sha, message: 'merged' }
		}
		const landed = await mergeProviderIntegration(f.args)
		expect(landed.baseProven).toBe(true)
		expect(landed.acceptanceHeld).toBe(false)
		expect(landed.receipt.payload.destination).toBe(later)
	})

	test('closed managed PR never replaced/reopened', async () => {
		f.state.pr.state = 'closed'
		await expect(mergeProviderIntegration(f.args)).rejects.toThrow(/Closed unmerged/)
		await expect(
			observeManagedPr({ store: f.store, provider: f.provider, pullRequestId: f.record.id }),
		).rejects.toThrow(/closed unmerged/)
		expect(f.state.merges).toBe(0)
		expect(f.state.draftWrites).toBe(0)
	})

	test.each(['head', 'base', 'closed', 'target', 'feedback', 'review', 'draft'] as const)(
		'admitted PR readiness refuses final %s drift without draft-status write',
		async (field) => {
			f.state.pr.head = f.prepared.candidate.sourceSha
			f.state.pr.draft = true
			const before = (await f.store.read(pullRequestSchema, f.record.id))!
			const requestId = randomUUID(),
				insert = f.store.insertImmutable.bind(f.store),
				spy = vi.spyOn(f.store, 'insertImmutable')
			spy.mockImplementation(async (schema, value) => {
				const saved = await insert(schema, value)
				if (schema === receiptSchema && (value as { kind?: string }).kind === 'publication-effect-admitted') {
					if (field === 'head') f.state.pr.head = '1111111111111111111111111111111111111111'
					if (field === 'base') f.state.pr.base = '1111111111111111111111111111111111111111'
					if (field === 'closed') f.state.pr.state = 'closed'
					if (field === 'target') f.state.pr.destinationBranch = 'foreign-target'
					if (field === 'draft') f.state.pr.draft = false
					if (field === 'feedback' || field === 'review')
						f.state.feedback.push({
							kind: field === 'review' ? 'review' : 'thread',
							externalId: 'late-readiness-1',
							author: 'human',
							actorType: 'User',
							content: 'New unverified feedback',
							state: field === 'review' ? 'CHANGES_REQUESTED' : 'open',
							createdAt: '2026-12-01T04:00:00.000Z',
							updatedAt: '2026-12-01T04:00:00.000Z',
							commit: f.state.pr.head,
							path: null,
							line: null,
							replyTo: null,
						})
				}
				return saved
			})
			try {
				await expect(
					readyManagedPr({
						store: f.store,
						provider: f.provider,
						pullRequestId: f.record.id,
						gate: f.args.gate,
						requestId,
					}),
				).rejects.toThrow('PR readiness changed immediately before draft-status publication')
			} finally {
				spy.mockRestore()
			}
			expect(f.state.draftWrites).toBe(0)
			expect(f.state.creates).toBe(0)
			expect(f.state.merges).toBe(0)
			const history = await f.store.readHistory(receiptSchema)
			expect(
				history.filter((r) => r.kind === 'publication-effect-refused' && r.payload.planId === requestId),
			).toHaveLength(1)
			expect(
				history.filter((r) => r.kind === 'publication-effect-uncertain' && r.payload.planId === requestId),
			).toHaveLength(0)
			expect(history.filter((r) => r.kind === 'pr-ready' && r.payload.requestId === requestId)).toHaveLength(0)
			expect(await f.store.read(pullRequestSchema, f.record.id)).toEqual(before)
		},
	)
	test('ready-before-enabled-audit refuses; exact current pass permits readiness, then changed candidate redrafts', async () => {
		const configPath = path.join(f.root, '.trowel', 'config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		config.work.audit.slice = true
		await writeFile(configPath, JSON.stringify(config))
		const fresh = await runCandidateGates(f.args.gate),
			gate = { ...f.args.gate, gateId: fresh.gate.id }
		f.state.pr.head = f.prepared.candidate.sourceSha
		f.state.pr.draft = true
		const args = { store: f.store, provider: f.provider, pullRequestId: f.record.id, gate, requestId: randomUUID() }
		await expect(readyManagedPr(args)).rejects.toThrow(/Enabled audit/)
		const resource = (await f.store.list(resourceSchema)).find(
			(r) => r.operationId === f.prepared.operation.id && r.kind === 'worktree',
		)!
		const audit = await runReadOnlyAssessment({
			store: f.store,
			git: createRepoGit(f.root),
			changeId: '1',
			operationId: f.prepared.operation.id,
			candidateId: f.prepared.candidate.id,
			resourceId: resource.id,
			workspacePath: f.prepared.workspace,
			role: 'audit',
			runRole: async () => ({
				exitCode: 0,
				raw: JSON.stringify({ result: 'pass', summary: 'independent pass', findings: [] }),
			}),
		})
		const ready = await readyManagedPr({ ...args, auditAssessmentId: audit.assessment.id })
		expect(ready.draft).toBe(false)
		expect(f.state.draftWrites).toBe(1)
		f.state.pr.head = 'f'.repeat(40)
		const redrafted = await observeManagedPr({ store: f.store, provider: f.provider, pullRequestId: f.record.id })
		expect(redrafted.draft).toBe(true)
		expect(f.state.draftWrites).toBe(2)
	})

	describe('Change draft refusal and Slice creation phases', () => {
		async function* exercise() {
			const gateRun = await runCandidateGates({ ...f.args.gate, step: 'implement' }),
				gate = { ...f.args.gate, step: 'implement' as const, gateId: gateRun.gate.id }
			const record: PullRequestRecord = {
				...f.record,
				id: randomUUID(),
				number: '12',
				sliceId: null,
				sourceBranch: 'new-source',
				observedHead: f.prepared.candidate.sourceSha,
			}
			await expect(
				createManagedDraft({
					store: f.store,
					provider: f.provider,
					record,
					implementation: gate,
					title: 'test',
					body: 'body',
					requestId: randomUUID(),
				}),
			).rejects.toThrow(/Ship intent/)
			yield 'actual implementation Gate and missing Ship refusal'
			f.provider.createDraftPr = async () => {
				f.state.creates++
				return {
					...f.state.pr,
					number: 12,
					sourceBranch: record.sourceBranch,
					head: record.observedHead!,
					draft: true,
				}
			}
			const args = {
				store: f.store,
				provider: f.provider,
				record: { ...record, sliceId: '2' },
				implementation: gate,
				title: 'test',
				body: 'body',
				requestId: randomUUID(),
			}
			const stored = await createManagedDraft(args)
			expect(stored.draft).toBe(true)
			expect(await f.store.read(pullRequestSchema, stored.id)).toEqual(stored)
			await expect(createManagedDraft(args)).rejects.toThrow(/already recorded/)
			expect(f.state.creates).toBe(1)
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		beforeEach(async () => {
			const started = performance.now(),
				result = await phases.next()
			expect(result.done).toBe(false)
			expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
		})
		test('Change draft without explicit Ship refuses; Slice draft readback stored and never duplicated', async () => {
			expect((await phases.next()).done).toBe(true)
		})
	})

	test('stale base Gate cannot ready an otherwise current PR head', async () => {
		f.state.pr.head = f.prepared.candidate.sourceSha
		f.state.pr.base = 'f'.repeat(40)
		f.state.pr.draft = true
		await expect(
			readyManagedPr({
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
				gate: f.args.gate,
				requestId: randomUUID(),
			}),
		).rejects.toThrow(/stale base Gate/)
		expect(f.state.draftWrites).toBe(0)
	})
	test.each(['stale-revision', 'changed-scope', 'suspended'] as const)(
		'Change draft refuses %s Ship intent with no provider write',
		async (scenario) => {
			const gateRun = await runCandidateGates({ ...f.args.gate, step: 'implement' }),
				gate = { ...f.args.gate, step: 'implement' as const, gateId: gateRun.gate.id }
			const change = (await f.store.read(changeSchema, '1'))!,
				revision = (await f.store.read(revisionSchema, change.activeRevisionId!))!
			const scope = createRevisionSnapshot(
				change,
				(await f.store.list(sliceSchema)).filter((s) => s.changeId === change.id),
				revision,
			)
			const request = {
				id: randomUUID(),
				changeId: '1',
				revisionId: scenario === 'stale-revision' ? randomUUID() : revision.id,
				scope: scenario === 'changed-scope' ? { kind: 'wrong' } : scope,
				state: scenario === 'suspended' ? ('suspended' as const) : ('active' as const),
				createdAt: new Date().toISOString(),
				updatedAt: new Date().toISOString(),
			}
			await f.store.insertShippingRequest(request)
			await expect(
				createManagedDraft({
					store: f.store,
					provider: f.provider,
					record: {
						...f.record,
						id: randomUUID(),
						sliceId: null,
						sourceBranch: 'new-change',
						observedHead: f.prepared.candidate.sourceSha,
					},
					implementation: gate,
					title: 'change',
					body: 'body',
					requestId: randomUUID(),
					shippingRequestId: request.id,
				}),
			).rejects.toThrow(/current approved scope/)
			expect(f.state.creates).toBe(0)
		},
	)
	test('integration preparation refuses caller method differing from owning config before branch/store effects', async () => {
		const git = createRepoGit(f.root),
			before = await git.readRefInventory(),
			operations = (await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'operation-admitted')
		await expect(
			prepareIntegration({
				store: f.store,
				implementation: f.args.gate,
				operationId: randomUUID(),
				method: 'squash',
				destinationRef: 'refs/heads/main',
			}),
		).rejects.toThrow(/configured merge method/)
		expect(await git.readRefInventory()).toEqual(before)
		expect((await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'operation-admitted')).toEqual(
			operations,
		)
	})

	describe('independent Finding and exact generated reply', () => {
		let findingId: string
		beforeEach(async () => {
			const original = f.record
			f.record = {
				...original,
				sliceId: null,
				sourceBranch: f.prepared.operation.sourceRef!.slice('refs/heads/'.length),
				observedHead: f.prepared.candidate.sourceSha,
			}
			await f.store.appendReceiptAndTransition(
				pullRequestSchema,
				original.id,
				original,
				{
					id: randomUUID(),
					changeId: '1',
					operationId: null,
					kind: 'fixture-repair-pr-binding',
					sourceId: original.observedHead,
					baseId: original.observedBase,
					payload: {},
					createdAt: new Date().toISOString(),
				},
				() => f.record,
			)
			f.state.pr.sourceBranch = f.record.sourceBranch
			f.state.pr.head = f.record.observedHead!
			f.state.feedback = [
				{
					kind: 'thread',
					externalId: '89',
					author: 'same-account',
					actorType: 'User',
					content: 'scoped response',
					state: 'COMMENTED',
					createdAt: null,
					updatedAt: null,
					commit: null,
					path: null,
					line: null,
					replyTo: null,
				},
			]
			const feedback = await collectManagedFeedback({
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
			})
			const resource = (await f.store.list(resourceSchema)).find(
				(r) => r.operationId === f.prepared.operation.id && r.kind === 'worktree',
			)!
			const audit = await runReadOnlyAssessment({
				store: f.store,
				git: createRepoGit(f.root),
				changeId: '1',
				operationId: f.prepared.operation.id,
				candidateId: f.prepared.candidate.id,
				resourceId: resource.id,
				workspacePath: f.prepared.workspace,
				role: 'audit',
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'blocking',
						findings: [{ title: 'defect', detail: 'must verify', severity: 'issue', paths: ['README.md'] }],
					}),
				}),
			})
			findingId = (
				await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id })
			)[0]!.finding.id
			const review = await runReadOnlyAssessment({
				store: f.store,
				git: createRepoGit(f.root),
				changeId: '1',
				operationId: f.prepared.operation.id,
				candidateId: f.prepared.candidate.id,
				resourceId: resource.id,
				workspacePath: f.prepared.workspace,
				role: 'review',
				context: { kind: 'feedback', feedback: feedback.map((f) => ({ id: f.id, version: f.version })) },
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'triage',
						summary: 'exact feedback binding',
						dispositions: [{ findingId, disposition: 'unresolved', rationale: 'same defect' }],
						targetedVerification: [],
					}),
				}),
			})
			await bindManagedFeedbackFinding({
				store: f.store,
				feedbackId: feedback[0]!.id,
				version: feedback[0]!.version,
				findingId,
				assessmentId: review.assessment.id,
			})
		})
		test('exact generated comment excluded, same-account manual included; blocked Finding stays held after reply', async () => {
			const feedback = (await f.store.readHistory(feedbackSchema))[0]!
			f.provider.postReply = async (repo, pullRequest, body) => {
				f.state.replies++
				return { externalId: '88', body, repo, pullRequest }
			}
			f.provider.readReply = async () => ({
				externalId: '88',
				body: 'scoped response',
				repo: f.record.providerRepo,
				pullRequest: Number(f.record.number),
			})
			const args = {
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
				findingId,
				feedbackId: feedback.id,
				version: feedback.version,
				body: 'scoped response',
				requestId: randomUUID(),
			}
			const reply = await postManagedReply(args)
			expect(await postManagedReply(args)).toEqual(reply)
			expect(f.state.replies).toBe(1)
			f.state.feedback = ['88', '89'].map((id) => ({
				kind: 'thread',
				externalId: id,
				author: 'same-account',
				actorType: 'User',
				content: 'scoped response',
				state: 'COMMENTED',
				createdAt: null,
				updatedAt: null,
				commit: null,
				path: null,
				line: null,
				replyTo: null,
			}))
			const rows = await collectManagedFeedback({
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
			})
			expect(rows.map((r) => r.externalId)).toEqual(['89'])
			await disposeManagedFeedback({
				store: f.store,
				feedbackId: rows[0]!.id,
				version: rows[0]!.version,
				disposition: 'blocking',
				findingId,
				requestId: randomUUID(),
			})
			expect(
				await managedFeedbackHolds({ store: f.store, provider: f.provider, pullRequestId: f.record.id }),
			).toHaveLength(1)
		})
		test('reply cannot borrow feedback/Finding from another PR in the same Change', async () => {
			const feedback = (await f.store.readHistory(feedbackSchema))[0]!
			const other = { ...f.record, id: randomUUID(), number: '12' }
			await f.store.insertProjection(pullRequestSchema, other)
			f.provider.postReply = async (repo, pullRequest, body) => {
				f.state.replies++
				return { externalId: '88', body, repo, pullRequest }
			}
			f.provider.readReply = async () => ({
				externalId: '88',
				body: 'response',
				repo: other.providerRepo,
				pullRequest: Number(other.number),
			})
			const args = {
				store: f.store,
				provider: f.provider,
				pullRequestId: other.id,
				findingId,
				feedbackId: feedback.id,
				version: feedback.version,
				body: 'response',
				requestId: randomUUID(),
			}
			await expect(postManagedReply(args)).rejects.toThrow(/feedback.*PR/)
			expect(f.state.replies).toBe(0)
			expect(await f.store.read(receiptSchema, args.requestId)).toBeNull()
		})
		test.each([
			{ repo: 'fixture/project', pullRequest: 12 },
			{ repo: 'foreign/project', pullRequest: 11 },
		])('reply readback refuses wrong target $repo/$pullRequest even with matching ID and body', async (target) => {
			const feedback = (await f.store.readHistory(feedbackSchema))[0]!
			f.provider.postReply = async (_repo, _number, body) => {
				f.state.replies++
				return { externalId: '88', body, ...target }
			}
			f.provider.readReply = async () => ({ externalId: '88', body: 'response', ...target })
			const args = {
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
				findingId,
				feedbackId: feedback.id,
				version: feedback.version,
				body: 'response',
				requestId: randomUUID(),
			}
			await expect(postManagedReply(args)).rejects.toThrow(/readback mismatch/)
			await expect(postManagedReply(args)).rejects.toThrow(/outcome unknown/)
			expect(f.state.replies).toBe(1)
			expect((await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'pr-reply-posted')).toEqual([])
		})
		test('unrelated or changed feedback cannot borrow an independently admitted Finding', async () => {
			f.state.feedback[0]!.content = 'different feedback version'
			const rows = await collectManagedFeedback({
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
			})
			await expect(
				disposeManagedFeedback({
					store: f.store,
					feedbackId: rows[0]!.id,
					version: rows[0]!.version,
					disposition: 'blocking',
					findingId,
					requestId: randomUUID(),
				}),
			).rejects.toThrow(/Unrelated Finding/)
			expect(
				await managedFeedbackHolds({ store: f.store, provider: f.provider, pullRequestId: f.record.id }),
			).toHaveLength(1)
		})
		test('reply verifies GET target independently of successful POST and preserves unknown intent', async () => {
			const feedback = (await f.store.readHistory(feedbackSchema))[0]!
			f.provider.postReply = async (repo, pullRequest, body) => {
				f.state.replies++
				return { externalId: '88', body, repo, pullRequest }
			}
			f.provider.readReply = async () => ({
				externalId: '88',
				body: 'response',
				repo: f.record.providerRepo,
				pullRequest: 12,
			})
			const args = {
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
				findingId,
				feedbackId: feedback.id,
				version: feedback.version,
				body: 'response',
				requestId: randomUUID(),
			}
			await expect(postManagedReply(args)).rejects.toThrow(/readback mismatch/)
			await expect(postManagedReply(args)).rejects.toThrow(/outcome unknown/)
			expect(f.state.replies).toBe(1)
			expect((await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'pr-reply-posted')).toEqual([])
		})
		test('reply refuses changed current feedback even when historical review binding remains', async () => {
			const feedback = (await f.store.readHistory(feedbackSchema))[0]!
			f.state.feedback[0]!.content = 'edited before reply'
			const args = {
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
				findingId,
				feedbackId: feedback.id,
				version: feedback.version,
				body: 'response',
				requestId: randomUUID(),
			}
			await expect(postManagedReply(args)).rejects.toThrow(/no longer current/)
			expect(f.state.replies).toBe(0)
			expect(await f.store.read(receiptSchema, args.requestId)).toBeNull()
		})
		test('reply response loss remains unknown and is not blindly reposted or inferred from actor', async () => {
			const feedback = (await f.store.readHistory(feedbackSchema))[0]!
			f.provider.postReply = async () => {
				f.state.replies++
				throw new Error('reply response lost')
			}
			const args = {
				store: f.store,
				provider: f.provider,
				pullRequestId: f.record.id,
				findingId,
				feedbackId: feedback.id,
				version: feedback.version,
				body: 'response',
				requestId: randomUUID(),
			}
			await expect(postManagedReply(args)).rejects.toThrow(/response lost/)
			await expect(postManagedReply(args)).rejects.toThrow(/outcome unknown/)
			expect(f.state.replies).toBe(1)
		})
	})

	test('lost own response holds ambiguous attribution even when same actor merged; request not repeated', async () => {
		f.state.failResponse = true
		await expect(mergeProviderIntegration(f.args)).rejects.toThrow(/Response lost/)
		await expect(mergeProviderIntegration(f.args)).rejects.toThrow(/Own merge response unknown/)
		expect(f.state.merges).toBe(1)
		expect(
			(await f.store.readHistory(receiptSchema)).filter((r) => r.kind === 'provider-integration-recorded'),
		).toEqual([])
	})

	test('genuine external merge records bypass without duplicate merge or retroactive approval', async () => {
		f.state.pr = {
			...f.state.pr,
			state: 'merged',
			mergeCommit: f.assembly.commit.sha,
			mergedBy: 'external-human',
			base: f.assembly.commit.sha,
		}
		const result = await mergeProviderIntegration(f.args)
		expect(result.external).toBe(true)
		expect(result.receipt.payload.nativeApproval).toBe('bypassed')
		expect(result.acceptanceHeld).toBe(false)
		expect(f.state.merges).toBe(0)
	})

	test('same-tree base drift during merge holds human acceptance and retains original assembly approval identity', async () => {
		const git = createRepoGit(f.root)
		const base = await git.readCommit(f.assembly.base.sha)
		const advancedSha = (
			await exec('git', [
				'-C',
				f.root,
				'commit-tree',
				base.tree,
				'-p',
				base.sha,
				'-m',
				'same tree destination advance',
			])
		).stdout.trim()
		const advanced = await git.readCommit(advancedSha)
		// Fixture creates a real immutable merge with different first parent but
		// the exact approved tree. Source Gate remains at its original workspace.
		const landed = (
			await exec('git', [
				'-C',
				f.root,
				'commit-tree',
				f.prepared.candidate.treeSha,
				'-p',
				advanced.sha,
				'-p',
				f.assembly.source.sha,
				'-m',
				'provider raced merge',
			])
		).stdout.trim()

		f.provider.mergeExactPr = async () => {
			f.state.merges++
			f.state.pr = { ...f.state.pr, state: 'merged', mergeCommit: landed, mergedBy: 'same-account', base: landed }
			return { merged: true, sha: landed, message: 'merged' }
		}
		const result = await mergeProviderIntegration(f.args)
		expect(result.baseProven).toBe(false)
		expect(result.acceptanceHeld).toBe(true)
		expect(result.receipt.payload.approvedBase).toBe(f.assembly.base.sha)
	})

	test('provider-created landing absent locally is fetched and recorded exactly once without branch mutation', async () => {
		const git = createRepoGit(f.root),
			refs = await git.readRefInventory()
		await exec('git', ['-C', f.root, 'push', '-q', 'origin', `${f.assembly.commit.sha}:refs/heads/provider-input`])
		await exec('git', ['--git-dir', f.bare, 'config', 'user.name', 'Provider'])
		await exec('git', ['--git-dir', f.bare, 'config', 'user.email', 'provider@example.test'])
		const landed = (
			await exec('git', [
				'--git-dir',
				f.bare,
				'commit-tree',
				f.prepared.candidate.treeSha,
				'-p',
				f.assembly.base.sha,
				'-p',
				f.assembly.source.sha,
				'-m',
				'actual provider-only landing',
			])
		).stdout.trim()
		await exec('git', ['--git-dir', f.bare, 'update-ref', 'refs/heads/provider-landed', landed])
		await expect(git.readCommit(landed)).rejects.toThrow()
		const fresh = await runCandidateGates(f.args.gate)
		f.provider.mergeExactPr = async () => {
			f.state.merges++
			f.state.pr = { ...f.state.pr, state: 'merged', mergeCommit: landed, base: landed, mergedBy: 'provider' }
			return { merged: true, sha: landed, message: 'merged' }
		}
		const result = await mergeProviderIntegration({ ...f.args, gate: { ...f.args.gate, gateId: fresh.gate.id } })
		expect(result.landed).toBe(landed)
		expect(result.baseProven).toBe(true)
		expect((await git.readRefInventory()).filter((r) => !r.ref.includes('provider-input'))).toEqual(refs)
	})

	describe('exact landed verification and acceptance', () => {
		let landed: Awaited<ReturnType<typeof mergeProviderIntegration>>
		let observed: Awaited<ReturnType<typeof prepareLandedVerification>>
		let gate: Parameters<typeof acceptLandedIntegration>[0]['gate']
		beforeEach(async () => {
			const base = await createRepoGit(f.root).readCommit(f.assembly.base.sha)
			const drift = (
				await exec('git', ['-C', f.root, 'commit-tree', base.tree, '-p', base.sha, '-m', 'drift'])
			).stdout.trim()
			const commit = (
				await exec('git', [
					'-C',
					f.root,
					'commit-tree',
					f.prepared.candidate.treeSha,
					'-p',
					drift,
					'-p',
					f.assembly.source.sha,
					'-m',
					'raced landing',
				])
			).stdout.trim()
			f.provider.mergeExactPr = async () => {
				f.state.merges++
				f.state.pr = { ...f.state.pr, state: 'merged', mergeCommit: commit, base: commit, mergedBy: 'human' }
				return { merged: true, sha: commit, message: 'merged' }
			}
			landed = await mergeProviderIntegration(f.args)
		})
		beforeEach(async () => {
			observed = await prepareLandedVerification({
				store: f.store,
				integrationId: landed.receipt.id,
				operationId: randomUUID(),
			})
		})
		beforeEach(async () => {
			const verification = await runCandidateGates({
				store: f.store,
				projectRoot: f.root,
				workspace: observed.workspace,
				candidateId: observed.candidate.id,
				attemptId: observed.attemptId,
				step: 'post-merge',
			})
			gate = {
				store: f.store,
				projectRoot: f.root,
				workspace: observed.workspace,
				candidateId: observed.candidate.id,
				attemptId: observed.attemptId,
				step: 'post-merge',
				gateId: verification.gate.id,
			}
		})
		test('raced own landing needs fresh post-merge Gate and exact human landed Decision; rejection conflicts, no retroactive merge approval', async () => {
			await expect(
				acceptLandedIntegration({
					store: f.store,
					provider: f.provider,
					integrationId: landed.receipt.id,
					gate,
				}),
			).rejects.toThrow(/human landed-code acceptance/)
			const checkpoint = await displayLandedAcceptance({
				store: f.store,
				integrationId: landed.receipt.id,
				gateId: gate.gateId,
			})
			const decision = await decideLandedAcceptance({
				store: f.store,
				checkpointId: checkpoint.id,
				disposition: 'approved',
				decidedBy: 'human',
			})
			await expect(
				decideLandedAcceptance({
					store: f.store,
					checkpointId: checkpoint.id,
					disposition: 'rejected',
					decidedBy: 'human',
				}),
			).rejects.toThrow(/conflicts/)
			const accepted = await acceptLandedIntegration({
				store: f.store,
				provider: f.provider,
				integrationId: landed.receipt.id,
				gate,
				checkpointId: checkpoint.id,
				decisionId: decision.id,
			})
			expect(accepted.payload.landed).toBe(landed.landed)
			expect(f.state.merges).toBe(1)
		})
		test.each(['checks', 'reviews', 'feedback'] as const)(
			'external/native bypass cannot waive current landed %s holds',
			async (scenario) => {
				if (scenario === 'checks')
					f.provider.readRules = async () => ({
						queueRequired: false,
						requiredChecks: ['required'],
						requiredApprovals: 0,
					})
				if (scenario === 'reviews')
					f.provider.readRules = async () => ({
						queueRequired: false,
						requiredChecks: [],
						requiredApprovals: 1,
					})
				if (scenario === 'feedback')
					f.state.feedback = [
						{
							kind: 'thread',
							externalId: '99',
							author: 'human',
							actorType: 'User',
							content: 'untriaged',
							state: 'COMMENTED',
							createdAt: null,
							updatedAt: null,
							commit: null,
							path: null,
							line: null,
							replyTo: null,
						},
					]
				await expect(
					acceptLandedIntegration({
						store: f.store,
						provider: f.provider,
						integrationId: landed.receipt.id,
						gate,
					}),
				).rejects.toThrow()
				expect(
					(await f.store.readHistory(receiptSchema)).filter(
						(r) => r.kind === 'provider-integration-accepted',
					),
				).toEqual([])
			},
		)
		test('later destination advancement invalidates acceptance without changing recorded original merge provenance', async () => {
			const later = (
				await exec('git', [
					'-C',
					f.root,
					'commit-tree',
					observed.candidate.treeSha,
					'-p',
					landed.landed,
					'-m',
					'later destination',
				])
			).stdout.trim()
			f.state.pr.base = later
			await expect(
				acceptLandedIntegration({
					store: f.store,
					provider: f.provider,
					integrationId: landed.receipt.id,
					gate,
				}),
			).rejects.toThrow(/Destination advanced/)
			expect(await f.store.read(receiptSchema, landed.receipt.id)).toEqual(landed.receipt)
		})
		test('successful post-merge Gate cannot waive a later failed Gate or a rejected landed Decision', async () => {
			const checkpoint = await displayLandedAcceptance({
				store: f.store,
				integrationId: landed.receipt.id,
				gateId: gate.gateId,
			})
			const rejection = await decideLandedAcceptance({
				store: f.store,
				checkpointId: checkpoint.id,
				disposition: 'rejected',
				decidedBy: 'human',
			})
			await expect(
				acceptLandedIntegration({
					store: f.store,
					provider: f.provider,
					integrationId: landed.receipt.id,
					gate,
					checkpointId: checkpoint.id,
					decisionId: rejection.id,
				}),
			).rejects.toThrow(/human landed-code acceptance/)
		})
	})

	test('same-account manual/bot/empty formal review versions retained; processed unchanged version survives push', async () => {
		const item = (
			kind: DeliveryFeedback['kind'],
			externalId: string,
			state: string,
			content: string,
		): DeliveryFeedback => ({
			kind,
			externalId,
			author: 'same-account',
			actorType: kind === 'line' ? 'Bot' : 'User',
			content,
			state,
			createdAt: '2026-01-01T00:00:00Z',
			updatedAt: '2026-01-01T00:00:00Z',
			commit: f.assembly.source.sha,
			path: null,
			line: null,
			replyTo: null,
		})
		f.state.feedback = [
			item('line', '1', 'COMMENTED', 'bot comment'),
			item('review', '2', 'CHANGES_REQUESTED', ''),
			item('thread', '3', 'COMMENTED', 'manual same-account'),
		]
		const rows = await collectManagedFeedback({ store: f.store, provider: f.provider, pullRequestId: f.record.id })
		expect(rows).toHaveLength(3)
		expect(rows.find((r) => r.kind === 'review')!.content).toBe('')
		for (const row of rows)
			await disposeManagedFeedback({
				store: f.store,
				feedbackId: row.id,
				version: row.version,
				disposition: 'acknowledged',
				requestId: randomUUID(),
			})
		expect(
			await managedFeedbackHolds({ store: f.store, provider: f.provider, pullRequestId: f.record.id }),
		).toEqual([])
		f.state.pr.head = 'f'.repeat(40)
		expect(
			await collectManagedFeedback({ store: f.store, provider: f.provider, pullRequestId: f.record.id }),
		).toEqual(rows)
		f.state.feedback[2]!.content = 'edited manual comment'
		const changed = await collectManagedFeedback({
			store: f.store,
			provider: f.provider,
			pullRequestId: f.record.id,
		})
		expect(changed[2]!.version).not.toBe(rows[2]!.version)
		expect(
			await managedFeedbackHolds({ store: f.store, provider: f.provider, pullRequestId: f.record.id }),
		).toHaveLength(1)
		expect(await f.store.readHistory(feedbackSchema)).toHaveLength(4)
	})
})

test('provider merge refusal JSON admits null success SHA without manufacturing a merge', async () => {
	const provider = createGhDelivery(async () => ({
		ok: true,
		stdout: JSON.stringify({ merged: false, sha: null, message: 'Merge refused' }),
		stderr: '',
	}))
	expect(
		await provider.mergeExactPr('fixture/project', 11, '1111111111111111111111111111111111111111', 'merge'),
	).toEqual({
		merged: false,
		sha: null,
		message: 'Merge refused',
	})
})
