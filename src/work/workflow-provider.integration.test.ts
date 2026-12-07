import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { performance } from 'node:perf_hooks'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import { runChangeCreate } from '../commands/change-create.ts'
import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	candidateSchema,
	changeSchema,
	executionSchema,
	feedbackSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import type { DeliveryPr, GhDeliveryOps } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { assessWorkflowChange } from './change-assessment.ts'
import { listCurrentFindings } from './findings.ts'
import { runCandidateGates } from './gates.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { approveOperationCheckpoint } from './operations.ts'
import { createManagedDraft, observeManagedPr } from './pr-flow.ts'
import { runWorkflow } from './runner.ts'
import { createWorkflowRuntime } from './runtime.ts'
import { cancelShippingRequest, requestShipping } from './shipping.ts'
import { requestWorkflowAbort } from './workflow-abort.ts'
import { readWorkflowSliceAcceptance } from './workflow-acceptance.ts'
import { ensureWorkflowDraft, publishWorkflowSource, readyWorkflowDraft } from './workflow-draft.ts'
import { repairWorkflowFeedback } from './workflow-feedback-repair.ts'
import {
	acceptWorkflowSliceIntegration,
	prepareWorkflowIntegration,
	publishWorkflowHostIntegration,
	verifyWorkflowIntegration,
} from './workflow-integration.ts'
import { implementWorkflowSlice, type WorkflowPhaseRuntime } from './workflow-phases.ts'
import { publishWorkflowProviderIntegration } from './workflow-provider.ts'
import { shipWorkflowHostChange } from './workflow-shipment.ts'

let f: Awaited<ReturnType<typeof setupTestRepoWithBare>>,
	store: WorkflowStore,
	state: {
		pr: DeliveryPr | null
		prs: Map<number, DeliveryPr>
		creates: number
		merges: number
		drafts: boolean[]
		auditSawDraft: boolean
	},
	runtime: WorkflowPhaseRuntime
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		f = await setupTestRepoWithBare({ prefix: 'trowel-s9-provider-' })
		const repo = f
		let ownedStore: WorkflowStore | undefined
		lifetime.cleanup(async () => {
			if (ownedStore) await store.close()
			await repo.cleanup()
		})
		await mkdir(path.join(f.work, '.trowel'))
		await writeFile(
			path.join(f.work, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				work: { gate: ['exit 0'], audit: { slice: true, change: false } },
				ship: { pr: { slice: true, change: false }, review: { slice: false, change: false } },
			}),
		)
		store = ownedStore = await WorkflowStore.open({
			filePath: path.join(f.work, '.trowel/workflow.json'),
			projectRoot: f.work,
			projectId: f.work,
			initialize: true,
		})
		await runChangeCreate(
			{ projectRoot: f.work, store, git: createRepoGit(f.work), stdout: () => {} },
			JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Provider', body: 'Approved work' },
				slices: [{ title: 'Slice', body: 'Approved Slice', blockedBy: [], readyForAgent: true }],
			}),
		)
		state = { pr: null, prs: new Map(), creates: 0, merges: 0, drafts: [], auditSawDraft: false }
		const provider: GhDeliveryOps = {
			readPr: async (_repo, number) => {
				const pr = state.prs.get(number)!
				if (pr.state === 'open') {
					const git = createRepoGit(f.work),
						head = (await git.readRemoteBranch(pr.sourceBranch))!,
						base = (await git.readRemoteBranch(pr.destinationBranch))!
					if (pr.head !== head || pr.base !== base) {
						const tree = await git.readMergeTree(base, head)
						const merge = (
							await exec('git', [
								'-C',
								f.work,
								'commit-tree',
								tree,
								'-p',
								base,
								'-p',
								head,
								'-m',
								'provider refreshed test merge',
							])
						).stdout.trim()
						await exec('git', [
							'-C',
							f.work,
							'push',
							'-q',
							'origin',
							`${merge}:refs/heads/provider-test-${merge}`,
						])
						pr.head = head
						pr.base = base
						pr.mergeCommit = merge
						pr.updatedAt = new Date().toISOString()
					}
				}
				return structuredClone(pr)
			},
			createDraftPr: async (repo, args) => {
				state.creates++
				const git = createRepoGit(f.work),
					head = await git.readRemoteBranch(args.sourceBranch),
					base = await git.readRemoteBranch(args.destinationBranch)
				const tree = await git.readMergeTree(base!, head!)
				const merge = (
					await exec('git', [
						'-C',
						f.work,
						'commit-tree',
						tree,
						'-p',
						base!,
						'-p',
						head!,
						'-m',
						'provider test merge',
					])
				).stdout.trim()
				await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${merge}:refs/heads/provider-test-${merge}`])
				state.pr = {
					repo,
					number: 10 + state.creates,
					state: 'open',
					draft: true,
					head: head!,
					base: base!,
					sourceBranch: args.sourceBranch,
					destinationBranch: args.destinationBranch,
					sourceRepo: repo,
					destinationRepo: repo,
					mergeCommit: merge,
					mergedBy: null,
					updatedAt: new Date().toISOString(),
					url: 'https://example.test/pr/11',
					mergeable: true,
				}
				state.prs.set(state.pr.number, state.pr)
				return structuredClone(state.pr)
			},
			setPrDraft: async (_repo, number, draft) => {
				state.drafts.push(draft)
				const pr = state.prs.get(number)!
				pr.draft = draft
				state.pr = pr
				return structuredClone(pr)
			},
			readFeedback: async () => [],
			readRules: async () => ({ queueRequired: false, requiredChecks: [], requiredApprovals: 0 }),
			readChecks: async () => [],
			mergeExactPr: async (_repo, number, head) => {
				state.pr = state.prs.get(number)!
				state.merges++
				expect(head).toBe(state.pr!.head)
				const landed = state.pr!.mergeCommit!
				await exec('git', [
					'-C',
					f.work,
					'push',
					'-q',
					'origin',
					`${landed}:refs/heads/${state.pr!.destinationBranch}`,
				])
				state.pr = { ...state.pr!, state: 'merged', mergedBy: 'fixture-human', base: landed }
				state.prs.set(number, state.pr)
				return { merged: true, sha: landed, message: 'merged' }
			},
			postReply: async () => {
				throw new Error('Unexpected reply')
			},
			readReply: async () => {
				throw new Error('Unexpected reply')
			},
		}
		runtime = {
			store,
			provider,
			providerRepo: async () => 'fixture/project',
			commitCount: async () => 1,
			runRole: async (invocation) => {
				if (invocation.operation.kind === 'sliceImplement') state.auditSawDraft ||= state.pr?.draft === true
				return { exitCode: 0, raw: '{"result":"pass","summary":"Exact source inspected","findings":[]}' }
			},
			buildLaunch:
				() =>
				async ({ outputPath }) => {
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','implemented provider source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','implementation']);o.verdict='ready';o.notes='Committed source';fs.writeFileSync(p,JSON.stringify(o))",
							outputPath,
						],
						{ cwd: path.resolve(path.dirname(outputPath), '../../..'), stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				},
		}
	})
})
afterEach(() => lifetime.drain())
async function bounded<T>(name: string, fn: () => Promise<T>) {
	const start = performance.now(),
		result = await lifetime.run(fn)
	expect(performance.now() - start, `${name} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
	return result
}

function superviseCommonWorkflow(invoke: () => ReturnType<typeof createWorkflowRuntime>, mode: 'work' | 'ship') {
	let release: (() => void) | null,
		next: Promise<void>,
		reached: () => void,
		running: Promise<void>,
		complete: boolean
	beforeEach((context) => {
		complete = false
		release = null
		next = new Promise<void>((resolve) => {
			reached = resolve
		})
		const configured = invoke()
		running = lifetime.retain(
			runWorkflow(
				{
					...configured,
					step: async (action, owner) => {
						const started = performance.now(),
							result = await lifetime.run(() => configured.step(action, owner))
						expect(
							performance.now() - started,
							JSON.stringify({ mode, action, result }),
						).toBeLessThanOrEqual(5000)

						const continued = new Promise<void>((resolve) => {
							release = resolve
						})
						reached()
						if (!context.signal.aborted)
							await Promise.race([
								continued,
								new Promise<void>((resolve) =>
									context.signal.addEventListener('abort', () => resolve(), { once: true }),
								),
							])
						if (context.signal.aborted)
							throw new Error('Owned common fixture stopping after physical phase drainage.')
						return result
					},
				},
				{ mode, changeId: '1' },
			).finally(() => {
				complete = true
				reached()
			}),
		)
	})
	for (let phase = 0; phase < 48; phase++)
		beforeEach(async () => {
			if (complete) return
			if (release) {
				next = new Promise<void>((resolve) => {
					reached = resolve
				})
				const resume = release
				release = null
				resume()
			}
			await Promise.race([next, running])
		})
	return async () => {
		if (release) release()
		await running
		expect(complete).toBe(true)
	}
}

for (const slicePr of [true, false])
	describe(`real Slice PR ${slicePr} with independent Change shipment`, () => {
		let prepared: Awaited<ReturnType<typeof prepareWorkflowIntegration>>
		let draftCreationStarted: number
		beforeEach(async () => {
			const file = path.join(f.work, '.trowel/config.json'),
				config = JSON.parse(await readFile(file, 'utf8'))
			config.ship.pr.slice = slicePr
			if (expect.getState().currentTestName?.includes('Ship binds Work-created PR readiness'))
				config.work.audit.slice = false
			await writeFile(file, JSON.stringify(config))
		})
		beforeEach(async () => {
			expect(
				await bounded('implementation producer', () =>
					implementWorkflowSlice(
						runtime,
						{ kind: 'implement', changeId: '1', sliceIds: ['2'] },
						{ shippingRequest: null, stopped: () => false },
					),
				),
			).toMatchObject({ progress: true })
		})
		beforeEach(async () => {
			expect(
				await bounded('implementation Gate', async () =>
					implementWorkflowSlice(
						runtime,
						{
							kind: 'resume',
							changeId: '1',
							sliceIds: ['2'],
							operationId: (await store.list(operationSchema))[0]!.id,
						},
						{ shippingRequest: null, stopped: () => false },
					),
				),
			).toMatchObject({ progress: true })
		})
		for (const phase of [
			'source publication after Gate',
			'draft creation after source publication',
			'draft source observer',
		])
			beforeEach(async () => {
				if (!slicePr) return
				if (phase === 'source publication after Gate') draftCreationStarted = performance.now()
				expect(
					await bounded(phase, async () =>
						implementWorkflowSlice(
							runtime,
							{
								kind: 'resume',
								changeId: '1',
								sliceIds: ['2'],
								operationId: (await store.list(operationSchema))[0]!.id,
							},
							{ shippingRequest: null, stopped: () => false },
						),
					),
				).toMatchObject({ progress: true })
				if (phase === 'draft source observer')
					expect(
						performance.now() - draftCreationStarted,
						'draft creation aggregate exceeded original 5000ms',
					).toBeLessThanOrEqual(5000)
			})
		beforeEach(async () => {
			if (!slicePr) return
			expect(
				await bounded('drafted source audit', async () =>
					implementWorkflowSlice(
						runtime,
						{
							kind: 'resume',
							changeId: '1',
							sliceIds: ['2'],
							operationId: (await store.list(operationSchema))[0]!.id,
						},
						{ shippingRequest: null, stopped: () => false },
					),
				),
			).toMatchObject({ progress: true })
		})
		beforeEach(async () => {
			if (!slicePr || expect.getState().currentTestName?.includes('Ship binds Work-created PR readiness')) return
			expect(
				await bounded('drafted source readiness', async () =>
					implementWorkflowSlice(
						runtime,
						{
							kind: 'resume',
							changeId: '1',
							sliceIds: ['2'],
							operationId: (await store.list(operationSchema))[0]!.id,
						},
						{ shippingRequest: null, stopped: () => false },
					),
				),
			).toMatchObject({ progress: true })
		})
		beforeEach(async () => {
			if (expect.getState().currentTestName?.includes('Ship binds Work-created PR readiness')) return
			const proof = (await store.readHistory(receiptSchema)).find(
				(r) => r.kind === 'workflow-implementation-verified',
			)!
			prepared = await bounded('exact provider assembly', async () =>
				prepareWorkflowIntegration(runtime, (await store.read(operationSchema, proof.operationId!))!),
			)
		})
		beforeEach(async () => {
			if (!expect.getState().currentTestName?.includes('Ship binds Work-created PR readiness'))
				await bounded('assembled verification', () => verifyWorkflowIntegration(runtime, prepared))
		})

		if (slicePr)
			for (const entry of ['provider', 'workflow-draft'] as const)
				describe(`Ship binds Work-created PR readiness ${entry}`, () => {
					let shipping: Awaited<ReturnType<typeof requestShipping>>
					beforeEach(async () => {
						expect(await store.list(shippingRequestSchema)).toEqual([])
						shipping = await requestShipping({ store, changeId: '1' })
						const pr = (await store.list(pullRequestSchema))[0]!
						await runtime.provider!.setPrDraft(pr.providerRepo, Number(pr.number), true)
						await observeManagedPr({ store, provider: runtime.provider!, pullRequestId: pr.id })
						const proof = (await store.readHistory(receiptSchema)).find(
							(r) => r.kind === 'workflow-implementation-verified',
						)!
						expect(
							(await store.read(operationSchema, proof.operationId!))!.metadata.shippingRequestId,
						).toBeUndefined()
						expect(state.creates).toBe(1)
						expect(state.merges).toBe(0)
					})
					beforeEach(async () => {
						if (entry !== 'provider') return
						const proof = (await store.readHistory(receiptSchema)).find(
							(r) => r.kind === 'workflow-implementation-verified',
						)!
						prepared = await bounded('redrafted exact provider assembly', async () =>
							prepareWorkflowIntegration(
								runtime,
								(await store.read(operationSchema, proof.operationId!))!,
							),
						)
					})
					beforeEach(async () => {
						if (entry === 'provider')
							await bounded('redrafted assembly verification', () =>
								verifyWorkflowIntegration(runtime, prepared),
							)
					})
					test('active Ship readies the original Work-created PR without replacement', async () => {
						if (entry === 'provider')
							expect(
								(
									await bounded('active Work PR readiness', () =>
										publishWorkflowProviderIntegration(
											{
												...runtime,
												provider: runtime.provider!,
												providerRepo: 'fixture/project',
											},
											prepared,
											shipping,
										),
									)
								).progress,
							).toBe(true)
						else {
							const proof = (await store.readHistory(receiptSchema)).find(
								(r) => r.kind === 'workflow-implementation-verified',
							)!
							const resource = (await store.read(resourceSchema, String(proof.payload.resourceId)))!
							const gate = {
								store,
								projectRoot: f.work,
								workspace: resource.path,
								candidateId: String(proof.payload.candidateId),
								attemptId: String(proof.payload.attemptId),
								step: 'implement' as const,
							}
							const gateId = (await runCandidateGates(gate)).gate.id
							expect(
								await bounded('active workflow draft readiness', () =>
									readyWorkflowDraft(runtime, { ...gate, gateId }, undefined, shipping),
								),
							).toBeNull()
						}
						expect(state.creates).toBe(1)
						expect(state.drafts.at(-1)).toBe(false)
						if (entry === 'provider') expect(state.merges).toBe(0)
						const history = await store.readHistory(receiptSchema)
						const ready = history.filter((r) => r.kind === 'pr-ready-planned').at(-1)!
						expect(ready.payload.shippingRequestId).toBe(shipping.id)
						expect((await store.read(shippingRequestSchema, shipping.id))!.state).toBe('active')
					})
					if (entry === 'provider')
						describe('readiness and merge are distinct durable steps', () => {
							let readyPlanId: string, readyPlanIds: string[], readyReceiptIds: string[]
							beforeEach(async () => {
								await bounded('separate PR readiness', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										shipping,
									),
								)
								expect(state.creates).toBe(1)
								expect(state.merges).toBe(0)
								expect(state.pr!.draft).toBe(false)
								const history = await store.readHistory(receiptSchema)
								const plans = history.filter(
									(r) => r.kind === 'pr-ready-planned' && r.payload.shippingRequestId === shipping.id,
								)
								expect(plans).toHaveLength(1)
								readyPlanId = plans[0]!.id
								readyPlanIds = history.filter((r) => r.kind === 'pr-ready-planned').map((r) => r.id)
								readyReceiptIds = history.filter((r) => r.kind === 'pr-ready').map((r) => r.id)
								expect(plans[0]!.payload.shippingRequestId).toBe(shipping.id)
								expect(history.filter((r) => r.kind === 'provider-merge-planned')).toEqual([])
							})
							beforeEach(async () => {
								await store.close()
								store = await WorkflowStore.open({ ...store.identity })
								runtime = { ...runtime, store }
							})
							test('reopened next step merges the same ready PR once without repeating readiness', async () => {
								const result = await bounded('separate next PR merge', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										shipping,
									),
								)
								expect(result.progress).toBe(true)
								expect(state.creates).toBe(1)
								expect(state.merges).toBe(1)
								const history = await store.readHistory(receiptSchema)
								expect(history.filter((r) => r.kind === 'pr-ready-planned').map((r) => r.id)).toEqual(
									readyPlanIds,
								)
								expect(history.filter((r) => r.kind === 'pr-ready').map((r) => r.id)).toEqual(
									readyReceiptIds,
								)
								expect(history.find((r) => r.id === readyPlanId)!.payload.shippingRequestId).toBe(
									shipping.id,
								)
								expect(history.filter((r) => r.kind === 'provider-merge-planned')).toHaveLength(1)
								expect((await store.read(shippingRequestSchema, shipping.id))!.state).toBe('active')
							})
							test('cancellation between readiness and next merge leaves the original ready PR unmerged', async () => {
								await cancelShippingRequest({
									store,
									changeId: '1',
									requestId: shipping.id,
									controlId: randomUUID(),
								})
								const before = await readFile(store.identity.filePath)
								const result = await bounded('cancelled next PR merge', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										shipping,
									),
								)
								expect(result).toMatchObject({
									progress: false,
									reasons: ['Shipping cancelled or suspended; no provider dispatch.'],
								})
								expect(await readFile(store.identity.filePath)).toEqual(before)
								expect(state.creates).toBe(1)
								expect(state.merges).toBe(0)
								expect(state.pr!.draft).toBe(false)
								const history = await store.readHistory(receiptSchema)
								expect(history.filter((r) => r.kind === 'pr-ready-planned').map((r) => r.id)).toEqual(
									readyPlanIds,
								)
								expect(history.filter((r) => r.kind === 'provider-merge-planned')).toEqual([])
							})
						})
					test('separate Repo cancellation after readiness intent refuses provider effect and settles only exact refusal', async () => {
						const controls = await WorkflowStore.open({ ...store.identity })
						lifetime.cleanup(() => controls.close())
						const drafts = [...state.drafts],
							insert = store.insertImmutable.bind(store),
							spy = vi.spyOn(store, 'insertImmutable'),
							controlId = randomUUID()
						let planId = '',
							ownerId = ''
						spy.mockImplementation(async (schema, value) => {
							const saved = await insert(schema, value)
							if (schema === receiptSchema && (value as { kind?: string }).kind === 'pr-ready-planned') {
								const plan = saved as unknown as import('../storages/models.ts').ReceiptRecord
								planId = plan.id
								ownerId = plan.operationId!
								expect(
									(
										await cancelShippingRequest({
											store: controls,
											changeId: '1',
											requestId: shipping.id,
											controlId,
										})
									).state,
								).toBe('cancelling')
							}
							return saved
						})
						try {
							if (entry === 'provider')
								await expect(
									bounded('cancelled Work PR readiness', () =>
										publishWorkflowProviderIntegration(
											{
												...runtime,
												provider: runtime.provider!,
												providerRepo: 'fixture/project',
											},
											prepared,
											shipping,
										),
									),
								).rejects.toThrow(
									'Publication cancelled/stopped or changed before final effect dispatch.',
								)
							else {
								const proof = (await store.readHistory(receiptSchema)).find(
									(r) => r.kind === 'workflow-implementation-verified',
								)!
								const resource = (await store.read(resourceSchema, String(proof.payload.resourceId)))!
								const gateId = (
									await runCandidateGates({
										store,
										projectRoot: f.work,
										workspace: resource.path,
										candidateId: String(proof.payload.candidateId),
										attemptId: String(proof.payload.attemptId),
										step: 'implement',
									})
								).gate.id
								await expect(
									bounded('cancelled workflow draft readiness', () =>
										readyWorkflowDraft(
											runtime,
											{
												store,
												projectRoot: f.work,
												workspace: resource.path,
												candidateId: String(proof.payload.candidateId),
												attemptId: String(proof.payload.attemptId),
												step: 'implement',
												gateId,
											},
											proof.payload.auditAssessmentId
												? String(proof.payload.auditAssessmentId)
												: undefined,
											shipping,
										),
									),
								).rejects.toThrow(
									'Publication cancelled/stopped or changed before final effect dispatch.',
								)
							}
						} finally {
							spy.mockRestore()
						}
						expect(planId).not.toBe('')
						expect(state.drafts).toEqual(drafts)
						expect(state.creates).toBe(1)
						expect(state.merges).toBe(0)
						expect((await store.read(operationSchema, ownerId))!.desiredControl).toBe('stopping')
						const history = await store.readHistory(receiptSchema)
						expect(history.find((r) => r.id === planId)!.payload.shippingRequestId).toBe(shipping.id)
						expect(
							history.filter(
								(r) => r.kind === 'publication-effect-refused' && r.payload.planId === planId,
							),
						).toHaveLength(1)
						expect((await controls.read(shippingRequestSchema, shipping.id))!.state).toBe('cancelling')
						expect(
							(
								await cancelShippingRequest({
									store: controls,
									changeId: '1',
									requestId: shipping.id,
									controlId,
								})
							).state,
						).toBe('cancelled')
					})
				})

		if (slicePr)
			for (const blocking of [false, true])
				describe(`production feedback triage blocking ${blocking}`, () => {
					let calls: string[]
					beforeEach(async () => {
						calls = []
						runtime.provider!.readFeedback = async () => [
							{
								kind: 'thread',
								externalId: 'manual-comment-1',
								state: 'open',
								content: blocking ? 'Fix README' : 'Thanks',
								author: 'fixture-user',
								actorType: 'User',
								createdAt: '2026-11-30T17:00:00.000Z',
								updatedAt: '2026-11-30T17:00:00.000Z',
								commit: null,
								path: null,
								line: null,
								replyTo: null,
							},
						]
						runtime.runRole = async (invocation) => {
							calls.push(invocation.role)
							expect(invocation.assessmentContext.scope.kind).toBe(
								invocation.role === 'audit' ? 'feedback-audit' : 'feedback',
							)
							if (invocation.role === 'audit')
								return {
									exitCode: 0,
									raw: JSON.stringify(
										blocking
											? {
													result: 'findings',
													summary: 'Feedback verified against current source',
													findings: [
														{
															title: 'README defect',
															detail: 'Independent current-source confirmation',
															severity: 'issue',
															paths: ['README.md'],
														},
													],
												}
											: { result: 'pass', summary: 'Nonblocking exact feedback', findings: [] },
									),
								}
							return {
								exitCode: 0,
								raw: JSON.stringify({
									result: 'triage',
									summary: 'Exact current versions reviewed',
									feedbackDispositions: (invocation.assessmentContext.scope.kind === 'feedback'
										? invocation.assessmentContext.scope.feedback
										: []
									).map((f) => ({
										feedbackId: f.id,
										version: f.version,
										disposition: blocking ? 'blocking' : 'acknowledged',
										findingIds: invocation.findings.map((f) => f.id),
										rationale: 'Exact feedback inspected against host evidence',
									})),
									dispositions: invocation.findings.map((f) => ({
										findingId: f.id,
										disposition: 'unresolved',
										rationale: 'Correction still required',
									})),
									targetedVerification: [],
								}),
							}
						}
						expect(
							(
								await bounded('feedback observer', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										null,
									),
								)
							).progress,
						).toBe(true)
						const audited = await bounded('feedback Audit', () =>
							publishWorkflowProviderIntegration(
								{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
								prepared,
								null,
							),
						)
						expect(audited.progress).toBe(true)
						expect(calls).toEqual(['audit'])
						expect(state.merges).toBe(0)
					})
					if (!blocking)
						describe('exact feedback replay and explicit disposition refusals', () => {
							describe('Audit admitted but batch publication interrupted', () => {
								let auditCalls: number
								beforeEach(async () => {
									runtime.provider!.readFeedback = async () => [
										{
											kind: 'thread',
											externalId: 'manual-comment-2',
											state: 'open',
											content: 'Another nonblocking comment',
											author: 'fixture-user',
											actorType: 'User',
											createdAt: '2026-11-30T18:00:00.000Z',
											updatedAt: '2026-11-30T18:00:00.000Z',
											commit: null,
											path: null,
											line: null,
											replyTo: null,
										},
									]
									await bounded('new feedback observer', () =>
										publishWorkflowProviderIntegration(
											{
												...runtime,
												provider: runtime.provider!,
												providerRepo: 'fixture/project',
											},
											prepared,
											null,
										),
									)
								})
								beforeEach(async () => {
									const insert = store.insertImmutable.bind(store),
										spy = vi.spyOn(store, 'insertImmutable')
									spy.mockImplementation(async (schema, value) => {
										if (
											schema === receiptSchema &&
											(value as { kind?: string }).kind === 'workflow-feedback-audited'
										)
											throw new Error('batch response lost')
										return insert(schema, value)
									})
									try {
										await expect(
											publishWorkflowProviderIntegration(
												{
													...runtime,
													provider: runtime.provider!,
													providerRepo: 'fixture/project',
												},
												prepared,
												null,
											),
										).rejects.toThrow('batch response lost')
									} finally {
										spy.mockRestore()
									}
									auditCalls = calls.filter((c) => c === 'audit').length
								})
								beforeEach(async () => {
									await store.close()
									store = await WorkflowStore.open({
										filePath: path.join(f.work, '.trowel/workflow.json'),
										projectRoot: f.work,
										projectId: f.work,
									})
									runtime.store = store
								})
								test('admitted Audit survives batch-write loss and reopens without a duplicate role launch', async () => {
									expect(
										(
											await bounded('Audit batch replay', () =>
												publishWorkflowProviderIntegration(
													{
														...runtime,
														provider: runtime.provider!,
														providerRepo: 'fixture/project',
													},
													prepared,
													null,
												),
											)
										).progress,
									).toBe(true)
									expect(calls.filter((c) => c === 'audit')).toHaveLength(auditCalls)
									expect(
										(await store.readHistory(receiptSchema)).filter(
											(r) => r.kind === 'workflow-feedback-audited',
										),
									).toHaveLength(2)
								})
							})

							test('empty Review cannot acknowledge any feedback version or publish', async () => {
								runtime.runRole = async () => ({
									exitCode: 0,
									raw: '{"result":"triage","summary":"No explicit feedback disposition","dispositions":[],"targetedVerification":[]}',
								})
								const result = await bounded('empty feedback Review', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										null,
									),
								)
								expect(result).toMatchObject({ progress: false })
								expect(result.reasons.join(' ')).toContain('explicitly disposed')
								expect(
									(await store.readHistory(receiptSchema)).filter(
										(r) => r.kind === 'pr-feedback-disposed',
									),
								).toEqual([])
								expect(state.merges).toBe(0)
							})
						})
					if (blocking)
						describe('Ship cancellation binds correction of a Work-created Slice PR', () => {
							let ship: Awaited<ReturnType<typeof requestShipping>>,
								repair: Awaited<ReturnType<typeof store.list<typeof operationSchema>>>[number],
								controlId: string,
								planId: string
							beforeEach(async () => {
								ship = await requestShipping({ store, changeId: '1' })
								await bounded('Ship blocking feedback Review', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										ship,
									),
								)
								const request = (await store.readHistory(receiptSchema)).find(
									(r) => r.kind === 'workflow-feedback-correction-requested',
								)!
								repair = (await store.read(operationSchema, request.operationId!))!
								const original = (await store.read(
									operationSchema,
									String(request.payload.originalOperationId),
								))!
								expect(original.metadata.shippingRequestId).toBeUndefined()
								runtime.runRole = async (invocation) =>
									invocation.role === 'review'
										? {
												exitCode: 0,
												raw: JSON.stringify({
													result: 'triage',
													summary: 'Independently verified corrected source',
													dispositions: invocation.findings.map((f) => ({
														findingId: f.id,
														disposition: 'verified',
														rationale: 'Corrected README verified',
													})),
													targetedVerification: invocation.findings.map((f) => ({
														findingId: f.id,
														evidenceRefs: [],
														rationale: 'Host repair Gate',
													})),
												}),
											}
										: {
												exitCode: 0,
												raw: '{"result":"pass","summary":"Corrected source independently inspected","findings":[]}',
											}
								runtime.buildLaunch =
									() =>
									async ({ outputPath }) => {
										const child = spawnHarness(
											process.execPath,
											[
												'-e',
												"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','Ship feedback correction\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','repair exact feedback']);o.verdict='ready';o.notes='Exact correction committed';fs.writeFileSync(p,JSON.stringify(o))",
												outputPath,
											],
											{
												cwd: path.resolve(path.dirname(outputPath), '../../..'),
												stdio: ['pipe', 'pipe', 'pipe'],
											},
										)
										child.stdout?.resume()
										child.stderr?.resume()
										child.stdin?.end()
										return {
											child,
											waitForExit: waitForChildExit(child),
											closed: waitForChildClose(child),
										}
									}
							})
							beforeEach(async () => {
								expect(
									await bounded('Ship feedback correction producer', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
							})
							beforeEach(async () => {
								await store.close()
								store = await WorkflowStore.open({
									filePath: path.join(f.work, '.trowel/workflow.json'),
									projectRoot: f.work,
									projectId: f.work,
								})
								runtime.store = store
							})
							beforeEach(async () => {
								expect(
									await bounded('Ship feedback correction verification', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
								repair = (await store.read(operationSchema, repair.id))!
							})
							test('cancel after corrective intent stops its exact owner, prevents push and settles only after refusal readback', async () => {
								const originalPr = (await store.list(pullRequestSchema))[0]!,
									oldHead = await createRepoGit(f.work).readRemoteBranch(originalPr.sourceBranch)
								const controls = await WorkflowStore.open({ ...store.identity })
								lifetime.cleanup(() => controls.close())
								const insert = store.insertImmutable.bind(store),
									spy = vi.spyOn(store, 'insertImmutable')
								spy.mockImplementation(async (schema, value) => {
									const saved = await insert(schema, value)
									if (
										schema === receiptSchema &&
										(value as { kind?: string }).kind ===
											'workflow-feedback-source-publication-planned'
									) {
										planId = (value as { id: string }).id
										controlId = randomUUID()
										expect(
											(
												await cancelShippingRequest({
													store: controls,
													changeId: '1',
													requestId: ship.id,
													controlId,
												})
											).state,
										).toBe('cancelling')
									}
									return saved
								})
								try {
									await expect(
										bounded('cancelled corrective publication', () =>
											repairWorkflowFeedback(runtime, repair),
										),
									).rejects.toThrow(/cancelled|stopped/)
								} finally {
									spy.mockRestore()
								}
								expect(await createRepoGit(f.work).readRemoteBranch(originalPr.sourceBranch)).toBe(
									oldHead,
								)
								expect((await store.read(operationSchema, repair.id))!.desiredControl).toBe('stopping')
								expect((await store.read(operationSchema, repair.id))!.metadata.shippingRequestId).toBe(
									ship.id,
								)
								expect(state.creates).toBe(1)
								expect(state.merges).toBe(0)
								expect(await store.list(pullRequestSchema)).toEqual([originalPr])
								const history = await store.readHistory(receiptSchema)
								expect(
									history.find((r) => r.kind === 'workflow-feedback-correction-requested')!.payload
										.shippingRequestId,
								).toBe(ship.id)
								expect(history.find((r) => r.id === planId)!.payload.shippingRequestId).toBe(ship.id)
								expect(
									history.filter(
										(r) => r.kind === 'publication-effect-refused' && r.payload.planId === planId,
									),
								).toHaveLength(1)
								expect(
									(
										await cancelShippingRequest({
											store: controls,
											changeId: '1',
											requestId: ship.id,
											controlId,
										})
									).state,
								).toBe('cancelled')
							})
							test('lost corrective push response retains cancelling after reopen without retry or PR replacement', async () => {
								const originalPr = (await store.list(pullRequestSchema))[0]!,
									insert = store.insertImmutable.bind(store),
									spy = vi.spyOn(store, 'insertImmutable')
								spy.mockImplementation(async (schema, value) => {
									if (
										schema === receiptSchema &&
										(value as { kind?: string }).kind === 'workflow-feedback-source-published'
									)
										throw new Error('Corrective push response receipt lost')
									return insert(schema, value)
								})
								try {
									await expect(
										bounded('lost corrective publication response', () =>
											repairWorkflowFeedback(runtime, repair),
										),
									).rejects.toThrow('Corrective push response receipt lost')
								} finally {
									spy.mockRestore()
								}
								const controls = await WorkflowStore.open({ ...store.identity })
								lifetime.cleanup(() => controls.close())
								controlId = randomUUID()
								expect(
									(
										await cancelShippingRequest({
											store: controls,
											changeId: '1',
											requestId: ship.id,
											controlId,
										})
									).state,
								).toBe('cancelling')
								const head = await createRepoGit(f.work).readRemoteBranch(originalPr.sourceBranch)
								expect(head).not.toBe(originalPr.observedHead)
								await store.close()
								store = await WorkflowStore.open({
									filePath: path.join(f.work, '.trowel/workflow.json'),
									projectRoot: f.work,
									projectId: f.work,
								})
								runtime.store = store
								expect(
									(
										await bounded('held corrective publication replay', () =>
											repairWorkflowFeedback(runtime, repair),
										)
									).progress,
								).toBe(false)
								expect(await createRepoGit(f.work).readRemoteBranch(originalPr.sourceBranch)).toBe(head)
								expect(
									(
										await cancelShippingRequest({
											store: controls,
											changeId: '1',
											requestId: ship.id,
											controlId,
										})
									).state,
								).toBe('cancelling')
								expect(await store.list(pullRequestSchema)).toEqual([originalPr])
								expect(state.creates).toBe(1)
								expect(state.merges).toBe(0)
							})
						})

					if (blocking)
						describe('bounded feedback correction and retained original PR', () => {
							let repair: Awaited<ReturnType<typeof store.list<typeof operationSchema>>>[number]
							beforeEach(async () => {
								await bounded('blocking feedback Review', () =>
									publishWorkflowProviderIntegration(
										{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
										prepared,
										null,
									),
								)
								const request = (await store.readHistory(receiptSchema)).find(
									(r) => r.kind === 'workflow-feedback-correction-requested',
								)!
								repair = (await store.read(operationSchema, request.operationId!))!
								runtime.runRole = async (invocation) =>
									invocation.role === 'review'
										? {
												exitCode: 0,
												raw: JSON.stringify({
													result: 'triage',
													summary: 'Independently verified corrected source',
													dispositions: invocation.findings.map((f) => ({
														findingId: f.id,
														disposition: 'verified',
														rationale: 'Corrected README verified',
													})),
													targetedVerification: invocation.findings.map((f) => ({
														findingId: f.id,
														evidenceRefs: [],
														rationale: 'Host repair Gate',
													})),
												}),
											}
										: {
												exitCode: 0,
												raw: '{"result":"pass","summary":"Corrected source independently inspected","findings":[]}',
											}
								runtime.buildLaunch =
									() =>
									async ({ outputPath }) => {
										const child = spawnHarness(
											process.execPath,
											[
												'-e',
												"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','feedback correction verified\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','repair exact feedback']);o.verdict='ready';o.notes='Exact correction committed';fs.writeFileSync(p,JSON.stringify(o))",
												outputPath,
											],
											{
												cwd: path.resolve(path.dirname(outputPath), '../../..'),
												stdio: ['pipe', 'pipe', 'pipe'],
											},
										)
										child.stdout?.resume()
										child.stderr?.resume()
										child.stdin?.end()
										return {
											child,
											waitForExit: waitForChildExit(child),
											closed: waitForChildClose(child),
										}
									}
							})
							beforeEach(async () => {
								const result = await bounded('bounded original-Finding correction', () =>
									repairWorkflowFeedback(runtime, repair),
								)
								expect(result, JSON.stringify(result)).toMatchObject({ progress: true })
								expect(
									(await listCurrentFindings({ store, changeId: '1' })).map(
										(f) => f.finding.disposition,
									),
								).toEqual(['unresolved'])
								expect((await store.readOperationView(repair.id))!.failureEpisodes).toMatchObject([
									{ used: '1', open: true },
								])
								expect(state.merges).toBe(0)
							})
							beforeEach(async () => {
								await store.close()
								store = await WorkflowStore.open({
									filePath: path.join(f.work, '.trowel/workflow.json'),
									projectRoot: f.work,
									projectId: f.work,
								})
								runtime.store = store
							})

							beforeEach(async () => {
								expect(
									await bounded('independent original-Finding verification', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
							})
							beforeEach(async () => {
								repair = (await store.read(operationSchema, repair.id))!
								expect(
									await bounded('corrected PR publication', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
							})
							beforeEach(async () => {
								expect(
									await bounded('corrected source observer', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
							})
							beforeEach(async () => {
								expect(
									await bounded('corrected current observation verification', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
							})
							beforeEach(async () => {
								expect(
									await bounded('corrected current source readiness', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
							})
							beforeEach(async () => {
								expect(
									await bounded('corrected feedback assembly', () =>
										repairWorkflowFeedback(runtime, repair),
									),
								).toMatchObject({ progress: true })
								expect(
									(await listCurrentFindings({ store, changeId: '1' })).map(
										(f) => f.finding.disposition,
									),
								).toEqual(['verified'])
								expect((await store.readOperationView(repair.id))!.failureEpisodes).toMatchObject([
									{ used: '1', open: false },
								])
								expect(await store.list(pullRequestSchema)).toHaveLength(1)
								expect(state.creates).toBe(1)
								expect(state.merges).toBe(0)
								expect(
									(await store.readHistory(receiptSchema)).filter(
										(r) => r.kind === 'workflow-feedback-repair-complete',
									),
								).toHaveLength(1)
							})
							test('closed deferred rework reopens without repeating writer, Review or allowance', async () => {
								const rework = (await store.readOperationView(repair.id))!.failureEpisodes[0]!
								expect(rework.open).toBe(false)
								const beforeExecutions = (await store.list(executionSchema)).filter(
									(e) => e.operationId === repair.id && e.contextSnapshot.reworkPlanId,
								)
								expect(beforeExecutions).toHaveLength(1)
								await store.close()
								store = await WorkflowStore.open({
									filePath: path.join(f.work, '.trowel/workflow.json'),
									projectRoot: f.work,
									projectId: f.work,
								})
								runtime.store = store
								const before = await readFile(store.identity.filePath)
								const result = await bounded('closed deferred rework exact replay', () =>
									repairWorkflowFeedback(runtime, repair),
								)
								expect(result.progress).toBe(false)
								expect(await readFile(store.identity.filePath)).toEqual(before)
								expect((await store.readOperationView(repair.id))!.failureEpisodes).toEqual([rework])
							})
							beforeEach(async () => {
								expect(
									(
										await bounded('corrected provider assembly verification', () =>
											publishWorkflowProviderIntegration(
												{
													...runtime,
													provider: runtime.provider!,
													providerRepo: 'fixture/project',
												},
												prepared,
												null,
											),
										)
									).progress,
								).toBe(true)
							})
							test('exact corrected feedback gets new assembly, independent targeted proof and original PR with spent allowance preserved', async () => {
								expect(
									(
										await bounded('corrected original PR integration', () =>
											publishWorkflowProviderIntegration(
												{
													...runtime,
													provider: runtime.provider!,
													providerRepo: 'fixture/project',
												},
												prepared,
												null,
											),
										)
									).progress,
								).toBe(true)
								expect(state.merges).toBe(1)
							})
						})

					describe('exact batch reopened and independently reviewed', () => {
						beforeEach(async () => {
							await store.close()
							store = await WorkflowStore.open({
								filePath: path.join(f.work, '.trowel/workflow.json'),
								projectRoot: f.work,
								projectId: f.work,
							})
							runtime.store = store
							const reviewed = await bounded('feedback Review', () =>
								publishWorkflowProviderIntegration(
									{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
									prepared,
									null,
								),
							)
							expect(reviewed.progress).toBe(true)
							expect(calls).toEqual(['audit', 'review'])
							expect(state.merges).toBe(0)
						})
						test('production reopens exact batch, independently reviews and retains version disposition without repeated triage', async () => {
							expect(
								(await store.readHistory(receiptSchema)).filter(
									(r) => r.kind === 'pr-feedback-disposed',
								),
							).toHaveLength(1)
							expect(await store.readHistory(feedbackSchema)).toHaveLength(1)
							if (blocking) {
								expect(
									(await listCurrentFindings({ store, changeId: '1' })).map(
										(f) => f.finding.disposition,
									),
								).toEqual(['unresolved'])
								expect(
									(await store.readHistory(receiptSchema)).filter(
										(r) => r.kind === 'workflow-feedback-correction-requested',
									),
								).toHaveLength(1)
							}
						})
						if (!blocking)
							describe('nonblocking feedback permits fresh verified publication', () => {
								beforeEach(async () => {
									runtime.runRole = async () => ({
										exitCode: 0,
										raw: '{"result":"pass","summary":"Current source verified","findings":[]}',
									})
									expect(
										(
											await bounded('feedback current verification', () =>
												publishWorkflowProviderIntegration(
													{
														...runtime,
														provider: runtime.provider!,
														providerRepo: 'fixture/project',
													},
													prepared,
													null,
												),
											)
										).progress,
									).toBe(true)
									expect(state.merges).toBe(0)
									expect(
										(await store.readHistory(receiptSchema)).filter(
											(r) => r.kind === 'workflow-feedback-integration-selected',
										),
									).toHaveLength(0)
								})
								beforeEach(async () => {
									await store.close()
									store = await WorkflowStore.open({
										filePath: path.join(f.work, '.trowel/workflow.json'),
										projectRoot: f.work,
										projectId: f.work,
									})
									runtime.store = store
								})
								beforeEach(async () => {
									expect(
										(
											await bounded('feedback current reassembly', () =>
												publishWorkflowProviderIntegration(
													{
														...runtime,
														provider: runtime.provider!,
														providerRepo: 'fixture/project',
													},
													prepared,
													null,
												),
											)
										).progress,
									).toBe(true)
								})
								beforeEach(async () => {
									expect(
										(
											await bounded('nonblocking provider assembly verification', () =>
												publishWorkflowProviderIntegration(
													{
														...runtime,
														provider: runtime.provider!,
														providerRepo: 'fixture/project',
													},
													prepared,
													null,
												),
											)
										).progress,
									).toBe(true)
								})
								test('unchanged processed feedback publishes once without repeated Audit or Review', async () => {
									expect(
										(
											await bounded('unchanged feedback publication', () =>
												publishWorkflowProviderIntegration(
													{
														...runtime,
														provider: runtime.provider!,
														providerRepo: 'fixture/project',
													},
													prepared,
													null,
												),
											)
										).progress,
									).toBe(true)
									expect(calls).toEqual(['audit', 'review'])
									expect(state.merges).toBe(1)
								})
							})
					})
				})

		describe('recorded provider landing', () => {
			beforeEach(async () => {
				if (slicePr)
					expect(
						await bounded('provider landing', () =>
							publishWorkflowProviderIntegration(
								{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
								prepared,
								null,
							),
						),
					).toMatchObject({ progress: true })
				else {
					const published = await bounded('host Slice publication', () =>
						publishWorkflowHostIntegration(runtime, prepared),
					)
					await bounded('host Slice acceptance', () =>
						acceptWorkflowSliceIntegration(runtime, prepared, published.integration!),
					)
				}
			})
			beforeEach(async () => {
				if (!slicePr) return
				expect(
					await bounded('landed observer', () =>
						publishWorkflowProviderIntegration(
							{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
							prepared,
							null,
						),
					),
				).toMatchObject({ progress: true })
			})
			if (!slicePr)
				describe('common Ship handles feedback after Slice acceptance', () => {
					let changePrNumber: number, launches: number, shipping: Awaited<ReturnType<typeof requestShipping>>
					beforeEach(async () => {
						expect((await readChangeLifecycle(store, '1')).acceptedSliceIds).toEqual(['2'])
					})
					beforeEach(async () => {
						const file = path.join(f.work, '.trowel/config.json'),
							config = JSON.parse(await readFile(file, 'utf8'))
						config.ship.pr.change = true
						await writeFile(file, JSON.stringify(config))
						await bounded('initial assembled Change readiness', () => assessWorkflowChange(runtime, '1'))
						shipping = await requestShipping({ store, changeId: '1' })
						launches = 0
					})
					beforeEach(async () => {
						await bounded('initial Change draft', async () => shipWorkflowHostChange(runtime, shipping))
					})
					beforeEach(async () => {
						await bounded('initial Change draft observation', async () =>
							shipWorkflowHostChange(runtime, shipping),
						)
					})
					beforeEach(async () => {
						await bounded('initial Change draft verification', async () =>
							shipWorkflowHostChange(runtime, shipping),
						)
						changePrNumber = state.pr!.number
					})
					beforeEach(async () => {
						expect((await readChangeLifecycle(store, '1')).acceptedSliceIds).toEqual(['2'])
						runtime.provider!.readFeedback = async (_repo, number) =>
							number === changePrNumber
								? [
										{
											kind: 'thread',
											externalId: 'post-slice-feedback',
											author: 'human',
											actorType: 'User',
											state: 'open',
											content: 'Integrated README defect',
											createdAt: '2026-11-30T18:45:00.000Z',
											updatedAt: '2026-11-30T18:45:00.000Z',
											commit: null,
											path: 'README.md',
											line: null,
											replyTo: null,
										},
									]
								: []
						runtime.runRole = async (invocation) => {
							const feedback =
								invocation.assessmentContext.scope.kind === 'feedback'
									? invocation.assessmentContext.scope.feedback
									: []
							if (invocation.role === 'review')
								return {
									exitCode: 0,
									raw: JSON.stringify({
										result: 'triage',
										summary: 'Exact integrated defect independently reviewed',
										feedbackDispositions: feedback.map((f) => ({
											feedbackId: f.id,
											version: f.version,
											disposition: 'blocking',
											findingIds: invocation.findings.map((f) => f.id),
											rationale: 'Confirmed integrated defect',
										})),
										dispositions: invocation.findings.map((f) => ({
											findingId: f.id,
											disposition: launches ? 'verified' : 'unresolved',
											rationale: launches ? 'Corrected source inspected' : 'Needs correction',
										})),
										targetedVerification: launches
											? invocation.findings.map((f) => ({
													findingId: f.id,
													evidenceRefs: [],
													rationale: 'Exact independent repair Gate',
												}))
											: [],
									}),
								}
							return {
								exitCode: 0,
								raw: JSON.stringify(
									invocation.assessmentContext.scope.kind === 'feedback-audit'
										? {
												result: 'findings',
												summary: 'Current integrated defect',
												findings: [
													{
														title: 'Integrated README defect',
														detail: 'Confirmed after initial Slice acceptance',
														severity: 'issue',
														paths: ['README.md'],
													},
												],
											}
										: {
												result: 'pass',
												summary: 'Current corrected source inspected',
												findings: [],
											},
								),
							}
						}
						runtime.buildLaunch =
							() =>
							async ({ outputPath }) => {
								launches++
								const child = spawnHarness(
									process.execPath,
									[
										'-e',
										"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','integrated post acceptance feedback correction\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','repair integrated feedback']);o.verdict='ready';o.notes='Fresh Slice-policy repair';fs.writeFileSync(p,JSON.stringify(o))",
										outputPath,
									],
									{
										cwd: path.resolve(path.dirname(outputPath), '../../..'),
										stdio: ['pipe', 'pipe', 'pipe'],
									},
								)
								child.stdout?.resume()
								child.stderr?.resume()
								child.stdin?.end()
								return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
							}
					})
					const finished = superviseCommonWorkflow(
						() => createWorkflowRuntime(store, () => {}, runtime),
						'ship',
					)
					test('one common Ship resumes exact intent, repairs integrated feedback under Slice policy and preserves original merged PR', async () => {
						await finished()
						expect(launches).toBe(1)
						expect(
							(await listCurrentFindings({ store, changeId: '1' })).map((f) => f.finding.disposition),
						).toEqual(['verified'])
						expect(
							(await store.list(operationSchema)).filter((op) => op.metadata.integratedRepair),
						).not.toEqual([])
						expect(
							(await store.list(pullRequestSchema)).find((pr) => pr.number === String(changePrNumber))
								?.state,
						).toBe('merged')
						expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'done' })
					})
				})
			for (const changePr of [true, false])
				describe(`explicit Change PR ${changePr} shipment`, () => {
					let request: Awaited<ReturnType<typeof requestShipping>>
					beforeEach(async () => {
						if (!slicePr) return
						await bounded('Slice landed acceptance', () =>
							publishWorkflowProviderIntegration(
								{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
								prepared,
								null,
							),
						)
					})
					beforeEach(async () => {
						const file = path.join(f.work, '.trowel/config.json'),
							config = JSON.parse(await readFile(file, 'utf8'))
						config.ship.pr.change = changePr
						await writeFile(file, JSON.stringify(config))
						await bounded('Change readiness', () => assessWorkflowChange(runtime, '1'))
						request = await requestShipping({ store, changeId: '1' })
					})
					beforeEach(async () => {
						expect(
							await bounded('Change PR draft', () => shipWorkflowHostChange(runtime, request)),
						).toMatchObject({
							progress: true,
						})
					})
					beforeEach(async () => {
						if (!changePr) return
						expect(
							await bounded('drafted Change observation', () => shipWorkflowHostChange(runtime, request)),
						).toMatchObject({
							progress: true,
						})
					})
					beforeEach(async () => {
						if (!changePr) return
						expect(
							await bounded('drafted Change verification', () =>
								shipWorkflowHostChange(runtime, request),
							),
						).toMatchObject({
							progress: true,
						})
					})
					beforeEach(async () => {
						if (!changePr) return
						expect(
							await bounded('Change assembly', () => shipWorkflowHostChange(runtime, request)),
						).toMatchObject({
							progress: true,
						})
					})
					beforeEach(async () => {
						if (!changePr) return
						expect(
							await bounded('Change provider assembly verification', () =>
								shipWorkflowHostChange(runtime, request),
							),
						).toMatchObject({ progress: true })
						expect(state.merges).toBe(Number(slicePr))
					})
					beforeEach(async () => {
						if (!changePr) return
						expect(
							await bounded('Change PR merge', () => shipWorkflowHostChange(runtime, request)),
						).toMatchObject({
							progress: true,
						})
						expect(state.merges).toBe(slicePr ? 2 : 1)
					})
					beforeEach(async () => {
						await store.close()
						store = await WorkflowStore.open({
							filePath: path.join(f.work, '.trowel/workflow.json'),
							projectRoot: f.work,
							projectId: f.work,
						})
						runtime.store = store
						expect(await requestShipping({ store, changeId: '1' })).toEqual(request)
						if (changePr)
							expect(
								await bounded('Change landed observation', () =>
									shipWorkflowHostChange(runtime, request),
								),
							).toMatchObject({ progress: true })
					})
					test('independent PR policies complete exact Ship after reopen with no duplicate merge and original Slice PR preserved', async () => {
						const configured = createWorkflowRuntime(store, () => {}, runtime)
						expect(
							await bounded('resumed Target acceptance', () =>
								configured.step(
									{ kind: 'ship', changeId: '1', sliceIds: [] },
									{ shippingRequest: request, stopped: () => false },
								),
							),
						).toMatchObject({ progress: true })
						expect(state.merges).toBe(Number(slicePr) + Number(changePr))
						expect(state.creates).toBe(Number(slicePr) + Number(changePr))
						expect((await store.list(pullRequestSchema)).map((p) => p.sliceId).sort()).toEqual(
							[...(slicePr ? ['2'] : []), ...(changePr ? [null] : [])].sort(),
						)
						expect((await store.read(shippingRequestSchema, request.id))?.state).toBe('complete')
						expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'done' })
					})
				})
			if (slicePr)
				describe('landed postcheck prerequisite', () => {
					let result: Awaited<ReturnType<typeof publishWorkflowProviderIntegration>>
					beforeEach(async () => {
						expect(state.auditSawDraft).toBe(true)
						expect(state.creates).toBe(1)
						expect(state.drafts).toEqual([false])
						result = await bounded('landed postcheck', () =>
							publishWorkflowProviderIntegration(
								{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
								prepared,
								null,
							),
						)
					})
					test('draft precedes audit; readiness and landed Gate are separate; current Slice acceptance retains original PR', async () => {
						expect(result.progress).toBe(true)
						expect(result.integration?.kind).toBe('provider-integration-accepted')
						expect(state.merges).toBe(1)
						expect(
							(await store.readHistory(receiptSchema)).filter(
								(r) => r.kind === 'workflow-landed-verified',
							),
						).toHaveLength(1)
						await readWorkflowSliceAcceptance(
							store,
							(await store.readHistory(receiptSchema)).find(
								(r) => r.kind === 'workflow-slices-accepted',
							)!,
						)
						expect(await readChangeLifecycle(store, '1')).toMatchObject({
							state: 'ready-to-assess',
							acceptedSliceIds: ['2'],
						})
					})
				})
		})
		if (slicePr)
			describe('production common runner feedback correction', () => {
				let calls: string[], launches: number
				beforeEach(async () => {
					calls = []
					launches = 0
					runtime.provider!.readFeedback = async () => [
						{
							kind: 'thread',
							externalId: 'common-feedback-1',
							author: 'human',
							actorType: 'User',
							state: 'open',
							content: 'Correct README',
							createdAt: '2026-11-30T18:30:00.000Z',
							updatedAt: '2026-11-30T18:30:00.000Z',
							commit: null,
							path: 'README.md',
							line: null,
							replyTo: null,
						},
					]
					runtime.runRole = async (invocation) => {
						calls.push(invocation.role)
						const feedback =
							invocation.assessmentContext.scope.kind === 'feedback'
								? invocation.assessmentContext.scope.feedback
								: []
						if (invocation.role === 'review')
							return {
								exitCode: 0,
								raw: JSON.stringify({
									result: 'triage',
									summary: 'Exact source reviewed',
									feedbackDispositions: feedback.map((f) => ({
										feedbackId: f.id,
										version: f.version,
										disposition: 'blocking',
										findingIds: invocation.findings.map((f) => f.id),
										rationale: 'Confirmed defect needs correction',
									})),
									dispositions: invocation.findings.map((f) => ({
										findingId: f.id,
										disposition: launches ? 'verified' : 'unresolved',
										rationale: launches ? 'Correction verified' : 'Needs correction',
									})),
									targetedVerification: launches
										? invocation.findings.map((f) => ({
												findingId: f.id,
												evidenceRefs: [],
												rationale: 'Host targeted repair',
											}))
										: [],
								}),
							}
						return {
							exitCode: 0,
							raw: JSON.stringify(
								invocation.assessmentContext.scope.kind === 'feedback-audit'
									? {
											result: 'findings',
											summary: 'Confirmed exact defect',
											findings: [
												{
													title: 'README defect',
													detail: 'Host feedback confirmed in current source',
													severity: 'issue',
													paths: ['README.md'],
												},
											],
										}
									: { result: 'pass', summary: 'Corrected source inspected', findings: [] },
							),
						}
					}
					runtime.buildLaunch =
						() =>
						async ({ outputPath }) => {
							launches++
							const child = spawnHarness(
								process.execPath,
								[
									'-e',
									"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','common workflow feedback correction\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','repair common feedback']);o.verdict='ready';o.notes='Bounded correction';fs.writeFileSync(p,JSON.stringify(o))",
									outputPath,
								],
								{
									cwd: path.resolve(path.dirname(outputPath), '../../..'),
									stdio: ['pipe', 'pipe', 'pipe'],
								},
							)
							child.stdout?.resume()
							child.stderr?.resume()
							child.stdin?.end()
							return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
						}
				})
				const finished = superviseCommonWorkflow(() => createWorkflowRuntime(store, () => {}, runtime), 'work')
				test('common Work discovers feedback, triages, corrects and integrates original PR without manufacturing Ship', async () => {
					await finished()
					expect(launches).toBe(1)
					expect(state.creates).toBe(1)
					expect(state.merges).toBe(1)
					expect(calls).toContain('review')
					expect(
						(await listCurrentFindings({ store, changeId: '1' })).map((f) => f.finding.disposition),
					).toEqual(['verified'])
					expect(
						(await store.readHistory(receiptSchema)).filter(
							(r) => r.kind === 'workflow-feedback-repair-complete',
						),
					).toHaveLength(1)
					expect(await store.list(shippingRequestSchema)).toEqual([])
					expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'ready-to-ship' })
				})
			})
		if (slicePr)
			test('provider PR never replaces native approval; waits at exact checkpoint without merging', async () => {
				const file = path.join(f.work, '.trowel/config.json'),
					config = JSON.parse(await readFile(file, 'utf8'))
				config.ship.review.slice = true
				await writeFile(file, JSON.stringify(config))
				const result = await publishWorkflowProviderIntegration(
					{ ...runtime, provider: runtime.provider!, providerRepo: 'fixture/project' },
					prepared,
					null,
				)
				expect(result.progress).toBe(false)
				expect(result.reasons.join(' ')).toContain('native approval checkpoint')
				expect(state.merges).toBe(0)
				const checkpoint = (await store.readHistory(receiptSchema)).find(
					(r) => r.kind === 'operation-checkpoint',
				)!
				await approveOperationCheckpoint({
					store,
					changeId: '1',
					operationId: prepared.operation.id,
					checkpointId: checkpoint.id,
					decidedBy: 'fixture-user',
				})
				expect(
					(await store.read(operationSchema, prepared.operation.id))?.metadata.approvalCheckpoint,
				).toMatchObject({
					disposition: 'approved',
				})
				expect(await store.list(pullRequestSchema)).toHaveLength(1)
				expect(await store.list(candidateSchema)).not.toHaveLength(0)
			})
	})

for (const boundary of ['source-publication', 'draft-creation'] as const)
	describe(`final Ship cancellation ${boundary}`, () => {
		let operation: import('../storages/models.ts').OperationRecord,
			candidate: import('../storages/models.ts').CandidateRecord,
			gate: import('./gates.ts').GateRunRequest & { gateId: string },
			ship: Awaited<ReturnType<typeof requestShipping>>
		beforeEach(async () => {
			await bounded('cancellation source producer', () =>
				implementWorkflowSlice(
					runtime,
					{ kind: 'implement', changeId: '1', sliceIds: ['2'] },
					{ shippingRequest: null, stopped: () => false },
				),
			)
		})
		beforeEach(async () => {
			operation = (await store.list(operationSchema))[0]!
			candidate = (await store.list(candidateSchema))[0]!
			const producer = (await store.list(executionSchema)).find((e) => e.metadata.candidateId === candidate.id)!,
				resource = (await store.read(resourceSchema, String(producer.metadata.resourceId)))!
			ship = await requestShipping({ store, changeId: '1' })
			const context = {
				store,
				projectRoot: f.work,
				workspace: resource.path,
				candidateId: candidate.id,
				attemptId: String(producer.metadata.attemptId),
				step: 'implement' as const,
			}
			gate = { ...context, gateId: (await runCandidateGates(context)).gate.id }
		})
		beforeEach(async () => {
			if (boundary !== 'draft-creation') return
			await bounded('source publication prerequisite', () =>
				publishWorkflowSource({
					store,
					operation,
					candidate,
					gate,
					sourceBranch: operation.sourceRef!.slice('refs/heads/'.length),
					expectedRemote: operation.expectedSource,
					shippingRequestId: ship.id,
				}),
			)
			gate = { ...gate, gateId: (await runCandidateGates(gate)).gate.id }
		})
		if (boundary === 'source-publication')
			test('lost source-publication receipt preserves uncertainty despite advanced remote HEAD and never creates a PR', async () => {
				const sourceBranch = operation.sourceRef!.slice('refs/heads/'.length),
					insert = store.insertImmutable.bind(store),
					spy = vi.spyOn(store, 'insertImmutable')
				spy.mockImplementation(async (schema, value) => {
					if (schema === receiptSchema && (value as { kind?: string }).kind === 'publication-effect-response')
						throw new Error('Source publication response receipt lost')
					return insert(schema, value)
				})
				try {
					await expect(ensureWorkflowDraft(runtime, gate, ship.id)).rejects.toThrow(
						'Source publication response receipt lost',
					)
				} finally {
					spy.mockRestore()
				}
				expect(await createRepoGit(f.work).readRemoteBranch(sourceBranch)).toBe(candidate.sourceSha)
				const controlId = randomUUID()
				expect(
					(await cancelShippingRequest({ store, changeId: '1', requestId: ship.id, controlId })).state,
				).toBe('cancelling')
				await store.close()
				store = await WorkflowStore.open({
					filePath: path.join(f.work, '.trowel/workflow.json'),
					projectRoot: f.work,
					projectId: f.work,
				})
				runtime.store = store
				await expect(ensureWorkflowDraft(runtime, { ...gate, store }, ship.id)).rejects.toThrow()
				expect(state.creates).toBe(0)
				expect(await store.list(pullRequestSchema)).toEqual([])
				expect(
					(await cancelShippingRequest({ store, changeId: '1', requestId: ship.id, controlId })).state,
				).toBe('cancelling')
				const history = await store.readHistory(receiptSchema),
					plan = history.find((r) => r.kind === 'workflow-source-publication-planned')!
				expect(
					history.filter((r) => r.kind === 'publication-effect-uncertain' && r.payload.planId === plan.id),
				).toHaveLength(1)
			})

		if (boundary === 'draft-creation')
			test('admitted draft request permits concurrent Repo cancellation and Abort controls while provider response is pending', async () => {
				const create = runtime.provider!.createDraftPr,
					controlId = randomUUID(),
					abortId = randomUUID()
				let entered!: () => void, release!: () => void
				const pending = new Promise<void>((resolve) => {
						entered = resolve
					}),
					barrier = new Promise<void>((resolve) => {
						release = resolve
					})
				runtime.provider!.createDraftPr = async (...args) => {
					entered()
					await barrier
					return create(...args)
				}
				const draft = lifetime.retain(ensureWorkflowDraft(runtime, gate, ship.id))
				const outcome = draft.then(
					(value) => ({ value }),
					(error: unknown) => ({ error }),
				)
				await pending
				const controls = await WorkflowStore.open({ ...store.identity })
				lifetime.cleanup(() => controls.close())
				try {
					expect(
						(await cancelShippingRequest({ store: controls, changeId: '1', requestId: ship.id, controlId }))
							.state,
					).toBe('cancelling')
					expect((await controls.read(operationSchema, operation.id))!.desiredControl).toBe('stopping')
					await requestWorkflowAbort({ store: controls, changeId: '1', requestId: abortId })
					expect((await controls.read(changeSchema, '1'))!.closedAt).toBeNull()
				} finally {
					release()
				}
				const result = await outcome
				expect('value' in result).toBe(true)
				expect(state.creates).toBe(1)
				expect(
					(await cancelShippingRequest({ store: controls, changeId: '1', requestId: ship.id, controlId }))
						.state,
				).toBe('cancelled')
				const history = await controls.readHistory(receiptSchema)
				expect(
					history.filter((r) => r.kind === 'publication-effect-admitted' && r.operationId === operation.id),
				).toHaveLength(2)
				expect(history.filter((r) => r.kind === 'change-abort-requested').map((r) => r.id)).toEqual([abortId])
			})
		if (boundary === 'draft-creation')
			test('lost draft-creation response remains cancelling after reopen and never creates another PR', async () => {
				const create = runtime.provider!.createDraftPr,
					controlId = randomUUID()
				runtime.provider!.createDraftPr = async (...args) => {
					await create(...args)
					throw new Error('Draft create response lost')
				}
				const sourceBranch = operation.sourceRef!.slice('refs/heads/'.length),
					args = {
						store,
						provider: runtime.provider!,
						shippingRequestId: ship.id,
						requestId: randomUUID(),
						implementation: gate,
						title: 'Exact fixture',
						body: 'Approved scope',
						record: {
							id: randomUUID(),
							changeId: '1',
							sliceId: '2',
							providerRepo: 'fixture/project',
							number: '1',
							sourceBranch,
							destinationBranch: operation.destinationRef!.slice('refs/heads/'.length),
							observedHead: candidate.sourceSha,
							observedBase: candidate.baseSha,
							draft: true,
							state: 'open',
							updatedAt: new Date().toISOString(),
						},
					}
				await expect(createManagedDraft(args)).rejects.toThrow('Draft create response lost')
				expect(state.creates).toBe(1)
				expect(await store.list(pullRequestSchema)).toEqual([])
				expect(
					(await cancelShippingRequest({ store, changeId: '1', requestId: ship.id, controlId })).state,
				).toBe('cancelling')
				await store.close()
				store = await WorkflowStore.open({
					filePath: path.join(f.work, '.trowel/workflow.json'),
					projectRoot: f.work,
					projectId: f.work,
				})
				runtime.store = store
				await expect(createManagedDraft({ ...args, store })).rejects.toThrow()
				expect(state.creates).toBe(1)
				expect(
					(await cancelShippingRequest({ store, changeId: '1', requestId: ship.id, controlId })).state,
				).toBe('cancelling')
				expect(
					(await store.readHistory(receiptSchema)).filter(
						(r) => r.kind === 'publication-effect-uncertain' && r.payload.planId === args.requestId,
					),
				).toHaveLength(1)
			})

		test('cancellation after durable intent prevents final external dispatch and settles only exact refusal', async () => {
			const sourceBranch = operation.sourceRef!.slice('refs/heads/'.length),
				before = await createRepoGit(f.work).readRemoteBranch(sourceBranch)
			const insert = store.insertImmutable.bind(store),
				spy = vi.spyOn(store, 'insertImmutable'),
				controlId = randomUUID(),
				kind = boundary === 'source-publication' ? 'workflow-source-publication-planned' : 'pr-create-planned'
			spy.mockImplementation(async (schema, value) => {
				const saved = await insert(schema, value)
				if (schema === receiptSchema && (value as { kind?: string }).kind === kind)
					expect(
						(await cancelShippingRequest({ store, changeId: '1', requestId: ship.id, controlId })).state,
					).toBe('cancelling')
				return saved
			})
			try {
				const effect =
					boundary === 'source-publication'
						? ensureWorkflowDraft(runtime, gate, ship.id)
						: createManagedDraft({
								store,
								provider: runtime.provider!,
								shippingRequestId: ship.id,
								requestId: randomUUID(),
								implementation: gate,
								title: 'Exact fixture',
								body: 'Approved scope',
								record: {
									id: randomUUID(),
									changeId: '1',
									sliceId: '2',
									providerRepo: 'fixture/project',
									number: '1',
									sourceBranch,
									destinationBranch: operation.destinationRef!.slice('refs/heads/'.length),
									observedHead: candidate.sourceSha,
									observedBase: candidate.baseSha,
									draft: true,
									state: 'open',
									updatedAt: new Date().toISOString(),
								},
							})
				await expect(effect).rejects.toThrow(
					'Publication cancelled/stopped or changed before final effect dispatch.',
				)
			} finally {
				spy.mockRestore()
			}
			expect(state.creates).toBe(0)
			expect(state.merges).toBe(0)
			expect(await createRepoGit(f.work).readRemoteBranch(sourceBranch)).toBe(before)
			expect(await store.list(pullRequestSchema)).toEqual([])
			const plans = (await store.readHistory(receiptSchema)).filter((r) => r.kind === kind)
			expect(plans).toHaveLength(1)
			expect(
				(await store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'publication-effect-refused' && r.payload.planId === plans[0]!.id,
				),
			).toHaveLength(1)
			expect((await cancelShippingRequest({ store, changeId: '1', requestId: ship.id, controlId })).state).toBe(
				'cancelled',
			)
		})
	})
