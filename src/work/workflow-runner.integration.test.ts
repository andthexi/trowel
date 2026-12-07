import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { performance } from 'node:perf_hooks'
import { Writable } from 'node:stream'

import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import { runChangeCreate } from '../commands/change-create.ts'
import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	attemptSchema,
	candidateSchema,
	executionSchema,
	operationSchema,
	resourceSchema,
	pullRequestSchema,
	receiptSchema,
	shippingRequestSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import type { DeliveryPr } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { assessWorkflowChange } from './change-assessment.ts'
import { listCurrentFindings } from './findings.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { runIntegratedRepair } from './repairs.ts'
import { runWorkflow } from './runner.ts'
import { createWorkflowRuntime } from './runtime.ts'
import { cancelShippingRequest, requestShipping } from './shipping.ts'
import { requestWorkflowAbort } from './workflow-abort.ts'
import {
	acceptWorkflowSliceIntegration,
	prepareWorkflowIntegration,
	publishWorkflowHostIntegration,
	verifyWorkflowIntegration,
} from './workflow-integration.ts'
import { observeWorkflowCandidate } from './workflow-observer.ts'
import { implementWorkflowSlice, type WorkflowPhaseRuntime } from './workflow-phases.ts'
import { shipWorkflowHostChange } from './workflow-shipment.ts'

let f: Awaited<ReturnType<typeof setupTestRepoWithBare>>, store: WorkflowStore, launches: number, target: string | null
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		f = await setupTestRepoWithBare({ prefix: 'trowel-s9-runner-' })
		const repo = f
		let ownedStore: WorkflowStore | undefined
		lifetime.cleanup(async () => {
			if (ownedStore) await ownedStore.close()
			await repo.cleanup()
		})
		await mkdir(path.join(f.work, '.trowel'))
		await writeFile(
			path.join(f.work, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				work: { gate: ['exit 0'], audit: { slice: false, change: false } },
				ship: { pr: { slice: false, change: false }, review: { slice: false, change: false } },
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
				change: { title: 'Work', body: 'Approved work' },
				slices: [{ title: 'Slice', body: 'Approved Slice', blockedBy: [], readyForAgent: true }],
			}),
		)
		launches = 0
		target = await createRepoGit(f.work).readRemoteBranch('main')
	})
})
afterEach(() => lifetime.drain())

function runtime(): WorkflowPhaseRuntime {
	return {
		store,
		commitCount: async () => 0,
		runRole: async () => {
			throw new Error('disabled audit must not launch')
		},
		buildLaunch:
			() =>
			async ({ outputPath, writeOutput }) => {
				launches++
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Approved unchanged implementation';fs.writeFileSync(p,JSON.stringify(o));console.log('actual implementation output')",
						outputPath,
					],
					{ cwd: path.resolve(path.dirname(outputPath), '../../..'), stdio: ['pipe', 'pipe', 'pipe'] },
				)
				for (const stream of ['stdout', 'stderr'] as const)
					child[stream]?.pipe(
						new Writable({
							write(bytes, _encoding, callback) {
								void writeOutput(stream, bytes).then(
									() => process.nextTick(callback),
									(error) => process.nextTick(callback, error),
								)
							},
						}),
					)
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
			},
	}
}
async function bounded<T>(label: string, run: () => Promise<T>): Promise<T> {
	const start = performance.now(),
		result = await lifetime.run(run)
	expect(performance.now() - start, `${label} exceeded original 5000ms operation budget`).toBeLessThanOrEqual(5000)
	return result
}
const action = { kind: 'implement' as const, changeId: '1', sliceIds: ['2'] },
	context = { shippingRequest: null, stopped: () => false }

describe('common Work producer then verification', () => {
	beforeEach(async () => {
		const git = createRepoGit(f.work)
		const before = await store.readChangeView('1')
		expect(before?.slices[0]?.sliceBranch).toBeNull()
		await exec('git', ['-C', f.work, 'commit', '-q', '--allow-empty', '-m', 'fixture accepted Change advancement'])
		await exec('git', ['-C', f.work, 'push', '-q', 'origin', before!.change.changeBranch!])
		const freshBase = await git.readRemoteBranch(before!.change.changeBranch!)
		expect(freshBase).not.toBe(target)
		expect(await git.readRemoteBranch('main')).toBe(target)
		const result = await bounded('real implementation', () => implementWorkflowSlice(runtime(), action, context))
		expect(result).toEqual({ progress: true, reasons: [] })
		expect(launches).toBe(1)
		expect(await store.list(candidateSchema)).toHaveLength(1)
		expect(await store.list(shippingRequestSchema)).toEqual([])
		expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
		const view = await store.readChangeView('1')
		expect(view?.slices[0]?.sliceBranch).toBe('change-1/slice-2-slice')
		expect(await git.resolveRef('refs/heads/change-1/slice-2-slice')).toBe(freshBase)
		expect(await git.readRemoteBranch('change-1/slice-2-slice')).toBe(freshBase)
		expect(view?.operations).toHaveLength(1)
		expect(view?.operations[0]).toMatchObject({ expectedSource: freshBase, expectedBase: freshBase })
		expect(
			(await store.readHistory(receiptSchema)).filter((row) => row.kind === 'operation-admitted'),
		).toHaveLength(1)
	})
	test('common Work owner drives actual child, Repo Candidate and Gate but never shipping intent or Target publication', async () => {
		const operation = (await store.list(operationSchema))[0]!
		expect(
			await bounded('implementation Gate', () =>
				implementWorkflowSlice(runtime(), { ...action, kind: 'resume', operationId: operation.id }, context),
			),
		).toEqual({ progress: true, reasons: [] })
		expect(
			(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'workflow-implementation-verified'),
		).toHaveLength(1)
	})
})

for (const branchCreated of [false, true])
	describe(`observer durable intent with branch created ${branchCreated}`, () => {
		let original: Awaited<ReturnType<typeof store.list<typeof operationSchema>>>[number],
			candidate: Awaited<ReturnType<typeof store.list<typeof candidateSchema>>>[number],
			observerId: string
		beforeEach(async () => {
			await bounded('observer original producer', () => implementWorkflowSlice(runtime(), action, context))
			original = (await store.list(operationSchema))[0]!
			candidate = (await store.list(candidateSchema))[0]!
			observerId = randomUUID()
			await store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: '1',
				operationId: original.id,
				kind: 'workflow-observation-planned',
				sourceId: original.expectedSource,
				baseId: original.expectedBase,
				payload: {
					observerOperationId: observerId,
					originalCandidateId: candidate.id,
					reason: 'interrupted-admission',
				},
				createdAt: new Date().toISOString(),
			})
			if (branchCreated)
				await createRepoGit(f.work).createBranchRef(`trowel-observe-${observerId}`, candidate.sourceSha)
			await store.close()
			store = await WorkflowStore.open({
				filePath: path.join(f.work, '.trowel/workflow.json'),
				projectRoot: f.work,
				projectId: f.work,
			})
		})
		let observed: Awaited<ReturnType<typeof observeWorkflowCandidate>>
		beforeEach(async () => {
			observed = await bounded('observer replay', () =>
				observeWorkflowCandidate(store, original, candidate, 'interrupted-admission'),
			)
		})
		test('reopened exact intent admits one observer, preserves branch, and never relaunches completed producer', async () => {
			expect(observed.operation.id).toBe(observerId)
			expect(observed.candidate.sourceSha).toBe(candidate.sourceSha)
			const bytes = await readFile(store.identity.filePath)
			expect(
				(await observeWorkflowCandidate(store, original, candidate, 'interrupted-admission')).candidate.id,
			).toBe(observed.candidate.id)
			expect(await readFile(store.identity.filePath)).toEqual(bytes)
			expect((await store.list(operationSchema)).filter((op) => op.id === observerId)).toHaveLength(1)
			expect(
				(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'workflow-observation-planned'),
			).toHaveLength(1)
		})
	})

describe('common host publication and acceptance boundary', () => {
	let prepared: Awaited<ReturnType<typeof prepareWorkflowIntegration>>, sourceId: string, publicationId: string
	beforeEach(async () => {
		await bounded('boundary implementation', () => implementWorkflowSlice(runtime(), action, context))
		sourceId = (await store.list(operationSchema))[0]!.id
	})
	beforeEach(async () => {
		await bounded('boundary implementation verification', () =>
			implementWorkflowSlice(runtime(), { ...action, kind: 'resume', operationId: sourceId }, context),
		)
	})
	beforeEach(async () => {
		prepared = await bounded('boundary assembly', async () =>
			prepareWorkflowIntegration(runtime(), (await store.read(operationSchema, sourceId))!),
		)
	})
	beforeEach(async () => {
		await bounded('boundary assembly verification', () => verifyWorkflowIntegration(runtime(), prepared))
	})
	beforeEach(async () => {
		const configured = createWorkflowRuntime(store, () => {}, runtime())
		expect(
			await bounded('common host publication', () =>
				configured.step({ ...action, kind: 'resume', operationId: sourceId }, context),
			),
		).toMatchObject({ progress: true })
		const history = await store.readHistory(receiptSchema)
		const publications = history.filter(
			(r) => r.kind === 'integration-published' && r.operationId === prepared.operation.id,
		)
		expect(publications).toHaveLength(1)
		publicationId = publications[0]!.id
		expect(history.filter((r) => r.kind === 'workflow-slices-accepted')).toEqual([])
		expect((await readChangeLifecycle(store, '1')).acceptedSliceIds).toEqual([])
	})
	beforeEach(async () => {
		await store.close()
		store = await WorkflowStore.open({ ...store.identity })
	})
	test('reopened common acceptance consumes exact publication once without another writer or shipment', async () => {
		const configured = createWorkflowRuntime(store, () => {}, runtime())
		expect(
			await bounded('common host acceptance', () =>
				configured.step({ ...action, kind: 'resume', operationId: sourceId }, context),
			),
		).toMatchObject({ progress: true })
		const history = await store.readHistory(receiptSchema)
		expect(history.filter((r) => r.kind === 'integration-published').map((r) => r.id)).toEqual([publicationId])
		expect(history.filter((r) => r.kind === 'workflow-slices-accepted')).toHaveLength(1)
		expect((await readChangeLifecycle(store, '1')).acceptedSliceIds).toEqual(['2'])
		expect(launches).toBe(1)
		expect(await store.list(shippingRequestSchema)).toEqual([])
		expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
	})
	test('changed published workspace refuses fresh acceptance without another publication', async () => {
		const file = path.join(prepared.workspace, 'changed-after-publication.txt')
		await writeFile(file, 'Source added after publication\n')
		const before = await readFile(store.identity.filePath)
		const configured = createWorkflowRuntime(store, () => {}, runtime())
		await expect(
			bounded('changed common host acceptance', () =>
				configured.step({ ...action, kind: 'resume', operationId: sourceId }, context),
			),
		).rejects.toThrow(/source\/input\/transport changed/)
		expect(await readFile(store.identity.filePath)).toEqual(before)
		const history = await store.readHistory(receiptSchema)
		expect(history.filter((r) => r.kind === 'integration-published').map((r) => r.id)).toEqual([publicationId])
		expect(history.filter((r) => r.kind === 'workflow-slices-accepted')).toEqual([])
		expect(launches).toBe(1)
		expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
	})
})

describe('exact accumulated Slice integration and assembled Change readiness', () => {
	let prepared: Awaited<ReturnType<typeof prepareWorkflowIntegration>>
	beforeEach(async () => {
		await bounded('implementation prerequisite', () => implementWorkflowSlice(runtime(), action, context))
	})
	beforeEach(async () => {
		await bounded('verification prerequisite', async () =>
			implementWorkflowSlice(
				runtime(),
				{ ...action, kind: 'resume', operationId: (await store.list(operationSchema))[0]!.id },
				context,
			),
		)
	})
	beforeEach(async () => {
		prepared = await bounded('assembly prerequisite', async () =>
			prepareWorkflowIntegration(runtime(), (await store.list(operationSchema))[0]!),
		)
	})
	beforeEach(async () => {
		const published = await bounded('publication prerequisite', () =>
			publishWorkflowHostIntegration(runtime(), prepared),
		)
		if (!published.integration) throw new Error('Native publication prerequisite held')
		await bounded('acceptance prerequisite', () =>
			acceptWorkflowSliceIntegration(runtime(), prepared, published.integration!),
		)
	})
	describe('distinct assembled Change assessment', () => {
		beforeEach(async () => {
			expect(await readChangeLifecycle(store, '1')).toMatchObject({
				state: 'ready-to-assess',
				acceptedSliceIds: ['2'],
				actionableSliceIds: [],
			})
			const phases = { ...runtime(), deferObserverChecks: true }
			expect(await bounded('assembled Change observer', () => assessWorkflowChange(phases, '1'))).toMatchObject({
				progress: true,
			})
		})
		test('every Slice accepted is insufficient until distinct assembled Change Gate runs; Work never ships', async () => {
			expect(await readChangeLifecycle(store, '1')).toMatchObject({
				state: 'ready-to-assess',
				acceptedSliceIds: ['2'],
				actionableSliceIds: [],
			})
			const assessed = await bounded('assembled Change assessment', () => assessWorkflowChange(runtime(), '1'))
			expect(assessed.progress).toBe(true)
			expect(await readChangeLifecycle(store, '1')).toMatchObject({
				state: 'ready-to-ship',
				acceptedSliceIds: ['2'],
			})
			expect(await store.list(shippingRequestSchema)).toEqual([])
			expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
		})
	})

	for (const boundary of ['intent', 'ref', 'admitted'] as const)
		describe(`public Change assessment branch ${boundary} interruption`, () => {
			let operationId: string, assessmentHead: string, branch: string
			beforeEach(async () => {
				const session = store.withSession.bind(store),
					admit = store.admitOperation.bind(store)
				const spy =
					boundary !== 'ref'
						? vi.spyOn(store, 'withSession').mockImplementation(async (fn) => {
								const saved = await session(fn)
								if (
									boundary === 'intent'
										? (saved as { kind?: string })?.kind === 'operation-branch-planned'
										: (saved as { metadata?: { workflowAssessment?: boolean } })?.metadata
												?.workflowAssessment === true
								)
									throw new Error('Public branch boundary response lost')
								return saved
							})
						: vi.spyOn(store, 'admitOperation').mockImplementation(async (...params) => {
								if (params[0].metadata.workflowAssessment !== true) return admit(...params)
								throw new Error('Public branch boundary response lost')
							})
				try {
					await expect(
						bounded('interrupted assessment branch', () => assessWorkflowChange(runtime(), '1')),
					).rejects.toThrow('Public branch boundary response lost')
				} finally {
					spy.mockRestore()
				}
				const plans = (await store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'operation-branch-planned' && r.payload.purpose === 'change-assessment',
				)
				expect(plans).toHaveLength(1)
				operationId = plans[0]!.operationId!
				assessmentHead = plans[0]!.sourceId!
				branch = `trowel-change-assessment-${operationId}`
				expect(await createRepoGit(f.work).branchExists(branch)).toBe(boundary !== 'intent')
				expect((await store.list(executionSchema)).filter((e) => e.operationId === operationId)).toEqual([])
				await store.close()
				store = await WorkflowStore.open({
					filePath: path.join(f.work, '.trowel/workflow.json'),
					projectRoot: f.work,
					projectId: f.work,
				})
			})
			test('reopened public assessment uses recorded owner/ref and one real observer without shipment', async () => {
				expect(
					(await bounded('exact assessment branch replay', () => assessWorkflowChange(runtime(), '1')))
						.progress,
				).toBe(true)
				const plans = (await store.readHistory(receiptSchema)).filter(
					(r) => r.kind === 'operation-branch-planned' && r.payload.purpose === 'change-assessment',
				)
				expect(plans.map((r) => r.operationId)).toEqual([operationId])
				expect(
					(await store.list(operationSchema))
						.filter((op) => op.metadata.workflowAssessment === true)
						.map((op) => op.id),
				).toEqual([operationId])
				expect(
					(await store.list(executionSchema)).filter(
						(e) => e.operationId === operationId && e.harness.name === 'trowel-host-observer',
					),
				).toHaveLength(1)
				expect(await createRepoGit(f.work).resolveRef(`refs/heads/${branch}`)).toBe(assessmentHead)
				expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
				expect(await store.list(shippingRequestSchema)).toEqual([])
			})
		})
	for (const mode of ['work', 'ship'] as const)
		describe(`interrupted assembled Change observer ${mode} recovery`, () => {
			let operationId: string,
				attemptId: string,
				resourceId: string,
				requestId: string | undefined,
				observerLaunches: number
			let phaseRuntime: WorkflowPhaseRuntime
			beforeEach(async () => {
				observerLaunches = 0
				phaseRuntime = runtime()
				phaseRuntime.changeObserverLaunch = async ({ outputPath }) => {
					observerLaunches++
					const script =
						"process.on('SIGINT',()=>process.exit(0));console.log('observer-active');setInterval(()=>{},1000)"
					const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
						cwd: path.resolve(path.dirname(outputPath), '../../..'),
						stdio: ['pipe', 'pipe', 'pipe'],
					})
					child.stdout?.once('data', () => process.emit('SIGINT'))
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				}
				await bounded('actual common observer interruption', () =>
					runWorkflow(
						createWorkflowRuntime(store, () => {}, phaseRuntime),
						{ mode, changeId: '1' },
					),
				)
				const op = (await store.list(operationSchema)).find((o) => o.metadata.workflowAssessment === true)!
				operationId = op.id
				const execution = (await store.list(executionSchema)).find(
					(e) => e.operationId === op.id && e.harness.name === 'trowel-host-observer',
				)!
				attemptId = String(execution.metadata.attemptId)
				resourceId = String(execution.metadata.resourceId)
				expect(execution.outcome).toBe('interrupted')
				expect((await store.list(candidateSchema)).filter((c) => c.operationId === op.id)).toEqual([])
				expect((await store.read(resourceSchema, resourceId))?.metadata.claim).toMatchObject({
					phase: 'stopped',
					originalExitObserved: true,
					stdoutClosed: true,
					stderrClosed: true,
				})
				requestId = (await store.list(shippingRequestSchema))[0]?.id
				await store.close()
				store = await WorkflowStore.open({
					filePath: path.join(f.work, '.trowel/workflow.json'),
					projectRoot: f.work,
					projectId: f.work,
				})
				phaseRuntime.store = store
				phaseRuntime.changeObserverLaunch = async ({ outputPath }) => {
					observerLaunches++
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Resumed exact read-only observer';fs.writeFileSync(p,JSON.stringify(o))",
							outputPath,
						],
						{ cwd: path.resolve(path.dirname(outputPath), '../../..'), stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				}
			})
			beforeEach(async () => {
				const configured = createWorkflowRuntime(store, () => {}, phaseRuntime)
				await bounded('same common owner observer continuation', () =>
					runWorkflow(
						{
							...configured,
							step: async (action, owner) => {
								expect(action).toMatchObject({ kind: 'resume', operationId })
								const result = await configured.step(action, owner)
								expect(result.progress).toBe(true)
								process.emit('SIGINT')
								return result
							},
						},
						{ mode, changeId: '1', requestId },
					),
				)
			})
			beforeEach(async () => {
				expect(
					(await bounded('continued assembled checks', () => assessWorkflowChange(phaseRuntime, '1')))
						.progress,
				).toBe(true)
			})
			test('reopened Work/Ship continues same observer Attempt and resource without another intent or replacement writer', async () => {
				expect(observerLaunches).toBe(2)
				expect(
					(await store.list(attemptSchema)).filter((a) => a.operationId === operationId).map((a) => a.id),
				).toEqual([attemptId])
				expect((await store.read(operationSchema, operationId))?.attemptCount).toBe('1')
				const producers = (await store.list(executionSchema)).filter(
					(e) => e.operationId === operationId && e.harness.name === 'trowel-host-observer',
				)
				expect(producers).toHaveLength(2)
				expect(producers.map((e) => e.metadata.attemptId)).toEqual([attemptId, attemptId])
				expect(producers.map((e) => e.metadata.resourceId)).toEqual([resourceId, resourceId])
				expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'ready-to-ship' })
				expect((await store.list(shippingRequestSchema)).map((s) => s.id)).toEqual(
					mode === 'ship' ? [requestId] : [],
				)
				expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
			})
		})

	describe('explicit host shipment', () => {
		let request: Awaited<ReturnType<typeof requestShipping>>
		beforeEach(async () => {
			await bounded('Change assessment prerequisite', () => assessWorkflowChange(runtime(), '1'))
		})
		beforeEach(async () => {
			request = await bounded('explicit Ship intent', () => requestShipping({ store, changeId: '1' }))
		})
		beforeEach(async () => {
			expect(
				await bounded('Target assembly prerequisite', () => shipWorkflowHostChange(runtime(), request)),
			).toEqual({
				progress: true,
				reasons: [],
			})
		})
		test('explicit Ship verifies Target assembly and completes the durable request without a PR', async () => {
			expect(await bounded('verified host shipment', () => shipWorkflowHostChange(runtime(), request))).toEqual({
				progress: true,
				reasons: [],
			})
			expect((await store.read(shippingRequestSchema, request.id))?.state).toBe('complete')
			expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'done' })
		})
	})

	describe('Abort before integrated repair admission', () => {
		let controls: WorkflowStore,
			refs: Awaited<ReturnType<ReturnType<typeof createRepoGit>['readRefInventory']>>,
			attempts: number
		beforeEach(async () => {
			const file = path.join(f.work, '.trowel/config.json'),
				config = JSON.parse(await readFile(file, 'utf8'))
			config.work.audit.change = true
			await writeFile(file, JSON.stringify(config))
			controls = await WorkflowStore.open(store.identity)
			lifetime.cleanup(() => controls.close())
		})
		beforeEach(async () => {
			const admit = store.admitOperation.bind(store),
				spy = vi.spyOn(store, 'admitOperation')
			spy.mockImplementation(async (operation, receipt) => {
				if (operation.metadata.integratedRepair === true) {
					refs = await createRepoGit(f.work).readRefInventory()
					attempts = (await store.list(attemptSchema)).length
					await requestWorkflowAbort({ store: controls, changeId: '1', requestId: randomUUID() })
				}
				return admit(operation, receipt)
			})
			const phases = {
				...runtime(),
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'Exact integrated defect',
						findings: [
							{
								title: 'Repair README',
								detail: 'Current integrated source needs correction',
								severity: 'issue',
								paths: ['README.md'],
							},
						],
					}),
				}),
			}
			try {
				await expect(
					bounded('Abort at integrated repair reservation', () => assessWorkflowChange(phases, '1')),
				).rejects.toThrow(/Abort requested/)
			} finally {
				spy.mockRestore()
			}
		})
		test('ordinary Abort leaves Finding but no repair Operation, branch or child', async () => {
			expect(
				(await store.list(operationSchema)).filter((op) => op.metadata.integratedRepair === true),
			).toHaveLength(0)
			expect(await createRepoGit(f.work).readRefInventory()).toEqual(refs)
			expect(await store.list(attemptSchema)).toHaveLength(attempts)
			expect((await listCurrentFindings({ store, changeId: '1' })).map((f) => f.finding.disposition)).toEqual([
				'unresolved',
			])
			expect((await store.readChangeView('1'))!.change.closedAt).toBeNull()
			expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
		})
	})
	describe('Ship-triggered integrated repair cancellation', () => {
		let request: Awaited<ReturnType<typeof requestShipping>>, repairId: string, phases: WorkflowPhaseRuntime
		beforeEach(async () => {
			const file = path.join(f.work, '.trowel/config.json'),
				config = JSON.parse(await readFile(file, 'utf8'))
			config.work.audit.change = true
			await writeFile(file, JSON.stringify(config))
			request = await requestShipping({ store, changeId: '1' })
			phases = {
				...runtime(),
				runRole: async () => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'Current integrated defect',
						findings: [
							{
								title: 'Repair README',
								detail: 'Exact integrated content requires correction',
								severity: 'issue',
								paths: ['README.md'],
							},
						],
					}),
				}),
			}
		})
		beforeEach(async () => {
			const configured = createWorkflowRuntime(store, () => {}, phases)
			await bounded('Ship defect observer', () =>
				configured.step(
					{ kind: 'ship', changeId: '1', sliceIds: [] },
					{ ...context, shippingRequest: request },
				),
			)
			expect((await store.list(operationSchema)).filter((op) => op.metadata.integratedRepair)).toEqual([])
		})
		beforeEach(async () => {
			const configured = createWorkflowRuntime(store, () => {}, phases)
			await bounded('Ship defect assessment', () =>
				configured.step(
					{ kind: 'ship', changeId: '1', sliceIds: [] },
					{ ...context, shippingRequest: request },
				),
			)
			repairId = (await store.list(operationSchema)).find((op) => op.metadata.integratedRepair)!.id
		})
		test('exact request cancellation stops active repair child and preserves incomplete work', async () => {
			let ready!: () => void,
				active = false
			const started = new Promise<void>((resolve) => {
				ready = resolve
			})
			phases.buildLaunch =
				() =>
				async ({ outputPath }) => {
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"process.on('SIGINT',()=>process.exit(0));console.log('repair');setInterval(()=>{},1000)",
							outputPath,
						],
						{ cwd: path.resolve(path.dirname(outputPath), '../../..'), stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					active = true
					const closed = waitForChildClose(child).then(() => {
						active = false
					})
					ready()
					return { child, waitForExit: waitForChildExit(child), closed }
				}
			const repair = (await store.read(operationSchema, repairId))!
			expect(repair.metadata.shippingRequestId).toBe(request.id)
			const running = lifetime.retain(runIntegratedRepair(phases, repair))
			await Promise.race([
				started,
				running.then(() => {
					throw new Error('Repair never launched')
				}),
			])
			await cancelShippingRequest({ store, changeId: '1', requestId: request.id, controlId: randomUUID() })
			await bounded('cancelled repair drainage', () => running)
			expect(active).toBe(false)
			expect((await store.read(operationSchema, repairId))?.desiredControl).toBe('stopping')
			expect((await store.read(shippingRequestSchema, request.id))?.state).toBe('cancelled')
			expect((await store.readChangeView('1'))!.change.closedAt).toBeNull()
			expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
		})
	})

	describe('integrated defect repair', () => {
		let phases: WorkflowPhaseRuntime, repairId: string, originalHead: string
		let defectAssessmentStarted: number
		beforeEach(async () => {
			const file = path.join(f.work, '.trowel/config.json'),
				config = JSON.parse(await readFile(file, 'utf8'))
			config.work.gate = ['exit 0']
			config.work.audit.change = true
			await writeFile(file, JSON.stringify(config))
			phases = {
				...runtime(),
				runRole: async (invocation) => {
					if (invocation.role === 'review')
						return {
							exitCode: 0,
							raw: JSON.stringify({
								result: 'triage',
								summary: 'Inspected correction',
								dispositions: invocation.findings.map((f) => ({
									findingId: f.id,
									disposition: 'verified',
									rationale: 'Corrected',
								})),
								targetedVerification: invocation.findings.map((f) => ({
									findingId: f.id,
									evidenceRefs: [],
									rationale: 'Repair Gate',
								})),
							}),
						}
					return {
						exitCode: 0,
						raw: JSON.stringify({
							result: 'findings',
							summary: 'Integrated defect',
							findings: [
								{
									title: 'Correct README',
									detail: 'Integrated content needs correction',
									severity: 'issue',
									paths: ['README.md'],
								},
							],
						}),
					}
				},
			}
			originalHead = (await createRepoGit(f.work).readRemoteBranch(
				(await store.readChangeView('1'))!.change.changeBranch!,
			))!
		})
		beforeEach(async () => {
			const configured = createWorkflowRuntime(store, () => {}, phases)
			defectAssessmentStarted = performance.now()
			expect(
				await bounded('integrated defect observer', () =>
					configured.step({ kind: 'assess-change', changeId: '1', sliceIds: [] }, context),
				),
			).toMatchObject({ progress: true })
			expect((await store.list(operationSchema)).filter((op) => op.metadata.integratedRepair)).toEqual([])
		})
		beforeEach(async () => {
			const configured = createWorkflowRuntime(store, () => {}, phases)
			expect(
				await bounded('integrated defect assessment', () =>
					configured.step({ kind: 'assess-change', changeId: '1', sliceIds: [] }, context),
				),
			).toMatchObject({ progress: true })
			expect(
				performance.now() - defectAssessmentStarted,
				'integrated defect assessment aggregate exceeded original 5000ms',
			).toBeLessThanOrEqual(5000)
			repairId = (await store.list(operationSchema)).find((op) => op.metadata.integratedRepair === true)!.id
			phases.buildLaunch =
				() =>
				async ({ outputPath }) => {
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','independently verified integrated correction\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','repair integrated defect']);o.verdict='ready';o.notes='Correction committed';fs.writeFileSync(p,JSON.stringify(o))",
							outputPath,
						],
						{ cwd: path.resolve(path.dirname(outputPath), '../../..'), stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				}
		})
		beforeEach(async () => {
			expect(
				await bounded('fresh repair writer', async () =>
					runIntegratedRepair(phases, (await store.read(operationSchema, repairId))!),
				),
			).toMatchObject({ progress: true })
		})
		describe('repair integration and reassessment', () => {
			beforeEach(async () => {
				expect(
					await bounded('targeted repair prerequisite', async () =>
						runIntegratedRepair(phases, (await store.read(operationSchema, repairId))!),
					),
				).toMatchObject({ progress: true })
			})
			let repaired: Awaited<ReturnType<typeof prepareWorkflowIntegration>>
			let publishedRepair: Awaited<ReturnType<typeof publishWorkflowHostIntegration>>
			beforeEach(async () => {
				repaired = await bounded('repair assembly', async () =>
					prepareWorkflowIntegration(phases, (await store.read(operationSchema, repairId))!),
				)
			})
			beforeEach(async () => {
				publishedRepair = await bounded('repair integration', () =>
					publishWorkflowHostIntegration(phases, repaired),
				)
			})
			beforeEach(async () => {
				await bounded('repair acceptance', () =>
					acceptWorkflowSliceIntegration(phases, repaired, publishedRepair.integration!),
				)
			})
			beforeEach(async () => {
				expect(
					(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'workflow-slices-accepted'),
				).toHaveLength(2)
				expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'ready-to-assess' })
				phases.runRole = async () => ({
					exitCode: 0,
					raw: '{"result":"pass","summary":"Corrected Change verified","findings":[]}',
				})
				expect(
					await bounded('fresh corrected Change assessment', () => assessWorkflowChange(phases, '1')),
				).toMatchObject({
					progress: true,
				})
			})
			test('accepted repair preserves earlier integration and requires a fresh assembled Change assessment before Ship', async () => {
				expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'ready-to-ship' })
				expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
			})
		})
		describe('scoped repair PR', () => {
			let pr: DeliveryPr | null
			beforeEach(async () => {
				pr = null
				const file = path.join(f.work, '.trowel/config.json'),
					config = JSON.parse(await readFile(file, 'utf8'))
				config.ship.pr.slice = true
				await writeFile(file, JSON.stringify(config))
				phases.providerRepo = async () => 'fixture/project'
				phases.provider = {
					readPr: async () => structuredClone(pr!),
					createDraftPr: async (repo, args) => {
						pr = {
							repo,
							number: 12,
							state: 'open',
							draft: true,
							head: (await createRepoGit(f.work).readRemoteBranch(args.sourceBranch))!,
							base: (await createRepoGit(f.work).readRemoteBranch(args.destinationBranch))!,
							sourceBranch: args.sourceBranch,
							destinationBranch: args.destinationBranch,
							sourceRepo: repo,
							destinationRepo: repo,
							mergeCommit: null,
							mergedBy: null,
							mergeable: true,
							updatedAt: new Date().toISOString(),
							url: 'https://example.test/pr/12',
						}
						return structuredClone(pr)
					},
					setPrDraft: async (_repo, _number, draft) => {
						pr!.draft = draft
						return structuredClone(pr!)
					},
					readFeedback: async () => [],
					readRules: async () => ({ queueRequired: false, requiredChecks: [], requiredApprovals: 0 }),
					readChecks: async () => [],
					mergeExactPr: async () => {
						throw new Error('No premature repair merge')
					},
					postReply: async () => {
						throw new Error('No reply')
					},
					readReply: async () => {
						throw new Error('No reply')
					},
				}
			})
			beforeEach(async () => {
				expect(
					await bounded('repair source publication prerequisite', async () =>
						runIntegratedRepair(phases, (await store.read(operationSchema, repairId))!),
					),
				).toMatchObject({ progress: true })
			})
			beforeEach(async () => {
				expect(
					await bounded('repair draft prerequisite', async () =>
						runIntegratedRepair(phases, (await store.read(operationSchema, repairId))!),
					),
				).toMatchObject({ progress: true })
			})
			beforeEach(async () => {
				expect(pr?.draft).toBe(true)
				expect(
					await bounded('PR repair targeted verification', async () =>
						runIntegratedRepair(phases, (await store.read(operationSchema, repairId))!),
					),
				).toMatchObject({ progress: true })
			})
			test('fresh repair PR is independent, uses Slice policy and targeted original Findings; no fake acceptance', async () => {
				expect(pr?.draft).toBe(false)
				expect(await store.list(pullRequestSchema)).toHaveLength(1)
				expect((await listCurrentFindings({ store, changeId: '1' })).map((f) => f.finding.disposition)).toEqual(
					['verified'],
				)
				expect(
					(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'workflow-slices-accepted'),
				).toHaveLength(1)
			})
		})
		test('fresh current Change repair branch retains integrated history, spent allowance and independent targeted dispositions', async () => {
			expect(
				await bounded('repair targeted verification', async () =>
					runIntegratedRepair(phases, (await store.read(operationSchema, repairId))!),
				),
			).toMatchObject({ progress: true })
			const repair = (await store.read(operationSchema, repairId))!
			expect(repair.sliceIds).toEqual(['2'])
			expect(repair.sourceRef).toContain('trowel-repair-')
			expect(repair.expectedSource).toBe(originalHead)
			expect((await listCurrentFindings({ store, changeId: '1' })).map((f) => f.finding.disposition)).toEqual([
				'verified',
			])
			expect((await store.readOperationView(repairId))!.failureEpisodes).toMatchObject([
				{ used: '1', open: false },
			])
			expect(
				(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'workflow-slices-accepted'),
			).toHaveLength(1)
			expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
			expect((await exec('git', ['-C', f.work, 'show', `${repair.sourceRef}:README.md`])).stdout).toBe(
				'independently verified integrated correction\n',
			)
		})
	})
})

test('one-shot Work waits on current holds without running a phase or manufacturing shipment', async () => {
	const slice = (await store.readChangeView('1'))!.slices[0]!
	await store.admitOperation(
		{
			id: '11111111-1111-4111-8111-111111111111',
			changeId: '1',
			revisionId: (await store.readChangeView('1'))!.activeRevision!.id,
			kind: 'sliceImplement',
			sliceIds: [slice.id],
			expectedVersion: '1',
			sourceRef: null,
			destinationRef: null,
			expectedSource: null,
			expectedBase: null,
			desiredControl: 'stopped',
			status: 'pending',
			attemptCount: '0',
			metadata: {},
			updatedAt: new Date().toISOString(),
		},
		{
			id: '22222222-2222-4222-8222-222222222222',
			changeId: '1',
			operationId: '11111111-1111-4111-8111-111111111111',
			kind: 'operation-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: new Date().toISOString(),
		},
	)
	const bytes = await readFile(store.identity.filePath),
		out: string[] = []
	await runWorkflow(
		{
			store,
			step: async () => {
				throw new Error('held Work may not dispatch')
			},
			sleep: async () => {
				throw new Error('one-shot may not sleep')
			},
			stdout: (s) => {
				out.push(s)
			},
		},
		{ mode: 'work', changeId: '1' },
	)
	expect(out.join('')).toContain('Operation control is stopped')
	expect(await readFile(store.identity.filePath)).toEqual(bytes)
	expect(await store.list(shippingRequestSchema)).toEqual([])
	expect(await store.list(operationSchema)).toHaveLength(1)
})

describe('common owner real drain', () => {
	let running: Promise<void>,
		reached: Promise<void>,
		markReached: () => void,
		release: (() => void) | null,
		complete: boolean
	beforeEach((context) => {
		complete = false
		release = null
		reached = new Promise<void>((resolve) => {
			markReached = resolve
		})
		const configured = createWorkflowRuntime(store, () => {}, runtime())
		running = lifetime.retain(
			runWorkflow(
				{
					...configured,
					step: async (action, owner) => {
						const result = await bounded(`common phase ${JSON.stringify(action)}`, () =>
							configured.step(action, owner),
						)
						const continued = new Promise<void>((resolve) => {
							release = resolve
						})
						markReached()
						if (!context.signal.aborted)
							await Promise.race([
								continued,
								new Promise<void>((resolve) =>
									context.signal.addEventListener('abort', () => resolve(), { once: true }),
								),
							])
						if (context.signal.aborted)
							throw new Error('Owned common fixture expired after phase drainage.')
						return result
					},
				},
				{ mode: 'work', changeId: '1' },
			).finally(() => {
				complete = true
				markReached()
			}),
		)
	})
	for (let phase = 0; phase < 24; phase++)
		beforeEach(async () => {
			if (complete) return
			if (release) {
				reached = new Promise<void>((resolve) => {
					markReached = resolve
				})
				const continuePhase = release
				release = null
				continuePhase()
			}
			await Promise.race([reached, running])
		})
	test('one invocation drains real phases to readiness with one owner and no shipment', async () => {
		if (release) release()
		await running
		expect(complete).toBe(true)
		expect(await readChangeLifecycle(store, '1')).toMatchObject({ state: 'ready-to-ship' })
		const reservations = (await store.readHistory(receiptSchema)).filter(
			(r) => r.kind === 'execution-resource-reserved',
		)
		expect(new Set(reservations.map((r) => r.payload.invocationId)).size).toBe(1)
		expect(launches).toBe(1)
		expect(await store.list(shippingRequestSchema)).toEqual([])
		expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
	})
})

describe('failed assembled Change Gate diagnosis', () => {
	let phases: WorkflowPhaseRuntime
	beforeEach(async () => {
		const file = path.join(f.work, '.trowel/config.json'),
			config = JSON.parse(await readFile(file, 'utf8'))
		config.work.gate = [
			'if [ "$TROWEL_GATE_STEP" = change-assess ]; then test -f change-fixed.txt; else exit 0; fi',
		]
		await writeFile(file, JSON.stringify(config))
		phases = {
			...runtime(),
			runRole: async (invocation) => {
				if (invocation.role === 'classifier') {
					const scope = invocation.assessmentContext.scope
					if (scope.kind !== 'gate') throw new Error('Classifier missing exact Gate')
					return {
						exitCode: 0,
						raw: JSON.stringify({
							cause: 'gate',
							evidence: [`gate:${scope.gateId}`, `execution:${scope.gate.executionId}`],
							proposal: 'repair',
							explanation: 'Missing approved verification file requires bounded source correction',
						}),
					}
				}
				return {
					exitCode: 0,
					raw: JSON.stringify({
						result: 'findings',
						summary: 'Independent exact Change Gate defect',
						findings: [
							{
								title: 'Missing approved verification file',
								detail: 'Integrated Change missing change-fixed.txt',
								severity: 'issue',
								paths: ['change-fixed.txt'],
							},
						],
					}),
				}
			},
		}
	})
	let prepared: Awaited<ReturnType<typeof prepareWorkflowIntegration>>
	beforeEach(async () => {
		await bounded('phase-configured Slice producer', () => implementWorkflowSlice(runtime(), action, context))
	})
	beforeEach(async () => {
		await bounded('phase-configured Slice verification', async () =>
			implementWorkflowSlice(
				runtime(),
				{ ...action, kind: 'resume', operationId: (await store.list(operationSchema))[0]!.id },
				context,
			),
		)
	})
	beforeEach(async () => {
		prepared = await bounded('phase-configured Slice assembly', async () =>
			prepareWorkflowIntegration(runtime(), (await store.list(operationSchema))[0]!),
		)
	})
	beforeEach(async () => {
		const published = await bounded('phase-configured Slice publication', () =>
			publishWorkflowHostIntegration(runtime(), prepared),
		)
		await bounded('phase-configured Slice acceptance', () =>
			acceptWorkflowSliceIntegration(runtime(), prepared, published.integration!),
		)
	})
	beforeEach(async () => {
		const configured = createWorkflowRuntime(store, () => {}, phases)
		await bounded('failed Change Gate observer', () =>
			configured.step({ kind: 'assess-change', changeId: '1', sliceIds: [] }, context),
		)
		expect((await store.readHistory(receiptSchema)).filter((r) => r.kind === 'assessment-admitted')).toEqual([])
	})
	test('failed Change Gate retains policy and exact classifier, admits integrated Slice repair without Target writer or shipment', async () => {
		const configured = createWorkflowRuntime(store, () => {}, phases)
		const result = await bounded('failed Change Gate diagnosis', () =>
			configured.step({ kind: 'assess-change', changeId: '1', sliceIds: [] }, context),
		)
		expect(result, JSON.stringify(result)).toMatchObject({ progress: true })
		const repair = (await store.list(operationSchema)).find((op) => op.metadata.integratedRepair)!
		expect(repair.sliceIds).toEqual(['2'])
		expect(repair.destinationRef).toBe(`refs/heads/${(await store.readChangeView('1'))!.change.changeBranch}`)
		expect(
			(await store.readHistory(receiptSchema))
				.filter((r) => r.kind === 'assessment-admitted')
				.map((r) => r.payload.role),
		).toEqual(['classifier', 'audit'])
		expect(await store.list(shippingRequestSchema)).toEqual([])
		expect(await createRepoGit(f.work).readRemoteBranch('main')).toBe(target)
	})
})
