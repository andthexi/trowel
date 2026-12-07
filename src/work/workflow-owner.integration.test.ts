import { randomUUID } from 'node:crypto'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { performance } from 'node:perf_hooks'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { runChangeCreate } from '../commands/change-create.ts'
import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	attemptSchema,
	executionSchema,
	failureEpisodeSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	shippingRequestSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepoWithBare } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { assessWorkflowChange } from './change-assessment.ts'
import { listCurrentFindings } from './findings.ts'
import { readChangeLifecycle } from './lifecycle.ts'
import { grantOperationAllowance } from './operations.ts'
import { runIntegratedRepair } from './repairs.ts'
import { runWorkflow } from './runner.ts'
import { createWorkflowRuntime } from './runtime.ts'
import { finishWorkflowAbort, requestWorkflowAbort } from './workflow-abort.ts'
import {
	acceptWorkflowSliceIntegration,
	prepareWorkflowIntegration,
	publishWorkflowHostIntegration,
} from './workflow-integration.ts'
import { implementWorkflowSlice, type WorkflowPhaseRuntime } from './workflow-phases.ts'

let f: Awaited<ReturnType<typeof setupTestRepoWithBare>>, store: WorkflowStore
const lifetime = new FixtureLifetime()
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	await lifetime.run(async () => {
		f = await setupTestRepoWithBare({ prefix: 'trowel-s9-owner-' })
		const ownedRepo = f
		lifetime.cleanup(() => ownedRepo.cleanup())
		await mkdir(path.join(f.work, '.trowel'))
		await writeFile(
			path.join(f.work, '.trowel/config.json'),
			JSON.stringify({
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude' },
				turn: { maxConcurrent: 2 },
				work: { gate: ['exit 0'], audit: { slice: false, change: false } },
				ship: { pr: { slice: false, change: false }, review: { slice: false, change: false } },
			}),
		)
		store = await WorkflowStore.open({
			filePath: path.join(f.work, '.trowel/workflow.json'),
			projectRoot: f.work,
			projectId: f.work,
			initialize: true,
		})
		const ownedStore = store
		lifetime.cleanup(() => ownedStore.close())
		await runChangeCreate(
			{ store, projectRoot: f.work, git: createRepoGit(f.work), stdout: () => {} },
			JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Owner', body: 'Approved' },
				slices: [
					{ title: 'First', body: 'First', readyForAgent: true, blockedBy: [] },
					{ title: 'Second', body: 'Second', readyForAgent: true, blockedBy: [] },
				],
			}),
		)
	})
})
afterEach(() => lifetime.drain())
async function bounded<T>(name: string, body: () => Promise<T>) {
	const start = performance.now(),
		value = await lifetime.run(body)
	expect(performance.now() - start, `${name} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
	return value
}
const context = { shippingRequest: null, stopped: () => false }

describe('independent same-Change child lifecycle', () => {
	async function* exerciseChildren() {
		let starts = 0,
			active = 0,
			maxActive = 0,
			release!: () => void
		const both = new Promise<void>((resolve) => {
			release = resolve
		})
		const phases: WorkflowPhaseRuntime = {
			store,
			commitCount: async () => 0,
			runRole: async () => {
				throw new Error('No assessment while stopping')
			},
			buildLaunch:
				() =>
				async ({ outputPath }) => {
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"process.on('SIGINT',()=>process.exit(0));console.log('alive');setInterval(()=>{},1000)",
							outputPath,
						],
						{ cwd: path.resolve(path.dirname(outputPath), '../../..'), stdio: ['pipe', 'pipe', 'pipe'] },
					)
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					active++
					maxActive = Math.max(maxActive, active)
					starts++
					const closed = waitForChildClose(child).then(() => {
						active--
						expect(child.stdout?.readableEnded).toBe(true)
						expect(child.stderr?.readableEnded).toBe(true)
					})
					if (starts === 2) release()
					return { child, waitForExit: waitForChildExit(child), closed }
				},
		}
		const configured = createWorkflowRuntime(store, () => {}, phases)
		const running = lifetime.retain(
			runWorkflow(configured, { mode: 'work', changeId: '1', signal: lifetime.signal }),
		)
		await bounded('parallel admission', () =>
			Promise.race([
				both,
				running.then(() => {
					throw new Error('Common runner ended without two admitted child launches.')
				}),
			]),
		)
		yield 'two actual admitted children'
		expect(maxActive).toBe(2)
		const view = await store.readChangeView('1')
		expect(view?.operations.filter((o) => o.kind === 'sliceImplement')).toHaveLength(2)
		await requestWorkflowAbort({ store, changeId: '1', requestId: randomUUID() })
		await bounded('owned physical stop', () => running)
		yield 'ordinary Abort and physical stop'
		expect(active).toBe(0)
		expect(starts).toBe(2)
		const resources = (await store.list(resourceSchema)).filter((r) => r.kind === 'worktree')
		expect(resources).toHaveLength(2)
		for (const resource of resources)
			expect(resource.metadata.claim).toMatchObject({
				phase: 'stopped',
				originalExitObserved: true,
				stdoutClosed: true,
				stderrClosed: true,
			})
		const reservations = (await store.readHistory(receiptSchema)).filter(
			(r) => r.kind === 'execution-resource-reserved',
		)
		expect(new Set(reservations.map((r) => r.payload.invocationId)).size).toBe(1)
		await createRepoGit(f.work).checkout((await store.readChangeView('1'))!.change.targetBranch)
		await finishWorkflowAbort(
			{
				store,
				mode: 'abort',
				interactive: false,
				confirm: async () => false,
				confirmExact: async () => false,
				stdout: () => {},
				provider: {
					readPr: async () => {
						throw new Error('No provider fetch')
					},
				},
				closePr: async () => {
					throw new Error('No PR effect')
				},
			},
			'1',
			randomUUID(),
		)
		expect((await store.readChangeView('1'))!.change.closedAt).not.toBeNull()
		expect(await store.list(shippingRequestSchema)).toEqual([])
	}
	let phases: ReturnType<typeof exerciseChildren>
	beforeEach(() => {
		phases = exerciseChildren()
	})
	for (const phase of ['two actual admitted children', 'ordinary Abort and physical stop'])
		beforeEach(async () => {
			const started = performance.now(),
				result = await lifetime.run(() => phases.next())
			expect(result).toMatchObject({ done: false, value: phase })
			expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
		})
	test('independent same-Change children overlap; ordinary Abort/read access stops both, drains physical streams and releases only afterward', () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

describe('durable failed-Gate allowance in common phase', () => {
	let runtime: WorkflowPhaseRuntime, operationId: string, launches: number
	beforeEach(async () => {
		launches = 0
		const file = path.join(f.work, '.trowel/config.json'),
			config = JSON.parse(await readFile(file, 'utf8'))
		config.work.gate = ['test -f fixed.txt']
		config.work.recovery = { maxAttempts: 0 }
		await writeFile(file, JSON.stringify(config))
		runtime = {
			store,
			commitCount: async () => (launches > 1 ? 1 : 0),
			runRole: async (invocation) => {
				const target = invocation.assessmentContext.scope
				if (target.kind !== 'gate') throw new Error('Classifier must receive exact Gate context')
				return {
					exitCode: 0,
					raw: JSON.stringify({
						cause: 'gate',
						evidence: [`gate:${target.gateId}`, `execution:${target.gate.executionId}`],
						proposal: 'repair',
						explanation: 'Correct exact source, keep Gate',
					}),
				}
			},
			buildLaunch:
				() =>
				async ({ outputPath }) => {
					launches++
					const script =
						launches === 1
							? "const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='No source change';fs.writeFileSync(p,JSON.stringify(o))"
							: "const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('fixed.txt','corrected\\n');cp.execFileSync('git',['add','fixed.txt']);cp.execFileSync('git',['commit','-q','-m','fix exact Gate']);o.verdict='ready';o.notes='Gate correction committed';fs.writeFileSync(p,JSON.stringify(o))"
					const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
						cwd: path.resolve(path.dirname(outputPath), '../../..'),
						stdio: ['pipe', 'pipe', 'pipe'],
					})
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				},
		}
		await bounded('initial source', () =>
			implementWorkflowSlice(runtime, { kind: 'implement', changeId: '1', sliceIds: ['2'] }, context),
		)
		operationId = (await store.list(operationSchema))[0]!.id
	})
	beforeEach(async () => {
		const result = await bounded('zero allowance classifier', () =>
			implementWorkflowSlice(runtime, { kind: 'resume', changeId: '1', sliceIds: ['2'], operationId }, context),
		)
		expect(result, JSON.stringify(result)).toMatchObject({ progress: false })
		expect(result.reasons.join(' ')).toMatch(/exhausted|allowance/)
	})
	let episodeId: string, grantId: string
	beforeEach(async () => {
		const episode = (await store.list(failureEpisodeSchema))[0]!,
			file = path.join(f.work, '.trowel/config.json'),
			config = JSON.parse(await readFile(file, 'utf8'))
		episodeId = episode.id
		expect(episode).toMatchObject({ limit: '0', used: '0', open: true })
		config.work.recovery.maxAttempts = 1
		await writeFile(file, JSON.stringify(config))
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
			await bounded('no implicit allowance', () =>
				implementWorkflowSlice(
					runtime,
					{ kind: 'resume', changeId: '1', sliceIds: ['2'], operationId },
					context,
				),
			),
		).toMatchObject({ progress: false })
		expect(launches).toBe(1)
		expect((await store.read(failureEpisodeSchema, episodeId))?.limit).toBe('0')
	})
	beforeEach(async () => {
		const checkpoint = (await store.readHistory(receiptSchema)).find((r) => r.kind === 'failure-episode-opened')!
		const operation = (await store.read(operationSchema, operationId))!
		const granted = await bounded('exact human recovery Grant', () =>
			grantOperationAllowance({
				store,
				changeId: '1',
				operationId,
				episodeId,
				checkpointId: checkpoint.id,
				expectedLimit: '0',
				expectedOperation: operation,
				requestId: randomUUID(),
				decidedBy: 'fixture-human',
				mode: 'retry',
			}),
		)
		expect(granted.status).toBe('granted')
		if (granted.status !== 'granted') throw new Error('Exact approved fixture Grant was not admitted.')
		grantId = granted.grant.id
	})
	beforeEach(async () => {
		expect(
			await bounded('granted classified repair', () =>
				implementWorkflowSlice(
					runtime,
					{ kind: 'resume', changeId: '1', sliceIds: ['2'], operationId },
					context,
				),
			),
		).toMatchObject({ progress: true })
	})
	test('config increase/reopen does not replenish; exact human Grant makes same durable failure correction actionable', async () => {
		expect(launches).toBe(2)
		expect(await store.list(attemptSchema)).toHaveLength(2)
		expect((await store.list(attemptSchema)).find((a) => a.ordinal === '2')?.grantId).toBe(grantId)
		expect(await store.read(failureEpisodeSchema, episodeId)).toMatchObject({ used: '1', limit: '1', open: false })
	})
})

describe('common phase mechanical recovery', () => {
	let launches: number, runtime: WorkflowPhaseRuntime, operationId: string, attemptId: string
	beforeEach(async () => {
		launches = 0
		runtime = {
			store,
			commitCount: async () => 0,
			runRole: async () => {
				throw new Error('Mechanical retry must not classify')
			},
			buildLaunch:
				() =>
				async ({ outputPath }) => {
					launches++
					const script =
						launches === 1
							? 'process.exit(5)'
							: "const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Same consumed Attempt, unchanged source';fs.writeFileSync(p,JSON.stringify(o))"
					const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
						cwd: path.resolve(path.dirname(outputPath), '../../..'),
						stdio: ['pipe', 'pipe', 'pipe'],
					})
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				},
		}
		await bounded('initial mechanical failure', () =>
			implementWorkflowSlice(runtime, { kind: 'implement', changeId: '1', sliceIds: ['2'] }, context),
		)
		operationId = (await store.list(operationSchema))[0]!.id
		attemptId = (await store.list(attemptSchema))[0]!.id
		await store.close()
		store = await WorkflowStore.open({
			filePath: path.join(f.work, '.trowel/workflow.json'),
			projectRoot: f.work,
			projectId: f.work,
		})
		runtime.store = store
	})
	test('reopened actual failed child resumes same Attempt through recovery allowance with no classifier, no new intent', async () => {
		expect(
			await bounded('mechanical continuation', () =>
				implementWorkflowSlice(
					runtime,
					{ kind: 'resume', changeId: '1', sliceIds: ['2'], operationId },
					context,
				),
			),
		).toMatchObject({ progress: true })
		expect(launches).toBe(2)
		expect(await store.list(attemptSchema)).toHaveLength(1)
		expect((await store.list(attemptSchema))[0]!.id).toBe(attemptId)
		expect((await store.read(operationSchema, operationId))?.attemptCount).toBe('1')
		expect((await store.list(failureEpisodeSchema))[0]).toMatchObject({ used: '1', open: false })
		expect(
			(await store.list(executionSchema)).filter((e) => e.metadata.attemptId === attemptId && !e.metadata.gateId),
		).toHaveLength(2)
		expect(await store.list(shippingRequestSchema)).toEqual([])
	})
})

describe('common runtime partial continuation', () => {
	let runtime: WorkflowPhaseRuntime, operationId: string, attemptId: string, launches: number
	beforeEach(async () => {
		launches = 0
		runtime = {
			store,
			commitCount: async () => (launches > 1 ? 1 : 0),
			runRole: async () => {
				throw new Error('Disabled audit may not run')
			},
			buildLaunch:
				() =>
				async ({ outputPath }) => {
					launches++
					const script =
						launches === 1
							? "const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('partial.txt','retained partial work\\n');o.verdict='partial';o.notes='Partial source retained';fs.writeFileSync(p,JSON.stringify(o))"
							: "const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));if(!fs.existsSync('partial.txt'))throw Error('Original partial missing');cp.execFileSync('git',['add','partial.txt']);cp.execFileSync('git',['commit','-q','-m','finish retained partial']);o.verdict='ready';o.notes='Original partial committed';fs.writeFileSync(p,JSON.stringify(o))"
					const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
						cwd: path.resolve(path.dirname(outputPath), '../../..'),
						stdio: ['pipe', 'pipe', 'pipe'],
					})
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
				},
		}
		await bounded('initial partial writer', () =>
			implementWorkflowSlice(runtime, { kind: 'implement', changeId: '1', sliceIds: ['2'] }, context),
		)
		operationId = (await store.list(operationSchema))[0]!.id
		attemptId = (await store.list(attemptSchema))[0]!.id
		await store.close()
		store = await WorkflowStore.open({
			filePath: path.join(f.work, '.trowel/workflow.json'),
			projectRoot: f.work,
			projectId: f.work,
		})
		runtime.store = store
	})
	test('reopened partial resumes exact stopped checkpoint and Attempt without replenishing or dropping original source', async () => {
		const configured = createWorkflowRuntime(store, () => {}, runtime)
		expect(
			await bounded('common partial resume', () =>
				configured.step(
					{ kind: 'resume', changeId: '1', sliceIds: ['2'], operationId },
					{ shippingRequest: null, stopped: () => false },
				),
			),
		).toMatchObject({ progress: true })
		expect(launches).toBe(2)
		expect(await store.list(attemptSchema)).toHaveLength(1)
		expect((await store.list(attemptSchema))[0]!.id).toBe(attemptId)
		expect((await store.read(operationSchema, operationId))?.attemptCount).toBe('1')
		expect(await store.list(failureEpisodeSchema)).toEqual([])
		expect(
			(await store.list(executionSchema)).filter((e) => e.metadata.attemptId === attemptId && !e.metadata.gateId),
		).toHaveLength(2)
	})
})

describe('multi-Slice integrated correction', () => {
	let runtime: WorkflowPhaseRuntime, repairId: string
	beforeEach(async () => {
		runtime = {
			store,
			commitCount: async () => 0,
			runRole: async () => {
				throw new Error('Audit disabled')
			},
			buildLaunch:
				() =>
				async ({ outputPath }) => {
					const child = spawnHarness(
						process.execPath,
						[
							'-e',
							"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Approved unchanged Slice';fs.writeFileSync(p,JSON.stringify(o))",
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
	for (const sliceId of ['2', '3']) {
		let operationId: string, prepared: Awaited<ReturnType<typeof prepareWorkflowIntegration>>
		beforeEach(async () => {
			await bounded(`multi Slice ${sliceId} producer`, () =>
				implementWorkflowSlice(runtime, { kind: 'implement', changeId: '1', sliceIds: [sliceId] }, context),
			)
			operationId = (await store.list(operationSchema)).find(
				(op) => op.kind === 'sliceImplement' && op.sliceIds[0] === sliceId,
			)!.id
		})
		beforeEach(async () => {
			await bounded(`multi Slice ${sliceId} verification`, () =>
				implementWorkflowSlice(
					runtime,
					{ kind: 'resume', changeId: '1', sliceIds: [sliceId], operationId },
					context,
				),
			)
		})
		beforeEach(async () => {
			prepared = await bounded(`multi Slice ${sliceId} assembly`, async () =>
				prepareWorkflowIntegration(runtime, (await store.read(operationSchema, operationId))!),
			)
		})
		beforeEach(async () => {
			const published = await bounded(`multi Slice ${sliceId} publication`, () =>
				publishWorkflowHostIntegration(runtime, prepared),
			)
			await bounded(`multi Slice ${sliceId} acceptance`, () =>
				acceptWorkflowSliceIntegration(runtime, prepared, published.integration!),
			)
		})
	}
	beforeEach(async () => {
		const file = path.join(f.work, '.trowel/config.json'),
			config = JSON.parse(await readFile(file, 'utf8'))
		config.work.audit.change = true
		await writeFile(file, JSON.stringify(config))
		runtime.runRole = async () => ({
			exitCode: 0,
			raw: JSON.stringify({
				result: 'findings',
				summary: 'Integrated cross-Slice defect',
				findings: [
					{
						title: 'Cross-Slice correction',
						detail: 'Both integrated Slices require a coordinated README correction',
						severity: 'issue',
						paths: ['README.md'],
					},
				],
			}),
		})
		await bounded('multi-Slice assembled observer', () =>
			assessWorkflowChange({ ...runtime, deferObserverChecks: true }, '1'),
		)
	})
	beforeEach(async () => {
		await bounded('multi-Slice defect assessment', () => assessWorkflowChange(runtime, '1'))
		repairId = (await store.list(operationSchema)).find((op) => op.metadata.integratedRepair)!.id
		runtime.commitCount = async () => 1
		runtime.runRole = async (invocation) => {
			expect(invocation.harnessOperation).toBe('sliceReview')
			return {
				exitCode: 0,
				raw: JSON.stringify({
					result: 'triage',
					summary: 'Cross-Slice correction independently verified',
					dispositions: invocation.findings.map((f) => ({
						findingId: f.id,
						disposition: 'verified',
						rationale: 'Coordinated correction verified',
					})),
					targetedVerification: invocation.findings.map((f) => ({
						findingId: f.id,
						evidenceRefs: [],
						rationale: 'Host repair Gate',
					})),
				}),
			}
		}
		runtime.buildLaunch =
			() =>
			async ({ outputPath }) => {
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),cp=require('node:child_process'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));fs.writeFileSync('README.md','cross-slice correction\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['commit','-q','-m','repair integrated Slices']);o.verdict='ready';o.notes='Both approved Slices corrected';fs.writeFileSync(p,JSON.stringify(o))",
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
		await bounded('multi-Slice repair producer', async () =>
			runIntegratedRepair(runtime, (await store.read(operationSchema, repairId))!),
		)
	})
	beforeEach(async () => {
		const repair = (await store.read(operationSchema, repairId))!
		await bounded('multi-Slice targeted verification', () => runIntegratedRepair(runtime, repair))
	})
	test('fresh repair binds both approved Slices, uses Slice policy and exact independent targeted Findings without losing original integrations', async () => {
		const repair = (await store.read(operationSchema, repairId))!
		expect(repair.sliceIds).toEqual(['2', '3'])
		expect((await listCurrentFindings({ store, changeId: '1' })).map((f) => f.finding.disposition)).toEqual([
			'verified',
		])
		expect(
			(await store.readHistory(receiptSchema)).filter((r) => r.kind === 'workflow-slices-accepted'),
		).toHaveLength(2)
		expect((await readChangeLifecycle(store, '1')).acceptedSliceIds).toEqual([])
	})
})
