import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { afterAll, beforeAll, describe, expect, test, vi } from 'vitest'

import {
	assessmentSchema,
	feedbackSchema,
	pullRequestSchema,
	receiptSchema,
	revisionSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment, validateAssessmentContextFreshness } from './assessment.ts'
import { admitTargetedVerification, persistAssessmentFindings } from './findings.ts'
import { runCandidateGates } from './gates.ts'

const stamp = '2026-11-27T00:00:00.000Z'
const cleanups: Array<() => Promise<void>> = []

async function prepareRealCandidate() {
	const repo = await setupTestRepo({ prefix: 'trowel-assessment-context-' })
	const storeRoot = await mkdtemp(path.join(tmpdir(), 'trowel-assessment-context-store-'))
	const storePath = path.join(storeRoot, 'workflow.json')
	let store = await WorkflowStore.open({
		filePath: storePath,
		projectRoot: repo.root,
		projectId: 'assessment-context',
		initialize: true,
	})
	let worktreePath: string | null = null
	cleanups.push(async () => {
		await store.close().catch(() => undefined)
		if (worktreePath)
			await exec('git', ['-C', repo.root, 'worktree', 'remove', '--force', worktreePath]).catch(() => undefined)
		await repo.cleanup()
		await rm(storeRoot, { recursive: true, force: true })
	})
	await mkdir(path.join(repo.root, '.trowel'), { recursive: true })
	await writeFile(
		path.join(repo.root, '.trowel/config.json'),
		JSON.stringify({
			storage: { type: 'json', path: storePath },
			harness: { type: 'claude' },
			work: { gate: ['test -f README.md'] },
		}),
	)
	await exec('git', ['-C', repo.root, 'add', '.trowel/config.json'])
	await exec('git', [
		'-C',
		repo.root,
		'-c',
		'user.name=Assessment Fixture',
		'-c',
		'user.email=assessment@example.test',
		'commit',
		'-q',
		'-m',
		'assessment context gate policy',
	])
	const git = createRepoGit(repo.root)
	const sourceSha = await git.resolveRef('HEAD', repo.root)
	const branch = `assessment-${randomUUID()}`
	await exec('git', ['-C', repo.root, 'branch', branch, sourceSha])
	const changeId = '1'
	const revisionId = randomUUID()
	const operationId = randomUUID()
	const attemptId = randomUUID()
	const change = {
		id: changeId,
		title: 'Assessment contexts',
		body: 'Bind assessment contexts.',
		targetBranch: 'main',
		changeBranch: branch,
		createdAt: stamp,
		closedAt: null,
		activeRevisionId: revisionId,
		materialization: {},
	}
	const revision = {
		id: revisionId,
		changeId,
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedAt: stamp,
		approvedBy: 'integration fixture',
	}
	const operation = {
		id: operationId,
		changeId,
		revisionId,
		kind: 'implement',
		sliceIds: [],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: 'refs/heads/main',
		expectedSource: sourceSha,
		expectedBase: sourceSha,
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: stamp,
	}
	await store.admitChange(change, {
		id: randomUUID(),
		changeId,
		operationId: null,
		kind: 'change-admitted',
		sourceId: null,
		baseId: null,
		payload: {},
		createdAt: stamp,
	})
	await store.insertImmutable(revisionSchema, revision)
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId,
		operationId,
		kind: 'operation-admitted',
		sourceId: sourceSha,
		baseId: sourceSha,
		payload: {},
		createdAt: stamp,
	})
	const prepared = await (
		await import('./execution.ts')
	).prepareOwnedWorktree({ store, operation, copyToWorktree: [] })
	worktreePath = prepared.worktreePath
	const script = [
		"const fs=require('node:fs'),cp=require('node:child_process')",
		"const p=process.argv[1],out=JSON.parse(fs.readFileSync(p,'utf8'))",
		"fs.writeFileSync('README.md','actual context S3 candidate\\n')",
		"cp.execFileSync('git',['add','README.md'])",
		"cp.execFileSync('git',['-c','user.name=Assessment Fixture','-c','user.email=assessment@example.test','commit','-q','-m','actual context S3 candidate'])",
		"out.verdict='ready';out.notes='Committed candidate.';fs.writeFileSync(p,JSON.stringify(out))",
	].join(';')
	const produced = await (
		await import('./execution.ts')
	).runOwnedExecution({
		store,
		git,
		operation,
		attempt: {
			id: attemptId,
			changeId,
			operationId,
			ordinal: '1',
			budget: '0',
			consumedAt: stamp,
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
		},
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		destinationKey: `assessment-context-${operationId}`,
		instructions: 'Produce a committed candidate.',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async (cwd) =>
			Number((await exec('git', ['-C', cwd, 'rev-list', '--count', `${sourceSha}..HEAD`])).stdout.trim()),
		resolveSelection: async () => ({
			harness: { name: 'fixture-node', model: null },
			instructions: 'Produce a committed candidate.',
			contextSnapshot: {},
			configIdentity: 'assessment-context',
			launch: async ({ outputPath }) => {
				const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')
				const child = spawnHarness(process.execPath, ['-e', script, outputPath], {
					cwd: prepared.worktreePath,
					stdio: ['pipe', 'pipe', 'pipe'],
				})
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child) }
			},
		}),
	})
	if (!produced.candidate) throw new Error(`Real S3 candidate was not admitted: ${produced.execution.outcome}`)
	return {
		repo,
		git,
		storePath,
		changeId,
		operation,
		candidate: produced.candidate,
		resource: produced.resource,
		get store() {
			return store
		},
		reopen: async () => {
			await store.close()
			store = await WorkflowStore.open({
				filePath: storePath,
				projectRoot: repo.root,
				projectId: 'assessment-context',
			})
			return store
		},
		runGate: async (phase: 'change-assess' | 'post-merge') =>
			runCandidateGates({
				candidateId: produced.candidate!.id,
				attemptId: produced.execution.metadata.attemptId as string,
				step: phase,
				projectRoot: repo.root,
				workspace: prepared.worktreePath,
				store,
			}),
		assess: (
			role: 'audit' | 'review' | 'classifier',
			context: Parameters<typeof runReadOnlyAssessment>[0]['context'],
			runRole: Parameters<typeof runReadOnlyAssessment>[0]['runRole'],
		) =>
			runReadOnlyAssessment({
				store: store,
				git,
				changeId,
				operationId,
				candidateId: produced.candidate!.id,
				resourceId: produced.resource.id,
				workspacePath: prepared.worktreePath,
				role,
				context,
				runRole,
			}),
	}
}

const classifierReport =
	'{"cause":"gate","evidence":["persisted Gate"],"proposal":"retry","explanation":"Host-selected Gate review."}'
const reviewReport = '{"result":"triage","summary":"feedback review","dispositions":[],"targetedVerification":[]}'

describe('host-owned assessment target contexts over real S3/Gate/JSON storage', () => {
	let f: Awaited<ReturnType<typeof prepareRealCandidate>>
	let gates: Array<Awaited<ReturnType<Awaited<ReturnType<typeof prepareRealCandidate>>['runGate']>>>
	beforeAll(async () => {
		f = await prepareRealCandidate()
	})
	beforeAll(async () => {
		gates = [await f.runGate('change-assess')]
	})
	beforeAll(async () => {
		gates.push(await f.runGate('post-merge'))
	})
	afterAll(async () => {
		await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()))
	})

	describe('distinct Gate contexts', () => {
		let first: Awaited<ReturnType<typeof f.assess>>, second: Awaited<ReturnType<typeof f.assess>>
		let invocations = 0
		beforeAll(async () => {
			first = await f.assess(
				'classifier',
				{ kind: 'gate', gateId: gates[0]!.gate.id, phase: 'change-assess' },
				async (invocation) => {
					invocations += 1
					expect(invocation.assessmentContext.scope.kind).toBe('gate')
					return { exitCode: 0, raw: classifierReport }
				},
			)
		})
		beforeAll(async () => {
			second = await f.assess(
				'classifier',
				{ kind: 'gate', gateId: gates[1]!.gate.id, phase: 'post-merge' },
				async () => {
					invocations += 1
					return { exitCode: 0, raw: classifierReport }
				},
			)
		})
		test('distinct Gate IDs/phases create distinct exact snapshots', async () => {
			expect(invocations).toBe(2)
			expect(first.contextKey).not.toBe(second.contextKey)
			expect(first.receipt.payload.context).toEqual(first.context)
		})
		test('duplicate exact context has zero role or receipt effect', async () => {
			const before = await f.store.readHistory(receiptSchema)
			await expect(
				f.assess(
					'classifier',
					{ kind: 'gate', gateId: gates[0]!.gate.id, phase: 'change-assess' },
					async () => {
						invocations += 1
						return { exitCode: 0, raw: classifierReport }
					},
				),
			).rejects.toThrow(/identical.*exact current context/i)
			expect(invocations).toBe(2)
			expect(await f.store.readHistory(receiptSchema)).toEqual(before)
		})
		test('reopens both exact Assessment and context receipt snapshots', async () => {
			const reopened = await f.reopen()
			expect(await reopened.read(assessmentSchema, first.assessment.id)).toEqual(first.assessment)
			expect(await reopened.read(receiptSchema, first.receipt.id)).toEqual(first.receipt)
			expect(await reopened.read(assessmentSchema, second.assessment.id)).toEqual(second.assessment)
			expect(await reopened.read(receiptSchema, second.receipt.id)).toEqual(second.receipt)
		})
	})

	describe('feedback context version freshness', () => {
		let feedback1: import('../storages/models.ts').FeedbackRecord
		let feedback2: import('../storages/models.ts').FeedbackRecord
		let first: Awaited<ReturnType<typeof f.assess>>, second: Awaited<ReturnType<typeof f.assess>>
		let feedbackId1: string, feedbackId2: string
		let calls = 0
		beforeAll(async () => {
			const pullRequest = {
				id: randomUUID(),
				changeId: f.changeId,
				sliceId: null,
				providerRepo: 'fixture/repo',
				number: '17',
				sourceBranch: f.operation.sourceRef.replace(/^refs\/heads\//, ''),
				destinationBranch: 'main',
				draft: false,
				state: 'open',
				observedHead: f.candidate.sourceSha,
				observedBase: f.candidate.baseSha,
				updatedAt: stamp,
			}
			await f.store.insertProjection(pullRequestSchema, pullRequest)
			feedbackId1 = randomUUID()
			feedback1 = {
				id: feedbackId1,
				changeId: f.changeId,
				providerRepo: pullRequest.providerRepo,
				pullRequest: pullRequest.number,
				kind: 'comment',
				externalId: 'comment-7',
				version: 'v1',
				state: 'open',
				content: 'Review v1',
				updatedAt: '2026-11-27T01:00:00.000Z',
				processedAt: null,
			}
			await f.store.insertImmutable(feedbackSchema, feedback1)
			first = await f.assess(
				'review',
				{ kind: 'feedback', feedback: [{ id: feedbackId1, version: 'v1' }] },
				async () => {
					calls += 1
					return { exitCode: 0, raw: reviewReport }
				},
			)
		})
		beforeAll(async () => {
			feedbackId2 = randomUUID()
			feedback2 = {
				...feedback1,
				id: feedbackId2,
				version: 'v2',
				content: 'Review v2',
				updatedAt: '2026-11-27T02:00:00.000Z',
			}
			await f.store.insertImmutable(feedbackSchema, feedback2)
			second = await f.assess(
				'review',
				{ kind: 'feedback', feedback: [{ id: feedbackId2, version: 'v2' }] },
				async (invocation) => {
					calls += 1
					expect(invocation.assessmentContext.scope.kind).toBe('feedback')
					return { exitCode: 0, raw: reviewReport }
				},
			)
		})
		test('different versions admit distinct snapshots and invalidate stale authority', async () => {
			expect(second.contextKey).not.toBe(first.contextKey)
			await expect(
				validateAssessmentContextFreshness({ store: f.store, assessment: first.assessment }),
			).rejects.toThrow(/stale|changed|context/i)
			await expect(
				f.assess('review', { kind: 'feedback', feedback: [{ id: feedbackId1, version: 'v1' }] }, async () => {
					calls += 1
					return { exitCode: 0, raw: reviewReport }
				}),
			).rejects.toThrow(/stale|missing|current|version/i)
		})
		test('foreign feedback ID never invokes external role', async () => {
			const foreignId = randomUUID()
			await expect(
				f.assess('review', { kind: 'feedback', feedback: [{ id: foreignId, version: 'v1' }] }, async () => {
					calls += 1
					return { exitCode: 0, raw: reviewReport }
				}),
			).rejects.toThrow(/missing|ambiguous/i)
			expect(calls).toBe(2)
		})
		test('stale feedback context cannot add findings or authorize targeted verification', async () => {
			const before = await f.store.readHistory(receiptSchema)
			await expect(
				persistAssessmentFindings({
					store: f.store,
					assessmentId: first.assessment.id,
					findings: [{ title: 'not authorized', detail: 'stale context', severity: 'issue', paths: [] }],
				}),
			).rejects.toThrow(/stale|version|context/i)
			await expect(
				admitTargetedVerification({
					store: f.store,
					git: f.git,
					assessmentId: first.assessment.id,
					verificationPlans: [],
				}),
			).rejects.toThrow(/stale|version|context/i)
			expect(await f.store.readHistory(receiptSchema)).toEqual(before)
		})

		test('target advanced during role produces no Assessment or context receipt', async () => {
			const feedbackId3 = randomUUID()
			const feedback3 = {
				...feedback2,
				id: feedbackId3,
				externalId: 'comment-8',
				version: 'v1',
				updatedAt: '2026-11-27T03:00:00.000Z',
			}
			await f.store.insertImmutable(feedbackSchema, feedback3)
			const beforeAssessments = await f.store.list(assessmentSchema)
			await expect(
				f.assess('review', { kind: 'feedback', feedback: [{ id: feedbackId3, version: 'v1' }] }, async () => {
					calls += 1
					await f.store.insertImmutable(feedbackSchema, {
						...feedback3,
						id: randomUUID(),
						version: 'v2',
						content: 'advanced during role',
						updatedAt: '2026-11-27T04:00:00.000Z',
					})
					return { exitCode: 0, raw: reviewReport }
				}),
			).rejects.toThrow(/context changed|stale|version/i)
			expect(calls).toBe(3)
			expect(await f.store.list(assessmentSchema)).toEqual(beforeAssessments)
			expect(
				(await f.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'assessment-admitted' && row.payload.contextKey === undefined,
				),
			).toHaveLength(0)
		})
		test.each(['feedback', 'feedback-audit', 'candidate-source'] as const)(
			'refuses %s drift after context capture before external role dispatch',
			async (kind) => {
				const peer = await WorkflowStore.open(f.store.identity)
				const feedback = { ...feedback2, id: randomUUID(), externalId: randomUUID(), version: 'v1' }
				if (kind !== 'candidate-source') await peer.insertImmutable(feedbackSchema, feedback)
				const sourcePath = path.join(f.resource.path!, 'README.md'),
					sourceBytes = await readFile(sourcePath),
					session = f.store.withSession.bind(f.store)
				let captured = false,
					invocations = 0
				let afterDrift: Buffer | undefined
				const spy = vi.spyOn(f.store, 'withSession').mockImplementation(async (fn) => {
					const result = await session(fn)
					if (!captured && (result as { beforeRecords?: unknown })?.beforeRecords) {
						captured = true
						if (kind === 'candidate-source')
							await writeFile(sourcePath, 'source advanced before dispatch\n')
						else
							await peer.insertImmutable(feedbackSchema, {
								...feedback,
								id: randomUUID(),
								version: 'v2',
								content: 'new current feedback',
								updatedAt: '2026-11-27T05:00:00.000Z',
							})
						afterDrift = await readFile(f.storePath)
					}
					return result
				})
				try {
					await expect(
						f.assess(
							kind === 'feedback' ? 'review' : 'audit',
							kind === 'candidate-source'
								? { kind: 'candidate' }
								: { kind, feedback: [{ id: feedback.id, version: 'v1' }] },
							async () => {
								invocations++
								return {
									exitCode: 0,
									raw:
										kind === 'feedback'
											? reviewReport
											: '{"result":"pass","summary":"clean","findings":[]}',
								}
							},
						),
					).rejects.toThrow(/source|stale|version|context|advanced/i)
					expect(captured).toBe(true)
					expect(invocations).toBe(0)
					expect(await readFile(f.storePath)).toEqual(afterDrift)
				} finally {
					spy.mockRestore()
					await writeFile(sourcePath, sourceBytes)
					await peer.close()
				}
			},
		)

		test('partial or malformed persisted context refuses all downstream authority', async () => {
			const assessment = { ...second.assessment, id: randomUUID() }
			const receipt = {
				...second.receipt,
				id: randomUUID(),
				payload: { ...second.receipt.payload, assessmentId: assessment.id, contextKey: null },
			}
			await f.store.insertImmutable(receiptSchema, receipt)
			await f.store.insertImmutable(assessmentSchema, assessment)
			const before = await f.store.readHistory(receiptSchema)
			await expect(validateAssessmentContextFreshness({ store: f.store, assessment })).rejects.toThrow(
				/context.*key|context key/i,
			)
			await expect(
				persistAssessmentFindings({
					store: f.store,
					assessmentId: assessment.id,
					findings: [{ title: 'not authorized', detail: 'malformed context', severity: 'issue', paths: [] }],
				}),
			).rejects.toThrow(/context.*key|context key/i)
			expect(await f.store.readHistory(receiptSchema)).toEqual(before)
		})
	})

	test('rejects stale or foreign selected Gate IDs before role execution', async () => {
		let calls = 0
		await expect(
			f.assess('classifier', { kind: 'gate', gateId: randomUUID(), phase: 'change-assess' }, async () => {
				calls += 1
				return { exitCode: 0, raw: classifierReport }
			}),
		).rejects.toThrow(/missing|foreign|stale|not bound/i)
		expect(calls).toBe(0)
	})

	test('invalid selection shapes reject before any external invocation', async () => {
		let calls = 0
		const runner = async () => {
			calls += 1
			return { exitCode: 0, raw: reviewReport }
		}
		await expect(f.assess('review', { kind: 'feedback', feedback: [] }, runner)).rejects.toThrow(
			/selection rejected/,
		)
		await expect(
			f.assess('review', { kind: 'feedback', feedback: [{ id: '', version: 'v1' }] }, runner),
		).rejects.toThrow(/selection rejected/)
		await expect(
			f.assess('classifier', { kind: 'gate', gateId: gates[0]!.gate.id, phase: 'invalid' }, runner),
		).rejects.toThrow(/selection rejected/)
		// @ts-expect-error Runtime schema must reject explicit null rather than defaulting it.
		await expect(f.assess('review', null, runner)).rejects.toThrow(/selection rejected/)
		const unexpected = { kind: 'candidate' as const, forgedDigest: 'anything' }
		await expect(f.assess('review', unexpected, runner)).rejects.toThrow(/selection rejected/)
		expect(calls).toBe(0)
	})

	test('rejects invalid target role/phase before external role invocation', async () => {
		let calls = 0
		await expect(
			f.assess('review', { kind: 'gate', gateId: gates[0]!.gate.id, phase: 'change-assess' }, async () => {
				calls += 1
				return { exitCode: 0, raw: reviewReport }
			}),
		).rejects.toThrow(/reserved/i)
		await expect(
			f.assess('classifier', { kind: 'gate', gateId: gates[0]!.gate.id, phase: 'post-merge' }, async () => {
				calls += 1
				return { exitCode: 0, raw: classifierReport }
			}),
		).rejects.toThrow(/phase/i)
		expect(calls).toBe(0)
	})
})
