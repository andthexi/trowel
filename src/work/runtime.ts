import { randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { mkdir, open } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { Writable } from 'node:stream'
import { setTimeout as delay } from 'node:timers/promises'

import { getConfiguredHarness } from '../harnesses/registry.ts'
import {
	candidateSchema,
	changeSchema,
	executionSchema,
	operationSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createGhDelivery } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import type { ConfiguredAssessmentRunner } from './assessment-policy.ts'
import { assessWorkflowChange } from './change-assessment.ts'
import { assertOwningExecutionConfig } from './execution.ts'
import { observeInteractiveChild } from './interactive-session.ts'
import { readChangeTerminalEvidence } from './lifecycle.ts'
import { runIntegratedRepair } from './repairs.ts'
import { runWorkflow, type WorkflowRuntime } from './runner.ts'
import { cleanupWorkflowResources } from './terminal-resources.ts'
import { repairWorkflowFeedback } from './workflow-feedback-repair.ts'
import { triageWorkflowFeedback } from './workflow-feedback.ts'
import {
	acceptWorkflowSliceIntegration,
	prepareWorkflowIntegration,
	publishWorkflowHostIntegration,
} from './workflow-integration.ts'
import { implementWorkflowSlice, type WorkflowPhaseRuntime } from './workflow-phases.ts'
import { publishWorkflowProviderIntegration } from './workflow-provider.ts'
import { shipWorkflowHostChange } from './workflow-shipment.ts'

/** Current production phase adapter. Harness response is real transport, never
 * a synthesized report. All output captured from public channels goes to Repo.
 * No credentials/private transcript or legacy result/log files are consulted. */
export function createWorkflowRuntime(
	store: WorkflowStore,
	stdout: (s: string) => void,
	boundaries: Partial<Pick<WorkflowPhaseRuntime, 'buildLaunch' | 'runRole' | 'provider' | 'providerRepo'>> = {},
): WorkflowRuntime {
	const git = createRepoGit(store.identity.projectRoot)
	const provider = createGhDelivery(async (args) => {
		try {
			const r = await exec('gh', args, { cwd: store.identity.projectRoot })
			return { ok: true, stdout: r.stdout, stderr: r.stderr }
		} catch (error) {
			return { ok: false, error: error as Error }
		}
	})
	const providerRepo = async () =>
		(
			await exec('gh', ['repo', 'view', '--json', 'nameWithOwner', '--jq', '.nameWithOwner'], {
				cwd: store.identity.projectRoot,
			})
		).stdout.trim()
	const runRole: ConfiguredAssessmentRunner = async (invocation) => {
		const reportId = randomUUID(),
			file = path.join(tmpdir(), `trowel-assessment-${reportId}`, 'report.json')
		await mkdir(path.dirname(file), { recursive: true, mode: 0o700 })
		const initial = await open(file, 'wx', 0o600),
			identity = await initial.stat()
		await initial.close()
		const harness = getConfiguredHarness({ harness: invocation.harness })
		if (!(await harness.detectVersion()).installed) throw new Error(`${harness.name} CLI not found`)
		const prompt = `${invocation.instructions}\n\nHOST TRANSPORT OVERRIDE: write final report JSON in place only to ${file}, not report.json in the workspace. Preserve all source and do not choose lifecycle/approval actions.\nExact host assessment context: ${JSON.stringify(invocation.assessmentContext)}\nOriginal Findings: ${JSON.stringify(invocation.findings)}`
		const now = new Date().toISOString(),
			executionId = randomUUID(),
			resourceId = randomUUID(),
			invocationId = randomUUID()
		const candidateReceipt = (await store.readReceiptKinds(['candidate-admitted'])).find(
			(r) => r.kind === 'candidate-admitted' && r.payload.candidateId === invocation.candidate.id,
		)
		if (!candidateReceipt) throw new Error('Assessment has no exact original producer Attempt.')
		const claim = {
			invocationId,
			ownerPid: process.pid,
			ownerStartedAt: now,
			executionId,
			revisionId: invocation.operation.revisionId,
			resourceId,
			operationId: invocation.operation.id,
			attemptId: String(candidateReceipt.payload.attemptId),
			workspacePath: invocation.resource.path,
			destinationKey: `assessment:${invocation.resource.path}`,
			phase: 'running' as const,
			originalExitObserved: false,
			stdoutClosed: false,
			stderrClosed: false,
			stopReceiptId: null,
		}
		const resource = await store.admitResource(
			{
				id: resourceId,
				changeId: invocation.change.id,
				operationId: invocation.operation.id,
				executionId: null,
				kind: 'workflow-assessment',
				path: invocation.resource.path,
				branch: invocation.resource.branch,
				ownerInvocationId: invocationId,
				state: 'active',
				inventory: [],
				metadata: {
					claim,
					destinationKey: claim.destinationKey,
					reportId,
					reportPath: file,
					reportIdentity: { dev: identity.dev, ino: identity.ino },
				},
				updatedAt: now,
			},
			{
				id: randomUUID(),
				changeId: invocation.change.id,
				operationId: invocation.operation.id,
				kind: 'workflow-assessment-planned',
				sourceId: invocation.operation.expectedSource,
				baseId: invocation.operation.expectedBase,
				payload: { executionId, resourceId, instructions: prompt, harness: invocation.harness },
				createdAt: now,
			},
		)
		const sink = new Writable({
			write(_bytes, _encoding, callback) {
				callback()
			},
		})
		const handle = await harness.spawnPrint({ cwd: invocation.resource.path, prompt, logStream: sink })
		handle.child.stdout?.unpipe(sink)
		handle.child.stderr?.unpipe(sink)
		const observed = await observeInteractiveChild(handle, {
			shouldStop: async () =>
				(await store.read(operationSchema, invocation.operation.id))?.desiredControl !== 'running',
			append: async (chunk) => {
				await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: invocation.change.id,
					operationId: invocation.operation.id,
					kind: 'workflow-assessment-output',
					sourceId: invocation.operation.expectedSource,
					baseId: invocation.operation.expectedBase,
					payload: { reportId, executionId, ...chunk },
					createdAt: new Date().toISOString(),
				})
			},
			stopRequested: async () => {
				await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: invocation.change.id,
					operationId: invocation.operation.id,
					kind: 'workflow-assessment-stop-requested',
					sourceId: invocation.operation.expectedSource,
					baseId: invocation.operation.expectedBase,
					payload: { executionId, resourceId },
					createdAt: new Date().toISOString(),
				})
			},
			terminalObserved: () => {},
		})
		const stoppedAt = new Date().toISOString(),
			stopId = randomUUID()
		await store.withSession(async () => {
			await store.insertImmutable(executionSchema, {
				id: executionId,
				changeId: invocation.change.id,
				operationId: invocation.operation.id,
				revisionId: invocation.operation.revisionId,
				attempt: '1',
				harness: invocation.harness,
				instructions: prompt,
				contextSnapshot: { assessmentContext: invocation.assessmentContext },
				startedAt: now,
				stoppedAt,
				outcome: observed.failure
					? 'output-held'
					: observed.interrupted
						? 'interrupted'
						: `assessment-exit:${observed.code}`,
				metadata: { resourceId, attemptId: claim.attemptId, terminal: observed.terminal },
			})
			await store.appendReceiptAndTransition(
				resourceSchema,
				resourceId,
				resource,
				{
					id: stopId,
					changeId: invocation.change.id,
					operationId: invocation.operation.id,
					kind: 'execution-terminal',
					sourceId: invocation.operation.expectedSource,
					baseId: invocation.operation.expectedBase,
					payload: {
						executionId,
						resourceId,
						attemptId: claim.attemptId,
						invocationId,
						stdoutClosed: true,
						stderrClosed: true,
						terminal: observed.terminal,
						failedChunks: observed.failedChunks,
					},
					createdAt: stoppedAt,
				},
				(r) => ({
					...r,
					state: observed.failure ? ('held' as const) : ('released' as const),
					executionId,
					metadata: {
						...r.metadata,
						claim: {
							...claim,
							phase: 'stopped',
							originalExitObserved: true,
							stdoutClosed: true,
							stderrClosed: true,
							stopReceiptId: stopId,
						},
					},
					updatedAt: stoppedAt,
				}),
			)
		})
		if (observed.failure) throw observed.failure
		if (observed.interrupted || observed.terminal.signal !== null)
			throw new Error('Read-only assessment interrupted; report not admitted.')
		const actual = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW)
		try {
			const info = await actual.stat()
			if (info.dev !== identity.dev || info.ino !== identity.ino || !info.isFile())
				throw new Error('Assessment transport identity changed; preserve without acceptance.')
			return { exitCode: observed.code, raw: await actual.readFile('utf8') }
		} finally {
			await actual.close()
		}
	}
	const phases: WorkflowPhaseRuntime = {
		store,
		runRole,
		provider,
		providerRepo,
		deferObserverChecks: true,
		commitCount: async (workspace: string) => {
			const branch = await createRepoGit(workspace).currentBranch()
			const operation = (await store.list(operationSchema)).find((op) => op.sourceRef === `refs/heads/${branch}`)
			return operation?.expectedSource
				? await git.commitsAhead(await git.resolveRef('HEAD', workspace), operation.expectedSource)
				: 0
		},
		buildLaunch:
			({ harness, instructions }: Parameters<import('./turn.ts').BuildExecutionLaunch>[0]) =>
			async ({
				outputPath,
				writeOutput,
			}: Parameters<ReturnType<import('./turn.ts').BuildExecutionLaunch>>[0]) => {
				const bound = getConfiguredHarness({ harness })
				if (!(await bound.detectVersion()).installed) throw new Error(`${bound.name} CLI not found`)
				const cwd = path.resolve(path.dirname(outputPath), '../../..')
				const channel = (stream: 'stdout' | 'stderr') =>
					new Writable({
						write(bytes, _encoding, callback) {
							void writeOutput(stream, bytes).then(
								() => process.nextTick(callback),
								(error) => process.nextTick(callback, error),
							)
						},
					})
				const output = { stdout: channel('stdout'), stderr: channel('stderr') }
				const logStream = Object.assign(output.stdout, {
					channel: (stream: 'stdout' | 'stderr') => output[stream],
				})
				return bound.spawnPrint({
					cwd,
					prompt: `${instructions}\n\nExact host execution transport: ${outputPath}. Write final execution JSON in place here; preserve host fields.`,
					logStream,
				})
			},
		...boundaries,
	}
	return {
		store,
		stdout,
		sleep: async (ms, signal) => {
			try {
				await delay(ms, undefined, { signal })
			} catch (error) {
				if (!signal.aborted) throw error
			}
		},
		step: async (action, context) => {
			if (context.stopped()) return { progress: false, reasons: ['Invocation stopping.'] }
			if (action.kind === 'ship' && context.shippingRequest)
				return shipWorkflowHostChange(phases, context.shippingRequest)
			if (action.kind === 'assess-change')
				return assessWorkflowChange(phases, action.changeId, context.shippingRequest)
			if (action.kind === 'feedback' && action.operationId) {
				const change = await store.read(changeSchema, action.changeId)
				if (!change || change.closedAt !== null)
					return { progress: false, reasons: ['Terminal Change has no feedback dispatch.'] }
				const pr = await store.read(pullRequestSchema, action.operationId)
				if (!pr || pr.state !== 'open' || !phases.provider)
					return { progress: false, reasons: ['Feedback needs exact recorded open PR/provider.'] }
				const proofs = await store.readReceiptKinds(['workflow-implementation-verified'])
				const matching = await store.withSession(async () => {
					const selected: Array<{
						operation: import('../storages/models.ts').OperationRecord
						candidate: import('../storages/models.ts').CandidateRecord
						resource: import('../storages/models.ts').ResourceRecord
					}> = []
					for (const proof of proofs) {
						const op = await store.read(operationSchema, proof.operationId!),
							candidate = await store.read(candidateSchema, String(proof.payload.candidateId)),
							resource = await store.read(resourceSchema, String(proof.payload.resourceId))
						if (
							op &&
							candidate &&
							resource &&
							op.changeId === pr.changeId &&
							candidate.sourceSha === pr.observedHead &&
							candidate.baseSha === pr.observedBase &&
							String(op.metadata.publicationSourceRef ?? op.sourceRef) ===
								`refs/heads/${pr.sourceBranch}` &&
							op.destinationRef === `refs/heads/${pr.destinationBranch}`
						)
							selected.push({ operation: op, candidate, resource })
					}
					return selected
				})
				if (!matching.length)
					return {
						progress: false,
						reasons: ['PR source awaits current verification before feedback triage.'],
					}
				const selected = matching.at(-1)!
				return triageWorkflowFeedback({
					...phases,
					provider: phases.provider,
					pr,
					...selected,
					shippingRequest: context.shippingRequest,
				})
			}
			if (action.kind === 'feedback-repair' && action.operationId) {
				const operation = await store.read(operationSchema, action.operationId)
				if (!operation) throw new Error('Feedback repair owner missing.')
				return repairWorkflowFeedback(phases, operation)
			}
			if (action.kind === 'implement') return implementWorkflowSlice(phases, action, context)
			if (action.kind === 'resume' && action.operationId) {
				const operation = await store.read(operationSchema, action.operationId)
				if (!operation) throw new Error('Selected Operation disappeared.')
				if (operation.kind === 'changeImplement' && operation.metadata.workflowAssessment === true)
					return assessWorkflowChange(phases, operation.changeId, context.shippingRequest)
				if (operation.kind === 'sliceImplement') {
					const verified = (await store.readReceiptKinds(['workflow-implementation-verified'])).filter(
						(r) =>
							r.kind === 'workflow-implementation-verified' &&
							(r.operationId === operation.id || r.payload.originalOperationId === operation.id),
					)
					if (!verified.length)
						return operation.metadata.integratedRepair === true
							? runIntegratedRepair(phases, operation)
							: implementWorkflowSlice(phases, action, context)
					if (verified.length > 1) throw new Error('Competing implementation verification history; hold.')
					const { source, beforePlans } = await store.withSession(async () => {
						const source = (await store.read(operationSchema, verified[0]!.operationId!))!
						return {
							source,
							beforePlans: (await store.readReceiptKinds(['workflow-integration-requested'])).some(
								(r) => r.kind === 'workflow-integration-requested' && r.operationId === source.id,
							),
						}
					})
					const prepared = await prepareWorkflowIntegration(phases, source)
					if (!beforePlans) return { progress: true, reasons: [] }
					const config = await assertOwningExecutionConfig(store)
					if (
						config.config.ship.pr.slice &&
						(prepared.receipt.payload.assembly as { outcome?: string }).outcome !== 'no-diff'
					) {
						if (!phases.provider || !phases.providerRepo)
							throw new Error('Configured provider unavailable.')
						return publishWorkflowProviderIntegration(
							{ ...phases, provider: phases.provider, providerRepo: await phases.providerRepo() },
							prepared,
							context.shippingRequest,
						)
					}
					const published = (await store.readReceiptKinds(['integration-published'])).filter(
						(r) =>
							r.kind === 'integration-published' &&
							r.operationId === prepared.operation.id &&
							r.payload.assemblyReceiptId === prepared.receipt.id,
					)
					if (published.length > 1)
						throw new Error('Competing published integration history; preserve without another effect.')
					if (published[0]) {
						await acceptWorkflowSliceIntegration(phases, prepared, published[0])
						return { progress: true, reasons: [] }
					}
					return publishWorkflowHostIntegration(phases, prepared, context.shippingRequest?.id)
				}
			}
			return {
				progress: false,
				reasons: [`Current ${action.kind} phase requires its remaining integration contract.`],
			}
		},
	}
}

export async function runConfiguredWorkflow(
	store: WorkflowStore,
	opts: Parameters<typeof runWorkflow>[1],
	stdout: (s: string) => void,
) {
	const change = opts.mode === 'ship' && opts.changeId ? await store.read(changeSchema, opts.changeId) : null
	const cleanup = () =>
		cleanupWorkflowResources(
			{ store, mode: 'ship', interactive: false, confirm: async () => false, stdout },
			opts.changeId!,
		)
	if (change) {
		const terminal = readChangeTerminalEvidence(change, await store.readHistory(receiptSchema))
		if (terminal?.kind === 'change-abandoned') throw new Error('Aborted Change cannot Ship; use Abort cleanup.')
		if (terminal) return cleanup()
	}
	await runWorkflow(createWorkflowRuntime(store, stdout), opts)
	if (opts.mode === 'ship' && opts.changeId && (await store.read(changeSchema, opts.changeId))?.closedAt)
		await cleanup()
}
