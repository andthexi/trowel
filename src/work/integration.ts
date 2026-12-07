import { createHash, randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
import { fileURLToPath } from 'node:url'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	candidateSchema,
	changeSchema,
	decisionSchema,
	operationSchema,
	operationPipe,
	outputChunkSchema,
	pullRequestSchema,
	receiptSchema,
	resourceSchema,
	type CandidateRecord,
	type OperationRecord,
	type ReceiptRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { DeliveryPr, GhDeliveryOps } from '../utils/gh-ops.ts'
import { createRepoGit, type GitAssembly, type GitAssemblyRequest } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { observeCurrentAssessmentSource } from './assessment.ts'
import { admitPlannedBranchOperation } from './branch-intent.ts'
import { assertOwningExecutionConfig, prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { listCurrentFindings } from './findings.ts'
import { assertCurrentCandidateGate, type GateRunRequest } from './gates.ts'
import { readExactOperationCheckpointProducer } from './operations.ts'
import { holdUnacknowledgedClaims, withInvocationClaim } from './ownership.ts'
import { managedFeedbackHolds } from './pr-flow.ts'
import { withPublicationFence } from './publication-fence.ts'
import { isCurrentOperationRevision } from './revisions.ts'

const instructions =
	'Assemble the exact host-selected integration source/base/method; preserve failures; never publish.'
const objectId = v
	.string()
	.pipe(v.custom((value) => /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(value), 'must be a complete Git object ID'))

const commitPipe = v.object({ sha: objectId, tree: objectId, parents: v.array(objectId) })
const assembledPipe = v.object({
	source: commitPipe,
	base: commitPipe,
	method: v.in(['merge', 'squash', 'rebase'] as const),
	recipe: v.object({ kind: v.in(['merge', 'squash', 'cherry-pick'] as const), commits: v.array(objectId) }),
	tree: objectId,
	outcome: v.in(['assembled', 'no-diff'] as const),
	commit: commitPipe,
})
function readAssembly(value: unknown): GitAssembly {
	return validateJson(assembledPipe, JSON.stringify(value), 'Immutable integration assembly')
}
const publicationPipe = v.object({
	assemblyReceiptId: receiptSchema.pkField.pipe,
	gateId: v.string(),
	candidateId: candidateSchema.pkField.pipe,
	commit: objectId,
	expectedBase: objectId,
	destinationRef: v.string(),
})

export type PreparedIntegration = {
	operation: OperationRecord
	candidate: CandidateRecord
	attemptId: string
	workspace: string
	receipt: ReceiptRecord
}

function receipt(
	operation: OperationRecord,
	kind: string,
	payload: Record<string, unknown>,
	id: string = randomUUID(),
): ReceiptRecord {
	return {
		id,
		changeId: operation.changeId,
		operationId: operation.id,
		kind,
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload,
		createdAt: new Date().toISOString(),
	}
}

/** Host preparation creates an operation-owned branch/workspace and authentic S3
 * producer. Gate, assessment, approval and publication are deliberately separate. */
export async function prepareIntegration(args: {
	store: WorkflowStore
	implementation: GateRunRequest & { gateId: string }
	operationId: string
	method: 'merge' | 'squash' | 'rebase'
	destinationRef: string
	remoteBase?: string
}): Promise<PreparedIntegration> {
	return withGitReadController(() => prepareIntegrationWithinReader(args))
}

async function prepareIntegrationWithinReader(
	args: Parameters<typeof prepareIntegration>[0],
): Promise<PreparedIntegration> {
	const { store } = args
	const config = await assertOwningExecutionConfig(store)
	const gate = await assertCurrentCandidateGate(args.implementation)
	if (args.method !== config.config.ship.mergeMethod)
		throw new Error('Integration method differs from configured merge method; no assembly or fallback authorized.')
	if ((gate.status !== 'passed' && gate.status !== 'empty') || args.implementation.store !== store)
		throw new Error('Integration needs exact current implementation Gate.')
	const { source, parent, change } = await store.withSession(async () => {
		const source = await store.read(candidateSchema, args.implementation.candidateId)
		const parent = source ? await store.read(operationSchema, source.operationId) : null
		return { source, parent, change: parent ? await store.read(changeSchema, parent.changeId) : null }
	})
	if (
		!source ||
		!parent ||
		!change ||
		change.closedAt !== null ||
		!(await isCurrentOperationRevision(store, parent, change.activeRevisionId))
	)
		throw new Error('Integration source owner/Revision is stale.')
	const git = createRepoGit(store.identity.projectRoot)
	if (
		args.remoteBase &&
		(!args.destinationRef.startsWith('refs/heads/') ||
			(await git.readRemoteBranch(args.destinationRef.slice('refs/heads/'.length))) !== args.remoteBase)
	)
		throw new Error('Exact remote integration base changed; preserve without assembly.')
	const base = args.remoteBase ? await git.fetchCommit(args.remoteBase) : await git.readCommit(args.destinationRef)
	const implementationSource = await git.observeSourceState!(args.implementation.workspace)
	const implementationRefs = await git.readRefInventory()
	const branch = `trowel-integration-${args.operationId}`
	const branchPlans = (await store.readReceiptKinds(['operation-branch-planned'])).filter(
		(r) => r.kind === 'operation-branch-planned' && r.operationId === args.operationId,
	)
	if (branchPlans.length > 1) throw new Error('Competing integration branch intents.')
	const retainedOperation = branchPlans[0]
		? validateJson(operationPipe, JSON.stringify(branchPlans[0].payload.operation), 'Integration branch Operation')
		: null
	const operation: OperationRecord = {
		id: args.operationId,
		changeId: parent.changeId,
		revisionId: change.activeRevisionId!,
		kind: parent.sliceIds.length ? 'sliceMerge' : 'changeMerge',
		sliceIds: [...parent.sliceIds],
		expectedVersion: '1',
		sourceRef: `refs/heads/${branch}`,
		destinationRef: args.destinationRef,
		expectedSource: base.sha,
		expectedBase: base.sha,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: args.remoteBase ? { remoteBase: args.remoteBase } : {},
		updatedAt: retainedOperation?.updatedAt ?? new Date().toISOString(),
	}
	if (retainedOperation && !isDeepStrictEqual(retainedOperation, operation))
		throw new Error('Integration branch intent source/scope/config changed; preserve without replacement.')
	await withInvocationClaim(store, async (invocation) => {
		await holdUnacknowledgedClaims(store, invocation.invocationId)
		await assertCurrentCandidateGate(args.implementation)
		if (await store.read(operationSchema, operation.id))
			throw new Error(
				'Integration Operation already exists; inspect its retained candidate rather than restart assembly.',
			)
		await admitPlannedBranchOperation({
			store,
			operation,
			commit: base.sha,
			purpose: 'integration',
			effect: {
				sourceCandidateId: source.id,
				sourceSha: source.sourceSha,
				sourceOperationId: parent.id,
				method: args.method,
				destinationRef: args.destinationRef,
				remoteBase: args.remoteBase ?? null,
			},
		})
	})
	const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: config.config.turn.copyToWorktree })
	const preparedSource = await git.observeSourceState!(args.implementation.workspace)
	const preparedRefs = await git.readRefInventory()
	if (
		!isDeepStrictEqual({ ...implementationSource, refsSha256: '' }, { ...preparedSource, refsSha256: '' }) ||
		!isDeepStrictEqual(
			preparedRefs.filter((r) => r.ref !== operation.sourceRef),
			implementationRefs.filter((r) => r.ref !== operation.sourceRef),
		) ||
		preparedRefs.filter((r) => r.ref === operation.sourceRef && r.sha === base.sha).length !== 1
	)
		throw new Error(
			'Implementation source/ref inventory changed beyond the exact owned assembly branch; preserve without launch.',
		)
	const attemptId = randomUUID(),
		request: GitAssemblyRequest = {
			source: source.sourceSha,
			base: base.sha,
			method: args.method,
			worktreePath: prepared.worktreePath,
			operationBranch: branch,
		}
	const plan = receipt(operation, 'integration-assembly-planned', {
		request,
		sourceCandidateId: source.id,
		implementationGateId: gate.id,
	})
	await store.insertImmutable(receiptSchema, plan)
	const produced = await runOwnedExecution({
		store,
		git,
		operation,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		attempt: {
			id: attemptId,
			changeId: operation.changeId,
			operationId: operation.id,
			ordinal: '1',
			budget: '0',
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
			consumedAt: new Date().toISOString(),
		},
		destinationKey: args.destinationRef,
		instructions,
		contextSnapshot: { integrationPlanId: plan.id },
		maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
		commitCount: async (workspace) =>
			Number(await git.commitsAhead(await git.resolveRef('HEAD', workspace), base.sha)),
		resolveSelection: async () => ({
			harness: { name: 'trowel-host-integration', model: null },
			configIdentity: 'trowel-host-integration.v1',
			instructions,
			configuredInputSelection: config.config.turn.copyToWorktree,
			contextSnapshot: { integrationPlanId: plan.id },
			beforeLaunch: async () => {
				const actual = await git.observeSourceState!(args.implementation.workspace)
				if (
					!isDeepStrictEqual(actual, preparedSource) ||
					!isDeepStrictEqual((await assertOwningExecutionConfig(store)).config, config.config)
				)
					throw new Error('Implementation source/config advanced before assembly launch.')
				if (
					args.remoteBase
						? (await git.readRemoteBranch(args.destinationRef.slice('refs/heads/'.length))) !== base.sha
						: (await git.readCommit(args.destinationRef)).sha !== base.sha
				)
					throw new Error('Integration base advanced before assembly; preserve planned operation.')
			},
			launch: async ({ outputPath, writeOutput }) => {
				const child = spawnHarness(
					process.execPath,
					[
						fileURLToPath(import.meta.resolve('../utils/git-ops.ts')),
						'--internal-host-assembly',
						outputPath,
						JSON.stringify(request),
					],
					{ cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
				)
				child.stdout?.on('data', (bytes) => {
					void writeOutput('stdout', bytes)
				})
				child.stderr?.on('data', (bytes) => {
					void writeOutput('stderr', bytes)
				})
				const closed = waitForChildClose(child)
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child), closed }
			},
		}),
	})
	if (!produced.candidate) {
		const output = (await store.list(outputChunkSchema))
			.filter((chunk) => chunk.executionId === produced.execution.id)
			.map((chunk) => chunk.payload)
			.join('')
		throw new Error(
			`Integration producer is held: ${produced.execution.outcome}. Preserve workspace ${prepared.worktreePath}.\n${output}`,
		)
	}
	const assemblyResult = validateJson(
		v.object({ assembly: assembledPipe }),
		await readFile(produced.transport.path, 'utf8'),
		'Host assembly output',
	).assembly
	const expected = await git.readCommit(produced.candidate.sourceSha)
	if (
		expected.tree !== assemblyResult.tree ||
		expected.sha !== assemblyResult.commit.sha ||
		assemblyResult.source.sha !== source.sourceSha ||
		assemblyResult.base.sha !== base.sha ||
		assemblyResult.method !== args.method
	)
		throw new Error('Integration assembly/producer binding differs; no publication permitted.')
	const assembled = receipt(operation, 'integration-assembled', {
		planId: plan.id,
		assembly: assemblyResult,
		candidateId: produced.candidate.id,
		attemptId,
		workspace: prepared.worktreePath,
		sourceCandidateId: source.id,
	})
	await store.insertImmutable(receiptSchema, assembled)
	return {
		operation: (await store.read(operationSchema, operation.id))!,
		candidate: produced.candidate,
		attemptId,
		workspace: prepared.worktreePath,
		receipt: assembled,
	}
}

/** No failed/unknown publication is retried automatically. Exact request replay is
 * observational. Native Gate and explicit approval are separate from provider CI. */
export async function publishHostIntegration(args: {
	store: WorkflowStore
	prepared: PreparedIntegration
	gate: GateRunRequest & { gateId: string }
	requestId: string
	requireApproval: boolean
	auditAssessmentId?: string
	shippingRequestId?: string
}): Promise<ReceiptRecord> {
	return withInvocationClaim(args.store, async (invocation) => {
		const { store, prepared } = args
		const config = await assertOwningExecutionConfig(store)
		await holdUnacknowledgedClaims(store, invocation.invocationId)
		const { saved, operation, prior, plans } = await store.withSession(async () => ({
			saved: await store.read(receiptSchema, prepared.receipt.id),
			operation: await store.read(operationSchema, prepared.operation.id),
			prior: await store.read(receiptSchema, args.requestId),
			plans: (await store.readReceiptKinds(['integration-publication-planned'])).filter(
				(r) =>
					r.kind === 'integration-publication-planned' && r.payload.assemblyReceiptId === prepared.receipt.id,
			),
		}))
		if (!saved || saved.kind !== 'integration-assembled' || !isDeepStrictEqual(saved, prepared.receipt))
			throw new Error('Exact integration assembly receipt is missing or changed.')
		const assembly = readAssembly(saved.payload.assembly)
		const git = createRepoGit(store.identity.projectRoot)
		if (!operation || operation.desiredControl !== 'running' || operation.status !== 'pending')
			throw new Error('Integration operation is stopped or held.')
		const destinationRef = operation.destinationRef
		if (!destinationRef?.startsWith('refs/heads/'))
			throw new Error('Host integration needs an exact local destination ref.')
		const payload = {
			assemblyReceiptId: saved.id,
			gateId: args.gate.gateId,
			candidateId: prepared.candidate.id,
			commit: assembly.commit.sha,
			expectedBase: assembly.base.sha,
			destinationRef,
		}
		if (plans.some((p) => p.id !== args.requestId))
			throw new Error('Another publication intent exists; reconcile without another push.')
		if (prior) {
			const validated = validateJson(publicationPipe, JSON.stringify(prior.payload), 'Host publication replay')
			if (
				prior.kind !== 'integration-publication-planned' ||
				prior.operationId !== operation.id ||
				!isDeepStrictEqual(validated, payload)
			)
				throw new Error('Publication request conflicts with immutable intent.')
			const completions = (await store.readReceiptKinds(['integration-published'])).filter(
				(r) => r.kind === 'integration-published' && r.payload.requestId === prior.id,
			)
			if (
				completions.length !== 1 ||
				(await git.readRemoteBranch(destinationRef.slice('refs/heads/'.length))) !== assembly.commit.sha
			)
				throw new Error('Publication outcome unknown; inspect/reconcile without repeating the push.')
			return completions[0]!
		}
		const gate = await assertCurrentCandidateGate(args.gate)
		if (
			saved.payload.candidateId !== prepared.candidate.id ||
			saved.payload.attemptId !== prepared.attemptId ||
			saved.payload.workspace !== prepared.workspace ||
			saved.operationId !== operation.id ||
			prepared.candidate.operationId !== operation.id ||
			!isDeepStrictEqual(await store.read(candidateSchema, prepared.candidate.id), prepared.candidate)
		)
			throw new Error('Prepared host assembly identity differs from immutable record.')
		if (
			args.gate.store !== store ||
			gate.candidateId !== prepared.candidate.id ||
			args.gate.workspace !== prepared.workspace ||
			args.gate.attemptId !== prepared.attemptId ||
			gate.step !== (operation.sliceIds.length ? 'slice-merge' : 'change-merge') ||
			(gate.status !== 'passed' && gate.status !== 'empty')
		)
			throw new Error('Publication Gate is not the exact assembled phase/candidate.')
		if (args.requireApproval) {
			const marker = validateJson(
				v.object({ disposition: v.is('approved' as const) }),
				JSON.stringify(operation.metadata.approvalCheckpoint),
				'Integration native approval',
			)
			const producer = await readExactOperationCheckpointProducer({
				store,
				currentOperation: operation,
				gateContext: {
					changeId: operation.changeId,
					projectRoot: args.gate.projectRoot,
					workspace: args.gate.workspace,
					attemptId: args.gate.attemptId,
					step: args.gate.step,
					gateId: args.gate.gateId,
					candidateId: args.gate.candidateId,
				},
			})
			if (!producer || marker.disposition !== 'approved')
				throw new Error('Integration native approval lacks its exact immutable Decision/checkpoint.')
		}
		const scope = operation.sliceIds.length ? 'slice' : 'change'
		if (args.requireApproval !== config.config.ship.review[scope])
			throw new Error('Caller native approval flag differs from current owning policy.')
		await assertIntegrationAudit({
			store,
			candidateId: prepared.candidate.id,
			auditAssessmentId: args.auditAssessmentId,
			enabled: config.config.work.audit[scope],
		})
		if (
			(await listCurrentFindings({ store, changeId: operation.changeId })).some(
				(f) => f.finding.disposition === 'unresolved',
			)
		)
			throw new Error('Unresolved Findings hold integration publication.')
		const current = await git.readCommit('HEAD', prepared.workspace)
		const currentBase = operation.metadata.remoteBase
			? await git.readRemoteBranch(destinationRef.slice('refs/heads/'.length))
			: (await git.readCommit(destinationRef)).sha
		if (current.sha !== assembly.commit.sha || current.tree !== assembly.tree || currentBase !== assembly.base.sha)
			throw new Error('Assembled source/base advanced; fresh Gate/approval required.')
		const plan = await store.insertImmutable(
			receiptSchema,
			receipt(operation, 'integration-publication-planned', payload, args.requestId),
		)
		return withPublicationFence({
			store,
			operation,
			plan,
			planId: args.requestId,
			shippingRequestId: args.shippingRequestId,
			verify: () => assertCurrentCandidateGate(args.gate),
			effect: async () => {
				if (assembly.outcome !== 'no-diff')
					await git.pushExactWithLease({
						commit: assembly.commit.sha,
						expectedBase: assembly.base.sha,
						destinationBranch: destinationRef.slice('refs/heads/'.length),
						worktreePath: prepared.workspace,
					})
				else if ((await git.readRemoteBranch(destinationRef.slice('refs/heads/'.length))) !== assembly.base.sha)
					throw new Error('No-diff destination advanced; preserve pending publication intent.')
				const result = receipt(operation, 'integration-published', {
					requestId: args.requestId,
					...payload,
					outcome: assembly.outcome,
					landedCommit: assembly.commit.sha,
					landedTree: assembly.tree,
					method: assembly.method,
				})
				await store.insertImmutable(receiptSchema, result)
				return { outcome: 'completed' as const, value: result }
			},
		})
	})
}

export type LandedIntegration = {
	receipt: ReceiptRecord
	landed: string
	baseProven: boolean
	external: boolean
	acceptanceHeld: boolean
}

/** Provider accepts expected head, never expected base/tree. Refresh then record
 * unavoidable base drift distinctly from external bypass; no retry/revert. */
export async function mergeProviderIntegration(args: {
	store: WorkflowStore
	provider: GhDeliveryOps
	prepared: PreparedIntegration
	pullRequestId: string
	gate?: GateRunRequest & { gateId: string }
	requestId: string
	providerTestCommit: string
	requireNativeApproval: boolean
	auditAssessmentId?: string
	shippingRequestId?: string
}): Promise<LandedIntegration> {
	return withInvocationClaim(args.store, async (invocation) => {
		const { store, prepared, provider } = args
		const config = await assertOwningExecutionConfig(store)
		await holdUnacknowledgedClaims(store, invocation.invocationId)
		const { pr, operation, saved } = await store.withSession(async () => ({
			pr: await store.read(pullRequestSchema, args.pullRequestId),
			operation: await store.read(operationSchema, prepared.operation.id),
			saved: await store.read(receiptSchema, prepared.receipt.id),
		}))
		if (
			!pr ||
			!operation ||
			!saved ||
			!isDeepStrictEqual(saved, prepared.receipt) ||
			operation.changeId !== pr.changeId
		)
			throw new Error('Provider integration record/assembly/Operation missing or foreign.')
		const assembly = readAssembly(saved.payload.assembly),
			git = createRepoGit(store.identity.projectRoot)
		const { prior, plans } = await store.withSession(async () => ({
			prior: await store.read(receiptSchema, args.requestId),
			plans: (await store.readReceiptKinds(['provider-merge-planned'])).filter(
				(r) => r.kind === 'provider-merge-planned' && r.payload.pullRequestId === pr.id,
			),
		}))
		if (plans.some((p) => p.id !== args.requestId))
			throw new Error(
				'Another own merge intent exists; reconcile exact request before external attribution or another merge.',
			)
		const actual = await provider.readPr(pr.providerRepo, Number(pr.number))
		const assertTarget = (p: DeliveryPr) => {
			if (
				p.repo !== pr.providerRepo ||
				String(p.number) !== pr.number ||
				p.sourceBranch !== pr.sourceBranch ||
				p.destinationBranch !== pr.destinationBranch ||
				p.destinationRepo !== pr.providerRepo
			)
				throw new Error('Provider integration exact target differs.')
		}
		assertTarget(actual)
		const finish = async (p: DeliveryPr, ownSha: string | null, external: boolean): Promise<LandedIntegration> => {
			if (p.state !== 'merged' || !p.mergeCommit || !p.mergedBy)
				throw new Error('Merged PR lacks exact landed identity/actor; hold.')
			const landed = await git.fetchCommit(p.mergeCommit),
				treeMatches = landed.tree === assembly.tree
			await git.fetchCommit(p.base)
			let baseProven: boolean
			if (assembly.method === 'merge')
				baseProven = isDeepStrictEqual(landed.parents, [assembly.base.sha, assembly.source.sha]) && treeMatches
			else if (assembly.method === 'squash')
				baseProven = isDeepStrictEqual(landed.parents, [assembly.base.sha]) && treeMatches
			else {
				try {
					const [actualReplay, preparedReplay] = await Promise.all([
						git.readLinearReplay(landed.sha, assembly.recipe.commits.length),
						git.readLinearReplay(assembly.commit.sha, assembly.recipe.commits.length),
					])
					baseProven =
						actualReplay[0]!.parents[0] === assembly.base.sha &&
						preparedReplay[0]!.parents[0] === assembly.base.sha &&
						isDeepStrictEqual(
							actualReplay.map((c) => c.tree),
							preparedReplay.map((c) => c.tree),
						) &&
						treeMatches
				} catch {
					baseProven = false
				}
			}
			if (!external && ownSha !== landed.sha)
				throw new Error('Own merge result and landed PR identity differ; unknown action hold.')
			if (!(await git.isAncestor(landed.sha, p.base)))
				throw new Error(
					'Exact landed commit is not proven on the observed destination; hold integration readback.',
				)
			const existing = (await store.readReceiptKinds(['provider-integration-recorded'])).filter(
				(r) => r.kind === 'provider-integration-recorded' && r.payload.pullRequestId === pr.id,
			)
			if (existing.length > 1) throw new Error('Provider integration history is ambiguous.')
			if (existing.length === 1) {
				if (existing[0]!.payload.landed !== landed.sha)
					throw new Error('Landed history changed; preserve and hold.')
				return {
					receipt: existing[0]!,
					landed: landed.sha,
					baseProven: existing[0]!.payload.baseProven === true,
					external: existing[0]!.payload.external === true,
					acceptanceHeld: existing[0]!.payload.acceptanceHeld === true,
				}
			}
			const row = receipt(operation, 'provider-integration-recorded', {
				requestId: args.requestId,
				pullRequestId: pr.id,
				landed: landed.sha,
				landedTree: landed.tree,
				landedParents: landed.parents,
				method: assembly.method,
				approvedBase: assembly.base.sha,
				expectedHead: assembly.source.sha,
				baseProven,
				treeMatches,
				external,
				nativeApproval: external ? 'bypassed' : 'historical-only',
				mergedBy: p.mergedBy,
				destination: p.base,
				postMergeGateRequired: true,
				acceptanceHeld: !external && !baseProven,
			})
			await store.insertImmutable(receiptSchema, row)
			return { receipt: row, landed: landed.sha, baseProven, external, acceptanceHeld: !external && !baseProven }
		}
		if (actual.state === 'closed') throw new Error('Closed unmerged managed PR holds user; no replacement/reopen.')
		if (prior) {
			if (
				prior.kind !== 'provider-merge-planned' ||
				prior.payload.pullRequestId !== pr.id ||
				prior.payload.assemblyReceiptId !== saved.id
			)
				throw new Error('Provider merge request conflicts with immutable intent.')
			const responses = (await store.readReceiptKinds(['provider-merge-response'])).filter(
				(r) => r.kind === 'provider-merge-response' && r.payload.requestId === prior.id,
			)
			if (responses.length !== 1)
				throw new Error('Own merge response unknown; cannot infer ownership from actor or repeat request.')
			return finish(actual, String(responses[0]!.payload.sha), false)
		}
		if (actual.state === 'merged') return finish(actual, null, true)
		if (
			actual.draft ||
			actual.head !== assembly.source.sha ||
			actual.base !== assembly.base.sha ||
			actual.mergeable !== true
		)
			throw new Error('Provider head/base/draft/mergeability advanced or unprovable.')
		if (actual.mergeCommit !== args.providerTestCommit)
			throw new Error('Provider current test merge identity differs from supplied test object; hold.')
		const test = await git.fetchCommit(args.providerTestCommit)
		if (!isDeepStrictEqual(test.parents, [assembly.base.sha, assembly.source.sha]) || test.tree !== assembly.tree)
			throw new Error('Provider test merge object is missing/stale or tree mismatch; no method fallback.')
		if (!args.gate)
			throw new Error(
				'Owned provider merge requires exact current assembled Gate; external provenance does not authorize a new merge.',
			)
		const gate = await assertCurrentCandidateGate(args.gate)
		if (
			args.gate.store !== store ||
			saved.payload.candidateId !== prepared.candidate.id ||
			saved.payload.attemptId !== prepared.attemptId ||
			saved.payload.workspace !== prepared.workspace ||
			saved.operationId !== operation.id ||
			!isDeepStrictEqual(await store.read(candidateSchema, prepared.candidate.id), prepared.candidate) ||
			gate.candidateId !== prepared.candidate.id ||
			args.gate.workspace !== prepared.workspace ||
			args.gate.attemptId !== prepared.attemptId ||
			gate.step !== (operation.sliceIds.length ? 'slice-merge' : 'change-merge') ||
			operation.desiredControl !== 'running' ||
			operation.status !== 'pending'
		)
			throw new Error('Provider merge assembled native Gate/owner differs.')
		if (args.requireNativeApproval)
			validateJson(
				v.object({ disposition: v.is('approved' as const) }),
				JSON.stringify(operation.metadata.approvalCheckpoint),
				'Provider native approval',
			)
		if (
			args.requireNativeApproval &&
			!(await readExactOperationCheckpointProducer({
				store,
				currentOperation: operation,
				gateContext: {
					changeId: operation.changeId,
					projectRoot: args.gate.projectRoot,
					workspace: args.gate.workspace,
					attemptId: args.gate.attemptId,
					step: args.gate.step,
					gateId: args.gate.gateId,
					candidateId: args.gate.candidateId,
				},
			}))
		)
			throw new Error('Exact native approval missing.')
		const scope = operation.sliceIds.length ? 'slice' : 'change'
		if (args.requireNativeApproval !== config.config.ship.review[scope])
			throw new Error('Caller native approval flag differs from current owning policy.')
		await assertIntegrationAudit({
			store,
			candidateId: prepared.candidate.id,
			auditAssessmentId: args.auditAssessmentId,
			enabled: config.config.work.audit[scope],
		})
		const [rules, checks, feedback] = await Promise.all([
			provider.readRules(pr.providerRepo, pr.destinationBranch),
			provider.readChecks(pr.providerRepo, actual.head),
			provider.readFeedback(pr.providerRepo, Number(pr.number)),
		])
		if (rules.queueRequired)
			throw new Error('Repository requires merge queue; direct merge holds without enqueue/bypass.')
		if (
			rules.requiredChecks.some(
				(name) =>
					!checks.some(
						(c) =>
							c.name === name &&
							c.head === actual.head &&
							c.status === 'completed' &&
							(c.conclusion === 'success' || c.conclusion === 'neutral' || c.conclusion === 'skipped'),
					),
			)
		)
			throw new Error('Repository checks missing/failed/stale.')
		const reviews = new Map<string, (typeof feedback)[number]>()
		for (const f of feedback
			.filter((f) => f.kind === 'review')
			.sort((a, b) => (a.updatedAt ?? '').localeCompare(b.updatedAt ?? '')))
			reviews.set(f.author, f)
		if (
			[...reviews.values()].some((f) => f.state === 'CHANGES_REQUESTED') ||
			[...reviews.values()].filter((f) => f.state === 'APPROVED' && f.commit === actual.head).length <
				rules.requiredApprovals
		)
			throw new Error('Repository review requirement holds; not native approval.')
		if (
			(await managedFeedbackHolds({ store, provider, pullRequestId: pr.id })).length ||
			(await listCurrentFindings({ store, changeId: pr.changeId })).some(
				(f) => f.finding.disposition === 'unresolved',
			)
		)
			throw new Error('Untriaged feedback or unresolved Findings hold merge.')
		const fresh = await provider.readPr(pr.providerRepo, Number(pr.number))
		assertTarget(fresh)
		if (
			!isDeepStrictEqual(fresh, actual) ||
			!isDeepStrictEqual(await provider.readFeedback(pr.providerRepo, Number(pr.number)), feedback) ||
			!isDeepStrictEqual(await provider.readRules(pr.providerRepo, pr.destinationBranch), rules) ||
			!isDeepStrictEqual(await provider.readChecks(pr.providerRepo, actual.head), checks)
		)
			throw new Error('Final provider readiness changed; no stale merge admission.')
		await assertCurrentCandidateGate(args.gate)
		const plan = await store.insertImmutable(
			receiptSchema,
			receipt(
				operation,
				'provider-merge-planned',
				{
					pullRequestId: pr.id,
					assemblyReceiptId: saved.id,
					head: actual.head,
					base: actual.base,
					method: assembly.method,
					gateId: gate.id,
					providerTestCommit: test.sha,
				},
				args.requestId,
			),
		)
		return withPublicationFence({
			store,
			operation,
			plan,
			planId: args.requestId,
			shippingRequestId: args.shippingRequestId,
			verify: () => assertCurrentCandidateGate(args.gate!),
			effect: async () => {
				const finalPr = await provider.readPr(pr.providerRepo, Number(pr.number))
				const [finalFeedback, finalRules, finalChecks] = await Promise.all([
					provider.readFeedback(pr.providerRepo, Number(pr.number)),
					provider.readRules(pr.providerRepo, pr.destinationBranch),
					provider.readChecks(pr.providerRepo, actual.head),
				])
				if (
					!isDeepStrictEqual(finalPr, actual) ||
					!isDeepStrictEqual(finalFeedback, feedback) ||
					!isDeepStrictEqual(finalRules, rules) ||
					!isDeepStrictEqual(finalChecks, checks)
				)
					return {
						outcome: 'refused' as const,
						reason: 'Provider readiness changed immediately before merge',
						evidence: {
							providerRepo: pr.providerRepo,
							number: pr.number,
							expected: { pr: actual, feedback, rules, checks },
							actual: { pr: finalPr, feedback: finalFeedback, rules: finalRules, checks: finalChecks },
						},
					}
				const response = await provider.mergeExactPr(
					pr.providerRepo,
					Number(pr.number),
					actual.head,
					assembly.method,
				)
				if (!response.merged)
					return {
						outcome: 'refused' as const,
						reason: response.message,
						evidence: {
							providerRepo: pr.providerRepo,
							number: pr.number,
							head: actual.head,
							base: actual.base,
							method: assembly.method,
							response,
						},
					}
				await store.insertImmutable(
					receiptSchema,
					receipt(operation, 'provider-merge-response', {
						requestId: args.requestId,
						sha: response.sha,
						message: response.message,
					}),
				)
				return {
					outcome: 'completed' as const,
					value: await finish(await provider.readPr(pr.providerRepo, Number(pr.number)), response.sha, false),
				}
			},
		})
	})
}

async function assertIntegrationAudit(args: {
	store: WorkflowStore
	candidateId: string
	auditAssessmentId?: string
	enabled: boolean
}) {
	if (!args.enabled) return
	if (!args.auditAssessmentId) throw new Error('Enabled integration audit requires current independent assessment.')
	const audit = await observeCurrentAssessmentSource({
		store: args.store,
		assessmentId: args.auditAssessmentId,
		git: createRepoGit(args.store.identity.projectRoot),
	})
	if (
		audit.assessment.role !== 'audit' ||
		audit.assessment.candidateId !== args.candidateId ||
		audit.assessment.report.result !== 'pass'
	)
		throw new Error('Integration audit is not current/pass for assembled Candidate.')
}

/** Landed acceptance is not retroactive merge approval. Current post-merge
 * verification and Findings still apply; no remediation to Target is authorized. */
export async function acceptLandedIntegration(args: {
	store: WorkflowStore
	integrationId: string
	gate: GateRunRequest & { gateId: string }
	provider: GhDeliveryOps
	checkpointId?: string
	decisionId?: string
	auditAssessmentId?: string
}): Promise<ReceiptRecord> {
	return withGitReadController(() => acceptLandedIntegrationWithinReader(args))
}

async function acceptLandedIntegrationWithinReader(args: Parameters<typeof acceptLandedIntegration>[0]) {
	const integration = await args.store.read(receiptSchema, args.integrationId)
	if (!integration || integration.kind !== 'provider-integration-recorded')
		throw new Error('Landed integration evidence missing.')
	const config = await assertOwningExecutionConfig(args.store)
	const pr = await args.store.read(pullRequestSchema, String(integration.payload.pullRequestId))
	if (!pr || pr.changeId !== integration.changeId) throw new Error('Landed PR identity missing.')
	const currentPr = await args.provider.readPr(pr.providerRepo, Number(pr.number))
	if (
		currentPr.state !== 'merged' ||
		currentPr.repo !== pr.providerRepo ||
		String(currentPr.number) !== pr.number ||
		currentPr.sourceBranch !== pr.sourceBranch ||
		currentPr.destinationBranch !== pr.destinationBranch ||
		currentPr.mergeCommit !== integration.payload.landed ||
		currentPr.base !== integration.payload.landed
	)
		throw new Error(
			'Destination advanced or exact landed PR changed; invalidate affected evidence, not original merge provenance.',
		)
	const [rules, checks, feedback] = await Promise.all([
		args.provider.readRules(pr.providerRepo, pr.destinationBranch),
		args.provider.readChecks(pr.providerRepo, currentPr.head),
		args.provider.readFeedback(pr.providerRepo, Number(pr.number)),
	])
	if (
		rules.requiredChecks.some(
			(name) =>
				!checks.some(
					(c) =>
						c.name === name &&
						c.head === currentPr.head &&
						c.status === 'completed' &&
						['success', 'neutral', 'skipped'].includes(c.conclusion ?? ''),
				),
		)
	)
		throw new Error('Landed acceptance repository checks missing/failed/stale.')
	const latestReviews = new Map<string, (typeof feedback)[number]>()
	for (const f of feedback
		.filter((f) => f.kind === 'review')
		.sort((a, b) => (a.updatedAt ?? '').localeCompare(b.updatedAt ?? '')))
		latestReviews.set(f.author, f)
	if (
		[...latestReviews.values()].some((f) => f.state === 'CHANGES_REQUESTED') ||
		[...latestReviews.values()].filter((f) => f.state === 'APPROVED' && f.commit === currentPr.head).length <
			rules.requiredApprovals
	)
		throw new Error('Landed repository review requirements unresolved.')
	if (
		(
			await managedFeedbackHolds({
				store: args.store,
				provider: args.provider,
				pullRequestId: pr.id,
				landedAcceptance: true,
			})
		).length
	)
		throw new Error(
			'Untriaged/blocking landed feedback holds acceptance; native bypass waives none of these holds.',
		)
	const gate = await assertCurrentCandidateGate(args.gate),
		candidate = await args.store.read(candidateSchema, gate.candidateId)
	if (
		!candidate ||
		args.gate.store !== args.store ||
		gate.step !== 'post-merge' ||
		candidate.sourceSha !== integration.payload.landed ||
		gate.changeId !== integration.changeId ||
		(gate.status !== 'passed' && gate.status !== 'empty')
	)
		throw new Error('Exact landed post-merge Gate required; historical assembly Gate cannot accept landing.')
	await assertIntegrationAudit({
		store: args.store,
		candidateId: candidate.id,
		auditAssessmentId: args.auditAssessmentId,
		enabled: config.config.work.audit[pr.sliceId === null ? 'change' : 'slice'],
	})
	if (
		(await listCurrentFindings({ store: args.store, changeId: integration.changeId })).some(
			(f) => f.finding.disposition === 'unresolved',
		)
	)
		throw new Error('Landed Findings require user-authorized remediation; no automatic Target patch.')
	if (integration.payload.acceptanceHeld === true) {
		const checkpoint = args.checkpointId ? await args.store.read(receiptSchema, args.checkpointId) : null
		const decision = args.decisionId ? await args.store.read(decisionSchema, args.decisionId) : null
		const decisions = (await args.store.readHistory(decisionSchema)).filter(
			(d) => d.checkpointId === checkpoint?.id,
		)
		const decisionReceipts = (await args.store.readReceiptKinds(['landed-acceptance-decided'])).filter(
			(r) => r.kind === 'landed-acceptance-decided' && r.payload.checkpointId === checkpoint?.id,
		)
		const expectedDigest = createHash('sha256')
			.update(JSON.stringify({ integrationId: integration.id, landed: candidate.sourceSha, gateId: gate.id }))
			.digest('hex')
		if (
			!checkpoint ||
			checkpoint.kind !== 'landed-acceptance-checkpoint' ||
			checkpoint.payload.digest !== expectedDigest ||
			checkpoint.payload.integrationId !== integration.id ||
			!decision ||
			decision.kind !== 'landed-acceptance' ||
			decision.checkpointId !== checkpoint.id ||
			decision.digest !== expectedDigest ||
			decision.disposition !== 'approved' ||
			decision.changeId !== integration.changeId ||
			decisions.length !== 1 ||
			decisionReceipts.length !== 1 ||
			decisionReceipts[0]!.payload.decisionId !== decision.id ||
			decisionReceipts[0]!.payload.digest !== expectedDigest ||
			decisionReceipts[0]!.payload.disposition !== 'approved'
		)
			throw new Error('Changed/unproven own merge base requires exact human landed-code acceptance.')
	}
	const operation = await args.store.read(operationSchema, candidate.operationId)
	if (!operation) throw new Error('Landed verification Operation missing.')
	const row = receipt(operation, 'provider-integration-accepted', {
		integrationId: integration.id,
		landed: candidate.sourceSha,
		postMergeGateId: gate.id,
		humanDecisionId: args.decisionId ?? null,
	})
	await assertCurrentCandidateGate(args.gate)
	if (
		!isDeepStrictEqual(await args.provider.readPr(pr.providerRepo, Number(pr.number)), currentPr) ||
		!isDeepStrictEqual(await args.provider.readRules(pr.providerRepo, pr.destinationBranch), rules) ||
		!isDeepStrictEqual(await args.provider.readChecks(pr.providerRepo, currentPr.head), checks) ||
		!isDeepStrictEqual(await args.provider.readFeedback(pr.providerRepo, Number(pr.number)), feedback)
	)
		throw new Error('Landed external readiness advanced before acceptance; hold.')
	return args.store.insertImmutable(receiptSchema, row)
}

export async function displayLandedAcceptance(args: { store: WorkflowStore; integrationId: string; gateId: string }) {
	const integration = await args.store.read(receiptSchema, args.integrationId)
	if (!integration || integration.kind !== 'provider-integration-recorded')
		throw new Error('Landed integration missing.')
	const payload = { integrationId: integration.id, landed: integration.payload.landed, gateId: args.gateId }
	const digest = createHash('sha256').update(JSON.stringify(payload)).digest('hex')
	const row: ReceiptRecord = {
		id: randomUUID(),
		changeId: integration.changeId,
		operationId: integration.operationId,
		kind: 'landed-acceptance-checkpoint',
		sourceId: integration.sourceId,
		baseId: integration.baseId,
		payload: { ...payload, digest },
		createdAt: new Date().toISOString(),
	}
	await args.store.insertImmutable(receiptSchema, row)
	return row
}

export async function decideLandedAcceptance(args: {
	store: WorkflowStore
	checkpointId: string
	disposition: 'approved' | 'rejected'
	decidedBy: string
}) {
	const input = validateJson(
		v.object({
			checkpointId: receiptSchema.pkField.pipe,
			disposition: v.in(['approved', 'rejected'] as const),
			decidedBy: v.string().pipe(v.custom((s) => s.trim().length > 0, 'must name actor')),
		}),
		JSON.stringify({ checkpointId: args.checkpointId, disposition: args.disposition, decidedBy: args.decidedBy }),
		'Landed decision',
	)
	return args.store.withSession(async () => {
		const checkpoint = await args.store.read(receiptSchema, input.checkpointId)
		if (!checkpoint || checkpoint.kind !== 'landed-acceptance-checkpoint')
			throw new Error('Exact landed checkpoint missing.')
		const integration = await args.store.read(receiptSchema, String(checkpoint.payload.integrationId))
		if (
			!integration ||
			integration.payload.landed !== checkpoint.payload.landed ||
			integration.changeId !== checkpoint.changeId
		)
			throw new Error('Landed checkpoint identity differs.')
		const expectedDigest = createHash('sha256')
			.update(
				JSON.stringify({
					integrationId: integration.id,
					landed: integration.payload.landed,
					gateId: checkpoint.payload.gateId,
				}),
			)
			.digest('hex')
		if (expectedDigest !== checkpoint.payload.digest)
			throw new Error('Landed checkpoint digest differs from exact immutable payload.')
		const prior = (await args.store.readHistory(decisionSchema)).filter((d) => d.checkpointId === checkpoint.id)
		if (prior.length) {
			if (
				prior.length !== 1 ||
				prior[0]!.disposition !== input.disposition ||
				prior[0]!.decidedBy !== input.decidedBy
			)
				throw new Error('Landed decision conflicts with immutable history.')
			return prior[0]!
		}
		const decision = {
			id: randomUUID(),
			changeId: checkpoint.changeId,
			kind: 'landed-acceptance',
			checkpointId: checkpoint.id,
			digest: String(checkpoint.payload.digest),
			disposition: input.disposition,
			decidedBy: input.decidedBy,
			createdAt: new Date().toISOString(),
		}
		await args.store.insertImmutable(decisionSchema, decision)
		await args.store.insertImmutable(receiptSchema, {
			...checkpoint,
			id: randomUUID(),
			kind: 'landed-acceptance-decided',
			payload: {
				checkpointId: checkpoint.id,
				decisionId: decision.id,
				digest: decision.digest,
				disposition: decision.disposition,
			},
			createdAt: decision.createdAt,
		})
		return decision
	})
}

/** Exact landed observation uses a new host-owned producer on a retained branch,
 * not a fabricated Candidate/Gate or a patch to Target. */
export async function prepareLandedVerification(args: {
	store: WorkflowStore
	integrationId: string
	operationId: string
}) {
	return withGitReadController(() => prepareLandedVerificationWithinReader(args))
}

async function prepareLandedVerificationWithinReader(args: Parameters<typeof prepareLandedVerification>[0]) {
	const { store } = args,
		config = await assertOwningExecutionConfig(store)
	const integration = await store.read(receiptSchema, args.integrationId)
	if (!integration || integration.kind !== 'provider-integration-recorded')
		throw new Error('Landed verification requires recorded integration.')
	const original = integration.operationId ? await store.read(operationSchema, integration.operationId) : null
	const change = await store.read(changeSchema, integration.changeId)
	if (!original || !change || change.closedAt !== null) throw new Error('Landed owner missing or closed.')
	const landed = validateJson(objectId, JSON.stringify(integration.payload.landed), 'Landed commit'),
		git = createRepoGit(store.identity.projectRoot)
	const branch = `trowel-landed-${args.operationId}`
	const plans = (await store.readReceiptKinds(['operation-branch-planned'])).filter(
		(r) => r.kind === 'operation-branch-planned' && r.operationId === args.operationId,
	)
	if (plans.length > 1) throw new Error('Competing landed branch intents; preserve.')
	const retained = plans[0]
		? validateJson(operationPipe, JSON.stringify(plans[0].payload.operation), 'Landed branch Operation')
		: null
	const operation: OperationRecord = {
		...original,
		id: args.operationId,
		kind: 'postMerge',
		revisionId: change.activeRevisionId!,
		sourceRef: `refs/heads/${branch}`,
		expectedSource: landed,
		expectedBase: landed,
		attemptCount: '0',
		metadata: {},
		updatedAt: retained?.updatedAt ?? new Date().toISOString(),
	}
	if (retained && !isDeepStrictEqual(retained, operation))
		throw new Error('Landed branch intent differs from recorded source/scope; preserve.')
	await withInvocationClaim(store, async () => {
		if (await store.read(operationSchema, operation.id))
			throw new Error('Landed Operation already admitted; retain exact observer without a replacement launch.')
		await admitPlannedBranchOperation({
			store,
			operation,
			commit: landed,
			purpose: 'landed-verification',
			effect: { integrationId: integration.id, landed },
		})
	})
	const prepared = await prepareOwnedWorktree({
			store,
			operation,
			copyToWorktree: config.config.turn.copyToWorktree,
		}),
		attemptId = randomUUID()
	const instructions = 'Observe exact landed code without modification.'
	const produced = await runOwnedExecution({
		store,
		git,
		operation,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		attempt: {
			id: attemptId,
			changeId: operation.changeId,
			operationId: operation.id,
			ordinal: '1',
			budget: '0',
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
			consumedAt: new Date().toISOString(),
		},
		instructions,
		contextSnapshot: { integrationId: integration.id },
		destinationKey: operation.destinationRef!,
		maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
		commitCount: async () => 0,
		resolveSelection: async () => ({
			harness: { name: 'trowel-host-observer', model: null },
			instructions,
			configIdentity: 'landed-observer.v1',
			configuredInputSelection: config.config.turn.copyToWorktree,
			contextSnapshot: {},
			launch: async ({ outputPath }) => {
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.notes='Exact landed observation; no changes.';fs.writeFileSync(p,JSON.stringify(o))",
						outputPath,
					],
					{ cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
				)
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child), closed: waitForChildClose(child) }
			},
		}),
	})
	if (!produced.candidate || produced.candidate.sourceSha !== landed || produced.resource.state !== 'released')
		throw new Error('Landed observation lacks authentic stopped producer; preserve workspace.')
	if ((await store.list(resourceSchema)).some((r) => r.operationId === operation.id && r.state !== 'released'))
		throw new Error('Landed resource still held.')
	return { operation, candidate: produced.candidate, attemptId, workspace: prepared.worktreePath }
}
