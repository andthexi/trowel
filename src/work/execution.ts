import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, mkdir, open, readFile, realpath, unlink } from 'node:fs/promises'
import path from 'node:path'
import { Writable } from 'node:stream'
import { StringDecoder } from 'node:string_decoder'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import { observeCurrentAssessmentSource, type AssessmentHostLaunch } from './assessment.ts'
import { compareSourceObservations, observeCandidateSourceFreshness, type SourceActor, type SourceComparison } from './candidate-source.ts'
import { executionTransportOutputPipe, producerTransportExemptions, readStoppedAttemptContinuation, readProducerTransport, readProducerTransportChain, type CanonicalProducerTransport } from './execution-transports.ts'
import { assertGateCommandHistory } from './gate-command-history.ts'
import { assertStopAcknowledged, holdUnacknowledgedClaims, isExactHumanConfirmationReceipt, isExactUnknownWriterCheckpoint, newWriterClaim, readNeverLaunchedCessation, readNeverLaunchedCessationProof, readPhysicalTransport, readWriterClaim, type InvocationContext, type WriterClaim, withInvocationClaim } from './ownership.ts'
import { readHistoricalFailedGate, readRecoveryReservation } from './recovery.ts'
import { isCurrentOperationRevision } from './revisions.ts'
import { parseExecutionReport, parseWorkflowReport, type ImplementationReport, type TurnOut } from './verdict.ts'
import { ensureWorktree, explicitEmptyInputSnapshot, observeAppliedInputContents, parseInputApplicationSnapshot, type AppliedInputObservation, type InputApplicationSnapshot } from './worktrees.ts'
import { loadConfig, pathForProject, resolveStoragePath } from '../config/config.ts'
import { parseConfigJson } from '../config/schema.ts'
import { registerOutputFlusher, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import type { HarnessSpawnHandle } from '../harnesses/types.ts'
import { attemptPipe, attemptSchema, candidateSchema, changeSchema, executionSchema, failureEpisodeSchema, gateSchema, operationSchema, receiptSchema, resourceSchema, type AttemptRecord, type CandidateRecord, type ChangeRecord, type ExecutionRecord, type OperationRecord, type ReceiptRecord, type ResourceRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit, type GitOps, type SourceStateObservation, type SourceTransportExemption } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'

export type OutputChannel = 'stdout' | 'stderr'
export type OwnedTransportReceipt = { executionId: string; path: string; identity: { dev: number; ino: number }; initialSha256: string; finalSha256?: string }
type ExecutionTransportValue = { schema: 'trowel.execution-output.v1'; executionId: string; operationId: string; revisionId: string; sourceId: string | null; baseId: string | null; verdict: string; notes?: string; explanation?: string }
type TransportReadResult = { status: 'ready'; output: ExecutionTransportValue; sha256: string } | { status: 'missing' | 'malformed' | 'stale'; reason: string }
type OutputAppender = (stream: OutputChannel, sequence: string, text: string) => Promise<void>

export type ExecutionLaunchSelection = {
	harness: { name: string; model: string | null; profile?: string | null }
	instructions: string
	contextSnapshot: Record<string, unknown>
	configIdentity: string
	configuredInputSelection?: string[]
	beforeLaunch?: () => Promise<void>
	beforeRetainedLaunch?: (launch: AssessmentHostLaunch) => Promise<void>
	launch: (args: { outputPath: string; writeOutput: (stream: OutputChannel, chunk: Buffer | string) => Promise<void> }) => Promise<HarnessSpawnHandle>
}

export type ExecutionWorkspaceBinding = Readonly<{
	projectRoot: string
	projectId: string
	storeFilePath: string
	workspacePath: string
	branch: string
}>

export async function resolveActualExecutionWorkspaceBinding(args: {
	store: WorkflowStore
	workspacePath: string
	sourceRef: string | null
	owningProjectRoot?: string
}): Promise<ExecutionWorkspaceBinding> {
	const identity = args.store.identity
	const projectRoot = await realpath(identity.projectRoot)
	const storeFilePath = await realpath(identity.filePath)
	if (args.owningProjectRoot !== undefined) {
		const suppliedOwnerRoot = await realpath(args.owningProjectRoot)
		if (suppliedOwnerRoot !== projectRoot)
			throw new Error(`Owning project root '${suppliedOwnerRoot}' does not match Repo project root '${projectRoot}'.`)
	}

	const workspacePath = await realpath(args.workspacePath)
	if (path.resolve(args.workspacePath) !== workspacePath)
		throw new Error(`Execution workspace path '${args.workspacePath}' is not its registered physical path '${workspacePath}'.`)
	const worktrees = await createRepoGit(projectRoot).worktreeList()
	const registered = await Promise.all(worktrees.map(async (worktree) => ({ ...worktree, physicalPath: await realpath(worktree.path) })))
	const actual = registered.find((worktree) => worktree.physicalPath === workspacePath)
	if (!actual) throw new Error(`Execution workspace '${workspacePath}' is not registered in the owning Repo's Git worktree list.`)
	if (!actual.branch) throw new Error(`Execution workspace '${workspacePath}' is detached; a registered branch is required.`)
	if (args.sourceRef !== `refs/heads/${actual.branch}`)
		throw new Error(`Execution workspace registered branch 'refs/heads/${actual.branch}' does not match operation source ref '${args.sourceRef}'.`)
	const binding: ExecutionWorkspaceBinding = Object.freeze({ projectRoot, projectId: identity.projectId, storeFilePath, workspacePath, branch: actual.branch })
	return binding
}

export async function resolveExecutionWorkspaceBinding(args: {
	store: WorkflowStore
	workspacePath: string
	sourceRef: string | null
	requiredBinding?: ExecutionWorkspaceBinding
	owningProjectRoot?: string
}): Promise<ExecutionWorkspaceBinding> {
	const binding = await resolveActualExecutionWorkspaceBinding({ ...args, owningProjectRoot: args.owningProjectRoot })
	if (args.requiredBinding && !executionWorkspaceBindingsEqual(args.requiredBinding, binding))
		throw new Error('Current Repo/worktree/branch binding differs from the original execution binding.')
	return binding
}

export function executionWorkspaceBindingsEqual(left: ExecutionWorkspaceBinding, right: ExecutionWorkspaceBinding): boolean {
	return left.projectRoot === right.projectRoot && left.projectId === right.projectId && left.storeFilePath === right.storeFilePath && left.workspacePath === right.workspacePath && left.branch === right.branch
}

const executionWorkspaceBindingPipe = v.object({
	projectRoot: v.string(),
	projectId: v.string(),
	storeFilePath: v.string(),
	workspacePath: v.string(),
	branch: v.string(),
})

function persistedWorkspaceBindingMatches(value: unknown, binding: ExecutionWorkspaceBinding): boolean {
	const result = v.validate(executionWorkspaceBindingPipe, value)
	return result.valid && executionWorkspaceBindingsEqual(result.value, binding)
}

function candidateTerminalBindingsMatch(args: {
	operation: OperationRecord | null
	change: ChangeRecord | null
	currentRevisionAdmitted: boolean
	attempt: AttemptRecord | null
	resource: ResourceRecord | null
	claim: WriterClaim | null
	transportPath: string
	expectedResourceId: string
	expectedOperation: OperationRecord
	expectedAttempt: AttemptRecord
	expectedExecutionId: string
	expectedInvocationId: string
	expectedAttemptOrdinal: string
	expectedDestinationKey: string
	workspaceBinding: ExecutionWorkspaceBinding
	transportIdentity: OwnedTransportReceipt['identity']
	appliedInventory: string[]
	inputApplicationKey: string
}): boolean {
	const observedTransport = args.resource?.metadata['transport']
	const transportValid = typeof observedTransport === 'object' && observedTransport !== null
		&& 'path' in observedTransport && observedTransport.path === args.transportPath
		&& 'identity' in observedTransport && typeof observedTransport.identity === 'object' && observedTransport.identity !== null
		&& 'dev' in observedTransport.identity && observedTransport.identity.dev === args.transportIdentity.dev
		&& 'ino' in observedTransport.identity && observedTransport.identity.ino === args.transportIdentity.ino
	const currentOperation = args.operation
	const currentChange = args.change
	const currentAttempt = args.attempt
	const currentResource = args.resource
	const currentClaim = args.claim
	return Boolean(currentOperation
		&& currentOperation.id === args.expectedOperation.id && currentOperation.changeId === args.expectedOperation.changeId
		&& currentOperation.revisionId === args.expectedOperation.revisionId && currentOperation.expectedVersion === args.expectedOperation.expectedVersion
		&& currentOperation.sourceRef === args.expectedOperation.sourceRef && currentOperation.expectedSource === args.expectedOperation.expectedSource
		&& currentOperation.expectedBase === args.expectedOperation.expectedBase && currentOperation.desiredControl === 'running'
		&& currentOperation.status === args.expectedOperation.status && currentOperation.attemptCount === args.expectedAttemptOrdinal
		&& currentOperation.kind === args.expectedOperation.kind && JSON.stringify(currentOperation.sliceIds) === JSON.stringify(args.expectedOperation.sliceIds)
		&& JSON.stringify(currentOperation.metadata) === JSON.stringify(args.expectedOperation.metadata)
		&& BigInt(currentOperation.attemptCount) >= BigInt(args.expectedAttemptOrdinal)
		&& currentChange?.id === args.expectedOperation.changeId && args.currentRevisionAdmitted && currentChange.closedAt === null
		&& currentAttempt?.id === args.expectedAttempt.id && currentAttempt.operationId === args.expectedOperation.id
		&& currentAttempt.changeId === args.expectedOperation.changeId && currentAttempt.ordinal === args.expectedAttemptOrdinal
		&& currentAttempt.consumedAt === args.expectedAttempt.consumedAt && currentAttempt.budget === args.expectedAttempt.budget
		&& currentAttempt.recoveryEpisodeId === args.expectedAttempt.recoveryEpisodeId && currentAttempt.reworkEpisodeId === args.expectedAttempt.reworkEpisodeId
		&& currentAttempt.grantId === args.expectedAttempt.grantId
		&& currentResource?.id === args.expectedResourceId && currentResource.state === 'active'
		&& currentResource.operationId === args.expectedOperation.id && currentResource.changeId === args.expectedOperation.changeId
		&& currentResource.executionId === args.expectedExecutionId && currentResource.ownerInvocationId === args.expectedInvocationId
		&& currentResource.path === args.workspaceBinding.workspacePath && currentResource.branch === args.workspaceBinding.branch
		&& currentResource.metadata.destinationKey === args.expectedDestinationKey
		&& JSON.stringify(currentResource.inventory) === JSON.stringify(args.appliedInventory)
		&& currentResource.metadata.inputApplicationKey === args.inputApplicationKey
		&& persistedWorkspaceBindingMatches(currentResource.metadata.workspaceBinding, args.workspaceBinding) && transportValid
		&& currentClaim?.resourceId === args.expectedResourceId && currentClaim.operationId === args.expectedOperation.id
		&& currentClaim.executionId === args.expectedExecutionId && currentClaim.invocationId === args.expectedInvocationId
		&& currentClaim.attemptId === args.expectedAttempt.id && currentClaim.revisionId === args.expectedOperation.revisionId
		&& currentClaim.phase === 'running')
}

export type RetainedCandidateEntry = { kind: 'retained-candidate'; candidateId: string; producerExecutionId: string; producerResourceId: string; producerTerminalReceiptId: string; candidateReceiptId: string; planId: string; assessmentId: string; assessmentReceiptId: string; findingId?: string }
export type ExecutionContinuation = { kind: 'new' } | { kind: 'continue'; resourceId: string; executionId: string; checkpointId: string }

export type OwnedExecutionArgs = {
	store: WorkflowStore
	git: GitOps
	operation: OperationRecord
	attempt: AttemptRecord
	continuation?: ExecutionContinuation
	retainedCandidate?: RetainedCandidateEntry
	workspacePath: string
	inputApplicationReceiptId?: string
	workspaceBinding?: ExecutionWorkspaceBinding
	destinationKey: string
	instructions: string
	contextSnapshot: Record<string, unknown>
	resolveSelection: () => Promise<ExecutionLaunchSelection>
	maxConcurrent: number
	commitCount: (worktreePath: string) => Promise<number>
	onStopIntent?: (child: HarnessSpawnHandle['child']) => void
	checkControl?: () => Promise<'running' | 'stopping' | 'stopped'>
	beforeDispatch?: () => Promise<void>
}

export type OwnedExecutionResult = { execution: ExecutionRecord; resource: ResourceRecord; verdict: TurnOut | null; source: SourceComparison; stopRequested: boolean; transport: OwnedTransportReceipt; candidate: CandidateRecord | null }

const executionOutputPipe = executionTransportOutputPipe

export async function continueOwnedExecution(args: Omit<OwnedExecutionArgs, 'continuation'> & { resourceId: string; executionId: string; checkpointId: string }): Promise<OwnedExecutionResult> {
	const { resourceId, executionId, checkpointId, ...executionArgs } = args
	assertRequestedAttemptOwner(executionArgs)
	// A refusing preflight must not commit even a read-only adapter session.
	return withExecutionStopIntent((stopFlag) => withGitReadController(async () => {
		const selected = await readContinuationAdmission({ ...executionArgs, continuation: { kind: 'continue', resourceId, executionId, checkpointId } })
		return withInvocationClaim(executionArgs.store, async (invocation) => executeWithinClaim({ ...executionArgs, continuation: { kind: 'continue', resourceId, executionId, checkpointId } }, invocation, stopFlag, selected))
	}))
}

export async function runOwnedExecution(args: OwnedExecutionArgs): Promise<OwnedExecutionResult> {
	assertRequestedAttemptOwner(args)
	return withExecutionStopIntent((stopFlag) => withGitReadController(async () => {
		if (args.retainedCandidate) await assertOwningExecutionConfig(args.store)
		const selected = args.continuation?.kind === 'continue' ? await readContinuationAdmission(args) : undefined
		return withInvocationClaim(args.store, async (invocation) => executeWithinClaim(args, invocation, stopFlag, selected))
	}))
}

function assertRequestedAttemptOwner(args: OwnedExecutionArgs): void {
	if (args.attempt.changeId !== args.operation.changeId || args.attempt.operationId !== args.operation.id)
		throw new Error('Requested Attempt changeId/operationId differs literally from the admitted Operation; no reservation authorized.')
}

/** Physical owner + literal selected target only; never opens/discovers another store. */
export async function assertOwningExecutionConfig(store: WorkflowStore, owningProjectRoot = store.identity.projectRoot) {
	const projectRoot = await realpath(store.identity.projectRoot)
	if (owningProjectRoot !== projectRoot) throw new Error('Supplied owning-project root differs from the selected Repo physical owner.')
	const resolution = await loadConfig(projectRoot)
	if (resolution.projectRoot !== projectRoot || resolution.loaded[0]?.path !== pathForProject(projectRoot)
		|| resolveStoragePath(resolution.config, projectRoot) !== store.identity.filePath
		|| await realpath(store.identity.filePath) !== store.identity.filePath)
		throw new Error('Current owning-project config has a foreign or nonliteral selected store target.')
	return resolution
}

/** Receipt actual creation-time copies under the same-store invocation lock. */
export async function prepareOwnedWorktree(args: {
	store: WorkflowStore
	operation: OperationRecord
	copyToWorktree: string[]
}): Promise<{ worktreePath: string; inputApplicationReceiptId: string }> {
	return withInvocationClaim(args.store, async (invocation) => {
		await holdUnacknowledgedClaims(args.store, invocation.invocationId)
		const operation = await args.store.read(operationSchema, args.operation.id)
		if (!operation || JSON.stringify(operation) !== JSON.stringify(args.operation) || operation.desiredControl !== 'running')
			throw new Error('Operation changed or stopped before worktree creation.')
		const change = await args.store.read(changeSchema, operation.changeId)
		if (!change || change.closedAt !== null || !await isCurrentOperationRevision(args.store, operation, change.activeRevisionId))
			throw new Error('Change/revision is not current for worktree creation.')
		const root = await realpath(args.store.identity.projectRoot)
		const git = createRepoGit(root)
		const sourceRef = operation.sourceRef
		if (!sourceRef?.startsWith('refs/heads/')) throw new Error('Worktree creation requires the admitted local source branch.')
		const branch = sourceRef.slice('refs/heads/'.length)
		if ((await args.store.list(resourceSchema)).some((resource) => resource.state !== 'released' && resource.branch === branch))
			throw new Error('Worktree branch has an active or held resource; preserve and reconcile it before creation.')
		const storePath = await realpath(args.store.identity.filePath)
		if (args.copyToWorktree.some((entry) => {
			const input = path.resolve(root, entry)
			if (input.startsWith(`${storePath}.`)) return true
			const relative = path.relative(input, storePath)
			return relative === '' || (!relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative))
		})) throw new Error('Configured worktree inputs include selected Repo state; refusing to copy runtime authority.')
		if ((await git.worktreeList()).some((wt) => wt.branch === branch))
			throw new Error('Worktree branch is already registered; preserve existing work and use its original Repo receipt.')
		if (await git.resolveRef(sourceRef, root) !== operation.expectedSource)
			throw new Error('Operation source changed before worktree creation.')
		const wt = await ensureWorktree({ changeId: operation.changeId, branch, projectRoot: root, copyToWorktree: args.copyToWorktree, git })
		const binding = await resolveActualExecutionWorkspaceBinding({ store: args.store, workspacePath: wt.worktreePath, sourceRef })
		const snapshot = wt.inputApplication
		if (!snapshot) throw new Error('No creation-time input observation; preserving workspace.')
		const receipt: ReceiptRecord = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'worktree-inputs-created', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { workspaceBinding: binding, snapshot, snapshotKey: snapshot.snapshotKey }, createdAt: new Date().toISOString() }
		await args.store.withSession(async () => {
			const current = await args.store.read(operationSchema, operation.id)
			if (JSON.stringify(current) !== JSON.stringify(operation)) throw new Error('Operation changed during input application; preserving workspace without authorizing launch.')
			await args.store.insertImmutable(receiptSchema, receipt)
		})
		if (snapshot.entries.some((entry) => entry.status !== 'applied'))
			throw new Error(`Worktree input application was incomplete; preserved work and failure receipt '${receipt.id}', no launch authorized.`)
		return { worktreePath: binding.workspacePath, inputApplicationReceiptId: receipt.id }
	})
}

const retainedEntryPipe = v.object({
	kind: v.in(['retained-candidate'] as const), candidateId: candidateSchema.fields.id.pipe,
	producerExecutionId: executionSchema.fields.id.pipe, producerResourceId: resourceSchema.fields.id.pipe,
	producerTerminalReceiptId: receiptSchema.fields.id.pipe, candidateReceiptId: receiptSchema.fields.id.pipe,
	planId: receiptSchema.fields.id.pipe, assessmentId: receiptSchema.fields.id.pipe, assessmentReceiptId: receiptSchema.fields.id.pipe,
	findingId: v.optional(receiptSchema.fields.id.pipe),
})
const retainedPlanPipe = v.object({
	planId: receiptSchema.fields.id.pipe, attemptId: attemptSchema.fields.id.pipe, episodeId: failureEpisodeSchema.fields.id.pipe,
	kind: v.in(['recovery', 'rework'] as const), changeId: operationSchema.fields.changeId.pipe, operationId: operationSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe, expectedUsed: failureEpisodeSchema.fields.used.pipe,
	ordinal: attemptSchema.fields.ordinal.pipe, budget: attemptSchema.fields.budget.pipe,
	consumedAt: attemptSchema.fields.consumedAt.pipe, grantId: attemptSchema.fields.grantId.pipe,
	failure: v.object({ kind: v.in(['gate', 'finding'] as const), id: receiptSchema.fields.id.pipe, candidateId: candidateSchema.fields.id.pipe,
		revisionId: operationSchema.fields.revisionId.pipe, sourceSha: candidateSchema.fields.sourceSha.pipe }),
})
const retainedProducerClaimPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe, operationId: operationSchema.fields.id.pipe, executionId: executionSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe, revisionId: operationSchema.fields.revisionId.pipe, invocationId: resourceSchema.fields.id.pipe,
	workspacePath: resourceSchema.fields.path.pipe, destinationKey: v.string(), phase: v.in(['stopped'] as const),
	originalExitObserved: v.is(true as const), stdoutClosed: v.is(true as const), stderrClosed: v.is(true as const), stopReceiptId: receiptSchema.fields.id.pipe,
})
type RetainedAdmission = { candidate: CandidateRecord; resource: ResourceRecord; snapshot: InputApplicationSnapshot; creationReceiptId: string | null; appliedReceiptId: string; sourceKey: string; transport: CanonicalProducerTransport; transports: CanonicalProducerTransport[]; plan: ReturnType<typeof parseRetainedPlan>; maxConcurrent: number }
function parseRetainedPlan(value: unknown) { return validateJson(retainedPlanPipe, JSON.stringify(value), 'Retained recovery plan rejected') }

/** Reconstruct actual host evidence before consumption, not a caller-selected HEAD override. */
async function readRetainedAdmission(args: OwnedExecutionArgs, entry: RetainedCandidateEntry, binding: ExecutionWorkspaceBinding, consumed: boolean, hostLaunch?: AssessmentHostLaunch): Promise<RetainedAdmission> {
	assertRequestedAttemptOwner(args)
	await assertOwningExecutionConfig(args.store, binding.projectRoot)
	return args.store.withSession(async () => {
	const admissionHistory = await args.store.readHistory(receiptSchema)
	await readRecoveryReservation({ store: args.store, changeId: args.operation.changeId, operationId: args.operation.id,
		revisionId: args.operation.revisionId, planId: entry.planId, attempt: args.attempt, consumed })
	const current = await observeCurrentAssessmentSource({ store: args.store, assessmentId: entry.assessmentId, git: args.git, hostLaunch })
	const { operation, candidate, resource, execution, producerCandidateReceipt, producerTerminalReceipt } = current.bindings
	const claim = validateJson(retainedProducerClaimPipe, JSON.stringify(resource.metadata.claim), 'Retained stopped producer claim rejected')
	if (claim.resourceId !== resource.id || claim.operationId !== operation.id || claim.executionId !== execution.id
		|| claim.attemptId !== current.bindings.producerAttemptId || claim.revisionId !== operation.revisionId
		|| claim.invocationId !== execution.metadata.invocationId || claim.workspacePath !== binding.workspacePath
		|| claim.destinationKey !== args.destinationKey || claim.stopReceiptId !== producerTerminalReceipt.id)
		throw new Error('Retained stopped producer claim has foreign domain bindings.')
	const receipts = await args.store.readHistory(receiptSchema)
	const planReceipt = receipts.find((row) => row.id === entry.planId)
	if (!planReceipt) throw new Error('Retained Candidate requires its exact durable recovery plan.')
	const plan = parseRetainedPlan(planReceipt.payload)
	const rework = plan.kind === 'rework'
	const episode = await args.store.read(failureEpisodeSchema, plan.episodeId)
	const gate = await args.store.read(gateSchema, plan.failure.id)
	const assessmentReceipt = receipts.filter((row) => row.kind === 'assessment-admitted' && row.payload.assessmentId === entry.assessmentId)
	const { context } = current
	const report = parseWorkflowReport(rework ? 'audit' : 'classifier', JSON.stringify(current.assessment.report))
	const gateExecutions = (await args.store.readHistory(executionSchema)).filter((row) => row.metadata.gateId === plan.failure.id)
	const producerAttempt = await args.store.read(attemptSchema, current.bindings.producerAttemptId)
	const expectedOrdinal = consumed ? operation.attemptCount : (BigInt(operation.attemptCount) + 1n).toString()
	const { attemptCount: _actualCount, updatedAt: _actualUpdatedAt, ...actualStable } = operation
	const { attemptCount: _expectedCount, updatedAt: _expectedUpdatedAt, ...expectedStable } = args.operation
	if (JSON.stringify(actualStable) !== JSON.stringify(expectedStable)
		|| (consumed ? operation.attemptCount !== args.attempt.ordinal : JSON.stringify(operation) !== JSON.stringify(args.operation)))
		throw new Error('Retained Operation admission/control/version changed before dispatch.')
	if (operation.id !== args.operation.id || operation.kind !== args.operation.kind || (operation.kind !== 'sliceImplement' && operation.kind !== 'changeImplement')
		|| candidate.id !== entry.candidateId || resource.id !== entry.producerResourceId || execution.id !== entry.producerExecutionId
		|| producerCandidateReceipt.id !== entry.candidateReceiptId || producerTerminalReceipt.id !== entry.producerTerminalReceiptId
		|| producerTerminalReceipt.payload.workspacePath !== binding.workspacePath || producerTerminalReceipt.payload.invocationId !== execution.metadata.invocationId
		|| !producerAttempt || producerAttempt.operationId !== operation.id || producerAttempt.changeId !== operation.changeId || producerAttempt.ordinal !== execution.attempt
		|| !persistedWorkspaceBindingMatches(resource.metadata.workspaceBinding, binding) || resource.path !== binding.workspacePath || resource.branch !== binding.branch
		|| resource.metadata.destinationKey !== args.destinationKey || producerCandidateReceipt.payload.destinationKey !== args.destinationKey
		|| planReceipt.id !== plan.planId || planReceipt.kind !== 'failure-attempt-planned' || planReceipt.changeId !== operation.changeId || planReceipt.operationId !== operation.id
		|| planReceipt.sourceId !== operation.expectedSource || planReceipt.baseId !== operation.expectedBase || plan.operationId !== operation.id || plan.changeId !== operation.changeId
		|| plan.revisionId !== operation.revisionId || plan.attemptId !== args.attempt.id || plan.ordinal !== args.attempt.ordinal || plan.ordinal !== expectedOrdinal
		|| plan.budget !== args.attempt.budget || plan.episodeId !== (rework ? args.attempt.reworkEpisodeId : args.attempt.recoveryEpisodeId)
		|| (rework ? args.attempt.recoveryEpisodeId !== null : args.attempt.reworkEpisodeId !== null) || plan.grantId !== args.attempt.grantId
		|| plan.failure.candidateId !== candidate.id || plan.failure.revisionId !== candidate.revisionId || plan.failure.sourceSha !== candidate.sourceSha
		|| !episode || !episode.open || episode.kind !== plan.kind || episode.operationId !== operation.id || episode.changeId !== operation.changeId
		|| episode.used !== (BigInt(plan.expectedUsed) + 1n).toString() || BigInt(episode.used) > BigInt(episode.limit)
		|| assessmentReceipt.length !== 1 || assessmentReceipt[0]!.id !== entry.assessmentReceiptId)
		throw new Error('Retained Candidate/producer/terminal/plan/Assessment/new Attempt binding differs; no replacement authorized.')
	if (rework) {
		const { listCurrentFindings } = await import('./findings.ts')
		const finding = (await listCurrentFindings({ store: args.store, changeId: operation.changeId, operationId: operation.id })).find((item) => item.finding.id === entry.findingId)
		const originals = receipts.filter((row) => row.kind === 'finding-recorded' && row.payload.findingId === entry.findingId)
		if (plan.failure.kind !== 'finding' || entry.findingId !== plan.failure.id || current.assessment.role !== 'audit'
			|| context.scope.kind !== 'candidate' || !('findings' in report) || !finding || finding.finding.disposition !== 'unresolved'
			|| originals.length !== 1 || originals[0]!.payload.assessmentId !== current.assessment.id
			|| originals[0]!.changeId !== operation.changeId || originals[0]!.operationId !== operation.id || finding.payload.candidateId !== candidate.id
			|| finding.payload.sourceKey !== current.sourceKey || !report.findings.some((item) => item.title === finding.payload.title
				&& item.detail === finding.payload.detail && JSON.stringify(item.paths) === JSON.stringify(finding.payload.paths)))
			throw new Error('Retained rework lacks its exact unresolved Audit Finding authority.')
	} else if (plan.failure.kind !== 'gate' || !gate || gate.status !== 'failed' || gate.candidateId !== candidate.id || gate.sourceKey !== current.sourceKey
		|| current.assessment.role !== 'classifier' || context.scope.kind !== 'gate' || context.scope.gateId !== plan.failure.id || context.scope.gate.status !== 'failed'
		|| !('cause' in report) || report.cause !== 'gate' || report.proposal !== 'repair'
		|| report.evidence.length !== 2 || !report.evidence.includes(`gate:${gate.id}`)
		|| gateExecutions.length !== 1 || !report.evidence.includes(`execution:${gateExecutions[0]!.id}`))
		throw new Error('Retained recovery lacks its exact failed Gate/classifier authority.')
	const failure = !rework ? await readHistoricalFailedGate({ store: args.store, gateId: plan.failure.id }) : null
	if (failure) {
		if (!isDeepStrictEqual(failure.candidate, candidate) || failure.operation.id !== operation.id
			|| failure.attempt.id !== producerAttempt!.id || failure.execution.id !== gateExecutions[0]!.id)
			throw new Error('Retained failure history no longer binds the exact Candidate/producer Attempt/classifier.')
	}
	if (consumed) {
		const actual = await args.store.read(attemptSchema, args.attempt.id)
		const consumption = receipts.filter((row) => row.kind === 'execution-attempt-consumed' && row.payload.attemptId === args.attempt.id)
		if (!actual || actual.changeId !== operation.changeId || actual.operationId !== operation.id || actual.ordinal !== plan.ordinal
			|| actual.budget !== plan.budget || actual.recoveryEpisodeId !== args.attempt.recoveryEpisodeId
			|| actual.reworkEpisodeId !== args.attempt.reworkEpisodeId || actual.grantId !== plan.grantId
			|| consumption.length !== 1 || consumption[0]!.payload.ordinal !== actual.ordinal
			|| consumption[0]!.sourceId !== operation.expectedSource || consumption[0]!.baseId !== operation.expectedBase)
			throw new Error('Retained launch does not join its actual consumed Attempt/CAS receipt.')
	} else if (await args.store.read(attemptSchema, args.attempt.id)) throw new Error('Retained entry cannot reuse a consumed Attempt.')
	const chain = current.bindings.chain ?? await readProducerTransportChain({ store: args.store, candidate, operation, workspaceBinding: binding, currentInputs: 'safe' })
	const producer = chain.nodes[chain.nodes.length - 1]!
	if (producer.resource.id !== resource.id || producer.execution.id !== execution.id || producer.candidateReceipt.id !== producerCandidateReceipt.id
		|| producer.terminalReceipt.id !== producerTerminalReceipt.id) throw new Error('Retained canonical chain differs from the actual current producer.')
	const snapshot = producer.inputs
	const config = await loadConfig(binding.projectRoot)
	if (config.projectRoot !== binding.projectRoot || resolveStoragePath(config.config, config.projectRoot) !== binding.storeFilePath
		|| !rework && JSON.stringify(config.config.work.gate) !== JSON.stringify(gate!.policy)
		|| JSON.stringify(config.config.turn.copyToWorktree) !== JSON.stringify(snapshot.configuredSelection))
		throw new Error('Current owning config store/Gate/copied-input selection differs from retained dispatch binding.')
	if (failure) {
		// End the native callback with fresh complete failure authority after all
		// ancestry/config/physical awaits. Nothing filters or awaits after admission.
		const failureResource = await args.store.read(resourceSchema, failure.resource.id)
		const failureOperation = await args.store.read(operationSchema, failure.operation.id)
		if (!failureResource || !failureOperation || !isDeepStrictEqual(failureResource, failure.resource)
			|| !isDeepStrictEqual(failureOperation, operation)) throw new Error('Final retained failure Resource/Operation authority changed.')
		const failureClaim = readWriterClaim(failureResource)
		if (!failureClaim) throw new Error('Final retained failure claim is unavailable.')
		const finalFailureHistory = await args.store.readHistory(receiptSchema)
		if (!isDeepStrictEqual(finalFailureHistory, admissionHistory))
			throw new Error('Retained read-only admission history changed before its final decision; no corrective effect authorized.')
		assertGateCommandHistory({ history: finalFailureHistory, resource: failureResource, claim: failureClaim,
			operation: failureOperation, commands: failure.gate.commands })
	}
	return { candidate, resource, snapshot, creationReceiptId: producer.creationReceiptId, appliedReceiptId: producer.appliedReceipt.id, sourceKey: current.sourceKey,
		transport: producer.transport, transports: chain.transports, plan, maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER }
	})
}

type ExecutionStopState = { stopping: boolean; interruptChild?: () => void }
async function withExecutionStopIntent(fn: (stopFlag: ExecutionStopState) => Promise<OwnedExecutionResult>): Promise<OwnedExecutionResult> {
	const stopFlag: ExecutionStopState = { stopping: false }
	const onInterrupt = (): void => { stopFlag.stopping = true; stopFlag.interruptChild?.() }
	process.once('SIGINT', onInterrupt)
	try {
		const result = await fn(stopFlag)
		// Join the invocation latch after the real runner lock has unwound.
		// Notification is transient; committed terminal facts remain immutable.
		return stopFlag.stopping ? { ...result, stopRequested: true } : result
	}
	finally { process.removeListener('SIGINT', onInterrupt) }
}

type ContinuationAdmission = { resource: ResourceRecord; history: Awaited<ReturnType<typeof readStoppedAttemptContinuation>>; transports: CanonicalProducerTransport[]; cessation?: Awaited<ReturnType<typeof readNeverLaunchedCessation>> }
async function readContinuationAdmission(args: OwnedExecutionArgs, selected?: ResourceRecord): Promise<ContinuationAdmission> {
	return args.store.withSession(async () => {
		if (args.continuation?.kind !== 'continue') throw new Error('Continuation admission requires an existing stopped target.')
		const c = args.continuation, resource = await args.store.read(resourceSchema, c.resourceId), operation = await args.store.read(operationSchema, args.operation.id)
		if (!resource || !operation || selected && JSON.stringify(resource) !== JSON.stringify(selected)
			|| operation.changeId !== args.operation.changeId || operation.revisionId !== args.operation.revisionId
			|| operation.expectedSource !== args.operation.expectedSource || operation.expectedBase !== args.operation.expectedBase)
			throw new Error('historical-provenance-unavailable: selected Resource/Operation changed before continuation admission.')
		const claim = readWriterClaim(resource), attempt = await args.store.read(attemptSchema, args.attempt.id)
		if (claim && claim.phase !== 'stopped')
			throw new Error('Continuation requires an acknowledged stopped writer; preserve the current checkpoint.')
		if (!claim || claim.executionId !== c.executionId || claim.checkpointId !== c.checkpointId || resource.executionId !== c.executionId
			|| resource.metadata.destinationKey !== args.destinationKey || !attempt || JSON.stringify(attempt) !== JSON.stringify(args.attempt))
			throw new Error('historical-provenance-unavailable: exact stopped claim/consumed Attempt differs.')
		const binding = await resolveActualExecutionWorkspaceBinding({ store: args.store, workspacePath: args.workspacePath, sourceRef: operation.sourceRef })
		if (!persistedWorkspaceBindingMatches(resource.metadata.workspaceBinding, binding))
			throw new Error('Continuation persisted Repo binding differs from the registered physical workspace.')
		const noChild = resource.metadata.cessationEvidence === undefined ? undefined : await readNeverLaunchedCessationProof(args.store, resource)
		const cessation = noChild?.cessation
		const history = noChild?.history ?? await readStoppedAttemptContinuation({ store: args.store, operation, attempt, resource, binding })
		const receipts = await args.store.readHistory(receiptSchema), applied = receipts.find((r) => r.id === resource.metadata.inputApplicationReceiptId)
		const snapshot = applied ? parseInputApplicationSnapshot(applied.payload.snapshot) : null
		if (!applied || applied.kind !== 'execution-inputs-applied' || applied.changeId !== operation.changeId || applied.operationId !== operation.id
			|| applied.sourceId !== operation.expectedSource || applied.baseId !== operation.expectedBase || applied.payload.resourceId !== resource.id
			|| applied.payload.executionId !== history.originExecutionId || resource.metadata.inputApplicationExecutionId !== history.originExecutionId
			|| !snapshot || snapshot.snapshotKey !== resource.metadata.inputApplicationKey || snapshot.snapshotKey !== applied.payload.snapshotKey
			|| snapshot.workspacePath !== binding.workspacePath || snapshot.branch !== binding.branch || snapshot.changeId !== operation.changeId
			|| JSON.stringify(snapshot.configuredSelection) !== JSON.stringify(resource.inventory))
			throw new Error('historical-provenance-unavailable: immutable original applied-input proof differs.')
		const originEntry = receipts.find((r) => r.kind === 'execution-retained-candidate-bound' && r.payload.executionId === history.originExecutionId)
		let transports = history.transports
		if (originEntry) {
			const candidate = await args.store.read(candidateSchema, String(originEntry.payload.candidateId))
			if (!candidate) throw new Error('historical-provenance-unavailable: retained origin Candidate missing.')
			const chain = noChild?.chain ?? await readProducerTransportChain({ store: args.store, operation, candidate, workspaceBinding: binding, currentInputs: 'safe' })
			transports = [...chain.transports, ...transports]
		} else if (applied.payload.creationReceiptId === null) {
			if (snapshot.boundary !== 'explicit-empty-selection' || snapshot.entries.length !== 0 || resource.inventory.length !== 0)
				throw new Error('historical-provenance-unavailable: fabricated empty input origin.')
		} else {
			const creation = receipts.find((r) => r.id === applied.payload.creationReceiptId)
			if (!creation || creation.kind !== 'worktree-inputs-created' || creation.changeId !== operation.changeId || creation.operationId !== operation.id
				|| creation.sourceId !== operation.expectedSource || creation.baseId !== operation.expectedBase
				|| JSON.stringify(parseInputApplicationSnapshot(creation.payload.snapshot)) !== JSON.stringify(snapshot))
				throw new Error('historical-provenance-unavailable: original copied-input creation missing.')
		}
		if ((await observeAppliedInputContents(snapshot)).some((entry) => entry.status !== 'present'))
			throw new Error('historical-provenance-unavailable: current applied inputs missing/unsafe.')
		return { resource, history, transports, ...(cessation ? { cessation } : {}) }
	})
}

async function executeWithinClaim(args: OwnedExecutionArgs, invocation: InvocationContext, stopFlag?: ExecutionStopState, selectedContinuation?: ContinuationAdmission): Promise<OwnedExecutionResult> {
	if (!stopFlag) return withExecutionStopIntent((intent) => executeWithinClaim(args, invocation, intent))
	assertRequestedAttemptOwner(args)
	if (args.retainedCandidate) validateJson(attemptPipe, JSON.stringify(args.attempt), 'Retained requested Attempt rejected')
	if (args.retainedCandidate && args.continuation) throw new Error('Retained new Attempt and normal/continuation entry are mutually exclusive.')
	const continuation = args.retainedCandidate ? validateJson(retainedEntryPipe, JSON.stringify(args.retainedCandidate), 'Retained entry rejected') : args.continuation ?? { kind: 'new' as const }
	const newAttempt = continuation.kind !== 'continue'
	const operation = await args.store.read(operationSchema, args.operation.id)
	if (!operation) throw new Error(`Operation '${args.operation.id}' no longer exists.`)
	if (operation.changeId !== args.operation.changeId || operation.revisionId !== args.operation.revisionId || operation.expectedSource !== args.operation.expectedSource || operation.expectedBase !== args.operation.expectedBase)
		throw new Error('Operation source, base, revision, or Change binding changed before dispatch.')
	const resolveCurrentWorkspaceBinding = async (requiredBinding?: ExecutionWorkspaceBinding): Promise<ExecutionWorkspaceBinding> => {
		const currentOperation = await args.store.read(operationSchema, operation.id)
		if (!currentOperation || currentOperation.sourceRef !== operation.sourceRef || currentOperation.expectedSource !== operation.expectedSource || currentOperation.expectedBase !== operation.expectedBase || currentOperation.revisionId !== operation.revisionId)
			throw new Error('Operation source/base/revision binding changed before execution launch.')
		const current = await resolveActualExecutionWorkspaceBinding({ store: args.store, workspacePath: args.workspacePath, sourceRef: currentOperation.sourceRef })
		if (requiredBinding && !executionWorkspaceBindingsEqual(requiredBinding, current))
			throw new Error('Repo/worktree/branch binding changed; refusing execution admission.')
		return current
	}
	const continuationResources = await args.store.list(resourceSchema)
	const priorResourceAtEntry = continuation.kind === 'continue'
		? continuationResources.find((candidate) => candidate.id === continuation.resourceId) ?? null
		: null
	const workspaceBinding = await resolveCurrentWorkspaceBinding()
	let retained = continuation.kind === 'retained-candidate' ? await readRetainedAdmission(args, continuation, workspaceBinding, false) : null
	if (retained && args.inputApplicationReceiptId !== undefined) throw new Error('Retained entry cannot replace original copied-input provenance.')
	let appliedSnapshot: InputApplicationSnapshot | null = retained?.snapshot ?? null
	if (continuation.kind === 'continue' && args.inputApplicationReceiptId !== undefined)
		throw new Error('Continuation cannot replace original applied-input evidence.')
	if (retained) {
		// Original copied inputs are retained, never reapplied or relabeled empty.
	} else if (continuation.kind === 'continue' && priorResourceAtEntry) {
		const linkedReceiptId = priorResourceAtEntry.metadata.inputApplicationReceiptId
		if (typeof linkedReceiptId !== 'string') throw new Error('Continuation has no Repo-owned creation-time applied-input receipt; preserving this historical workspace without inventing input evidence.')
		const receipt = (await args.store.readHistory(receiptSchema)).find((row) => row.id === linkedReceiptId) ?? null
		if (!receipt || receipt.kind !== 'execution-inputs-applied' || receipt.operationId !== operation.id || receipt.changeId !== operation.changeId || receipt.sourceId !== operation.expectedSource || receipt.baseId !== operation.expectedBase || receipt.payload.resourceId !== priorResourceAtEntry.id || receipt.payload.executionId !== priorResourceAtEntry.metadata.inputApplicationExecutionId)
			throw new Error('Continuation applied-input receipt is missing or has a mismatched Repo binding; preserving workspace and refusing admission.')
		appliedSnapshot = parseInputApplicationSnapshot(receipt.payload.snapshot)
		if (!appliedSnapshot || appliedSnapshot.snapshotKey !== receipt.payload.snapshotKey || appliedSnapshot.snapshotKey !== priorResourceAtEntry.metadata.inputApplicationKey || appliedSnapshot.workspacePath !== workspaceBinding.workspacePath || appliedSnapshot.changeId !== operation.changeId || appliedSnapshot.branch !== workspaceBinding.branch || JSON.stringify(priorResourceAtEntry.inventory) !== JSON.stringify(appliedSnapshot.configuredSelection))
			throw new Error('Continuation applied-input snapshot is invalid or differs from the original resource inventory; refusing admission.')
	} else if (args.inputApplicationReceiptId !== undefined) {
		const receipt = (await args.store.readHistory(receiptSchema)).find((row) => row.id === args.inputApplicationReceiptId)
		if (!receipt || receipt.kind !== 'worktree-inputs-created' || receipt.operationId !== operation.id || receipt.changeId !== operation.changeId || receipt.sourceId !== operation.expectedSource || receipt.baseId !== operation.expectedBase || !persistedWorkspaceBindingMatches(receipt.payload.workspaceBinding, workspaceBinding))
			throw new Error('Missing or mismatched Repo-owned creation input receipt; refusing admission.')
		appliedSnapshot = parseInputApplicationSnapshot(receipt.payload.snapshot)
		if (!appliedSnapshot || appliedSnapshot.snapshotKey !== receipt.payload.snapshotKey || appliedSnapshot.workspacePath !== workspaceBinding.workspacePath || appliedSnapshot.changeId !== operation.changeId || appliedSnapshot.branch !== workspaceBinding.branch)
			throw new Error('Creation input snapshot differs from its Repo/worktree binding.')
	} else {
		appliedSnapshot = explicitEmptyInputSnapshot({ changeId: operation.changeId, branch: workspaceBinding.branch, workspacePath: workspaceBinding.workspacePath })
	}
	if (!appliedSnapshot) throw new Error('No authoritative applied-input snapshot is available.')
	const appliedInventory = appliedSnapshot.configuredSelection
	if (JSON.stringify(appliedSnapshot.entries.map((entry) => entry.entry)) !== JSON.stringify(appliedInventory))
		throw new Error('Applied input inventory differs from observed application entries.')
	if (appliedSnapshot.entries.some((entry) => entry.status !== 'applied') && appliedInventory.length > 0)
		throw new Error('Configured worktree inputs were missing, refused, collided, or failed to copy; refusing child launch without complete applied-input provenance.')
	const currentAppliedInputObservations: AppliedInputObservation[] = await observeAppliedInputContents(appliedSnapshot)
	if (currentAppliedInputObservations.some((entry) => entry.status !== 'present'))
		throw new Error('Previously applied inputs are missing or unsafe; preserving workspace without launching a replacement.')
	if (continuation.kind === 'new' && appliedSnapshot.entries.some((entry) => entry.status === 'applied' && currentAppliedInputObservations.find((current) => current.entry === entry.entry)?.digest !== entry.destinationDigest))
		throw new Error('Applied worktree inputs changed before Repo admission; refusing child launch without a matching snapshot.')
	const inputObservationKey = createHash('sha256').update(JSON.stringify(currentAppliedInputObservations)).digest('hex')
	if (continuation.kind === 'continue') {
		if (!priorResourceAtEntry || !persistedWorkspaceBindingMatches(priorResourceAtEntry.metadata['workspaceBinding'], workspaceBinding))
			throw new Error('Continuation workspace does not match the original persisted Repo binding.')
		if (priorResourceAtEntry.branch !== workspaceBinding.branch || priorResourceAtEntry.path !== workspaceBinding.workspacePath)
			throw new Error('Continuation resource workspace/branch differs from its original Repo binding.')
	}
	if (args.workspaceBinding && !executionWorkspaceBindingsEqual(args.workspaceBinding, workspaceBinding))
		throw new Error('Caller-supplied Repo workspace binding does not match the actual owning Repo/worktree/branch binding.')
	const existingAttempt = continuation.kind === 'continue' ? (await args.store.list(attemptSchema)).find((row) => row.id === args.attempt.id) ?? null : null
	if (continuation.kind === 'continue' && (!existingAttempt || existingAttempt.operationId !== operation.id || existingAttempt.changeId !== operation.changeId || existingAttempt.ordinal !== args.attempt.ordinal || existingAttempt.consumedAt !== args.attempt.consumedAt || BigInt(operation.attemptCount) < BigInt(existingAttempt.ordinal)))
		throw new Error('Continuation does not match the exact previously consumed Attempt record and operation counter.')
	const attempt: AttemptRecord = continuation.kind === 'continue' && existingAttempt ? existingAttempt : { ...args.attempt, consumedAt: new Date().toISOString() }
	const attemptOrdinal = attempt.ordinal
	const heldClaims = await holdUnacknowledgedClaims(args.store, invocation.invocationId)
	const resources = await args.store.list(resourceSchema)
	const priorResource = continuation.kind === 'continue' ? resources.find((row) => row.id === continuation.resourceId) ?? null : null
	const priorWorkspaceBinding = priorResource?.metadata['workspaceBinding']
	const priorClaim = priorResource ? readWriterClaim(priorResource) : null
	if (continuation.kind === 'continue') {
		if (!priorResource || priorResource.state !== 'held' || !priorClaim || priorClaim.phase !== 'stopped' || priorClaim.executionId !== continuation.executionId || priorClaim.checkpointId !== continuation.checkpointId)
			throw new Error('Continuation requires the exact held, acknowledged execution/resource/checkpoint binding.')
		const cessation = selectedContinuation?.cessation
		if (!cessation && !((priorClaim.originalExitObserved && priorClaim.stdoutClosed && priorClaim.stderrClosed && priorClaim.stopReceiptId !== null)
			|| (priorClaim.humanStoppedConfirmed === true && priorClaim.humanConfirmationReceiptId !== undefined)))
			throw new Error('Continuation is blocked until original writer exit and stream closure or exact human stop confirmation is receipted.')
		assertStopAcknowledged(priorClaim, cessation)
		if (priorResource.operationId !== operation.id || priorResource.path !== workspaceBinding.workspacePath || priorResource.metadata.destinationKey !== args.destinationKey || priorClaim.attemptId !== attempt.id || priorClaim.revisionId !== operation.revisionId || priorResource.branch !== workspaceBinding.branch || !persistedWorkspaceBindingMatches(priorWorkspaceBinding, workspaceBinding))
			throw new Error('Continuation operation, workspace, destination, revision, or attempt binding changed.')
		if (cessation) {
			// Exact retained no-child proof is independent of process-exit booleans.
		} else if (!priorClaim.humanStoppedConfirmed) {
			const priorTerminal = (await args.store.readHistory(receiptSchema)).find((receipt) => receipt.id === continuation.checkpointId)
			if (!priorTerminal || priorTerminal.kind !== 'execution-terminal' || priorTerminal.changeId !== operation.changeId || priorTerminal.operationId !== operation.id || priorTerminal.sourceId !== operation.expectedSource || priorTerminal.baseId !== operation.expectedBase || priorTerminal.payload.executionId !== continuation.executionId || priorTerminal.payload.resourceId !== priorResource.id || priorTerminal.payload.attemptId !== attempt.id || priorTerminal.payload.workspacePath !== args.workspacePath || priorTerminal.payload.destinationKey !== args.destinationKey || priorTerminal.payload.stdoutClosed !== true || priorTerminal.payload.stderrClosed !== true)
				throw new Error('Continuation requires the exact persisted terminal stop receipt with closed streams and matching operation, source, base, workspace, destination, and attempt.')
		} else {
			const history = await args.store.readHistory(receiptSchema)
			const checkpoint = history.find((receipt) => receipt.id === continuation.checkpointId) ?? null
			const execution = await args.store.read(executionSchema, continuation.executionId)
			if (execution && (execution.changeId !== priorResource.changeId || execution.operationId !== operation.id || execution.revisionId !== priorClaim.revisionId || execution.metadata.resourceId !== priorResource.id || execution.metadata.invocationId !== priorClaim.invocationId || execution.metadata.attemptId !== priorClaim.attemptId))
				throw new Error('Persisted execution no longer matches the exact human-confirmed claim.')
			if (!isExactUnknownWriterCheckpoint(checkpoint, { resourceId: priorResource.id, executionId: continuation.executionId, checkpointId: continuation.checkpointId, changeId: operation.changeId, operationId: operation.id, sourceId: operation.expectedSource, baseId: operation.expectedBase, revisionId: priorClaim.revisionId, invocationId: priorClaim.invocationId, attemptId: attempt.id, workspacePath: args.workspacePath, destinationKey: args.destinationKey }))
				throw new Error('Human stopped-writer confirmation does not match the exact persisted checkpoint.')
			const confirmation = history.find((receipt) => receipt.id === priorClaim.humanConfirmationReceiptId) ?? null
			if (!isExactHumanConfirmationReceipt(confirmation, { resourceId: priorResource.id, executionId: continuation.executionId, checkpointId: continuation.checkpointId, changeId: operation.changeId, operationId: operation.id, sourceId: operation.expectedSource, baseId: operation.expectedBase, revisionId: operation.revisionId, invocationId: priorClaim.invocationId, attemptId: attempt.id, workspacePath: args.workspacePath, destinationKey: args.destinationKey }))
				throw new Error('Human stopped-writer confirmation does not match the exact continuation binding.')
		}
	}
	if (newAttempt && resources.some((row) => row.state === 'held' && (row.path === args.workspacePath || row.metadata.destinationKey === args.destinationKey)))
		throw new Error('An affected held writer resource remains; preserve and reconcile that exact workspace/destination before new work.')
	if (newAttempt && BigInt(args.attempt.ordinal) !== BigInt(operation.attemptCount) + 1n)
		throw new Error('Attempt count changed; continuation must preserve the existing consumed attempt.')

	let admission = selectedContinuation
	let priorTransportObservation: CanonicalProducerTransport | null = admission?.history.transports.find((item) => item.executionId === priorResource?.executionId) ?? null
	const claim = continuation.kind === 'continue' && priorClaim
		? { ...priorClaim, invocationId: invocation.invocationId, ownerPid: process.pid, ownerStartedAt: invocation.startedAt }
		: newWriterClaim({ invocationId: invocation.invocationId, ownerPid: process.pid, ownerStartedAt: invocation.startedAt, executionId: null, revisionId: operation.revisionId, resourceId: randomUUID(), operationId: operation.id, attemptId: attempt.id, workspacePath: args.workspacePath, destinationKey: args.destinationKey })
	if (continuation.kind === 'continue') {
		delete claim.humanStoppedConfirmed
		delete claim.humanConfirmationReceiptId
		delete claim.checkpointId
		claim.originalExitObserved = false
		claim.stdoutClosed = false
		claim.stderrClosed = false
		claim.stopReceiptId = null
	}
	const executionId = randomUUID()
	const inputApplicationReceiptId = continuation.kind === 'continue' && priorResourceAtEntry ? String(priorResourceAtEntry.metadata.inputApplicationReceiptId) : randomUUID()
	const inputApplicationExecutionId = continuation.kind === 'continue' && priorResourceAtEntry ? String(priorResourceAtEntry.metadata.inputApplicationExecutionId) : executionId
	const attemptReceipt: ReceiptRecord = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: continuation.kind === 'continue' ? 'execution-attempt-continued' : 'execution-attempt-consumed', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { attemptId: attempt.id, ordinal: attemptOrdinal, priorExecutionId: continuation.kind === 'continue' ? continuation.executionId : null }, createdAt: new Date().toISOString() }
	const resourceMetadata = { ...priorResource?.metadata }
	delete resourceMetadata.cessationEvidence
	const resource: ResourceRecord = continuation.kind === 'continue' && priorResource
		? { ...priorResource, executionId: null, ownerInvocationId: invocation.invocationId, state: 'reserved', metadata: { ...resourceMetadata, workspaceBinding, claim: { ...claim, executionId, phase: 'reserved', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null }, continuationExecutionId: executionId }, updatedAt: new Date().toISOString() }
		: { id: claim.resourceId, changeId: operation.changeId, operationId: operation.id, executionId: null, kind: 'worktree', path: workspaceBinding.workspacePath, branch: workspaceBinding.branch, ownerInvocationId: invocation.invocationId, state: 'reserved', inventory: [...appliedInventory], metadata: { claim: { ...claim, executionId }, destinationKey: args.destinationKey, workspaceBinding, inputApplicationKey: appliedSnapshot.snapshotKey, inputApplicationReceiptId, inputApplicationExecutionId }, updatedAt: new Date().toISOString() }
	const inputApplicationReceipt: ReceiptRecord = { id: inputApplicationReceiptId, changeId: operation.changeId, operationId: operation.id, kind: 'execution-inputs-applied', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { executionId: inputApplicationExecutionId, resourceId: resource.id, workspaceBinding, creationReceiptId: retained?.creationReceiptId ?? args.inputApplicationReceiptId ?? null, ...(retained ? { retainedAppliedReceiptId: retained.appliedReceiptId, retainedCandidateId: retained.candidate.id, retainedInputObservationKey: inputObservationKey } : {}), snapshot: appliedSnapshot, snapshotKey: appliedSnapshot.snapshotKey }, createdAt: invocation.startedAt }

	const checkStop = async (external = true): Promise<'running' | 'stopping' | 'stopped'> => {
		// External callbacks may persist control. Their writes must precede the
		// last durable read, and must not be rolled back with reservation refusal.
		const additional = external && args.checkControl ? await args.checkControl() : 'running'
		const currentOperation = await args.store.read(operationSchema, operation.id)
		const currentChange = await args.store.read(changeSchema, operation.changeId)
		const persisted = !currentOperation
			|| currentOperation.changeId !== operation.changeId
			|| currentOperation.revisionId !== operation.revisionId
			|| currentOperation.expectedVersion !== operation.expectedVersion
			|| currentOperation.sourceRef !== operation.sourceRef
			|| currentOperation.expectedSource !== operation.expectedSource
			|| currentOperation.expectedBase !== operation.expectedBase
			|| currentOperation.desiredControl !== 'running'
			|| currentOperation.status !== operation.status
			|| !currentChange || currentChange.closedAt !== null || !await isCurrentOperationRevision(args.store, currentOperation, currentChange.activeRevisionId)
		if (persisted || additional !== 'running') stopFlag.stopping = true
		return stopFlag.stopping ? 'stopping' : 'running'
	}
	const controlBeforeReservation = await checkStop()
	if (controlBeforeReservation !== 'running') throw new Error('Execution stop/control flag is set before reservation; no writer was launched.')
	await args.beforeDispatch?.()
	// Reservation rejoins the physical binding inside its atomic session below,
	// after callbacks and config/control reads; no earlier duplicate Git fork.
	if (retained) await assertOwningExecutionConfig(args.store, workspaceBinding.projectRoot)
	if (await checkStop() !== 'running') throw new Error('Execution stop/control flag is set at reservation fence; no writer was launched.')
	await args.store.withSession(async () => {
		const currentOperation = await args.store.read(operationSchema, operation.id)
		if (!currentOperation || currentOperation.changeId !== operation.changeId || currentOperation.revisionId !== operation.revisionId || currentOperation.expectedSource !== operation.expectedSource || currentOperation.expectedBase !== operation.expectedBase || currentOperation.expectedVersion !== operation.expectedVersion || currentOperation.sourceRef !== operation.sourceRef)
			throw new Error('Operation source, base, revision, or version binding changed before dispatch.')
		const reservationBinding = await resolveActualExecutionWorkspaceBinding({ store: args.store, workspacePath: args.workspacePath, sourceRef: currentOperation.sourceRef })
		if (!executionWorkspaceBindingsEqual(reservationBinding, workspaceBinding)) throw new Error('Workspace/project/branch binding changed before reservation.')
		const currentResources = await args.store.list(resourceSchema)
		const currentReceipts = await args.store.readHistory(receiptSchema)
		if (continuation.kind === 'retained-candidate') {
			retained = await readRetainedAdmission(args, continuation, workspaceBinding, false)
			if (JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !== JSON.stringify(currentAppliedInputObservations))
				throw new Error('Retained inputs changed before reservation; no Attempt consumed.')
		}
		const occupying = currentResources.filter((row) => row.state === 'reserved' || row.state === 'active').length
		const cap = retained?.maxConcurrent ?? args.maxConcurrent
		if (occupying >= cap) throw new Error(`Configured execution cap ${cap} is occupied; ${heldClaims.length} unacknowledged resource(s) remain held.`)
		if (continuation.kind === 'continue') {
			admission = await readContinuationAdmission(args, admission?.resource)
			if (!selectedContinuation || JSON.stringify(admission) !== JSON.stringify(selectedContinuation)) throw new Error('historical-provenance-unavailable: selected continuation proof changed before reservation.')
			priorTransportObservation = admission.history.transports.find((item) => item.executionId === continuation.executionId) ?? null
			const currentResource = currentResources.find((row) => row.id === continuation.resourceId)
			const currentClaim = currentResource ? readWriterClaim(currentResource) : null
			if (!currentResource || currentResource.state !== 'held' || !currentClaim || currentClaim.phase !== 'stopped' || currentClaim.executionId !== continuation.executionId || currentClaim.checkpointId !== continuation.checkpointId || currentClaim.attemptId !== attempt.id || currentClaim.revisionId !== operation.revisionId || currentClaim.resourceId !== currentResource.id || currentResource.operationId !== operation.id || currentResource.changeId !== operation.changeId || currentResource.path !== workspaceBinding.workspacePath || currentResource.branch !== workspaceBinding.branch || !persistedWorkspaceBindingMatches(currentResource.metadata['workspaceBinding'], workspaceBinding) || currentResource.metadata.destinationKey !== args.destinationKey)
				throw new Error('Continuation resource/checkpoint/attempt binding changed before reservation.')
			if (currentResource.metadata.cessationEvidence !== undefined) {
				assertStopAcknowledged(currentClaim, admission.cessation)
			} else if (currentClaim.humanStoppedConfirmed === true) {
				const checkpointReceipt = currentReceipts.find((row) => row.id === continuation.checkpointId) ?? null
				const execution = await args.store.read(executionSchema, continuation.executionId)
				if (execution && (execution.changeId !== currentResource.changeId || execution.operationId !== operation.id || execution.revisionId !== currentClaim.revisionId || execution.metadata.resourceId !== currentResource.id || execution.metadata.invocationId !== currentClaim.invocationId || execution.metadata.attemptId !== currentClaim.attemptId))
					throw new Error('Persisted execution no longer matches the exact human-confirmed claim.')
				if (!isExactUnknownWriterCheckpoint(checkpointReceipt, { resourceId: currentResource.id, executionId: continuation.executionId, checkpointId: continuation.checkpointId, changeId: operation.changeId, operationId: operation.id, sourceId: operation.expectedSource, baseId: operation.expectedBase, revisionId: currentClaim.revisionId, invocationId: currentClaim.invocationId, attemptId: attempt.id, workspacePath: args.workspacePath, destinationKey: args.destinationKey }))
					throw new Error('Human stopped-writer confirmation no longer matches the exact persisted checkpoint and current binding.')
				const confirmation = currentReceipts.find((receipt) => receipt.id === currentClaim.humanConfirmationReceiptId)
				if (!isExactHumanConfirmationReceipt(confirmation ?? null, { resourceId: currentResource.id, executionId: continuation.executionId, checkpointId: continuation.checkpointId, changeId: operation.changeId, operationId: operation.id, sourceId: operation.expectedSource, baseId: operation.expectedBase, revisionId: operation.revisionId, invocationId: currentClaim.invocationId, attemptId: attempt.id, workspacePath: args.workspacePath, destinationKey: args.destinationKey }))
					throw new Error('Human stopped-writer confirmation no longer matches the exact continuation binding.')
			} else {
				const terminal = currentReceipts.find((receipt) => receipt.id === continuation.checkpointId)
				if (!terminal || terminal.kind !== 'execution-terminal' || terminal.changeId !== operation.changeId || terminal.operationId !== operation.id || terminal.sourceId !== operation.expectedSource || terminal.baseId !== operation.expectedBase || terminal.payload.executionId !== continuation.executionId || terminal.payload.resourceId !== currentResource.id || terminal.payload.attemptId !== attempt.id || terminal.payload.workspacePath !== args.workspacePath || terminal.payload.destinationKey !== args.destinationKey || terminal.payload.stdoutClosed !== true || terminal.payload.stderrClosed !== true)
					throw new Error('Continuation requires the exact persisted terminal stop receipt with closed streams and matching operation, source, base, workspace, destination, and attempt.')
			}
		} else {
			const conflicts = currentResources.filter((row) => row.state !== 'released' && (row.path === args.workspacePath || row.metadata.destinationKey === args.destinationKey))
			if (conflicts.length) throw new Error(`Execution resource conflicts with active/held claim(s): ${conflicts.map((row) => `${row.operationId}/${row.executionId ?? 'reserved'} at ${row.path}`).join(', ')}.`)
		}
		if (newAttempt && BigInt(attemptOrdinal) !== BigInt(currentOperation.attemptCount) + 1n) throw new Error('Attempt count changed; continuation must preserve the existing consumed attempt.')
		if (continuation.kind === 'continue' && BigInt(attemptOrdinal) > BigInt(currentOperation.attemptCount)) throw new Error('Continuation cannot advance or replenish the recorded attempt counter.')
		if (await checkStop(false) !== 'running') throw new Error('Execution stop/control flag is set at reservation fence; no writer was launched.')
		const freshOperation = await args.store.read(operationSchema, operation.id)
		if (!freshOperation || JSON.stringify(freshOperation) !== JSON.stringify(currentOperation) || stopFlag.stopping)
			throw new Error('Operation/control changed at final reservation admission; no writer was launched.')
		if (newAttempt) await args.store.insertImmutable(attemptSchema, attempt)
		if (stopFlag.stopping) throw new Error('Execution stop/control flag is set before Attempt transition; no writer was launched.')
		await args.store.appendReceiptAndTransition(operationSchema, operation.id, freshOperation, attemptReceipt, (current) => {
			if (stopFlag.stopping) throw new Error('Execution stop/control flag is set during Attempt transition; no writer was launched.')
			return continuation.kind === 'continue' ? current : { ...current, attemptCount: attemptOrdinal, updatedAt: new Date().toISOString() }
		})
		const reserveReceipt: ReceiptRecord = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: continuation.kind === 'continue' ? 'execution-resource-continuation-reserved' : 'execution-resource-reserved', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { resourceId: resource.id, invocationId: invocation.invocationId, storeIdentity: invocation.storeIdentity, invocationStartedAt: invocation.startedAt, executionId, priorExecutionId: continuation.kind === 'continue' ? continuation.executionId : null, ...(continuation.kind === 'continue' && priorResource ? { priorCheckpointId: continuation.checkpointId, priorResourceSnapshot: priorResource, priorTransportObservation } : {}), attemptId: claim.attemptId, workspacePath: args.workspacePath, destinationKey: args.destinationKey }, createdAt: new Date().toISOString() }
		if (continuation.kind === 'continue' && priorResource) await args.store.appendReceiptAndTransition(resourceSchema, priorResource.id, priorResource, reserveReceipt, () => resource)
		else {
			await args.store.insertImmutable(receiptSchema, inputApplicationReceipt)
			await args.store.admitResource(resource, reserveReceipt)
			if (retained && continuation.kind === 'retained-candidate') await args.store.insertImmutable(receiptSchema, {
				id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'execution-retained-candidate-bound',
				sourceId: operation.expectedSource, baseId: operation.expectedBase, createdAt: new Date().toISOString(),
				payload: { kind: continuation.kind, candidateId: continuation.candidateId, producerExecutionId: continuation.producerExecutionId,
					producerResourceId: continuation.producerResourceId, producerTerminalReceiptId: continuation.producerTerminalReceiptId,
					candidateReceiptId: continuation.candidateReceiptId, planId: continuation.planId, assessmentId: continuation.assessmentId,
					assessmentReceiptId: continuation.assessmentReceiptId, ...(continuation.findingId === undefined ? {} : { findingId: continuation.findingId }),
					attemptId: attempt.id, episodeId: retained.plan.episodeId, executionId, resourceId: resource.id,
					invocationId: invocation.invocationId, retainedSourceSha: retained.candidate.sourceSha, retainedSourceKey: retained.sourceKey,
					originalAppliedReceiptId: retained.appliedReceiptId, creationReceiptId: retained.creationReceiptId, currentAppliedInputObservations, inputObservationKey,
					retainedTransports: retained.transports, maxConcurrent: retained.maxConcurrent },
			})
		}
	})
	let inheritedTransports: CanonicalProducerTransport[] = []
	let selection: ExecutionLaunchSelection | undefined
	let contextSnapshot: Record<string, unknown> = args.contextSnapshot
	let configuredInputSelection: string[] = []
	let transport: OwnedTransportReceipt | undefined
	let sourceBefore: SourceStateObservation | undefined
	let sourceExemptions: SourceTransportExemption[] = []
	let activeResource = resource
	let assertRetainedTransport: () => Promise<void> = async () => {}
	let launchAttempted = false
	let output: RepoOutputRouter
	let handle: HarnessSpawnHandle
	let stopRequested = false
	let currentChild: HarnessSpawnHandle['child'] | null = null
	let stopIntentSent = false
	const requestOwnedChildStop = (child: HarnessSpawnHandle['child']): void => {
		if (stopIntentSent || child.exitCode !== null || child.signalCode !== null) return
		stopIntentSent = true
		if (args.onStopIntent) args.onStopIntent(child)
		else child.kill('SIGINT')
	}
	stopFlag.interruptChild = () => { stopRequested = true; if (currentChild) requestOwnedChildStop(currentChild) }
	let stdoutClosed: Promise<void>
	let stderrClosed: Promise<void>
	let originalExitObserved = false, stdoutEndObserved = false, stderrEndObserved = false
	let observedExitCode: number | null = null, observedSignal: string | null = null
	try {
	output = new RepoOutputRouter(async (stream, sequence, text) => {
		await args.store.appendOutputChunk({ id: randomUUID(), changeId: operation.changeId, executionId, stream, sequence, payload: text, encodedBytes: Buffer.byteLength(text, 'utf8'), createdAt: new Date().toISOString() })
	})
	if (await checkStop() !== 'running') throw new Error('Execution stop/control flag is set before dispatch; no writer was launched.')
	if (admission) inheritedTransports = admission.transports
	selection = await args.resolveSelection()
	let selectedConfig: ReturnType<typeof parseConfigJson> | null = null
	if (retained) {
		selectedConfig = parseConfigJson(JSON.stringify(selection.contextSnapshot.effectiveConfig), 'Retained dispatch config snapshot rejected')
		const currentConfig = await loadConfig(workspaceBinding.projectRoot)
		if (selection.contextSnapshot.owningProjectRoot !== workspaceBinding.projectRoot
			|| resolveStoragePath(selectedConfig, workspaceBinding.projectRoot) !== workspaceBinding.storeFilePath
			|| JSON.stringify(selectedConfig) !== JSON.stringify(currentConfig.config))
			throw new Error('Retained dispatch selection has stale or foreign owning config/store target.')
		const cap = selectedConfig.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER
		if ((await args.store.list(resourceSchema)).filter((row) => row.state === 'reserved' || row.state === 'active').length > cap)
			throw new Error('Current retained dispatch concurrency cap is occupied; reserved intent remains held.')
	}
	if (selection.instructions !== args.instructions) throw new Error('Resolved execution instructions differ from the captured operation snapshot.')
	configuredInputSelection = selection.configuredInputSelection ?? []
	if (newAttempt && JSON.stringify(configuredInputSelection) !== JSON.stringify(appliedInventory))
		throw new Error('Configured inputs differ from creation-time application; preserving workspace and refusing launch.')
	const appliedInputsSnapshot = { key: appliedSnapshot.snapshotKey, receiptId: inputApplicationReceiptId, originExecutionId: inputApplicationExecutionId, inventory: [...appliedInventory], entries: appliedSnapshot.entries.map(({ entry, status, sourceDigest, destinationDigest, reason }) => ({ entry, status, sourceDigest, destinationDigest, reason })) }
	contextSnapshot = { ...args.contextSnapshot, ...selection.contextSnapshot, workspaceBinding: { ...workspaceBinding, appliedInventory: [...appliedInventory], inputApplicationKey: appliedSnapshot.snapshotKey }, configuredInputSelection: [...configuredInputSelection], appliedInputs: appliedInputsSnapshot, currentAppliedInputObservations, inputObservationKey, invocationId: invocation.invocationId, executionId, operationId: operation.id, revisionId: operation.revisionId, sourceId: operation.expectedSource, baseId: operation.expectedBase }
	transport = await createExecutionTransport({ worktree: workspaceBinding.workspacePath, executionId, operationId: operation.id, revisionId: operation.revisionId, sourceId: operation.expectedSource, baseId: operation.expectedBase, instructions: selection.instructions, contextSnapshot, harness: selection.harness })
	const exemption = transportExemption(transport)
	if (!args.git.observeSourceState) throw new Error('GitOps source-observation foundation is unavailable; refusing to launch.')
	sourceExemptions = [...(retained ? producerTransportExemptions(retained.transports) : producerTransportExemptions(inheritedTransports)), exemption]
	assertRetainedTransport = async (): Promise<void> => {
		if (continuation.kind === 'continue') for (const old of inheritedTransports) await readPhysicalTransport({ path: old.path, identity: old.identity, sha256: old.finalSha256, label: 'Continuation inherited transport' }, () => undefined)
		if (!retained) return
		for (const old of retained.transports) {
			// Transport identity/output binds original immutable Operation S, not actual corrective start C.
			const original = await args.store.read(executionSchema, old.executionId)
			if (!original) throw new Error('Retained producer Execution disappeared before physical transport readback.')
			const observed = await readProducerTransport({ value: old, execution: original, operation, workspacePath: workspaceBinding.workspacePath })
			if (JSON.stringify(observed) !== JSON.stringify(old)) throw new Error('Retained canonical transport changed before launch/admission.')
		}
	}
	await assertRetainedTransport()
	sourceBefore = await args.git.observeSourceState(workspaceBinding.workspacePath, sourceExemptions)
	if (retained && sourceBefore.head !== retained.candidate.sourceSha)
		throw new Error('Actual retained starting source differs from the exact admitted Candidate; refusing launch.')
	if (continuation.kind === 'new' && sourceBefore.head !== operation.expectedSource)
		throw new Error('Actual starting source differs from the admitted operation source; preserving workspace and refusing launch.')
	if ((await checkStop()) !== 'running') throw new Error('Execution stop/control flag is set before dispatch; no writer was launched.')
	await resolveCurrentWorkspaceBinding(workspaceBinding)
	const nextActiveResource: ResourceRecord = { ...resource, path: workspaceBinding.workspacePath, executionId, state: 'active', branch: workspaceBinding.branch, inventory: [...appliedInventory], metadata: { ...resource.metadata, inputApplicationKey: appliedSnapshot.snapshotKey, inputApplicationReceiptId, inputApplicationExecutionId, workspaceBinding, claim: { ...claim, executionId, phase: 'running' }, transport: { path: transport.path, identity: transport.identity, ...(retained ? { initialSha256: transport.initialSha256 } : {}) } }, updatedAt: new Date().toISOString() }
	const launchReceipt: ReceiptRecord = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'execution-launch-claimed', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { invocationId: invocation.invocationId, executionId, attemptId: claim.attemptId, resourceId: resource.id, storeIdentity: invocation.storeIdentity, invocationStartedAt: invocation.startedAt, harness: selection.harness, instructions: selection.instructions, contextSnapshot, sourceBefore, configIdentity: selection.configIdentity, workspaceBinding: { ...workspaceBinding, appliedInventory: [...appliedInventory], inputApplicationKey: appliedSnapshot.snapshotKey }, configuredInputSelection: [...configuredInputSelection], appliedInputs: appliedInputsSnapshot, currentAppliedInputObservations, inputObservationKey }, createdAt: new Date().toISOString() }
	await args.store.appendReceiptAndTransition(resourceSchema, resource.id, { state: 'reserved', ownerInvocationId: invocation.invocationId, metadata: resource.metadata }, launchReceipt, () => nextActiveResource)
	activeResource = nextActiveResource
	if ((await checkStop()) !== 'running') {
		if (retained) throw new Error('Execution stop/control flag is set before launch; no writer was launched.')
		const interruptedAt = new Date().toISOString()
		const stopReceiptId = randomUUID()
		const stoppedClaim: WriterClaim = { ...claim, executionId, phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId, checkpointId: stopReceiptId }
		const interrupted: ExecutionRecord = { id: executionId, changeId: operation.changeId, operationId: operation.id, revisionId: operation.revisionId, attempt: attemptOrdinal, harness: selection.harness, instructions: selection.instructions, contextSnapshot, startedAt: invocation.startedAt, stoppedAt: interruptedAt, outcome: 'interrupted-before-launch', metadata: { invocationId: invocation.invocationId, resourceId: resource.id, attemptId: attempt.id, configIdentity: selection.configIdentity, workspaceBinding: { ...workspaceBinding, appliedInventory: [...appliedInventory], inputApplicationKey: appliedSnapshot.snapshotKey }, appliedInventory: [...appliedInventory], inputApplicationReceiptId, inputApplicationExecutionId, inputApplicationKey: appliedSnapshot.snapshotKey, configuredInputSelection: [...configuredInputSelection], currentAppliedInputObservations, inputObservationKey } }
		const stopReceipt: ReceiptRecord = { id: stopReceiptId, changeId: operation.changeId, operationId: operation.id, kind: 'execution-terminal', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { executionId, resourceId: resource.id, invocationId: invocation.invocationId, attemptId: attempt.id, workspacePath: workspaceBinding.workspacePath, destinationKey: args.destinationKey, outcome: 'interrupted-before-launch', stdoutClosed: true, stderrClosed: true, inputApplicationKey: appliedSnapshot.snapshotKey, inputApplicationReceiptId, inputObservationKey }, createdAt: interruptedAt }
		const held: ResourceRecord = { ...activeResource, executionId, state: 'held', metadata: { ...activeResource.metadata, claim: stoppedClaim }, updatedAt: interruptedAt }
		const stoppedReceipt: ReceiptRecord = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'execution-resource-stopped', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { resourceId: resource.id, executionId, stopReceiptId }, createdAt: interruptedAt }
		await args.store.withSession(async () => {
			await args.store.insertImmutable(executionSchema, interrupted)
			await args.store.insertImmutable(receiptSchema, stopReceipt)
			await args.store.appendReceiptAndTransition(resourceSchema, resource.id, { state: 'active', ownerInvocationId: invocation.invocationId }, stoppedReceipt, () => held)
		})
		return { execution: interrupted, resource: held, verdict: null, source: compareSourceObservations(sourceBefore, sourceBefore, 'writer'), stopRequested: true, transport, candidate: null }
	}

		const hostLaunch: AssessmentHostLaunch | undefined = continuation.kind === 'retained-candidate' ? { resourceId: resource.id, executionId, attemptId: attempt.id, planId: continuation.planId, transport } : undefined
		await selection.beforeLaunch?.()
		if (hostLaunch) await selection.beforeRetainedLaunch?.(hostLaunch)
		if (continuation.kind === 'retained-candidate') {
			await readRetainedAdmission(args, continuation, workspaceBinding, true, hostLaunch)
			const currentConfig = await loadConfig(workspaceBinding.projectRoot)
			if (JSON.stringify(currentConfig.config) !== JSON.stringify(selectedConfig))
				throw new Error('Owning config changed after retained launch selection; refusing stale harness/cap dispatch.')
			const cap = currentConfig.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER
			if ((await args.store.list(resourceSchema)).filter((row) => row.state === 'reserved' || row.state === 'active').length > cap)
				throw new Error('Current concurrency cap changed before retained launch.')
		}
		await resolveCurrentWorkspaceBinding(workspaceBinding)
		if (JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !== JSON.stringify(currentAppliedInputObservations))
			throw new Error('Applied inputs changed after launch observation; preserving workspace and refusing child launch.')
		if (continuation.kind === 'continue') await assertRetainedTransport()
		// Final intent follows callbacks and physical proof. Retained work then
		// re-admits failure/context/control in its own fresh session before launch;
		// no remembered plan or earlier proof substitutes for that decision.
		if (await checkStop() !== 'running') throw new Error('Execution stop/control flag is set at final launch fence; no writer was launched.')
		if (continuation.kind === 'retained-candidate') {
			await readRetainedAdmission(args, continuation, workspaceBinding, true, hostLaunch)
			if (stopFlag.stopping) throw new Error('Execution stopped during final retained failure admission; no writer was launched.')
		}
		launchAttempted = true
		handle = await selection.launch({ outputPath: transport.path, writeOutput: (stream, chunk) => output.write(stream, chunk) })
		handle.child.once('exit', (code, signal) => {
			originalExitObserved = true
			observedExitCode = code
			observedSignal = signal
		})
		registerOutputFlusher(handle.child, () => output.close())
		currentChild = handle.child
		stdoutClosed = streamClosed(handle.child.stdout).then(() => { stdoutEndObserved = true })
		stderrClosed = streamClosed(handle.child.stderr).then(() => { stderrEndObserved = true })
		if (stopRequested || stopFlag.stopping) {
			stopRequested = true
			requestOwnedChildStop(handle.child)
		}
	} catch (error) {
		if (retained && !launchAttempted) {
			try { await persistNeverLaunched({ store: args.store, operation, attempt, resource: activeResource, executionId,
				invocation, selection, contextSnapshot, transport, sourceBefore, cause: error }) }
			catch (persistenceError) { throw new AggregateError([error, persistenceError], `Primary execution refusal: ${error instanceof Error ? error.message : String(error)}; exact never-launched persistence failed.`, { cause: error }) }
		} else {
			try { await (retained ? persistExactUnknownClaim : persistUnknownClaim)(args.store, operation, resource, activeResource, { ...claim, executionId, phase: 'unknown' }, error) }
			catch (persistenceError) { throw new AggregateError([error, persistenceError], `Primary execution refusal: ${error instanceof Error ? error.message : String(error)}; unknown claim persistence failed.`, { cause: error }) }
		}
		throw error
	}
	if (!selection || !transport || !sourceBefore) throw new Error('Owned prelaunch preparation did not complete.')
	try {
	const child = handle.child
	let exitCode = -1
	let signal: string | null = null
	let outputFailure: unknown = null
	let controlReadFailure: unknown = null
	const stopPoll = new Promise<void>((resolve) => {
		let finished = false
		const poll = async (): Promise<void> => {
			try {
				if (finished) return
				if (await checkStop() !== 'running') {
					stopRequested = true
					requestOwnedChildStop(child)
					finished = true
					resolve()
					return
				}
				if (child.exitCode !== null || child.signalCode !== null) {
					finished = true
					resolve()
					return
				}
				setTimeout(() => { void poll() }, 50)
			} catch (error) {
				if (finished) return
				controlReadFailure = error
				stopFlag.stopping = true
				stopRequested = true
				requestOwnedChildStop(child)
				finished = true
				resolve()
			}
		}
		void poll()
	})
	try {
		await Promise.all([waitForChildExit(child), stopPoll])
		const closed = await waitForChildClose(child)
		exitCode = closed.code
		signal = closed.signal
		originalExitObserved = true
		observedExitCode = exitCode
		observedSignal = signal
		await Promise.all([stdoutClosed, stderrClosed])
		try { await output.close() } catch (error) { outputFailure = error }
	} catch (error) {
		await stopPoll.catch(() => undefined)
		if (retained) throw error
		const heldClaim: WriterClaim = { ...claim, executionId, phase: 'unknown', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null }
		await persistUnknownClaim(args.store, operation, resource, activeResource, heldClaim, error)
		throw new Error(`Execution remains held until original exit, stream close, and Repo flush are acknowledged: ${error instanceof Error ? error.message : String(error)}`)
	} finally { stopFlag.interruptChild = undefined }

	try { await assertRetainedTransport() } catch (error) {
		if (retained) throw error
		await persistUnknownClaim(args.store, operation, resource, activeResource, { ...claim, executionId, phase: 'unknown', originalExitObserved: true, stdoutClosed: true, stderrClosed: true }, error)
		throw error
	}
	const sourceAfter = await args.git.observeSourceState(workspaceBinding.workspacePath, sourceExemptions)
	const source = compareSourceObservations(sourceBefore, sourceAfter, 'writer')
	const outputRead = await readExecutionTransport(transport, operation)
	if (retained && (controlReadFailure || outputFailure || exitCode !== 0 || signal !== null || outputRead.status !== 'ready' || !source.writerCandidate))
		throw controlReadFailure ?? outputFailure ?? new Error(`Retained attempted writer refused: exit=${exitCode}; signal=${signal ?? 'none'}; output=${outputRead.status}; sourceCommitted=${source.writerCandidate}`)
	stopRequested ||= stopFlag.stopping
	let verdict: TurnOut | null = null
	let dispute: ImplementationReport | null = null
	let outcome = controlReadFailure
		? `control-read-failed: ${controlReadFailure instanceof Error ? controlReadFailure.message : String(controlReadFailure)}`
		: outputFailure ? `output-flush-failed: ${outputFailure instanceof Error ? outputFailure.message : String(outputFailure)}`
			: stopRequested ? 'interrupted' : `failed: exit=${exitCode}; signal=${signal ?? 'none'}; output=${outputRead.status}`
	if (!outputFailure && !stopRequested && exitCode === 0 && signal === null && outputRead.status === 'ready') {
		try {
			const object = outputRead.output
			const commits = await args.commitCount(args.workspacePath)
			stopRequested ||= stopFlag.stopping
			const candidateSource = source.changedPaths.length > 0 || source.refOrIndexChanged
			const report = parseExecutionReport(JSON.stringify(object), commits)
			dispute = report.dispute
			verdict = report.verdict
			const documentedNoChange = verdict?.verdict === 'ready' && Boolean(verdict.notes?.trim()) && !candidateSource
			outcome = dispute ? 'disputed'
				: verdict?.verdict === 'partial' || verdict?.verdict === 'no-work-needed' ? `partial:${verdict.verdict}`
					: verdict && source.writerCandidate && (candidateSource || documentedNoChange) ? `completed:${verdict.verdict}` : 'source-uncommitted-hold'
		} catch (error) { if (retained) throw error; outcome = `invalid-output: ${error instanceof Error ? error.message : String(error)}` }
	}
	stopRequested ||= stopFlag.stopping
	if (stopRequested) { verdict = null; if (!controlReadFailure) outcome = 'interrupted' }
		const finalOperation = await args.store.read(operationSchema, operation.id).catch((error: unknown) => {
			controlReadFailure = error
			stopRequested = true
			stopFlag.stopping = true
			return null
		})
		const currentChange = await args.store.read(changeSchema, operation.changeId)
		const currentAttempt = await args.store.read(attemptSchema, attempt.id)
		const currentResources = await args.store.list(resourceSchema)
		const activeResourceAtAdmission = currentResources.find((row) => row.id === resource.id) ?? null
		const currentClaim = activeResourceAtAdmission ? readWriterClaim(activeResourceAtAdmission) : null
		if (retained && controlReadFailure) throw controlReadFailure
		stopRequested ||= stopFlag.stopping
		const initialCandidateBindingsMatch = !controlReadFailure && candidateTerminalBindingsMatch({
			operation: finalOperation, change: currentChange, attempt: currentAttempt,
			currentRevisionAdmitted: Boolean(finalOperation && currentChange && await isCurrentOperationRevision(args.store, finalOperation, currentChange.activeRevisionId)),
			resource: activeResourceAtAdmission, claim: currentClaim,
			transportPath: transport.path, expectedResourceId: resource.id, transportIdentity: transport.identity,
			expectedOperation: operation, expectedAttempt: attempt,
			expectedExecutionId: executionId, expectedInvocationId: invocation.invocationId,
			expectedAttemptOrdinal: attemptOrdinal,
			expectedDestinationKey: args.destinationKey, workspaceBinding, appliedInventory, inputApplicationKey: appliedSnapshot.snapshotKey,
		})
		const validWriterCompletion = !outputFailure && !stopRequested && exitCode === 0 && signal === null
		const parsedReadyWriter = validWriterCompletion && outputRead.status === 'ready' && verdict?.verdict === 'ready' && source.writerCandidate
		const sourceChanged = source.changedPaths.length > 0 || source.refOrIndexChanged
		const explainedNoChange = Boolean(parsedReadyWriter && verdict && verdict.commits === 0 && Boolean(verdict.notes?.trim()) && !sourceChanged)
		const committedCandidateWriter = Boolean(parsedReadyWriter && (sourceChanged || explainedNoChange))
		let candidate: CandidateRecord | null = null
		let candidateReceipt: ReceiptRecord | null = null
		let sourceAfterFreshness = sourceAfter
		let candidateFreshnessReason: string | null = null
		const candidateWriterShouldAdmit = committedCandidateWriter && initialCandidateBindingsMatch
			if (candidateWriterShouldAdmit) {
				try {
				if (JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !== JSON.stringify(currentAppliedInputObservations))
					throw new Error('Applied input contents changed during execution; fresh input observation is required before Candidate admission.')
				const observation = await observeCandidateSourceFreshness({ git: args.git, workspacePath: workspaceBinding.workspacePath, observed: sourceAfter, transportPaths: sourceExemptions })
				sourceAfterFreshness = observation.current
				if (!observation.freshness.fresh) candidateFreshnessReason = observation.freshness.reason
				else {
					const sourceSha = observation.current.head
					const baseSha = operation.expectedBase
					const treeSha = await args.git.resolveRef('HEAD^{tree}', workspaceBinding.workspacePath)
					const exactAfterRead = await observeCandidateSourceFreshness({ git: args.git, workspacePath: workspaceBinding.workspacePath, observed: observation.current, transportPaths: sourceExemptions })
					const verifiedHead = exactAfterRead.current.head
					const verifiedTree = exactAfterRead.current.treeSha ?? await args.git.resolveRef(`${verifiedHead}^{tree}`, workspaceBinding.workspacePath)
					if (!exactAfterRead.freshness.fresh || verifiedHead !== sourceSha || verifiedTree !== treeSha || observation.current.headRef !== sourceAfter.headRef) {
						candidateFreshnessReason = exactAfterRead.freshness.reason ?? 'Committed source HEAD/tree changed during Candidate observation.'
						sourceAfterFreshness = exactAfterRead.current
					} else {
						candidate = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, revisionId: operation.revisionId, sourceSha, baseSha, treeSha, assembledTreeSha: null, createdAt: new Date().toISOString(), evidenceRefs: [] }
						candidateReceipt = {
							id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'candidate-admitted',
							sourceId: operation.expectedSource, baseId: operation.expectedBase,
							payload: { candidateId: candidate.id, executionId, resourceId: resource.id, invocationId: invocation.invocationId,
								attemptId: attempt.id, revisionId: operation.revisionId, sourceBeforeKey: source.beforeKey,
								sourceAfterKey: source.afterKey, candidateSourceKey: observation.freshness.sourceKey,
								workspacePath: workspaceBinding.workspacePath, branch: workspaceBinding.branch, destinationKey: args.destinationKey,
								inputApplicationKey: appliedSnapshot.snapshotKey, inputApplicationReceiptId, inputObservationKey,
								...(retained ? { retainedCandidateId: retained.candidate.id, retainedPlanId: retained.plan.planId, retainedTransports: retained.transports } : continuation.kind === 'continue' ? { retainedTransports: inheritedTransports } : {}),
								freshEvidenceRequired: true, evidenceRefs: [] }, createdAt: new Date().toISOString(),
						}
					}
				}
			} catch (error) {
				if (retained) throw error
			candidate = null
				candidateReceipt = null
				candidateFreshnessReason = `Candidate source observation failed: ${error instanceof Error ? error.message : String(error)}`
			}
		} else if (committedCandidateWriter) {
			candidateFreshnessReason = candidateWriterShouldAdmit ? null : 'Candidate admission binding changed before persistence.'
		}
		const stoppedAt = new Date().toISOString()
		const stopReceiptId = randomUUID()
		const stoppedClaim: WriterClaim = { ...claim, executionId, phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId, checkpointId: stopReceiptId }
		const execution: ExecutionRecord = {
			id: executionId, changeId: operation.changeId, operationId: operation.id, revisionId: operation.revisionId,
			attempt: attemptOrdinal, harness: selection.harness, instructions: selection.instructions, contextSnapshot,
			startedAt: invocation.startedAt, stoppedAt, outcome,
			metadata: {
				invocationId: invocation.invocationId, resourceId: resource.id, attemptId: attempt.id, exitCode, signal,
				transport: { path: transport.path, identity: transport.identity, finalSha256: transport.finalSha256 ?? null },
				...(retained ? { retainedCandidateId: retained.candidate.id, retainedPlanId: retained.plan.planId, retainedTransports: retained.transports } : continuation.kind === 'continue' ? { retainedTransports: inheritedTransports } : {}),
				sourceBefore, sourceAfter: sourceAfterFreshness, sourceComparison: source, configIdentity: selection.configIdentity,
				workspaceBinding: { ...workspaceBinding, appliedInventory: [...appliedInventory], inputApplicationKey: appliedSnapshot.snapshotKey },
				appliedInventory: [...appliedInventory], inputApplicationKey: appliedSnapshot.snapshotKey, inputApplicationReceiptId, inputApplicationExecutionId,
				configuredInputSelection: [...configuredInputSelection], currentAppliedInputObservations, inputObservationKey,
				outputStatus: outputRead.status, outputReason: outputRead.status === 'ready' ? null : outputRead.reason,
				...(dispute ? { implementationDispute: dispute } : {}),
				outputFailure: outputFailure instanceof Error ? outputFailure.message : outputFailure === null ? null : String(outputFailure),
				...(candidate ? { candidateId: candidate.id, candidateSourceKey: candidateReceipt?.payload.candidateSourceKey ?? null, freshEvidenceRequired: true } : candidateFreshnessReason ? { candidateAdmissionFailure: candidateFreshnessReason } : {}),
			},
		}
		const admissionStopped = new Error('Invocation stopped during terminal admission; roll back Candidate and retain actual child facts.')
		try {
			const persistTerminal = () => args.store.withSession(async () => {
				const latestOperation = await args.store.read(operationSchema, operation.id)
				const latestChange = await args.store.read(changeSchema, operation.changeId)
				const latestAttempt = await args.store.read(attemptSchema, attempt.id)
				const latestResource = await args.store.read(resourceSchema, resource.id)
				const latestClaim = latestResource ? readWriterClaim(latestResource) : null
				// Stopped/no-Candidate admission and rollback retries own the same
				// exact active projection, not just its state/owner/metadata subset.
				if (retained && (!latestResource || !isDeepStrictEqual(JSON.parse(JSON.stringify(latestResource)), JSON.parse(JSON.stringify(activeResource)))))
					throw new Error('Retained terminal admission lost the exact active Resource projection; preserving last durable state.')
				const terminalBindingsMatch = candidateTerminalBindingsMatch({
					operation: latestOperation, change: latestChange, attempt: latestAttempt,
					currentRevisionAdmitted: Boolean(latestOperation && latestChange && await isCurrentOperationRevision(args.store, latestOperation, latestChange.activeRevisionId)),
					resource: latestResource, claim: latestClaim,
					transportPath: transport.path, expectedResourceId: resource.id, transportIdentity: transport.identity,
					expectedOperation: operation, expectedAttempt: attempt,
					expectedExecutionId: executionId, expectedInvocationId: invocation.invocationId,
					expectedAttemptOrdinal: attemptOrdinal,
					expectedDestinationKey: args.destinationKey, workspaceBinding, appliedInventory, inputApplicationKey: appliedSnapshot.snapshotKey,
				})
				const terminalStop = stopFlag.stopping || Boolean(latestOperation && (latestOperation.desiredControl !== 'running' || latestOperation.status !== operation.status))
				const finalAdmissionHold = !terminalStop && !terminalBindingsMatch
					? 'Execution binding changed before terminal receipt; preserve and inspect completed writer output.'
					: null
				if (terminalStop) {
					stopRequested = true
					stopFlag.stopping = true
					candidate = null
					candidateReceipt = null
					candidateFreshnessReason = null
					if (!controlReadFailure) outcome = 'interrupted'
					verdict = null
				} else if (finalAdmissionHold) {
					if (retained) throw new Error(finalAdmissionHold)
					candidate = null
					candidateReceipt = null
					candidateFreshnessReason = null
				}
				const finalOutcome = candidateFreshnessReason
					? `candidate-admission-hold: ${candidateFreshnessReason}`
					: finalAdmissionHold ? `execution-admission-hold: ${finalAdmissionHold}` : outcome
				const finalExecution: ExecutionRecord = {
					...execution,
					outcome: finalOutcome,
					metadata: {
						...execution.metadata,
						candidateId: candidate?.id ?? null,
						candidateSourceKey: candidateReceipt?.payload.candidateSourceKey ?? null,
						freshEvidenceRequired: candidate !== null,
						...(finalAdmissionHold ? { candidateAdmissionFailure: null, finalAdmissionFailure: finalAdmissionHold } : {}),
						...(terminalStop ? { candidateAdmissionFailure: null } : {}),
						...(candidateFreshnessReason ? { candidateAdmissionFailure: candidateFreshnessReason } : {}),
				},
				}
				const terminalReceipt: ReceiptRecord = {
					id: stopReceiptId, changeId: operation.changeId, operationId: operation.id, kind: 'execution-terminal',
					sourceId: operation.expectedSource, baseId: operation.expectedBase,
					payload: { executionId, resourceId: resource.id, invocationId: invocation.invocationId, attemptId: attempt.id,
						workspacePath: workspaceBinding.workspacePath, destinationKey: args.destinationKey, outcome: finalOutcome, stoppedAt,
						stdoutClosed: true, stderrClosed: true, outputStatus: outputRead.status, candidateId: candidate?.id ?? null,
						transport: { path: transport.path, identity: transport.identity, finalSha256: transport.finalSha256 ?? null },
						inputApplicationKey: appliedSnapshot.snapshotKey, inputApplicationReceiptId, inputObservationKey,
						candidateSourceKey: candidateReceipt?.payload.candidateSourceKey ?? null, freshEvidenceRequired: candidate !== null },
					createdAt: stoppedAt,
				}
				const resourceReceipt: ReceiptRecord = {
					id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'execution-resource-stopped',
					sourceId: operation.expectedSource, baseId: operation.expectedBase,
					payload: { executionId, resourceId: resource.id, outcome: finalOutcome, sourceKey: source.afterKey,
						stopReceiptId: terminalReceipt.id, candidateId: candidate?.id ?? null }, createdAt: stoppedAt,
				}
				const terminalResource = retained ? latestResource! : activeResource
				const finalResource: ResourceRecord = {
					...terminalResource,
					executionId,
					state: candidate !== null ? 'released' : 'held',
					metadata: { ...terminalResource.metadata, claim: stoppedClaim, transport: { path: transport.path, identity: transport.identity, finalSha256: transport.finalSha256 ?? null } },
					updatedAt: stoppedAt,
				}
				if (candidate) {
					if (!terminalBindingsMatch) throw new Error('Candidate execution binding changed before atomic terminal admission.')
					await assertRetainedTransport()
					if (JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !== JSON.stringify(currentAppliedInputObservations))
						throw new Error('Applied inputs changed before atomic Candidate admission.')
					const finalSource = await observeCandidateSourceFreshness({ git: args.git, workspacePath: workspaceBinding.workspacePath, observed: sourceAfterFreshness, transportPaths: sourceExemptions })
					const finalHead = finalSource.current.head
					const finalTree = await args.git.resolveRef('HEAD^{tree}', workspaceBinding.workspacePath)
					if (!finalSource.freshness.fresh || finalHead !== candidate.sourceSha || finalTree !== candidate.treeSha
						|| candidate.changeId !== operation.changeId || candidate.revisionId !== operation.revisionId
						|| candidate.sourceSha !== finalSource.current.head || candidate.baseSha !== operation.expectedBase)
						throw new Error(finalSource.freshness.reason ?? 'Candidate source/base/revision changed before atomic terminal admission.')
					if (stopFlag.stopping) throw admissionStopped
					await args.store.insertImmutable(candidateSchema, candidate)
					if (stopFlag.stopping) throw admissionStopped
					await args.store.insertImmutable(receiptSchema, candidateReceipt!)
					if (stopFlag.stopping) throw admissionStopped
				}
				await args.store.insertImmutable(executionSchema, finalExecution)
				if (stopFlag.stopping && !terminalStop) throw admissionStopped
				await args.store.insertImmutable(receiptSchema, terminalReceipt)
				if (stopFlag.stopping && !terminalStop) throw admissionStopped
				await args.store.appendReceiptAndTransition(resourceSchema, resource.id, retained ? terminalResource : { state: 'active', ownerInvocationId: invocation.invocationId, metadata: activeResource.metadata }, resourceReceipt, () => {
					if (stopFlag.stopping && !terminalStop) throw admissionStopped
					return finalResource
				})
				if (stopFlag.stopping && !terminalStop) throw admissionStopped
				return { execution: finalExecution, resource: finalResource, verdict, source, stopRequested, transport, candidate }
			})
			try {
				const committed = await persistTerminal()
				// The real adapter commit is terminal admission. A signal while it
				// commits cannot roll back an immutable Candidate; stop downstream.
				return stopFlag.stopping ? { ...committed, stopRequested: true } : committed
			}
			catch (error) {
				if (error !== admissionStopped) throw error
				// Same actual execution/exit/pipe facts; no new writer or allowance.
				const committed = await persistTerminal()
				return stopFlag.stopping ? { ...committed, stopRequested: true } : committed
			}
		} catch (error) {
			if (retained) throw error
			await persistUnknownClaim(args.store, operation, resource, activeResource, { ...claim, executionId, phase: 'unknown', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, checkpointId: stopReceiptId }, error, transport)
			throw new Error(`Execution stopped but terminal/resource persistence failed; resource remains held: ${error instanceof Error ? error.message : String(error)}`)
		}
	} catch (error) {
		if (!retained) throw error
		try {
			await persistExactUnknownClaim(args.store, operation, resource, activeResource,
				{ ...claim, executionId, phase: 'unknown', originalExitObserved, stdoutClosed: stdoutEndObserved,
					stderrClosed: stderrEndObserved, stopReceiptId: null }, error,
				{ launchInvoked: true, childHandleObserved: true, exitCode: observedExitCode, signal: observedSignal })
		} catch (persistenceError) {
			throw new AggregateError([error, persistenceError], `Primary retained attempted-child refusal: ${error instanceof Error ? error.message : String(error)}; exact unknown checkpoint/held transition unproven.`, { cause: error })
		}
		throw error
	}
	}


	function streamClosed(stream: import('node:stream').Readable | null): Promise<void> {

	if (!stream) return Promise.resolve()
	return new Promise((resolve, reject) => {
		stream.once('end', resolve)
		stream.once('error', reject)
		if ('readableEnded' in stream && stream.readableEnded) resolve()
	})
}

/** Host proof is absence of a launch invocation, not an invented child exit. */
async function persistNeverLaunched(args: {
	store: WorkflowStore; operation: OperationRecord; attempt: AttemptRecord; resource: ResourceRecord;
	executionId: string; invocation: InvocationContext; selection: ExecutionLaunchSelection | undefined;
	contextSnapshot: Record<string, unknown>; transport: OwnedTransportReceipt | undefined;
	sourceBefore: SourceStateObservation | undefined; cause: unknown
}): Promise<void> {
	const { store, operation, attempt, resource, executionId, invocation } = args
	const stoppedAt = new Date().toISOString(), stopReceiptId = randomUUID()
	const evidence = { kind: 'never-launched', launchInvoked: false, childHandleObserved: false, childExitObserved: false, streamsCreated: false }
	await store.withSession(async () => {
		const [current, currentOperation, currentAttempt] = await Promise.all([
			store.read(resourceSchema, resource.id), store.read(operationSchema, operation.id), store.read(attemptSchema, attempt.id),
		])
		const claim = current ? readWriterClaim(current) : null
		const { attemptCount: _beforeCount, updatedAt: _beforeTime, desiredControl: _beforeControl, ...beforeStable } = operation
		const { attemptCount: _count, updatedAt: _time, desiredControl: _control, ...currentStable } = currentOperation ?? {}
		if (!current || JSON.stringify(current) !== JSON.stringify(resource) || !currentOperation
			|| JSON.stringify(beforeStable) !== JSON.stringify(currentStable) || currentOperation.attemptCount !== attempt.ordinal
			|| JSON.stringify(currentAttempt) !== JSON.stringify(attempt) || !claim
			|| current.ownerInvocationId !== invocation.invocationId || claim.invocationId !== invocation.invocationId
			|| claim.ownerPid !== process.pid || claim.ownerStartedAt !== invocation.startedAt
			|| claim.executionId !== executionId || claim.attemptId !== attempt.id || claim.revisionId !== operation.revisionId
			|| claim.workspacePath !== current.path || claim.destinationKey !== current.metadata.destinationKey
			|| (current.state !== 'reserved' && current.state !== 'active'))
			throw new Error('Never-launched refusal no longer owns the exact current Resource/Attempt/Operation; preserving durable state.')
		const stoppedClaim: WriterClaim = { ...claim, executionId, phase: 'stopped', originalExitObserved: false,
			stdoutClosed: false, stderrClosed: false, stopReceiptId, checkpointId: stopReceiptId }
		const reason = args.cause instanceof Error ? args.cause.message : String(args.cause)
		const execution: ExecutionRecord = { id: executionId, changeId: operation.changeId, operationId: operation.id,
			revisionId: operation.revisionId, attempt: attempt.ordinal, harness: args.selection?.harness ?? {},
			instructions: args.selection?.instructions ?? '', contextSnapshot: args.contextSnapshot,
			startedAt: invocation.startedAt, stoppedAt, outcome: 'never-launched',
			metadata: { invocationId: invocation.invocationId, resourceId: current.id, attemptId: attempt.id,
				cessationEvidence: evidence, ownerPid: claim.ownerPid, ownerStartedAt: claim.ownerStartedAt, refusalReason: reason, selectionResolved: args.selection !== undefined,
				configIdentity: args.selection?.configIdentity ?? null, workspaceBinding: current.metadata.workspaceBinding,
				inputApplicationReceiptId: current.metadata.inputApplicationReceiptId, inputApplicationKey: current.metadata.inputApplicationKey,
				...(args.transport ? { transport: args.transport } : {}), ...(args.sourceBefore ? { sourceBefore: args.sourceBefore } : {}) } }
		const terminal: ReceiptRecord = { id: stopReceiptId, changeId: operation.changeId, operationId: operation.id,
			kind: 'execution-terminal', sourceId: operation.expectedSource, baseId: operation.expectedBase, createdAt: stoppedAt,
			payload: { executionId, resourceId: current.id, invocationId: invocation.invocationId, attemptId: attempt.id,
				revisionId: operation.revisionId, workspacePath: current.path, destinationKey: claim.destinationKey,
				outcome: execution.outcome, stoppedAt, ownerPid: claim.ownerPid, ownerStartedAt: claim.ownerStartedAt, noChildLaunched: true, originalExitObserved: false,
				stdoutClosed: false, stderrClosed: false, cessationEvidence: evidence, candidateId: null, refusalReason: reason } }
		const stopped: ReceiptRecord = { id: randomUUID(), changeId: operation.changeId, operationId: operation.id,
			kind: 'execution-resource-stopped', sourceId: operation.expectedSource, baseId: operation.expectedBase, createdAt: stoppedAt,
			payload: { resourceId: current.id, executionId, stopReceiptId, cessationEvidence: evidence } }
		const held: ResourceRecord = { ...current, executionId, state: 'held', updatedAt: stoppedAt,
			metadata: { ...current.metadata, claim: stoppedClaim, cessationEvidence: evidence } }
		await store.insertImmutable(executionSchema, execution)
		await store.insertImmutable(receiptSchema, terminal)
		await store.appendReceiptAndTransition(resourceSchema, current.id,
			{ state: current.state, ownerInvocationId: current.ownerInvocationId, executionId: current.executionId, path: current.path, branch: current.branch, metadata: current.metadata }, stopped, () => held)
		const saved = await Promise.all([store.read(executionSchema, executionId), store.read(receiptSchema, terminal.id),
			store.read(receiptSchema, stopped.id), store.read(resourceSchema, current.id)])
		// Repo returns JSON records with adapter-owned prototypes/field order.
		// Compare every JSON value, not JS allocation identity/prototypes.
		if (!isDeepStrictEqual(JSON.parse(JSON.stringify(saved)), JSON.parse(JSON.stringify([execution, terminal, stopped, held]))))
			throw new Error('Never-launched immutable terminal/held transition failed exact readback.')
	})
}

async function persistExactUnknownClaim(store: WorkflowStore, operation: OperationRecord, resource: ResourceRecord, active: ResourceRecord, claim: WriterClaim, cause: unknown, childFacts?: Record<string, unknown>): Promise<void> {
	const checkpointId = claim.checkpointId ?? randomUUID()
	const unknownClaim: WriterClaim = { ...claim, phase: 'unknown', checkpointId }
	const receipt: ReceiptRecord = { id: checkpointId, changeId: operation.changeId, operationId: operation.id, kind: 'execution-writer-unknown', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { resourceId: resource.id, executionId: unknownClaim.executionId, invocationId: unknownClaim.invocationId, revisionId: unknownClaim.revisionId, attemptId: unknownClaim.attemptId, workspacePath: unknownClaim.workspacePath, destinationKey: unknownClaim.destinationKey, claim: unknownClaim, ...(childFacts ? { childFacts } : {}), reason: cause instanceof Error ? cause.message : String(cause) }, createdAt: new Date().toISOString() }
	await store.withSession(async () => {
		const current = await store.read(resourceSchema, resource.id)
		const owned = current ? readWriterClaim(current) : null
		if (!current || JSON.stringify(current) !== JSON.stringify(active) || !owned
			|| current.ownerInvocationId !== claim.invocationId || owned.invocationId !== claim.invocationId
			|| owned.ownerPid !== claim.ownerPid || owned.ownerStartedAt !== claim.ownerStartedAt
			|| owned.executionId !== claim.executionId || owned.attemptId !== claim.attemptId || owned.revisionId !== claim.revisionId
			|| owned.workspacePath !== claim.workspacePath || owned.destinationKey !== claim.destinationKey)
			throw new Error('Unknown-writer persistence lost the exact current owner/Resource claim; preserving last durable state.')
		const held: ResourceRecord = { ...current, state: 'held', metadata: { ...current.metadata, claim: unknownClaim }, updatedAt: receipt.createdAt }
		await store.appendReceiptAndTransition(resourceSchema, resource.id,
			{ state: current.state, ownerInvocationId: current.ownerInvocationId, executionId: current.executionId, path: current.path, branch: current.branch, metadata: current.metadata }, receipt, () => held)
		if (JSON.stringify(await store.read(resourceSchema, resource.id)) !== JSON.stringify(held)
			|| JSON.stringify(await store.read(receiptSchema, receipt.id)) !== JSON.stringify(receipt))
			throw new Error('Unknown-writer held transition failed exact readback.')
	})
}

async function persistUnknownClaim(store: WorkflowStore, operation: OperationRecord, resource: ResourceRecord, active: ResourceRecord, claim: WriterClaim, cause: unknown, transport?: OwnedTransportReceipt): Promise<void> {
	const checkpointId = claim.checkpointId ?? randomUUID()
	const unknownClaim: WriterClaim = { ...claim, phase: 'unknown', checkpointId }
	const receipt: ReceiptRecord = { id: checkpointId, changeId: operation.changeId, operationId: operation.id, kind: 'execution-writer-unknown', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { resourceId: resource.id, executionId: unknownClaim.executionId, invocationId: unknownClaim.invocationId, revisionId: unknownClaim.revisionId, attemptId: unknownClaim.attemptId, workspacePath: unknownClaim.workspacePath, destinationKey: unknownClaim.destinationKey, claim: unknownClaim, ...(transport?.finalSha256 ? { transport } : {}), reason: cause instanceof Error ? cause.message : String(cause) }, createdAt: new Date().toISOString() }
	const state = active.state as 'reserved' | 'active' | 'held' | 'released'
	try {
		await store.appendReceiptAndTransition(resourceSchema, resource.id, { state, ownerInvocationId: active.ownerInvocationId }, receipt, (current) => ({ ...current, state: 'held' as const, metadata: { ...current.metadata, claim: unknownClaim }, updatedAt: new Date().toISOString() }))
	} catch { /* Preserve the last durable claim; never treat failed persistence as acknowledgment. */ }
}

function digest(bytes: Buffer): string { return createHash('sha256').update(bytes).digest('hex') }

async function fileIdentity(filePath: string): Promise<{ dev: number; ino: number }> {
	const value = await lstat(filePath)
	if (!value.isFile() || value.isSymbolicLink()) throw new Error(`Execution transport is not a regular file: ${filePath}`)
	return { dev: value.dev, ino: value.ino }
}

async function createExecutionTransport(args: { worktree: string; executionId: string; operationId: string; revisionId: string; sourceId: string | null; baseId: string | null; instructions: string; contextSnapshot: Record<string, unknown>; harness: Record<string, unknown> }): Promise<OwnedTransportReceipt> {
	const executionPrefix = path.join(args.worktree, '.trowel', 'executions', args.executionId)
	const target = path.join(executionPrefix, `turn-out-${randomUUID()}.json`)
	await mkdir(path.dirname(executionPrefix), { recursive: true })
	await mkdir(executionPrefix, { recursive: false })
	const initialText = JSON.stringify({ schema: 'trowel.execution-output.v1', executionId: args.executionId, operationId: args.operationId, revisionId: args.revisionId, sourceId: args.sourceId, baseId: args.baseId, instructions: args.instructions, contextSnapshot: args.contextSnapshot, harness: args.harness, verdict: null }, null, 2)
	const handle = await open(target, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600)
	try { await handle.writeFile(initialText, 'utf8') } finally { await handle.close() }
	const bytes = await readFile(target)
	return { executionId: args.executionId, path: target, identity: await fileIdentity(target), initialSha256: digest(bytes) }
}

function transportExemption(receipt: OwnedTransportReceipt): SourceTransportExemption {
	return { path: receipt.path, executionId: receipt.executionId, identity: receipt.identity }
}

async function readExecutionTransport(receipt: OwnedTransportReceipt, operation: Pick<OperationRecord, 'id' | 'revisionId' | 'expectedSource' | 'expectedBase'>): Promise<TransportReadResult> {
	let current: { dev: number; ino: number }
	let bytes: Buffer
	try { current = await fileIdentity(receipt.path); bytes = await readFile(receipt.path) }
	catch (error) {		if ((error as { code?: string }).code === 'ENOENT') return { status: 'missing', reason: `Execution output is missing: ${receipt.path}` }
		return { status: 'malformed', reason: error instanceof Error ? error.message : String(error) }
	}
	if (current.dev !== receipt.identity.dev || current.ino !== receipt.identity.ino) return { status: 'stale', reason: `Execution output file identity changed: ${receipt.path}` }
	// A malformed result is not success, but its stopped physical bytes still
	// need immutable provenance before a later mechanical continuation.
	const finalDigest = digest(bytes)
	try {
		await readPhysicalTransport({ path: receipt.path, identity: receipt.identity, sha256: finalDigest, label: 'Stopped execution transport' }, () => undefined)
		receipt.finalSha256 = finalDigest
	} catch (error) { return { status: 'stale', reason: error instanceof Error ? error.message : String(error) } }
	let object: ExecutionTransportValue
	try { object = validateJson(executionOutputPipe, bytes.toString('utf8'), 'Execution output rejected') }
	catch (error) { return { status: 'malformed', reason: error instanceof Error ? error.message : String(error) } }
	if (object.executionId !== receipt.executionId) return { status: 'stale', reason: 'Execution output belongs to a different execution.' }
	if (object.operationId !== operation.id || object.revisionId !== operation.revisionId || object.sourceId !== operation.expectedSource || object.baseId !== operation.expectedBase)
		return { status: 'stale', reason: 'Execution output operation, revision, source, or base binding changed.' }
	receipt.finalSha256 = digest(bytes)
	return { status: 'ready', output: object, sha256: receipt.finalSha256 }
}

export async function cleanupExecutionTransport(receipt: OwnedTransportReceipt): Promise<boolean> {
	try {
		const current = await readFile(receipt.path)
		const currentIdentity = await fileIdentity(receipt.path)
		if (currentIdentity.dev !== receipt.identity.dev || currentIdentity.ino !== receipt.identity.ino || digest(current) !== (receipt.finalSha256 ?? receipt.initialSha256)) return false
		await unlink(receipt.path)
		return true
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT') return false
		throw error
	}
}

export class BoundedOutputChannel {
	readonly highWaterMark = 64 * 1024
	#pending: string[] = []
	#pendingBytes = 0
	#sequence = 0n
	#failed: unknown = null
	#decoder = new StringDecoder('utf8')

	readonly stream: OutputChannel
	private readonly append: OutputAppender
	constructor(stream: OutputChannel, append: OutputAppender) { this.stream = stream; this.append = append }

	async write(chunk: Buffer | string): Promise<void> {
		if (this.#failed) throw this.#failed
		const operation = this.#tail.then(() => this.#write(chunk))
		this.#tail = operation
		return operation
	}

	async close(): Promise<void> {
		const operation = this.#tail.then(async () => {
			if (this.#closed) return
			if (this.#failed) throw this.#failed
			this.#closed = true
			await this.#consume(this.#decoder.end())
			if (this.#pendingBytes) await this.#appendPending()
		})
		this.#tail = operation
		return operation
	}

	#tail: Promise<void> = Promise.resolve()
	#closed = false

	async #write(chunk: Buffer | string): Promise<void> {
		if (this.#closed) throw new Error(`Output channel '${this.stream}' is already closed.`)
		if (this.#failed) throw this.#failed
		await this.#consume(typeof chunk === 'string' ? chunk : this.#decoder.write(chunk))
	}

	async #consume(input: string): Promise<void> {
		let start = 0
		let segmentStart = 0
		let bytes = 0
		for (const point of input) {
			const pointBytes = Buffer.byteLength(point, 'utf8')
			if (this.#pendingBytes + bytes + pointBytes > this.highWaterMark) {
				this.#appendText(input.slice(segmentStart, start))
				await this.#appendPending()
				segmentStart = start
				bytes = 0
			}
			start += point.length
			bytes += pointBytes
			if (this.#pendingBytes + bytes === this.highWaterMark) {
				this.#appendText(input.slice(segmentStart, start))
				await this.#appendPending()
				segmentStart = start
				bytes = 0
			}
		}
		if (segmentStart < input.length) this.#appendText(input.slice(segmentStart))
		if (this.#pendingBytes >= this.highWaterMark) await this.#appendPending()
	}

	#appendText(text: string): void {
		if (!text) return
		this.#pending.push(text)
		this.#pendingBytes += Buffer.byteLength(text, 'utf8')
	}

	async #appendPending(): Promise<void> {
		if (!this.#pendingBytes) return
		const text = this.#pending.join('')
		const sequence = (this.#sequence + 1n).toString()
		try {
			await this.append(this.stream, sequence, text)
			this.#pending = []
			this.#pendingBytes = 0
			this.#sequence += 1n
		}
		catch (error) { this.#failed = error; throw error }
	}
}

export class RepoOutputRouter {
	readonly stdout: BoundedOutputChannel
	readonly stderr: BoundedOutputChannel
	constructor(append: OutputAppender) { this.stdout = new BoundedOutputChannel('stdout', append); this.stderr = new BoundedOutputChannel('stderr', append) }
	async write(stream: OutputChannel, chunk: Buffer | string): Promise<void> { await (stream === 'stdout' ? this.stdout : this.stderr).write(chunk) }
	async close(): Promise<void> { await Promise.all([this.stdout.close(), this.stderr.close()]) }
}

type HarnessOutputBridge = Writable & { channel(stream: OutputChannel): Writable; finish(): Promise<void> }

export function createHarnessOutputBridge(router: RepoOutputRouter): HarnessOutputBridge {
	const makeChannel = (stream: OutputChannel): Writable => new Writable({
		write(chunk, _encoding, callback) {
			void (async () => {
				let error: Error | undefined
				try { await router.write(stream, chunk) } catch (cause) { error = cause as Error }
				process.nextTick(callback, error)
			})()
		},
		final(callback) {
			void (async () => {
				let error: Error | undefined
				try { await (stream === 'stdout' ? router.stdout : router.stderr).close() } catch (cause) { error = cause as Error }
				process.nextTick(callback, error)
			})()
		},
	})
	const stdout = makeChannel('stdout')
	const stderr = makeChannel('stderr')
	let finishPromise: Promise<void> | null = null
	const finish = (): Promise<void> => {
		if (!finishPromise) finishPromise = Promise.all([finishWritable(stdout), finishWritable(stderr)]).then(() => router.close())
		return finishPromise
	}
	return Object.assign(stdout, { channel: (stream: OutputChannel) => stream === 'stdout' ? stdout : stderr, finish })
}

function finishWritable(stream: Writable): Promise<void> {
	if (stream.writableFinished) return Promise.resolve()
	if (stream.destroyed) return Promise.reject(new Error('output bridge destination was destroyed before finish'))
	return new Promise((resolve, reject) => {
		const onError = (error: Error): void => reject(error)
		stream.once('error', onError)
		stream.end(() => {
			stream.removeListener('error', onError)
			resolve()
		})
	})
}

export function compareCandidateSource(before: SourceStateObservation, after: SourceStateObservation, actor: SourceActor): SourceComparison {
	return compareSourceObservations(before, after, actor)
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeAll, afterAll } = import.meta.vitest
	const { mkdtemp, rm, writeFile, mkdir, readFile, lstat } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')
	const { spawnHarness, waitForChildClose, waitForChildExit } = await import('../harnesses/process.ts')
	const { createRepoGit } = await import('../utils/git-ops.ts')
	const { setupTestRepo } = await import('../test-utils/git-repo.ts')
	const { WorkflowStore } = await import('../storages/workflow-store.ts')
	const { randomUUID } = await import('node:crypto')
	const { candidateSchema, executionSchema, gateSchema, operationSchema, receiptSchema, resourceSchema, revisionSchema } = await import('../storages/models.ts')
	const { withInvocationClaim } = await import('./ownership.ts')
	const { compareSourceObservations } = await import('./candidate-source.ts')
	const { exec } = await import('../utils/shell.ts')

	async function runnerFixture(): Promise<{ repo: Awaited<ReturnType<typeof setupTestRepo>>; store: Awaited<ReturnType<typeof WorkflowStore.open>>; args: OwnedExecutionArgs; setMode(mode: string): void; setWorkspace(operationId: string, workspacePath: string): void; createWorktree(branch: string): Promise<string>; waitForChildReady(): Promise<void>; waitForStopSignal(): Promise<void>; openControlStore(): Promise<Awaited<ReturnType<typeof WorkflowStore.open>>>; stopChild(): Promise<void>; trackRun(run: Promise<unknown>): void; reopen(): Promise<Awaited<ReturnType<typeof WorkflowStore.open>>>; close(): Promise<void> }> {
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-owned-runner-'))
		const repo = await setupTestRepo({ prefix: 'trowel-owned-runner-repo-' })
		const git = createRepoGit(repo.root)
		const createdWorktrees: Array<{ path: string; branch: string }> = []
		const workspacePaths = new Map<string, string>()
		const store = await WorkflowStore.open({ filePath: path.join(root, 'workflow.json'), projectRoot: repo.root, projectId: 'owned-runner-test', initialize: true })
		expect(store.identity.projectRoot).toBe(repo.root)
		const timestamp = new Date().toISOString()
		const changeId = '1'
		const revisionId = randomUUID()
		const operationId = randomUUID()
		const attemptId = randomUUID()
		const source = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD'])).stdout.trim()
		const change = { id: changeId, title: 'Runner fixture', body: 'bounded real process test', targetBranch: 'main', changeBranch: 'main', createdAt: timestamp, closedAt: null, activeRevisionId: revisionId, materialization: {} }
		const operation: OperationRecord = { id: operationId, changeId, revisionId, kind: 'implement', sliceIds: [], expectedVersion: '1', sourceRef: 'refs/heads/main', destinationRef: 'refs/heads/main', expectedSource: source, expectedBase: source, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp }
		await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp })
		await store.insertImmutable(revisionSchema, { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: {}, blockerGraph: {}, approvedAt: timestamp, approvedBy: 'fixture' })
		await store.admitOperation(operation, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: source, baseId: source, payload: {}, createdAt: timestamp })
		const attempt: AttemptRecord = { id: attemptId, changeId, operationId, ordinal: '1', budget: '0', consumedAt: timestamp, recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
		workspacePaths.set(operationId, repo.root)
		let mode = 'candidate'
		let readyResolve: (() => void) | undefined
		const childReady = new Promise<void>((resolve) => { readyResolve = resolve })
		let signalResolve: (() => void) | undefined
		const childSignal = new Promise<void>((resolve) => { signalResolve = resolve })
		const childHandles: Array<{ child: HarnessSpawnHandle['child']; close: ReturnType<typeof waitForChildClose>; waitForExit: Promise<number> }> = []
		const activeRuns = new Set<Promise<unknown>>()
		const script = "const fs=require('node:fs');const cp=require('node:child_process');const outputPath=process.argv[1];const mode=process.argv[2];const output=JSON.parse(fs.readFileSync(outputPath,'utf8'));const run=()=>{process.stdout.write('runner stdout 🙂');process.stderr.write('runner stderr');if(mode==='candidate'){fs.writeFileSync('README.md','candidate source\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['-c','user.name=Fixture Writer','-c','user.email=fixture@example.test','commit','-q','-m','candidate from fixture child'])}if(mode==='dirty'){fs.writeFileSync('README.md','uncommitted writer data\\n')}if(mode==='preserve-check'&&(fs.readFileSync('README.md','utf8')!=='uncommitted writer data\\n'||fs.readFileSync('manual.sentinel','utf8')!=='manual sentinel\\n')){output.verdict='partial';output.notes='Preserved files unreadable.';fs.writeFileSync(outputPath,JSON.stringify(output));process.exitCode=31}output.verdict=output.verdict||'ready';output.notes=output.notes||'Fixture result.';if(mode==='missing'){fs.unlinkSync(outputPath)}else if(mode==='malformed'){fs.writeFileSync(outputPath,'{bad json')}else if(mode==='wrong-binding'){output.executionId='10000000-0000-4000-8000-000000000001';fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='wrong-source'){output.sourceId='wrong-source';fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='wrong-verdict-type'){output.verdict=42;fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='wrong-operation'){output.operationId='10000000-0000-4000-8000-000000000002';fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='wrong-revision'){output.revisionId='10000000-0000-4000-8000-000000000003';fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='wrong-base'){output.baseId='wrong-base';fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='stale'){fs.writeFileSync(outputPath+'.manual','manual replacement');fs.renameSync(outputPath+'.manual',outputPath)}else if(mode==='no-change'){output.notes='No source change was warranted.';fs.writeFileSync(outputPath,JSON.stringify(output))}else if(mode==='candidate'||mode==='gated'||mode==='dirty'||mode==='nonzero'){output.notes='Committed a candidate source change.';fs.writeFileSync(outputPath,JSON.stringify(output))}if(mode==='nonzero')process.exitCode=17};if(mode==='silent-stop'){process.on('SIGINT',()=>{process.stdout.write('SIGINT_HANDLER\\n');process.stdout.write('final stdout 🙂');process.stderr.write('final stderr λ');setTimeout(()=>process.exit(0),200)});process.stdout.write('SILENT_READY\\n');setInterval(()=>{},1000)}else if(mode==='controlled-stop'){process.on('SIGINT',()=>{process.stdout.write('CONTROLLED_SIGINT\\n');process.stdout.write('final controlled stdout 🙂',()=>process.stderr.write('final controlled stderr λ',()=>process.exit(0)))});process.stdout.write('CONTROLLED_READY\\n');setInterval(()=>{},1000)}else if(mode==='gated')process.stdin.once('data',run);else run()"
		const args: OwnedExecutionArgs = {
			store, git, operation,
			attempt, workspacePath: repo.root, destinationKey: 'main', instructions: 'Implement the accepted fixture.', contextSnapshot: { fixture: true }, maxConcurrent: 1,
			commitCount: async (worktreePath) => Number((await exec('git', ['-C', worktreePath, 'rev-list', '--count', `${source}..HEAD`])).stdout.trim()),
			resolveSelection: async () => ({
				harness: { name: 'fixture-node', model: null }, instructions: 'Implement the accepted fixture.', contextSnapshot: {}, configIdentity: 'fixture-config',
				launch: async ({ outputPath, writeOutput }) => {
					const child = spawnHarness(process.execPath, ['-e', script, outputPath, mode], { cwd: workspacePaths.get(args.operation.id) ?? repo.root, stdio: ['pipe', 'pipe', 'pipe'] })
					if (mode === 'silent-stop' || mode === 'controlled-stop') {
						const onReady = (chunk: Buffer) => {
							const text = chunk.toString()
							if (text.includes('SILENT_READY') || text.includes('CONTROLLED_READY')) readyResolve?.()
							if (text.includes('SIGINT_HANDLER') || text.includes('CONTROLLED_SIGINT')) signalResolve?.()
							if (text.includes('SIGINT_HANDLER') || text.includes('CONTROLLED_SIGINT')) child.stdout?.removeListener('data', onReady)
						}
						child.stdout?.on('data', onReady)
					}
					if (mode !== 'gated') child.stdin?.end()
					const outputTasks: Promise<void>[] = []
					const pipe = (stream: OutputChannel) => new Writable({ write(chunk, _encoding, callback) { outputTasks.push(writeOutput(stream, chunk).then(() => process.nextTick(callback), (error: Error) => process.nextTick(callback, error))) } })
					child.stdout?.pipe(pipe('stdout'))
					child.stderr?.pipe(pipe('stderr'))
					const waitForExit = waitForChildExit(child).then(async (code) => { await Promise.all(outputTasks); return code })
					const handle = { child, close: waitForChildClose(child), waitForExit }
					childHandles.push(handle)
					return handle
				},
			}),
		}
		return { repo, store, args, setMode: (nextMode) => { mode = nextMode }, setWorkspace: (id, workspacePath) => { workspacePaths.set(id, workspacePath) }, createWorktree: async (branch) => { const worktreePath = path.join(root, branch); await git.worktreeAddNewBranch(worktreePath, branch, 'refs/heads/main'); createdWorktrees.push({ path: worktreePath, branch }); const registered = (await git.worktreeList()).find((entry) => entry.path === worktreePath && entry.branch === branch); expect(registered).toBeTruthy(); return worktreePath }, waitForChildReady: () => childReady, waitForStopSignal: () => childSignal, openControlStore: () => WorkflowStore.open({ filePath: path.join(root, 'workflow.json'), projectRoot: repo.root, projectId: 'owned-runner-test' }), stopChild: async () => { for (const handle of childHandles) if (handle.child.exitCode === null && handle.child.signalCode === null) { handle.child.kill('SIGINT'); await waitForChildClose(handle.child) }; await Promise.all(childHandles.map((handle) => handle.waitForExit.catch(() => undefined))) }, trackRun: (run) => { activeRuns.add(run); void run.then(() => activeRuns.delete(run), () => activeRuns.delete(run)) }, reopen: async () => { await store.close(); const reopened = await WorkflowStore.open({ filePath: path.join(root, 'workflow.json'), projectRoot: repo.root, projectId: 'owned-runner-test' }); expect(reopened.identity.projectRoot).toBe(repo.root); return reopened }, close: async () => { for (const handle of childHandles) if (handle.child.exitCode === null && handle.child.signalCode === null) handle.child.kill('SIGINT'); await Promise.all(childHandles.map(async (handle) => { await handle.close; await handle.waitForExit.catch(() => undefined) })); await Promise.all([...activeRuns].map((run) => run.then(() => undefined, () => undefined))); await store.close(); for (const worktree of createdWorktrees) await git.worktreeRemove(worktree.path, { force: true }); await repo.cleanup(); await rm(root, { recursive: true, force: true }) } }
	}

	async function addOperation(fixture: Awaited<ReturnType<typeof runnerFixture>>, workspacePath: string, destinationKey: string, maxConcurrent: number): Promise<OwnedExecutionArgs> {
		const timestamp = new Date().toISOString()
		const source = (await exec('git', ['-C', workspacePath, 'rev-parse', 'HEAD'])).stdout.trim()
		const branch = (await exec('git', ['-C', workspacePath, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
		const registered = (await fixture.args.git.worktreeList()).find((entry) => entry.path === workspacePath && entry.branch === branch)
		expect(registered).toBeTruthy()
		const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: `refs/heads/${branch}`, expectedSource: source, expectedBase: source, attemptCount: '0', updatedAt: timestamp }
		fixture.setWorkspace(operation.id, workspacePath)
		await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: source, baseId: source, payload: {}, createdAt: timestamp })
		const attempt: AttemptRecord = { ...fixture.args.attempt, id: randomUUID(), operationId: operation.id, ordinal: '1', consumedAt: timestamp }
		return {
			...fixture.args, operation, attempt, workspacePath, destinationKey, maxConcurrent,
			commitCount: async (worktreePath) => Number((await exec('git', ['-C', worktreePath, 'rev-list', '--count', `${source}..HEAD`])).stdout.trim()),
		}
	}

	function gateChildLaunches(store: Awaited<ReturnType<typeof WorkflowStore.open>>, argsList: OwnedExecutionArgs[]) {
		const children: Array<{ child: HarnessSpawnHandle['child']; waitForExit: Promise<number> }> = []
		const waiters = new Map<number, Array<() => void>>()
		const reservationWaiters = new Map<number, Array<() => void>>()
		const launchSnapshots: Array<{ operationId: string; operation: OperationRecord | null; attempts: AttemptRecord[]; resources: ResourceRecord[]; receipts: ReceiptRecord[] }> = []
		const reservationSnapshots: Array<{ operationId: string; operation: OperationRecord | null; attempts: AttemptRecord[]; resources: ResourceRecord[]; receipts: ReceiptRecord[] }> = []
		const snapshot = (operationId: string) => store.withSession(async () => {
			const [operation, attempts, resources, receipts] = await Promise.all([
				store.read(operationSchema, operationId), store.list(attemptSchema),
				store.list(resourceSchema), store.readHistory(receiptSchema),
			])
			return { operationId, operation, attempts: attempts.filter((row) => row.operationId === operationId), resources: resources.filter((row) => row.operationId === operationId), receipts: receipts.filter((row) => row.operationId === operationId) }
		})
		for (const args of argsList) {
			const resolve = args.resolveSelection
			args.resolveSelection = async () => {
				reservationSnapshots.push(await snapshot(args.operation.id))
				for (const [count, callbacks] of reservationWaiters) if (reservationSnapshots.length >= count) { reservationWaiters.delete(count); for (const callback of callbacks) callback() }
				const selection = await resolve()
				return { ...selection, launch: async (launchArgs) => {
					launchSnapshots.push(await snapshot(args.operation.id))
					const handle = await selection.launch(launchArgs)
					children.push({ child: handle.child, waitForExit: handle.waitForExit })
					for (const [count, callbacks] of waiters) if (children.length >= count) { waiters.delete(count); for (const callback of callbacks) callback() }
					return handle
				} }
			}
		}
		return {
			handles: children,
			launchSnapshots,
			reservationSnapshots,
			waitFor(count: number): Promise<void> { if (children.length >= count) return Promise.resolve(); return new Promise((resolve) => waiters.set(count, [...(waiters.get(count) ?? []), resolve])) },
			waitForReservations(count: number): Promise<void> { if (reservationSnapshots.length >= count) return Promise.resolve(); return new Promise((resolve) => reservationWaiters.set(count, [...(reservationWaiters.get(count) ?? []), resolve])) },
			release(): void { for (const child of children) if (child.child.exitCode === null && child.child.signalCode === null) child.child.stdin?.end('go') },
		}
	}

	// Keep each complete behavior inside its original 5s test budget. Generators
	// are drained in the test, never advanced by setup hooks to evade deadlines.
	function stagedExecutionTest(name: string, _stages: string[], body: () => AsyncGenerator<string, void, unknown>) {
		test(name, async () => { for await (const _stage of body()) { /* await complete scenario */ } })
	}

	describe('owned execution primitives', () => {
		test('Repo-owned creation proof survives reopen and rejects foreign receipt IDs', async () => {
			const fixture = await runnerFixture()
			let reopened: WorkflowStore | null = null
			try {
				const branch = 'copied-input-candidate'
				await exec('git', ['-C', fixture.repo.root, 'branch', branch, fixture.args.operation.expectedSource!])
				const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: `refs/heads/${branch}` }
				await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: {}, createdAt: operation.updatedAt })
				const exclude = path.join(fixture.repo.root, '.git', 'info', 'exclude')
				await writeFile(exclude, `${await readFile(exclude, 'utf8')}\ninput-fixture.env\ninput-directory/\n`)
				await writeFile(path.join(fixture.repo.root, 'input-fixture.env'), 'TOKEN=synthetic-private-bytes\n')
				await mkdir(path.join(fixture.repo.root, 'input-directory'))
				await writeFile(path.join(fixture.repo.root, 'input-directory', 'nested.json'), '{"synthetic":true}\n')
				const selection = ['input-fixture.env', 'input-directory']
				const prepared = await prepareOwnedWorktree({ store: fixture.store, operation, copyToWorktree: selection })
				const created = (await fixture.store.readHistory(receiptSchema)).find((row) => row.id === prepared.inputApplicationReceiptId)
				expect(created).toMatchObject({ kind: 'worktree-inputs-created', payload: { snapshot: { configuredSelection: selection, entries: selection.map((entry) => ({ entry, status: 'applied', sourceDigest: expect.any(String), destinationDigest: expect.any(String) })) } } })
				expect(JSON.stringify(created)).not.toContain('TOKEN=synthetic-private-bytes')
				expect(await readFile(path.join(prepared.worktreePath, 'input-directory', 'nested.json'), 'utf8')).toBe('{"synthetic":true}\n')
				reopened = await fixture.reopen()
				expect((await reopened.readHistory(receiptSchema)).find((row) => row.id === prepared.inputApplicationReceiptId)).toEqual(created)
				fixture.setWorkspace(fixture.args.operation.id, prepared.worktreePath)
				const originalSelection = fixture.args.resolveSelection
				const args: OwnedExecutionArgs = { ...fixture.args, store: reopened, operation, attempt: { ...fixture.args.attempt, id: randomUUID(), operationId: operation.id }, workspacePath: prepared.worktreePath, inputApplicationReceiptId: prepared.inputApplicationReceiptId, resolveSelection: async () => ({ ...await originalSelection(), configuredInputSelection: selection }) }
				const beforeRefusal = await reopened.readHistory(receiptSchema)
				await expect(runOwnedExecution({ ...args, inputApplicationReceiptId: randomUUID() })).rejects.toThrow(/creation input receipt/)
				expect(await reopened.list(attemptSchema)).toEqual([])
				expect(await reopened.readHistory(receiptSchema)).toEqual(beforeRefusal)
				await expect(prepareOwnedWorktree({ store: reopened, operation, copyToWorktree: [] })).rejects.toThrow(/already registered/)
				expect(await readFile(path.join(prepared.worktreePath, 'input-fixture.env'), 'utf8')).toBe('TOKEN=synthetic-private-bytes\n')
			} finally { await reopened?.close(); await fixture.close() }
		})

		describe('copied-input Candidate provenance (integration)', () => {
			async function prepare() {
			const fixture = await runnerFixture()
			try {
				const branch = 'copied-input-candidate'
				await exec('git', ['-C', fixture.repo.root, 'branch', branch, fixture.args.operation.expectedSource!])
				const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: `refs/heads/${branch}` }
				await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: {}, createdAt: operation.updatedAt })
				const exclude = path.join(fixture.repo.root, '.git', 'info', 'exclude')
				await writeFile(exclude, `${await readFile(exclude, 'utf8')}\ninput-fixture.env\n`)
				await writeFile(path.join(fixture.repo.root, 'input-fixture.env'), 'TOKEN=synthetic-private-bytes\n')
				const selection = ['input-fixture.env']
				const prepared = await prepareOwnedWorktree({ store: fixture.store, operation, copyToWorktree: selection })
				fixture.setWorkspace(fixture.args.operation.id, prepared.worktreePath)
				const originalSelection = fixture.args.resolveSelection
				return { check: async function* () {
				const pendingRun = runOwnedExecution({ ...fixture.args, operation, attempt: { ...fixture.args.attempt, id: randomUUID(), operationId: operation.id }, workspacePath: prepared.worktreePath, inputApplicationReceiptId: prepared.inputApplicationReceiptId, resolveSelection: async () => ({ ...await originalSelection(), configuredInputSelection: selection }) })
				fixture.trackRun(pendingRun)
				const result = await pendingRun
			yield 'execution-stopped'
				expect(result.candidate).toMatchObject({ evidenceRefs: [] })
				expect(result.resource.inventory).toEqual(selection)
				const history = await fixture.store.readHistory(receiptSchema)
				const applied = history.find((row) => row.id === result.resource.metadata.inputApplicationReceiptId)
				expect(applied?.payload.creationReceiptId).toBe(prepared.inputApplicationReceiptId)
				expect(history.find((row) => row.kind === 'candidate-admitted')?.payload).toMatchObject({ candidateId: result.candidate?.id, inputApplicationKey: result.resource.metadata.inputApplicationKey, inputApplicationReceiptId: applied?.id, inputObservationKey: result.execution.metadata.inputObservationKey, freshEvidenceRequired: true })
				expect(await readFile(path.join(prepared.worktreePath, 'input-fixture.env'), 'utf8')).toBe('TOKEN=synthetic-private-bytes\n')

				}, close: () => fixture.close() }
			} catch (error) { await fixture.close(); throw error }
			}
			let preparation: ReturnType<typeof prepare> | undefined
			let context: Awaited<ReturnType<typeof prepare>> | undefined
			let check: ReturnType<Awaited<ReturnType<typeof prepare>>['check']> | undefined
			let pending: ReturnType<NonNullable<typeof check>['next']> | undefined
			beforeAll(async () => { preparation = prepare(); context = await preparation })
			afterAll(async () => { await preparation?.catch(() => undefined); await pending?.catch(() => undefined); await check?.return(); await context?.close() })
			test('Candidate admission binds actual copied inputs to their immutable Repo creation receipt', async () => {
				check = context!.check()
				for (;;) { pending = check.next(); if ((await pending).done) break }
			})
		})

		test('creation failures are receipted without launch or guessed provenance, and preserve partial copies', async () => {
			const fixture = await runnerFixture()
			try {
				const branch = 'failed-input-creation'
				await exec('git', ['-C', fixture.repo.root, 'branch', branch, fixture.args.operation.expectedSource!])
				const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: `refs/heads/${branch}` }
				await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: {}, createdAt: operation.updatedAt })
				await writeFile(path.join(fixture.repo.root, 'copied.fixture'), 'preserve partial application\n')
				await expect(prepareOwnedWorktree({ store: fixture.store, operation, copyToWorktree: ['copied.fixture', '', 'missing.fixture', 'README.md'] })).rejects.toThrow(/application was incomplete/)
				const receipt = (await fixture.store.readHistory(receiptSchema)).find((row) => row.kind === 'worktree-inputs-created')
				const snapshot = parseInputApplicationSnapshot(receipt?.payload.snapshot)
				if (!snapshot) throw new Error('Missing actual failure snapshot.')
				expect(snapshot.entries.map((entry) => entry.status)).toEqual(['applied', 'refused', 'missing', 'collision'])
				expect(await readFile(path.join(snapshot.workspacePath, 'copied.fixture'), 'utf8')).toBe('preserve partial application\n')
				expect(await fixture.store.list(attemptSchema)).toEqual([])
				await expect(runOwnedExecution({ ...fixture.args, operation, attempt: { ...fixture.args.attempt, operationId: operation.id }, workspacePath: snapshot.workspacePath, inputApplicationReceiptId: receipt?.id })).rejects.toThrow(/missing, refused, collided/)
				expect(await fixture.store.list(executionSchema)).toEqual([])
			} finally { await fixture.close() }
		})

		stagedExecutionTest('changed copied inputs invalidate Candidate admission without resetting committed writer output', ["runner-created", "inputs-prepared", "execution-stopped"], async function* () {
			const fixture = await runnerFixture()
			try {
				yield 'runner-created'
				const branch = 'input-drift-candidate'
				await exec('git', ['-C', fixture.repo.root, 'branch', branch, fixture.args.operation.expectedSource!])
				const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: `refs/heads/${branch}` }
				await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: {}, createdAt: operation.updatedAt })
				const exclude = path.join(fixture.repo.root, '.git', 'info', 'exclude')
				await writeFile(exclude, `${await readFile(exclude, 'utf8')}\ninput-fixture.env\n`)
				await writeFile(path.join(fixture.repo.root, 'input-fixture.env'), 'before\n')
				const prepared = await prepareOwnedWorktree({ store: fixture.store, operation, copyToWorktree: ['input-fixture.env'] })
				fixture.setWorkspace(fixture.args.operation.id, prepared.worktreePath)
				const originalSelection = fixture.args.resolveSelection
				yield 'inputs-prepared'
				const result = await runOwnedExecution({ ...fixture.args, operation, attempt: { ...fixture.args.attempt, operationId: operation.id }, workspacePath: prepared.worktreePath, inputApplicationReceiptId: prepared.inputApplicationReceiptId, resolveSelection: async () => ({ ...await originalSelection(), configuredInputSelection: ['input-fixture.env'] }), commitCount: async () => { await writeFile(path.join(prepared.worktreePath, 'input-fixture.env'), 'after\n'); return 1 } })
				yield 'execution-stopped'
				expect(result.candidate).toBeNull()
				expect(result.resource.state).toBe('held')
				expect(result.execution.outcome).toMatch(/candidate-admission-hold.*input contents changed/)
				expect(await fixture.store.list(candidateSchema)).toEqual([])
				expect(await readFile(path.join(prepared.worktreePath, 'input-fixture.env'), 'utf8')).toBe('after\n')
				expect(await fixture.args.git.resolveRef('HEAD', prepared.worktreePath)).not.toBe(operation.expectedSource)
			} finally { await fixture.close() }
		})

		test('unlocked effect helper is absent from the execution module public exports', async () => {
			expect(Object.keys(await import('./execution.ts'))).not.toContain('executeWithinClaim')
		})

		test('public runner waits for a real competing process claim before any effect', async () => {
			const fixture = await runnerFixture()
			let launches = 0
			const resolve = fixture.args.resolveSelection
			fixture.args.resolveSelection = async () => {
				const selection = await resolve()
				return { ...selection, launch: async (args) => { launches += 1; return selection.launch(args) } }
			}
			const ownerScript = `
				import { WorkflowStore } from ${JSON.stringify(new URL('../storages/workflow-store.ts', import.meta.url).href)}
				const p = JSON.parse(process.argv[1])
				const store = await WorkflowStore.open({ filePath: p.storePath, projectRoot: p.projectRoot, projectId: 'owned-runner-test' })
				await store.withRunnerLock(async () => {
					process.stdout.write('RUNNER_LOCKED\\n')
					await new Promise((resolve) => process.stdin.once('data', resolve))
				})
				await store.close()
			`

			const owner = spawnHarness(process.execPath, ['--input-type=module', '-e', ownerScript,				JSON.stringify({ storePath: fixture.store.identity.filePath, projectRoot: fixture.store.identity.projectRoot, operationId: fixture.args.operation.id })], { cwd: process.cwd(), stdio: ['pipe', 'pipe', 'pipe'] })
			let stdout = ''
			let stderr = ''
			let lockOwnerLaunched = false
			owner.stdout?.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk; if (stdout.includes('RUNNER_LOCKED')) lockOwnerLaunched = true })
			owner.stderr?.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
			const ownerClose = waitForChildClose(owner)
			const ownerExit = waitForChildExit(owner)
			try {
				const deadline = Date.now() + 10_000
				while (!stdout.includes('RUNNER_LOCKED')) {
					if (owner.exitCode !== null || owner.signalCode !== null) throw new Error(`Lock owner exited before acquiring the native claim: ${stdout}; ${stderr}`)
					if (Date.now() > deadline) throw new Error(`Timed out waiting for real native runner lock: ${stdout}; ${stderr}`)
					await new Promise((resolve) => setTimeout(resolve, 10))
				}
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/busy|lock|runner/i)
				expect(launches).toBe(0)
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '0' })
				expect(await fixture.store.list(attemptSchema)).toHaveLength(0)
				expect(await fixture.store.list(resourceSchema)).toHaveLength(0)
				expect((await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === fixture.args.operation.id)).toHaveLength(1)
				owner.stdin?.end('release')
				expect(await ownerClose).toMatchObject({ code: 0, signal: null })
				expect(await ownerExit).toBe(0)
				const result = await runOwnedExecution(fixture.args)
				expect(result.execution.outcome).toBe('completed:ready')
				expect(launches).toBe(1)
			} finally {
				if (!lockOwnerLaunched) owner.kill('SIGINT')
				if (owner.exitCode === null && owner.signalCode === null) owner.stdin?.end('release')
				if (owner.exitCode === null && owner.signalCode === null) owner.kill('SIGINT')
				await ownerClose.catch(() => undefined)
				await fixture.close()
			}
		}, 30_000)

		test('fixture teardown waits for a real child to close and drain before deleting its repo', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('silent-stop')
			const events: string[] = []
			let child: HarnessSpawnHandle['child'] | null = null
			let childCloseObserved = false
			let runStatus: 'pending' | 'fulfilled' | 'rejected' = 'pending'
			let outputDrained = false
			let output: string[] = []
			let cleanupObservation: { childClosed: boolean; childCloseObserved: boolean; runStatus: string; outputDrained: boolean; events: string[] } | null = null
			const originalSelection = fixture.args.resolveSelection
			fixture.args.resolveSelection = async () => {
				const selection = await originalSelection()
				return { ...selection, launch: async (launchArgs) => {
					const handle = await selection.launch(launchArgs)
					child = handle.child
					void waitForChildClose(handle.child).then(() => { childCloseObserved = true; events.push('child-close') })
					void handle.waitForExit.then(() => { outputDrained = true; events.push('output-drained') })
					return handle
				} }
			}
			const run = runOwnedExecution(fixture.args).then(async (result) => {
				const chunks = await fixture.store.readOutputChunks(result.execution.id)
				output = chunks.map((chunk) => chunk.payload)
				outputDrained = output.join('').includes('final stdout 🙂') && output.join('').includes('final stderr λ')
				runStatus = 'fulfilled'
				events.push('runner-complete')
				return result
			}, (error: unknown) => {
				runStatus = 'rejected'
				events.push(`runner-rejected:${error instanceof Error ? error.message : String(error)}`)
				throw error
			})
			fixture.trackRun(run)
			void run.catch(() => undefined)
			const cleanupRepo = fixture.repo.cleanup
			fixture.repo.cleanup = async () => {
				const closed = child !== null && (child.exitCode !== null || child.signalCode !== null)
				events.push('repo-cleanup')
				cleanupObservation = { childClosed: closed, childCloseObserved, runStatus, outputDrained, events: [...events] }
				return cleanupRepo()
			}
			try {
				await Promise.race([fixture.waitForChildReady(), new Promise<never>((_, reject) => setTimeout(() => reject(new Error('Fixture child did not signal readiness.')), 5_000))])
				await fixture.close()
				expect(cleanupObservation).toMatchObject({ childClosed: true, childCloseObserved: true, runStatus: 'fulfilled', outputDrained: true })
				const observation = cleanupObservation as { childClosed: boolean; childCloseObserved: boolean; runStatus: string; outputDrained: boolean; events: string[] } | null
				const observedEvents = observation?.events ?? []
				expect([...observedEvents].sort()).toEqual(['child-close', 'output-drained', 'runner-complete', 'repo-cleanup'].sort())
				const repoCleanupIndex = observedEvents.indexOf('repo-cleanup')
				for (const event of ['child-close', 'output-drained', 'runner-complete']) expect(observedEvents.indexOf(event)).toBeLessThan(repoCleanupIndex)
				expect(output.join('')).toContain('final stdout 🙂')
				expect(output.join('')).toContain('final stderr λ')
			} finally {
				await fixture.stopChild()
				await run.catch(() => undefined)
				if (cleanupObservation === null) { fixture.repo.cleanup = cleanupRepo; await fixture.store.close(); await cleanupRepo(); await rm(fixture.repo.root, { recursive: true, force: true }) }
			}
		})

		test('atomically reserves one workspace/attempt before either competing caller can launch', async () => {
			const fixture = await runnerFixture()
			let selectionReached: (() => void) | undefined
			let releaseSelection: (() => void) | undefined
			const selected = new Promise<void>((resolve) => { selectionReached = resolve })
			const release = new Promise<void>((resolve) => { releaseSelection = resolve })
			const originalSelection = fixture.args.resolveSelection
			let launches = 0
			fixture.args.resolveSelection = async () => {
				selectionReached?.()
				await release
				const selection = await originalSelection()
				return { ...selection, launch: async (args) => { launches += 1; return selection.launch(args) } }
			}
			try {
				await withInvocationClaim(fixture.store, async (invocation) => {
					const first = executeWithinClaim(fixture.args, invocation)
					await selected
					await expect(executeWithinClaim(fixture.args, invocation)).rejects.toThrow(/conflicts|Attempt count changed/)
					expect(launches).toBe(0)
					expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
					expect(await fixture.store.list(attemptSchema)).toHaveLength(1)
					expect(await fixture.store.list(resourceSchema)).toHaveLength(1)
				releaseSelection?.()
					const result = await first
					expect(result.execution.outcome).toBe('completed:ready')
					expect(launches).toBe(1)
					expect(await fixture.store.list(attemptSchema)).toHaveLength(1)
				})
			} finally { releaseSelection?.(); await fixture.close() }
		})

		describe.each([
			['same workspace', true], ['same destination', false],
		] as const)('prepared distinct-operation %s race', (_label, sameWorkspace) => {
			let fixture: Awaited<ReturnType<typeof runnerFixture>>
			let preparation: Promise<void> | undefined
			let pendingCheck: Promise<void> | undefined
			let workspaceA: string
			let workspaceB: string
			let argsA: OwnedExecutionArgs
			let argsB: OwnedExecutionArgs
			beforeAll(async () => {
				preparation = (async () => {
				fixture = await runnerFixture()
				fixture.setMode('gated')
				workspaceA = fixture.repo.root
				workspaceB = sameWorkspace ? workspaceA : await fixture.createWorktree('conflict-secondary')
				argsA = await addOperation(fixture, workspaceA, 'destination-a', 2)
				argsB = await addOperation(fixture, workspaceB, sameWorkspace ? 'destination-b' : 'destination-a', 2)
				})()
				await preparation
			})
			afterAll(async () => { await preparation?.catch(() => undefined); await pendingCheck?.catch(() => undefined); await fixture?.close() })
			let gate: ReturnType<typeof gateChildLaunches>
			test('distinct operations racing leave the loser without attempt, resource, or reservation receipt', async () => {
				pendingCheck = (async () => {
			gate = gateChildLaunches(fixture.store, [argsA, argsB])
			let executionRuns: Promise<OwnedExecutionResult>[] = []
			try {
				await withInvocationClaim(fixture.store, async (invocation) => {
					executionRuns = [argsA, argsB].map((args) => executeWithinClaim(args, invocation))
					for (const run of executionRuns) fixture.trackRun(run)
					const events = executionRuns.map((run, index) => run.then(
						(value) => ({ index, status: 'fulfilled' as const, value }),
						(reason: unknown) => ({ index, status: 'rejected' as const, reason }),
					))
					try {
						await Promise.race([gate.waitFor(1), Promise.allSettled(executionRuns).then(() => { throw new Error('All competing runs settled before any child launched.') })])
						const reservation = await Promise.race([Promise.race(events), gate.waitForReservations(2).then(() => null)])
						expect(reservation).not.toBeNull()
						expect(reservation?.status).toBe('rejected')
						expect(gate.handles).toHaveLength(1)
						expect(gate.reservationSnapshots).toHaveLength(1)
						expect(gate.launchSnapshots).toHaveLength(1)
						const winnerId = gate.launchSnapshots[0].operationId
						const loserId = winnerId === argsA.operation.id ? argsB.operation.id : argsA.operation.id
						const winnerAtReservation = gate.reservationSnapshots[0]
						expect(winnerAtReservation.operation).toMatchObject({ attemptCount: '1' })
						expect(winnerAtReservation.attempts).toHaveLength(1)
						expect(winnerAtReservation.resources).toMatchObject([{ state: 'reserved' }])
						expect(winnerAtReservation.receipts.map((receipt) => receipt.kind)).toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved']))
						const winnerAtLaunch = gate.launchSnapshots[0]
						expect(winnerAtLaunch.operation).toMatchObject({ attemptCount: '1' })
						expect(winnerAtLaunch.attempts).toHaveLength(1)
						expect(winnerAtLaunch.resources).toMatchObject([{ state: 'active' }])
						expect(winnerAtLaunch.receipts.map((receipt) => receipt.kind)).toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved', 'execution-launch-claimed']))
						expect(await fixture.store.read(operationSchema, loserId)).toMatchObject({ attemptCount: '0' })
						expect((await fixture.store.list(attemptSchema)).filter((attempt) => attempt.operationId === loserId)).toHaveLength(0)
						expect((await fixture.store.list(resourceSchema)).filter((resource) => resource.operationId === loserId)).toHaveLength(0)
						expect((await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === loserId).map((receipt) => receipt.kind)).not.toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved', 'execution-launch-claimed']))
						expect(await readFile(path.join(workspaceA, 'README.md'), 'utf8')).toBe('x\n')
						if (workspaceB !== workspaceA) expect(await readFile(path.join(workspaceB, 'README.md'), 'utf8')).toBe('x\n')
					} finally {
						gate.release()
						await Promise.allSettled(executionRuns)
					}
				})

			} finally {
				gate.release()
				await Promise.allSettled(executionRuns)
			}
				})()
				await pendingCheck
				pendingCheck = (async () => {
				const reopened = await fixture.reopen()
				try {
					const attempts = await reopened.list(attemptSchema)
					const resources = await reopened.list(resourceSchema)
					const executions = await reopened.list(executionSchema)
					const receipts = await reopened.readHistory(receiptSchema)
					const winnerId = gate.launchSnapshots[0].operationId
					const loserId = winnerId === argsA.operation.id ? argsB.operation.id : argsA.operation.id
					expect(attempts.filter((attempt) => attempt.operationId === winnerId)).toHaveLength(1)
					expect(attempts.filter((attempt) => attempt.operationId === loserId)).toHaveLength(0)
					expect(resources.filter((resource) => resource.operationId === winnerId)).toMatchObject([{ state: 'released' }])
					expect(resources.filter((resource) => resource.operationId === loserId)).toHaveLength(0)
					expect(executions.filter((execution) => execution.operationId === winnerId)).toMatchObject([{ outcome: 'completed:ready' }])
					expect(receipts.filter((receipt) => receipt.operationId === loserId).map((receipt) => receipt.kind)).not.toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved']))
				} finally { await reopened.close() }
				})()
				await pendingCheck
			})
		})

		describe.each([[1, 1], [2, 2]] as const)('cap %i contract', (cap, expectedLaunches) => {
			describe.each(['live', 'terminal'] as const)('%s accounting', (phase) => {
			let fixture: Awaited<ReturnType<typeof runnerFixture>>
			let preparation: Promise<void> | undefined
			let pendingCheck: Promise<void> | undefined
			let raceRun: Promise<void> | undefined
			let gate: ReturnType<typeof gateChildLaunches>
			let liveReady: Promise<void>
			let signalReady: () => void
			let secondaryWorkspace: string
			let argsList: OwnedExecutionArgs[]
			beforeAll(async () => {
				preparation = (async () => {
				fixture = await runnerFixture()
				secondaryWorkspace = await fixture.createWorktree(`cap-${cap}-secondary`)
				fixture.setMode('gated')
				argsList = [await addOperation(fixture, fixture.repo.root, 'destination-a', cap), await addOperation(fixture, secondaryWorkspace, 'destination-b', cap)]
				})()
				await preparation
			})
			afterAll(async () => { await preparation?.catch(() => undefined); await pendingCheck?.catch(() => undefined); await raceRun?.catch(() => undefined); await fixture?.close() })
			async function runRace() {
			gate = gateChildLaunches(fixture.store, argsList)
			let executionRuns: Promise<OwnedExecutionResult>[] = []
			try {
				await withInvocationClaim(fixture.store, async (invocation) => {
					executionRuns = argsList.map((args) => executeWithinClaim(args, invocation))
					for (const run of executionRuns) fixture.trackRun(run)
					const events = executionRuns.map((run, index) => run.then(
						(value) => ({ index, status: 'fulfilled' as const, value }),
						(reason: unknown) => ({ index, status: 'rejected' as const, reason }),
					))
					try {
						if (expectedLaunches === 1) {
							await Promise.race([gate.waitFor(1), Promise.allSettled(executionRuns).then(() => { throw new Error('All competing runs settled before any child launched.') })])
							const reservation = await Promise.race([Promise.race(events), gate.waitForReservations(2).then(() => null)])
							expect(reservation).not.toBeNull()
							expect(reservation?.status).toBe('rejected')
							expect(gate.handles).toHaveLength(1)
							expect(gate.reservationSnapshots).toHaveLength(1)
							const winnerId = gate.reservationSnapshots[0].operationId
							const loser = argsList.find((args) => args.operation.id !== winnerId)!
							expect(await fixture.store.read(operationSchema, loser.operation.id)).toMatchObject({ attemptCount: '0' })
							expect((await fixture.store.list(attemptSchema)).filter((attempt) => attempt.operationId === loser.operation.id)).toHaveLength(0)
							expect((await fixture.store.list(resourceSchema)).filter((resource) => resource.operationId === loser.operation.id)).toHaveLength(0)
							expect((await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === loser.operation.id).map((receipt) => receipt.kind)).not.toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved']))
						} else {
							const started = await Promise.race([gate.waitFor(2).then(() => true), Promise.race(events).then(() => false)])
							expect(started).toBe(true)
						}
						expect(gate.handles).toHaveLength(expectedLaunches)
						expect(gate.reservationSnapshots).toHaveLength(expectedLaunches)
						const liveResources = (await fixture.store.list(resourceSchema)).filter((resource) => resource.state === 'reserved' || resource.state === 'active')
						expect(liveResources).toHaveLength(expectedLaunches)
						expect(await fixture.store.list(attemptSchema)).toHaveLength(expectedLaunches)
						expect(gate.launchSnapshots).toHaveLength(expectedLaunches)
						for (const snapshot of gate.launchSnapshots) {
							expect(snapshot.operation).toMatchObject({ attemptCount: '1' })
							expect(snapshot.attempts).toHaveLength(1)
							expect(snapshot.resources).toMatchObject([{ state: 'active' }])
							expect(snapshot.receipts.map((receipt) => receipt.kind)).toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved', 'execution-launch-claimed']))
						}
						for (const snapshot of gate.reservationSnapshots) {
							expect(snapshot.resources).toMatchObject([{ state: 'reserved' }])
							expect(snapshot.operation).toMatchObject({ attemptCount: '1' })
							expect(snapshot.attempts).toHaveLength(1)
							expect(snapshot.receipts.map((receipt) => receipt.kind)).toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved']))
						}
						expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('x\n')
						expect(await readFile(path.join(secondaryWorkspace, 'README.md'), 'utf8')).toBe('x\n')
						signalReady()
					} finally {
						gate.release()
						await Promise.allSettled(executionRuns)
					}
				})

			} finally {
				gate.release()
				await Promise.allSettled(executionRuns)
			}
			}
			beforeAll(async () => {
				liveReady = new Promise<void>((resolve) => { signalReady = resolve })
				if (phase === 'terminal') { raceRun = runRace(); await raceRun }
			})
			test('counts admitted resources and preserves terminal accounting', async () => {
				pendingCheck = (async () => {
					if (phase === 'live') {
						raceRun = runRace()
						await Promise.race([liveReady, raceRun])
					} else {
				const reopened = await fixture.reopen()
				try {
					const attempts = await reopened.list(attemptSchema)
					const executions = await reopened.list(executionSchema)
					const receipts = await reopened.readHistory(receiptSchema)
					for (const child of gate.handles) await Promise.all([waitForChildClose(child.child), child.waitForExit])
					const finalResources = await reopened.list(resourceSchema)
					expect(attempts).toHaveLength(expectedLaunches)
					expect(finalResources.filter((resource) => resource.state === 'reserved' || resource.state === 'active')).toHaveLength(0)
					expect(executions).toHaveLength(expectedLaunches)
					expect(executions.every((execution) => execution.outcome === 'completed:ready')).toBe(true)
					expect(finalResources.filter((resource) => resource.state === 'released')).toHaveLength(expectedLaunches)
					expect(receipts.filter((receipt) => receipt.kind === 'execution-terminal')).toHaveLength(expectedLaunches)
				} finally { await reopened.close() }
					}
				})()
				await pendingCheck
			})
			})
		})

		test('low-level execution refuses an unregistered workspace without a binding hint', async () => {
			const fixture = await runnerFixture()
			try {
				const workspacePath = path.join(fixture.repo.root, 'unregistered-workspace')
				await mkdir(workspacePath)
				const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: 'refs/heads/unregistered-workspace', attemptCount: '0', updatedAt: new Date().toISOString() }
				const attempt: AttemptRecord = { ...fixture.args.attempt, id: randomUUID(), operationId: operation.id, ordinal: '1', consumedAt: new Date().toISOString() }
				await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: {}, createdAt: new Date().toISOString() })
				const unregisteredArgs = { ...fixture.args, operation, attempt, workspacePath, workspaceBinding: undefined }
				const before = {
					operation: await fixture.store.read(operationSchema, operation.id),
					attempts: await fixture.store.list(attemptSchema),
					resources: await fixture.store.list(resourceSchema),
					executions: await fixture.store.list(executionSchema),
					receipts: (await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === operation.id),
				}
				let selectionCalls = 0
				let launchCalls = 0
				const resolveSelection = unregisteredArgs.resolveSelection
				unregisteredArgs.resolveSelection = async () => {
					selectionCalls += 1
					const selection = await resolveSelection()
					return { ...selection, launch: async (launchArgs) => { launchCalls += 1; return selection.launch(launchArgs) } }
				}
				await expect(runOwnedExecution(unregisteredArgs)).rejects.toThrow(/registered|workspace/i)
				expect(selectionCalls).toBe(0)
				expect(launchCalls).toBe(0)
				expect(await fixture.store.read(operationSchema, operation.id)).toEqual(before.operation)
				expect(await fixture.store.list(attemptSchema)).toEqual(before.attempts)
				expect(await fixture.store.list(resourceSchema)).toEqual(before.resources)
				expect(await fixture.store.list(executionSchema)).toEqual(before.executions)
				expect((await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === operation.id)).toEqual(before.receipts)
			} finally { await fixture.close() }
		})

		test('low-level execution refuses a foreign unregistered worktree without a binding hint', async () => {
			const fixture = await runnerFixture()
			const foreign = await setupTestRepo({ prefix: 'trowel-foreign-low-level-exec-' })
			let selectionCalls = 0
			let launchCalls = 0
			const before = {
				operation: await fixture.store.read(operationSchema, fixture.args.operation.id),
				attempts: await fixture.store.list(attemptSchema),
				resources: await fixture.store.list(resourceSchema),
				executions: await fixture.store.list(executionSchema),
				receipts: await fixture.store.readHistory(receiptSchema),
			}
			const args: OwnedExecutionArgs = {
				...fixture.args,
				workspacePath: foreign.root,
				git: createRepoGit(foreign.root),
				workspaceBinding: undefined,
				resolveSelection: async () => {
					selectionCalls += 1
					const selection = await fixture.args.resolveSelection()
					return { ...selection, launch: async (launchArgs) => { launchCalls += 1; return selection.launch(launchArgs) } }
				},
			}
			try {
				await expect(runOwnedExecution(args)).rejects.toThrow(/registered|workspace/i)
				expect(selectionCalls).toBe(0)
				expect(launchCalls).toBe(0)
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toEqual(before.operation)
				expect(await fixture.store.list(attemptSchema)).toEqual(before.attempts)
				expect(await fixture.store.list(resourceSchema)).toEqual(before.resources)
				expect(await fixture.store.list(executionSchema)).toEqual(before.executions)
				expect(await fixture.store.readHistory(receiptSchema)).toEqual(before.receipts)
			} finally {
				await fixture.close()
				await foreign.cleanup()
			}
		})

		test('a callback-induced branch drift is rechecked before spawn and preserves the consumed intent', async () => {
			const fixture = await runnerFixture()
			let callbackCalls = 0
			let launchCalls = 0
			const resolve = fixture.args.resolveSelection
			fixture.args.resolveSelection = async () => {
				const callbackSelection = await resolve()
				return {
					...callbackSelection,
					beforeLaunch: async () => {
						callbackCalls += 1
						await exec('git', ['-C', fixture.repo.root, 'checkout', '--detach', '-q'])
					},
					launch: async (args) => { launchCalls += 1; return callbackSelection.launch(args) },
				}
			}
			try {
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/detached|registered branch/i)
				expect(callbackCalls).toBe(1)
				expect(launchCalls).toBe(0)
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				expect(await fixture.store.list(attemptSchema)).toHaveLength(1)
				expect(await fixture.store.list(executionSchema)).toHaveLength(0)
				expect(await fixture.store.list(resourceSchema)).toMatchObject([{ state: 'held', branch: 'main', metadata: { claim: { phase: 'unknown', checkpointId: expect.any(String) } } }])
				expect((await fixture.store.readHistory(receiptSchema)).map((row) => row.kind)).toEqual(expect.arrayContaining(['execution-attempt-consumed', 'execution-resource-reserved']))
				const callbackReceipts = await fixture.store.readHistory(receiptSchema)
				expect(callbackReceipts.some((row) => row.kind === 'execution-launch-claimed' && row.operationId === fixture.args.operation.id)).toBe(true)
				expect(callbackReceipts.some((row) => row.kind === 'execution-writer-unknown' && row.operationId === fixture.args.operation.id)).toBe(true)
			} finally {
				await exec('git', ['-C', fixture.repo.root, 'checkout', '-q', 'main'])
				await fixture.close()
			}
		})

		test('new valid attempt cannot bypass admission while an affected held workspace remains', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('dirty')
			try {
				const prior = await runOwnedExecution(fixture.args)
				expect(prior.resource.state).toBe('held')
				expect(prior.resource.metadata.workspaceBinding).toEqual({
					projectRoot: fixture.repo.root,
					projectId: fixture.store.identity.projectId,
					storeFilePath: fixture.store.identity.filePath,
					workspacePath: fixture.repo.root,
					branch: 'main',
				})
				const priorTransport = await readFile(prior.transport.path)
				const priorReceipts = await fixture.store.readHistory(receiptSchema)
				const priorExecution = await fixture.store.read(executionSchema, prior.execution.id)
				const nextArgs = await addOperation(fixture, fixture.repo.root, 'main', 1)
				let selectionCalls = 0
				let launchCalls = 0
				const resolve = nextArgs.resolveSelection
				nextArgs.resolveSelection = async () => {
					selectionCalls += 1
					const selection = await resolve()
					return { ...selection, launch: async (args) => { launchCalls += 1; return selection.launch(args) } }
				}
				const beforeReceipts = await fixture.store.readHistory(receiptSchema)
				const beforeAttempts = await fixture.store.list(attemptSchema)
				const beforeResources = await fixture.store.list(resourceSchema)
				const beforeExecutions = await fixture.store.list(executionSchema)
				await expect(runOwnedExecution(nextArgs)).rejects.toThrow(/held writer resource/i)
				expect(selectionCalls).toBe(0)
				expect(launchCalls).toBe(0)
				expect(await fixture.store.read(operationSchema, nextArgs.operation.id)).toMatchObject({ attemptCount: '0' })
				expect((await fixture.store.list(attemptSchema)).filter((row) => row.operationId === nextArgs.operation.id)).toHaveLength(0)
				expect(await fixture.store.readHistory(receiptSchema)).toEqual(beforeReceipts)
				expect(await fixture.store.list(attemptSchema)).toEqual(beforeAttempts)
				expect(await fixture.store.list(resourceSchema)).toEqual(beforeResources)
				expect(await fixture.store.list(executionSchema)).toEqual(beforeExecutions)
				expect(await fixture.store.read(executionSchema, prior.execution.id)).toEqual(priorExecution)
				expect(await readFile(prior.transport.path)).toEqual(priorTransport)
				const currentReceipts = await fixture.store.readHistory(receiptSchema)
				expect(currentReceipts.slice(0, priorReceipts.length)).toEqual(priorReceipts)
			} finally { await fixture.close() }
		})

		describe.each(['missing', 'tampered', 'detached'] as const)('continuation physical binding %s (integration)', (kind) => {
			async function prepare() {
			const fixture = await runnerFixture()
			fixture.setMode('dirty')
			await writeFile(path.join(fixture.repo.root, 'manual.sentinel'), 'held workspace sentinel\\n')
			try {
				const baseline = runOwnedExecution(fixture.args)
				fixture.trackRun(baseline)
				const original = await baseline
				const originalTransport = await readFile(original.transport.path)
				const sentinel = await readFile(path.join(fixture.repo.root, 'manual.sentinel'))
				const tracked = await readFile(path.join(fixture.repo.root, 'README.md'))
				const attempt = (await fixture.store.list(attemptSchema)).find((row) => row.id === fixture.args.attempt.id)!
				const resource = await fixture.store.read(resourceSchema, original.resource.id)
				const savedBinding = resource!.metadata.workspaceBinding
				const terminal = (await fixture.store.readHistory(receiptSchema)).find((row) => row.kind === 'execution-terminal' && row.payload.executionId === original.execution.id)!
				const continuation = { ...fixture.args, attempt, workspaceBinding: undefined, resourceId: resource!.id, executionId: original.execution.id, checkpointId: terminal.id }
				return { check: async () => {
				if (kind !== 'detached') {
					const corrupted = kind === 'missing' ? undefined : { ...(savedBinding as Record<string, unknown>), branch: 'tampered-branch' }
					const current = await fixture.store.read(resourceSchema, resource!.id)
					const metadata = { ...current!.metadata }
					if (corrupted === undefined) delete metadata.workspaceBinding
					else metadata.workspaceBinding = corrupted
					await fixture.store.appendReceiptAndTransition(resourceSchema, current!.id, { state: current!.state, ownerInvocationId: current!.ownerInvocationId, metadata: current!.metadata }, {
						id: randomUUID(), changeId: current!.changeId, operationId: current!.operationId, kind: 'fixture-binding-corruption', sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: {}, createdAt: new Date().toISOString(),
					}, () => ({ ...current!, metadata }))
					const before = { receipts: await fixture.store.readHistory(receiptSchema), resources: await fixture.store.list(resourceSchema), attempts: await fixture.store.list(attemptSchema), executions: await fixture.store.list(executionSchema) }
					await expect(continueOwnedExecution(continuation)).rejects.toThrow(/persisted Repo binding/i)
					expect(await fixture.store.readHistory(receiptSchema)).toEqual(before.receipts)
					expect(await fixture.store.list(resourceSchema)).toEqual(before.resources)
					expect(await fixture.store.list(attemptSchema)).toEqual(before.attempts)
					expect(await fixture.store.list(executionSchema)).toEqual(before.executions)
					const tampered = await fixture.store.read(resourceSchema, resource!.id)
					await fixture.store.appendReceiptAndTransition(resourceSchema, tampered!.id, { state: tampered!.state, ownerInvocationId: tampered!.ownerInvocationId, metadata: tampered!.metadata }, {
						id: randomUUID(), changeId: tampered!.changeId, operationId: tampered!.operationId, kind: 'fixture-binding-restored', sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: {}, createdAt: new Date().toISOString(),
					}, () => ({ ...tampered!, metadata: { ...tampered!.metadata, workspaceBinding: savedBinding } }))
				}

				if (kind === 'detached') {
				const restored = { receipts: await fixture.store.readHistory(receiptSchema), resources: await fixture.store.list(resourceSchema), attempts: await fixture.store.list(attemptSchema), executions: await fixture.store.list(executionSchema) }
				await exec('git', ['-C', fixture.repo.root, 'checkout', '--detach', '-q'])
				await expect(continueOwnedExecution(continuation)).rejects.toThrow(/detached|registered branch/i)
				expect(await fixture.store.readHistory(receiptSchema)).toEqual(restored.receipts)
				expect(await fixture.store.list(resourceSchema)).toEqual(restored.resources)
				expect(await fixture.store.list(attemptSchema)).toEqual(restored.attempts)
				expect(await fixture.store.list(executionSchema)).toEqual(restored.executions)

				}
				expect(await fixture.store.read(resourceSchema, original.resource.id)).toMatchObject({ metadata: { workspaceBinding: savedBinding }, state: 'held' })
				expect(await readFile(original.transport.path)).toEqual(originalTransport)
				expect(await readFile(path.join(fixture.repo.root, 'manual.sentinel'))).toEqual(sentinel)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'))).toEqual(tracked)

				}, close: async () => { await exec('git', ['-C', fixture.repo.root, 'checkout', '-q', 'main']); await fixture.close() } }
			} catch (error) { await fixture.close(); throw error }
			}
			let preparation: ReturnType<typeof prepare> | undefined
			let context: Awaited<ReturnType<typeof prepare>> | undefined
			let pending: Promise<void> | undefined
			beforeAll(async () => { preparation = prepare(); context = await preparation })
			afterAll(async () => { await preparation?.catch(() => undefined); await pending?.catch(() => undefined); await context?.close() })
			test('rejects invalid physical binding without changing prior evidence', async () => { pending = context!.check(); await pending })
		})

		test('low-level real-Git admission rejects forged hints, wrong refs, detached worktrees and path aliases before effects', async () => {
			const fixture = await runnerFixture()
			const aliasPath = `${fixture.repo.root}-alias`
			const { symlink } = await import('node:fs/promises')
			await symlink(fixture.repo.root, aliasPath, 'dir')
			let selectionCalls = 0
			let launchCalls = 0
			const baseResolve = fixture.args.resolveSelection
			const beforeTracked = await readFile(path.join(fixture.repo.root, 'README.md'))
			const beforeStatus = await fixture.args.git.statusShortIn(fixture.repo.root)
			const beforeIndex = await exec('git', ['-C', fixture.repo.root, 'ls-files', '--stage'])
			const cases: Array<{ label: string; workspacePath: string; sourceRef: string; workspaceBinding: ExecutionWorkspaceBinding | undefined }> = [
				{ label: 'forged hint', workspacePath: fixture.repo.root, sourceRef: 'refs/heads/main', workspaceBinding: { ...fixture.args.workspaceBinding!, projectId: 'forged-project' } },
				{ label: 'wrong registered branch', workspacePath: fixture.repo.root, sourceRef: 'refs/heads/not-main', workspaceBinding: undefined },
				{ label: 'nonphysical path alias', workspacePath: aliasPath, sourceRef: 'refs/heads/main', workspaceBinding: undefined },
			]
			try {
				for (const entry of cases) {
					const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), sourceRef: entry.sourceRef, attemptCount: '0', updatedAt: new Date().toISOString() }
					await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { case: entry.label }, createdAt: new Date().toISOString() })
					const args: OwnedExecutionArgs = {
						...fixture.args,
						operation,
						attempt: { ...fixture.args.attempt, id: randomUUID(), operationId: operation.id, ordinal: '1' },
						workspacePath: entry.workspacePath,
						workspaceBinding: entry.workspaceBinding,
						resolveSelection: async () => { selectionCalls += 1; const selection = await baseResolve(); return { ...selection, launch: async (launchArgs) => { launchCalls += 1; return selection.launch(launchArgs) } } },
					}
					const before = { attempts: await fixture.store.list(attemptSchema), resources: await fixture.store.list(resourceSchema), executions: await fixture.store.list(executionSchema), receipts: (await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === operation.id) }
					await expect(runOwnedExecution(args), entry.label).rejects.toThrow(/binding|branch|physical|registered|workspace/i)
					expect(await fixture.store.read(operationSchema, operation.id)).toMatchObject({ attemptCount: '0' })
					expect(await fixture.store.list(attemptSchema)).toEqual(before.attempts)
					expect(await fixture.store.list(resourceSchema)).toEqual(before.resources)
					expect(await fixture.store.list(executionSchema)).toEqual(before.executions)
					expect((await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === operation.id)).toEqual(before.receipts)
					expect(await readFile(path.join(fixture.repo.root, 'README.md'))).toEqual(beforeTracked)
					expect(await fixture.args.git.statusShortIn(fixture.repo.root)).toBe(beforeStatus)
					expect((await exec('git', ['-C', fixture.repo.root, 'ls-files', '--stage'])).stdout).toBe(beforeIndex.stdout)
				}
				await exec('git', ['-C', fixture.repo.root, 'checkout', '--detach', '-q'])
				const operation: OperationRecord = { ...fixture.args.operation, id: randomUUID(), attemptCount: '0', updatedAt: new Date().toISOString() }
				await fixture.store.admitOperation(operation, { id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-admitted', sourceId: operation.expectedSource, baseId: operation.expectedBase, payload: { case: 'detached' }, createdAt: new Date().toISOString() })
				const args = { ...fixture.args, operation, attempt: { ...fixture.args.attempt, id: randomUUID(), operationId: operation.id, ordinal: '1' }, workspaceBinding: undefined }
				const before = { attempts: await fixture.store.list(attemptSchema), resources: await fixture.store.list(resourceSchema), executions: await fixture.store.list(executionSchema), receipts: (await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === operation.id) }
				await expect(runOwnedExecution(args)).rejects.toThrow(/detached|registered branch/i)
				expect(await fixture.store.read(operationSchema, operation.id)).toMatchObject({ attemptCount: '0' })
				expect(await fixture.store.list(attemptSchema)).toEqual(before.attempts)
				expect(await fixture.store.list(resourceSchema)).toEqual(before.resources)
				expect(await fixture.store.list(executionSchema)).toEqual(before.executions)
				expect((await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === operation.id)).toEqual(before.receipts)
				expect(selectionCalls).toBe(0)
				expect(launchCalls).toBe(0)
			} finally {
				await exec('git', ['-C', fixture.repo.root, 'checkout', '-q', 'main']).catch(() => undefined)
				await fixture.close()
				await rm(aliasPath, { force: true })
			}
		})

		test('an omitted binding hint derives and persists the real Repo binding on success', async () => {
			const fixture = await runnerFixture()
			try {
				const result = await runOwnedExecution({ ...fixture.args, workspaceBinding: undefined })
				const binding = { projectRoot: fixture.store.identity.projectRoot, projectId: fixture.store.identity.projectId, storeFilePath: fixture.store.identity.filePath, workspacePath: fixture.repo.root, branch: 'main' }
				expect(result.execution.metadata.workspaceBinding).toMatchObject(binding)
				expect(result.resource.metadata.workspaceBinding).toMatchObject(binding)
				expect((await fixture.store.readHistory(receiptSchema)).find((row) => row.kind === 'execution-launch-claimed' && row.payload.executionId === result.execution.id)?.payload.workspaceBinding).toMatchObject(binding)
				expect(result.resource.state).toBe('released')
			} finally { await fixture.close() }
		})

		test('beforeDispatch branch drift refuses before reservation without consuming the next attempt', async () => {
			const fixture = await runnerFixture()
			let callbackCalls = 0
			let selectionCalls = 0
			const resolve = fixture.args.resolveSelection
			try {
				await expect(runOwnedExecution({ ...fixture.args, beforeDispatch: async () => { callbackCalls += 1; await exec('git', ['-C', fixture.repo.root, 'checkout', '--detach', '-q']) }, resolveSelection: async () => { selectionCalls += 1; return resolve() } })).rejects.toThrow(/detached|registered branch/i)
				expect(callbackCalls).toBe(1)
				expect(selectionCalls).toBe(0)
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '0' })
				expect(await fixture.store.list(attemptSchema)).toHaveLength(0)
				expect(await fixture.store.list(resourceSchema)).toHaveLength(0)
				expect(await fixture.store.list(executionSchema)).toHaveLength(0)
				expect((await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === fixture.args.operation.id)).toHaveLength(1)
			} finally {
				await exec('git', ['-C', fixture.repo.root, 'checkout', '-q', 'main']).catch(() => undefined)
				await fixture.close()
			}
		})

		test('durable stop observed before reservation has no attempt/resource/launch effects', async () => {
			const fixture = await runnerFixture()
			let launches = 0
			const resolve = fixture.args.resolveSelection
			fixture.args.resolveSelection = async () => { launches += 1; return resolve() }
			const controlStore = await fixture.openControlStore()
			try {
				await controlStore.appendReceiptAndTransition(operationSchema, fixture.args.operation.id, { desiredControl: 'running' }, {
					id: randomUUID(), changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id,
					kind: 'operation-control-requested', sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase,
					payload: { desiredControl: 'stopping' }, createdAt: new Date().toISOString(),
				}, (current) => ({ ...current, desiredControl: 'stopping' as const, updatedAt: new Date().toISOString() }))
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/before reservation/)
				expect(launches).toBe(0)
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '0', desiredControl: 'stopping' })
				expect(await fixture.store.list(attemptSchema)).toHaveLength(0)
				expect(await fixture.store.list(resourceSchema)).toHaveLength(0)
				expect((await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === fixture.args.operation.id)).toHaveLength(2)
			} finally { await controlStore.close(); await fixture.close() }
		})

		test('callback returning running cannot mask durable stop before reservation', async () => {
			const fixture = await runnerFixture()
			let launches = 0
			const resolve = fixture.args.resolveSelection
			fixture.args.resolveSelection = async () => { launches += 1; return resolve() }
			fixture.args.checkControl = async (): Promise<'running' | 'stopping' | 'stopped'> => 'running'
			const controlStore = await fixture.openControlStore()
			try {
				await controlStore.appendReceiptAndTransition(operationSchema, fixture.args.operation.id, { desiredControl: 'running' }, {
					id: randomUUID(), changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id,
					kind: 'operation-control-requested', sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase,
					payload: { desiredControl: 'stopping' }, createdAt: new Date().toISOString(),
				}, (current) => ({ ...current, desiredControl: 'stopping' as const, updatedAt: new Date().toISOString() }))
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/before reservation/)
				expect(launches).toBe(0)
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '0', desiredControl: 'stopping' })
				expect(await fixture.store.list(attemptSchema)).toHaveLength(0)
				expect(await fixture.store.list(resourceSchema)).toHaveLength(0)
			} finally { await controlStore.close(); await fixture.close() }
		})

		test('durable control read failure signals the original child and holds without candidate admission', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('controlled-stop')
			const childReady = fixture.waitForChildReady()
			const run = runOwnedExecution(fixture.args)
			fixture.trackRun(run)
			void run.catch(() => undefined)
			await childReady
			const originalRead = fixture.store.read.bind(fixture.store)
			let failedControlRead = false
			fixture.store.read = async (schema, id) => {
				if (schema === operationSchema && id === fixture.args.operation.id && !failedControlRead) {
					failedControlRead = true
					throw new Error('injected durable control read failure')
				}
				return originalRead(schema, id)
			}
			try {
				const result = await run
				expect(failedControlRead).toBe(true)
				fixture.store.read = originalRead
				expect(result.stopRequested).toBe(true)
				expect(result.execution.outcome).toMatch(/^control-read-failed:/)
				expect(result.resource.state).toBe('held')
				expect(result.candidate).toBeNull()
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ desiredControl: 'running', attemptCount: '1' })
				expect(await fixture.store.list(candidateSchema)).toEqual([])
				expect((await fixture.store.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'execution-terminal')).toBe(true)
				expect(await fixture.store.list(resourceSchema)).toMatchObject([{ state: 'held', metadata: { claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true } } }])
				expect(await fixture.store.readOutputChunks(result.execution.id)).toHaveLength(2)
			} finally {
				fixture.store.read = originalRead
				await fixture.close()
			}
		}, 30_000)

		test('persisted stop interrupts original child and flushes streams before terminal readback', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('controlled-stop')
			const childReady = fixture.waitForChildReady()
			const run = runOwnedExecution(fixture.args)
			fixture.trackRun(run)
			void run.catch(() => undefined)
			const controlStore = await fixture.openControlStore()
			let reopened: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			try {
				await childReady
				await controlStore.appendReceiptAndTransition(operationSchema, fixture.args.operation.id, { desiredControl: 'running' }, {
					id: randomUUID(), changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id,
					kind: 'operation-control-requested', sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase,
					payload: { desiredControl: 'stopping' }, createdAt: new Date().toISOString(),
				}, (current) => ({ ...current, desiredControl: 'stopping' as const, updatedAt: new Date().toISOString() }))
				const result = await run
				expect(result.stopRequested).toBe(true)
				expect(result.execution.outcome).toBe('interrupted')
				expect(result.resource.state).toBe('held')
				expect(result.candidate).toBeNull()
				expect(await fixture.args.git.resolveRef('HEAD', fixture.repo.root)).toBe(fixture.args.operation.expectedSource)
				reopened = await fixture.reopen()
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ desiredControl: 'stopping', attemptCount: '1' })
				expect(await reopened.list(attemptSchema)).toMatchObject([{ id: fixture.args.attempt.id, ordinal: '1' }])
				expect(await reopened.list(candidateSchema)).toEqual([])
				expect((await reopened.readHistory(receiptSchema)).find((receipt) => receipt.kind === 'execution-terminal')).toMatchObject({
					kind: 'execution-terminal', operationId: fixture.args.operation.id,
					payload: { outcome: 'interrupted', candidateId: null, stdoutClosed: true, stderrClosed: true },
				})
				const output = await reopened.readOutputChunks(result.execution.id)
				expect(output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toContain('final controlled stdout 🙂')
				expect(output.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toContain('final controlled stderr λ')
			} finally {
				if (reopened) await reopened.close()
				await controlStore.close()
				await fixture.close()
			}
		}, 30_000)

		test('retained controller SIGINT interrupts the real owned child and preserves its Repo receipt and workspace', async () => {
			const fixture = await runnerFixture()
			const trackedPath = path.join(fixture.repo.root, 'README.md')
			const untrackedPath = path.join(fixture.repo.root, 'manual.sentinel')
			const trackedBytes = Buffer.from('manual tracked sentinel\n')
			const untrackedBytes = Buffer.from('manual untracked sentinel\n')
			await writeFile(trackedPath, trackedBytes)
			await writeFile(untrackedPath, untrackedBytes)
			const childScript = [
				'const keepAlive = setInterval(() => {}, 1_000)',
				"process.once('SIGINT', () => {",
				'	clearInterval(keepAlive)',
				"	process.stdout.write('final stdout 🙂', () => {",
				"		process.stderr.write('final stderr λ', () => process.exit(0))",
				'	})',
				'})',
				"process.stdout.write('OWNED_READY')",
			].join('\n')
			let controller: HarnessSpawnHandle['child'] | null = null
			let reopened: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			let stdout = ''
			let stderr = ''
			let controllerExit: Promise<number> | null = null
			let controllerClose: ReturnType<typeof waitForChildClose> | null = null
			let controllerStdoutEnded: Promise<void> | null = null
			let controllerStderrEnded: Promise<void> | null = null
			const withTestTimeout = async <T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> => {
				let timer: ReturnType<typeof setTimeout> | undefined
				try { return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error(message)), timeoutMs) })]) }
				finally { if (timer !== undefined) clearTimeout(timer) }
			}
			try {
				const controllerScript = `
					import { Writable } from 'node:stream'
					import { WorkflowStore } from ${JSON.stringify(new URL('../storages/workflow-store.ts', import.meta.url).href)}
					import { operationSchema } from ${JSON.stringify(new URL('../storages/models.ts', import.meta.url).href)}
					import { runOwnedExecution } from ${JSON.stringify(new URL('./execution.ts', import.meta.url).href)}
					import { createRepoGit } from ${JSON.stringify(new URL('../utils/git-ops.ts', import.meta.url).href)}
					import { spawnHarness, waitForChildClose, waitForChildExit } from ${JSON.stringify(new URL('../harnesses/process.ts', import.meta.url).href)}
					const p = JSON.parse(process.argv[1])
					const store = await WorkflowStore.open({ filePath: p.storePath, projectRoot: p.projectRoot, projectId: 'owned-runner-test' })
					const operation = await store.read(operationSchema, p.operation.id)
					if (!operation) throw new Error('Retained controller could not read the admitted operation.')
					const childScript = ${JSON.stringify(childScript)}
					const result = await runOwnedExecution({
						store, git: createRepoGit(p.repoRoot), operation, attempt: p.attempt, workspacePath: p.repoRoot, destinationKey: 'main',
						instructions: 'Run the retained-controller SIGINT fixture.', contextSnapshot: { fixture: 'retained-controller-sigint' }, maxConcurrent: 1,
						commitCount: async () => 0,
						resolveSelection: async () => ({
							harness: { name: 'retained-controller-fixture', model: null }, instructions: 'Run the retained-controller SIGINT fixture.', contextSnapshot: {}, configIdentity: 'retained-controller-fixture',
							launch: async ({ writeOutput }) => {
								const child = spawnHarness(process.execPath, ['-e', childScript], { cwd: p.repoRoot, stdio: ['pipe', 'pipe', 'pipe'] })
								const outputTasks = []
								const route = (stream) => new Writable({ write(chunk, _encoding, callback) {
										const task = writeOutput(stream, chunk)
										outputTasks.push(task)
										void task.then(() => callback(), (error) => callback(error instanceof Error ? error : new Error(String(error))))
									} })
								let childStdout = ''
								let readyForwarded = false
								child.stdout?.on('data', (chunk) => {
										childStdout += chunk.toString()
										if (!readyForwarded && childStdout.includes('OWNED_READY')) {
											readyForwarded = true
											process.stdout.write('RETAINED_CHILD_READY')
										}
								})
								child.stdout?.pipe(route('stdout'))
								child.stderr?.pipe(route('stderr'))
								child.stdin?.end()
								const childExit = waitForChildExit(child)
								const childClose = waitForChildClose(child)
								const waitForExit = childExit.then(async (code) => { await childClose; await Promise.all(outputTasks); return code })
								void waitForExit.catch(() => undefined)
								return { child, waitForExit }
							},
						}),
					})
					await store.close()
					process.stdout.write('CONTROLLER_RESULT:' + JSON.stringify({ execution: { id: result.execution.id, outcome: result.execution.outcome }, resource: { id: result.resource.id, state: result.resource.state, metadata: { claim: result.resource.metadata.claim } }, transport: result.transport }))
				`
				controller = spawnHarness(process.execPath, ['--input-type=module', '-e', controllerScript, JSON.stringify({ storePath: fixture.store.identity.filePath, projectRoot: fixture.store.identity.projectRoot, repoRoot: fixture.repo.root, operation: fixture.args.operation, attempt: fixture.args.attempt })], { cwd: process.cwd(), stdio: ['pipe', 'pipe', 'pipe'] })
				controllerExit = waitForChildExit(controller)
				controllerClose = waitForChildClose(controller)
				controllerStdoutEnded = new Promise<void>((resolve, reject) => {
					if (!controller?.stdout) { resolve(); return }
					controller.stdout.once('end', resolve)
					controller.stdout.once('error', reject)
				})
				controllerStderrEnded = new Promise<void>((resolve, reject) => {
					if (!controller?.stderr) { resolve(); return }
					controller.stderr.once('end', resolve)
					controller.stderr.once('error', reject)
				})
				const ready = new Promise<void>((resolve, reject) => {
					controller?.stdout?.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk; if (stdout.includes('RETAINED_CHILD_READY')) resolve() })
					controller?.stderr?.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
					void controllerExit?.then(() => {
						if (!stdout.includes('RETAINED_CHILD_READY')) reject(new Error(`Controller exited before actual child readiness; stdout=${stdout}; stderr=${stderr}`))
					}, (error: unknown) => reject(new Error(`Controller process failed before actual child readiness: ${String(error)}; stderr=${stderr}`)))
				})
				await withTestTimeout(ready, 10_000, `Timed out waiting for readiness forwarded from actual child stdout; controller stderr=${stderr}`)
				expect(controller.kill('SIGINT')).toBe(true)
				const closed = await withTestTimeout(Promise.all([controllerClose, controllerStdoutEnded, controllerStderrEnded]), 15_000, `Retained controller did not close and drain after SIGINT; stdout=${stdout}; stderr=${stderr}`)
				expect(closed[0]).toMatchObject({ code: 0, signal: null })
				expect(await controllerExit).toBe(0)
				const reportMatch = stdout.match(/CONTROLLER_RESULT:(\{[^\n]*\})/)
				expect(reportMatch).not.toBeNull()
				const report = JSON.parse(reportMatch?.[1] ?? 'null') as { execution: { id: string; outcome: string }; resource: { id: string; state: string; metadata: { claim: WriterClaim } }; transport: OwnedTransportReceipt }
				reopened = await fixture.reopen()
				const operation = await reopened.read(operationSchema, fixture.args.operation.id)
				const attempts = (await reopened.list(attemptSchema)).filter((attempt) => attempt.operationId === fixture.args.operation.id)
				const executions = (await reopened.list(executionSchema)).filter((execution) => execution.operationId === fixture.args.operation.id)
				const resource = await reopened.read(resourceSchema, report.resource.id)
				const claim = readWriterClaim(resource!)
				const terminal = (await reopened.readHistory(receiptSchema)).find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === report.execution.id)
				expect(report.execution.outcome).toBe('interrupted')
				expect(report.resource.state).toBe('held')
				expect(resource).toMatchObject({ id: report.resource.id, state: 'held', executionId: report.execution.id })
				expect(claim).toMatchObject({ phase: 'stopped', executionId: report.execution.id, attemptId: fixture.args.attempt.id, originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: terminal?.id, checkpointId: terminal?.id })
				expect(terminal).toMatchObject({ id: claim?.checkpointId, kind: 'execution-terminal', operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { executionId: report.execution.id, resourceId: report.resource.id, attemptId: fixture.args.attempt.id, workspacePath: fixture.repo.root, destinationKey: 'main', outcome: 'interrupted', stdoutClosed: true, stderrClosed: true } })
				expect(executions).toMatchObject([{ id: report.execution.id, outcome: 'interrupted', metadata: { attemptId: fixture.args.attempt.id, resourceId: report.resource.id } }])
				expect(operation).toMatchObject({ attemptCount: '1' })
				expect(attempts.map((attempt) => attempt.id)).toEqual([fixture.args.attempt.id])
				const chunks = await reopened.readOutputChunks(report.execution.id)
				expect(chunks.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toContain('OWNED_READYfinal stdout 🙂')
				expect(chunks.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toContain('final stderr λ')
				expect(await readFile(trackedPath)).toEqual(trackedBytes)
				expect(await readFile(untrackedPath)).toEqual(untrackedBytes)
				const transportInfo = await lstat(report.transport.path)
				expect({ dev: transportInfo.dev, ino: transportInfo.ino }).toEqual(report.transport.identity)
				expect(digest(await readFile(report.transport.path))).toBe(report.transport.initialSha256)
				let lockReadback = false
				await reopened.withRunnerLock(async () => {
					lockReadback = true
					expect(await reopened?.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				})
				expect(lockReadback).toBe(true)
			} finally {
				if (controller && controller.exitCode === null && controller.signalCode === null) controller.kill('SIGINT')
				if (controllerClose) await withTestTimeout(controllerClose, 15_000, `Retained controller cleanup did not close; stdout=${stdout}; stderr=${stderr}`).catch(() => undefined)
				await Promise.all([controllerStdoutEnded, controllerStderrEnded].filter((promise): promise is Promise<void> => promise !== null).map((promise) => promise.catch(() => undefined)))
				if (reopened) await reopened.close()
				await fixture.close()
			}
		}, 60_000)

		test('tracked baseline setup settles terminal work before fixture cleanup closes its Repo', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('dirty')
			const observe = fixture.args.git.observeSourceState!
			let observed!: () => void
			let release!: () => void
			const terminalObserved = new Promise<void>((resolve) => { observed = resolve })
			const hold = new Promise<void>((resolve) => { release = resolve })
			let observations = 0
			fixture.args.git.observeSourceState = async (...args) => {
				if (++observations === 2) { observed(); await hold }
				return observe(...args)
			}
			const baseline = runOwnedExecution(fixture.args)
			fixture.trackRun(baseline)
			let closing: Promise<void> | undefined
			try {
				await terminalObserved
				let cleaned = false
				closing = fixture.close().then(() => { cleaned = true })
				await new Promise((resolve) => setImmediate(resolve))
				expect(cleaned).toBe(false)
				expect(await lstat(fixture.repo.root)).toBeDefined()
				expect(await fixture.store.read(operationSchema, fixture.args.operation.id)).not.toBeNull()
				release()
				await baseline
				await closing
				await expect(lstat(fixture.repo.root)).rejects.toMatchObject({ code: 'ENOENT' })
			} finally {
				release()
				await baseline.catch(() => undefined)
				if (closing) await closing
				else await fixture.close()
			}
		})

		describe('dirty continuation after reopen (integration)', () => {
			async function prepareDirtyContinuation() {
				const fixture = await runnerFixture()
				let store: WorkflowStore | null = null
				let selections = 0
				try {
					fixture.setMode('dirty')
					await writeFile(path.join(fixture.repo.root, 'manual.sentinel'), 'manual sentinel\\n')
					const resolve = fixture.args.resolveSelection
					fixture.args.resolveSelection = async () => {
						const selection = await resolve()
						selections += 1
						return { ...selection, harness: { name: `fixture-node-${selections}`, model: `model-${selections}` }, configIdentity: `config-${selections}` }
					}
					const baseline = runOwnedExecution(fixture.args)
					fixture.trackRun(baseline)
					const original = await baseline
					const transportBytes = await readFile(original.transport.path)
					const trackedBytes = await readFile(path.join(fixture.repo.root, 'README.md'))
					const sentinelBytes = await readFile(path.join(fixture.repo.root, 'manual.sentinel'))
					const oldChunks = await fixture.store.readOutputChunks(original.execution.id)
					const oldReceipts = await fixture.store.readHistory(receiptSchema)
					const oldResource = await fixture.store.read(resourceSchema, original.resource.id)
					const attempt = (await fixture.store.list(attemptSchema)).find((row) => row.id === fixture.args.attempt.id)!
					const terminal = oldReceipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === original.execution.id)!
					expect(original.execution.outcome).toBe('source-uncommitted-hold')
					expect(original.resource.state).toBe('held')
					expect(terminal.id).toBe(readWriterClaim(oldResource!)!.checkpointId)
					expect(selections).toBe(1)
					store = await fixture.reopen()
					const reopened = store
					return {
						fixture, store: reopened, original, attempt, terminal,
						transportBytes, trackedBytes, sentinelBytes, oldChunks, oldReceipts,
						selections: () => selections,
						args: (checkpointId = terminal.id) => ({ ...fixture.args, store: reopened, attempt, resourceId: original.resource.id, executionId: original.execution.id, checkpointId }),
						close: async () => { await reopened.close(); await fixture.close() },
					}
				} catch (error) {
					if (store) await store.close()
					await fixture.close()
					throw error
				}
			}

			type DirtyContinuation = Awaited<ReturnType<typeof prepareDirtyContinuation>>

			// Each scenario owns its setup promise, real Repo and child handles.
			// Teardown waits for setup and the test body before closing their resources.
			function scenario(name: string, check: (context: DirtyContinuation) => Promise<void> | AsyncGenerator<string, void, unknown>, stages: string[] = []) {
				describe(name, () => {
					let preparation: Promise<DirtyContinuation> | undefined
					let context: DirtyContinuation | undefined
					let verification: AsyncGenerator<string, void, unknown> | undefined
					let pendingCheck: Promise<unknown> | undefined
					beforeAll(async () => {
						preparation = prepareDirtyContinuation()
						context = await preparation
					})
					afterAll(async () => {
						await preparation?.catch(() => undefined)
						await pendingCheck?.catch(() => undefined)
						await verification?.return()
						await context?.close()
					})
					test(name, async () => {
						if (stages.length) {
							verification = check(context!) as AsyncGenerator<string, void, unknown>
							for (;;) { pendingCheck = verification.next(); if ((await pendingCheck as IteratorResult<string, void>).done) break }
						} else { pendingCheck = check(context!) as Promise<void>; await pendingCheck }
					})
				})
			}

			async function persistedState(store: WorkflowStore) {
				return { receipts: await store.readHistory(receiptSchema), resources: await store.list(resourceSchema), attempts: await store.list(attemptSchema) }
			}

			async function loseController(context: DirtyContinuation): Promise<string> {
				const { store, original, fixture } = context
				const held = await store.read(resourceSchema, original.resource.id)
				const claim = readWriterClaim(held!)!
				await store.appendReceiptAndTransition(resourceSchema, original.resource.id,
					{ state: 'held', ownerInvocationId: held!.ownerInvocationId, metadata: held!.metadata },
					{ id: randomUUID(), changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, kind: 'fixture-controller-loss', sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { executionId: original.execution.id }, createdAt: new Date().toISOString() },
					(current) => ({ ...current, state: 'active' as const, metadata: { ...current.metadata, claim: { ...claim, phase: 'running' as const, originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null } } }),
				)
				const unknown = (await holdUnacknowledgedClaims(store, 'replacement-invocation'))[0]
				return readWriterClaim(unknown)!.checkpointId!
			}

			async function confirmStopped(context: DirtyContinuation, checkpointId: string) {
				const { confirmWriterStopped } = await import('./ownership.ts')
				await confirmWriterStopped({ store: context.store, resourceId: context.original.resource.id, executionId: context.original.execution.id, checkpointId, confirmedBy: 'operator@example.test', evidence: 'Original child exit and stream drainage confirmed before this exact checkpoint acknowledgment.' })
				const confirmed = await context.store.read(resourceSchema, context.original.resource.id)
				const claim = readWriterClaim(confirmed!)!
				const receipts = await context.store.readHistory(receiptSchema)
				expect(claim.humanStoppedConfirmed).toBe(true)
				expect(receipts.find((receipt) => receipt.id === claim.humanConfirmationReceiptId)).toMatchObject({ kind: 'human-stopped-writer-confirmed', payload: { resourceId: context.original.resource.id, executionId: context.original.execution.id, checkpointId, attemptId: context.attempt.id } })
			}

			const bindingCases: Array<{ name: string; change: (context: DirtyContinuation) => Partial<Parameters<typeof continueOwnedExecution>[0]> }> = [
				{ name: 'Attempt', change: ({ attempt }) => ({ attempt: { ...attempt, id: randomUUID() } }) },
				{ name: 'resource', change: () => ({ resourceId: randomUUID() }) },
				{ name: 'Execution', change: () => ({ executionId: randomUUID() }) },
				{ name: 'checkpoint', change: () => ({ checkpointId: randomUUID() }) },
				{ name: 'workspace', change: ({ fixture }) => ({ workspacePath: `${fixture.args.workspacePath}-wrong` }) },
				{ name: 'destination', change: () => ({ destinationKey: 'wrong-destination' }) },
				{ name: 'Revision', change: ({ fixture }) => ({ operation: { ...fixture.args.operation, revisionId: randomUUID() } }) },
			]
			for (const binding of bindingCases) {
				scenario(`rejects mismatched ${binding.name} without selection or persisted effects`, async (context) => {
					const before = await persistedState(context.store)
					await expect(continueOwnedExecution({ ...context.args(), ...binding.change(context) })).rejects.toThrow()
					expect(context.selections()).toBe(1)
					expect(await persistedState(context.store)).toEqual(before)
				})
			}

			scenario('refuses controller-loss continuation without stop acknowledgment', async (context) => {
				const checkpointId = await loseController(context)
				const before = await persistedState(context.store)
				await expect(continueOwnedExecution(context.args(checkpointId))).rejects.toThrow(/acknowledged/)
				expect(context.selections()).toBe(1)
				expect(await persistedState(context.store)).toEqual(before)
			})

			scenario('refuses altered Attempt budget before stop acknowledgment', async (context) => {
				const checkpointId = await loseController(context)
				const before = await persistedState(context.store)
				await expect(continueOwnedExecution({ ...context.args(checkpointId), attempt: { ...context.attempt, budget: '999' } })).rejects.toThrow(/acknowledged/)
				expect(context.selections()).toBe(1)
				expect(await persistedState(context.store)).toEqual(before)
			})

			scenario('human-confirmed continuation resets acknowledgments and proves its own terminal close', async function* (context) {
				const { fixture, store, original, attempt, terminal } = context
				const checkpointId = await loseController(context)
				await confirmStopped(context, checkpointId)
				yield 'stop-confirmed'
				let launchResource: ResourceRecord | null = null
				fixture.setMode('preserve-check')
				const resolve = fixture.args.resolveSelection
				fixture.args.resolveSelection = async () => {
					const selection = await resolve()
					return { ...selection, launch: async (args) => {
						launchResource = await store.read(resourceSchema, original.resource.id)
						return selection.launch(args)
					} }
				}
				const pending = continueOwnedExecution(context.args(checkpointId))
				fixture.trackRun(pending)
				const continued = await pending
				yield 'execution-stopped'
				const finalResource = await store.read(resourceSchema, original.resource.id)
				const receipts = await store.readHistory(receiptSchema)
				const terminal2 = receipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === continued.execution.id)
				const launchClaim = readWriterClaim(launchResource!)!
				expect(launchResource).toMatchObject({ id: original.resource.id, state: 'active', executionId: continued.execution.id, metadata: { claim: { executionId: continued.execution.id, phase: 'running', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null } } })
				expect(launchClaim).not.toHaveProperty('humanStoppedConfirmed')
				expect(launchClaim).not.toHaveProperty('humanConfirmationReceiptId')
				expect(launchClaim).not.toHaveProperty('checkpointId')
				expect(() => assertStopAcknowledged(launchClaim)).toThrow(/not proven stopped/)
				expect(context.selections()).toBe(2)
				expect(continued.resource.id).toBe(original.resource.id)
				expect(continued.execution.id).not.toBe(original.execution.id)
				expect(continued.execution.harness).toMatchObject({ name: 'fixture-node-2', model: 'model-2' })
				expect(continued.execution.metadata.configIdentity).toBe('config-2')
				expect(continued.transport.path).not.toBe(original.transport.path)
				expect(continued.execution.outcome).toMatch(/^failed: exit=31;/)
				expect(finalResource).toMatchObject({ id: original.resource.id, executionId: continued.execution.id, state: 'held', metadata: { claim: { phase: 'stopped', attemptId: attempt.id, checkpointId: terminal2?.id } } })
				const closedClaim = readWriterClaim(finalResource!)!
				expect(closedClaim).toMatchObject({ originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: terminal2?.id })
				expect(closedClaim.stopReceiptId).not.toBe(terminal.id)
				expect(() => assertStopAcknowledged(closedClaim)).not.toThrow()
				expect(terminal2).toMatchObject({ payload: { executionId: continued.execution.id, resourceId: original.resource.id, attemptId: attempt.id, stdoutClosed: true, stderrClosed: true } })
			}, ['stop-confirmed', 'execution-stopped'])

			scenario('human-confirmed continuation preserves dirty bytes, evidence and the consumed Attempt', async function* (context) {
				const { fixture, store, original, attempt } = context
				const checkpointId = await loseController(context)
				await confirmStopped(context, checkpointId)
				yield 'stop-confirmed'
				fixture.setMode('preserve-check')
				const pending = continueOwnedExecution(context.args(checkpointId))
				fixture.trackRun(pending)
				const continued = await pending
				yield 'execution-stopped'
				const receipts = await store.readHistory(receiptSchema)
				expect(continued.resource.id).toBe(original.resource.id)
				expect(continued.execution.id).not.toBe(original.execution.id)
				expect(continued.execution.outcome).toMatch(/^failed: exit=31;/)
				expect(await store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				expect((await store.list(attemptSchema)).filter((row) => row.operationId === fixture.args.operation.id)).toEqual([attempt])
				expect((await store.list(executionSchema)).map((row) => row.id)).toEqual([original.execution.id, continued.execution.id])
				expect(receipts.map((row) => row.id)).toEqual(expect.arrayContaining(context.oldReceipts.map((row) => row.id)))
				expect(receipts.some((row) => row.kind === 'execution-attempt-continued' && row.payload.attemptId === attempt.id && row.payload.priorExecutionId === original.execution.id)).toBe(true)
				expect(receipts.some((row) => row.kind === 'execution-resource-continuation-reserved' && row.payload.resourceId === original.resource.id && row.payload.priorExecutionId === original.execution.id && row.payload.attemptId === attempt.id)).toBe(true)
				expect(await store.readOutputChunks(original.execution.id)).toEqual(context.oldChunks)
				expect(await readFile(original.transport.path)).toEqual(context.transportBytes)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'))).toEqual(context.trackedBytes)
				expect(await readFile(path.join(fixture.repo.root, 'manual.sentinel'))).toEqual(context.sentinelBytes)
			}, ['stop-confirmed', 'execution-stopped'])
		})

		describe('terminal-acknowledged continuation after reopen (integration)', () => {
			async function prepareTerminalContinuation() {
				const fixture = await runnerFixture()
				let store: WorkflowStore | null = null
				let selections = 0
				try {
					fixture.setMode('dirty')
					await writeFile(path.join(fixture.repo.root, 'manual.sentinel'), 'manual sentinel\\n')
					const resolve = fixture.args.resolveSelection
					fixture.args.resolveSelection = async () => {
						const selection = await resolve()
						selections += 1
						return { ...selection, harness: { name: `fixture-${selections}`, model: `model-${selections}` }, configIdentity: `config-${selections}` }
					}
					const baseline = runOwnedExecution(fixture.args)
					fixture.trackRun(baseline)
					const original = await baseline
					const transportBytes = await readFile(original.transport.path)
					const trackedBytes = await readFile(path.join(fixture.repo.root, 'README.md'))
					const sentinelBytes = await readFile(path.join(fixture.repo.root, 'manual.sentinel'))
					const oldChunks = await fixture.store.readOutputChunks(original.execution.id)
					const oldReceipts = await fixture.store.readHistory(receiptSchema)
					const oldResource = await fixture.store.read(resourceSchema, original.resource.id)
					const attempt = (await fixture.store.list(attemptSchema)).find((row) => row.id === fixture.args.attempt.id)!
					const terminal = oldReceipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === original.execution.id)!
					expect(original.execution.outcome).toBe('source-uncommitted-hold')
					expect(original.resource.state).toBe('held')
					expect(readWriterClaim(oldResource!)!).toMatchObject({ checkpointId: terminal.id, attemptId: attempt.id })
					expect(selections).toBe(1)
					store = await fixture.reopen()
					const reopened = store
					return {
						fixture, store: reopened, original, attempt, terminal,
						transportBytes, trackedBytes, sentinelBytes, oldChunks, oldReceipts,
						selections: () => selections,
						args: (checkpointId = terminal.id) => ({ ...fixture.args, store: reopened, attempt, resourceId: original.resource.id, executionId: original.execution.id, checkpointId }),
						close: async () => { await reopened.close(); await fixture.close() },
					}
				} catch (error) {
					if (store) await store.close()
					await fixture.close()
					throw error
				}
			}

			type TerminalContinuation = Awaited<ReturnType<typeof prepareTerminalContinuation>>

			async function* checkTerminalLifecycle(context: TerminalContinuation) {
				const { fixture, store, original, attempt, terminal } = context
				const priorClaim = readWriterClaim((await store.read(resourceSchema, original.resource.id))!)!
				expect(() => assertStopAcknowledged(priorClaim)).not.toThrow()
				expect(priorClaim).not.toHaveProperty('humanStoppedConfirmed')
				expect(priorClaim).not.toHaveProperty('humanConfirmationReceiptId')
				let launchResource: ResourceRecord | null = null
				fixture.setMode('preserve-check')
				const resolve = fixture.args.resolveSelection
				fixture.args.resolveSelection = async () => {
					const selection = await resolve()
					return { ...selection, launch: async (args) => {
						launchResource = await store.read(resourceSchema, original.resource.id)
						return selection.launch(args)
					} }
				}
				const pending = continueOwnedExecution(context.args())
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				const receipts = await store.readHistory(receiptSchema)
				const current = await store.read(resourceSchema, original.resource.id)
				const newTerminal = receipts.find((row) => row.kind === 'execution-terminal' && row.payload.executionId === result.execution.id)
				const claimAtLaunch = readWriterClaim(launchResource!)!
				expect(context.selections()).toBe(2)
				expect(result.resource.id).toBe(original.resource.id)
				expect(result.execution.id).not.toBe(original.execution.id)
				expect(result.execution.harness).toMatchObject({ name: 'fixture-2', model: 'model-2' })
				expect(result.execution.metadata.configIdentity).toBe('config-2')
				expect(result.transport.path).not.toBe(original.transport.path)
				expect(result.execution.outcome).toMatch(/^failed: exit=31;/)
				expect(launchResource).toMatchObject({ id: original.resource.id, state: 'active', executionId: result.execution.id, metadata: { claim: { executionId: result.execution.id, phase: 'running', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null } } })
				expect(claimAtLaunch).not.toHaveProperty('humanStoppedConfirmed')
				expect(claimAtLaunch).not.toHaveProperty('humanConfirmationReceiptId')
				expect(claimAtLaunch).not.toHaveProperty('checkpointId')
				expect(() => assertStopAcknowledged(claimAtLaunch)).toThrow(/not proven stopped/)
				expect(current).toMatchObject({ id: original.resource.id, state: 'held', executionId: result.execution.id, metadata: { claim: { phase: 'stopped', attemptId: attempt.id, checkpointId: newTerminal?.id } } })
				const closedClaim = readWriterClaim(current!)!
				expect(closedClaim).toMatchObject({ originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: newTerminal?.id })
				expect(closedClaim.stopReceiptId).not.toBe(terminal.id)
				expect(() => assertStopAcknowledged(closedClaim)).not.toThrow()
				expect(newTerminal).toMatchObject({ payload: { executionId: result.execution.id, resourceId: original.resource.id, attemptId: attempt.id, stdoutClosed: true, stderrClosed: true } })
				expect(receipts.some((row) => row.kind === 'human-stopped-writer-confirmed')).toBe(false)
			}

			async function* checkTerminalPreservation(context: TerminalContinuation) {
				const { fixture, store, original, attempt } = context
				fixture.setMode('preserve-check')
				const pending = continueOwnedExecution(context.args())
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				const receipts = await store.readHistory(receiptSchema)
				expect(result.resource.id).toBe(original.resource.id)
				expect(result.execution.id).not.toBe(original.execution.id)
				expect(result.execution.outcome).toMatch(/^failed: exit=31;/)
				expect(await store.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				expect(await store.list(attemptSchema)).toEqual([attempt])
				expect((await store.list(executionSchema)).map((row) => row.id)).toEqual([original.execution.id, result.execution.id])
				expect(receipts.map((row) => row.id)).toEqual(expect.arrayContaining(context.oldReceipts.map((row) => row.id)))
				expect(receipts.some((row) => row.kind === 'execution-attempt-continued' && row.payload.attemptId === attempt.id && row.payload.priorExecutionId === original.execution.id)).toBe(true)
				expect(receipts.some((row) => row.kind === 'execution-resource-continuation-reserved' && row.payload.resourceId === original.resource.id && row.payload.priorExecutionId === original.execution.id && row.payload.attemptId === attempt.id)).toBe(true)
				expect(await store.readOutputChunks(original.execution.id)).toEqual(context.oldChunks)
				expect(await readFile(original.transport.path)).toEqual(context.transportBytes)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'))).toEqual(context.trackedBytes)
				expect(await readFile(path.join(fixture.repo.root, 'manual.sentinel'))).toEqual(context.sentinelBytes)
			}

			// Binding rejections are already covered by the isolated scenarios above,
			// using the same reopened, terminal-acknowledged dirty baseline.
			for (const { name, check } of [
				{ name: 'terminal-acknowledged continuation selects fresh config and proves its own close', check: checkTerminalLifecycle },
				{ name: 'terminal-acknowledged continuation preserves dirty evidence and the consumed Attempt', check: checkTerminalPreservation },
			]) {
				describe(name, () => {
					let preparation: Promise<TerminalContinuation> | undefined
					let context: TerminalContinuation | undefined
					let verification: ReturnType<typeof check> | undefined
					let pendingCheck: ReturnType<NonNullable<typeof verification>['next']> | undefined
					beforeAll(async () => {
						preparation = prepareTerminalContinuation()
						context = await preparation
					})
					afterAll(async () => {
						await preparation?.catch(() => undefined)
						await pendingCheck?.catch(() => undefined)
						await verification?.return()
						await context?.close()
					})
					test(name, async () => {
						verification = check(context!)
						for (;;) { pendingCheck = verification.next(); if ((await pendingCheck).done) break }
					})
				})
			}
		})

		stagedExecutionTest('new committed Candidate preserves historical evidence without inheriting it after reopen', ["runner-created", "inputs-prepared", "execution-stopped", "source-checked", "reopened"], async function* () {
			const fixture = await runnerFixture()
			let reopened: WorkflowStore | null = null
			try {
				yield 'runner-created'
				fixture.setMode('candidate')
				const beforeHead = fixture.args.operation.expectedSource!
				const beforeTree = await fixture.args.git.resolveRef('HEAD^{tree}', fixture.repo.root)
				const oldCandidate = { id: randomUUID(), changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, revisionId: fixture.args.operation.revisionId, sourceSha: beforeHead, baseSha: fixture.args.operation.expectedBase, treeSha: beforeTree, assembledTreeSha: null, createdAt: new Date().toISOString(), evidenceRefs: [] }
				const oldEvidence = { id: randomUUID(), changeId: fixture.args.operation.changeId, candidateId: oldCandidate.id, step: 'implement', policy: ['true'], status: 'passed' as const, commands: [{ command: 'true', exitCode: 0 }], sourceKey: 'historical-source-key', baseSha: fixture.args.operation.expectedBase, inputKey: 'historical-input-key', createdAt: new Date().toISOString() }
				await fixture.store.insertImmutable(candidateSchema, oldCandidate)
				await fixture.store.insertImmutable(gateSchema, oldEvidence)

				yield 'inputs-prepared'
				const pending = runOwnedExecution(fixture.args)
				fixture.trackRun(pending)
				const candidate = (await pending).candidate
				yield 'execution-stopped'
				expect(candidate).toBeDefined()
				expect(candidate?.id).not.toBe(oldCandidate.id)
				expect(candidate).toMatchObject({ sourceSha: await fixture.args.git.resolveRef('HEAD', fixture.repo.root), baseSha: fixture.args.operation.expectedBase, treeSha: await fixture.args.git.resolveRef('HEAD^{tree}', fixture.repo.root), assembledTreeSha: null, evidenceRefs: [] })
				expect(candidate?.sourceSha).not.toBe(beforeHead)
				expect(candidate?.treeSha).not.toBe(beforeTree)
				expect(await fixture.store.read(candidateSchema, oldCandidate.id)).toEqual(oldCandidate)
				expect(await fixture.store.read(gateSchema, oldEvidence.id)).toEqual(oldEvidence)
				expect((await fixture.store.list(gateSchema)).filter((row) => row.candidateId === candidate?.id)).toEqual([])

				yield 'source-checked'
				reopened = await fixture.reopen()
				yield 'reopened'
				expect(await reopened.read(candidateSchema, candidate!.id)).toEqual(candidate)
				expect(await reopened.read(candidateSchema, oldCandidate.id)).toEqual(oldCandidate)
				expect(await reopened.read(gateSchema, oldEvidence.id)).toEqual(oldEvidence)
				expect((await reopened.list(gateSchema)).filter((row) => row.candidateId === candidate?.id)).toEqual([])
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		})

		stagedExecutionTest('exported runner admits a real child candidate and durably binds its terminal result', ["runner-created", "inputs-prepared", "execution-stopped", "source-checked", "reopened"], async function* () {
			const fixture = await runnerFixture()
			try {
				yield 'runner-created'
				yield 'inputs-prepared'
				const pending = runOwnedExecution(fixture.args)
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				expect(result.execution.outcome).toBe('completed:ready')
				expect(result.verdict).toMatchObject({ verdict: 'ready', commits: 1, notes: 'Committed a candidate source change.' })
				expect(result.source.changedPaths).toContain('README.md')
				expect(result.candidate).toMatchObject({ sourceSha: await fixture.args.git.resolveRef('HEAD', fixture.repo.root), baseSha: fixture.args.operation.expectedBase, evidenceRefs: [] })
				expect(result.resource).toMatchObject({ state: 'released', executionId: result.execution.id, operationId: fixture.args.operation.id })
				const receipts = await fixture.store.readHistory(receiptSchema)
				const admission = receipts.find((receipt) => receipt.kind === 'candidate-admitted' && receipt.payload.candidateId === result.candidate?.id)
				const terminal = receipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === result.execution.id)
				yield 'source-checked'
				const reopened = await fixture.reopen()
				yield 'reopened'
				try {
					expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
					expect(await reopened.read(executionSchema, result.execution.id)).toMatchObject({ outcome: 'completed:ready', operationId: fixture.args.operation.id })
					expect(await reopened.read(resourceSchema, result.resource.id)).toMatchObject({ state: 'released', executionId: result.execution.id })
					const view = await reopened.readOperationView(fixture.args.operation.id)
					expect(view?.candidates).toContainEqual(result.candidate)
					expect(view?.receipts).toContainEqual(admission)
					expect(view?.receipts).toContainEqual(terminal)
					expect(admission).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { candidateId: result.candidate?.id, executionId: result.execution.id, attemptId: result.execution.metadata.attemptId, resourceId: result.resource.id, freshEvidenceRequired: true, evidenceRefs: [] } })
					expect(terminal).toMatchObject({ operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { executionId: result.execution.id, outcome: 'completed:ready', candidateId: result.candidate?.id, freshEvidenceRequired: true } })
					const chunks = await reopened.readOutputChunks(result.execution.id)
					expect(view?.output.filter((chunk) => chunk.executionId === result.execution.id)).toEqual(chunks)
					expect(chunks.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('runner stdout 🙂')
					expect(chunks.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toBe('runner stderr')
				} finally { await reopened.close() }
			} finally { await fixture.close() }
		})

		stagedExecutionTest('late durable control change blocks Candidate admission and preserves committed writer output', ["runner-created", "inputs-prepared", "execution-stopped", "source-checked", "reopened"], async function* () {
			const fixture = await runnerFixture()
			const originalObserve = fixture.args.git.observeSourceState!
			const originalCommitCount = fixture.args.commitCount
			let reopened: WorkflowStore | null = null
			let verdictCommitCountObserved = false
			let committedHead: string | null = null
			let stopReceiptId: string | null = null
			try {
				yield 'runner-created'
				fixture.setMode('candidate')
				fixture.args.commitCount = async (workspacePath) => {
					const count = await originalCommitCount(workspacePath)
					verdictCommitCountObserved = count > 0
					return count
				}
				fixture.args.git.observeSourceState = async (workspacePath, exemptions) => {
					const observation = await originalObserve(workspacePath, exemptions)
					// Inject during Candidate freshness after the real child committed and
					// verdict processing counted its commits, not on an incidental call ordinal.
					if (!stopReceiptId && verdictCommitCountObserved && observation.head !== fixture.args.operation.expectedSource && observation.dirtyPaths.length === 0) {
						committedHead = observation.head
						const controlStore = await fixture.openControlStore()
						try {
							const operation = await controlStore.read(operationSchema, fixture.args.operation.id)
							if (!operation) throw new Error('Candidate control-drift fixture lost its operation.')
							const history = await controlStore.readHistory(receiptSchema)
							expect(history.some((receipt) => receipt.operationId === operation.id && (receipt.kind === 'candidate-admitted' || receipt.kind === 'execution-terminal'))).toBe(false)
							const controlReceipt: ReceiptRecord = {
								id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'operation-control-requested',
								sourceId: operation.expectedSource, baseId: operation.expectedBase,
								payload: { desiredControl: 'stopping' }, createdAt: new Date().toISOString(),
							}
							await controlStore.appendReceiptAndTransition(operationSchema, operation.id, { desiredControl: 'running' }, controlReceipt, (current) => ({ ...current, desiredControl: 'stopping' as const, updatedAt: new Date().toISOString() }))
							stopReceiptId = controlReceipt.id
						} finally { await controlStore.close() }
					}
					return observation
				}
				yield 'inputs-prepared'
				const pending = runOwnedExecution(fixture.args)
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				expect(verdictCommitCountObserved).toBe(true)
				expect(stopReceiptId).not.toBeNull()
				expect(committedHead).not.toBeNull()
				expect(committedHead).not.toBe(fixture.args.operation.expectedSource)
				expect(result.stopRequested).toBe(true)
				expect(result.candidate).toBeNull()
				expect(result.execution.outcome).toBe('interrupted')
				expect(result.resource).toMatchObject({ state: 'held', metadata: { claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true } } })

				yield 'source-checked'
				reopened = await fixture.reopen()
				yield 'reopened'
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ desiredControl: 'stopping' })
				expect(await reopened.read(executionSchema, result.execution.id)).toMatchObject({ operationId: fixture.args.operation.id, outcome: 'interrupted' })
				expect((await reopened.list(candidateSchema)).filter((row) => row.operationId === fixture.args.operation.id)).toEqual([])
				const history = (await reopened.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === fixture.args.operation.id)
				expect(history.some((receipt) => receipt.kind === 'candidate-admitted')).toBe(false)
				expect(history.find((receipt) => receipt.id === stopReceiptId)).toMatchObject({ kind: 'operation-control-requested', payload: { desiredControl: 'stopping' } })
				const terminal = history.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === result.execution.id)
				expect(terminal).toMatchObject({ operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { executionId: result.execution.id, resourceId: result.resource.id, attemptId: fixture.args.attempt.id, outcome: 'interrupted', candidateId: null, stdoutClosed: true, stderrClosed: true } })
				expect(await reopened.read(resourceSchema, result.resource.id)).toMatchObject({ state: 'held', executionId: result.execution.id, metadata: { claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: terminal?.id } } })
				expect(await fixture.args.git.resolveRef('HEAD', fixture.repo.root)).toBe(committedHead)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('candidate source\n')
			} finally {
				fixture.args.git.observeSourceState = originalObserve
				fixture.args.commitCount = originalCommitCount
				if (reopened) await reopened.close()
				await fixture.close()
			}
		})

		test.each([
			{ name: 'late stopping control', field: 'control', value: 'stopping' },
			{ name: 'late stop-relevant status change', field: 'status', value: 'stop-requested' },
			{ name: 'late non-stop binding drift', field: 'metadata', value: 'changed' },
		] as const)('$name is decided from the latest Repo observation inside terminal admission', async ({ field, value }) => {
			const fixture = await runnerFixture()
			fixture.setMode('candidate')
			const inputPath = path.join(fixture.repo.root, 'original-input.fixture')
			await writeFile(inputPath, 'original input bytes\n')
			const excludePath = path.join(fixture.repo.root, '.git', 'info', 'exclude')
			await writeFile(excludePath, `${await readFile(excludePath, 'utf8')}\noriginal-input.fixture\n`)
			const originalInput = await readFile(inputPath)
			const originalWithSession = fixture.store.withSession.bind(fixture.store)
			let sessionCalls = 0
			let interleavingApplied = false
			let reopened: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			fixture.store.withSession = async (callback) => {
				if (++sessionCalls === 2) {
					const controlStore = await fixture.openControlStore()
					try {
						const latest = await controlStore.read(operationSchema, fixture.args.operation.id)
						if (!latest) throw new Error('Terminal interleaving fixture lost its Operation.')
						const receipt: ReceiptRecord = {
							id: randomUUID(), changeId: latest.changeId, operationId: latest.id, kind: 'operation-control-requested',
							sourceId: latest.expectedSource, baseId: latest.expectedBase,
							payload: { interleaving: field, value }, createdAt: new Date().toISOString(),
						}
						const expected = field === 'control' ? { desiredControl: 'running' as const }
							: field === 'status' ? { status: latest.status }
								: { metadata: latest.metadata }
						await controlStore.appendReceiptAndTransition(operationSchema, latest.id, expected, receipt, (current) => field === 'control'
							? { ...current, desiredControl: value as 'stopping', updatedAt: new Date().toISOString() }
							: field === 'status'
								? { ...current, status: value, updatedAt: new Date().toISOString() }
								: { ...current, metadata: { ...current.metadata, lateTerminalDrift: value }, updatedAt: new Date().toISOString() })
						interleavingApplied = true
					} finally { await controlStore.close() }
				}
				return originalWithSession(callback)
			}
			try {
				const result = await runOwnedExecution(fixture.args)
				expect(sessionCalls).toBe(2)
				expect(interleavingApplied).toBe(true)
		expect(result.candidate).toBeNull()
				expect(await fixture.args.git.resolveRef('HEAD', fixture.repo.root)).not.toBe(fixture.args.operation.expectedSource)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('candidate source\n')
				expect(await readFile(inputPath)).toEqual(originalInput)
				reopened = await fixture.reopen()
				const operation = await reopened.read(operationSchema, fixture.args.operation.id)
				const execution = await reopened.read(executionSchema, result.execution.id)
				const resource = await reopened.read(resourceSchema, result.resource.id)
				const candidates = (await reopened.list(candidateSchema)).filter((row) => row.operationId === fixture.args.operation.id)
				const history = (await reopened.readHistory(receiptSchema)).filter((row) => row.operationId === fixture.args.operation.id)
				const terminal = history.find((row) => row.kind === 'execution-terminal' && row.payload.executionId === result.execution.id)
				const output = await reopened.readOutputChunks(result.execution.id)
			const expectedOutcome = field === 'metadata' ? expect.stringMatching(/^execution-admission-hold:/) : 'interrupted'
				expect(operation).toMatchObject({ attemptCount: '1', ...(field === 'control' ? { desiredControl: 'stopping' } : {}), ...(field === 'status' ? { status: 'stop-requested' } : {}), ...(field === 'metadata' ? { metadata: { lateTerminalDrift: 'changed' } } : {}) })
				expect(execution?.outcome).toEqual(expectedOutcome)
				expect(result.execution.outcome).toEqual(execution?.outcome)
					expect(terminal).toMatchObject({ payload: { outcome: execution?.outcome, candidateId: null, candidateSourceKey: null, freshEvidenceRequired: false, stdoutClosed: true, stderrClosed: true } })
				expect(candidates).toEqual([])
				expect(resource).toMatchObject({ state: 'held', executionId: result.execution.id, metadata: { claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true } } })
				expect(result.resource.state).toBe('held')
				expect(result.stopRequested).toBe(field !== 'metadata')
				expect(execution?.metadata).toMatchObject({ candidateId: null, candidateSourceKey: null, freshEvidenceRequired: false })
				expect(output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toContain('runner stdout 🙂')
				expect(output.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toContain('runner stderr')
				expect(await reopened.list(attemptSchema)).toMatchObject([{ id: fixture.args.attempt.id, ordinal: '1' }])
			} finally {
				fixture.store.withSession = originalWithSession
				if (reopened) await reopened.close()
				await fixture.close()
			}
		}, 30_000)

		stagedExecutionTest('writer source advancement after its output snapshot blocks stale Candidate admission', ["runner-created", "inputs-prepared", "execution-stopped"], async function* () {
			const fixture = await runnerFixture()
			fixture.setMode('candidate')
			const originalObserve = fixture.args.git.observeSourceState
			let observations = 0
			fixture.args.git.observeSourceState = async (workspacePath, exemptions) => {
				observations += 1
				if (observations === 3) {
					await writeFile(path.join(workspacePath, 'README.md'), 'later committed source\n')
					await exec('git', ['-C', workspacePath, 'add', 'README.md'])
					await exec('git', ['-C', workspacePath, '-c', 'user.name=Fixture Writer', '-c', 'user.email=fixture@example.test', 'commit', '-q', '-m', 'later source before admission'])
				}
				return originalObserve!(workspacePath, exemptions)
			}
			try {
				yield 'runner-created'
				yield 'inputs-prepared'
				const result = await runOwnedExecution(fixture.args)
				yield 'execution-stopped'
				expect(observations).toBeGreaterThanOrEqual(3)
				expect(result.candidate).toBeNull()
				expect(result.execution.outcome).toMatch(/^candidate-admission-hold:/)
				expect(result.resource.state).toBe('held')
				expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('later committed source\n')
				expect((await fixture.store.list(candidateSchema)).filter((candidate) => candidate.operationId === fixture.args.operation.id)).toEqual([])
				expect((await fixture.store.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'candidate-admitted' && receipt.operationId === fixture.args.operation.id)).toBe(false)
			} finally {
				fixture.args.git.observeSourceState = originalObserve
				await fixture.close()
			}
		})

		stagedExecutionTest('candidate insertion failure rolls back terminal admission and preserves committed work', ["runner-created", "inputs-prepared", "execution-stopped"], async function* () {
			const fixture = await runnerFixture()
			fixture.setMode('candidate')
			const reopened = await fixture.reopen()
			const originalInsert = reopened.insertImmutable.bind(reopened)
			reopened.insertImmutable = async (schema, record) => {
				if (schema === candidateSchema) throw new Error('Candidate Repo insert rejected')
				return originalInsert(schema, record)
			}
			try {
				yield 'runner-created'
				yield 'inputs-prepared'
				await expect(runOwnedExecution({ ...fixture.args, store: reopened })).rejects.toThrow(/terminal\/resource persistence failed/)
				yield 'execution-stopped'
				const history = await reopened.readHistory(receiptSchema)
				expect((await reopened.list(candidateSchema)).filter((row) => row.operationId === fixture.args.operation.id)).toEqual([])
				expect((await reopened.list(executionSchema)).filter((row) => row.operationId === fixture.args.operation.id)).toEqual([])
				expect(history.some((receipt) => receipt.kind === 'execution-terminal' && receipt.operationId === fixture.args.operation.id)).toBe(false)
				expect(history.some((receipt) => receipt.kind === 'execution-writer-unknown' && receipt.operationId === fixture.args.operation.id)).toBe(true)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('candidate source\n')
				const nextArgs = await addOperation({ ...fixture, store: reopened }, fixture.repo.root, 'main', 1)
				await expect(runOwnedExecution({ ...nextArgs, store: reopened })).rejects.toThrow(/held writer resource/i)
				expect((await reopened.read(operationSchema, nextArgs.operation.id))?.attemptCount).toBe('0')
			} finally { await reopened.close(); await fixture.close() }
		})

		stagedExecutionTest('exported runner admits documented unchanged ready outcome without a fabricated commit', ["runner-created", "inputs-prepared", "execution-stopped", "source-checked", "reopened"], async function* () {
			const fixture = await runnerFixture()
			let reopened: WorkflowStore | null = null
			try {
				yield 'runner-created'
				fixture.setMode('no-change')
				const beforeHead = await fixture.args.git.resolveRef('HEAD', fixture.repo.root)
				const beforeTree = await fixture.args.git.resolveRef('HEAD^{tree}', fixture.repo.root)
				yield 'inputs-prepared'
				const pending = runOwnedExecution(fixture.args)
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				expect(result.execution.outcome).toBe('completed:ready')
				expect(result.verdict).toMatchObject({ verdict: 'ready', commits: 0, notes: 'No source change was warranted.' })
				expect(result.source.changedPaths).toEqual([])
				expect(result.resource.state).toBe('released')
				expect(await fixture.args.git.resolveRef('HEAD', fixture.repo.root)).toBe(beforeHead)
				expect(await fixture.args.git.resolveRef('HEAD^{tree}', fixture.repo.root)).toBe(beforeTree)
				expect(result.candidate).toMatchObject({ sourceSha: beforeHead, baseSha: fixture.args.operation.expectedBase, treeSha: beforeTree, evidenceRefs: [] })
				const consumedAttempt = await fixture.store.read(attemptSchema, fixture.args.attempt.id)
				expect(consumedAttempt).toEqual({ ...fixture.args.attempt, consumedAt: expect.any(String) })

				yield 'source-checked'
				reopened = await fixture.reopen()
				yield 'reopened'
				expect(await reopened.read(candidateSchema, result.candidate!.id)).toEqual(result.candidate)
				expect(await reopened.read(executionSchema, result.execution.id)).toMatchObject({ operationId: fixture.args.operation.id, outcome: 'completed:ready', metadata: { candidateId: result.candidate!.id, freshEvidenceRequired: true } })
				expect(await reopened.read(resourceSchema, result.resource.id)).toMatchObject({ state: 'released', executionId: result.execution.id, operationId: fixture.args.operation.id })
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				expect(await reopened.list(attemptSchema)).toEqual([consumedAttempt])
				const receipts = await reopened.readHistory(receiptSchema)
				const admission = receipts.find((receipt) => receipt.kind === 'candidate-admitted' && receipt.payload.candidateId === result.candidate!.id)
				const terminal = receipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === result.execution.id)
				expect(admission).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, sourceId: beforeHead, baseId: fixture.args.operation.expectedBase, payload: { candidateId: result.candidate!.id, executionId: result.execution.id, resourceId: result.resource.id, attemptId: fixture.args.attempt.id, freshEvidenceRequired: true, evidenceRefs: [] } })
				expect(terminal).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, sourceId: beforeHead, baseId: fixture.args.operation.expectedBase, payload: { candidateId: result.candidate!.id, executionId: result.execution.id, resourceId: result.resource.id, attemptId: fixture.args.attempt.id, outcome: 'completed:ready', freshEvidenceRequired: true, stdoutClosed: true, stderrClosed: true } })
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		})

		stagedExecutionTest('missing child result preserves held execution and output after reopen', ["runner-created", "inputs-prepared", "execution-stopped", "source-checked", "reopened"], async function* () {
			const fixture = await runnerFixture()
			let reopened: WorkflowStore | null = null
			try {
				yield 'runner-created'
				fixture.setMode('missing')
				yield 'inputs-prepared'
				const pending = runOwnedExecution(fixture.args)
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				expect(result.execution.outcome).not.toMatch(/^completed:/)
				expect(result.execution.outcome).toMatch(/^failed: exit=0; signal=none; output=missing$/)
				expect(result.verdict).toBeNull()
				expect(result.candidate).toBeNull()
				expect(result.resource.state).toBe('held')
				expect(result.execution.metadata).toMatchObject({ outputStatus: 'missing', outputReason: expect.any(String) })
				await expect(readFile(result.transport.path)).rejects.toMatchObject({ code: 'ENOENT' })

				const consumedAttempt = await fixture.store.read(attemptSchema, fixture.args.attempt.id)
				expect(consumedAttempt).toEqual({ ...fixture.args.attempt, consumedAt: expect.any(String) })
				yield 'source-checked'
				reopened = await fixture.reopen()
				yield 'reopened'
				expect(await reopened.list(attemptSchema)).toEqual([consumedAttempt])
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ changeId: fixture.args.operation.changeId, attemptCount: '1' })
				expect(await reopened.read(executionSchema, result.execution.id)).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, revisionId: fixture.args.operation.revisionId, attempt: '1', outcome: result.execution.outcome, metadata: { attemptId: fixture.args.attempt.id, resourceId: result.resource.id, outputStatus: 'missing', outputReason: expect.any(String), candidateId: null, freshEvidenceRequired: false } })
				expect((await reopened.list(candidateSchema)).filter((candidate) => candidate.operationId === fixture.args.operation.id)).toEqual([])
				const receipts = (await reopened.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === fixture.args.operation.id)
				expect(receipts.some((receipt) => receipt.kind === 'candidate-admitted')).toBe(false)
				const terminal = receipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === result.execution.id)
				expect(terminal).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { executionId: result.execution.id, resourceId: result.resource.id, attemptId: fixture.args.attempt.id, outcome: result.execution.outcome, outputStatus: 'missing', candidateId: null, freshEvidenceRequired: false, stdoutClosed: true, stderrClosed: true } })
				expect(await reopened.read(resourceSchema, result.resource.id)).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, state: 'held', executionId: result.execution.id, metadata: { claim: { attemptId: fixture.args.attempt.id, executionId: result.execution.id, checkpointId: terminal?.id, phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: terminal?.id } } })
				const chunks = await reopened.readOutputChunks(result.execution.id)
				expect(chunks.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('runner stdout 🙂')
				expect(chunks.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toBe('runner stderr')
				await expect(readFile(result.transport.path)).rejects.toMatchObject({ code: 'ENOENT' })
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		})

		stagedExecutionTest('malformed child result preserves invalid bytes, held execution and output after reopen', ["runner-created", "inputs-prepared", "execution-stopped", "source-checked", "reopened"], async function* () {
			const fixture = await runnerFixture()
			let reopened: WorkflowStore | null = null
			try {
				yield 'runner-created'
				fixture.setMode('malformed')
				yield 'inputs-prepared'
				const pending = runOwnedExecution(fixture.args)
				fixture.trackRun(pending)
				const result = await pending
				yield 'execution-stopped'
				expect(result.execution.outcome).not.toMatch(/^completed:/)
				expect(result.execution.outcome).toMatch(/^failed: exit=0; signal=none; output=malformed$/)
				expect(result.verdict).toBeNull()
				expect(result.candidate).toBeNull()
				expect(result.resource.state).toBe('held')
				expect(result.execution.metadata).toMatchObject({ outputStatus: 'malformed', outputReason: expect.any(String) })
				expect(await readFile(result.transport.path, 'utf8')).toBe('{bad json')

				const consumedAttempt = await fixture.store.read(attemptSchema, fixture.args.attempt.id)
				expect(consumedAttempt).toEqual({ ...fixture.args.attempt, consumedAt: expect.any(String) })
				yield 'source-checked'
				reopened = await fixture.reopen()
				yield 'reopened'
				expect(await reopened.list(attemptSchema)).toEqual([consumedAttempt])
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ changeId: fixture.args.operation.changeId, attemptCount: '1' })
				expect(await reopened.read(executionSchema, result.execution.id)).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, revisionId: fixture.args.operation.revisionId, attempt: '1', outcome: result.execution.outcome, metadata: { attemptId: fixture.args.attempt.id, resourceId: result.resource.id, outputStatus: 'malformed', outputReason: expect.any(String), candidateId: null, freshEvidenceRequired: false } })
				expect((await reopened.list(candidateSchema)).filter((candidate) => candidate.operationId === fixture.args.operation.id)).toEqual([])
				const receipts = (await reopened.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === fixture.args.operation.id)
				expect(receipts.some((receipt) => receipt.kind === 'candidate-admitted')).toBe(false)
				const terminal = receipts.find((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === result.execution.id)
				expect(terminal).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, payload: { executionId: result.execution.id, resourceId: result.resource.id, attemptId: fixture.args.attempt.id, outcome: result.execution.outcome, outputStatus: 'malformed', candidateId: null, freshEvidenceRequired: false, stdoutClosed: true, stderrClosed: true } })
				expect(await reopened.read(resourceSchema, result.resource.id)).toMatchObject({ changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, state: 'held', executionId: result.execution.id, metadata: { claim: { attemptId: fixture.args.attempt.id, executionId: result.execution.id, checkpointId: terminal?.id, phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: terminal?.id } } })
				const chunks = await reopened.readOutputChunks(result.execution.id)
				expect(chunks.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('runner stdout 🙂')
				expect(chunks.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toBe('runner stderr')
				expect(await readFile(result.transport.path, 'utf8')).toBe('{bad json')
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		})

		for (const [mode, expectedStatus] of [
			['wrong-binding', 'stale'], ['wrong-source', 'stale'], ['wrong-verdict-type', 'malformed'],
			['wrong-operation', 'stale'], ['wrong-revision', 'stale'], ['wrong-base', 'stale'], ['nonzero', 'ready'], ['dirty', 'ready'], ['stale', 'stale'],
		] as const) stagedExecutionTest(`exported runner holds resource after ${mode} result/source admission failure`, ['runner-created', 'execution-stopped'], async function* () {
			const fixture = await runnerFixture()
			fixture.setMode(mode)
			try {
				yield 'runner-created'
				const result = await runOwnedExecution(fixture.args)
				yield 'execution-stopped'
				expect(result.execution.outcome).not.toMatch(/^completed:/)
				expect(result.resource.state).toBe('held')
				expect(result.verdict === null).toBe(mode !== 'dirty')
				expect(result.execution.metadata.outputStatus).toBe(expectedStatus)
				if (expectedStatus === 'ready') expect(result.execution.metadata.outputReason).toBeNull()
				else expect(result.execution.metadata.outputReason).toEqual(expect.any(String))
				expect(await fixture.store.read(executionSchema, result.execution.id)).toMatchObject({ outcome: result.execution.outcome })
				expect(await fixture.store.read(resourceSchema, result.resource.id)).toMatchObject({ state: 'held', executionId: result.execution.id })
				expect((await fixture.store.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === result.execution.id)).toBe(true)
				const readme = await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')
				if (mode === 'dirty') {
					expect(readme).toBe('uncommitted writer data\n')
					expect(result.verdict).not.toBeNull()
					expect(result.source.writerCandidate).toBe(false)
				}
				if (mode === 'stale') expect(await readFile(result.transport.path, 'utf8')).toBe('manual replacement')
			} finally { await fixture.close() }
		})

		test('terminal execution persistence rejection stores a correlated unknown checkpoint and preserves Attempt/log/workspace', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('dirty')
			await writeFile(path.join(fixture.repo.root, 'manual.sentinel'), 'untracked terminal failure sentinel\n')
			const sentinel = await readFile(path.join(fixture.repo.root, 'manual.sentinel'))
			const insert = fixture.store.insertImmutable.bind(fixture.store)
			let failures = 0
			fixture.store.insertImmutable = async (schema, record) => { if (schema === executionSchema) { failures += 1; throw new Error('terminal execution insert rejected') }; return insert(schema, record) }
			let reopened: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			try {
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/terminal\/resource persistence failed/)
				expect(failures).toBe(1)
				reopened = await fixture.reopen()
				const attempts = await reopened.list(attemptSchema), attempt = attempts[0], resource = (await reopened.list(resourceSchema))[0], claim = readWriterClaim(resource)!
				const history = await reopened.readHistory(receiptSchema), chunks = await reopened.readOutputChunks(claim.executionId!)
				expect(await reopened.read(executionSchema, claim.executionId!)).toBeNull()
				expect(history.some((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === claim.executionId)).toBe(false)
				expect(resource).toMatchObject({ state: 'held', executionId: claim.executionId })
				expect(claim).toMatchObject({ phase: 'unknown', checkpointId: expect.any(String), stopReceiptId: null, originalExitObserved: true, stdoutClosed: true, stderrClosed: true })
				const checkpoint = history.find((receipt) => receipt.id === claim.checkpointId)!
				expect(checkpoint).toMatchObject({ id: claim.checkpointId, kind: 'execution-writer-unknown', payload: { executionId: claim.executionId, resourceId: resource.id, claim: { phase: 'unknown', checkpointId: claim.checkpointId } } })
				const unknownBinding = { resourceId: resource.id, executionId: claim.executionId!, checkpointId: claim.checkpointId!, changeId: fixture.args.operation.changeId, operationId: fixture.args.operation.id, sourceId: fixture.args.operation.expectedSource, baseId: fixture.args.operation.expectedBase, revisionId: claim.revisionId, invocationId: claim.invocationId, attemptId: fixture.args.attempt.id, workspacePath: fixture.args.workspacePath, destinationKey: fixture.args.destinationKey }
				expect(isExactUnknownWriterCheckpoint(checkpoint, unknownBinding)).toBe(true)
				const mismatchedCheckpoints = [
					{ ...checkpoint!, sourceId: 'wrong-source' },
					{ ...checkpoint!, baseId: 'wrong-base' },
					{ ...checkpoint!, id: 'wrong-checkpoint' },
					{ ...checkpoint!, payload: { ...checkpoint!.payload, resourceId: 'wrong-resource' } },
					{ ...checkpoint!, payload: { ...checkpoint!.payload, executionId: 'wrong-execution' } },
					{ ...checkpoint!, payload: { ...checkpoint!.payload, destinationKey: 'wrong-destination' } },
				]
				expect(mismatchedCheckpoints.every((receipt) => !isExactUnknownWriterCheckpoint(receipt, unknownBinding))).toBe(true)
				expect(attempt).toMatchObject({ id: fixture.args.attempt.id, ordinal: '1' })
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				expect(chunks.map((chunk) => chunk.payload).join('')).toContain('runner stdout 🙂')
				expect(chunks.map((chunk) => chunk.payload).join('')).toContain('runner stderr')
				const trackedBytes = await readFile(path.join(fixture.repo.root, 'README.md'))
				expect(trackedBytes.toString('utf8')).toBe('uncommitted writer data\n')
				expect(await readFile(path.join(fixture.repo.root, 'manual.sentinel'))).toEqual(sentinel)
				let launches = 0
				await expect(continueOwnedExecution({ ...fixture.args, store: reopened, attempt, resourceId: resource.id, executionId: claim.executionId!, checkpointId: claim.checkpointId!, resolveSelection: async () => { launches += 1; return fixture.args.resolveSelection() } })).rejects.toThrow()
				expect(launches).toBe(0)
				expect(await reopened.list(attemptSchema)).toEqual(attempts)
				const { confirmWriterStopped } = await import('./ownership.ts')
				const confirmationArgs = { store: reopened, resourceId: resource.id, executionId: claim.executionId!, checkpointId: claim.checkpointId!, confirmedBy: 'operator@example.test', evidence: 'Real child exited and closed both streams before terminal insert rejection; reopened Repo checkpoint is exact.' }
				await confirmWriterStopped(confirmationArgs)
				const confirmed = await reopened.read(resourceSchema, resource.id)
				const confirmedClaim = readWriterClaim(confirmed!)!
				expect(confirmed).toMatchObject({ state: 'held', metadata: { claim: { phase: 'stopped', humanStoppedConfirmed: true, checkpointId: claim.checkpointId, humanConfirmationReceiptId: expect.any(String) } } })
				const confirmedHistory = await reopened.readHistory(receiptSchema)
				expect(confirmedHistory.find((receipt) => receipt.id === confirmedClaim.humanConfirmationReceiptId)).toMatchObject({ kind: 'human-stopped-writer-confirmed', payload: { resourceId: resource.id, executionId: claim.executionId, checkpointId: claim.checkpointId, invocationId: claim.invocationId, revisionId: claim.revisionId, attemptId: attempt.id, workspacePath: fixture.args.workspacePath, destinationKey: fixture.args.destinationKey } })
				const continued = await continueOwnedExecution({ ...fixture.args, store: reopened, attempt, resourceId: resource.id, executionId: claim.executionId!, checkpointId: claim.checkpointId! })
				const afterContinuation = await reopened.read(resourceSchema, resource.id)
				expect(continued.resource.id).toBe(resource.id)
				expect(continued.execution.id).not.toBe(claim.executionId)
				expect(afterContinuation).toMatchObject({ state: 'held', executionId: continued.execution.id })
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
				expect(await reopened.list(attemptSchema)).toEqual(attempts)
				expect(await reopened.readOutputChunks(claim.executionId!)).toEqual(chunks)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'))).toEqual(trackedBytes)
				expect(await readFile(path.join(fixture.repo.root, 'manual.sentinel'))).toEqual(sentinel)
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		}, 30_000)

		test('outer terminal transaction rejection rolls back held admission and cannot return captured values', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('dirty')
			const admissionCallbacks = { count: 0 }
			const admissionSession = fixture.store.withSession.bind(fixture.store)
			fixture.store.withSession = async (callback) => {
				if (++admissionCallbacks.count !== 2) return admissionSession(callback)
				return admissionSession(async (session) => {
					const value = await callback(session)
					throw new Error(`terminal transaction rejected before commit (${value === undefined ? 'undefined' : 'returned-value'})`)
				})
			}
			let reopened: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			try {
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/terminal\/resource persistence failed/)
				reopened = await fixture.reopen()
				const resource = (await reopened.list(resourceSchema)).find((row) => row.operationId === fixture.args.operation.id)
				expect(resource).toMatchObject({ state: 'held', metadata: { claim: { phase: 'unknown' } } })
				expect(await reopened.list(executionSchema)).toEqual([])
				expect((await reopened.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'execution-terminal' && receipt.operationId === fixture.args.operation.id)).toBe(false)
				expect((await reopened.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'execution-writer-unknown' && receipt.operationId === fixture.args.operation.id)).toBe(true)
				expect(await reopened.readOutputChunks(resource?.executionId ?? '')).toHaveLength(2)
				expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('uncommitted writer data\n')
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		}, 30_000)

		test('failed unknown-hold transition preserves last durable active claim and blocks replacement dispatch', async () => {
			const fixture = await runnerFixture()
			fixture.setMode('dirty')
			await writeFile(path.join(fixture.repo.root, 'manual.sentinel'), 'untracked hold failure sentinel\n')
			const sentinel = await readFile(path.join(fixture.repo.root, 'manual.sentinel'))
			const insert = fixture.store.insertImmutable.bind(fixture.store), transition = fixture.store.appendReceiptAndTransition.bind(fixture.store)
			let failures = 0, resourceId = ''
			fixture.store.insertImmutable = async (schema, record) => { if (schema === executionSchema) { failures += 1; throw new Error('terminal execution insert rejected') }; return insert(schema, record) }
			const resolve = fixture.args.resolveSelection
			fixture.args.resolveSelection = async () => { const selection = await resolve(); return { ...selection, launch: async (launchArgs) => { const handle = await selection.launch(launchArgs); resourceId = (await fixture.store.list(resourceSchema))[0].id; fixture.store.appendReceiptAndTransition = async (schema, id, expected, receipt, admit) => { if (schema === resourceSchema && id === resourceId && (receipt as ReceiptRecord).kind === 'execution-writer-unknown') throw new Error('unknown hold transition rejected'); return transition(schema, id, expected, receipt, admit) }; return handle } } }
			let reopened: Awaited<ReturnType<typeof WorkflowStore.open>> | null = null
			try {
				await expect(runOwnedExecution(fixture.args)).rejects.toThrow(/terminal\/resource persistence failed/)
				expect(failures).toBe(1)
				reopened = await fixture.reopen()
				const active = await reopened.read(resourceSchema, resourceId)
				expect(active).not.toBeNull()
				const attempts = await reopened.list(attemptSchema), chunks = await reopened.readOutputChunks(active!.executionId!)
				expect(active).toMatchObject({ state: 'active', metadata: { claim: { phase: 'running', originalExitObserved: false, stdoutClosed: false, stderrClosed: false } } })
				const activeExecutionId = active!.executionId!
				expect(await reopened.read(executionSchema, activeExecutionId)).toBeNull()
				expect((await reopened.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.executionId === activeExecutionId)).toBe(false)
				expect(await reopened.read(operationSchema, fixture.args.operation.id)).toMatchObject({ attemptCount: '1' })
			expect(chunks.map((chunk) => chunk.payload).join('')).toContain('runner stdout 🙂')
			expect(chunks.map((chunk) => chunk.payload).join('')).toContain('runner stderr')
			expect(await readFile(path.join(fixture.repo.root, 'README.md'), 'utf8')).toBe('uncommitted writer data\n')
			expect(await readFile(path.join(fixture.repo.root, 'manual.sentinel'))).toEqual(sentinel)
				let launches = 0
				const replacement = { ...fixture.args, store: reopened, resolveSelection: async () => { launches += 1; return fixture.args.resolveSelection() } }
				await expect(runOwnedExecution(replacement)).rejects.toThrow()
				expect(launches).toBe(0)
				const held = await reopened.read(resourceSchema, resourceId)
				expect(held).not.toBeNull()
				const claim = readWriterClaim(held!)!
				expect(held!.state).toBe('held')
				expect(claim.phase).toBe('unknown')
				await expect(continueOwnedExecution({ ...replacement, attempt: attempts[0], resourceId, executionId: claim.executionId!, checkpointId: claim.checkpointId! })).rejects.toThrow()
				expect(launches).toBe(0)
				expect(await reopened.list(attemptSchema)).toEqual(attempts)
				expect(await reopened.readOutputChunks(activeExecutionId)).toEqual(chunks)
			} finally { if (reopened) await reopened.close(); await fixture.close() }
		}, 30_000)

	stagedExecutionTest('exported runner keeps held resource and durable output-failure evidence when Repo append rejects', ["runner-created", "inputs-prepared", "execution-stopped"], async function* () {
			const fixture = await runnerFixture()
			let writes = 0
			fixture.args.store.appendOutputChunk = async () => {
				writes += 1
				throw new Error('Repo append unavailable')
			}
			try {
				yield 'runner-created'
				yield 'inputs-prepared'
				const result = await runOwnedExecution(fixture.args)
				yield 'execution-stopped'
				expect(result.execution.outcome).toMatch(/^output-flush-failed: Repo append unavailable/)
				expect(result.execution.metadata.outputFailure).toMatch(/Repo append unavailable/)
				expect(result.resource.state).toBe('held')
				expect(result.verdict).toBeNull()
				expect(writes).toBeGreaterThan(0)
				expect((await fixture.store.readHistory(receiptSchema)).some((receipt) => receipt.kind === 'execution-terminal' && receipt.payload.outcome === result.execution.outcome)).toBe(true)
			} finally { await fixture.close() }
		})

		test('flushes both Repo destinations only after queued writable writes finish', async () => {
			const writes: string[] = []
			let releaseAppend: (() => void) | undefined
			const router = new RepoOutputRouter(async (stream, sequence, payload) => {
				writes.push(`${stream}:${sequence}:${payload}`)
				if (payload === 'queued') await new Promise<void>((resolve) => { releaseAppend = resolve })
			})
			const bridge = createHarnessOutputBridge(router)
			bridge.write('queued')
			bridge.channel('stderr').write('err')
			let finished = false
			const pendingFinish = bridge.finish().then(() => { finished = true })
			await new Promise((resolve) => setImmediate(resolve))
			expect(finished).toBe(false)
			releaseAppend?.()
			await pendingFinish
			expect(writes).toEqual(['stdout:1:queued', 'stderr:1:err'])
		})

		test('keeps failed Repo appends observable and retains the pending bytes', async () => {
			const appendError = new Error('Repo append unavailable')
			let appendStarted = false
			const router = new RepoOutputRouter(async (_stream, _sequence, payload) => {
				appendStarted = payload === 'preserve'
				throw appendError
			})
			await router.write('stdout', 'preserve')
			await expect(router.close()).rejects.toThrow(/Repo append unavailable/)
			expect(appendStarted).toBe(true)
			await expect(router.stdout.write('later')).rejects.toBe(appendError)
		})

		test('captures real Node child stdout/stderr, closes streams, and flushes UTF-8 Repo chunks', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-exec-process-'))
			try {
				const store = await WorkflowStore.open({ filePath: path.join(root, 'workflow.json'), projectRoot: root, projectId: 'exec-test', initialize: true })
				const executionId = randomUUID()
				const chunks: Array<{ stream: string; sequence: string; payload: string }> = []
				const router = new RepoOutputRouter(async (stream, sequence, payload) => {
					chunks.push({ stream, sequence, payload })
					await store.appendOutputChunk({ id: randomUUID(), changeId: '1', executionId, stream, sequence, payload, encodedBytes: Buffer.byteLength(payload), createdAt: new Date().toISOString() })
				})
				const repo = await setupTestRepo({ prefix: 'trowel-exec-child-' })
				try {
					const child = spawnHarness(process.execPath, ['-e', "process.stdout.write(Buffer.from([0xf0,0x9f])); process.stderr.write('problem'); setTimeout(()=>process.stdout.write(Buffer.from([0x99,0x82])), 10)"], { cwd: repo.root, stdio: ['pipe', 'pipe', 'pipe'] })
					const bridge = createHarnessOutputBridge(router)
					child.stdout?.pipe(bridge.channel('stdout'), { end: false })
					child.stderr?.pipe(bridge.channel('stderr'), { end: false })
					const [exitCode, closed] = await Promise.all([waitForChildExit(child), waitForChildClose(child)])
					await Promise.all([streamClosed(child.stdout), streamClosed(child.stderr)])
					await bridge.finish()
					expect(exitCode).toBe(0)
					expect(closed.code).toBe(0)
					expect(chunks.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('🙂')
					expect(chunks.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toBe('problem')
					expect((await store.readOutputChunks(executionId)).length).toBeGreaterThan(0)
				} finally { await repo.cleanup() }
				await store.close()
			} finally { await rm(root, { recursive: true, force: true }) }
		})

		test('captures a fast real Node child burst on both Repo routes without loss', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-exec-burst-'))
			try {
				const store = await WorkflowStore.open({ filePath: path.join(root, 'workflow.json'), projectRoot: root, projectId: 'exec-burst', initialize: true })
				const executionId = randomUUID()
				const repo = await setupTestRepo({ prefix: 'trowel-exec-burst-child-' })
				try {
					const child = spawnHarness(process.execPath, ['-e', "process.stdout.write('🙂'.repeat(40000)); process.stderr.write('e'.repeat(90000))"], { cwd: repo.root, stdio: ['pipe', 'pipe', 'pipe'] })
					const bridge = createHarnessOutputBridge(new RepoOutputRouter(async (stream, sequence, payload) => {
						await store.appendOutputChunk({ id: randomUUID(), changeId: '1', executionId, stream, sequence, payload, encodedBytes: Buffer.byteLength(payload), createdAt: new Date().toISOString() })
					}))
					child.stdout?.pipe(bridge.channel('stdout'), { end: false })
					child.stderr?.pipe(bridge.channel('stderr'), { end: false })
					await waitForChildExit(child)
					await waitForChildClose(child)
					await Promise.all([streamClosed(child.stdout), streamClosed(child.stderr)])
					await bridge.finish()
					const chunks = await store.readOutputChunks(executionId)
					expect(chunks.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('🙂'.repeat(40000))
					expect(chunks.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toBe('e'.repeat(90000))
					expect(chunks.every((chunk) => chunk.encodedBytes <= 64 * 1024)).toBe(true)
				} finally { await repo.cleanup(); await store.close() }
			} finally { await rm(root, { recursive: true, force: true }) }
		})

		test('persists real temp-Git source observations and records ignored artifact changes separately', async () => {
			const repo = await setupTestRepo({ prefix: 'trowel-exec-source-' })
			try {
				const git = createRepoGit(repo.root)
				const before = await git.observeSourceState!(repo.root)
				await writeFile(path.join(repo.root, '.gitignore'), 'verification-artifacts/\nnode_modules/\n')
				await mkdir(path.join(repo.root, 'verification-artifacts'), { recursive: true })
				await writeFile(path.join(repo.root, 'verification-artifacts', 'note.txt'), 'one')
				await mkdir(path.join(repo.root, 'node_modules'), { recursive: true })
				await writeFile(path.join(repo.root, 'node_modules', 'artifact'), 'one')
				await writeFile(path.join(repo.root, 'README.md'), 'manual source\n')
				const after = await git.observeSourceState!(repo.root)
				const comparison = compareSourceObservations(before, after, 'readonly')
				expect(comparison.changedPaths).toContain('README.md')
				expect(comparison.ignoredChangedPaths).toContain('verification-artifacts/note.txt')
				expect(comparison.ignoredChangedPaths).not.toContain('node_modules/artifact')
				expect(comparison.readOnlyAdmissible).toBe(false)
			} finally { await repo.cleanup() }
		})
	})
}
