import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, mkdir, open, readFile, realpath, unlink } from 'node:fs/promises'
import path from 'node:path'
import { Writable } from 'node:stream'
import { StringDecoder } from 'node:string_decoder'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import { loadConfig, pathForProject, resolveStoragePath } from '../config/config.ts'
import { parseConfigJson } from '../config/schema.ts'
import { registerOutputFlusher, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import type { HarnessSpawnHandle } from '../harnesses/types.ts'
import {
	attemptPipe,
	attemptSchema,
	candidateSchema,
	changeSchema,
	executionSchema,
	failureEpisodeSchema,
	gateSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	type AttemptRecord,
	type CandidateRecord,
	type ChangeRecord,
	type ExecutionRecord,
	type OperationRecord,
	type ReceiptRecord,
	type ResourceRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import {
	createRepoGit,
	type GitOps,
	type SourceStateObservation,
	type SourceTransportExemption,
} from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'
import { slug } from '../utils/slug.ts'
import { observeCurrentAssessmentSource, type AssessmentHostLaunch } from './assessment.ts'
import {
	compareSourceObservations,
	observeCandidateSourceFreshness,
	type SourceActor,
	type SourceComparison,
} from './candidate-source.ts'
import {
	executionTransportOutputPipe,
	producerTransportExemptions,
	readStoppedAttemptContinuation,
	readProducerTransport,
	readProducerTransportChain,
	type CanonicalProducerTransport,
} from './execution-transports.ts'
import { assertGateCommandHistory } from './gate-command-history.ts'
import { runLocalEffect } from './local-effects.ts'
import type { readNeverLaunchedCessation, InvocationContext, WriterClaim } from './ownership.ts'
import {
	assertStopAcknowledged,
	holdUnacknowledgedClaims,
	isExactHumanConfirmationReceipt,
	isExactUnknownWriterCheckpoint,
	newWriterClaim,
	readNeverLaunchedCessationProof,
	readPhysicalTransport,
	readWriterClaim,
	withInvocationClaim,
} from './ownership.ts'
import { readHistoricalFailedGate, readRecoveryReservation } from './recovery.ts'
import { isCurrentOperationRevision } from './revisions.ts'
import { parseExecutionReport, parseWorkflowReport, type ImplementationReport, type TurnOut } from './verdict.ts'
import {
	ensureWorktree,
	explicitEmptyInputSnapshot,
	observeAppliedInputContents,
	parseInputApplicationSnapshot,
	type AppliedInputObservation,
	type InputApplicationSnapshot,
} from './worktrees.ts'

export type OutputChannel = 'stdout' | 'stderr'
export type OwnedTransportReceipt = {
	executionId: string
	path: string
	identity: { dev: number; ino: number }
	initialSha256: string
	finalSha256?: string
}
type ExecutionTransportValue = {
	schema: 'trowel.execution-output.v1'
	executionId: string
	operationId: string
	revisionId: string
	sourceId: string | null
	baseId: string | null
	verdict: string
	notes?: string
	explanation?: string
}
type TransportReadResult =
	| { status: 'ready'; output: ExecutionTransportValue; sha256: string }
	| { status: 'missing' | 'malformed' | 'stale'; reason: string }
type OutputAppender = (stream: OutputChannel, sequence: string, text: string) => Promise<void>

export type ExecutionLaunchSelection = {
	harness: { name: string; model: string | null; profile?: string | null }
	instructions: string
	contextSnapshot: Record<string, unknown>
	configIdentity: string
	configuredInputSelection?: string[]
	beforeLaunch?: () => Promise<void>
	beforeRetainedLaunch?: (launch: AssessmentHostLaunch) => Promise<void>
	launch: (args: {
		outputPath: string
		writeOutput: (stream: OutputChannel, chunk: Buffer | string) => Promise<void>
	}) => Promise<HarnessSpawnHandle>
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
			throw new Error(
				`Owning project root '${suppliedOwnerRoot}' does not match Repo project root '${projectRoot}'.`,
			)
	}

	const workspacePath = await realpath(args.workspacePath)
	if (path.resolve(args.workspacePath) !== workspacePath)
		throw new Error(
			`Execution workspace path '${args.workspacePath}' is not its registered physical path '${workspacePath}'.`,
		)
	const worktrees = await createRepoGit(projectRoot).worktreeList()
	const registered = await Promise.all(
		worktrees.map(async (worktree) => ({ ...worktree, physicalPath: await realpath(worktree.path) })),
	)
	const actual = registered.find((worktree) => worktree.physicalPath === workspacePath)
	if (!actual)
		throw new Error(
			`Execution workspace '${workspacePath}' is not registered in the owning Repo's Git worktree list.`,
		)
	if (!actual.branch)
		throw new Error(`Execution workspace '${workspacePath}' is detached; a registered branch is required.`)
	if (args.sourceRef !== `refs/heads/${actual.branch}`)
		throw new Error(
			`Execution workspace registered branch 'refs/heads/${actual.branch}' does not match operation source ref '${args.sourceRef}'.`,
		)
	const binding: ExecutionWorkspaceBinding = Object.freeze({
		projectRoot,
		projectId: identity.projectId,
		storeFilePath,
		workspacePath,
		branch: actual.branch,
	})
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

export function executionWorkspaceBindingsEqual(
	left: ExecutionWorkspaceBinding,
	right: ExecutionWorkspaceBinding,
): boolean {
	return (
		left.projectRoot === right.projectRoot &&
		left.projectId === right.projectId &&
		left.storeFilePath === right.storeFilePath &&
		left.workspacePath === right.workspacePath &&
		left.branch === right.branch
	)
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
	const transportValid =
		typeof observedTransport === 'object' &&
		observedTransport !== null &&
		'path' in observedTransport &&
		observedTransport.path === args.transportPath &&
		'identity' in observedTransport &&
		typeof observedTransport.identity === 'object' &&
		observedTransport.identity !== null &&
		'dev' in observedTransport.identity &&
		observedTransport.identity.dev === args.transportIdentity.dev &&
		'ino' in observedTransport.identity &&
		observedTransport.identity.ino === args.transportIdentity.ino
	const currentOperation = args.operation
	const currentChange = args.change
	const currentAttempt = args.attempt
	const currentResource = args.resource
	const currentClaim = args.claim
	return Boolean(
		currentOperation &&
		currentOperation.id === args.expectedOperation.id &&
		currentOperation.changeId === args.expectedOperation.changeId &&
		currentOperation.revisionId === args.expectedOperation.revisionId &&
		currentOperation.expectedVersion === args.expectedOperation.expectedVersion &&
		currentOperation.sourceRef === args.expectedOperation.sourceRef &&
		currentOperation.expectedSource === args.expectedOperation.expectedSource &&
		currentOperation.expectedBase === args.expectedOperation.expectedBase &&
		currentOperation.desiredControl === 'running' &&
		currentOperation.status === args.expectedOperation.status &&
		currentOperation.attemptCount === args.expectedAttemptOrdinal &&
		currentOperation.kind === args.expectedOperation.kind &&
		JSON.stringify(currentOperation.sliceIds) === JSON.stringify(args.expectedOperation.sliceIds) &&
		JSON.stringify(currentOperation.metadata) === JSON.stringify(args.expectedOperation.metadata) &&
		BigInt(currentOperation.attemptCount) >= BigInt(args.expectedAttemptOrdinal) &&
		currentChange?.id === args.expectedOperation.changeId &&
		args.currentRevisionAdmitted &&
		currentChange.closedAt === null &&
		currentAttempt?.id === args.expectedAttempt.id &&
		currentAttempt.operationId === args.expectedOperation.id &&
		currentAttempt.changeId === args.expectedOperation.changeId &&
		currentAttempt.ordinal === args.expectedAttemptOrdinal &&
		currentAttempt.consumedAt === args.expectedAttempt.consumedAt &&
		currentAttempt.budget === args.expectedAttempt.budget &&
		currentAttempt.recoveryEpisodeId === args.expectedAttempt.recoveryEpisodeId &&
		currentAttempt.reworkEpisodeId === args.expectedAttempt.reworkEpisodeId &&
		currentAttempt.grantId === args.expectedAttempt.grantId &&
		currentResource?.id === args.expectedResourceId &&
		currentResource.state === 'active' &&
		currentResource.operationId === args.expectedOperation.id &&
		currentResource.changeId === args.expectedOperation.changeId &&
		currentResource.executionId === args.expectedExecutionId &&
		currentResource.ownerInvocationId === args.expectedInvocationId &&
		currentResource.path === args.workspaceBinding.workspacePath &&
		currentResource.branch === args.workspaceBinding.branch &&
		currentResource.metadata.destinationKey === args.expectedDestinationKey &&
		JSON.stringify(currentResource.inventory) === JSON.stringify(args.appliedInventory) &&
		currentResource.metadata.inputApplicationKey === args.inputApplicationKey &&
		persistedWorkspaceBindingMatches(currentResource.metadata.workspaceBinding, args.workspaceBinding) &&
		transportValid &&
		currentClaim?.resourceId === args.expectedResourceId &&
		currentClaim.operationId === args.expectedOperation.id &&
		currentClaim.executionId === args.expectedExecutionId &&
		currentClaim.invocationId === args.expectedInvocationId &&
		currentClaim.attemptId === args.expectedAttempt.id &&
		currentClaim.revisionId === args.expectedOperation.revisionId &&
		currentClaim.phase === 'running',
	)
}

export type RetainedCandidateEntry = {
	kind: 'retained-candidate'
	candidateId: string
	producerExecutionId: string
	producerResourceId: string
	producerTerminalReceiptId: string
	candidateReceiptId: string
	planId: string
	assessmentId: string
	assessmentReceiptId: string
	findingId?: string
}
export type ExecutionContinuation =
	{ kind: 'new' } | { kind: 'continue'; resourceId: string; executionId: string; checkpointId: string }

export type OwnedExecutionArgs = {
	store: WorkflowStore
	git: GitOps
	operation: OperationRecord
	attempt: AttemptRecord
	continuation?: ExecutionContinuation
	retainedCandidate?: RetainedCandidateEntry
	workspacePath: string
	inputApplicationReceiptId?: string
	/** Exact consumed allowance for a fresh integrated-repair workspace. */
	recoveryPlanId?: string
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
	/** Fault/observation boundary after physical stop, before terminal Repo admission. */
	beforeTerminalAdmission?: () => Promise<void>
}

export type OwnedExecutionResult = {
	execution: ExecutionRecord
	resource: ResourceRecord
	verdict: TurnOut | null
	source: SourceComparison
	stopRequested: boolean
	transport: OwnedTransportReceipt
	candidate: CandidateRecord | null
}

const executionOutputPipe = executionTransportOutputPipe

export async function continueOwnedExecution(
	args: Omit<OwnedExecutionArgs, 'continuation'> & { resourceId: string; executionId: string; checkpointId: string },
): Promise<OwnedExecutionResult> {
	const { resourceId, executionId, checkpointId, ...executionArgs } = args
	assertRequestedAttemptOwner(executionArgs)
	// A refusing preflight must not commit even a read-only adapter session.
	return withExecutionStopIntent((stopFlag) =>
		withGitReadController(async () => {
			const selected = await readContinuationAdmission({
				...executionArgs,
				continuation: { kind: 'continue', resourceId, executionId, checkpointId },
			})
			return withInvocationClaim(executionArgs.store, async (invocation) =>
				executeWithinClaim(
					{ ...executionArgs, continuation: { kind: 'continue', resourceId, executionId, checkpointId } },
					invocation,
					stopFlag,
					selected,
				),
			)
		}),
	)
}

export async function runOwnedExecution(args: OwnedExecutionArgs): Promise<OwnedExecutionResult> {
	assertRequestedAttemptOwner(args)
	return withExecutionStopIntent((stopFlag) =>
		withGitReadController(async () => {
			if (args.retainedCandidate) await assertOwningExecutionConfig(args.store)
			const selected = args.continuation?.kind === 'continue' ? await readContinuationAdmission(args) : undefined
			return withInvocationClaim(args.store, async (invocation) =>
				executeWithinClaim(args, invocation, stopFlag, selected),
			)
		}),
	)
}

function assertRequestedAttemptOwner(args: OwnedExecutionArgs): void {
	if (args.attempt.changeId !== args.operation.changeId || args.attempt.operationId !== args.operation.id)
		throw new Error(
			'Requested Attempt changeId/operationId differs literally from the admitted Operation; no reservation authorized.',
		)
}

/** Physical owner + literal selected target only; never opens/discovers another store. */
export async function assertOwningExecutionConfig(
	store: WorkflowStore,
	owningProjectRoot = store.identity.projectRoot,
) {
	const projectRoot = await realpath(store.identity.projectRoot)
	if (owningProjectRoot !== projectRoot)
		throw new Error('Supplied owning-project root differs from the selected Repo physical owner.')
	const resolution = await loadConfig(projectRoot)
	if (
		resolution.projectRoot !== projectRoot ||
		resolution.loaded[0]?.path !== pathForProject(projectRoot) ||
		resolveStoragePath(resolution.config, projectRoot) !== store.identity.filePath ||
		(await realpath(store.identity.filePath)) !== store.identity.filePath
	)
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
		const { operation, resources } = await args.store.withSession(async () => {
			const operation = await args.store.read(operationSchema, args.operation.id)
			if (
				!operation ||
				JSON.stringify(operation) !== JSON.stringify(args.operation) ||
				operation.desiredControl !== 'running'
			)
				throw new Error('Operation changed or stopped before worktree creation.')
			const change = await args.store.read(changeSchema, operation.changeId)
			if (
				!change ||
				change.closedAt !== null ||
				!(await isCurrentOperationRevision(args.store, operation, change.activeRevisionId))
			)
				throw new Error('Change/revision is not current for worktree creation.')
			return { operation, resources: await args.store.readUnreleasedResources() }
		})
		const root = await realpath(args.store.identity.projectRoot)
		const git = createRepoGit(root)
		const sourceRef = operation.sourceRef
		if (!sourceRef?.startsWith('refs/heads/'))
			throw new Error('Worktree creation requires the admitted local source branch.')
		const branch = sourceRef.slice('refs/heads/'.length)
		if (resources.some((resource) => resource.state !== 'released' && resource.branch === branch))
			throw new Error(
				'Worktree branch has an active or held resource; preserve and reconcile it before creation.',
			)
		const storePath = await realpath(args.store.identity.filePath)
		if (
			args.copyToWorktree.some((entry) => {
				const input = path.resolve(root, entry)
				if (input.startsWith(`${storePath}.`)) return true
				const relative = path.relative(input, storePath)
				return (
					relative === '' ||
					(!relative.startsWith(`..${path.sep}`) && relative !== '..' && !path.isAbsolute(relative))
				)
			})
		)
			throw new Error(
				'Configured worktree inputs include selected Repo state; refusing to copy runtime authority.',
			)
		if ((await git.worktreeList()).some((wt) => wt.branch === branch))
			throw new Error(
				'Worktree branch is already registered; preserve existing work and use its original Repo receipt.',
			)
		if ((await git.resolveRef(sourceRef, root)) !== operation.expectedSource)
			throw new Error('Operation source changed before worktree creation.')
		await args.store.assertChangeDispatchable(operation.changeId)
		if ((await args.store.read(operationSchema, operation.id))?.desiredControl !== 'running')
			throw new Error('Operation stopped before worktree effect; preserve without creation.')
		const worktreePath = path.join(root, '.trowel', 'worktrees', 'changes', operation.changeId, slug(branch))
		if (
			(await args.store.readReceiptKinds(['local-worktree-planned'])).some(
				(r) => r.kind === 'local-worktree-planned' && r.operationId === operation.id,
			)
		)
			throw new Error(
				'Prior worktree effect intent retained; reconcile exact path without replacement or copied-input replay.',
			)
		const plan = await args.store.insertImmutable(receiptSchema, {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'local-worktree-planned',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: { operation, branch, path: worktreePath, inputs: args.copyToWorktree },
			createdAt: new Date().toISOString(),
		})
		const wt = await runLocalEffect({
			store: args.store,
			operation,
			plan,
			effect: { kind: 'worktree-create', branch, expected: operation.expectedSource!, path: worktreePath },
			run: async () => {
				const created = await ensureWorktree({
					changeId: operation.changeId,
					branch,
					projectRoot: root,
					copyToWorktree: args.copyToWorktree,
					git,
				})
				if (
					created.worktreePath !== worktreePath ||
					(await git.worktreeList()).filter((w) => w.path === worktreePath && w.branch === branch).length !==
						1
				)
					throw new Error('Local worktree effect exact readback differs; preserve.')
				return created
			},
		})
		const binding = await resolveActualExecutionWorkspaceBinding({
			store: args.store,
			workspacePath: wt.worktreePath,
			sourceRef,
		})
		const snapshot = wt.inputApplication
		if (!snapshot) throw new Error('No creation-time input observation; preserving workspace.')
		const receipt: ReceiptRecord = {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'worktree-inputs-created',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: { workspaceBinding: binding, snapshot, snapshotKey: snapshot.snapshotKey },
			createdAt: new Date().toISOString(),
		}
		await args.store.withSession(async () => {
			const current = await args.store.read(operationSchema, operation.id)
			if (JSON.stringify(current) !== JSON.stringify(operation))
				throw new Error(
					'Operation changed during input application; preserving workspace without authorizing launch.',
				)
			await args.store.insertImmutable(receiptSchema, receipt)
		})
		if (snapshot.entries.some((entry) => entry.status !== 'applied'))
			throw new Error(
				`Worktree input application was incomplete; preserved work and failure receipt '${receipt.id}', no launch authorized.`,
			)
		return { worktreePath: binding.workspacePath, inputApplicationReceiptId: receipt.id }
	})
}

const retainedEntryPipe = v.object({
	kind: v.in(['retained-candidate'] as const),
	candidateId: candidateSchema.fields.id.pipe,
	producerExecutionId: executionSchema.fields.id.pipe,
	producerResourceId: resourceSchema.fields.id.pipe,
	producerTerminalReceiptId: receiptSchema.fields.id.pipe,
	candidateReceiptId: receiptSchema.fields.id.pipe,
	planId: receiptSchema.fields.id.pipe,
	assessmentId: receiptSchema.fields.id.pipe,
	assessmentReceiptId: receiptSchema.fields.id.pipe,
	findingId: v.optional(receiptSchema.fields.id.pipe),
})
const retainedPlanPipe = v.object({
	planId: receiptSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	episodeId: failureEpisodeSchema.fields.id.pipe,
	kind: v.in(['recovery', 'rework'] as const),
	changeId: operationSchema.fields.changeId.pipe,
	operationId: operationSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	expectedUsed: failureEpisodeSchema.fields.used.pipe,
	ordinal: attemptSchema.fields.ordinal.pipe,
	budget: attemptSchema.fields.budget.pipe,
	consumedAt: attemptSchema.fields.consumedAt.pipe,
	grantId: attemptSchema.fields.grantId.pipe,
	failure: v.object({
		kind: v.in(['gate', 'finding'] as const),
		id: receiptSchema.fields.id.pipe,
		candidateId: candidateSchema.fields.id.pipe,
		revisionId: operationSchema.fields.revisionId.pipe,
		sourceSha: candidateSchema.fields.sourceSha.pipe,
	}),
})
const retainedProducerClaimPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe,
	operationId: operationSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	revisionId: operationSchema.fields.revisionId.pipe,
	invocationId: resourceSchema.fields.id.pipe,
	workspacePath: resourceSchema.fields.path.pipe,
	destinationKey: v.string(),
	phase: v.in(['stopped'] as const),
	originalExitObserved: v.is(true as const),
	stdoutClosed: v.is(true as const),
	stderrClosed: v.is(true as const),
	stopReceiptId: receiptSchema.fields.id.pipe,
})
type RetainedAdmission = {
	candidate: CandidateRecord
	resource: ResourceRecord
	snapshot: InputApplicationSnapshot
	creationReceiptId: string | null
	appliedReceiptId: string
	sourceKey: string
	transport: CanonicalProducerTransport
	transports: CanonicalProducerTransport[]
	plan: ReturnType<typeof parseRetainedPlan>
	maxConcurrent: number
}
function parseRetainedPlan(value: unknown) {
	return validateJson(retainedPlanPipe, JSON.stringify(value), 'Retained recovery plan rejected')
}

/** Reconstruct actual host evidence before consumption, not a caller-selected HEAD override. */
async function readRetainedAdmission(
	args: OwnedExecutionArgs,
	entry: RetainedCandidateEntry,
	binding: ExecutionWorkspaceBinding,
	consumed: boolean,
	hostLaunch?: AssessmentHostLaunch,
): Promise<RetainedAdmission> {
	assertRequestedAttemptOwner(args)
	await assertOwningExecutionConfig(args.store, binding.projectRoot)
	return args.store.withSession(async () => {
		const admissionHistory = await args.store.readHistory(receiptSchema)
		await readRecoveryReservation({
			store: args.store,
			changeId: args.operation.changeId,
			operationId: args.operation.id,
			revisionId: args.operation.revisionId,
			planId: entry.planId,
			attempt: args.attempt,
			consumed,
		})
		const current = await observeCurrentAssessmentSource({
			store: args.store,
			assessmentId: entry.assessmentId,
			git: args.git,
			hostLaunch,
		})
		const { operation, candidate, resource, execution, producerCandidateReceipt, producerTerminalReceipt } =
			current.bindings
		const claim = validateJson(
			retainedProducerClaimPipe,
			JSON.stringify(resource.metadata.claim),
			'Retained stopped producer claim rejected',
		)
		if (
			claim.resourceId !== resource.id ||
			claim.operationId !== operation.id ||
			claim.executionId !== execution.id ||
			claim.attemptId !== current.bindings.producerAttemptId ||
			claim.revisionId !== operation.revisionId ||
			claim.invocationId !== execution.metadata.invocationId ||
			claim.workspacePath !== binding.workspacePath ||
			claim.destinationKey !== args.destinationKey ||
			claim.stopReceiptId !== producerTerminalReceipt.id
		)
			throw new Error('Retained stopped producer claim has foreign domain bindings.')
		const receipts = admissionHistory
		const planReceipt = receipts.find((row) => row.id === entry.planId)
		if (!planReceipt) throw new Error('Retained Candidate requires its exact durable recovery plan.')
		const plan = parseRetainedPlan(planReceipt.payload)
		const rework = plan.kind === 'rework'
		const episode = await args.store.read(failureEpisodeSchema, plan.episodeId)
		const gate = await args.store.read(gateSchema, plan.failure.id)
		const assessmentReceipt = receipts.filter(
			(row) => row.kind === 'assessment-admitted' && row.payload.assessmentId === entry.assessmentId,
		)
		const { context } = current
		const report = parseWorkflowReport(rework ? 'audit' : 'classifier', JSON.stringify(current.assessment.report))
		const gateExecutions = await args.store.readGateExecutions(plan.failure.id)
		const producerAttempt = await args.store.read(attemptSchema, current.bindings.producerAttemptId)
		const expectedOrdinal = consumed ? operation.attemptCount : (BigInt(operation.attemptCount) + 1n).toString()
		const { attemptCount: _actualCount, updatedAt: _actualUpdatedAt, ...actualStable } = operation
		const { attemptCount: _expectedCount, updatedAt: _expectedUpdatedAt, ...expectedStable } = args.operation
		if (
			JSON.stringify(actualStable) !== JSON.stringify(expectedStable) ||
			(consumed
				? operation.attemptCount !== args.attempt.ordinal
				: JSON.stringify(operation) !== JSON.stringify(args.operation))
		)
			throw new Error('Retained Operation admission/control/version changed before dispatch.')
		if (
			operation.id !== args.operation.id ||
			operation.kind !== args.operation.kind ||
			(operation.kind !== 'sliceImplement' && operation.kind !== 'changeImplement') ||
			candidate.id !== entry.candidateId ||
			resource.id !== entry.producerResourceId ||
			execution.id !== entry.producerExecutionId ||
			producerCandidateReceipt.id !== entry.candidateReceiptId ||
			producerTerminalReceipt.id !== entry.producerTerminalReceiptId ||
			producerTerminalReceipt.payload.workspacePath !== binding.workspacePath ||
			producerTerminalReceipt.payload.invocationId !== execution.metadata.invocationId ||
			!producerAttempt ||
			producerAttempt.operationId !== operation.id ||
			producerAttempt.changeId !== operation.changeId ||
			producerAttempt.ordinal !== execution.attempt ||
			!persistedWorkspaceBindingMatches(resource.metadata.workspaceBinding, binding) ||
			resource.path !== binding.workspacePath ||
			resource.branch !== binding.branch ||
			resource.metadata.destinationKey !== args.destinationKey ||
			producerCandidateReceipt.payload.destinationKey !== args.destinationKey ||
			planReceipt.id !== plan.planId ||
			planReceipt.kind !== 'failure-attempt-planned' ||
			planReceipt.changeId !== operation.changeId ||
			planReceipt.operationId !== operation.id ||
			planReceipt.sourceId !== operation.expectedSource ||
			planReceipt.baseId !== operation.expectedBase ||
			plan.operationId !== operation.id ||
			plan.changeId !== operation.changeId ||
			plan.revisionId !== operation.revisionId ||
			plan.attemptId !== args.attempt.id ||
			plan.ordinal !== args.attempt.ordinal ||
			plan.ordinal !== expectedOrdinal ||
			plan.budget !== args.attempt.budget ||
			plan.episodeId !== (rework ? args.attempt.reworkEpisodeId : args.attempt.recoveryEpisodeId) ||
			(rework ? args.attempt.recoveryEpisodeId !== null : args.attempt.reworkEpisodeId !== null) ||
			plan.grantId !== args.attempt.grantId ||
			plan.failure.candidateId !== candidate.id ||
			plan.failure.revisionId !== candidate.revisionId ||
			plan.failure.sourceSha !== candidate.sourceSha ||
			!episode ||
			!episode.open ||
			episode.kind !== plan.kind ||
			episode.operationId !== operation.id ||
			episode.changeId !== operation.changeId ||
			episode.used !== (BigInt(plan.expectedUsed) + 1n).toString() ||
			BigInt(episode.used) > BigInt(episode.limit) ||
			assessmentReceipt.length !== 1 ||
			assessmentReceipt[0]!.id !== entry.assessmentReceiptId
		)
			throw new Error(
				'Retained Candidate/producer/terminal/plan/Assessment/new Attempt binding differs; no replacement authorized.',
			)
		if (rework) {
			const { listCurrentFindings } = await import('./findings.ts')
			const finding = (
				await listCurrentFindings({
					store: args.store,
					changeId: operation.changeId,
					operationId: operation.id,
				})
			).find((item) => item.finding.id === entry.findingId)
			const originals = receipts.filter(
				(row) => row.kind === 'finding-recorded' && row.payload.findingId === entry.findingId,
			)
			if (
				plan.failure.kind !== 'finding' ||
				entry.findingId !== plan.failure.id ||
				current.assessment.role !== 'audit' ||
				(context.scope.kind !== 'candidate' && context.scope.kind !== 'feedback-audit') ||
				!('findings' in report) ||
				!finding ||
				finding.finding.disposition !== 'unresolved' ||
				originals.length !== 1 ||
				originals[0]!.payload.assessmentId !== current.assessment.id ||
				originals[0]!.changeId !== operation.changeId ||
				originals[0]!.operationId !== operation.id ||
				finding.payload.candidateId !== candidate.id ||
				finding.payload.sourceKey !== current.sourceKey ||
				!report.findings.some(
					(item) =>
						item.title === finding.payload.title &&
						item.detail === finding.payload.detail &&
						JSON.stringify(item.paths) === JSON.stringify(finding.payload.paths),
				)
			)
				throw new Error('Retained rework lacks its exact unresolved Audit Finding authority.')
		} else if (
			plan.failure.kind !== 'gate' ||
			!gate ||
			gate.status !== 'failed' ||
			gate.candidateId !== candidate.id ||
			gate.sourceKey !== current.sourceKey ||
			current.assessment.role !== 'classifier' ||
			context.scope.kind !== 'gate' ||
			context.scope.gateId !== plan.failure.id ||
			context.scope.gate.status !== 'failed' ||
			!('cause' in report) ||
			report.cause !== 'gate' ||
			report.proposal !== 'repair' ||
			report.evidence.length !== 2 ||
			!report.evidence.includes(`gate:${gate.id}`) ||
			gateExecutions.length !== 1 ||
			!report.evidence.includes(`execution:${gateExecutions[0]!.id}`)
		)
			throw new Error('Retained recovery lacks its exact failed Gate/classifier authority.')
		const failure = !rework ? await readHistoricalFailedGate({ store: args.store, gateId: plan.failure.id }) : null
		if (failure) {
			if (
				!isDeepStrictEqual(failure.candidate, candidate) ||
				failure.operation.id !== operation.id ||
				failure.attempt.id !== producerAttempt!.id ||
				failure.execution.id !== gateExecutions[0]!.id
			)
				throw new Error(
					'Retained failure history no longer binds the exact Candidate/producer Attempt/classifier.',
				)
		}
		if (consumed) {
			const actual = await args.store.read(attemptSchema, args.attempt.id)
			const consumption = receipts.filter(
				(row) => row.kind === 'execution-attempt-consumed' && row.payload.attemptId === args.attempt.id,
			)
			if (
				!actual ||
				actual.changeId !== operation.changeId ||
				actual.operationId !== operation.id ||
				actual.ordinal !== plan.ordinal ||
				actual.budget !== plan.budget ||
				actual.recoveryEpisodeId !== args.attempt.recoveryEpisodeId ||
				actual.reworkEpisodeId !== args.attempt.reworkEpisodeId ||
				actual.grantId !== plan.grantId ||
				consumption.length !== 1 ||
				consumption[0]!.payload.ordinal !== actual.ordinal ||
				consumption[0]!.sourceId !== operation.expectedSource ||
				consumption[0]!.baseId !== operation.expectedBase
			)
				throw new Error('Retained launch does not join its actual consumed Attempt/CAS receipt.')
		} else if (await args.store.read(attemptSchema, args.attempt.id))
			throw new Error('Retained entry cannot reuse a consumed Attempt.')
		const chain =
			current.bindings.chain ??
			(await readProducerTransportChain({
				store: args.store,
				candidate,
				operation,
				workspaceBinding: binding,
				currentInputs: 'safe',
			}))
		const producer = chain.nodes[chain.nodes.length - 1]!
		if (
			producer.resource.id !== resource.id ||
			producer.execution.id !== execution.id ||
			producer.candidateReceipt.id !== producerCandidateReceipt.id ||
			producer.terminalReceipt.id !== producerTerminalReceipt.id
		)
			throw new Error('Retained canonical chain differs from the actual current producer.')
		const snapshot = producer.inputs
		const config = await loadConfig(binding.projectRoot)
		if (
			config.projectRoot !== binding.projectRoot ||
			resolveStoragePath(config.config, config.projectRoot) !== binding.storeFilePath ||
			(!rework && JSON.stringify(config.config.work.gate) !== JSON.stringify(gate!.policy)) ||
			JSON.stringify(config.config.turn.copyToWorktree) !== JSON.stringify(snapshot.configuredSelection)
		)
			throw new Error(
				'Current owning config store/Gate/copied-input selection differs from retained dispatch binding.',
			)
		if (failure) {
			// End the native callback with fresh complete failure authority after all
			// ancestry/config/physical awaits. Nothing filters or awaits after admission.
			const failureResource = await args.store.read(resourceSchema, failure.resource.id)
			const failureOperation = await args.store.read(operationSchema, failure.operation.id)
			if (
				!failureResource ||
				!failureOperation ||
				!isDeepStrictEqual(failureResource, failure.resource) ||
				!isDeepStrictEqual(failureOperation, operation)
			)
				throw new Error('Final retained failure Resource/Operation authority changed.')
			const failureClaim = readWriterClaim(failureResource)
			if (!failureClaim) throw new Error('Final retained failure claim is unavailable.')
			const finalFailureHistory = await args.store.readHistory(receiptSchema)
			if (!isDeepStrictEqual(finalFailureHistory, admissionHistory))
				throw new Error(
					'Retained read-only admission history changed before its final decision; no corrective effect authorized.',
				)
			assertGateCommandHistory({
				history: finalFailureHistory,
				resource: failureResource,
				claim: failureClaim,
				operation: failureOperation,
				commands: failure.gate.commands,
			})
		}
		return {
			candidate,
			resource,
			snapshot,
			creationReceiptId: producer.creationReceiptId,
			appliedReceiptId: producer.appliedReceipt.id,
			sourceKey: current.sourceKey,
			transport: producer.transport,
			transports: chain.transports,
			plan,
			maxConcurrent: config.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER,
		}
	})
}

type ExecutionStopState = { stopping: boolean; interruptChild?: () => void }
async function withExecutionStopIntent(
	fn: (stopFlag: ExecutionStopState) => Promise<OwnedExecutionResult>,
): Promise<OwnedExecutionResult> {
	const stopFlag: ExecutionStopState = { stopping: false }
	const onInterrupt = (): void => {
		stopFlag.stopping = true
		stopFlag.interruptChild?.()
	}
	process.once('SIGINT', onInterrupt)
	try {
		const result = await fn(stopFlag)
		// Join the invocation latch after the real runner lock has unwound.
		// Notification is transient; committed terminal facts remain immutable.
		return stopFlag.stopping ? { ...result, stopRequested: true } : result
	} finally {
		process.removeListener('SIGINT', onInterrupt)
	}
}

type ContinuationAdmission = {
	resource: ResourceRecord
	history: Awaited<ReturnType<typeof readStoppedAttemptContinuation>>
	transports: CanonicalProducerTransport[]
	cessation?: Awaited<ReturnType<typeof readNeverLaunchedCessation>>
}
async function readContinuationAdmission(
	args: OwnedExecutionArgs,
	selected?: ResourceRecord,
): Promise<ContinuationAdmission> {
	return args.store.withSession(async () => {
		if (args.continuation?.kind !== 'continue')
			throw new Error('Continuation admission requires an existing stopped target.')
		const c = args.continuation,
			resource = await args.store.read(resourceSchema, c.resourceId),
			operation = await args.store.read(operationSchema, args.operation.id)
		if (
			!resource ||
			!operation ||
			(selected && JSON.stringify(resource) !== JSON.stringify(selected)) ||
			operation.changeId !== args.operation.changeId ||
			operation.revisionId !== args.operation.revisionId ||
			operation.expectedSource !== args.operation.expectedSource ||
			operation.expectedBase !== args.operation.expectedBase
		)
			throw new Error(
				'historical-provenance-unavailable: selected Resource/Operation changed before continuation admission.',
			)
		const claim = readWriterClaim(resource),
			attempt = await args.store.read(attemptSchema, args.attempt.id)
		if (claim && claim.phase !== 'stopped')
			throw new Error('Continuation requires an acknowledged stopped writer; preserve the current checkpoint.')
		if (
			!claim ||
			claim.executionId !== c.executionId ||
			claim.checkpointId !== c.checkpointId ||
			resource.executionId !== c.executionId ||
			resource.metadata.destinationKey !== args.destinationKey ||
			!attempt ||
			JSON.stringify(attempt) !== JSON.stringify(args.attempt)
		)
			throw new Error('historical-provenance-unavailable: exact stopped claim/consumed Attempt differs.')
		const binding = await resolveActualExecutionWorkspaceBinding({
			store: args.store,
			workspacePath: args.workspacePath,
			sourceRef: operation.sourceRef,
		})
		if (!persistedWorkspaceBindingMatches(resource.metadata.workspaceBinding, binding))
			throw new Error('Continuation persisted Repo binding differs from the registered physical workspace.')
		const noChild =
			resource.metadata.cessationEvidence === undefined
				? undefined
				: await readNeverLaunchedCessationProof(args.store, resource)
		const cessation = noChild?.cessation
		const history =
			noChild?.history ??
			(await readStoppedAttemptContinuation({ store: args.store, operation, attempt, resource, binding }))
		const receipts = await args.store.readHistory(receiptSchema),
			applied = receipts.find((r) => r.id === resource.metadata.inputApplicationReceiptId)
		const snapshot = applied ? parseInputApplicationSnapshot(applied.payload.snapshot) : null
		if (
			!applied ||
			applied.kind !== 'execution-inputs-applied' ||
			applied.changeId !== operation.changeId ||
			applied.operationId !== operation.id ||
			applied.sourceId !== operation.expectedSource ||
			applied.baseId !== operation.expectedBase ||
			applied.payload.resourceId !== resource.id ||
			applied.payload.executionId !== history.originExecutionId ||
			resource.metadata.inputApplicationExecutionId !== history.originExecutionId ||
			!snapshot ||
			snapshot.snapshotKey !== resource.metadata.inputApplicationKey ||
			snapshot.snapshotKey !== applied.payload.snapshotKey ||
			snapshot.workspacePath !== binding.workspacePath ||
			snapshot.branch !== binding.branch ||
			snapshot.changeId !== operation.changeId ||
			JSON.stringify(snapshot.configuredSelection) !== JSON.stringify(resource.inventory)
		)
			throw new Error('historical-provenance-unavailable: immutable original applied-input proof differs.')
		const originEntry = receipts.find(
			(r) =>
				r.kind === 'execution-retained-candidate-bound' && r.payload.executionId === history.originExecutionId,
		)
		let transports = history.transports
		if (originEntry) {
			const candidate = await args.store.read(candidateSchema, String(originEntry.payload.candidateId))
			if (!candidate) throw new Error('historical-provenance-unavailable: retained origin Candidate missing.')
			const chain =
				noChild?.chain ??
				(await readProducerTransportChain({
					store: args.store,
					operation,
					candidate,
					workspaceBinding: binding,
					currentInputs: 'safe',
				}))
			transports = [...chain.transports, ...transports]
		} else if (applied.payload.creationReceiptId === null) {
			if (
				snapshot.boundary !== 'explicit-empty-selection' ||
				snapshot.entries.length !== 0 ||
				resource.inventory.length !== 0
			)
				throw new Error('historical-provenance-unavailable: fabricated empty input origin.')
		} else {
			const creation = receipts.find((r) => r.id === applied.payload.creationReceiptId)
			if (
				!creation ||
				creation.kind !== 'worktree-inputs-created' ||
				creation.changeId !== operation.changeId ||
				creation.operationId !== operation.id ||
				creation.sourceId !== operation.expectedSource ||
				creation.baseId !== operation.expectedBase ||
				JSON.stringify(parseInputApplicationSnapshot(creation.payload.snapshot)) !== JSON.stringify(snapshot)
			)
				throw new Error('historical-provenance-unavailable: original copied-input creation missing.')
		}
		if ((await observeAppliedInputContents(snapshot)).some((entry) => entry.status !== 'present'))
			throw new Error('historical-provenance-unavailable: current applied inputs missing/unsafe.')
		return { resource, history, transports, ...(cessation ? { cessation } : {}) }
	})
}

async function executeWithinClaim(
	args: OwnedExecutionArgs,
	invocation: InvocationContext,
	stopFlag?: ExecutionStopState,
	selectedContinuation?: ContinuationAdmission,
): Promise<OwnedExecutionResult> {
	if (!stopFlag) return withExecutionStopIntent((intent) => executeWithinClaim(args, invocation, intent))
	assertRequestedAttemptOwner(args)
	if (args.retainedCandidate)
		validateJson(attemptPipe, JSON.stringify(args.attempt), 'Retained requested Attempt rejected')
	if (args.retainedCandidate && args.continuation)
		throw new Error('Retained new Attempt and normal/continuation entry are mutually exclusive.')
	const continuation = args.retainedCandidate
		? validateJson(retainedEntryPipe, JSON.stringify(args.retainedCandidate), 'Retained entry rejected')
		: (args.continuation ?? { kind: 'new' as const })
	const newAttempt = continuation.kind !== 'continue'
	const operation = await args.store.read(operationSchema, args.operation.id)
	if (!operation) throw new Error(`Operation '${args.operation.id}' no longer exists.`)
	if (
		operation.changeId !== args.operation.changeId ||
		operation.revisionId !== args.operation.revisionId ||
		operation.expectedSource !== args.operation.expectedSource ||
		operation.expectedBase !== args.operation.expectedBase
	)
		throw new Error('Operation source, base, revision, or Change binding changed before dispatch.')
	const resolveCurrentWorkspaceBinding = async (
		requiredBinding?: ExecutionWorkspaceBinding,
	): Promise<ExecutionWorkspaceBinding> => {
		const currentOperation = await args.store.read(operationSchema, operation.id)
		if (
			!currentOperation ||
			currentOperation.sourceRef !== operation.sourceRef ||
			currentOperation.expectedSource !== operation.expectedSource ||
			currentOperation.expectedBase !== operation.expectedBase ||
			currentOperation.revisionId !== operation.revisionId
		)
			throw new Error('Operation source/base/revision binding changed before execution launch.')
		const current = await resolveActualExecutionWorkspaceBinding({
			store: args.store,
			workspacePath: args.workspacePath,
			sourceRef: currentOperation.sourceRef,
		})
		if (requiredBinding && !executionWorkspaceBindingsEqual(requiredBinding, current))
			throw new Error('Repo/worktree/branch binding changed; refusing execution admission.')
		return current
	}
	const priorResourceAtEntry =
		continuation.kind === 'continue'
			? ((await args.store.readRecordsById(resourceSchema, continuation.resourceId))[0] ?? null)
			: null
	const workspaceBinding = await resolveCurrentWorkspaceBinding()
	let retained =
		continuation.kind === 'retained-candidate'
			? await readRetainedAdmission(args, continuation, workspaceBinding, false)
			: null
	if (retained && args.inputApplicationReceiptId !== undefined)
		throw new Error('Retained entry cannot replace original copied-input provenance.')
	let appliedSnapshot: InputApplicationSnapshot | null = retained?.snapshot ?? null
	if (continuation.kind === 'continue' && args.inputApplicationReceiptId !== undefined)
		throw new Error('Continuation cannot replace original applied-input evidence.')
	if (retained) {
		// Original copied inputs are retained, never reapplied or relabeled empty.
	} else if (continuation.kind === 'continue' && priorResourceAtEntry) {
		const linkedReceiptId = priorResourceAtEntry.metadata.inputApplicationReceiptId
		if (typeof linkedReceiptId !== 'string')
			throw new Error(
				'Continuation has no Repo-owned creation-time applied-input receipt; preserving this historical workspace without inventing input evidence.',
			)
		const matches = await args.store.readRecordsById(receiptSchema, linkedReceiptId)
		if (matches.length > 1) throw new Error('Continuation applied-input receipt has competing identifiers.')
		const receipt = matches[0] ?? null
		if (
			!receipt ||
			receipt.kind !== 'execution-inputs-applied' ||
			receipt.operationId !== operation.id ||
			receipt.changeId !== operation.changeId ||
			receipt.sourceId !== operation.expectedSource ||
			receipt.baseId !== operation.expectedBase ||
			receipt.payload.resourceId !== priorResourceAtEntry.id ||
			receipt.payload.executionId !== priorResourceAtEntry.metadata.inputApplicationExecutionId
		)
			throw new Error(
				'Continuation applied-input receipt is missing or has a mismatched Repo binding; preserving workspace and refusing admission.',
			)
		appliedSnapshot = parseInputApplicationSnapshot(receipt.payload.snapshot)
		if (
			!appliedSnapshot ||
			appliedSnapshot.snapshotKey !== receipt.payload.snapshotKey ||
			appliedSnapshot.snapshotKey !== priorResourceAtEntry.metadata.inputApplicationKey ||
			appliedSnapshot.workspacePath !== workspaceBinding.workspacePath ||
			appliedSnapshot.changeId !== operation.changeId ||
			appliedSnapshot.branch !== workspaceBinding.branch ||
			JSON.stringify(priorResourceAtEntry.inventory) !== JSON.stringify(appliedSnapshot.configuredSelection)
		)
			throw new Error(
				'Continuation applied-input snapshot is invalid or differs from the original resource inventory; refusing admission.',
			)
	} else if (args.inputApplicationReceiptId !== undefined) {
		const matches = await args.store.readRecordsById(receiptSchema, args.inputApplicationReceiptId)
		if (matches.length > 1) throw new Error('Creation input receipt has competing identifiers.')
		const receipt = matches[0]
		if (
			!receipt ||
			receipt.kind !== 'worktree-inputs-created' ||
			receipt.operationId !== operation.id ||
			receipt.changeId !== operation.changeId ||
			receipt.sourceId !== operation.expectedSource ||
			receipt.baseId !== operation.expectedBase ||
			!persistedWorkspaceBindingMatches(receipt.payload.workspaceBinding, workspaceBinding)
		)
			throw new Error('Missing or mismatched Repo-owned creation input receipt; refusing admission.')
		appliedSnapshot = parseInputApplicationSnapshot(receipt.payload.snapshot)
		if (
			!appliedSnapshot ||
			appliedSnapshot.snapshotKey !== receipt.payload.snapshotKey ||
			appliedSnapshot.workspacePath !== workspaceBinding.workspacePath ||
			appliedSnapshot.changeId !== operation.changeId ||
			appliedSnapshot.branch !== workspaceBinding.branch
		)
			throw new Error('Creation input snapshot differs from its Repo/worktree binding.')
	} else {
		appliedSnapshot = explicitEmptyInputSnapshot({
			changeId: operation.changeId,
			branch: workspaceBinding.branch,
			workspacePath: workspaceBinding.workspacePath,
		})
	}
	if (!appliedSnapshot) throw new Error('No authoritative applied-input snapshot is available.')
	const appliedInventory = appliedSnapshot.configuredSelection
	if (JSON.stringify(appliedSnapshot.entries.map((entry) => entry.entry)) !== JSON.stringify(appliedInventory))
		throw new Error('Applied input inventory differs from observed application entries.')
	if (appliedSnapshot.entries.some((entry) => entry.status !== 'applied') && appliedInventory.length > 0)
		throw new Error(
			'Configured worktree inputs were missing, refused, collided, or failed to copy; refusing child launch without complete applied-input provenance.',
		)
	const currentAppliedInputObservations: AppliedInputObservation[] =
		await observeAppliedInputContents(appliedSnapshot)
	if (currentAppliedInputObservations.some((entry) => entry.status !== 'present'))
		throw new Error(
			'Previously applied inputs are missing or unsafe; preserving workspace without launching a replacement.',
		)
	if (
		continuation.kind === 'new' &&
		appliedSnapshot.entries.some(
			(entry) =>
				entry.status === 'applied' &&
				currentAppliedInputObservations.find((current) => current.entry === entry.entry)?.digest !==
					entry.destinationDigest,
		)
	)
		throw new Error(
			'Applied worktree inputs changed before Repo admission; refusing child launch without a matching snapshot.',
		)
	const inputObservationKey = createHash('sha256')
		.update(JSON.stringify(currentAppliedInputObservations))
		.digest('hex')
	if (continuation.kind === 'continue') {
		if (
			!priorResourceAtEntry ||
			!persistedWorkspaceBindingMatches(priorResourceAtEntry.metadata['workspaceBinding'], workspaceBinding)
		)
			throw new Error('Continuation workspace does not match the original persisted Repo binding.')
		if (
			priorResourceAtEntry.branch !== workspaceBinding.branch ||
			priorResourceAtEntry.path !== workspaceBinding.workspacePath
		)
			throw new Error('Continuation resource workspace/branch differs from its original Repo binding.')
	}
	if (args.workspaceBinding && !executionWorkspaceBindingsEqual(args.workspaceBinding, workspaceBinding))
		throw new Error(
			'Caller-supplied Repo workspace binding does not match the actual owning Repo/worktree/branch binding.',
		)
	const existingAttempt =
		continuation.kind === 'continue'
			? ((await args.store.list(attemptSchema)).find((row) => row.id === args.attempt.id) ?? null)
			: null
	if (
		continuation.kind === 'continue' &&
		(!existingAttempt ||
			existingAttempt.operationId !== operation.id ||
			existingAttempt.changeId !== operation.changeId ||
			existingAttempt.ordinal !== args.attempt.ordinal ||
			existingAttempt.consumedAt !== args.attempt.consumedAt ||
			BigInt(operation.attemptCount) < BigInt(existingAttempt.ordinal))
	)
		throw new Error(
			'Continuation does not match the exact previously consumed Attempt record and operation counter.',
		)
	const attempt: AttemptRecord =
		continuation.kind === 'continue' && existingAttempt
			? existingAttempt
			: args.recoveryPlanId
				? args.attempt
				: { ...args.attempt, consumedAt: new Date().toISOString() }
	const attemptOrdinal = attempt.ordinal
	const heldClaims = await holdUnacknowledgedClaims(args.store, invocation.invocationId)
	const resources = await args.store.readUnreleasedResources()
	const priorResource =
		continuation.kind === 'continue' ? (resources.find((row) => row.id === continuation.resourceId) ?? null) : null
	const priorWorkspaceBinding = priorResource?.metadata['workspaceBinding']
	const priorClaim = priorResource ? readWriterClaim(priorResource) : null
	if (continuation.kind === 'continue') {
		if (
			!priorResource ||
			priorResource.state !== 'held' ||
			!priorClaim ||
			priorClaim.phase !== 'stopped' ||
			priorClaim.executionId !== continuation.executionId ||
			priorClaim.checkpointId !== continuation.checkpointId
		)
			throw new Error('Continuation requires the exact held, acknowledged execution/resource/checkpoint binding.')
		const cessation = selectedContinuation?.cessation
		if (
			!cessation &&
			!(
				(priorClaim.originalExitObserved &&
					priorClaim.stdoutClosed &&
					priorClaim.stderrClosed &&
					priorClaim.stopReceiptId !== null) ||
				(priorClaim.humanStoppedConfirmed === true && priorClaim.humanConfirmationReceiptId !== undefined)
			)
		)
			throw new Error(
				'Continuation is blocked until original writer exit and stream closure or exact human stop confirmation is receipted.',
			)
		assertStopAcknowledged(priorClaim, cessation)
		if (
			priorResource.operationId !== operation.id ||
			priorResource.path !== workspaceBinding.workspacePath ||
			priorResource.metadata.destinationKey !== args.destinationKey ||
			priorClaim.attemptId !== attempt.id ||
			priorClaim.revisionId !== operation.revisionId ||
			priorResource.branch !== workspaceBinding.branch ||
			!persistedWorkspaceBindingMatches(priorWorkspaceBinding, workspaceBinding)
		)
			throw new Error('Continuation operation, workspace, destination, revision, or attempt binding changed.')
		if (cessation) {
			// Exact retained no-child proof is independent of process-exit booleans.
		} else if (!priorClaim.humanStoppedConfirmed) {
			const priorTerminal = (await args.store.readHistory(receiptSchema)).find(
				(receipt) => receipt.id === continuation.checkpointId,
			)
			if (
				!priorTerminal ||
				priorTerminal.kind !== 'execution-terminal' ||
				priorTerminal.changeId !== operation.changeId ||
				priorTerminal.operationId !== operation.id ||
				priorTerminal.sourceId !== operation.expectedSource ||
				priorTerminal.baseId !== operation.expectedBase ||
				priorTerminal.payload.executionId !== continuation.executionId ||
				priorTerminal.payload.resourceId !== priorResource.id ||
				priorTerminal.payload.attemptId !== attempt.id ||
				priorTerminal.payload.workspacePath !== args.workspacePath ||
				priorTerminal.payload.destinationKey !== args.destinationKey ||
				priorTerminal.payload.stdoutClosed !== true ||
				priorTerminal.payload.stderrClosed !== true
			)
				throw new Error(
					'Continuation requires the exact persisted terminal stop receipt with closed streams and matching operation, source, base, workspace, destination, and attempt.',
				)
		} else {
			const history = await args.store.readHistory(receiptSchema)
			const checkpoint = history.find((receipt) => receipt.id === continuation.checkpointId) ?? null
			const execution = await args.store.read(executionSchema, continuation.executionId)
			if (
				execution &&
				(execution.changeId !== priorResource.changeId ||
					execution.operationId !== operation.id ||
					execution.revisionId !== priorClaim.revisionId ||
					execution.metadata.resourceId !== priorResource.id ||
					execution.metadata.invocationId !== priorClaim.invocationId ||
					execution.metadata.attemptId !== priorClaim.attemptId)
			)
				throw new Error('Persisted execution no longer matches the exact human-confirmed claim.')
			if (
				!isExactUnknownWriterCheckpoint(checkpoint, {
					resourceId: priorResource.id,
					executionId: continuation.executionId,
					checkpointId: continuation.checkpointId,
					changeId: operation.changeId,
					operationId: operation.id,
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					revisionId: priorClaim.revisionId,
					invocationId: priorClaim.invocationId,
					attemptId: attempt.id,
					workspacePath: args.workspacePath,
					destinationKey: args.destinationKey,
				})
			)
				throw new Error('Human stopped-writer confirmation does not match the exact persisted checkpoint.')
			const confirmation = history.find((receipt) => receipt.id === priorClaim.humanConfirmationReceiptId) ?? null
			if (
				!isExactHumanConfirmationReceipt(confirmation, {
					resourceId: priorResource.id,
					executionId: continuation.executionId,
					checkpointId: continuation.checkpointId,
					changeId: operation.changeId,
					operationId: operation.id,
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					revisionId: operation.revisionId,
					invocationId: priorClaim.invocationId,
					attemptId: attempt.id,
					workspacePath: args.workspacePath,
					destinationKey: args.destinationKey,
				})
			)
				throw new Error('Human stopped-writer confirmation does not match the exact continuation binding.')
		}
	}
	if (
		newAttempt &&
		resources.some(
			(row) =>
				row.state === 'held' &&
				(row.path === args.workspacePath || row.metadata.destinationKey === args.destinationKey),
		)
	)
		throw new Error(
			'An affected held writer resource remains; preserve and reconcile that exact workspace/destination before new work.',
		)
	if (newAttempt && BigInt(args.attempt.ordinal) !== BigInt(operation.attemptCount) + 1n)
		throw new Error('Attempt count changed; continuation must preserve the existing consumed attempt.')

	let admission = selectedContinuation
	let priorTransportObservation: CanonicalProducerTransport | null =
		admission?.history.transports.find((item) => item.executionId === priorResource?.executionId) ?? null
	const claim =
		continuation.kind === 'continue' && priorClaim
			? {
					...priorClaim,
					invocationId: invocation.invocationId,
					ownerPid: process.pid,
					ownerStartedAt: invocation.startedAt,
				}
			: newWriterClaim({
					invocationId: invocation.invocationId,
					ownerPid: process.pid,
					ownerStartedAt: invocation.startedAt,
					executionId: null,
					revisionId: operation.revisionId,
					resourceId: randomUUID(),
					operationId: operation.id,
					attemptId: attempt.id,
					workspacePath: args.workspacePath,
					destinationKey: args.destinationKey,
				})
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
	const inputApplicationReceiptId =
		continuation.kind === 'continue' && priorResourceAtEntry
			? String(priorResourceAtEntry.metadata.inputApplicationReceiptId)
			: randomUUID()
	const inputApplicationExecutionId =
		continuation.kind === 'continue' && priorResourceAtEntry
			? String(priorResourceAtEntry.metadata.inputApplicationExecutionId)
			: executionId
	const attemptReceipt: ReceiptRecord = {
		id: randomUUID(),
		changeId: operation.changeId,
		operationId: operation.id,
		kind: continuation.kind === 'continue' ? 'execution-attempt-continued' : 'execution-attempt-consumed',
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload: {
			attemptId: attempt.id,
			ordinal: attemptOrdinal,
			priorExecutionId: continuation.kind === 'continue' ? continuation.executionId : null,
		},
		createdAt: new Date().toISOString(),
	}
	const resourceMetadata = { ...priorResource?.metadata }
	delete resourceMetadata.cessationEvidence
	const resource: ResourceRecord =
		continuation.kind === 'continue' && priorResource
			? {
					...priorResource,
					executionId: null,
					ownerInvocationId: invocation.invocationId,
					state: 'reserved',
					metadata: {
						...resourceMetadata,
						workspaceBinding,
						claim: {
							...claim,
							executionId,
							phase: 'reserved',
							originalExitObserved: false,
							stdoutClosed: false,
							stderrClosed: false,
							stopReceiptId: null,
						},
						continuationExecutionId: executionId,
					},
					updatedAt: new Date().toISOString(),
				}
			: {
					id: claim.resourceId,
					changeId: operation.changeId,
					operationId: operation.id,
					executionId: null,
					kind: 'worktree',
					path: workspaceBinding.workspacePath,
					branch: workspaceBinding.branch,
					ownerInvocationId: invocation.invocationId,
					state: 'reserved',
					inventory: [...appliedInventory],
					metadata: {
						claim: { ...claim, executionId },
						destinationKey: args.destinationKey,
						workspaceBinding,
						inputApplicationKey: appliedSnapshot.snapshotKey,
						inputApplicationReceiptId,
						inputApplicationExecutionId,
					},
					updatedAt: new Date().toISOString(),
				}
	const inputApplicationReceipt: ReceiptRecord = {
		id: inputApplicationReceiptId,
		changeId: operation.changeId,
		operationId: operation.id,
		kind: 'execution-inputs-applied',
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload: {
			executionId: inputApplicationExecutionId,
			resourceId: resource.id,
			workspaceBinding,
			creationReceiptId: retained?.creationReceiptId ?? args.inputApplicationReceiptId ?? null,
			...(retained
				? {
						retainedAppliedReceiptId: retained.appliedReceiptId,
						retainedCandidateId: retained.candidate.id,
						retainedInputObservationKey: inputObservationKey,
					}
				: {}),
			snapshot: appliedSnapshot,
			snapshotKey: appliedSnapshot.snapshotKey,
		},
		createdAt: invocation.startedAt,
	}

	const checkStop = async (external = true): Promise<'running' | 'stopping' | 'stopped'> => {
		// External callbacks may persist control. Their writes must precede the
		// last durable read, and must not be rolled back with reservation refusal.
		const additional = external && args.checkControl ? await args.checkControl() : 'running'
		const { currentOperation, currentChange, abortRequested } = await args.store.withSession(
			async function checkStopRead() {
				return {
					currentOperation: await args.store.read(operationSchema, operation.id),
					currentChange: await args.store.read(changeSchema, operation.changeId),
					abortRequested: (await args.store.readReceiptKinds(['change-abort-requested'])).some(
						(r) => r.kind === 'change-abort-requested' && r.changeId === operation.changeId,
					),
				}
			},
		)
		const persisted =
			abortRequested ||
			!currentOperation ||
			currentOperation.changeId !== operation.changeId ||
			currentOperation.revisionId !== operation.revisionId ||
			currentOperation.expectedVersion !== operation.expectedVersion ||
			currentOperation.sourceRef !== operation.sourceRef ||
			currentOperation.expectedSource !== operation.expectedSource ||
			currentOperation.expectedBase !== operation.expectedBase ||
			currentOperation.desiredControl !== 'running' ||
			currentOperation.status !== operation.status ||
			!currentChange ||
			currentChange.closedAt !== null ||
			!(await isCurrentOperationRevision(args.store, currentOperation, currentChange.activeRevisionId))
		if (persisted || additional !== 'running') stopFlag.stopping = true
		return stopFlag.stopping ? 'stopping' : 'running'
	}
	const controlBeforeReservation = await checkStop()
	if (controlBeforeReservation !== 'running')
		throw new Error('Execution stop/control flag is set before reservation; no writer was launched.')
	await args.beforeDispatch?.()
	// Reservation rejoins the physical binding inside its atomic session below,
	// after callbacks and config/control reads; no earlier duplicate Git fork.
	if (retained) await assertOwningExecutionConfig(args.store, workspaceBinding.projectRoot)
	if ((await checkStop()) !== 'running')
		throw new Error('Execution stop/control flag is set at reservation fence; no writer was launched.')
	await args.store.withSession(async () => {
		const currentOperation = await args.store.read(operationSchema, operation.id)
		if (
			!currentOperation ||
			currentOperation.changeId !== operation.changeId ||
			currentOperation.revisionId !== operation.revisionId ||
			currentOperation.expectedSource !== operation.expectedSource ||
			currentOperation.expectedBase !== operation.expectedBase ||
			currentOperation.expectedVersion !== operation.expectedVersion ||
			currentOperation.sourceRef !== operation.sourceRef
		)
			throw new Error('Operation source, base, revision, or version binding changed before dispatch.')
		const reservationBinding = await resolveActualExecutionWorkspaceBinding({
			store: args.store,
			workspacePath: args.workspacePath,
			sourceRef: currentOperation.sourceRef,
		})
		if (!executionWorkspaceBindingsEqual(reservationBinding, workspaceBinding))
			throw new Error('Workspace/project/branch binding changed before reservation.')
		const currentResources = await args.store.readUnreleasedResources()
		const currentReceipts = continuation.kind === 'continue' ? await args.store.readHistory(receiptSchema) : []
		if (args.recoveryPlanId) {
			if (currentOperation.metadata.integratedRepair !== true || continuation.kind !== 'new')
				throw new Error('Fresh allowance entry is reserved for exact integrated repair.')
			await readRecoveryReservation({
				store: args.store,
				changeId: operation.changeId,
				operationId: operation.id,
				revisionId: operation.revisionId,
				planId: args.recoveryPlanId,
				attempt,
				consumed: false,
			})
		}
		if (continuation.kind === 'retained-candidate') {
			retained = await readRetainedAdmission(args, continuation, workspaceBinding, false)
			if (
				JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !==
				JSON.stringify(currentAppliedInputObservations)
			)
				throw new Error('Retained inputs changed before reservation; no Attempt consumed.')
		}
		const occupying = currentResources.filter((row) => row.state === 'reserved' || row.state === 'active').length
		const cap = retained?.maxConcurrent ?? args.maxConcurrent
		if (occupying >= cap)
			throw new Error(
				`Configured execution cap ${cap} is occupied; ${heldClaims.length} unacknowledged resource(s) remain held.`,
			)
		if (continuation.kind === 'continue') {
			admission = await readContinuationAdmission(args, admission?.resource)
			if (!selectedContinuation || JSON.stringify(admission) !== JSON.stringify(selectedContinuation))
				throw new Error(
					'historical-provenance-unavailable: selected continuation proof changed before reservation.',
				)
			priorTransportObservation =
				admission.history.transports.find((item) => item.executionId === continuation.executionId) ?? null
			const currentResource = currentResources.find((row) => row.id === continuation.resourceId)
			const currentClaim = currentResource ? readWriterClaim(currentResource) : null
			if (
				!currentResource ||
				currentResource.state !== 'held' ||
				!currentClaim ||
				currentClaim.phase !== 'stopped' ||
				currentClaim.executionId !== continuation.executionId ||
				currentClaim.checkpointId !== continuation.checkpointId ||
				currentClaim.attemptId !== attempt.id ||
				currentClaim.revisionId !== operation.revisionId ||
				currentClaim.resourceId !== currentResource.id ||
				currentResource.operationId !== operation.id ||
				currentResource.changeId !== operation.changeId ||
				currentResource.path !== workspaceBinding.workspacePath ||
				currentResource.branch !== workspaceBinding.branch ||
				!persistedWorkspaceBindingMatches(currentResource.metadata['workspaceBinding'], workspaceBinding) ||
				currentResource.metadata.destinationKey !== args.destinationKey
			)
				throw new Error('Continuation resource/checkpoint/attempt binding changed before reservation.')
			if (currentResource.metadata.cessationEvidence !== undefined) {
				assertStopAcknowledged(currentClaim, admission.cessation)
			} else if (currentClaim.humanStoppedConfirmed === true) {
				const checkpointReceipt = currentReceipts.find((row) => row.id === continuation.checkpointId) ?? null
				const execution = await args.store.read(executionSchema, continuation.executionId)
				if (
					execution &&
					(execution.changeId !== currentResource.changeId ||
						execution.operationId !== operation.id ||
						execution.revisionId !== currentClaim.revisionId ||
						execution.metadata.resourceId !== currentResource.id ||
						execution.metadata.invocationId !== currentClaim.invocationId ||
						execution.metadata.attemptId !== currentClaim.attemptId)
				)
					throw new Error('Persisted execution no longer matches the exact human-confirmed claim.')
				if (
					!isExactUnknownWriterCheckpoint(checkpointReceipt, {
						resourceId: currentResource.id,
						executionId: continuation.executionId,
						checkpointId: continuation.checkpointId,
						changeId: operation.changeId,
						operationId: operation.id,
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						revisionId: currentClaim.revisionId,
						invocationId: currentClaim.invocationId,
						attemptId: attempt.id,
						workspacePath: args.workspacePath,
						destinationKey: args.destinationKey,
					})
				)
					throw new Error(
						'Human stopped-writer confirmation no longer matches the exact persisted checkpoint and current binding.',
					)
				const confirmation = currentReceipts.find(
					(receipt) => receipt.id === currentClaim.humanConfirmationReceiptId,
				)
				if (
					!isExactHumanConfirmationReceipt(confirmation ?? null, {
						resourceId: currentResource.id,
						executionId: continuation.executionId,
						checkpointId: continuation.checkpointId,
						changeId: operation.changeId,
						operationId: operation.id,
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						revisionId: operation.revisionId,
						invocationId: currentClaim.invocationId,
						attemptId: attempt.id,
						workspacePath: args.workspacePath,
						destinationKey: args.destinationKey,
					})
				)
					throw new Error(
						'Human stopped-writer confirmation no longer matches the exact continuation binding.',
					)
			} else {
				const terminal = currentReceipts.find((receipt) => receipt.id === continuation.checkpointId)
				if (
					!terminal ||
					terminal.kind !== 'execution-terminal' ||
					terminal.changeId !== operation.changeId ||
					terminal.operationId !== operation.id ||
					terminal.sourceId !== operation.expectedSource ||
					terminal.baseId !== operation.expectedBase ||
					terminal.payload.executionId !== continuation.executionId ||
					terminal.payload.resourceId !== currentResource.id ||
					terminal.payload.attemptId !== attempt.id ||
					terminal.payload.workspacePath !== args.workspacePath ||
					terminal.payload.destinationKey !== args.destinationKey ||
					terminal.payload.stdoutClosed !== true ||
					terminal.payload.stderrClosed !== true
				)
					throw new Error(
						'Continuation requires the exact persisted terminal stop receipt with closed streams and matching operation, source, base, workspace, destination, and attempt.',
					)
			}
		} else {
			const conflicts = currentResources.filter(
				(row) =>
					row.state !== 'released' &&
					(row.path === args.workspacePath || row.metadata.destinationKey === args.destinationKey),
			)
			if (conflicts.length)
				throw new Error(
					`Execution resource conflicts with active/held claim(s): ${conflicts.map((row) => `${row.operationId}/${row.executionId ?? 'reserved'} at ${row.path}`).join(', ')}.`,
				)
		}
		if (newAttempt && BigInt(attemptOrdinal) !== BigInt(currentOperation.attemptCount) + 1n)
			throw new Error('Attempt count changed; continuation must preserve the existing consumed attempt.')
		if (continuation.kind === 'continue' && BigInt(attemptOrdinal) > BigInt(currentOperation.attemptCount))
			throw new Error('Continuation cannot advance or replenish the recorded attempt counter.')
		if ((await checkStop(false)) !== 'running')
			throw new Error('Execution stop/control flag is set at reservation fence; no writer was launched.')
		const freshOperation = await args.store.read(operationSchema, operation.id)
		if (!freshOperation || JSON.stringify(freshOperation) !== JSON.stringify(currentOperation) || stopFlag.stopping)
			throw new Error('Operation/control changed at final reservation admission; no writer was launched.')
		if (newAttempt) await args.store.insertImmutable(attemptSchema, attempt)
		if (stopFlag.stopping)
			throw new Error('Execution stop/control flag is set before Attempt transition; no writer was launched.')
		await args.store.appendReceiptAndTransition(
			operationSchema,
			operation.id,
			freshOperation,
			attemptReceipt,
			(current) => {
				if (stopFlag.stopping)
					throw new Error(
						'Execution stop/control flag is set during Attempt transition; no writer was launched.',
					)
				return continuation.kind === 'continue'
					? current
					: { ...current, attemptCount: attemptOrdinal, updatedAt: new Date().toISOString() }
			},
		)
		if (args.recoveryPlanId)
			await readRecoveryReservation({
				store: args.store,
				changeId: operation.changeId,
				operationId: operation.id,
				revisionId: operation.revisionId,
				planId: args.recoveryPlanId,
				attempt,
				consumed: true,
			})
		const reserveReceipt: ReceiptRecord = {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind:
				continuation.kind === 'continue'
					? 'execution-resource-continuation-reserved'
					: 'execution-resource-reserved',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				resourceId: resource.id,
				invocationId: invocation.invocationId,
				storeIdentity: invocation.storeIdentity,
				invocationStartedAt: invocation.startedAt,
				executionId,
				priorExecutionId: continuation.kind === 'continue' ? continuation.executionId : null,
				...(continuation.kind === 'continue' && priorResource
					? {
							priorCheckpointId: continuation.checkpointId,
							priorResourceSnapshot: priorResource,
							priorTransportObservation,
						}
					: {}),
				attemptId: claim.attemptId,
				workspacePath: args.workspacePath,
				destinationKey: args.destinationKey,
			},
			createdAt: new Date().toISOString(),
		}
		if (continuation.kind === 'continue' && priorResource)
			await args.store.appendReceiptAndTransition(
				resourceSchema,
				priorResource.id,
				priorResource,
				reserveReceipt,
				() => resource,
			)
		else {
			await args.store.insertImmutable(receiptSchema, inputApplicationReceipt)
			await args.store.admitResource(resource, reserveReceipt)
			if (retained && continuation.kind === 'retained-candidate')
				await args.store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: operation.changeId,
					operationId: operation.id,
					kind: 'execution-retained-candidate-bound',
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					createdAt: new Date().toISOString(),
					payload: {
						kind: continuation.kind,
						candidateId: continuation.candidateId,
						producerExecutionId: continuation.producerExecutionId,
						producerResourceId: continuation.producerResourceId,
						producerTerminalReceiptId: continuation.producerTerminalReceiptId,
						candidateReceiptId: continuation.candidateReceiptId,
						planId: continuation.planId,
						assessmentId: continuation.assessmentId,
						assessmentReceiptId: continuation.assessmentReceiptId,
						...(continuation.findingId === undefined ? {} : { findingId: continuation.findingId }),
						attemptId: attempt.id,
						episodeId: retained.plan.episodeId,
						executionId,
						resourceId: resource.id,
						invocationId: invocation.invocationId,
						retainedSourceSha: retained.candidate.sourceSha,
						retainedSourceKey: retained.sourceKey,
						originalAppliedReceiptId: retained.appliedReceiptId,
						creationReceiptId: retained.creationReceiptId,
						currentAppliedInputObservations,
						inputObservationKey,
						retainedTransports: retained.transports,
						maxConcurrent: retained.maxConcurrent,
					},
				})
		}
	})
	let inheritedTransports: CanonicalProducerTransport[] = []
	let selection: ExecutionLaunchSelection | undefined
	let configuredInputSelection!: string[]
	let contextSnapshot: Record<string, unknown> = args.contextSnapshot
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
	stopFlag.interruptChild = () => {
		stopRequested = true
		if (currentChild) requestOwnedChildStop(currentChild)
	}
	let stdoutClosed: Promise<void>
	let stderrClosed: Promise<void>
	let originalExitObserved = false,
		stdoutEndObserved = false,
		stderrEndObserved = false
	let observedExitCode: number | null = null,
		observedSignal: string | null = null
	try {
		output = new RepoOutputRouter(async (stream, sequence, text) => {
			await args.store.appendOutputChunk({
				id: randomUUID(),
				changeId: operation.changeId,
				executionId,
				stream,
				sequence,
				payload: text,
				encodedBytes: Buffer.byteLength(text, 'utf8'),
				createdAt: new Date().toISOString(),
			})
		})
		if ((await checkStop()) !== 'running')
			throw new Error('Execution stop/control flag is set before dispatch; no writer was launched.')
		if (admission) inheritedTransports = admission.transports
		selection = await args.resolveSelection()
		let selectedConfig: ReturnType<typeof parseConfigJson> | null = null
		if (retained) {
			selectedConfig = parseConfigJson(
				JSON.stringify(selection.contextSnapshot.effectiveConfig),
				'Retained dispatch config snapshot rejected',
			)
			const currentConfig = await loadConfig(workspaceBinding.projectRoot)
			if (
				selection.contextSnapshot.owningProjectRoot !== workspaceBinding.projectRoot ||
				resolveStoragePath(selectedConfig, workspaceBinding.projectRoot) !== workspaceBinding.storeFilePath ||
				JSON.stringify(selectedConfig) !== JSON.stringify(currentConfig.config)
			)
				throw new Error('Retained dispatch selection has stale or foreign owning config/store target.')
			const cap = selectedConfig.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER
			if (
				(await args.store.list(resourceSchema)).filter(
					(row) => row.state === 'reserved' || row.state === 'active',
				).length > cap
			)
				throw new Error('Current retained dispatch concurrency cap is occupied; reserved intent remains held.')
		}
		if (selection.instructions !== args.instructions)
			throw new Error('Resolved execution instructions differ from the captured operation snapshot.')
		configuredInputSelection = selection.configuredInputSelection ?? []
		if (newAttempt && JSON.stringify(configuredInputSelection) !== JSON.stringify(appliedInventory))
			throw new Error(
				'Configured inputs differ from creation-time application; preserving workspace and refusing launch.',
			)
		const appliedInputsSnapshot = {
			key: appliedSnapshot.snapshotKey,
			receiptId: inputApplicationReceiptId,
			originExecutionId: inputApplicationExecutionId,
			inventory: [...appliedInventory],
			entries: appliedSnapshot.entries.map(({ entry, status, sourceDigest, destinationDigest, reason }) => ({
				entry,
				status,
				sourceDigest,
				destinationDigest,
				reason,
			})),
		}
		contextSnapshot = {
			...args.contextSnapshot,
			...selection.contextSnapshot,
			workspaceBinding: {
				...workspaceBinding,
				appliedInventory: [...appliedInventory],
				inputApplicationKey: appliedSnapshot.snapshotKey,
			},
			configuredInputSelection: [...configuredInputSelection],
			appliedInputs: appliedInputsSnapshot,
			currentAppliedInputObservations,
			inputObservationKey,
			invocationId: invocation.invocationId,
			executionId,
			operationId: operation.id,
			revisionId: operation.revisionId,
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
		}
		transport = await createExecutionTransport({
			worktree: workspaceBinding.workspacePath,
			executionId,
			operationId: operation.id,
			revisionId: operation.revisionId,
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			instructions: selection.instructions,
			contextSnapshot,
			harness: selection.harness,
		})
		const exemption = transportExemption(transport)
		if (!args.git.observeSourceState)
			throw new Error('GitOps source-observation foundation is unavailable; refusing to launch.')
		sourceExemptions = [
			...(retained
				? producerTransportExemptions(retained.transports)
				: producerTransportExemptions(inheritedTransports)),
			exemption,
		]
		assertRetainedTransport = async (): Promise<void> => {
			if (continuation.kind === 'continue')
				for (const old of inheritedTransports)
					await readPhysicalTransport(
						{
							path: old.path,
							identity: old.identity,
							sha256: old.finalSha256,
							label: 'Continuation inherited transport',
						},
						() => undefined,
					)
			if (!retained) return
			for (const old of retained.transports) {
				// Transport identity/output binds original immutable Operation S, not actual corrective start C.
				const original = await args.store.read(executionSchema, old.executionId)
				if (!original)
					throw new Error('Retained producer Execution disappeared before physical transport readback.')
				const observed = await readProducerTransport({
					value: old,
					execution: original,
					operation,
					workspacePath: workspaceBinding.workspacePath,
				})
				if (JSON.stringify(observed) !== JSON.stringify(old))
					throw new Error('Retained canonical transport changed before launch/admission.')
			}
		}
		await assertRetainedTransport()
		sourceBefore = await args.git.observeSourceState(workspaceBinding.workspacePath, sourceExemptions)
		if (retained && sourceBefore.head !== retained.candidate.sourceSha)
			throw new Error(
				'Actual retained starting source differs from the exact admitted Candidate; refusing launch.',
			)
		if (continuation.kind === 'new' && sourceBefore.head !== operation.expectedSource)
			throw new Error(
				'Actual starting source differs from the admitted operation source; preserving workspace and refusing launch.',
			)
		if ((await checkStop()) !== 'running')
			throw new Error('Execution stop/control flag is set before dispatch; no writer was launched.')
		await resolveCurrentWorkspaceBinding(workspaceBinding)
		const nextActiveResource: ResourceRecord = {
			...resource,
			path: workspaceBinding.workspacePath,
			executionId,
			state: 'active',
			branch: workspaceBinding.branch,
			inventory: [...appliedInventory],
			metadata: {
				...resource.metadata,
				inputApplicationKey: appliedSnapshot.snapshotKey,
				inputApplicationReceiptId,
				inputApplicationExecutionId,
				workspaceBinding,
				claim: { ...claim, executionId, phase: 'running' },
				transport: {
					path: transport.path,
					identity: transport.identity,
					...(retained ? { initialSha256: transport.initialSha256 } : {}),
				},
			},
			updatedAt: new Date().toISOString(),
		}
		const launchReceipt: ReceiptRecord = {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'execution-launch-claimed',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			payload: {
				invocationId: invocation.invocationId,
				executionId,
				attemptId: claim.attemptId,
				resourceId: resource.id,
				storeIdentity: invocation.storeIdentity,
				invocationStartedAt: invocation.startedAt,
				harness: selection.harness,
				instructions: selection.instructions,
				contextSnapshot,
				sourceBefore,
				configIdentity: selection.configIdentity,
				workspaceBinding: {
					...workspaceBinding,
					appliedInventory: [...appliedInventory],
					inputApplicationKey: appliedSnapshot.snapshotKey,
				},
				configuredInputSelection: [...configuredInputSelection],
				appliedInputs: appliedInputsSnapshot,
				currentAppliedInputObservations,
				inputObservationKey,
			},
			createdAt: new Date().toISOString(),
		}
		await args.store.appendReceiptAndTransition(
			resourceSchema,
			resource.id,
			{ state: 'reserved', ownerInvocationId: invocation.invocationId, metadata: resource.metadata },
			launchReceipt,
			() => nextActiveResource,
		)
		activeResource = nextActiveResource
		if ((await checkStop()) !== 'running') {
			if (retained) throw new Error('Execution stop/control flag is set before launch; no writer was launched.')
			const interruptedAt = new Date().toISOString()
			const stopReceiptId = randomUUID()
			const stoppedClaim: WriterClaim = {
				...claim,
				executionId,
				phase: 'stopped',
				originalExitObserved: true,
				stdoutClosed: true,
				stderrClosed: true,
				stopReceiptId,
				checkpointId: stopReceiptId,
			}
			const interrupted: ExecutionRecord = {
				id: executionId,
				changeId: operation.changeId,
				operationId: operation.id,
				revisionId: operation.revisionId,
				attempt: attemptOrdinal,
				harness: selection.harness,
				instructions: selection.instructions,
				contextSnapshot,
				startedAt: invocation.startedAt,
				stoppedAt: interruptedAt,
				outcome: 'interrupted-before-launch',
				metadata: {
					invocationId: invocation.invocationId,
					resourceId: resource.id,
					attemptId: attempt.id,
					configIdentity: selection.configIdentity,
					workspaceBinding: {
						...workspaceBinding,
						appliedInventory: [...appliedInventory],
						inputApplicationKey: appliedSnapshot.snapshotKey,
					},
					appliedInventory: [...appliedInventory],
					inputApplicationReceiptId,
					inputApplicationExecutionId,
					inputApplicationKey: appliedSnapshot.snapshotKey,
					configuredInputSelection: [...configuredInputSelection],
					currentAppliedInputObservations,
					inputObservationKey,
				},
			}
			const stopReceipt: ReceiptRecord = {
				id: stopReceiptId,
				changeId: operation.changeId,
				operationId: operation.id,
				kind: 'execution-terminal',
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				payload: {
					executionId,
					resourceId: resource.id,
					invocationId: invocation.invocationId,
					attemptId: attempt.id,
					workspacePath: workspaceBinding.workspacePath,
					destinationKey: args.destinationKey,
					outcome: 'interrupted-before-launch',
					stdoutClosed: true,
					stderrClosed: true,
					inputApplicationKey: appliedSnapshot.snapshotKey,
					inputApplicationReceiptId,
					inputObservationKey,
				},
				createdAt: interruptedAt,
			}
			const held: ResourceRecord = {
				...activeResource,
				executionId,
				state: 'held',
				metadata: { ...activeResource.metadata, claim: stoppedClaim },
				updatedAt: interruptedAt,
			}
			const stoppedReceipt: ReceiptRecord = {
				id: randomUUID(),
				changeId: operation.changeId,
				operationId: operation.id,
				kind: 'execution-resource-stopped',
				sourceId: operation.expectedSource,
				baseId: operation.expectedBase,
				payload: { resourceId: resource.id, executionId, stopReceiptId },
				createdAt: interruptedAt,
			}
			await args.store.withSession(async () => {
				await args.store.insertImmutable(executionSchema, interrupted)
				await args.store.insertImmutable(receiptSchema, stopReceipt)
				await args.store.appendReceiptAndTransition(
					resourceSchema,
					resource.id,
					{ state: 'active', ownerInvocationId: invocation.invocationId },
					stoppedReceipt,
					() => held,
				)
			})
			return {
				execution: interrupted,
				resource: held,
				verdict: null,
				source: compareSourceObservations(sourceBefore, sourceBefore, 'writer'),
				stopRequested: true,
				transport,
				candidate: null,
			}
		}

		const hostLaunch: AssessmentHostLaunch | undefined =
			continuation.kind === 'retained-candidate'
				? {
						resourceId: resource.id,
						executionId,
						attemptId: attempt.id,
						planId: continuation.planId,
						transport,
					}
				: undefined
		await selection.beforeLaunch?.()
		if (hostLaunch) await selection.beforeRetainedLaunch?.(hostLaunch)
		if (continuation.kind === 'retained-candidate') {
			const currentConfig = await loadConfig(workspaceBinding.projectRoot)
			if (JSON.stringify(currentConfig.config) !== JSON.stringify(selectedConfig))
				throw new Error(
					'Owning config changed after retained launch selection; refusing stale harness/cap dispatch.',
				)
			const cap = currentConfig.config.turn.maxConcurrent ?? Number.MAX_SAFE_INTEGER
			if (
				(await args.store.list(resourceSchema)).filter(
					(row) => row.state === 'reserved' || row.state === 'active',
				).length > cap
			)
				throw new Error('Current concurrency cap changed before retained launch.')
		}
		await resolveCurrentWorkspaceBinding(workspaceBinding)
		if (
			JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !==
			JSON.stringify(currentAppliedInputObservations)
		)
			throw new Error(
				'Applied inputs changed after launch observation; preserving workspace and refusing child launch.',
			)
		if (continuation.kind === 'continue') await assertRetainedTransport()
		// Final intent follows callbacks and physical proof. Retained work then
		// re-admits failure/context/control in its own fresh session before launch;
		// no remembered plan or earlier proof substitutes for that decision.
		if ((await checkStop()) !== 'running')
			throw new Error('Execution stop/control flag is set at final launch fence; no writer was launched.')
		if (continuation.kind === 'retained-candidate') {
			await readRetainedAdmission(args, continuation, workspaceBinding, true, hostLaunch)
			if (stopFlag.stopping)
				throw new Error('Execution stopped during final retained failure admission; no writer was launched.')
		}
		launchAttempted = true
		handle = await selection.launch({
			outputPath: transport.path,
			writeOutput: (stream, chunk) => output.write(stream, chunk),
		})
		handle.child.once('exit', (code, signal) => {
			originalExitObserved = true
			observedExitCode = code
			observedSignal = signal
		})
		registerOutputFlusher(handle.child, () => output.close())
		currentChild = handle.child
		stdoutClosed = streamClosed(handle.child.stdout).then(() => {
			stdoutEndObserved = true
		})
		stderrClosed = streamClosed(handle.child.stderr).then(() => {
			stderrEndObserved = true
		})
		if (stopRequested || stopFlag.stopping) {
			stopRequested = true
			requestOwnedChildStop(handle.child)
		}
	} catch (error) {
		if (retained && !launchAttempted) {
			try {
				await persistNeverLaunched({
					store: args.store,
					operation,
					attempt,
					resource: activeResource,
					executionId,
					invocation,
					selection,
					contextSnapshot,
					transport,
					sourceBefore,
					cause: error,
				})
			} catch (persistenceError) {
				throw aggregatePrimaryExecutionRefusal(
					error,
					persistenceError,
					`Primary execution refusal: ${error instanceof Error ? error.message : String(error)}; exact never-launched persistence failed.`,
				)
			}
		} else {
			try {
				await (retained ? persistExactUnknownClaim : persistUnknownClaim)(
					args.store,
					operation,
					resource,
					activeResource,
					{ ...claim, executionId, phase: 'unknown' },
					error,
				)
			} catch (persistenceError) {
				throw aggregatePrimaryExecutionRefusal(
					error,
					persistenceError,
					`Primary execution refusal: ${error instanceof Error ? error.message : String(error)}; unknown claim persistence failed.`,
				)
			}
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
					if ((await checkStop()) !== 'running') {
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
					setTimeout(() => {
						void poll()
					}, 50)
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
			try {
				await output.close()
			} catch (error) {
				outputFailure = error
			}
		} catch (error) {
			await stopPoll.catch(() => undefined)
			if (retained) throw error
			const heldClaim: WriterClaim = {
				...claim,
				executionId,
				phase: 'unknown',
				originalExitObserved: false,
				stdoutClosed: false,
				stderrClosed: false,
				stopReceiptId: null,
			}
			await persistUnknownClaim(args.store, operation, resource, activeResource, heldClaim, error)
			throw new Error(
				`Execution remains held until original exit, stream close, and Repo flush are acknowledged: ${error instanceof Error ? error.message : String(error)}`,
				{ cause: error },
			)
		} finally {
			stopFlag.interruptChild = undefined
		}

		try {
			await assertRetainedTransport()
		} catch (error) {
			if (retained) throw error
			await persistUnknownClaim(
				args.store,
				operation,
				resource,
				activeResource,
				{
					...claim,
					executionId,
					phase: 'unknown',
					originalExitObserved: true,
					stdoutClosed: true,
					stderrClosed: true,
				},
				error,
			)
			throw error
		}
		const sourceAfter = await args.git.observeSourceState(workspaceBinding.workspacePath, sourceExemptions)
		const source = compareSourceObservations(sourceBefore, sourceAfter, 'writer')
		const outputRead = await readExecutionTransport(transport, operation)
		if (
			retained &&
			(controlReadFailure ||
				outputFailure ||
				exitCode !== 0 ||
				signal !== null ||
				outputRead.status !== 'ready' ||
				!source.writerCandidate)
		)
			throw (
				controlReadFailure ??
				outputFailure ??
				new Error(
					`Retained attempted writer refused: exit=${exitCode}; signal=${signal ?? 'none'}; output=${outputRead.status}; sourceCommitted=${source.writerCandidate}`,
				)
			)
		stopRequested ||= stopFlag.stopping
		let verdict: TurnOut | null = null
		let dispute: ImplementationReport | null = null
		let outcome = controlReadFailure
			? `control-read-failed: ${controlReadFailure instanceof Error ? controlReadFailure.message : String(controlReadFailure)}`
			: outputFailure
				? `output-flush-failed: ${outputFailure instanceof Error ? outputFailure.message : String(outputFailure)}`
				: stopRequested
					? 'interrupted'
					: `failed: exit=${exitCode}; signal=${signal ?? 'none'}; output=${outputRead.status}`
		if (!outputFailure && !stopRequested && exitCode === 0 && signal === null && outputRead.status === 'ready') {
			try {
				const object = outputRead.output
				const commits = await args.commitCount(args.workspacePath)
				stopRequested ||= stopFlag.stopping
				const candidateSource = source.changedPaths.length > 0 || source.refOrIndexChanged
				const report = parseExecutionReport(JSON.stringify(object), commits)
				dispute = report.dispute
				verdict = report.verdict
				const documentedNoChange =
					verdict?.verdict === 'ready' && Boolean(verdict.notes?.trim()) && !candidateSource
				outcome = dispute
					? 'disputed'
					: verdict?.verdict === 'partial' || verdict?.verdict === 'no-work-needed'
						? `partial:${verdict.verdict}`
						: verdict && source.writerCandidate && (candidateSource || documentedNoChange)
							? `completed:${verdict.verdict}`
							: 'source-uncommitted-hold'
			} catch (error) {
				if (retained) throw error
				outcome = `invalid-output: ${error instanceof Error ? error.message : String(error)}`
			}
		}
		stopRequested ||= stopFlag.stopping
		if (stopRequested) {
			verdict = null
			if (!controlReadFailure) outcome = 'interrupted'
		}
		const finalOperation = await args.store.read(operationSchema, operation.id).catch((error: unknown) => {
			controlReadFailure = error
			stopRequested = true
			stopFlag.stopping = true
			return null
		})
		const currentChange = await args.store.read(changeSchema, operation.changeId)
		const currentAttempt = await args.store.read(attemptSchema, attempt.id)
		const currentResources = await args.store.readRecordsById(resourceSchema, resource.id)
		const activeResourceAtAdmission = currentResources.find((row) => row.id === resource.id) ?? null
		const currentClaim = activeResourceAtAdmission ? readWriterClaim(activeResourceAtAdmission) : null
		if (retained && controlReadFailure) throw controlReadFailure
		stopRequested ||= stopFlag.stopping
		const initialCandidateBindingsMatch =
			!controlReadFailure &&
			candidateTerminalBindingsMatch({
				operation: finalOperation,
				change: currentChange,
				attempt: currentAttempt,
				currentRevisionAdmitted: Boolean(
					finalOperation &&
					currentChange &&
					(await isCurrentOperationRevision(args.store, finalOperation, currentChange.activeRevisionId)),
				),
				resource: activeResourceAtAdmission,
				claim: currentClaim,
				transportPath: transport.path,
				expectedResourceId: resource.id,
				transportIdentity: transport.identity,
				expectedOperation: operation,
				expectedAttempt: attempt,
				expectedExecutionId: executionId,
				expectedInvocationId: invocation.invocationId,
				expectedAttemptOrdinal: attemptOrdinal,
				expectedDestinationKey: args.destinationKey,
				workspaceBinding,
				appliedInventory,
				inputApplicationKey: appliedSnapshot.snapshotKey,
			})
		const validWriterCompletion = !outputFailure && !stopRequested && exitCode === 0 && signal === null
		const parsedReadyWriter =
			validWriterCompletion &&
			outputRead.status === 'ready' &&
			verdict?.verdict === 'ready' &&
			source.writerCandidate
		const sourceChanged = source.changedPaths.length > 0 || source.refOrIndexChanged
		const explainedNoChange = Boolean(
			parsedReadyWriter && verdict && verdict.commits === 0 && Boolean(verdict.notes?.trim()) && !sourceChanged,
		)
		const committedCandidateWriter = Boolean(parsedReadyWriter && (sourceChanged || explainedNoChange))
		let candidate: CandidateRecord | null = null
		let candidateReceipt: ReceiptRecord | null = null
		let sourceAfterFreshness = sourceAfter
		let candidateFreshnessReason: string | null = null
		const candidateWriterShouldAdmit = committedCandidateWriter && initialCandidateBindingsMatch
		if (candidateWriterShouldAdmit) {
			try {
				if (
					JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !==
					JSON.stringify(currentAppliedInputObservations)
				)
					throw new Error(
						'Applied input contents changed during execution; fresh input observation is required before Candidate admission.',
					)
				const observation = await observeCandidateSourceFreshness({
					git: args.git,
					workspacePath: workspaceBinding.workspacePath,
					observed: sourceAfter,
					transportPaths: sourceExemptions,
				})
				sourceAfterFreshness = observation.current
				if (!observation.freshness.fresh) candidateFreshnessReason = observation.freshness.reason
				else {
					const sourceSha = observation.current.head
					const baseSha = operation.expectedBase
					const treeSha = await args.git.resolveRef('HEAD^{tree}', workspaceBinding.workspacePath)
					const exactAfterRead = await observeCandidateSourceFreshness({
						git: args.git,
						workspacePath: workspaceBinding.workspacePath,
						observed: observation.current,
						transportPaths: sourceExemptions,
					})
					const verifiedHead = exactAfterRead.current.head
					const verifiedTree =
						exactAfterRead.current.treeSha ??
						(await args.git.resolveRef(`${verifiedHead}^{tree}`, workspaceBinding.workspacePath))
					if (
						!exactAfterRead.freshness.fresh ||
						verifiedHead !== sourceSha ||
						verifiedTree !== treeSha ||
						observation.current.headRef !== sourceAfter.headRef
					) {
						candidateFreshnessReason =
							exactAfterRead.freshness.reason ??
							'Committed source HEAD/tree changed during Candidate observation.'
						sourceAfterFreshness = exactAfterRead.current
					} else {
						candidate = {
							id: randomUUID(),
							changeId: operation.changeId,
							operationId: operation.id,
							revisionId: operation.revisionId,
							sourceSha,
							baseSha,
							treeSha,
							assembledTreeSha: null,
							createdAt: new Date().toISOString(),
							evidenceRefs: [],
						}
						candidateReceipt = {
							id: randomUUID(),
							changeId: operation.changeId,
							operationId: operation.id,
							kind: 'candidate-admitted',
							sourceId: operation.expectedSource,
							baseId: operation.expectedBase,
							payload: {
								candidateId: candidate.id,
								executionId,
								resourceId: resource.id,
								invocationId: invocation.invocationId,
								attemptId: attempt.id,
								revisionId: operation.revisionId,
								sourceBeforeKey: source.beforeKey,
								sourceAfterKey: source.afterKey,
								candidateSourceKey: observation.freshness.sourceKey,
								workspacePath: workspaceBinding.workspacePath,
								branch: workspaceBinding.branch,
								destinationKey: args.destinationKey,
								inputApplicationKey: appliedSnapshot.snapshotKey,
								inputApplicationReceiptId,
								inputObservationKey,
								...(retained
									? {
											retainedCandidateId: retained.candidate.id,
											retainedPlanId: retained.plan.planId,
											retainedTransports: retained.transports,
										}
									: continuation.kind === 'continue'
										? { retainedTransports: inheritedTransports }
										: {}),
								freshEvidenceRequired: true,
								evidenceRefs: [],
							},
							createdAt: new Date().toISOString(),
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
			candidateFreshnessReason = candidateWriterShouldAdmit
				? null
				: 'Candidate admission binding changed before persistence.'
		}
		const stoppedAt = new Date().toISOString()
		const stopReceiptId = randomUUID()
		const stoppedClaim: WriterClaim = {
			...claim,
			executionId,
			phase: 'stopped',
			originalExitObserved: true,
			stdoutClosed: true,
			stderrClosed: true,
			stopReceiptId,
			checkpointId: stopReceiptId,
		}
		const execution: ExecutionRecord = {
			id: executionId,
			changeId: operation.changeId,
			operationId: operation.id,
			revisionId: operation.revisionId,
			attempt: attemptOrdinal,
			harness: selection.harness,
			instructions: selection.instructions,
			contextSnapshot,
			startedAt: invocation.startedAt,
			stoppedAt,
			outcome,
			metadata: {
				invocationId: invocation.invocationId,
				resourceId: resource.id,
				attemptId: attempt.id,
				exitCode,
				signal,
				transport: {
					path: transport.path,
					identity: transport.identity,
					finalSha256: transport.finalSha256 ?? null,
				},
				...(retained
					? {
							retainedCandidateId: retained.candidate.id,
							retainedPlanId: retained.plan.planId,
							retainedTransports: retained.transports,
						}
					: continuation.kind === 'continue'
						? { retainedTransports: inheritedTransports }
						: {}),
				sourceBefore,
				sourceAfter: sourceAfterFreshness,
				sourceComparison: source,
				configIdentity: selection.configIdentity,
				workspaceBinding: {
					...workspaceBinding,
					appliedInventory: [...appliedInventory],
					inputApplicationKey: appliedSnapshot.snapshotKey,
				},
				appliedInventory: [...appliedInventory],
				inputApplicationKey: appliedSnapshot.snapshotKey,
				inputApplicationReceiptId,
				inputApplicationExecutionId,
				configuredInputSelection: [...configuredInputSelection],
				currentAppliedInputObservations,
				inputObservationKey,
				outputStatus: outputRead.status,
				outputReason: outputRead.status === 'ready' ? null : outputRead.reason,
				...(dispute ? { implementationDispute: dispute } : {}),
				outputFailure:
					outputFailure instanceof Error
						? outputFailure.message
						: outputFailure === null
							? null
							: String(outputFailure),
				...(candidate
					? {
							candidateId: candidate.id,
							candidateSourceKey: candidateReceipt?.payload.candidateSourceKey ?? null,
							freshEvidenceRequired: true,
						}
					: candidateFreshnessReason
						? { candidateAdmissionFailure: candidateFreshnessReason }
						: {}),
			},
		}
		const admissionStopped = new Error(
			'Invocation stopped during terminal admission; roll back Candidate and retain actual child facts.',
		)
		try {
			await args.beforeTerminalAdmission?.()
			const persistTerminal = () =>
				args.store.withSession(async () => {
					const latestOperation = await args.store.read(operationSchema, operation.id)
					const latestChange = await args.store.read(changeSchema, operation.changeId)
					const latestAttempt = await args.store.read(attemptSchema, attempt.id)
					const latestResource = await args.store.read(resourceSchema, resource.id)
					const latestClaim = latestResource ? readWriterClaim(latestResource) : null
					// Stopped/no-Candidate admission and rollback retries own the same
					// exact active projection, not just its state/owner/metadata subset.
					if (
						retained &&
						(!latestResource ||
							!isDeepStrictEqual(
								JSON.parse(JSON.stringify(latestResource)),
								JSON.parse(JSON.stringify(activeResource)),
							))
					)
						throw new Error(
							'Retained terminal admission lost the exact active Resource projection; preserving last durable state.',
						)
					const terminalBindingsMatch = candidateTerminalBindingsMatch({
						operation: latestOperation,
						change: latestChange,
						attempt: latestAttempt,
						currentRevisionAdmitted: Boolean(
							latestOperation &&
							latestChange &&
							(await isCurrentOperationRevision(
								args.store,
								latestOperation,
								latestChange.activeRevisionId,
							)),
						),
						resource: latestResource,
						claim: latestClaim,
						transportPath: transport.path,
						expectedResourceId: resource.id,
						transportIdentity: transport.identity,
						expectedOperation: operation,
						expectedAttempt: attempt,
						expectedExecutionId: executionId,
						expectedInvocationId: invocation.invocationId,
						expectedAttemptOrdinal: attemptOrdinal,
						expectedDestinationKey: args.destinationKey,
						workspaceBinding,
						appliedInventory,
						inputApplicationKey: appliedSnapshot.snapshotKey,
					})
					const terminalStop =
						stopFlag.stopping ||
						Boolean(
							latestOperation &&
							(latestOperation.desiredControl !== 'running' ||
								latestOperation.status !== operation.status),
						)
					const finalAdmissionHold =
						!terminalStop && !terminalBindingsMatch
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
						: finalAdmissionHold
							? `execution-admission-hold: ${finalAdmissionHold}`
							: outcome
					const finalExecution: ExecutionRecord = {
						...execution,
						outcome: finalOutcome,
						metadata: {
							...execution.metadata,
							candidateId: candidate?.id ?? null,
							candidateSourceKey: candidateReceipt?.payload.candidateSourceKey ?? null,
							freshEvidenceRequired: candidate !== null,
							...(finalAdmissionHold
								? { candidateAdmissionFailure: null, finalAdmissionFailure: finalAdmissionHold }
								: {}),
							...(terminalStop ? { candidateAdmissionFailure: null } : {}),
							...(candidateFreshnessReason
								? { candidateAdmissionFailure: candidateFreshnessReason }
								: {}),
						},
					}
					const terminalReceipt: ReceiptRecord = {
						id: stopReceiptId,
						changeId: operation.changeId,
						operationId: operation.id,
						kind: 'execution-terminal',
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						payload: {
							executionId,
							resourceId: resource.id,
							invocationId: invocation.invocationId,
							attemptId: attempt.id,
							workspacePath: workspaceBinding.workspacePath,
							destinationKey: args.destinationKey,
							outcome: finalOutcome,
							stoppedAt,
							stdoutClosed: true,
							stderrClosed: true,
							outputStatus: outputRead.status,
							candidateId: candidate?.id ?? null,
							transport: {
								path: transport.path,
								identity: transport.identity,
								finalSha256: transport.finalSha256 ?? null,
							},
							inputApplicationKey: appliedSnapshot.snapshotKey,
							inputApplicationReceiptId,
							inputObservationKey,
							candidateSourceKey: candidateReceipt?.payload.candidateSourceKey ?? null,
							freshEvidenceRequired: candidate !== null,
						},
						createdAt: stoppedAt,
					}
					const resourceReceipt: ReceiptRecord = {
						id: randomUUID(),
						changeId: operation.changeId,
						operationId: operation.id,
						kind: 'execution-resource-stopped',
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						payload: {
							executionId,
							resourceId: resource.id,
							outcome: finalOutcome,
							sourceKey: source.afterKey,
							stopReceiptId: terminalReceipt.id,
							candidateId: candidate?.id ?? null,
						},
						createdAt: stoppedAt,
					}
					const terminalResource = retained ? latestResource! : activeResource
					const finalResource: ResourceRecord = {
						...terminalResource,
						executionId,
						state: candidate !== null ? 'released' : 'held',
						metadata: {
							...terminalResource.metadata,
							claim: stoppedClaim,
							transport: {
								path: transport.path,
								identity: transport.identity,
								finalSha256: transport.finalSha256 ?? null,
							},
						},
						updatedAt: stoppedAt,
					}
					if (candidate) {
						if (!terminalBindingsMatch)
							throw new Error('Candidate execution binding changed before atomic terminal admission.')
						await assertRetainedTransport()
						if (
							JSON.stringify(await observeAppliedInputContents(appliedSnapshot)) !==
							JSON.stringify(currentAppliedInputObservations)
						)
							throw new Error('Applied inputs changed before atomic Candidate admission.')
						const finalSource = await observeCandidateSourceFreshness({
							git: args.git,
							workspacePath: workspaceBinding.workspacePath,
							observed: sourceAfterFreshness,
							transportPaths: sourceExemptions,
						})
						const finalHead = finalSource.current.head
						const finalTree = await args.git.resolveRef('HEAD^{tree}', workspaceBinding.workspacePath)
						if (
							!finalSource.freshness.fresh ||
							finalHead !== candidate.sourceSha ||
							finalTree !== candidate.treeSha ||
							candidate.changeId !== operation.changeId ||
							candidate.revisionId !== operation.revisionId ||
							candidate.sourceSha !== finalSource.current.head ||
							candidate.baseSha !== operation.expectedBase
						)
							throw new Error(
								finalSource.freshness.reason ??
									'Candidate source/base/revision changed before atomic terminal admission.',
							)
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
					await args.store.appendReceiptAndTransition(
						resourceSchema,
						resource.id,
						retained
							? terminalResource
							: {
									state: 'active',
									ownerInvocationId: invocation.invocationId,
									metadata: activeResource.metadata,
								},
						resourceReceipt,
						() => {
							if (stopFlag.stopping && !terminalStop) throw admissionStopped
							return finalResource
						},
					)
					if (stopFlag.stopping && !terminalStop) throw admissionStopped
					return {
						execution: finalExecution,
						resource: finalResource,
						verdict,
						source,
						stopRequested,
						transport,
						candidate,
					}
				})
			try {
				const committed = await persistTerminal()
				// The real adapter commit is terminal admission. A signal while it
				// commits cannot roll back an immutable Candidate; stop downstream.
				return stopFlag.stopping ? { ...committed, stopRequested: true } : committed
			} catch (error) {
				if (error !== admissionStopped) throw error
				// Same actual execution/exit/pipe facts; no new writer or allowance.
				const committed = await persistTerminal()
				return stopFlag.stopping ? { ...committed, stopRequested: true } : committed
			}
		} catch (error) {
			if (retained) throw error
			await persistUnknownClaim(
				args.store,
				operation,
				resource,
				activeResource,
				{
					...claim,
					executionId,
					phase: 'unknown',
					originalExitObserved: true,
					stdoutClosed: true,
					stderrClosed: true,
					checkpointId: stopReceiptId,
				},
				error,
				transport,
			)
			throw new Error(
				`Execution stopped but terminal/resource persistence failed; resource remains held: ${error instanceof Error ? error.message : String(error)}`,
				{ cause: error },
			)
		}
	} catch (error) {
		if (!retained) throw error
		try {
			await persistExactUnknownClaim(
				args.store,
				operation,
				resource,
				activeResource,
				{
					...claim,
					executionId,
					phase: 'unknown',
					originalExitObserved,
					stdoutClosed: stdoutEndObserved,
					stderrClosed: stderrEndObserved,
					stopReceiptId: null,
				},
				error,
				{ launchInvoked: true, childHandleObserved: true, exitCode: observedExitCode, signal: observedSignal },
			)
		} catch (persistenceError) {
			throw aggregatePrimaryExecutionRefusal(
				error,
				persistenceError,
				`Primary retained attempted-child refusal: ${error instanceof Error ? error.message : String(error)}; exact unknown checkpoint/held transition unproven.`,
			)
		}
		throw error
	}
}

function aggregatePrimaryExecutionRefusal(
	primaryError: unknown,
	persistenceError: unknown,
	message: string,
): AggregateError {
	return new AggregateError([primaryError, persistenceError], message, { cause: primaryError })
}

if (import.meta.vitest) {
	const { describe, expect, test } = import.meta.vitest
	describe('terminal persistence error provenance', () => {
		test('preserves original refusal as AggregateError.cause and retains both failures in order', () => {
			const primary = new Error('writer refusal')
			const persistence = new Error('terminal write failed')
			const aggregate = aggregatePrimaryExecutionRefusal(primary, persistence, 'terminal admission held')
			expect(aggregate).toBeInstanceOf(AggregateError)
			expect(aggregate.errors).toEqual([primary, persistence])
			expect(aggregate.cause).toBe(primary)
		})
	})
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
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	resource: ResourceRecord
	executionId: string
	invocation: InvocationContext
	selection: ExecutionLaunchSelection | undefined
	contextSnapshot: Record<string, unknown>
	transport: OwnedTransportReceipt | undefined
	sourceBefore: SourceStateObservation | undefined
	cause: unknown
}): Promise<void> {
	const { store, operation, attempt, resource, executionId, invocation } = args
	const stoppedAt = new Date().toISOString(),
		stopReceiptId = randomUUID()
	const evidence = {
		kind: 'never-launched',
		launchInvoked: false,
		childHandleObserved: false,
		childExitObserved: false,
		streamsCreated: false,
	}
	await store.withSession(async () => {
		const [current, currentOperation, currentAttempt] = await Promise.all([
			store.read(resourceSchema, resource.id),
			store.read(operationSchema, operation.id),
			store.read(attemptSchema, attempt.id),
		])
		const claim = current ? readWriterClaim(current) : null
		const {
			attemptCount: _beforeCount,
			updatedAt: _beforeTime,
			desiredControl: _beforeControl,
			...beforeStable
		} = operation
		const {
			attemptCount: _count,
			updatedAt: _time,
			desiredControl: _control,
			...currentStable
		} = currentOperation ?? {}
		if (
			!current ||
			JSON.stringify(current) !== JSON.stringify(resource) ||
			!currentOperation ||
			JSON.stringify(beforeStable) !== JSON.stringify(currentStable) ||
			currentOperation.attemptCount !== attempt.ordinal ||
			JSON.stringify(currentAttempt) !== JSON.stringify(attempt) ||
			!claim ||
			current.ownerInvocationId !== invocation.invocationId ||
			claim.invocationId !== invocation.invocationId ||
			claim.ownerPid !== process.pid ||
			claim.ownerStartedAt !== invocation.startedAt ||
			claim.executionId !== executionId ||
			claim.attemptId !== attempt.id ||
			claim.revisionId !== operation.revisionId ||
			claim.workspacePath !== current.path ||
			claim.destinationKey !== current.metadata.destinationKey ||
			(current.state !== 'reserved' && current.state !== 'active')
		)
			throw new Error(
				'Never-launched refusal no longer owns the exact current Resource/Attempt/Operation; preserving durable state.',
			)
		const stoppedClaim: WriterClaim = {
			...claim,
			executionId,
			phase: 'stopped',
			originalExitObserved: false,
			stdoutClosed: false,
			stderrClosed: false,
			stopReceiptId,
			checkpointId: stopReceiptId,
		}
		const reason = args.cause instanceof Error ? args.cause.message : String(args.cause)
		const execution: ExecutionRecord = {
			id: executionId,
			changeId: operation.changeId,
			operationId: operation.id,
			revisionId: operation.revisionId,
			attempt: attempt.ordinal,
			harness: args.selection?.harness ?? {},
			instructions: args.selection?.instructions ?? '',
			contextSnapshot: args.contextSnapshot,
			startedAt: invocation.startedAt,
			stoppedAt,
			outcome: 'never-launched',
			metadata: {
				invocationId: invocation.invocationId,
				resourceId: current.id,
				attemptId: attempt.id,
				cessationEvidence: evidence,
				ownerPid: claim.ownerPid,
				ownerStartedAt: claim.ownerStartedAt,
				refusalReason: reason,
				selectionResolved: args.selection !== undefined,
				configIdentity: args.selection?.configIdentity ?? null,
				workspaceBinding: current.metadata.workspaceBinding,
				inputApplicationReceiptId: current.metadata.inputApplicationReceiptId,
				inputApplicationKey: current.metadata.inputApplicationKey,
				...(args.transport ? { transport: args.transport } : {}),
				...(args.sourceBefore ? { sourceBefore: args.sourceBefore } : {}),
			},
		}
		const terminal: ReceiptRecord = {
			id: stopReceiptId,
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'execution-terminal',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			createdAt: stoppedAt,
			payload: {
				executionId,
				resourceId: current.id,
				invocationId: invocation.invocationId,
				attemptId: attempt.id,
				revisionId: operation.revisionId,
				workspacePath: current.path,
				destinationKey: claim.destinationKey,
				outcome: execution.outcome,
				stoppedAt,
				ownerPid: claim.ownerPid,
				ownerStartedAt: claim.ownerStartedAt,
				noChildLaunched: true,
				originalExitObserved: false,
				stdoutClosed: false,
				stderrClosed: false,
				cessationEvidence: evidence,
				candidateId: null,
				refusalReason: reason,
			},
		}
		const stopped: ReceiptRecord = {
			id: randomUUID(),
			changeId: operation.changeId,
			operationId: operation.id,
			kind: 'execution-resource-stopped',
			sourceId: operation.expectedSource,
			baseId: operation.expectedBase,
			createdAt: stoppedAt,
			payload: { resourceId: current.id, executionId, stopReceiptId, cessationEvidence: evidence },
		}
		const held: ResourceRecord = {
			...current,
			executionId,
			state: 'held',
			updatedAt: stoppedAt,
			metadata: { ...current.metadata, claim: stoppedClaim, cessationEvidence: evidence },
		}
		await store.insertImmutable(executionSchema, execution)
		await store.insertImmutable(receiptSchema, terminal)
		await store.appendReceiptAndTransition(
			resourceSchema,
			current.id,
			{
				state: current.state,
				ownerInvocationId: current.ownerInvocationId,
				executionId: current.executionId,
				path: current.path,
				branch: current.branch,
				metadata: current.metadata,
			},
			stopped,
			() => held,
		)
		const saved = await Promise.all([
			store.read(executionSchema, executionId),
			store.read(receiptSchema, terminal.id),
			store.read(receiptSchema, stopped.id),
			store.read(resourceSchema, current.id),
		])
		// Repo returns JSON records with adapter-owned prototypes/field order.
		// Compare every JSON value, not JS allocation identity/prototypes.
		if (
			!isDeepStrictEqual(
				JSON.parse(JSON.stringify(saved)),
				JSON.parse(JSON.stringify([execution, terminal, stopped, held])),
			)
		)
			throw new Error('Never-launched immutable terminal/held transition failed exact readback.')
	})
}

async function persistExactUnknownClaim(
	store: WorkflowStore,
	operation: OperationRecord,
	resource: ResourceRecord,
	active: ResourceRecord,
	claim: WriterClaim,
	cause: unknown,
	childFacts?: Record<string, unknown>,
): Promise<void> {
	const checkpointId = claim.checkpointId ?? randomUUID()
	const unknownClaim: WriterClaim = { ...claim, phase: 'unknown', checkpointId }
	const receipt: ReceiptRecord = {
		id: checkpointId,
		changeId: operation.changeId,
		operationId: operation.id,
		kind: 'execution-writer-unknown',
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload: {
			resourceId: resource.id,
			executionId: unknownClaim.executionId,
			invocationId: unknownClaim.invocationId,
			revisionId: unknownClaim.revisionId,
			attemptId: unknownClaim.attemptId,
			workspacePath: unknownClaim.workspacePath,
			destinationKey: unknownClaim.destinationKey,
			claim: unknownClaim,
			...(childFacts ? { childFacts } : {}),
			reason: cause instanceof Error ? cause.message : String(cause),
		},
		createdAt: new Date().toISOString(),
	}
	await store.withSession(async () => {
		const current = await store.read(resourceSchema, resource.id)
		const owned = current ? readWriterClaim(current) : null
		if (
			!current ||
			JSON.stringify(current) !== JSON.stringify(active) ||
			!owned ||
			current.ownerInvocationId !== claim.invocationId ||
			owned.invocationId !== claim.invocationId ||
			owned.ownerPid !== claim.ownerPid ||
			owned.ownerStartedAt !== claim.ownerStartedAt ||
			owned.executionId !== claim.executionId ||
			owned.attemptId !== claim.attemptId ||
			owned.revisionId !== claim.revisionId ||
			owned.workspacePath !== claim.workspacePath ||
			owned.destinationKey !== claim.destinationKey
		)
			throw new Error(
				'Unknown-writer persistence lost the exact current owner/Resource claim; preserving last durable state.',
			)
		const held: ResourceRecord = {
			...current,
			state: 'held',
			metadata: { ...current.metadata, claim: unknownClaim },
			updatedAt: receipt.createdAt,
		}
		await store.appendReceiptAndTransition(
			resourceSchema,
			resource.id,
			{
				state: current.state,
				ownerInvocationId: current.ownerInvocationId,
				executionId: current.executionId,
				path: current.path,
				branch: current.branch,
				metadata: current.metadata,
			},
			receipt,
			() => held,
		)
		if (
			JSON.stringify(await store.read(resourceSchema, resource.id)) !== JSON.stringify(held) ||
			JSON.stringify(await store.read(receiptSchema, receipt.id)) !== JSON.stringify(receipt)
		)
			throw new Error('Unknown-writer held transition failed exact readback.')
	})
}

async function persistUnknownClaim(
	store: WorkflowStore,
	operation: OperationRecord,
	resource: ResourceRecord,
	active: ResourceRecord,
	claim: WriterClaim,
	cause: unknown,
	transport?: OwnedTransportReceipt,
): Promise<void> {
	const checkpointId = claim.checkpointId ?? randomUUID()
	const unknownClaim: WriterClaim = { ...claim, phase: 'unknown', checkpointId }
	const receipt: ReceiptRecord = {
		id: checkpointId,
		changeId: operation.changeId,
		operationId: operation.id,
		kind: 'execution-writer-unknown',
		sourceId: operation.expectedSource,
		baseId: operation.expectedBase,
		payload: {
			resourceId: resource.id,
			executionId: unknownClaim.executionId,
			invocationId: unknownClaim.invocationId,
			revisionId: unknownClaim.revisionId,
			attemptId: unknownClaim.attemptId,
			workspacePath: unknownClaim.workspacePath,
			destinationKey: unknownClaim.destinationKey,
			claim: unknownClaim,
			...(transport?.finalSha256 ? { transport } : {}),
			reason: cause instanceof Error ? cause.message : String(cause),
		},
		createdAt: new Date().toISOString(),
	}
	const state = active.state as 'reserved' | 'active' | 'held' | 'released'
	try {
		await store.appendReceiptAndTransition(
			resourceSchema,
			resource.id,
			{ state, ownerInvocationId: active.ownerInvocationId },
			receipt,
			(current) => ({
				...current,
				state: 'held' as const,
				metadata: { ...current.metadata, claim: unknownClaim },
				updatedAt: new Date().toISOString(),
			}),
		)
	} catch {
		/* Preserve the last durable claim; never treat failed persistence as acknowledgment. */
	}
}

function digest(bytes: Buffer): string {
	return createHash('sha256').update(bytes).digest('hex')
}

async function fileIdentity(filePath: string): Promise<{ dev: number; ino: number }> {
	const value = await lstat(filePath)
	if (!value.isFile() || value.isSymbolicLink())
		throw new Error(`Execution transport is not a regular file: ${filePath}`)
	return { dev: value.dev, ino: value.ino }
}

async function createExecutionTransport(args: {
	worktree: string
	executionId: string
	operationId: string
	revisionId: string
	sourceId: string | null
	baseId: string | null
	instructions: string
	contextSnapshot: Record<string, unknown>
	harness: Record<string, unknown>
}): Promise<OwnedTransportReceipt> {
	const executionPrefix = path.join(args.worktree, '.trowel', 'executions', args.executionId)
	const target = path.join(executionPrefix, `turn-out-${randomUUID()}.json`)
	await mkdir(path.dirname(executionPrefix), { recursive: true })
	await mkdir(executionPrefix, { recursive: false })
	const initialText = JSON.stringify(
		{
			schema: 'trowel.execution-output.v1',
			executionId: args.executionId,
			operationId: args.operationId,
			revisionId: args.revisionId,
			sourceId: args.sourceId,
			baseId: args.baseId,
			instructions: args.instructions,
			contextSnapshot: args.contextSnapshot,
			harness: args.harness,
			verdict: null,
		},
		null,
		2,
	)
	const handle = await open(target, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600)
	try {
		await handle.writeFile(initialText, 'utf8')
	} finally {
		await handle.close()
	}
	const bytes = await readFile(target)
	return {
		executionId: args.executionId,
		path: target,
		identity: await fileIdentity(target),
		initialSha256: digest(bytes),
	}
}

function transportExemption(receipt: OwnedTransportReceipt): SourceTransportExemption {
	return { path: receipt.path, executionId: receipt.executionId, identity: receipt.identity }
}

async function readExecutionTransport(
	receipt: OwnedTransportReceipt,
	operation: Pick<OperationRecord, 'id' | 'revisionId' | 'expectedSource' | 'expectedBase'>,
): Promise<TransportReadResult> {
	let current: { dev: number; ino: number }
	let bytes: Buffer
	try {
		current = await fileIdentity(receipt.path)
		bytes = await readFile(receipt.path)
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT')
			return { status: 'missing', reason: `Execution output is missing: ${receipt.path}` }
		return { status: 'malformed', reason: error instanceof Error ? error.message : String(error) }
	}
	if (current.dev !== receipt.identity.dev || current.ino !== receipt.identity.ino)
		return { status: 'stale', reason: `Execution output file identity changed: ${receipt.path}` }
	// A malformed result is not success, but its stopped physical bytes still
	// need immutable provenance before a later mechanical continuation.
	const finalDigest = digest(bytes)
	try {
		await readPhysicalTransport(
			{
				path: receipt.path,
				identity: receipt.identity,
				sha256: finalDigest,
				label: 'Stopped execution transport',
			},
			() => undefined,
		)
		receipt.finalSha256 = finalDigest
	} catch (error) {
		return { status: 'stale', reason: error instanceof Error ? error.message : String(error) }
	}
	let object: ExecutionTransportValue
	try {
		object = validateJson(executionOutputPipe, bytes.toString('utf8'), 'Execution output rejected')
	} catch (error) {
		return { status: 'malformed', reason: error instanceof Error ? error.message : String(error) }
	}
	if (object.executionId !== receipt.executionId)
		return { status: 'stale', reason: 'Execution output belongs to a different execution.' }
	if (
		object.operationId !== operation.id ||
		object.revisionId !== operation.revisionId ||
		object.sourceId !== operation.expectedSource ||
		object.baseId !== operation.expectedBase
	)
		return { status: 'stale', reason: 'Execution output operation, revision, source, or base binding changed.' }
	receipt.finalSha256 = digest(bytes)
	return { status: 'ready', output: object, sha256: receipt.finalSha256 }
}

export async function cleanupExecutionTransport(receipt: OwnedTransportReceipt): Promise<boolean> {
	try {
		const current = await readFile(receipt.path)
		const currentIdentity = await fileIdentity(receipt.path)
		if (
			currentIdentity.dev !== receipt.identity.dev ||
			currentIdentity.ino !== receipt.identity.ino ||
			digest(current) !== (receipt.finalSha256 ?? receipt.initialSha256)
		)
			return false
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
	constructor(stream: OutputChannel, append: OutputAppender) {
		this.stream = stream
		this.append = append
	}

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
		} catch (error) {
			this.#failed = error
			throw error
		}
	}
}

export class RepoOutputRouter {
	readonly stdout: BoundedOutputChannel
	readonly stderr: BoundedOutputChannel
	constructor(append: OutputAppender) {
		this.stdout = new BoundedOutputChannel('stdout', append)
		this.stderr = new BoundedOutputChannel('stderr', append)
	}
	async write(stream: OutputChannel, chunk: Buffer | string): Promise<void> {
		await (stream === 'stdout' ? this.stdout : this.stderr).write(chunk)
	}
	async close(): Promise<void> {
		await Promise.all([this.stdout.close(), this.stderr.close()])
	}
}

type HarnessOutputBridge = Writable & { channel(stream: OutputChannel): Writable; finish(): Promise<void> }

export function createHarnessOutputBridge(router: RepoOutputRouter): HarnessOutputBridge {
	const makeChannel = (stream: OutputChannel): Writable =>
		new Writable({
			write(chunk, _encoding, callback) {
				void (async () => {
					let error: Error | undefined
					try {
						await router.write(stream, chunk)
					} catch (cause) {
						error = cause as Error
					}
					process.nextTick(callback, error)
				})()
			},
			final(callback) {
				void (async () => {
					let error: Error | undefined
					try {
						await (stream === 'stdout' ? router.stdout : router.stderr).close()
					} catch (cause) {
						error = cause as Error
					}
					process.nextTick(callback, error)
				})()
			},
		})
	const stdout = makeChannel('stdout')
	const stderr = makeChannel('stderr')
	let finishPromise: Promise<void> | null = null
	const finish = (): Promise<void> => {
		if (!finishPromise)
			finishPromise = Promise.all([finishWritable(stdout), finishWritable(stderr)]).then(() => router.close())
		return finishPromise
	}
	return Object.assign(stdout, {
		channel: (stream: OutputChannel) => (stream === 'stdout' ? stdout : stderr),
		finish,
	})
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

export function compareCandidateSource(
	before: SourceStateObservation,
	after: SourceStateObservation,
	actor: SourceActor,
): SourceComparison {
	return compareSourceObservations(before, after, actor)
}
