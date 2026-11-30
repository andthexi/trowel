import { spawn, type ChildProcess } from 'node:child_process'
import { createHash, randomUUID } from 'node:crypto'
import { lstat, realpath } from 'node:fs/promises'
import path from 'node:path'
import type { Readable } from 'node:stream'
import { StringDecoder } from 'node:string_decoder'
import { isDeepStrictEqual } from 'node:util'

import { PipeError, v } from 'valleyed'

import { compareSourceObservations, sourceStateKey } from './candidate-source.ts'
import { appliedInputObservationsPipe, producerTransportExemptions, readProducerTransport, readProducerTransportChain, type ProducerTransportChain } from './execution-transports.ts'
import { assertOwningExecutionConfig, resolveActualExecutionWorkspaceBinding, type ExecutionWorkspaceBinding } from './execution.ts'
import { acknowledgedGateCommands, assertGateCommandHistory } from './gate-command-history.ts'
import { gatePhases, type GatePhase } from './gate-phase.ts'
import type { OperationGateContext } from './operations.ts'
import {
	assertNoConflictingClaims,
	isExactHumanConfirmationReceipt,
	isExactUnknownWriterCheckpoint,
	newWriterClaim,
	readWriterClaim,
	withInvocationClaim,
	gateProducerProjection,
	readHistoricalGateProducer,
	type InvocationContext,
	type WriterClaim,
} from './ownership.ts'
import { isCurrentOperationRevision } from './revisions.ts'
import { observeAppliedInputContents, parseInputApplicationSnapshot, type AppliedInputObservation, type InputApplicationSnapshot } from './worktrees.ts'
import { loadConfig, pathForProject, resolveStoragePath } from '../config/config.ts'
import {
	attemptSchema,
	candidateSchema,
	changeSchema,
	executionSchema,
	gateSchema,
	maximumOutputChunkBytes,
	outputChunkSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	resourcePipe,
	revisionSchema,
	validateStoredRecord,
	type AttemptRecord,
	type CandidateRecord,
	type ChangeRecord,
	type ExecutionRecord,
	type GateRecord,
	type OperationRecord,
	type OutputChunkRecord,
	type ResourceRecord,
	type RevisionRecord,
	type ReceiptRecord,
	type ImmutableSchema,
	type StoredRecord,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import type { SourceTransportExemption } from '../utils/git-ops.ts'
import { createRepoGit, observeGitSourceState } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { validateJson } from '../utils/parse-json.ts'

export { gatePhases, type GatePhase } from './gate-phase.ts'

const admissionPipe = v.object({
	admissible: v.boolean(),
	reason: v.nullable(v.string()),
	requestedStop: v.optional(v.boolean()),
})
type Admission = { admissible: boolean; reason: string | null; requestedStop?: boolean }
const readAdmission = v.compile(v.merge(v.record(v.in(['admissible', 'reason', 'requestedStop'] as const), v.any()), admissionPipe))
const gatePhasePipe = v.in(gatePhases)
const validateGatePhase = v.compile(gatePhasePipe)

export type GateRunRequest = {
	/** Host-selected persisted candidate and consumed Attempt; shell policy cannot select either. */
	candidateId: string
	attemptId: string
	/** Host-selected phase, independent of the persisted Operation kind. */
	step: GatePhase
	/** Explicit owner project root; never inferred from the candidate checkout. */
	projectRoot: string
	/** Candidate's committed Git workspace. */
	workspace: string
	store: WorkflowStore
	/** Exact host-selected immutable Gate row to consider; history is never selected implicitly. */
	reuseGateId?: string
	/** Explicit retry always launches the full ordered policy from command 1. */
	retry?: boolean
	signal?: AbortSignal
}

export type OutputAppendFailure = {
	chunk: OutputChunkRecord
	persistence: 'unknown'
	error: string
}

export type GateCommandFailureEvidence = {
	index: number
	command: string
	status: 'passed' | 'failed' | 'interrupted' | 'unknown'
	exitCode: number | null
	signal: string | null
	spawnError: string | null
	streamError: string | null
	stdoutComplete: boolean
	stderrComplete: boolean
	sourceBeforeKey: string | null
	sourceAfterKey: string | null
	sourceChangedPaths: string[]
	sourceChangedPathCount: number | null
	sourceChangedPathsTruncated: boolean | null
	sourceRefOrIndexChanged: boolean | null
	admission: Admission | null
}

/** Mechanical evidence only; downstream S5 may classify domain cause. */
export type GateFailureEvidence = {
	kind: 'gate-failure-evidence.v1'
	category: 'verified-command-failure' | 'process-protocol-failure' | 'source-violation' | 'interrupted' | 'admission-hold' | 'output-incomplete' | 'unknown'
	gateId: string
	executionId: string
	candidateId: string
	step: string
	outcome: string | null
	finalAdmission: Admission
	commands: GateCommandFailureEvidence[]
	persistedOutputChunkIds: string[]
	persistedOutputComplete: boolean
	appendFailures: Array<{ stream: 'stdout' | 'stderr'; sequence: string; persistence: 'unknown'; error: string; payloadStatus: 'not-known-persisted' }>
}

export type GateRunResult = {
	gate: GateRecord
	executionId: string
	outputAppendFailures: OutputAppendFailure[]
	reused: boolean
	reuseMissReason: string | null
	failureEvidence: GateFailureEvidence | null
	/** Invocation stop intent is not a rewrite of a committed immutable Gate. */
	stopRequested?: boolean
}

type GateContext = {
	TROWEL_GATE_STEP: GatePhase
	TROWEL_CHANGE_ID: string
	TROWEL_OPERATION_ID: string
	TROWEL_SLICE_IDS: string
	TROWEL_CANDIDATE_SHA: string
	TROWEL_REVISION_ID: string
	TROWEL_BASE_SHA?: string
}

type StreamEvidence = { chunkCount: number; firstSequence: string | null; lastSequence: string | null; totalBytes: number; retainedBytes: number; complete: boolean }
type CommandOutputEvidence = { stdout: StreamEvidence; stderr: StreamEvidence; appendFailures: OutputAppendFailure[] }
type ShellResult = {
	exitCode: number | null
	signal: string | null
	aborted: boolean
	spawnError: string | null
	streamError: string | null
	stopReason: 'signal' | 'control' | 'binding' | 'read-failure' | null
	stopAdmission: Admission | null
	output: CommandOutputEvidence
}
type StreamState = { totalBytes: number; retainedBytes: number; chunkCount: number; firstSequence: string | null; sequence: bigint }
function parseAdmission(value: unknown): Admission | null {
	const result = readAdmission(value)
	if (result instanceof PipeError) return null
	return result
}

function isValidStreamEvidence(value: unknown): value is Record<string, unknown> {
	if (!isRecord(value) || !Number.isSafeInteger(value.chunkCount) || (value.chunkCount as number) < 0
		|| !Number.isSafeInteger(value.totalBytes) || (value.totalBytes as number) < 0
		|| !Number.isSafeInteger(value.retainedBytes) || (value.retainedBytes as number) < 0
		|| (value.retainedBytes as number) > (value.totalBytes as number)
		|| typeof value.complete !== 'boolean' || typeof value.firstSequence !== 'string' && value.firstSequence !== null
		|| typeof value.lastSequence !== 'string' && value.lastSequence !== null) return false
	const first = value.firstSequence
	const last = value.lastSequence
	if (value.chunkCount === 0) return first === null && last === null
	if (typeof first !== 'string' || !/^[1-9][0-9]*$/.test(first) || typeof last !== 'string' || !/^[1-9][0-9]*$/.test(last)) return false
	return BigInt(last) - BigInt(first) + 1n === BigInt(value.chunkCount as number)
		&& (value.complete !== true || value.retainedBytes === value.totalBytes)
}

function isValidAppendFailureEvidence(value: unknown): boolean {
	if (!isRecord(value) || value.persistence !== 'unknown' || typeof value.error !== 'string' || !isRecord(value.chunk)) return false
	const chunk = value.chunk
	return typeof chunk.id === 'string' && typeof chunk.changeId === 'string' && typeof chunk.executionId === 'string'
		&& (chunk.stream === 'stdout' || chunk.stream === 'stderr')
		&& typeof chunk.sequence === 'string' && /^[1-9][0-9]*$/.test(chunk.sequence)
		&& chunk.payload === '[retained in bounded failure record]' && Number.isSafeInteger(chunk.encodedBytes)
		&& typeof chunk.createdAt === 'string'
}

class TerminalInsertInterrupted extends Error {
	constructor() {
		super('Gate request was interrupted while terminal evidence was being written.')
		this.name = 'TerminalInsertInterrupted'
	}
}

class TerminalPolicyChanged extends Error {}
const terminalFenceTestSeam: { beforeAdmission: (() => Promise<void>) | null } = { beforeAdmission: null }

const predecessorClaimFields = {
	invocationId: resourceSchema.fields.id.pipe, ownerPid: v.number().pipe(v.int()).pipe(v.gte(1)), ownerStartedAt: executionSchema.fields.startedAt.pipe,
	executionId: executionSchema.fields.id.pipe, revisionId: revisionSchema.fields.id.pipe, resourceId: resourceSchema.fields.id.pipe,
	operationId: operationSchema.fields.id.pipe, attemptId: attemptSchema.fields.id.pipe, workspacePath: v.string(), destinationKey: v.string(),
	humanStoppedConfirmed: v.optional(v.is(false as const)), checkpointId: v.optional(receiptSchema.fields.id.pipe), humanConfirmationReceiptId: v.optional(receiptSchema.fields.id.pipe),
}
const predecessorClaimPipe = v.discriminate((claim) => claim.phase, {
	reserved: v.object({ ...predecessorClaimFields, phase: v.is('reserved' as const), originalExitObserved: v.is(false as const), stdoutClosed: v.is(false as const), stderrClosed: v.is(false as const), stopReceiptId: v.is(null) }),
	stopped: v.object({ ...predecessorClaimFields, phase: v.is('stopped' as const), originalExitObserved: v.is(true as const), stdoutClosed: v.is(true as const), stderrClosed: v.is(true as const), stopReceiptId: receiptSchema.fields.id.pipe }),
})

const predecessorStreamPipe = v.object({
	chunkCount: v.number().pipe(v.int()).pipe(v.gte(0)), firstSequence: v.nullable(v.string()), lastSequence: v.nullable(v.string()),
	totalBytes: v.number().pipe(v.int()).pipe(v.gte(0)), retainedBytes: v.number().pipe(v.int()).pipe(v.gte(0)), complete: v.is(true as const),
})
const predecessorAckPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe, gateId: gateSchema.fields.id.pipe, executionId: executionSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe, invocationId: resourceSchema.fields.id.pipe, workspacePath: v.string(), destinationKey: v.string(),
	commandIndex: v.number().pipe(v.int()).pipe(v.gte(0)), exitCode: v.nullable(v.number().pipe(v.int())), signal: v.nullable(v.string()),
	stdoutClosed: v.is(true as const), stderrClosed: v.is(true as const), outputPersistenceComplete: v.is(true as const), originalExitObserved: v.is(true as const),
	stdout: predecessorStreamPipe, stderr: predecessorStreamPipe, candidateId: candidateSchema.fields.id.pipe,
})
const predecessorLaunchPipe = v.object({
	resourceId: resourceSchema.fields.id.pipe, gateId: gateSchema.fields.id.pipe, executionId: executionSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe, invocationId: resourceSchema.fields.id.pipe, workspacePath: v.string(), destinationKey: v.string(),
	commandIndex: v.number().pipe(v.int()).pipe(v.gte(0)), priorResourceSnapshot: resourcePipe,
})

async function checkCurrentGatePolicy(store: WorkflowStore, projectRoot: string, configPath: string, policy: readonly string[]): Promise<Admission> {
	try {
		const current = await assertOwningExecutionConfig(store, projectRoot)
		if (path.resolve(current.projectRoot) !== projectRoot || current.loaded[0]?.path !== configPath
			|| JSON.stringify(current.config.work.gate) !== JSON.stringify(policy))
			return { admissible: false, reason: 'Owning project Gate policy changed during verification.' }
		return { admissible: true, reason: null }
	} catch (error) {
		return { admissible: false, reason: `Owning project Gate policy could not be observed: ${errorText(error)}` }
	}
}

type ProducerAdmission = {
	kind: 's3-producer'
	candidate: CandidateRecord
	operation: OperationRecord
	change: ChangeRecord
	revision: RevisionRecord
	attempt: AttemptRecord
	resource: ResourceRecord | null
	execution: ExecutionRecord | null
	inputs: InputApplicationSnapshot
	inputObservations: AppliedInputObservation[]
	inputObservationKey: string
	workspaceBinding: ExecutionWorkspaceBinding
	transport: SourceTransportExemption | null
	chain?: ProducerTransportChain
	startedSourceSha: string
	candidateReceiptId: string | null
	terminalReceiptId: string | null
}
type PersistArgs = {
	store: WorkflowStore
	candidate: CandidateRecord
	executionId: string
	stream: 'stdout' | 'stderr'
	state: StreamState
	text: string
	failures: OutputAppendFailure[]
	onAppendFailure: () => void
}

/** Run the owning project's ordered verification policy against one admitted candidate. */
export async function runCandidateGates(request: GateRunRequest): Promise<GateRunResult> {
	if (request.signal?.aborted) throw new Error('Gate request was already interrupted before candidate admission.')
	const controller = new AbortController()
	const abortInvocation = (): void => controller.abort()
	request.signal?.addEventListener('abort', abortInvocation, { once: true })
	process.on('SIGINT', abortInvocation)
	if (request.signal?.aborted) abortInvocation()
	try {
		const committed = await withGitReadController(() => withInvocationClaim(request.store,
			(invocation) => runCandidateGatesWithinClaim({ ...request, signal: controller.signal }, invocation)))
		return controller.signal.aborted ? { ...committed, stopRequested: true } : committed
	} finally {
		request.signal?.removeEventListener('abort', abortInvocation)
		process.removeListener('SIGINT', abortInvocation)
	}
}

function gateReuseIdentity(binding: ProducerAdmission, request: GateRunRequest, projectRoot: string, configPath: string, policySha256: string) {
	const { candidate, operation, attempt } = binding
	const context: GateContext = {
		TROWEL_GATE_STEP: request.step,
		TROWEL_CHANGE_ID: candidate.changeId,
		TROWEL_OPERATION_ID: candidate.operationId,
		TROWEL_SLICE_IDS: JSON.stringify(operation.sliceIds),
		TROWEL_CANDIDATE_SHA: candidate.sourceSha,
		TROWEL_REVISION_ID: candidate.revisionId,
		...(candidate.baseSha === null ? {} : { TROWEL_BASE_SHA: candidate.baseSha }),
	}
	const frozenInputs = {
		candidateId: candidate.id,
		candidateSha: candidate.sourceSha,
		startedSourceSha: binding.startedSourceSha,
		baseSha: candidate.baseSha,
		revisionId: candidate.revisionId,
		attemptId: attempt.id,
		attemptOrdinal: attempt.ordinal,
		workspaceBinding: binding.workspaceBinding,
		inputApplicationKey: binding.inputs.snapshotKey,
		inputApplicationReceiptId: binding.kind === 's3-producer' ? binding.resource?.metadata.inputApplicationReceiptId ?? null : null,
		inputApplicationExecutionId: binding.kind === 's3-producer' ? binding.resource?.metadata.inputApplicationExecutionId ?? null : null,
		inputInventory: [...binding.inputs.configuredSelection],
		inputObservations: binding.inputObservations,
		inputObservationKey: binding.inputObservationKey,
		producerCandidateReceiptId: binding.candidateReceiptId,
		producerTerminalReceiptId: binding.terminalReceiptId,
		transport: binding.transport,
		...(binding.chain ? { transportChainKey: binding.chain.key, transports: binding.chain.transports } : {}),
	}
	const inputKey = sha256(JSON.stringify({
		candidate: { id: candidate.id, changeId: candidate.changeId, operationId: candidate.operationId, revisionId: candidate.revisionId, sourceSha: candidate.sourceSha, baseSha: candidate.baseSha, treeSha: candidate.treeSha },
		frozenInputs,
		producerAdmissionKey: producerAdmissionKey(binding),
		step: request.step,
		projectRoot,
		configPath,
		policySha256,
		context,
	}))
	return { context, frozenInputs, inputKey }
}

/** Verification-only current applicability check. No claim, launch, retry or write. */
export async function assertCurrentCandidateGate(request: GateRunRequest & { gateId: string }): Promise<GateRecord> {
	const projectRoot = await realpath(request.projectRoot), workspace = await realpath(request.workspace)
	if (path.resolve(request.workspace) !== workspace || projectRoot !== request.store.identity.projectRoot) throw new Error('Current Gate owner/workspace differs.')
	const candidate = await request.store.read(candidateSchema, request.candidateId)
	if (!candidate) throw new Error('Current Gate Candidate disappeared.')
	const gateContext: OperationGateContext = { changeId: candidate.changeId, projectRoot, workspace, attemptId: request.attemptId,
		step: request.step, gateId: request.gateId, candidateId: request.candidateId }
	const binding = await readGateBinding(request.store, request.candidateId, request.attemptId, workspace, gateContext)
	const resolution = await loadConfig(projectRoot), configPath = pathForProject(projectRoot)
	if (resolution.projectRoot !== projectRoot || resolution.loaded[0]?.path !== configPath
		|| resolveStoragePath(resolution.config, projectRoot) !== request.store.identity.filePath) throw new Error('Current Gate configuration owner/store differs.')
	const policy = [...resolution.config.work.gate], policySha256 = sha256(JSON.stringify(policy))
	const source = await observeGitSourceState(workspace, gateTransportExemptions(binding)), sourceKey = sourceStateKey(source)
	const identity = gateReuseIdentity(binding, request, projectRoot, configPath, policySha256)
	const evidence = await tryReuseGate({ store: request.store, requestedGateId: request.gateId, request, binding, workspace, projectRoot,
		configPath, policy, policySha256, sourceKey, currentAcceptance: true, currentGateContext: gateContext, ...identity })
	const resources = await request.store.list(resourceSchema)
	const resource = evidence ? resources.find((row) => row.kind === 'verification-gate' && row.metadata.gateId === evidence.gate.id) : null
	const claim = resource ? readWriterClaim(resource) : null
	if (!evidence || !resource || resource.state !== 'released' || !claim || !await gateResourceStopProof(request.store, resource, claim))
		throw new Error('Current Gate source/input/policy/phase/Attempt or stopped evidence advanced; historical Gate cannot authorize acceptance.')
	const currentConfig = await loadConfig(projectRoot)
	if (currentConfig.projectRoot !== projectRoot || currentConfig.loaded[0]?.path !== configPath
		|| resolveStoragePath(currentConfig.config, projectRoot) !== request.store.identity.filePath
		|| JSON.stringify(currentConfig.config.work.gate) !== JSON.stringify(policy)) throw new Error('Current Gate policy/owner/store advanced before acceptance.')
	return request.store.withSession(async () => {
		const admission = await readCurrentBindingInSession(request.store, binding, gateContext)
		if (!admission.admissible || request.signal?.aborted) throw new Error('Current Gate durable admission stopped or changed before acceptance.')
		const currentResource = await request.store.read(resourceSchema, resource.id), currentClaim = currentResource ? readWriterClaim(currentResource) : null
		if (!currentResource || currentResource.state !== 'released' || !currentClaim
			|| !await gateResourceStopProofInSession(request.store, currentResource, currentClaim)) throw new Error('Current Gate cessation authority changed before acceptance.')
		return evidence.gate
	})
}

async function runCandidateGatesWithinClaim(request: GateRunRequest, invocation: InvocationContext): Promise<GateRunResult> {
	const phaseResult = validateGatePhase(request.step)
	if (phaseResult instanceof PipeError) throw new Error(`Invalid host-selected gate phase '${String(request.step)}'.`)
	if (request.signal?.aborted) throw new Error('Gate request was already interrupted before candidate admission.')

	await assertOwningExecutionConfig(request.store, request.projectRoot)
	const projectRoot = await realpath(request.projectRoot)
	const requestedWorkspace = await realpath(request.workspace)
	if (path.resolve(request.workspace) !== requestedWorkspace) throw new Error(`Gate workspace '${request.workspace}' is not its canonical physical path.`)
	if (path.resolve(request.store.identity.projectRoot) !== projectRoot)
		throw new Error('Gate workflow store does not belong to the explicitly selected owning project.')

	const binding = await readGateBinding(request.store, request.candidateId, request.attemptId, requestedWorkspace)
	const { candidate, operation, attempt } = binding
	const workspace = binding.workspaceBinding.workspacePath
	const gateDestinationKey = typeof binding.resource?.metadata.destinationKey === 'string'
		? binding.resource.metadata.destinationKey
		: operation.destinationRef ?? operation.sourceRef ?? workspace
	const incompleteGateClaims = await reconcileGateResourceClaims(request.store, workspace, gateDestinationKey)
	const git = createRepoGit(workspace)
	const sourceBefore = await observeGitSourceState(workspace, gateTransportExemptions(binding))
	if (sourceBefore.head !== candidate.sourceSha || sourceBefore.treeSha !== candidate.treeSha)
		throw new Error(`Gate candidate '${candidate.id}' is not the committed HEAD/tree recorded by the workflow store.`)
	if (candidate.baseSha !== null && await git.resolveRef(candidate.baseSha) !== candidate.baseSha)
		throw new Error(`Gate candidate '${candidate.id}' base is not an exact commit in its workspace.`)

	if (sourceBefore.head !== candidate.sourceSha || sourceBefore.dirtyPaths.length > 0 || sourceBefore.untracked.length > 0)
		throw new Error(`Gate candidate '${candidate.id}' is not a clean committed source snapshot; no gate command was launched.`)

	// Load the one explicit owner config immediately before snapshotting/executing its ordered policy.
	const resolution = await assertOwningExecutionConfig(request.store, projectRoot)
	if (path.resolve(resolution.projectRoot) !== projectRoot || resolution.loaded[0]?.path !== pathForProject(projectRoot))
		throw new Error('Gate configuration did not resolve to the explicit owning project root.')
	const configPath = resolution.loaded[0].path
	const policy = [...resolution.config.work.gate]
	const policySha256 = sha256(JSON.stringify(policy))
	const initialAdmission = await checkCurrentBinding(request.store, binding)
	if (!initialAdmission.admissible || request.signal?.aborted)
		throw new Error(`Gate candidate '${candidate.id}' binding/control became stale before launch; no gate command was launched.${initialAdmission.reason ? ` ${initialAdmission.reason}` : ''}`)

	const sourceKey = sourceStateKey(sourceBefore)
	if (binding.chain && sourceKey !== binding.chain.nodes[binding.chain.nodes.length - 1]!.candidateReceipt.payload.candidateSourceKey)
		throw new Error('Gate source differs from independently joined canonical producer transport/source history.')
	const { context, frozenInputs, inputKey } = gateReuseIdentity(binding, request, projectRoot, configPath, policySha256)
	const reuse = !request.retry && request.reuseGateId
		? await tryReuseGate({ store: request.store, requestedGateId: request.reuseGateId, request, binding, workspace, projectRoot, configPath, policy, policySha256, context, frozenInputs, sourceKey, inputKey })
		: null
	if (reuse) {
		if (incompleteGateClaims.length > 0) throw new Error(`Gate Resource '${incompleteGateClaims[0]!.id}' prevents reuse until every conflicting claim has exact stop acknowledgment.`)
		const admission = await checkCurrentBinding(request.store, binding)
		if (!admission.admissible) throw new Error('Gate reuse was blocked by changed current durable admission.')
		const resources = await request.store.list(resourceSchema)
		const gateResource = resources.find((resource) => resource.kind === 'verification-gate' && resource.metadata.gateId === reuse.gate.id)
		const claim = gateResource ? readWriterClaim(gateResource) : null
		if (!gateResource || gateResource.state !== 'released' || !claim || !await gateResourceStopProof(request.store, gateResource, claim))
			throw new Error('Gate reuse is blocked because its exact gate Resource has no terminal close/drain release proof.')
		return request.store.withSession(async () => {
			const finalAdmission = await readCurrentBindingInSession(request.store, binding)
			if (!finalAdmission.admissible || request.signal?.aborted) throw new Error('Gate reuse was blocked at the final durable decision.')
			const currentResource = await request.store.read(resourceSchema, gateResource.id), currentClaim = currentResource ? readWriterClaim(currentResource) : null
			if (!currentResource || currentResource.state !== 'released' || !currentClaim
				|| !await gateResourceStopProofInSession(request.store, currentResource, currentClaim)) throw new Error('Gate reuse cessation authority changed before acceptance.')
			return { gate: reuse.gate, executionId: reuse.executionId, outputAppendFailures: [], reused: true, reuseMissReason: null, failureEvidence: null }
		})
	}
	const reuseMissReason = request.reuseGateId && !request.retry ? 'The selected prior Gate was not complete, failed exact source/input/policy/attempt/phase binding, or current durable admission changed; replaying the full policy from command 1.' : null
	if (incompleteGateClaims.length > 0) {
		if (!request.retry) throw new Error(`Gate Resource '${incompleteGateClaims[0]!.id}' requires an explicit full-policy retry after exact stop acknowledgment.`)
		const first = incompleteGateClaims[0]!
		throw new Error(`Gate Resource '${first.id}' prevents reuse or replacement until every conflicting writer claim has exact stop acknowledgment.`)
	}
	const gateId = randomUUID()
	const executionId = randomUUID()
	const startedAt = new Date().toISOString()
	const gateResourceInfo = await reserveGateResource({ store: request.store, invocation, binding, gateId, executionId, workspace, destinationKey: gateDestinationKey, signal: request.signal })
	const gateResource = gateResourceInfo.resource
	const gateClaim = gateResourceInfo.claim
	const shellEnv = { ...process.env }
	for (const [key, value] of Object.entries(context)) shellEnv[key] = value
	if (context.TROWEL_BASE_SHA === undefined) delete shellEnv.TROWEL_BASE_SHA

	const commandEvidence: Record<string, unknown>[] = []
	const sequences: Record<'stdout' | 'stderr', bigint> = { stdout: 0n, stderr: 0n }
	const outputAppendFailures: OutputAppendFailure[] = []
	let lastObservation = sourceBefore
	let status: GateRecord['status'] = policy.length === 0 ? 'empty' : 'passed'
	let finalAdmission: Admission = { admissible: true, reason: null }

	for (const command of policy) {
		const commandIndex = commandEvidence.length
		if (request.signal?.aborted) {
			status = 'interrupted'
			break
		}
		const preCommandAdmission = await checkCurrentBinding(request.store, binding)
		const currentSource = await observeGitSourceState(workspace, gateTransportExemptions(binding))
		const currentSourceFresh = sourceStateKey(currentSource) === sourceKey && currentSource.head === candidate.sourceSha
		if (!preCommandAdmission.admissible || !currentSourceFresh) {
			finalAdmission = preCommandAdmission.admissible
				? { admissible: false, reason: 'Candidate source, copied inputs, or owned transport changed before command admission.' }
				: preCommandAdmission
			status = 'failed'
			break
		}
		if (request.signal?.aborted) {
			status = 'interrupted'
			break
		}
		const launchPolicy = await checkCurrentGatePolicy(request.store, projectRoot, configPath, policy)
		if (!launchPolicy.admissible) {
			status = 'failed'
			finalAdmission = launchPolicy
			break
		}
		let launchClaim: Awaited<ReturnType<typeof claimGateLaunch>>
		try { launchClaim = await claimGateLaunch(request.store, gateResource, gateClaim, operation, commandIndex, policy) }
		catch (error) {
			if (!(error instanceof GateLaunchAdmissionChanged)) throw error
			status = 'failed'
			finalAdmission = { admissible: false, reason: error.message }
			break
		}
		// Claim persistence can await adapter/lock drainage. Re-observe selected
		// owner/store/policy afterward; no await remains between this check and spawn.
		const finalLaunchPolicy = await checkCurrentGatePolicy(request.store, projectRoot, configPath, policy)
		if (!finalLaunchPolicy.admissible || request.signal?.aborted) {
			await refuseUnlaunchedGateClaim(request.store, launchClaim.resource, launchClaim.claim, operation, commandIndex, finalLaunchPolicy, commandEvidence)
			status = request.signal?.aborted ? 'interrupted' : 'failed'
			finalAdmission = finalLaunchPolicy.admissible ? { admissible: false, reason: 'Gate request stopped before actual shell spawn.' } : finalLaunchPolicy
			break
		}
		const commandStartedAt = new Date().toISOString()
		const shell = await runShellCommand({
			command,
			cwd: workspace,
			env: shellEnv,
			signal: request.signal,
			store: request.store,
			binding,
			candidate,
			executionId,
			sequences,
		})
		const acknowledged = await acknowledgeGateCommand(request.store, launchClaim.resource, launchClaim.claim, operation, commandIndex, shell, commandEvidence)
		outputAppendFailures.push(...shell.output.appendFailures)
		if (!acknowledged) {
			status = 'failed'
			finalAdmission = { admissible: false, reason: 'Gate output persistence is incomplete; Resource remains held with unknown writer ownership.' }
		}
		let sourceAfter: Awaited<ReturnType<typeof observeGitSourceState>> | null = null
		let sourceError: string | null = null
		try { sourceAfter = await observeGitSourceState(workspace, gateTransportExemptions(binding)) }
		catch (error) { sourceError = errorText(error) }
		const sourceDelta = sourceAfter ? compareSourceObservations(sourceBefore, sourceAfter, 'readonly') : null
		const commandAdmission = await checkCurrentBinding(request.store, binding)
		const sourceAfterKey = sourceAfter ? sourceStateKey(sourceAfter) : null
		const durableStop = isRequestedStopAdmission(commandAdmission)
		const commandStatus = !sourceDelta?.readOnlyAdmissible || sourceAfterKey !== sourceKey || shell.stopReason === 'binding' || shell.stopReason === 'read-failure'
			? 'failed'
			: durableStop || shell.stopReason === 'control' || shell.stopReason === 'signal'
				? 'interrupted'
				: !commandAdmission.admissible || shell.aborted || request.signal?.aborted
					? 'failed'
					: shell.exitCode !== 0 || shell.spawnError !== null || shell.streamError !== null || shell.output.appendFailures.length > 0
						? 'failed'
						: 'passed'
		if (!commandAdmission.admissible) finalAdmission = commandAdmission

		commandEvidence.push({
			command,
			cwd: workspace,
			context,
			executionId,
			status: commandStatus,
			exitCode: shell.exitCode,
			signal: shell.signal,
			spawnError: shell.spawnError,
			streamError: shell.streamError,
			startedAt: commandStartedAt,
			stoppedAt: new Date().toISOString(),
			sourceBeforeKey: sourceKey,
			sourceAfterKey: sourceDelta?.afterKey ?? null,
			sourceChangedPaths: boundedPaths(sourceDelta?.changedPaths ?? []),
			sourceIgnoredChangedPaths: boundedPaths(sourceDelta?.ignoredChangedPaths ?? []),
			sourceRefOrIndexChanged: sourceDelta?.refOrIndexChanged ?? false,
			sourceReadOnlyAdmissible: sourceDelta?.readOnlyAdmissible ?? false,
			sourceObservationError: sourceError,
			admission: commandAdmission,
			stdout: shell.output.stdout,
			stderr: shell.output.stderr,
			outputAppendFailures: shell.output.appendFailures.map((failure) => ({ ...failure, chunk: { ...failure.chunk, payload: '[retained in bounded failure record]' } })),
		})

		if (sourceAfter) lastObservation = sourceAfter
		if (commandStatus === 'interrupted') {
			status = 'interrupted'
			if (shell.stopAdmission) finalAdmission = shell.stopAdmission
			break
		}
		if (commandStatus !== 'passed') {
			status = 'failed'
			break
		}
		if (!commandAdmission.admissible) {
			status = 'failed'
			break
		}
		const currentPolicy = await checkCurrentGatePolicy(request.store, projectRoot, configPath, policy)
		if (!currentPolicy.admissible) {
			status = 'failed'
			finalAdmission = currentPolicy
			break
		}
	}

	if (status === 'empty') {
		try { lastObservation = await observeGitSourceState(workspace, gateTransportExemptions(binding)) }
		catch (error) {
			status = 'failed'
			finalAdmission = { admissible: false, reason: `Final candidate source observation failed: ${errorText(error)}` }
		}
	}
	if (request.signal?.aborted && (status === 'passed' || status === 'empty')) status = 'interrupted'

	const finalDelta = compareSourceObservations(sourceBefore, lastObservation, 'readonly')
	if (!finalDelta.readOnlyAdmissible) {
		status = 'failed'
		finalAdmission = { admissible: false, reason: 'Candidate source, Git refs/index, or observed artifacts changed during read-only gate execution.' }
	}
	if (status !== 'interrupted' && finalAdmission.admissible) {
		const finalSource = await observeGitSourceState(workspace, gateTransportExemptions(binding))
		if (sourceStateKey(finalSource) !== sourceKey || finalSource.head !== candidate.sourceSha) {
			status = 'failed'
			finalAdmission = { admissible: false, reason: 'Candidate source, copied inputs, or owned transport changed during gate execution.' }
		} else {
			finalAdmission = await checkCurrentBinding(request.store, binding)
			if (!finalAdmission.admissible) status = isRequestedStopAdmission(finalAdmission) ? 'interrupted' : 'failed'
		}
	}
	if (request.signal?.aborted) {
		status = 'interrupted'
		if (finalAdmission.admissible) finalAdmission = { admissible: false, reason: 'Gate request was interrupted during final source/binding observation.' }
	}

	const stoppedAt = new Date().toISOString()
	const contextSnapshot = { step: request.step, projectRoot, configPath, policy: [...policy], policySha256, inputKey, sourceKey, baseSha: candidate.baseSha, reservedEnvironment: context, actualInputs: frozenInputs }
	const execution: ExecutionRecord = {
		id: executionId,
		changeId: candidate.changeId,
		operationId: candidate.operationId,
		revisionId: candidate.revisionId,
		attempt: attempt.ordinal,
		harness: { type: 'shell', binary: '/bin/sh', login: false },
		instructions: 'Run the owning project verification gate policy.',
		contextSnapshot,
		startedAt,
		stoppedAt,
		outcome: status,
		metadata: { gateId, resourceId: gateResource.id, invocationId: gateClaim.invocationId, candidateId: candidate.id, sourceKey, inputKey, policySha256,
			gateKind: 'verification', attemptId: attempt.id, attemptOrdinal: attempt.ordinal, producerAdmissionKey: producerAdmissionKey(binding), finalAdmission, outcomeSnapshot: status },
	}
	const gate: GateRecord = {
		id: gateId,
		changeId: candidate.changeId,
		candidateId: candidate.id,
		step: request.step,
		policy,
		status,
		commands: commandEvidence,
		sourceKey,
		baseSha: candidate.baseSha,
		inputKey,
		createdAt: stoppedAt,
	}

	// The final policy/signal observations are the logical terminal-decision fence.
	// They are not atomic with edits to the owner config. The JSON adapter writes
	// the completed callback afterward; later changes cannot revoke that decision
	// or provide power-loss/cancellation guarantees.
	const terminalInterrupted = (): void => {
		if (request.signal?.aborted && (status === 'passed' || status === 'empty')) {
			status = 'interrupted'
			finalAdmission = { admissible: false, reason: 'Gate request was interrupted before terminal evidence committed.' }
		}
	}
	const writeTerminalEvidence = async (): Promise<void> => {
		if (status === 'passed' || status === 'empty') {
			const currentPolicy = await checkCurrentGatePolicy(request.store, projectRoot, configPath, policy)
			if (!currentPolicy.admissible) {
				status = 'failed'
				finalAdmission = currentPolicy
			}
		}
		terminalInterrupted()
		gate.status = status
		execution.outcome = status
		// Callback return commits this Repo transaction's terminal decision; keep the
		// persisted snapshot coherent at every such status transition.
		execution.metadata = { ...execution.metadata, finalAdmission, outcomeSnapshot: status }
		await request.store.insertImmutable(executionSchema, execution)
		terminalInterrupted()
		await request.store.insertImmutable(gateSchema, gate)
		terminalInterrupted()
		await releaseGateResource(request.store, gateResource, operation, gate, execution, outputAppendFailures)
		terminalInterrupted()
		if (request.signal?.aborted && status === 'interrupted') throw new TerminalInsertInterrupted()
		if (status === 'passed' || status === 'empty') {
			const currentPolicy = await checkCurrentGatePolicy(request.store, projectRoot, configPath, policy)
			terminalInterrupted()
			if (request.signal?.aborted) throw new TerminalInsertInterrupted()
			if (!currentPolicy.admissible) throw new TerminalPolicyChanged()
		}
	}
	try {
		await terminalFenceTestSeam.beforeAdmission?.()
		await request.store.withSession(async () => {
			const current = await readCurrentBindingInSession(request.store, binding)
			if (!current.admissible) {
				if (isRequestedStopAdmission(current) && (status === 'passed' || status === 'empty' || status === 'interrupted')) {
					status = 'interrupted'
					finalAdmission = current
				} else {
					status = 'failed'
					finalAdmission = current
				}
			}
			if (request.signal?.aborted) {
				status = 'interrupted'
				if (current.admissible) finalAdmission = { admissible: false, reason: 'Gate request was interrupted before terminal evidence was written.' }
			} else if (status !== 'interrupted' && finalAdmission.admissible) {
				const finalSource = await observeGitSourceState(workspace, gateTransportExemptions(binding))
				if (sourceStateKey(finalSource) !== sourceKey || finalSource.head !== candidate.sourceSha) {
					status = 'failed'
					finalAdmission = { admissible: false, reason: 'Candidate source, copied inputs, or owned transport changed before final admission.' }
				} else if (request.signal?.aborted) {
					status = 'interrupted'
					finalAdmission = { admissible: false, reason: 'Gate request was interrupted before terminal evidence was written.' }
				}
			}
			await writeTerminalEvidence()
		})
	} catch (error) {
		if (!(error instanceof TerminalInsertInterrupted) && !(error instanceof TerminalPolicyChanged)) throw error
		// Repo.session proved callback failure restores its snapshot in the JSON adapter;
		// no insert error is retried or converted to evidence by this recovery path.
		await request.store.withSession(async () => {
			const current = await readCurrentBindingInSession(request.store, binding)
			if (!current.admissible) {
				status = isRequestedStopAdmission(current) ? 'interrupted' : 'failed'
				finalAdmission = current
			} else {
				const finalSource = await observeGitSourceState(workspace, gateTransportExemptions(binding))
				if (sourceStateKey(finalSource) !== sourceKey || finalSource.head !== candidate.sourceSha) {
					status = 'failed'
					finalAdmission = { admissible: false, reason: 'Candidate source, copied inputs, or owned transport changed before interrupted terminal evidence was written.' }
				} else {
					const currentPolicy = await checkCurrentGatePolicy(request.store, projectRoot, configPath, policy)
					if (error instanceof TerminalPolicyChanged && !request.signal?.aborted) {
						status = 'failed'
						finalAdmission = currentPolicy.admissible
							? { admissible: false, reason: 'Owning project Gate policy changed while terminal evidence was being written.' }
							: currentPolicy
					} else {
						status = 'interrupted'
						finalAdmission = { admissible: false, reason: 'Gate request was interrupted while terminal evidence was being written.' }
					}
				}
			}
			gate.status = status
			execution.outcome = status
			execution.metadata = { ...execution.metadata, finalAdmission, outcomeSnapshot: status }
			await request.store.insertImmutable(executionSchema, execution)
			await request.store.insertImmutable(gateSchema, gate)
			await releaseGateResource(request.store, gateResource, operation, gate, execution, outputAppendFailures)
		})
	}
	const persistedExecution = await request.store.read(executionSchema, execution.id)
	const persistedGate = await request.store.read(gateSchema, gate.id)
	const failureEvidence = status === 'failed' || status === 'interrupted'
		? await makeGateFailureEvidence({ store: request.store, gate: persistedGate ?? gate, execution: persistedExecution ?? execution, appendFailures: outputAppendFailures })
		: null
	return { gate, executionId, outputAppendFailures, reused: false, reuseMissReason, failureEvidence }
}

async function readGateBinding(
	store: WorkflowStore,
	candidateId: string,
	attemptId: string,
	workspacePath: string,
	gateContext?: OperationGateContext,
): Promise<ProducerAdmission> {
	const candidate = await store.read(candidateSchema, candidateId)
	if (!candidate) throw new Error(`Gate candidate '${candidateId}' is not persisted in the owning workflow store.`)
	const [initialOperation, change, revision, attempt] = await Promise.all([
		store.read(operationSchema, candidate.operationId),
		store.read(changeSchema, candidate.changeId),
		store.read(revisionSchema, candidate.revisionId),
		store.read(attemptSchema, attemptId),
	])
	let operation = initialOperation
	if (!operation || operation.changeId !== candidate.changeId || operation.revisionId !== candidate.revisionId)
		throw new Error(`Gate candidate '${candidate.id}' does not match its persisted Operation and Revision.`)
	if (gateContext) operation = await resolveCurrentGateOperation(store, operation, gateContext)
	if (!change || !await isCurrentOperationRevision(store, initialOperation!, change.activeRevisionId) || !revision || revision.changeId !== candidate.changeId)
		throw new Error(`Gate candidate '${candidate.id}' is not bound to its persisted Change and active Revision.`)
	if (operation.expectedBase !== candidate.baseSha)
		throw new Error(`Gate candidate '${candidate.id}' base does not match its Operation start-base binding.`)
	if (operation.desiredControl !== 'running') throw new Error(`Gate candidate '${candidate.id}' Operation is ${operation.desiredControl}; no gate command was launched.`)
	if (!attempt || attempt.changeId !== operation.changeId || attempt.operationId !== operation.id || BigInt(attempt.ordinal) > BigInt(operation.attemptCount))
		throw new Error(`Gate candidate '${candidate.id}' does not match its persisted consumed Attempt binding.`)

	const workspace = await realpath(workspacePath)
	if (workspace !== path.resolve(workspacePath)) throw new Error(`Gate workspace '${workspacePath}' is not its canonical physical path.`)
	return readS3ProducerAdmission({ store, candidate, operation, change, revision, attempt, workspace })
}

async function resolveCurrentGateOperation(store: WorkflowStore, currentOperation: OperationRecord, gateContext: OperationGateContext): Promise<OperationRecord> {
	let historical: Awaited<ReturnType<typeof readHistoricalGateProducer>> | null
	try { historical = await readHistoricalGateProducer(store, gateContext.gateId) } catch { historical = null }
	if (!historical) throw new Error('Current Gate has no exact immutable historical producer binding.')
	const producerOperation = historical.projection.operation as OperationRecord
	if (isDeepStrictEqual(currentOperation, producerOperation)) return producerOperation
	const { readExactOperationCheckpointProducer } = await import('./operations.ts')
	const exactProducer = await readExactOperationCheckpointProducer({ store, currentOperation, gateContext })
	if (!exactProducer || !isDeepStrictEqual(exactProducer, producerOperation))
		throw new Error('Current Operation differs from the immutable Gate producer and exact checkpoint binding chain.')
	return producerOperation
}

async function readS3ProducerAdmission(args: {
	store: WorkflowStore
	candidate: CandidateRecord
	operation: OperationRecord
	change: ChangeRecord
	revision: RevisionRecord
	attempt: AttemptRecord
	workspace: string
}): Promise<ProducerAdmission> {
	const { store, candidate, operation, change, revision, attempt, workspace } = args
	const receipts = (await store.readHistory(receiptSchema)).filter((row) => row.operationId === operation.id && row.changeId === change.id)
	const candidateReceipts = receipts.filter((row) => row.kind === 'candidate-admitted' && row.payload.candidateId === candidate.id)
	if (candidateReceipts.length !== 1) throw new Error('S3 Candidate lacks its exact immutable S3 candidate-admitted receipt: missing or duplicate admission receipt edges.')
	const candidateReceipt = candidateReceipts[0]
	if (!candidateReceipt || candidateReceipt.sourceId !== operation.expectedSource || candidateReceipt.baseId !== operation.expectedBase)
		throw new Error(`Candidate '${candidate.id}' has no exact immutable S3 candidate-admitted receipt.`)
	const payload = candidateReceipt.payload
	const retainedEntries = receipts.filter((row) => row.kind === 'execution-retained-candidate-bound' && row.payload.executionId === payload.executionId)
	const declaredExecution = typeof payload.executionId === 'string' ? await store.read(executionSchema, payload.executionId) : null
	if (payload.retainedCandidateId !== undefined || payload.retainedPlanId !== undefined || payload.retainedTransports !== undefined
		|| declaredExecution?.metadata.retainedCandidateId !== undefined || declaredExecution?.metadata.retainedPlanId !== undefined
		|| declaredExecution?.metadata.retainedTransports !== undefined || retainedEntries.length > 0) {
		const workspaceBinding = await resolveActualExecutionWorkspaceBinding({ store, workspacePath: workspace, sourceRef: operation.sourceRef })
		const chain = await readProducerTransportChain({ store, candidate, operation, workspaceBinding, currentInputs: 'exact' })
		const producer = chain.nodes[chain.nodes.length - 1]!
		if (producer.attempt.id !== attempt.id || producer.attempt.ordinal !== attempt.ordinal)
			throw new Error('Retained Gate request does not select its exact consumed producer Attempt.')
		return { kind: 's3-producer', candidate, operation, change, revision, attempt, resource: producer.resource, execution: producer.execution,
			inputs: producer.inputs, inputObservations: producer.inputObservations, inputObservationKey: producer.inputObservationKey,
			workspaceBinding, transport: producerTransportExemptions([producer.transport])[0]!, chain, startedSourceSha: producer.startedSourceSha,
			candidateReceiptId: producer.candidateReceipt.id, terminalReceiptId: producer.terminalReceipt.id }
	}
	if (typeof operation.expectedSource !== 'string' || payload.executionId === undefined || payload.resourceId === undefined
		|| payload.attemptId !== attempt.id || payload.revisionId !== revision.id
		|| payload.candidateId !== candidate.id || payload.workspacePath !== workspace)
		throw new Error('S3 candidate-admitted receipt does not bind the exact start source, execution, resource, attempt, revision and workspace.')
	const executionId = payload.executionId
	const resourceId = payload.resourceId
	if (typeof executionId !== 'string' || typeof resourceId !== 'string') throw new Error('S3 candidate-admitted receipt lacks execution/resource identity.')
	const [execution, resource] = await Promise.all([
		store.read(executionSchema, executionId), store.read(resourceSchema, resourceId),
	])
	if (!execution || !resource) throw new Error('S3 candidate receipt execution/resource projection is missing.')
	if (execution.changeId !== change.id || execution.operationId !== operation.id || execution.revisionId !== revision.id
		|| execution.attempt !== attempt.ordinal || execution.outcome !== 'completed:ready'
		|| execution.metadata.attemptId !== attempt.id || execution.metadata.resourceId !== resource.id
		|| execution.metadata.candidateId !== candidate.id || execution.metadata.candidateSourceKey !== payload.candidateSourceKey
		|| !isRecord(execution.metadata.sourceAfter) || execution.metadata.sourceAfter.head !== candidate.sourceSha
		|| !isRecord(execution.metadata.sourceComparison) || execution.metadata.sourceComparison.writerCandidate !== true
		|| execution.metadata.sourceComparison.afterKey !== payload.sourceAfterKey || payload.sourceAfterKey !== payload.candidateSourceKey)
		throw new Error('S3 execution does not map its exact post-writer committed HEAD/source observation to the admitted Candidate, Revision and consumed Attempt.')
	if (resource.id !== resourceId || resource.changeId !== change.id || resource.operationId !== operation.id
		|| resource.executionId !== execution.id || resource.path !== workspace || resource.state !== 'released'
		|| resource.branch === null || resource.metadata.claim === undefined)
		throw new Error('S3 Candidate resource does not match its completed owning execution/worktree.')

	const workspaceBinding = await resolveActualExecutionWorkspaceBinding({ store, workspacePath: workspace, sourceRef: operation.sourceRef })
	if (workspaceBinding.branch !== resource.branch || !persistedWorkspaceBindingMatches(resource.metadata.workspaceBinding, workspaceBinding)
		|| payload.branch !== workspaceBinding.branch || payload.workspacePath !== workspaceBinding.workspacePath)
		throw new Error('S3 Candidate receipt/resource does not match the registered physical owning Repo worktree and branch.')

	const inputReceiptId = resource.metadata.inputApplicationReceiptId
	const inputKey = resource.metadata.inputApplicationKey
	const inputExecutionId = resource.metadata.inputApplicationExecutionId
	if (typeof inputReceiptId !== 'string' || typeof inputKey !== 'string' || typeof inputExecutionId !== 'string'
		|| payload.inputApplicationReceiptId !== inputReceiptId || payload.inputApplicationKey !== inputKey)
		throw new Error('S3 Candidate does not retain the exact original applied-input receipt/key.')
	const inputsReceipt = receipts.find((row) => row.id === inputReceiptId)
	if (!inputsReceipt || inputsReceipt.kind !== 'execution-inputs-applied' || inputsReceipt.sourceId !== operation.expectedSource
		|| inputsReceipt.baseId !== operation.expectedBase || inputsReceipt.payload.executionId !== inputExecutionId
		|| inputsReceipt.payload.resourceId !== resource.id || inputsReceipt.payload.snapshotKey !== inputKey)
		throw new Error('Candidate is missing its exact immutable execution-inputs-applied receipt chain.')
	const inputs = parseInputApplicationSnapshot(inputsReceipt.payload.snapshot)
	if (!inputs || inputs.snapshotKey !== inputKey || inputs.workspacePath !== workspaceBinding.workspacePath
		|| inputs.changeId !== change.id || inputs.branch !== workspaceBinding.branch
		|| JSON.stringify(inputs.configuredSelection) !== JSON.stringify(resource.inventory)
		|| JSON.stringify(inputs.entries.map((entry) => entry.entry)) !== JSON.stringify(inputs.configuredSelection)
		|| inputs.entries.some((entry) => entry.status !== 'applied'))
		throw new Error('S3 applied-input snapshot/key does not match its resource inventory and physical worktree.')
	const creationReceiptId = inputsReceipt.payload.creationReceiptId
	if (creationReceiptId === null) {
		if (inputs.boundary !== 'explicit-empty-selection' || inputs.configuredSelection.length !== 0 || inputs.entries.length !== 0)
			throw new Error('Only the explicit empty-selection receipt may omit worktree-creation input provenance.')
	} else {
		if (typeof creationReceiptId !== 'string') throw new Error('Applied-input receipt has an invalid creation receipt link.')
		const creation = receipts.find((row) => row.id === creationReceiptId)
		if (!creation || creation.kind !== 'worktree-inputs-created' || creation.sourceId !== operation.expectedSource
			|| creation.baseId !== operation.expectedBase || creation.payload.snapshotKey !== inputKey
			|| creation.payload.workspaceBinding === undefined || !persistedWorkspaceBindingMatches(creation.payload.workspaceBinding, workspaceBinding)
			|| JSON.stringify(parseInputApplicationSnapshot(creation.payload.snapshot)) !== JSON.stringify(inputs))
			throw new Error('Applied-input receipt does not preserve the exact original worktree-creation copy receipt.')
	}
	const currentInputObservations = await observeAppliedInputContents(inputs)
	if (currentInputObservations.some((item) => item.status !== 'present'))
		throw new Error('S3 copied input is missing or unsafe in the current worktree observation.')
	const recordedInputObservations = validateJson(appliedInputObservationsPipe, JSON.stringify(execution.metadata.currentAppliedInputObservations), 'Producer copied-input observations rejected')
	if (recordedInputObservations.some((item) => item.status !== 'present'))
		throw new Error('S3 producer execution is missing its current applied-input observations.')
	const inputObservationKey = sha256(JSON.stringify(recordedInputObservations))
	if (sha256(JSON.stringify(currentInputObservations)) !== inputObservationKey
		|| execution.metadata.inputObservationKey !== inputObservationKey
		|| JSON.stringify(execution.metadata.currentAppliedInputObservations) !== JSON.stringify(recordedInputObservations)
		|| payload.inputObservationKey !== execution.metadata.inputObservationKey
		|| execution.metadata.inputApplicationReceiptId !== inputReceiptId || execution.metadata.inputApplicationKey !== inputKey
		|| execution.metadata.inputApplicationExecutionId !== inputExecutionId)
		throw new Error('S3 Candidate/execution does not bind the current copied-input observations and exact receipt/key.')

	const attemptReceipt = receipts.find((row) => (row.kind === 'execution-attempt-consumed' || row.kind === 'execution-attempt-continued')
		&& row.payload.attemptId === attempt.id && row.payload.ordinal === attempt.ordinal)
	if (!attemptReceipt || attemptReceipt.sourceId !== operation.expectedSource || attemptReceipt.baseId !== operation.expectedBase)
		throw new Error('Candidate lacks its exact immutable consumed-attempt provenance receipt.')

	const claim = isRecord(resource.metadata.claim) ? resource.metadata.claim : null
	const terminalReceiptId = claim?.stopReceiptId
	if (typeof terminalReceiptId !== 'string') throw new Error('S3 Candidate resource has no acknowledged terminal stop receipt.')
	const terminalReceipt = receipts.find((row) => row.id === terminalReceiptId)
	if (!terminalReceipt || terminalReceipt.kind !== 'execution-terminal' || terminalReceipt.sourceId !== operation.expectedSource
		|| terminalReceipt.baseId !== operation.expectedBase || terminalReceipt.payload.executionId !== execution.id
		|| terminalReceipt.payload.resourceId !== resource.id || terminalReceipt.payload.attemptId !== attempt.id
		|| terminalReceipt.payload.candidateId !== candidate.id || terminalReceipt.payload.inputApplicationKey !== inputKey
		|| terminalReceipt.payload.inputApplicationReceiptId !== inputReceiptId || terminalReceipt.payload.inputObservationKey !== inputObservationKey
		|| terminalReceipt.payload.stdoutClosed !== true || terminalReceipt.payload.stderrClosed !== true)
		throw new Error('S3 candidate terminal receipt does not bind the exact execution, Candidate, Attempt, inputs and closed streams.')
	const stoppedResourceReceipt = receipts.find((row) => row.kind === 'execution-resource-stopped'
		&& row.payload.executionId === execution.id && row.payload.resourceId === resource.id && row.payload.stopReceiptId === terminalReceiptId)
	if (!stoppedResourceReceipt || stoppedResourceReceipt.sourceId !== operation.expectedSource || stoppedResourceReceipt.baseId !== operation.expectedBase
		|| stoppedResourceReceipt.payload.candidateId !== candidate.id)
		throw new Error('S3 Candidate resource has no matching immutable resource-stopped transition receipt.')

	const ownedTransport = await readProducerTransport({ value: resource.metadata.transport, execution, operation, workspacePath: workspace })
	const transport = producerTransportExemptions([ownedTransport])[0]!
	if (candidateReceipt.payload.destinationKey !== resource.metadata.destinationKey)
		throw new Error('S3 Candidate receipt destination does not match its owning Resource.')
	return {
		kind: 's3-producer', candidate, operation, change, revision, attempt, resource, execution, inputs,
		inputObservations: recordedInputObservations, inputObservationKey, workspaceBinding, transport,
		startedSourceSha: operation.expectedSource, candidateReceiptId: candidateReceipt.id, terminalReceiptId,
	}
}

function persistedWorkspaceBindingMatches(value: unknown, binding: ExecutionWorkspaceBinding): boolean {
	return isRecord(value) && value.projectRoot === binding.projectRoot && value.projectId === binding.projectId
		&& value.storeFilePath === binding.storeFilePath && value.workspacePath === binding.workspacePath && value.branch === binding.branch
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function gateTransportExemptions(binding: ProducerAdmission): SourceTransportExemption[] {
	return binding.chain ? producerTransportExemptions(binding.chain.transports) : binding.transport ? [binding.transport] : []
}

function producerAdmissionKey(binding: ProducerAdmission): string {
	return sha256(JSON.stringify(gateProducerProjection(binding)))
}

async function reconcileGateResourceClaims(store: WorkflowStore, workspace: string, destinationKey: string): Promise<ResourceRecord[]> {
	const resources = (await store.list(resourceSchema)).filter((resource) => resource.kind === 'verification-gate' && resource.state !== 'released')
	const conflicts: ResourceRecord[] = []
	for (const resource of resources) {
		const rawClaim = resource.metadata.claim
		const rowWorkspaceConflict = resource.path === workspace
		const rowDestinationConflict = resource.metadata.destinationKey === destinationKey
		const claim = readWriterClaim(resource)
		if (!claim) {
			if (rowWorkspaceConflict || rowDestinationConflict) throw new Error(`Gate Resource '${resource.id}' has a missing or malformed writer claim; preserve it and refuse admission.`)
			continue
		}
		const claimWorkspaceConflict = claim.workspacePath === workspace
		const claimDestinationConflict = claim.destinationKey === destinationKey
		if (!rowWorkspaceConflict && !rowDestinationConflict && !claimWorkspaceConflict && !claimDestinationConflict) continue
		if (resource.state === 'released') {
			if (claim.phase !== 'stopped' || !await gateResourceStopProof(store, resource, claim))
				throw new Error(`Released gate Resource '${resource.id}' has no exact terminal release proof.`)
			continue
		}
		if (typeof rawClaim !== 'object' || rawClaim === null || Array.isArray(rawClaim)
			|| typeof claim.workspacePath !== 'string' || claim.workspacePath.length === 0
			|| typeof claim.destinationKey !== 'string' || claim.destinationKey.length === 0
			|| resource.path !== claim.workspacePath || resource.metadata.destinationKey !== claim.destinationKey)
			throw new Error(`Gate Resource '${resource.id}' has a conflicting malformed writer claim; preserve it and refuse admission.`)
		const proofBefore = resource.state === 'held' && claim.phase === 'stopped' ? await gateResourceStopProof(store, resource, claim) : false
		if (proofBefore) continue
		let current = resource
		if (resource.state === 'reserved' || resource.state === 'active') {
			await holdGateResourceUnknown(store, resource, 'Gate controller claim has no durable acknowledged child close/drain.')
			current = await store.read(resourceSchema, resource.id) ?? resource
		}
		conflicts.push(current)
	}
	return conflicts
}

async function gateResourceStopProof(store: WorkflowStore, resource: ResourceRecord, claim: WriterClaim): Promise<boolean> {
	return store.withSession(() => gateResourceStopProofInSession(store, resource, claim)).catch(() => false)
}

/** Cessation only: does not accept Candidate/policy evidence or run commands. */
export async function readStoppedGateResource(store: WorkflowStore, resource: ResourceRecord): Promise<ReceiptRecord> {
	return store.withSession(async () => {
		const claim = readWriterClaim(resource)
		if (resource.kind !== 'verification-gate' || !claim || resource.state !== 'held' && resource.state !== 'released'
			|| !isDeepStrictEqual(await store.read(resourceSchema, resource.id), resource)
			|| !await gateResourceStopProofInSession(store, resource, claim)) throw new Error('Revision Gate cessation lacks exact stopped command/stream authority.')
		const receipt = claim.stopReceiptId ? await store.read(receiptSchema, claim.stopReceiptId) : null
		if (!receipt || receipt.kind !== 'verification-gate-terminal') throw new Error('Revision Gate cessation terminal is missing.')
		return receipt
	})
}

async function gateResourceStopProofInSession(store: WorkflowStore, resource: ResourceRecord, claim: WriterClaim, pendingRefusal = false): Promise<boolean> {
	const operation = await store.read(operationSchema, resource.operationId)
	if (!operation || operation.changeId !== resource.changeId || claim.resourceId !== resource.id || claim.operationId !== operation.id
		|| resource.path !== claim.workspacePath || resource.metadata.destinationKey !== claim.destinationKey
		|| resource.metadata.gateId === undefined || resource.metadata.executionId !== claim.executionId
		|| resource.metadata.attemptId !== claim.attemptId || resource.metadata.revisionId !== claim.revisionId) return false
	const latestAttempt = await store.read(attemptSchema, claim.attemptId)
	if (!latestAttempt || latestAttempt.changeId !== operation.changeId || latestAttempt.operationId !== operation.id) return false
	if (claim.humanStoppedConfirmed === true) {
		if (!claim.executionId || !claim.checkpointId || !claim.humanConfirmationReceiptId) return false
		const expected = { resourceId: resource.id, executionId: claim.executionId, checkpointId: claim.checkpointId, changeId: resource.changeId,
			operationId: operation.id, sourceId: operation.expectedSource, baseId: operation.expectedBase, revisionId: claim.revisionId,
			invocationId: claim.invocationId, attemptId: claim.attemptId, workspacePath: claim.workspacePath, destinationKey: claim.destinationKey }
		const history = await store.readHistory(receiptSchema)
		return isExactUnknownWriterCheckpoint(history.find((row) => row.id === claim.checkpointId) ?? null, expected)
			&& isExactHumanConfirmationReceipt(history.find((row) => row.id === claim.humanConfirmationReceiptId) ?? null, expected)
	}
	if (claim.phase !== 'stopped' || !claim.executionId || !claim.stopReceiptId || !claim.stdoutClosed || !claim.stderrClosed) return false
	const history = await store.readHistory(receiptSchema)
	const stop = history.find((row) => row.id === claim.stopReceiptId)
	if (!stop || stop.changeId !== resource.changeId || stop.operationId !== operation.id
		|| stop.sourceId !== operation.expectedSource || stop.baseId !== operation.expectedBase
		|| stop.payload.resourceId !== resource.id || stop.payload.gateId !== resource.metadata.gateId
		|| stop.payload.executionId !== claim.executionId || stop.payload.attemptId !== claim.attemptId
		|| stop.payload.invocationId !== claim.invocationId || stop.payload.workspacePath !== claim.workspacePath
		|| stop.payload.destinationKey !== claim.destinationKey || stop.payload.stdoutClosed !== true || stop.payload.stderrClosed !== true
		|| stop.payload.outputPersistenceComplete !== true) return false
	if (stop.kind === 'verification-gate-command-acknowledged') {
		assertGateCommandHistory({ history, resource, claim, operation, commands: acknowledgedGateCommands(history, resource),
			...(pendingRefusal ? { pending: 'refusal' as const } : {}) })
		return claim.originalExitObserved && stop.payload.originalExitObserved === true
			&& stop.payload.candidateId === resource.metadata.candidateId
			&& stop.payload.commandIndex === resource.metadata.lastAcknowledgedCommand
			&& isValidStreamEvidence(stop.payload.stdout) && stop.payload.stdout.complete === true
			&& isValidStreamEvidence(stop.payload.stderr) && stop.payload.stderr.complete === true
	}
	if (stop.kind !== 'verification-gate-terminal' || stop.payload.candidateId !== resource.metadata.candidateId) return false
	const [gate, execution] = await Promise.all([store.read(gateSchema, String(resource.metadata.gateId)), store.read(executionSchema, claim.executionId)])
	if (gate) assertGateCommandHistory({ history, resource, claim, operation, commands: gate.commands })
	const commandsClosed = gate !== null && gate.commands.every((command, index) => command.command === gate.policy[index]
		&& isValidStreamEvidence(command.stdout) && command.stdout.complete === true
		&& isValidStreamEvidence(command.stderr) && command.stderr.complete === true
		&& Array.isArray(command.outputAppendFailures) && command.outputAppendFailures.length === 0)
	const noChildClosed = gate?.commands.length === 0 && stop.payload.noChildLaunched === true
		&& stop.payload.originalExitObserved === false && !claim.originalExitObserved
	const childClosed = gate !== null && gate.commands.length > 0 && commandsClosed
		&& stop.payload.noChildLaunched === false && stop.payload.originalExitObserved === true && claim.originalExitObserved
	return Boolean(gate && execution && gate.id === resource.metadata.gateId && gate.candidateId === resource.metadata.candidateId
		&& gate.changeId === resource.changeId && execution.changeId === resource.changeId && execution.operationId === operation.id
		&& execution.revisionId === claim.revisionId && execution.attempt === latestAttempt.ordinal
		&& execution.metadata.resourceId === resource.id && execution.metadata.gateId === gate.id
		&& execution.metadata.candidateId === gate.candidateId && execution.metadata.attemptId === claim.attemptId
		&& execution.metadata.invocationId === claim.invocationId && execution.outcome === gate.status
		&& execution.metadata.outcomeSnapshot === gate.status && (noChildClosed || childClosed)
		&& stop.payload.outcome === gate.status && stop.payload.executionId === execution.id)
}

async function holdGateResourceUnknown(store: WorkflowStore, resource: ResourceRecord, reason: string): Promise<void> {
	const operation = await store.read(operationSchema, resource.operationId)
	const claim = readWriterClaim(resource)
	if (!operation || !claim) throw new Error(`Cannot reconcile gate Resource '${resource.id}' without exact Operation/WriterClaim.`)
	const checkpointId = randomUUID()
	const receipt: ReceiptRecord = { id: checkpointId, changeId: resource.changeId, operationId: operation.id, kind: 'execution-writer-unknown',
		sourceId: operation.expectedSource, baseId: operation.expectedBase,
		payload: { resourceId: resource.id, executionId: claim.executionId, invocationId: claim.invocationId, revisionId: claim.revisionId,
			attemptId: claim.attemptId, workspacePath: claim.workspacePath, destinationKey: claim.destinationKey, previousClaim: resource.metadata.claim, reason },
		createdAt: new Date().toISOString() }
	const unknown = { ...claim, phase: 'unknown' as const, checkpointId }
	await store.appendReceiptAndTransition(resourceSchema, resource.id, { state: resource.state, ownerInvocationId: resource.ownerInvocationId, metadata: resource.metadata }, receipt,
		(current) => ({ ...current, state: 'held' as const, metadata: { ...current.metadata, claim: unknown }, updatedAt: new Date().toISOString() }))
}

async function reserveGateResource(args: { store: WorkflowStore; invocation: InvocationContext; binding: ProducerAdmission; gateId: string; executionId: string; workspace: string; destinationKey: string; signal?: AbortSignal }): Promise<{ resource: ResourceRecord; claim: WriterClaim }> {
	const { store, invocation, binding, gateId, executionId, workspace, destinationKey } = args
	const resourceId = randomUUID()
	const claim = newWriterClaim({ invocationId: invocation.invocationId, ownerPid: process.pid, ownerStartedAt: invocation.startedAt, executionId,
		revisionId: binding.revision.id, resourceId, operationId: binding.operation.id, attemptId: binding.attempt.id, workspacePath: workspace, destinationKey })
	const existing = await store.list(resourceSchema)
	const claims = existing.filter((resource) => resource.kind === 'verification-gate' && resource.state !== 'released')
	for (const resource of claims) {
		const writerClaim = readWriterClaim(resource)
		if (!writerClaim) throw new Error(`Gate Resource '${resource.id}' has a missing or malformed writer claim; preserve it and refuse admission.`)
	}
	assertNoConflictingClaims(claims.map((resource) => readWriterClaim(resource)!).filter((item) => item.phase !== 'stopped'), claim)
	const resource: ResourceRecord = { id: resourceId, changeId: binding.change.id, operationId: binding.operation.id, executionId: null,
		kind: 'verification-gate', path: workspace, branch: binding.workspaceBinding.branch, ownerInvocationId: invocation.invocationId,
		state: 'reserved', inventory: [], metadata: { claim, gateId, executionId, candidateId: binding.candidate.id, attemptId: binding.attempt.id,
			revisionId: binding.revision.id, destinationKey, producerResourceId: binding.resource?.id ?? null,
			producerAdmissionKey: producerAdmissionKey(binding) }, updatedAt: new Date().toISOString() }
	const receipt: ReceiptRecord = { id: randomUUID(), changeId: binding.change.id, operationId: binding.operation.id, kind: 'verification-gate-resource-reserved',
		sourceId: binding.operation.expectedSource, baseId: binding.operation.expectedBase,
		payload: { resourceId, gateId, executionId, candidateId: binding.candidate.id, attemptId: binding.attempt.id, revisionId: binding.revision.id,
			invocationId: invocation.invocationId, storeIdentity: invocation.storeIdentity, workspacePath: workspace, destinationKey,
			producerResourceId: binding.resource?.id ?? null, producerAdmissionKey: producerAdmissionKey(binding),
			producerAdmissionSnapshot: { schema: 'trowel.gate-producer-snapshot.v1', projection: structuredClone(gateProducerProjection(binding)) } }, createdAt: new Date().toISOString() }
	await store.withSession(async () => {
		const admission = await readCurrentBindingInSession(store, binding)
		if (!admission.admissible || args.signal?.aborted) throw new Error('Gate producer changed before immutable reservation snapshot admission.')
		await assertOwningExecutionConfig(store, binding.workspaceBinding.projectRoot)
		await store.admitResource(resource, receipt)
		await assertOwningExecutionConfig(store, binding.workspaceBinding.projectRoot)
		if (args.signal?.aborted) throw new Error('Gate request interrupted before reservation commit.')
	})
	return { resource, claim }
}

async function refuseUnlaunchedGateClaim(store: WorkflowStore, resource: ResourceRecord, claim: WriterClaim, operation: OperationRecord, commandIndex: number, admission: Admission, completedCommands: Record<string, unknown>[]): Promise<void> {
	await store.withSession(async () => {
	const current = await store.read(resourceSchema, resource.id)
	if (!current || JSON.stringify(current) !== JSON.stringify(resource)) throw new Error('Unlaunched Gate refusal current Resource/owner/workspace changed; preserve without restoration.')
	const history = await store.readHistory(receiptSchema)
	assertGateCommandHistory({ history, resource, claim, operation, commands: completedCommands, pending: 'refusal' })
	const allLaunches = history.filter((row) => row.kind === 'verification-gate-launch-claimed'
		&& (row.payload.resourceId === resource.id || row.payload.executionId === claim.executionId))
	const admittedLaunches = allLaunches.map((row) => ({ row,
		proof: validateJson(predecessorLaunchPipe, JSON.stringify(row.payload), 'Unlaunched Gate launch history rejected') }))
	if (admittedLaunches.length !== completedCommands.length + 1) throw new Error('Unlaunched Gate has missing or competing launch history.')
	for (const { row, proof } of admittedLaunches) {
		if (row.changeId !== operation.changeId || row.operationId !== operation.id || row.sourceId !== operation.expectedSource || row.baseId !== operation.expectedBase
			|| proof.resourceId !== resource.id || proof.executionId !== claim.executionId || proof.gateId !== resource.metadata.gateId
			|| proof.attemptId !== claim.attemptId || proof.invocationId !== claim.invocationId
			|| proof.workspacePath !== resource.path || proof.destinationKey !== claim.destinationKey)
			throw new Error('Unlaunched Gate launch history has foreign source/owner identity.')
	}
	const launches = admittedLaunches.filter(({ proof }) => proof.commandIndex === commandIndex).map(({ row }) => row)
	if (launches.length !== 1) throw new Error('Unlaunched Gate refusal lacks its exact unique launch intent.')
	const launch = launches[0]!, prior = validateStoredRecord(resourceSchema, launch.payload.priorResourceSnapshot)
	const priorClaim = validateJson(predecessorClaimPipe, JSON.stringify(prior.metadata.claim), 'Unlaunched Gate predecessor claim rejected')
	const actualOperation = await store.read(operationSchema, operation.id), attempt = await store.read(attemptSchema, claim.attemptId)
	const acknowledgments = history.filter((row) => row.kind === 'verification-gate-command-acknowledged'
		&& (row.id === priorClaim.stopReceiptId || (row.payload.resourceId === resource.id || row.payload.executionId === claim.executionId) && row.payload.commandIndex === commandIndex - 1))
	if (!actualOperation || JSON.stringify(actualOperation) !== JSON.stringify(operation) || !attempt || attempt.changeId !== operation.changeId
		|| attempt.operationId !== operation.id || attempt.ordinal !== operation.attemptCount || priorClaim.revisionId !== operation.revisionId
		|| priorClaim.resourceId !== resource.id || priorClaim.operationId !== operation.id || prior.ownerInvocationId !== priorClaim.invocationId
		|| priorClaim.workspacePath !== prior.path || priorClaim.destinationKey !== prior.metadata.destinationKey
		|| prior.branch !== operation.sourceRef?.replace(/^refs\/heads\//, '')
		|| (commandIndex === 0 ? acknowledgments.length !== 0 : acknowledgments.length !== 1 || acknowledgments[0]!.id !== priorClaim.stopReceiptId))
		throw new Error('Unlaunched Gate predecessor owner/Attempt or cessation claims are foreign, stale or competing.')
	if (completedCommands.length !== commandIndex) throw new Error('Unlaunched Gate predecessor differs from actual completed command count.')
	const allAcknowledgments = history.filter((row) => row.kind === 'verification-gate-command-acknowledged'
		&& (row.payload.resourceId === resource.id || row.payload.executionId === claim.executionId))
	if (allAcknowledgments.length !== commandIndex) throw new Error('Unlaunched Gate has missing or competing completed-command ACK history.')
	for (const [index, completed] of completedCommands.entries()) {
		const matches = allAcknowledgments.filter((row) => row.payload.commandIndex === index)
		if (matches.length !== 1) throw new Error('Unlaunched Gate completed command has ambiguous ACK authority.')
		const acknowledgment = matches[0]!, proof = validateJson(predecessorAckPipe, JSON.stringify(acknowledgment.payload), 'Unlaunched Gate predecessor ACK rejected')
		const priorLaunches = admittedLaunches.filter(({ proof }) => proof.commandIndex === index).map(({ row }) => row)
		if (acknowledgment.changeId !== operation.changeId || acknowledgment.operationId !== operation.id
			|| acknowledgment.sourceId !== operation.expectedSource || acknowledgment.baseId !== operation.expectedBase
			|| proof.resourceId !== resource.id || proof.gateId !== resource.metadata.gateId || proof.executionId !== claim.executionId
			|| proof.attemptId !== claim.attemptId || proof.invocationId !== claim.invocationId || proof.workspacePath !== resource.path
			|| proof.destinationKey !== claim.destinationKey || proof.candidateId !== resource.metadata.candidateId
			|| proof.exitCode !== completed.exitCode || proof.signal !== completed.signal || JSON.stringify(proof.stdout) !== JSON.stringify(completed.stdout)
			|| JSON.stringify(proof.stderr) !== JSON.stringify(completed.stderr) || priorLaunches.length !== 1
			|| history.indexOf(priorLaunches[0]!) >= history.indexOf(acknowledgment) || history.indexOf(acknowledgment) >= history.indexOf(launch))
			throw new Error('Unlaunched Gate predecessor ACK differs from actual child/pipe evidence or publication order.')
		const priorLaunch = priorLaunches[0]!
		if (priorLaunch.changeId !== operation.changeId || priorLaunch.operationId !== operation.id || priorLaunch.sourceId !== operation.expectedSource || priorLaunch.baseId !== operation.expectedBase
			|| priorLaunch.payload.resourceId !== resource.id || priorLaunch.payload.executionId !== claim.executionId || priorLaunch.payload.gateId !== resource.metadata.gateId
			|| priorLaunch.payload.invocationId !== claim.invocationId || priorLaunch.payload.attemptId !== claim.attemptId
			|| priorLaunch.payload.workspacePath !== resource.path || priorLaunch.payload.destinationKey !== claim.destinationKey)
			throw new Error('Unlaunched Gate predecessor launch has foreign source/owner identity.')
	}
	const expectedClaim = priorClaim ? { ...priorClaim, phase: 'running', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null } : null
	if (expectedClaim) delete expectedClaim.checkpointId
	if (launch.changeId !== operation.changeId || launch.operationId !== operation.id || launch.sourceId !== operation.expectedSource || launch.baseId !== operation.expectedBase
		|| launch.payload.resourceId !== resource.id || launch.payload.executionId !== claim.executionId
		|| launch.payload.gateId !== resource.metadata.gateId || launch.payload.attemptId !== claim.attemptId || launch.payload.invocationId !== claim.invocationId
		|| launch.payload.workspacePath !== claim.workspacePath || launch.payload.destinationKey !== claim.destinationKey
		|| prior.id !== resource.id || prior.changeId !== resource.changeId || prior.operationId !== operation.id || prior.path !== resource.path
		|| prior.metadata.gateId !== resource.metadata.gateId || !priorClaim || priorClaim.invocationId !== claim.invocationId || priorClaim.executionId !== claim.executionId
		|| JSON.stringify(expectedClaim) !== JSON.stringify(claim)
		|| JSON.stringify({ ...prior, state: 'active', metadata: { ...prior.metadata, claim }, updatedAt: resource.updatedAt }) !== JSON.stringify(resource)
		|| (commandIndex === 0 ? prior.state !== 'reserved' || priorClaim.phase !== 'reserved'
			: prior.state !== 'held' || prior.metadata.lastAcknowledgedCommand !== commandIndex - 1 || !await gateResourceStopProofInSession(store, prior, priorClaim, true)))
		throw new Error('Unlaunched Gate refusal cannot restore foreign or unacknowledged predecessor.')
	await store.appendReceiptAndTransition(resourceSchema, current.id, current, {
		id: randomUUID(), changeId: operation.changeId, operationId: operation.id, kind: 'verification-gate-launch-refused', sourceId: operation.expectedSource, baseId: operation.expectedBase,
		payload: { resourceId: resource.id, executionId: claim.executionId, invocationId: claim.invocationId, commandIndex,
			launchReceiptId: launch.id, priorStopReceiptId: priorClaim.stopReceiptId, noChildLaunched: true, admission }, createdAt: new Date().toISOString(),
	}, () => ({ ...prior, updatedAt: new Date().toISOString() }))
	})
}

class GateLaunchAdmissionChanged extends Error {}
async function claimGateLaunch(store: WorkflowStore, resource: ResourceRecord, original: WriterClaim, operation: OperationRecord, commandIndex: number, policy: readonly string[]): Promise<{ resource: ResourceRecord; claim: WriterClaim }> {
	return store.withSession(async () => {
	const assertPolicy = async () => {
		const admission = await checkCurrentGatePolicy(store, store.identity.projectRoot, pathForProject(store.identity.projectRoot), policy)
		if (!admission.admissible) throw new GateLaunchAdmissionChanged(admission.reason ?? 'Gate launch owner/store/policy changed.')
	}
	await assertPolicy()
	const current = await store.read(resourceSchema, resource.id)
	if (!current || current.state !== 'reserved' && current.state !== 'held') throw new Error('Gate Resource is not launchable.')
	const prior = readWriterClaim(current)
	if (!prior || prior.invocationId !== original.invocationId || prior.executionId !== original.executionId) throw new Error('Gate WriterClaim changed before shell launch.')
	const claim: WriterClaim = { ...prior, phase: 'running', originalExitObserved: false, stdoutClosed: false, stderrClosed: false, stopReceiptId: null }
	delete claim.checkpointId
	const active = { ...current, state: 'active' as const, metadata: { ...current.metadata, claim }, updatedAt: new Date().toISOString() }
	const receipt: ReceiptRecord = { id: randomUUID(), changeId: current.changeId, operationId: operation.id, kind: 'verification-gate-launch-claimed',
		sourceId: operation.expectedSource, baseId: operation.expectedBase,
		payload: { resourceId: current.id, gateId: current.metadata.gateId, executionId: claim.executionId, attemptId: claim.attemptId,
			invocationId: claim.invocationId, commandIndex, workspacePath: claim.workspacePath, destinationKey: claim.destinationKey,
			priorResourceSnapshot: structuredClone(current) }, createdAt: new Date().toISOString() }
	const admitted = await store.appendReceiptAndTransition(resourceSchema, current.id, { state: current.state, ownerInvocationId: current.ownerInvocationId, metadata: current.metadata }, receipt, () => active)
	await assertPolicy()
	return { resource: admitted, claim }
	})
}

async function acknowledgeGateCommand(store: WorkflowStore, resource: ResourceRecord, claim: WriterClaim, operation: OperationRecord, commandIndex: number, shell: ShellResult, completedCommands: Record<string, unknown>[]): Promise<boolean> {
	return store.withSession(async () => {
	const current = await store.read(resourceSchema, resource.id)
	const latest = current ? readWriterClaim(current) : null
	if (!current || current.state !== 'active' || !latest || latest.invocationId !== claim.invocationId || latest.executionId !== claim.executionId)
		throw new Error('Gate Resource/WriterClaim changed before original shell close/drain acknowledgment.')
	const complete = shell.output.appendFailures.length === 0 && shell.output.stdout.complete && shell.output.stderr.complete
	if (!complete) { await holdGateResourceUnknown(store, current, 'Gate child closed but output persistence is incomplete.'); return false }
	if (JSON.stringify(current) !== JSON.stringify(resource) || completedCommands.length !== commandIndex)
		throw new Error('Gate current Resource or actual command prefix changed before acknowledgment.')
	assertGateCommandHistory({ history: await store.readHistory(receiptSchema), resource: current, claim, operation,
		commands: [...completedCommands, { exitCode: shell.exitCode, signal: shell.signal, stdout: shell.output.stdout, stderr: shell.output.stderr }], pending: 'ack' })
	const receiptId = randomUUID()
	const receipt: ReceiptRecord = { id: receiptId, changeId: current.changeId, operationId: operation.id, kind: 'verification-gate-command-acknowledged',
		sourceId: operation.expectedSource, baseId: operation.expectedBase,
		payload: { resourceId: current.id, gateId: current.metadata.gateId, executionId: claim.executionId, attemptId: claim.attemptId,
			invocationId: claim.invocationId, workspacePath: claim.workspacePath, destinationKey: claim.destinationKey,
			commandIndex, exitCode: shell.exitCode, signal: shell.signal, stdoutClosed: true, stderrClosed: true,
			outputPersistenceComplete: true, originalExitObserved: true, stdout: shell.output.stdout, stderr: shell.output.stderr, candidateId: current.metadata.candidateId }, createdAt: new Date().toISOString() }
	const stopped: WriterClaim = { ...latest, phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true, stopReceiptId: receiptId }
	await store.appendReceiptAndTransition(resourceSchema, current.id, current, receipt,
		(row) => ({ ...row, state: 'held' as const, metadata: { ...row.metadata, claim: stopped, lastAcknowledgedCommand: commandIndex }, updatedAt: new Date().toISOString() }))
	return true
	})
}

async function releaseGateResource(store: WorkflowStore, resource: ResourceRecord, operation: OperationRecord, gate: GateRecord, execution: ExecutionRecord, failures: OutputAppendFailure[]): Promise<void> {
	const current = await store.read(resourceSchema, resource.id)
	if (!current || current.state === 'released') return
	const claim = readWriterClaim(current)
	if (!claim || failures.length > 0) return
	const noChildLaunched = current.state === 'reserved' && claim.phase === 'reserved' && gate.commands.length === 0
	assertGateCommandHistory({ history: await store.readHistory(receiptSchema), resource: current, claim, operation, commands: gate.commands })
	if (!noChildLaunched && (current.state !== 'held' || !await gateResourceStopProof(store, current, claim))) return
	const id = randomUUID()
	const receipt: ReceiptRecord = {
		id, changeId: current.changeId, operationId: operation.id, kind: 'verification-gate-terminal',
		sourceId: operation.expectedSource, baseId: operation.expectedBase,
		payload: {
			resourceId: current.id, gateId: gate.id, executionId: execution.id, candidateId: gate.candidateId,
			attemptId: claim.attemptId, invocationId: claim.invocationId, workspacePath: claim.workspacePath,
			destinationKey: claim.destinationKey, stdoutClosed: true, stderrClosed: true,
			outputPersistenceComplete: true, noChildLaunched, originalExitObserved: !noChildLaunched,
			outcome: gate.status,
		}, createdAt: new Date().toISOString(),
	}
	const stopped: WriterClaim = {
		...claim, phase: 'stopped', originalExitObserved: !noChildLaunched,
		stdoutClosed: true, stderrClosed: true, stopReceiptId: id,
	}
	const state: ResourceRecord['state'] = gate.status === 'interrupted' ? 'held' : 'released'
	await store.appendReceiptAndTransition(resourceSchema, current.id,
		{ state: current.state, ownerInvocationId: current.ownerInvocationId, metadata: current.metadata }, receipt,
		(row) => ({ ...row, state, ownerInvocationId: state === 'released' ? null : row.ownerInvocationId,
			metadata: { ...row.metadata, claim: stopped }, updatedAt: new Date().toISOString() }))
}

type GateReuseArgs = {
	currentAcceptance?: boolean
	currentGateContext?: OperationGateContext
	store: WorkflowStore
	requestedGateId: string
	request: GateRunRequest
	binding: ProducerAdmission
	workspace: string
	projectRoot: string
	configPath: string
	policy: string[]
	policySha256: string
	context: GateContext
	frozenInputs: Record<string, unknown>
	sourceKey: string
	inputKey: string
}

// Private deterministic test seam holds a final input observation at the Repo fence.
const reuseFenceTestSeam: { holdAfterFinalObservations: (() => Promise<void>) | null } = { holdAfterFinalObservations: null }

/** Reuse only a host-selected, fully complete terminal Gate under an exact live binding. */
async function tryReuseGate(args: GateReuseArgs): Promise<{ gate: GateRecord; executionId: string } | null> {
	const { request, store, binding } = args
	if (request.signal?.aborted || !args.currentAcceptance && ['slice-merge', 'change-merge', 'post-merge'].includes(request.step)) return null
	const [gates, executions] = await Promise.all([store.readHistory(gateSchema), store.readHistory(executionSchema)])
	const matches = gates.filter((gate) => gate.id === args.requestedGateId)
	if (matches.length !== 1) return null
	const gate = matches[0]!
	const sameCandidatePhase = gates.filter((candidateGate) => candidateGate.candidateId === binding.candidate.id && candidateGate.changeId === binding.candidate.changeId && candidateGate.step === request.step)
		.map((candidateGate) => {
			const matchingExecutions = executions.filter((candidateExecution) => candidateExecution.metadata.gateId === candidateGate.id)
			return { gate: candidateGate, execution: matchingExecutions.length === 1 ? matchingExecutions[0]! : null }
		})
	if (!sameCandidatePhase.length) return null
	const latestTimestamp = sameCandidatePhase.reduce((latest, pair) => pair.gate.createdAt > latest ? pair.gate.createdAt : latest, '')
	const latestRows = sameCandidatePhase.filter((pair) => pair.gate.createdAt === latestTimestamp)
	if (latestRows.length !== 1 || latestRows[0]!.gate.id !== gate.id || latestRows[0]!.execution?.metadata.attemptId !== binding.attempt.id) return null
	if (gate.changeId !== binding.candidate.changeId || gate.candidateId !== binding.candidate.id || gate.step !== request.step
		|| gate.baseSha !== binding.candidate.baseSha || gate.sourceKey !== args.sourceKey || gate.inputKey !== args.inputKey
		|| JSON.stringify(gate.policy) !== JSON.stringify(args.policy)) return null
	const executionMatches = executions.filter((execution) => execution.metadata.gateId === gate.id)
	if (executionMatches.length !== 1) return null
	const execution = executionMatches[0]!
	const finalAdmission = readAdmission(execution.metadata.finalAdmission)
	if (finalAdmission instanceof PipeError || finalAdmission.admissible !== true || finalAdmission.reason !== null
		|| execution.metadata.outcomeSnapshot !== execution.outcome || execution.outcome !== gate.status) return null
	if (execution.changeId !== binding.candidate.changeId || execution.operationId !== binding.candidate.operationId
		|| execution.revisionId !== binding.candidate.revisionId || execution.attempt !== binding.attempt.ordinal
		|| execution.contextSnapshot.step !== request.step || execution.contextSnapshot.projectRoot !== args.projectRoot
		|| execution.contextSnapshot.configPath !== args.configPath || execution.contextSnapshot.policySha256 !== args.policySha256
		|| JSON.stringify(execution.contextSnapshot.policy) !== JSON.stringify(args.policy)
		|| execution.contextSnapshot.inputKey !== args.inputKey || execution.contextSnapshot.sourceKey !== args.sourceKey
		|| execution.contextSnapshot.baseSha !== binding.candidate.baseSha
		|| JSON.stringify(execution.contextSnapshot.reservedEnvironment) !== JSON.stringify(args.context)
		|| JSON.stringify(execution.contextSnapshot.actualInputs) !== JSON.stringify(args.frozenInputs)
		|| finalAdmission.admissible !== true || finalAdmission.reason !== null
		|| execution.metadata.gateKind !== 'verification' || execution.metadata.attemptId !== binding.attempt.id
		|| execution.metadata.attemptOrdinal !== binding.attempt.ordinal
		|| execution.metadata.sourceKey !== args.sourceKey || execution.metadata.inputKey !== args.inputKey
		|| execution.metadata.policySha256 !== args.policySha256
		|| execution.metadata.producerAdmissionKey !== (args.currentGateContext
			? (await readHistoricalGateProducer(store, gate.id)).key : producerAdmissionKey(binding))
		|| !isRecord(execution.metadata.finalAdmission) || execution.metadata.finalAdmission.admissible !== true
		|| execution.metadata.finalAdmission.reason !== null || execution.metadata.outcomeSnapshot !== execution.outcome) return null
	const truthfullyEmpty = args.policy.length === 0 && gate.status === 'empty' && execution.outcome === 'empty' && gate.commands.length === 0
	const passed = args.policy.length > 0 && gate.status === 'passed' && execution.outcome === 'passed'
	if (!truthfullyEmpty && !passed) return null
	if (gate.commands.length !== args.policy.length || JSON.stringify(gate.commands.map((command) => command.command)) !== JSON.stringify(args.policy)) return null
	for (const [index, command] of args.policy.entries()) {
		const evidence = gate.commands[index]
		if (!isRecord(evidence) || evidence.command !== command || evidence.status !== 'passed'
			|| evidence.exitCode !== 0 || evidence.signal !== null || evidence.spawnError !== null || evidence.streamError !== null
			|| evidence.sourceReadOnlyAdmissible !== true || evidence.sourceBeforeKey !== args.sourceKey || evidence.sourceAfterKey !== args.sourceKey
			|| !isRecord(evidence.stdout) || evidence.stdout.complete !== true
			|| !isRecord(evidence.stderr) || evidence.stderr.complete !== true
			|| !Array.isArray(evidence.outputAppendFailures) || evidence.outputAppendFailures.length !== 0) return null
	}
	if (truthfullyEmpty && gate.commands.length !== 0) return null

	// Rebuild source, input, owner config, and durable admission immediately before accepting history.
	const currentConfig = await loadConfig(args.projectRoot)
	if (path.resolve(currentConfig.projectRoot) !== args.projectRoot || currentConfig.loaded[0]?.path !== args.configPath
		|| resolveStoragePath(currentConfig.config, args.projectRoot) !== store.identity.filePath
		|| JSON.stringify(currentConfig.config.work.gate) !== JSON.stringify(args.policy)) return null
	const [currentSource, currentInputs, currentAdmission] = await Promise.all([
		observeGitSourceState(args.workspace, gateTransportExemptions(binding)),
		observeAppliedInputContents(binding.inputs),
		checkCurrentBinding(store, binding, args.currentGateContext),
	])
	if (sourceStateKey(currentSource) !== args.sourceKey || currentSource.head !== binding.candidate.sourceSha
		|| currentSource.dirtyPaths.length !== 0 || currentSource.untracked.length !== 0
		|| currentInputs.some((item) => item.status !== 'present') || sha256(JSON.stringify(currentInputs)) !== binding.inputObservationKey
		|| !currentAdmission.admissible || request.signal?.aborted) return null

	const chunks = await store.readOutputChunks(execution.id).catch(() => null)
	if (!chunks) return null
	for (const stream of ['stdout', 'stderr'] as const) {
		const recorded = gate.commands.map((command) => isRecord(command[stream]) ? command[stream] as Record<string, unknown> : null)
		if (recorded.some((evidence) => evidence === null)) return null
		const expectedCount = recorded.reduce((sum, evidence) => sum + (typeof evidence!.chunkCount === 'number' ? evidence!.chunkCount : NaN), 0)
		const expectedBytes = recorded.reduce((sum, evidence) => sum + (typeof evidence!.totalBytes === 'number' ? evidence!.totalBytes : NaN), 0)
		const relevant = chunks.filter((chunk) => chunk.stream === stream)
		if (!Number.isSafeInteger(expectedCount) || expectedCount !== relevant.length
			|| relevant.some((chunk) => chunk.executionId !== execution.id || chunk.changeId !== gate.changeId
				|| !Number.isSafeInteger(chunk.encodedBytes) || chunk.encodedBytes < 0 || chunk.encodedBytes !== Buffer.byteLength(chunk.payload, 'utf8'))
			|| relevant.reduce((sum, chunk) => sum + chunk.encodedBytes, 0) !== expectedBytes) return null
		let offset = 0
		for (const evidence of recorded) {
			const count = evidence!.chunkCount
			if (typeof count !== 'number' || !Number.isSafeInteger(count) || count < 0) return null
			const selected = relevant.slice(offset, offset + count)
			if (selected.length !== count || evidence!.firstSequence !== (selected[0]?.sequence ?? null)
				|| evidence!.lastSequence !== (selected.at(-1)?.sequence ?? null)
				|| evidence!.retainedBytes !== evidence!.totalBytes || evidence!.retainedBytes !== selected.reduce((sum, chunk) => sum + chunk.encodedBytes, 0)) return null
			offset += count
		}
		if (offset !== relevant.length) return null
	}
	const finalSourcePromise = observeGitSourceState(args.workspace, gateTransportExemptions(binding))
	const finalConfigPromise = loadConfig(args.projectRoot)
	const finalInputsPromise = observeAppliedInputContents(binding.inputs)
	const [finalConfig, finalSource, finalInputs] = await Promise.all([
		finalConfigPromise,
		finalSourcePromise,
		finalInputsPromise,
	])
	await reuseFenceTestSeam.holdAfterFinalObservations?.()
	if (path.resolve(finalConfig.projectRoot) !== args.projectRoot || finalConfig.loaded[0]?.path !== args.configPath
		|| resolveStoragePath(finalConfig.config, args.projectRoot) !== store.identity.filePath
		|| JSON.stringify(finalConfig.config.work.gate) !== JSON.stringify(args.policy)
		|| sourceStateKey(finalSource) !== args.sourceKey || finalSource.head !== binding.candidate.sourceSha
		|| finalSource.dirtyPaths.length !== 0 || finalSource.untracked.length !== 0
		|| finalInputs.some((item) => item.status !== 'present') || sha256(JSON.stringify(finalInputs)) !== binding.inputObservationKey
		|| request.signal?.aborted) return null
	// Re-read mutable durable admission only after independent FS/config observations.
	// This session is the logical Stop/reuse fence; no history walk or child wait is
	// performed while holding it.
	return store.withSession(async () => {
		const reuseAdmission = await readCurrentBindingInSession(store, binding, args.currentGateContext)
		if (!reuseAdmission.admissible || request.signal?.aborted) return null
		return { gate, executionId: execution.id }
	}).catch(() => null)
}

/** Reconstruct classification from persisted host records, never caller flags. */
export async function readGateFailureEvidence(args: { store: WorkflowStore; gateId: string; executionId: string }): Promise<GateFailureEvidence> {
	return args.store.withSession(async () => {
		const [gate, execution] = await Promise.all([args.store.read(gateSchema, args.gateId), args.store.read(executionSchema, args.executionId)])
		if (!gate || !execution || execution.metadata.gateId !== gate.id || execution.changeId !== gate.changeId
			|| execution.outcome !== gate.status || execution.metadata.outcomeSnapshot !== gate.status)
			throw new Error('Gate failure evidence lacks its exact persisted Gate/Execution outcome.')
		return makeGateFailureEvidence({ store: args.store, gate, execution, appendFailures: [] })
	})
}

async function makeGateFailureEvidence(args: {
	store: WorkflowStore
	gate: GateRecord
	execution: ExecutionRecord
	appendFailures: OutputAppendFailure[]
}): Promise<GateFailureEvidence> {
	const persistedExecution = await args.store.read(executionSchema, args.execution.id).catch(() => null)
	let persistedGate: GateRecord | null
	try { persistedGate = await args.store.read(gateSchema, args.gate.id) } catch { persistedGate = null }
	const gateForEvidence = persistedGate ?? args.gate
	const persistedAdmission = parseAdmission(persistedExecution?.metadata.finalAdmission)
	const coherentOutcome = persistedGate !== null && persistedGate.id === args.gate.id
		&& persistedGate.candidateId === args.gate.candidateId && persistedGate.changeId === args.gate.changeId
		&& persistedExecution !== null && persistedExecution.metadata.gateId === persistedGate.id
		&& persistedExecution.changeId === persistedGate.changeId && persistedExecution.outcome === persistedGate.status
		&& persistedExecution.metadata.outcomeSnapshot === persistedExecution.outcome
	const commandRecords = gateForEvidence.commands.map((command, index): GateCommandFailureEvidence => {
		const stdout = isRecord(command.stdout) ? command.stdout : {}
		const stderr = isRecord(command.stderr) ? command.stderr : {}
		const status = command.status === 'passed' || command.status === 'failed' || command.status === 'interrupted' ? command.status : 'unknown'
		const commandFailures = Array.isArray(command.outputAppendFailures) ? command.outputAppendFailures : []
		const hasAppendFailure = commandFailures.length > 0 || args.appendFailures.some((failure) => failure.chunk.executionId === args.execution.id)
		return {
			index, command: hasAppendFailure ? `[command ${index + 1}; text retained in immutable Gate record]` : typeof command.command === 'string' ? command.command : '[command identity unavailable]', status,
			exitCode: typeof command.exitCode === 'number' ? command.exitCode : null,
			signal: typeof command.signal === 'string' ? command.signal : null,
			spawnError: typeof command.spawnError === 'string' ? command.spawnError : null,
			streamError: typeof command.streamError === 'string' ? command.streamError : null,
			stdoutComplete: stdout.complete === true, stderrComplete: stderr.complete === true,
			sourceBeforeKey: typeof command.sourceBeforeKey === 'string' ? command.sourceBeforeKey : null,
			sourceAfterKey: typeof command.sourceAfterKey === 'string' ? command.sourceAfterKey : null,
			sourceChangedPaths: isRecord(command.sourceChangedPaths) && Array.isArray(command.sourceChangedPaths.paths)
				? command.sourceChangedPaths.paths.filter((item): item is string => typeof item === 'string') : [],
			sourceChangedPathCount: isRecord(command.sourceChangedPaths) && typeof command.sourceChangedPaths.count === 'number' ? command.sourceChangedPaths.count : null,
			sourceChangedPathsTruncated: isRecord(command.sourceChangedPaths) && typeof command.sourceChangedPaths.truncated === 'boolean' ? command.sourceChangedPaths.truncated : null,
			sourceRefOrIndexChanged: typeof command.sourceRefOrIndexChanged === 'boolean' ? command.sourceRefOrIndexChanged : null,
			admission: parseAdmission(command.admission),
		}
	})
	let persistedChunks: OutputChunkRecord[] | null = null
	try { persistedChunks = await args.store.readOutputChunks(args.execution.id) } catch { /* Preserve incomplete as explicit uncertainty. */ }
	const persistedBytesByStream = new Map<'stdout' | 'stderr', number>([['stdout', 0], ['stderr', 0]])
	const persistedCountByStream = new Map<'stdout' | 'stderr', number>([['stdout', 0], ['stderr', 0]])
	for (const chunk of persistedChunks ?? []) {
		if (chunk.executionId !== args.execution.id || chunk.changeId !== args.gate.changeId || chunk.stream === 'system') continue
		persistedBytesByStream.set(chunk.stream, (persistedBytesByStream.get(chunk.stream) ?? 0) + chunk.encodedBytes)
		persistedCountByStream.set(chunk.stream, (persistedCountByStream.get(chunk.stream) ?? 0) + 1)
	}
	const streamsComplete = (['stdout', 'stderr'] as const).every((stream) => {
		const expectedCount = gateForEvidence.commands.reduce((sum, raw) => sum + (isRecord(raw[stream]) && typeof raw[stream].chunkCount === 'number' ? raw[stream].chunkCount : NaN), 0)
		const expectedBytes = gateForEvidence.commands.reduce((sum, raw) => sum + (isRecord(raw[stream]) && typeof raw[stream].totalBytes === 'number' ? raw[stream].totalBytes : NaN), 0)
		return Number.isSafeInteger(expectedCount) && Number.isSafeInteger(expectedBytes)
			&& expectedCount === persistedCountByStream.get(stream) && expectedBytes === persistedBytesByStream.get(stream)
	})
	const expectedBytes = gateForEvidence.commands.reduce((sum, raw) => {
		const stdout = isRecord(raw.stdout) && typeof raw.stdout.totalBytes === 'number' ? raw.stdout.totalBytes : NaN
		const stderr = isRecord(raw.stderr) && typeof raw.stderr.totalBytes === 'number' ? raw.stderr.totalBytes : NaN
		return sum + stdout + stderr
	}, 0)
	const persistedBytes = persistedChunks?.reduce((sum, chunk) => sum + chunk.encodedBytes, 0) ?? NaN
	const appendFailureEvidence = args.appendFailures.map(({ chunk, error }) => ({ stream: chunk.stream as 'stdout' | 'stderr', sequence: chunk.sequence, persistence: 'unknown' as const, error, payloadStatus: 'not-known-persisted' as const }))
	const sourceViolation = gateForEvidence.commands.some((command) => command.sourceReadOnlyAdmissible === false || command.sourceRefOrIndexChanged === true
		|| (isRecord(command.sourceChangedPaths) && typeof command.sourceChangedPaths.count === 'number' && command.sourceChangedPaths.count !== 0))
	const allSourceObservationsExact = gateForEvidence.commands.every((command) => command.sourceBeforeKey === args.gate.sourceKey
		&& command.sourceAfterKey === args.gate.sourceKey && command.sourceReadOnlyAdmissible === true)
	const incomplete = persistedChunks === null || !streamsComplete || appendFailureEvidence.length > 0 || persistedBytes !== expectedBytes
	const admission = persistedAdmission === null
		? { admissible: false, reason: 'Persisted final admission evidence is structurally unknown.' }
		: persistedAdmission
	const coherentCommandAdmissions = commandRecords.every((_command, index) => {
		const raw = gateForEvidence.commands[index]?.admission
		return raw === null || parseAdmission(raw) !== null
	})
	const coherentCommandEvidence = commandRecords.every((_command, index) => {
		const raw = gateForEvidence.commands[index] ?? {}
		return typeof raw.command === 'string' && raw.command.length > 0
			&& (raw.status === 'passed' || raw.status === 'failed' || raw.status === 'interrupted')
			&& (raw.exitCode === null || (typeof raw.exitCode === 'number' && Number.isSafeInteger(raw.exitCode)))
			&& (raw.signal === null || typeof raw.signal === 'string')
			&& (raw.spawnError === null || typeof raw.spawnError === 'string')
			&& (raw.streamError === null || typeof raw.streamError === 'string')
			&& (raw.sourceBeforeKey === null || typeof raw.sourceBeforeKey === 'string')
			&& (raw.sourceAfterKey === null || typeof raw.sourceAfterKey === 'string')
			&& isValidStreamEvidence(raw.stdout) && isValidStreamEvidence(raw.stderr)
			&& isRecord(raw.sourceChangedPaths) && Array.isArray(raw.sourceChangedPaths.paths)
			&& raw.sourceChangedPaths.paths.every((item) => typeof item === 'string')
			&& Number.isSafeInteger(raw.sourceChangedPaths.count) && (raw.sourceChangedPaths.count as number) >= raw.sourceChangedPaths.paths.length
			&& raw.sourceChangedPaths.truncated === ((raw.sourceChangedPaths.count as number) > raw.sourceChangedPaths.paths.length)
			&& typeof raw.sourceRefOrIndexChanged === 'boolean'
			&& typeof raw.sourceReadOnlyAdmissible === 'boolean'
			&& (raw.sourceObservationError === null || typeof raw.sourceObservationError === 'string')
			&& Array.isArray(raw.outputAppendFailures) && raw.outputAppendFailures.every(isValidAppendFailureEvidence)
			&& (raw.admission === null || parseAdmission(raw.admission) !== null)
	})
	let historyAdmissible = true
	if (coherentOutcome && !incomplete) {
		try {
			const resources = (await args.store.list(resourceSchema)).filter((row) => row.kind === 'verification-gate'
				&& (row.metadata.gateId === args.gate.id || row.metadata.executionId === args.execution.id))
			if (resources.length !== 1) throw new Error('Gate failure Resource history is ambiguous.')
			const resource = resources[0]!, claim = readWriterClaim(resource), operation = await args.store.read(operationSchema, resource.operationId)
			if (!claim || !operation) throw new Error('Gate failure owner history is unavailable.')
			assertGateCommandHistory({ history: await args.store.readHistory(receiptSchema), resource, claim, operation, commands: gateForEvidence.commands })
		} catch { historyAdmissible = false }
	}
	const category: GateFailureEvidence['category'] = !historyAdmissible || !coherentOutcome || persistedAdmission === null || !coherentCommandAdmissions || !coherentCommandEvidence ? 'unknown'
		: args.gate.status === 'interrupted' ? 'interrupted'
		: sourceViolation ? 'source-violation'
			: incomplete || commandRecords.some((command) => !command.stdoutComplete || !command.stderrComplete) ? 'output-incomplete'
		: !admission.admissible || !allSourceObservationsExact ? 'admission-hold'
					: commandRecords.some((command) => command.spawnError !== null || command.streamError !== null || command.signal !== null) ? 'process-protocol-failure'
						: commandRecords.some((command) => command.status === 'failed' && command.exitCode !== null) ? 'verified-command-failure' : 'unknown'
	return {
		kind: 'gate-failure-evidence.v1', category, gateId: args.gate.id, executionId: args.execution.id,
		candidateId: args.gate.candidateId, step: args.gate.step, outcome: coherentOutcome ? persistedExecution!.outcome : null,
		finalAdmission: admission, commands: commandRecords, persistedOutputChunkIds: persistedChunks?.map((chunk) => chunk.id) ?? [],
		persistedOutputComplete: persistedChunks !== null && !incomplete, appendFailures: appendFailureEvidence,
	}
}

async function checkCurrentBinding(store: WorkflowStore, binding: ProducerAdmission, gateContext?: OperationGateContext): Promise<Admission> {
	try {
		return await store.withSession(() => readCurrentBindingInSession(store, binding, gateContext))
	} catch (error) {
		const reason = errorText(error)
		return { admissible: false, reason: reason === 'Current Operation expected version changed.' || reason === 'Current Operation status changed.' ? reason : `Current Candidate admission chain/input freshness read failed: ${reason}` }
	}
}

/** Recheck mutable durable bindings without opening a nested Repo session or rereading immutable S3 history. */
async function readCurrentBindingInSession(store: WorkflowStore, binding: ProducerAdmission, gateContext?: OperationGateContext): Promise<Admission> {
	try {
		const candidate = await store.read(candidateSchema, binding.candidate.id)
		if (!candidate) throw new Error(`Current Candidate '${binding.candidate.id}' disappeared.`)
		const [operation, change, revision, attempt, resource, execution] = await Promise.all([
			store.read(operationSchema, binding.operation.id),
			store.read(changeSchema, binding.change.id),
			store.read(revisionSchema, binding.revision.id),
			store.read(attemptSchema, binding.attempt.id),
			binding.resource ? store.read(resourceSchema, binding.resource.id) : Promise.resolve(null),
			binding.execution ? store.read(executionSchema, binding.execution.id) : Promise.resolve(null),
		])
		if (!operation || !change || !revision || !attempt || !resource || !execution)
			throw new Error('Current Operation, Change, Revision, Attempt, Candidate resource, or producer Execution disappeared.')
		if (operation.expectedVersion !== binding.operation.expectedVersion)
			return { admissible: false, reason: 'Current Operation expected version changed.' }
		if (operation.status !== binding.operation.status)
			return { admissible: false, reason: 'Current Operation status changed.' }
		if (operation.changeId !== candidate.changeId || operation.revisionId !== candidate.revisionId
			|| !await isCurrentOperationRevision(store, operation, change.activeRevisionId) || revision.changeId !== candidate.changeId || change.closedAt !== null
			|| attempt.changeId !== operation.changeId || attempt.operationId !== operation.id
			|| BigInt(attempt.ordinal) > BigInt(operation.attemptCount))
			throw new Error('Current Candidate/Operation/Change/Revision/Attempt durable binding changed.')
		if (operation.desiredControl !== 'running')
			return { admissible: false, reason: `Current Operation durable control is ${operation.desiredControl}.`, requestedStop: operation.desiredControl === 'stopping' || operation.desiredControl === 'stopped' }
		let operationMatches = JSON.stringify(operation) === JSON.stringify(binding.operation)
		if (!operationMatches && gateContext) {
			const { readExactOperationCheckpointProducer } = await import('./operations.ts')
			const producerOperation = await readExactOperationCheckpointProducer({ store, currentOperation: operation, gateContext })
			if (producerOperation && isDeepStrictEqual(producerOperation, binding.operation)) {
				const history = await readHistoricalGateProducer(store, gateContext.gateId)
				operationMatches = history.key === producerAdmissionKey({ ...binding, operation: producerOperation })
			}
		}
		if (!operationMatches
			|| JSON.stringify(change) !== JSON.stringify(binding.change)
			|| JSON.stringify(revision) !== JSON.stringify(binding.revision)
			|| JSON.stringify(attempt) !== JSON.stringify(binding.attempt)
			|| JSON.stringify(candidate) !== JSON.stringify(binding.candidate)
			|| JSON.stringify(resource) !== JSON.stringify(binding.resource)
			|| JSON.stringify(execution) !== JSON.stringify(binding.execution))
			throw new Error('Current Candidate/Operation/Change/Revision/Attempt/Resource/Execution durable binding changed.')
		if (binding.chain) {
			const currentChain = await readProducerTransportChain({ store, candidate, operation, workspaceBinding: binding.workspaceBinding, currentInputs: 'exact' })
			if (currentChain.key !== binding.chain.key) throw new Error('Current canonical producer transport/input chain changed.')
		}
		const currentInputs = await observeAppliedInputContents(binding.inputs)
		if (currentInputs.some((item) => item.status !== 'present') || sha256(JSON.stringify(currentInputs)) !== binding.inputObservationKey)
			throw new Error('Current copied input contents differ from the admitted S3 observation.')
		if (binding.transport && !binding.chain) await readProducerTransport({ value: resource.metadata.transport, execution, operation, workspacePath: binding.workspaceBinding.workspacePath })
		return { admissible: true, reason: null }
	} catch (error) {
		const reason = errorText(error)
		return { admissible: false, reason: reason === 'Current Operation expected version changed.' || reason === 'Current Operation status changed.'
			? reason : `Current Candidate admission chain/input freshness read failed: ${reason}` }
	}
}

function isRequestedStopAdmission(admission: Admission): boolean {
	return !admission.admissible && admission.requestedStop === true
}

async function readCurrentGateControl(store: WorkflowStore, binding: ProducerAdmission): Promise<Admission> {
	try {
		const current = await store.read(operationSchema, binding.operation.id)
		if (!current) return { admissible: false, reason: 'Current gate control read failed: Operation disappeared.' }
		if (current.desiredControl !== 'running')
			return { admissible: false, reason: `Current Operation durable control is ${current.desiredControl}.`, requestedStop: current.desiredControl === 'stopping' || current.desiredControl === 'stopped' }
		if (current.status !== binding.operation.status)
			return { admissible: false, reason: 'Current Operation status changed.' }
		if (current.expectedVersion !== binding.operation.expectedVersion)
			return { admissible: false, reason: 'Current Operation expected version changed.' }
		if (JSON.stringify({ ...current, desiredControl: 'running' }) !== JSON.stringify({ ...binding.operation, desiredControl: 'running' }))
			return { admissible: false, reason: 'Current Operation binding changed.' }
		return { admissible: true, reason: null }
	} catch (error) {
		return { admissible: false, reason: `Current gate control read failed: ${errorText(error)}` }
	}
}

async function runShellCommand(args: {
	command: string
	cwd: string
	env: typeof process.env
	signal?: AbortSignal
	store: WorkflowStore
	binding: ProducerAdmission
	candidate: CandidateRecord
	executionId: string
	sequences: Record<'stdout' | 'stderr', bigint>
}): Promise<ShellResult> {
	const streams: Record<'stdout' | 'stderr', StreamState> = {
		stdout: { totalBytes: 0, retainedBytes: 0, chunkCount: 0, firstSequence: null, sequence: args.sequences.stdout },
		stderr: { totalBytes: 0, retainedBytes: 0, chunkCount: 0, firstSequence: null, sequence: args.sequences.stderr },
	}
	const failures: OutputAppendFailure[] = []
	let spawnError: string | null = null
	let streamError: string | null = null
	let aborted = false
	let stopReason: ShellResult['stopReason'] = null
	let stopAdmission: Admission | null = null
	let stopSignalSent = false
	let closed = false
	let resolveClose!: (result: { exitCode: number | null; signal: string | null }) => void
	const closeResult = new Promise<{ exitCode: number | null; signal: string | null }>((resolve) => { resolveClose = resolve })
	const child = spawn('/bin/sh', ['-c', args.command], { cwd: args.cwd, env: args.env, stdio: ['ignore', 'pipe', 'pipe'] })
	const stopOwnedChild = (): void => {
		if (closed || stopSignalSent) return
		stopSignalSent = true
		child.kill('SIGINT')
	}
	const onAbort = (): void => { aborted = true; stopReason ??= 'signal'; stopOwnedChild() }
	const onInterrupt = (): void => { onAbort() }
	process.on('SIGINT', onInterrupt)
	child.once('error', (error) => { spawnError = error.message })
	child.once('close', (exitCode, signal) => { closed = true; resolveClose({ exitCode, signal }) })
	args.signal?.addEventListener('abort', onAbort, { once: true })
	if (args.signal?.aborted) onAbort()

	const onAppendFailure = (): void => stopOwnedChild()
	const stdoutTask = drainStream(child.stdout, streams.stdout, (text) => persistText({ store: args.store, candidate: args.candidate, executionId: args.executionId, stream: 'stdout', state: streams.stdout, text, failures, onAppendFailure }))
	const stderrTask = drainStream(child.stderr, streams.stderr, (text) => persistText({ store: args.store, candidate: args.candidate, executionId: args.executionId, stream: 'stderr', state: streams.stderr, text, failures, onAppendFailure }))
	let polling = true
	let pollTimer: ReturnType<typeof setTimeout> | null = null
	let onChildClose: (() => void) | null = null
	let pollInFlight: Promise<void> | null = null
	let resolveStopPoll!: () => void
	const stopPoll = new Promise<void>((resolve) => { resolveStopPoll = resolve })
	const poll = (): void => {
		if (pollInFlight) return
		if (!polling || closed) {
			polling = false
			resolveStopPoll()
			return
		}
		const currentPoll = (async (): Promise<void> => {
			const current = await readCurrentGateControl(args.store, args.binding).catch((error: unknown) => ({ admissible: false, reason: `Current gate control/binding read failed: ${errorText(error)}` }))
			if (!current.admissible) {
				stopAdmission = current
				stopReason = isRequestedStopAdmission(current) ? 'control'
					: current.reason?.includes('read failed') === true ? 'read-failure' : 'binding'
				aborted = true
				stopOwnedChild()
				polling = false
				resolveStopPoll()
				return
			}
			if (polling && !closed) pollTimer = setTimeout(poll, 50)
			else {
				polling = false
				resolveStopPoll()
			}
		})().finally(() => {
			if (pollInFlight === currentPoll) pollInFlight = null
			if (!polling || closed) resolveStopPoll()
		})
		pollInFlight = currentPoll
	}
	onChildClose = (): void => {
		polling = false
		if (pollTimer) clearTimeout(pollTimer)
		if (!pollInFlight) resolveStopPoll()
	}
	child.on('close', onChildClose)
	poll()

	try {
		const [stdoutError, stderrError, closedResult] = await Promise.all([stdoutTask, stderrTask, closeResult, stopPoll])
		streamError = stdoutError ?? stderrError
		args.sequences.stdout = streams.stdout.sequence
		args.sequences.stderr = streams.stderr.sequence
		return {
			...closedResult,
			aborted: aborted || args.signal?.aborted === true,
			spawnError,
			streamError,
			stopReason,
			stopAdmission,
			output: {
				stdout: streamEvidence(streams.stdout, failures.some((failure) => failure.chunk.stream === 'stdout')),
				stderr: streamEvidence(streams.stderr, failures.some((failure) => failure.chunk.stream === 'stderr')),
				appendFailures: failures,
			},
		}
	} finally {
		polling = false
		if (pollTimer) clearTimeout(pollTimer)
		args.signal?.removeEventListener('abort', onAbort)
		process.removeListener('SIGINT', onInterrupt)
		if (onChildClose) child.removeListener('close', onChildClose)
	}
}

async function drainStream(stream: Readable | null, state: StreamState, append: (text: string) => Promise<void>): Promise<string | null> {
	if (!stream) return null
	const decoder = new StringDecoder('utf8')
	let streamError: string | null = null
	try {
		for await (const bytes of stream) {
			const buffer = Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes as Uint8Array)
			const text = decoder.write(buffer)
			if (!text) continue
			state.totalBytes += Buffer.byteLength(text, 'utf8')
			try { await appendDecoded(text, append) }
			catch (error) { streamError ??= errorText(error) }
		}
		const rest = decoder.end()
		if (rest) {
			state.totalBytes += Buffer.byteLength(rest, 'utf8')
			try { await appendDecoded(rest, append) }
			catch (error) { streamError ??= errorText(error) }
		}
		return streamError
	} catch (error) {
		return errorText(error)
	}
}

async function appendDecoded(text: string, append: (text: string) => Promise<void>): Promise<void> {
	for (const part of utf8Chunks(text, maximumOutputChunkBytes)) await append(part)
}

async function persistText(args: PersistArgs): Promise<void> {
	if (args.failures.length > 0) return
	const chunk: OutputChunkRecord = {
		id: randomUUID(),
		changeId: args.candidate.changeId,
		executionId: args.executionId,
		stream: args.stream,
		sequence: (args.state.sequence + 1n).toString(),
		payload: args.text,
		encodedBytes: Buffer.byteLength(args.text, 'utf8'),
		createdAt: new Date().toISOString(),
	}
	try {
		await args.store.appendOutputChunk(chunk)
		args.state.sequence += 1n
		args.state.retainedBytes += chunk.encodedBytes
		args.state.chunkCount += 1
		args.state.firstSequence ??= chunk.sequence
	} catch (error) {
		args.failures.push({ chunk, persistence: 'unknown', error: boundedText(errorText(error), 1024) })
		args.onAppendFailure()
		throw error
	}
}

function streamEvidence(state: StreamState, failed: boolean): StreamEvidence {
	return { chunkCount: state.chunkCount, firstSequence: state.firstSequence, lastSequence: state.chunkCount ? state.sequence.toString() : null, totalBytes: state.totalBytes, retainedBytes: state.retainedBytes, complete: !failed && state.totalBytes === state.retainedBytes }
}

function* utf8Chunks(text: string, byteLimit: number): Generator<string> {
	let current = ''
	let used = 0
	for (const character of text) {
		const bytes = Buffer.byteLength(character, 'utf8')
		if (used > 0 && used + bytes > byteLimit) {
			yield current
			current = ''
			used = 0
		}
		current += character
		used += bytes
	}
	if (current) yield current
}

function boundedPaths(paths: string[]): { paths: string[]; count: number; truncated: boolean } {
	const limit = 100
	return { paths: paths.slice(0, limit), count: paths.length, truncated: paths.length > limit }
}

function sha256(text: string): string { return createHash('sha256').update(text).digest('hex') }
function errorText(error: unknown): string { return error instanceof Error ? error.message : String(error) }
function boundedText(text: string, maximumBytes: number): string {
	let result = ''
	let bytes = 0
	for (const character of text) {
		const length = Buffer.byteLength(character, 'utf8')
		if (bytes + length > maximumBytes) break
		result += character
		bytes += length
	}
	return result
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterAll, afterEach } = import.meta.vitest
	const { mkdtemp, mkdir, readFile, rm, writeFile } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')
	const { exec } = await import('../utils/shell.ts')
	const { setupTestRepo } = await import('../test-utils/git-repo.ts')
	const { createRepoGit } = await import('../utils/git-ops.ts')
	const { prepareOwnedWorktree, runOwnedExecution, continueOwnedExecution } = await import('./execution.ts')
	const { receiptSchema, resourceSchema } = await import('../storages/models.ts')
	const { spawnHarness, waitForChildExit } = await import('../harnesses/process.ts')

	type Fixture = { ownerRoot: string; workspace: string; storePath: string; store: WorkflowStore; candidate: CandidateRecord; operation: OperationRecord; attempt: AttemptRecord; phase: GatePhase; cleanupRepo: () => Promise<void> }
	const fixtures: Fixture[] = []
	const pendingFixtureReadbacks = new Set<Promise<unknown>>()
	const producerSetupOwners = new Set<{ controller: AbortController; settled: Promise<unknown>; cleanup(): Promise<void> }>()
	const pendingProducerSetups = new Set<{ controller: AbortController; settled: Promise<unknown>; cleanup(): Promise<void> }>()
	const producerSetupTestSeam: { afterStoreOpen?: (root: string, store: WorkflowStore) => Promise<void> } = {}
	async function drainProducerSetups(): Promise<void> {
		const pending = [...pendingProducerSetups]
		for (const owner of pending) owner.controller.abort()
		await Promise.allSettled(pending.map((owner) => owner.settled))
		await Promise.all(pending.map((owner) => owner.cleanup()))
	}
	const timestamp = () => new Date().toISOString()
	const appendFailureMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-after-append-failure-${randomUUID()}`)
	const reusableGateMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-prepared-reuse-${randomUUID()}`)
	const changedPolicyMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-prepared-policy-${randomUUID()}`)
	const reuseStopMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-reuse-stop-${randomUUID()}`)
	const explicitRetryMarker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-prepared-retry-${randomUUID()}`)
	let appendFailureFixture: Fixture | null = null
	let latestGateFixture: Fixture | null = null
	let latestPassedGate: GateRunResult | null = null
	let latestGateMarker: string | null = null
	let continuationObservationFixture: Fixture | null = null
	const preparedAssembledFixtures: Array<{ fixture: Fixture; first: GateRunResult; marker: string; policy: string; step: GatePhase }> = []
	const pendingFixtureGates = new Map<Promise<GateRunResult>, AbortController>()
	function runFixtureGates(args: Parameters<typeof runCandidateGates>[0]): Promise<GateRunResult> {
		const controller = new AbortController()
		const signal = args.signal ? AbortSignal.any([args.signal, controller.signal]) : controller.signal
		const run = runCandidateGates({ ...args, signal })
		pendingFixtureGates.set(run, controller)
		void run.then(() => pendingFixtureGates.delete(run), () => pendingFixtureGates.delete(run))
		return run
	}
	async function drainFixtureGates(): Promise<void> {
		for (const controller of pendingFixtureGates.values()) controller.abort()
		await Promise.allSettled([...pendingFixtureGates.keys()])
	}
	const preparedCorruptionFixtures: Array<{ fixture: Fixture; first: GateRunResult; marker: string; policy: string; corruption: 'sequence' | 'bytes' }> = []
	const isolatedPreparedFixtures: Fixture[] = []
	const isolatedPreparedMarkers: string[] = []
	let failedRetryFixture: { fixture: Fixture; first: GateRunResult; marker: string } | null = null
	let interruptedRetryFixture: { fixture: Fixture; first: GateRunResult; marker: string; ready: string; release: string; policy: string[] } | null = null
	const preparedReuseFixtures = new Map<string, { fixture: Fixture; first: GateRunResult }>()
	let preparedInputReuseMarker: string
	let preparedOrderedFixture: Fixture
	const orderedMarker = path.join(tmpdir(), `trowel-gate-skipped-${randomUUID()}`)
	const orderedPolicy = [
		String.raw`printf '%s|%s|%s|%s|%s|%s|%s\n' "$TROWEL_GATE_STEP" "$TROWEL_CHANGE_ID" "$TROWEL_OPERATION_ID" "$TROWEL_SLICE_IDS" "$TROWEL_CANDIDATE_SHA" "$TROWEL_REVISION_ID" "${'${TROWEL_BASE_SHA-}'}"; printf 'out λ🙂\n'; printf 'err 漢字\n' >&2`,
		"printf 'failed λ\n' >&2; exit 7",
		`touch '${orderedMarker}'`,
	]
	const failureHandoffFixtures = new Map<string, { fixture: Fixture; result: GateRunResult; originalExecution: ExecutionRecord; originalBytes: Buffer }>()

	async function createPreparedFixture(policy: string[]): Promise<Fixture> {
		const produced = await createS3ProducerFixture({ policy })
		const candidate = (await produced.store.list(candidateSchema))[0]
		if (!candidate) throw new Error('Real S3 producer fixture failed to persist its prepared gate Candidate.')
		return {
			ownerRoot: produced.root, workspace: produced.workspacePath, storePath: produced.storePath, store: produced.store,
			candidate, operation: produced.operation, attempt: produced.attempt, phase: 'implement', cleanupRepo: produced.cleanupRepo,
		}
	}

	async function createFixture(policy: string[], options: { phase?: GatePhase; base?: boolean; mode?: 'ready' | 'partial'; continuationInputEdit?: boolean } = {}): Promise<Fixture> {
		const produced = await createS3ProducerFixture({ policy, base: options.base, mode: options.mode, continuationInputEdit: options.continuationInputEdit })
		const candidate = (await produced.store.list(candidateSchema))[0]
		if (!candidate) throw new Error('Real S3 producer fixture failed to persist its Candidate.')
		const fixture = {
			ownerRoot: produced.root, workspace: produced.workspacePath, storePath: produced.storePath, store: produced.store,
			candidate, operation: produced.operation, attempt: produced.attempt, phase: options.phase ?? 'implement',
			cleanupRepo: produced.cleanupRepo,
		}
		fixtures.push(fixture)
		return fixture
	}

	async function createUnprovenFixture(policy: string[]): Promise<Fixture> {
		const ownerRoot = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-gate-unproven-owner-'))
		await mkdir(path.join(ownerRoot, '.trowel'), { recursive: true })
		await writeFile(pathForProject(ownerRoot), JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' }, work: { gate: policy } }), 'utf8')
		const repo = await setupTestRepo({ prefix: 'trowel-gate-unproven-candidate-' })
		const sourceSha = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD'])).stdout.trim()
		const treeSha = (await exec('git', ['-C', repo.root, 'rev-parse', 'HEAD^{tree}'])).stdout.trim()
		const storePath = path.join(ownerRoot, '.trowel', 'workflow.json')
		const store = await WorkflowStore.open({ filePath: storePath, projectRoot: ownerRoot, projectId: 'gate-unproven-owner', initialize: true })
		const changeId = '1'
		const operationId = randomUUID()
		const revisionId = randomUUID()
		const candidate: CandidateRecord = { id: randomUUID(), changeId, operationId, revisionId, sourceSha, baseSha: null, treeSha, assembledTreeSha: null, createdAt: timestamp(), evidenceRefs: [] }
		const operation: OperationRecord = { id: operationId, changeId, revisionId, kind: 'sliceImplement', sliceIds: [], expectedVersion: '1', sourceRef: 'refs/heads/main', destinationRef: 'refs/heads/main', expectedSource: sourceSha, expectedBase: null, desiredControl: 'running', status: 'pending', attemptCount: '1', metadata: {}, updatedAt: timestamp() }
		const attempt: AttemptRecord = { id: randomUUID(), changeId, operationId, ordinal: '1', budget: '1', consumedAt: timestamp(), recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
		const revision: RevisionRecord = { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: { title: 'Unproven gate fixture' }, blockerGraph: {}, approvedAt: timestamp(), approvedBy: 'fixture' }
		const change: ChangeRecord = { id: changeId, title: 'Unproven gate fixture', body: 'No S3 producer receipt', targetBranch: 'main', changeBranch: 'main', createdAt: timestamp(), closedAt: null, activeRevisionId: revisionId, materialization: {} }
		await store.insertImmutable(revisionSchema, revision)
		await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp() })
		await store.admitOperation(operation, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: sourceSha, baseId: null, payload: {}, createdAt: timestamp() })
		await store.insertImmutable(candidateSchema, candidate)
		await store.insertImmutable(attemptSchema, attempt)
		const fixture = { ownerRoot, workspace: repo.root, storePath, store, candidate, operation, attempt, phase: 'implement' as const, cleanupRepo: repo.cleanup }
		fixtures.push(fixture)
		return fixture
	}

	function readBack(fixture: Fixture, executionId: string, gateId: string) {
		const readback = (async () => {
			await fixture.store.close()
			const reopened = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
			try {
				return { execution: await reopened.read(executionSchema, executionId), gate: await reopened.read(gateSchema, gateId), output: await reopened.readOutputChunks(executionId) }
			} finally { await reopened.close() }
		})()
		pendingFixtureReadbacks.add(readback)
		void readback.then(() => pendingFixtureReadbacks.delete(readback), () => pendingFixtureReadbacks.delete(readback))
		return readback
	}

	async function setExpectedVersionThroughRepo(fixture: Fixture, expectedVersion: string): Promise<void> {
		const [{ Repo }, { JsonAdapter }] = await Promise.all([import('equipped/orm'), import('equipped/orm/adapters/json')])
		const adapter = JsonAdapter.create({ filePath: fixture.storePath })
		const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
		await adapter.connect()
		try {
			await repo.session(async () => {
				const current = await repo.on(operationSchema).one().id(fixture.operation.id).find()
				if (!current) throw new Error('Operation fixture disappeared during Repo version transition.')
				await repo.on(operationSchema).one().id(fixture.operation.id).update({ ...current, expectedVersion })
			})
		} finally { await adapter.disconnect() }
	}

	async function closeChangeAndDriftOperationThroughRepo(fixture: Fixture): Promise<void> {
		const [{ Repo }, { JsonAdapter }] = await Promise.all([import('equipped/orm'), import('equipped/orm/adapters/json')])
		const adapter = JsonAdapter.create({ filePath: fixture.storePath })
		const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
		await adapter.connect()
		try {
			await repo.session(async () => {
				const change = await repo.on(changeSchema).one().id(fixture.operation.changeId).find()
				if (!change) throw new Error('Change fixture disappeared during closed-state transition.')
				await repo.on(changeSchema).one().id(fixture.operation.changeId).update({ ...change, closedAt: timestamp() })
				const operation = await repo.on(operationSchema).one().id(fixture.operation.id).find()
				if (!operation) throw new Error('Operation fixture disappeared during metadata transition.')
				await repo.on(operationSchema).one().id(fixture.operation.id).update({ ...operation, metadata: { ...operation.metadata, lateGateDrift: true } })
			})
		} finally { await adapter.disconnect() }
	}

	async function driftBindingThroughRepo(fixture: Fixture, target: 'change' | 'candidate' | 'attempt' | 'resource' | 'status'): Promise<void> {
		const [{ Repo }, { JsonAdapter }] = await Promise.all([import('equipped/orm'), import('equipped/orm/adapters/json')])
		const adapter = JsonAdapter.create({ filePath: fixture.storePath })
		const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
		await adapter.connect()
		try {
			await repo.session(async () => {
				switch (target) {
					case 'change': {
						const current = await repo.on(changeSchema).one().id(fixture.operation.changeId).find()
						if (!current) throw new Error('Change fixture disappeared during final-fence transition.')
						await repo.on(changeSchema).one().id(current.id).update({ ...current, closedAt: timestamp() })
						break
					}
					case 'candidate': {
						const current = await repo.on(candidateSchema).one().id(fixture.candidate.id).find()
						if (!current) throw new Error('Candidate fixture disappeared during final-fence transition.')
						await repo.on(candidateSchema).one().id(current.id).update({ ...current, createdAt: new Date(Date.parse(current.createdAt) + 1_000).toISOString() })
						break
					}
					case 'attempt': {
						const current = await repo.on(attemptSchema).one().id(fixture.attempt.id).find()
						if (!current) throw new Error('Attempt fixture disappeared during final-fence transition.')
						await repo.on(attemptSchema).one().id(current.id).update({ ...current, budget: (BigInt(current.budget) + 1n).toString() })
						break
					}
					case 'resource': {
						const current = (await repo.on(resourceSchema).all().find()).find((row) => row.operationId === fixture.operation.id)
						if (!current) throw new Error('Resource fixture disappeared during final-fence transition.')
						await repo.on(resourceSchema).one().id(current.id).update({ ...current, inventory: [...current.inventory, 'late-fence-drift'] })
						break
					}
					case 'status': {
						const current = await repo.on(operationSchema).one().id(fixture.operation.id).find()
						if (!current) throw new Error('Operation fixture disappeared during status transition.')
						await repo.on(operationSchema).one().id(current.id).update({ ...current, status: 'completed' })
						break
					}
				}
			})
		} finally { await adapter.disconnect() }
	}

	async function restoreBindingThroughRepo(fixture: Fixture, target: 'change' | 'candidate' | 'attempt' | 'resource' | 'status', snapshot: { operation: OperationRecord; change: ChangeRecord; candidate: CandidateRecord; attempt: AttemptRecord; resource: ResourceRecord }): Promise<void> {
		const [{ Repo }, { JsonAdapter }] = await Promise.all([import('equipped/orm'), import('equipped/orm/adapters/json')])
		const adapter = JsonAdapter.create({ filePath: fixture.storePath })
		const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
		await adapter.connect()
		try {
			await repo.session(async () => {
				if (target === 'change') await repo.on(changeSchema).one().id(snapshot.change.id).update(snapshot.change)
				else if (target === 'candidate') await repo.on(candidateSchema).one().id(snapshot.candidate.id).update(snapshot.candidate)
				else if (target === 'attempt') await repo.on(attemptSchema).one().id(snapshot.attempt.id).update(snapshot.attempt)
				else if (target === 'resource') await repo.on(resourceSchema).one().id(snapshot.resource.id).update(snapshot.resource)
				else await repo.on(operationSchema).one().id(snapshot.operation.id).update(snapshot.operation)
			})
		} finally { await adapter.disconnect() }
	}

	async function currentBindingSnapshot(fixture: Fixture): Promise<{ operation: OperationRecord; change: ChangeRecord; candidate: CandidateRecord; attempt: AttemptRecord; resource: ResourceRecord }> {
		const [operation, change, candidate, attempt] = await Promise.all([
			fixture.store.read(operationSchema, fixture.operation.id), fixture.store.read(changeSchema, fixture.operation.changeId),
			fixture.store.read(candidateSchema, fixture.candidate.id), fixture.store.read(attemptSchema, fixture.attempt.id),
		])
		const resource = (await fixture.store.list(resourceSchema)).find((row) => row.operationId === fixture.operation.id)
		if (!operation || !change || !candidate || !attempt || !resource) throw new Error('S4 terminal-fence fixture lost a current durable projection.')
		return { operation, change, candidate, attempt, resource }
	}

	async function rewritePersistedGateEvidence(fixture: Fixture, updates: {
		gateId?: string
		executionId?: string
		gate?: (current: GateRecord) => GateRecord | null
		execution?: (current: ExecutionRecord) => ExecutionRecord | null
		output?: (current: OutputChunkRecord) => OutputChunkRecord | null
		delete?: 'gate' | 'execution' | 'output'
	}): Promise<void> {
		await fixture.store.close()
		const [{ Repo }, { JsonAdapter }] = await Promise.all([
			import('equipped/orm'), import('equipped/orm/adapters/json'),
		])
		const adapter = JsonAdapter.create({ filePath: fixture.storePath })
		const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
		await adapter.connect()
		try {
			await repo.session(async () => {
				if (updates.gate) {
					for (const current of await repo.on(gateSchema).all().find()) {
						if (current.id !== updates.gateId) continue
						const updated = updates.gate(current)
						if (updated) await repo.on(gateSchema).one().id(current.id).update(updated)
						else await repo.on(gateSchema).one().id(current.id).delete()
					}
				}
				if (updates.delete === 'gate' && updates.gateId) await repo.on(gateSchema).one().id(updates.gateId).delete()
				if (updates.execution) {
					for (const current of await repo.on(executionSchema).all().find()) {
						if (current.id !== updates.executionId) continue
						const updated = updates.execution(current)
						if (updated) await repo.on(executionSchema).one().id(current.id).update(updated)
						else await repo.on(executionSchema).one().id(current.id).delete()
					}
				}
				if (updates.delete === 'execution' && updates.executionId) await repo.on(executionSchema).one().id(updates.executionId).delete()
				if (updates.output) {
					for (const current of await repo.on(outputChunkSchema).all().find()) {
						if (current.executionId !== updates.executionId) continue
						const updated = updates.output(current)
						if (updated) await repo.on(outputChunkSchema).one().id(current.id).update(updated)
						else await repo.on(outputChunkSchema).one().id(current.id).delete()
					}
				}
				if (updates.delete === 'output' && updates.executionId) {
					for (const current of await repo.on(outputChunkSchema).all().find()) {
						if (current.executionId === updates.executionId) await repo.on(outputChunkSchema).one().id(current.id).delete()
					}
				}
			})
		} finally { await adapter.disconnect() }
		fixture.store = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
	}

	async function withGatePolicy<T>(fixture: Fixture, command: string, run: () => Promise<T>): Promise<T> {
		const configPath = pathForProject(fixture.ownerRoot)
		const original = await readFile(configPath, 'utf8')
		const config = JSON.parse(original) as { work: { gate: string[] } }
		config.work.gate = [command]
		await writeFile(configPath, JSON.stringify(config), 'utf8')
		try { return await run() }
		finally { await writeFile(configPath, original, 'utf8') }
	}

	async function withReusableAppendFailureFixture<T>(run: (fixture: Fixture) => Promise<T>): Promise<T> {
		const fixture = await createFixture([`printf 'unacknowledged λ🙂'`, `touch '${appendFailureMarker}'`])
		return run(fixture)
	}

	async function abortAtTerminalSession<T>(store: WorkflowStore, controller: AbortController, run: () => Promise<T>): Promise<T> {
		const withSession = store.withSession.bind(store)
		let sessionCalls = 0
		store.withSession = async (fn) => {
			if (++sessionCalls === 5) controller.abort()
			return withSession(fn)
		}
		return run()
	}

	let latestSetupController = new AbortController()
	let latestSetupRun: Promise<void> | undefined

	beforeEach(async (context) => {
		if (!context.task.name.includes('keeps the actual Repo append rejection')) return
		const produced = await createS3ProducerFixture({ policy: [`printf 'unacknowledged λ🙂'`, `touch '${appendFailureMarker}'`] })
		const candidate = (await produced.store.list(candidateSchema))[0]
		if (!candidate) throw new Error('Real S3 producer fixture failed to persist its Candidate for append-failure coverage.')
		appendFailureFixture = {
			ownerRoot: produced.root, workspace: produced.workspacePath, storePath: produced.storePath, store: produced.store,
			candidate, operation: produced.operation, attempt: produced.attempt, phase: 'implement', cleanupRepo: produced.cleanupRepo,
		}
	}, 15_000)

	beforeEach(async (context) => {
		if (!context.task.name.includes('a newer failed Gate')) return
		latestSetupController = new AbortController()
		latestSetupRun = (async () => {
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-latest-prepared-${randomUUID()}`)
		latestGateMarker = marker
		latestGateFixture = await createPreparedFixture([`printf x >> '${marker}'`])
		latestPassedGate = await runFixtureGates({ candidateId: latestGateFixture.candidate.id, attemptId: latestGateFixture.attempt.id, step: 'implement',
			projectRoot: latestGateFixture.ownerRoot, workspace: latestGateFixture.workspace, store: latestGateFixture.store, signal: latestSetupController.signal })

		})()
		await latestSetupRun
	}, 15_000)


	beforeEach(async (context) => {
		if (!context.task.name.includes('a newer failed Gate')) return
		latestSetupRun = (async () => {
		const failed = await withGatePolicy(latestGateFixture!, 'exit 7', () => runFixtureGates({ candidateId: latestGateFixture!.candidate.id,
			attemptId: latestGateFixture!.attempt.id, step: 'implement', projectRoot: latestGateFixture!.ownerRoot,
			workspace: latestGateFixture!.workspace, store: latestGateFixture!.store, signal: latestSetupController.signal }))
		if (failed.gate.status !== 'failed') throw new Error('Prepared newer-failure fixture did not persist a failed Gate.')
		})()
		await latestSetupRun
	}, 15_000)
	beforeEach(async (context) => {
		if (!context.task.name.includes('never reuses implementation evidence')) return
		preparedAssembledFixtures.length = 0
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-assembled-phase-${randomUUID()}`)
		const policy = `printf x >> '${marker}'; printf 'persisted output'`
		const fixture = await createPreparedFixture([policy])
		isolatedPreparedFixtures.push(fixture)
		isolatedPreparedMarkers.push(marker)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		if (first.gate.status !== 'passed' || await readFile(marker, 'utf8') !== 'x') throw new Error('Prepared assembled fixture did not produce one passed baseline Gate.')
		for (const step of ['slice-merge', 'change-merge', 'post-merge'] as const) preparedAssembledFixtures.push({ fixture, first, marker, policy, step })
	}, 15_000)

	beforeEach(async (context) => {
		if (!context.task.name.includes('persisted chunk sequence drift')) return
		const corruption = 'sequence' as const
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-chunk-corruption-${corruption}-${randomUUID()}`)
		const policy = `printf x >> '${marker}'; printf 'persisted output'`
		const fixture = await createPreparedFixture([policy])
		isolatedPreparedFixtures.push(fixture)
		isolatedPreparedMarkers.push(marker)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		if (first.gate.status !== 'passed' || await readFile(marker, 'utf8') !== 'x') throw new Error(`Prepared ${corruption} corruption fixture did not produce one passed baseline Gate.`)
		preparedCorruptionFixtures.push({ fixture, first, marker, policy, corruption })
	}, 15_000)

	beforeEach(async (context) => {
		if (!context.task.name.includes('persisted chunk bytes drift')) return
		const corruption = 'bytes' as const
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-chunk-corruption-${corruption}-${randomUUID()}`)
		const policy = `printf x >> '${marker}'; printf 'persisted output'`
		const fixture = await createPreparedFixture([policy])
		isolatedPreparedFixtures.push(fixture)
		isolatedPreparedMarkers.push(marker)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		if (first.gate.status !== 'passed' || await readFile(marker, 'utf8') !== 'x') throw new Error(`Prepared ${corruption} corruption fixture did not produce one passed baseline Gate.`)
		preparedCorruptionFixtures.push({ fixture, first, marker, policy, corruption })
	}, 15_000)
	beforeEach(async (context) => {
		if (!context.task.name.includes('refuses selected Gate reuse after a real applied-input change')) return
		const marker = path.join(tmpdir(), `trowel-gate-reuse-input-${randomUUID()}`)
		const fixture = await createPreparedFixture([`touch '${marker}'`])
		isolatedPreparedFixtures.push(fixture)
		isolatedPreparedMarkers.push(marker)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		if (first.gate.status !== 'passed' || await readFile(marker, 'utf8') !== '') throw new Error('Applied-input reuse fixture did not produce its passed baseline Gate.')
		preparedReuseFixtures.set('input', { fixture, first })
		preparedInputReuseMarker = marker
	})
	beforeEach(async (context) => {
		if (!context.task.name.includes('runs real ordered non-login shell commands')) return
		preparedOrderedFixture = await createPreparedFixture(orderedPolicy)
		isolatedPreparedFixtures.push(preparedOrderedFixture)
		isolatedPreparedMarkers.push(orderedMarker)
	})
	for (const kind of ['admission', 'outcome', 'missing-execution']) beforeEach(async (context) => {
		const labels = { admission: 'malformed final admission', outcome: 'outcome drift', 'missing-execution': 'missing persisted Execution' }
		if (!context.task.name.includes(labels[kind as keyof typeof labels])) return
		const fixture = await createPreparedFixture(["printf 'persisted failure\\n'; exit 7"])
		isolatedPreparedFixtures.push(fixture)
		const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		const originalExecution = await fixture.store.read(executionSchema, result.executionId)
		if (!originalExecution || result.gate.status !== 'failed') throw new Error('Failure-handoff fixture did not produce its real failed baseline.')
		failureHandoffFixtures.set(kind, { fixture, result, originalExecution, originalBytes: await readFile(fixture.storePath) })
	})

	beforeEach(async (context) => {
		if (!context.task.name.includes('admits current observations after S3 continuation input edit')) return
		const produced = await createS3ProducerFixture({ policy: ['test "$(cat .fixture-secret)" = "manual continuation bytes"', 'test ! -e .new-secret'], mode: 'partial', continuationInputEdit: true })
		const candidate = (await produced.store.list(candidateSchema))[0]
		if (!candidate) throw new Error('Real S3 continuation fixture failed to persist its Candidate.')
		continuationObservationFixture = { ownerRoot: produced.root, workspace: produced.workspacePath, storePath: produced.storePath, store: produced.store,
			candidate, operation: produced.operation, attempt: produced.attempt, phase: 'implement', cleanupRepo: produced.cleanupRepo }
	}, 15_000)

	beforeEach(async (context) => {
		if (!context.task.name.includes('a failed Gate retry')) return
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-failed-retry-${randomUUID()}`)
		const fixture = await createPreparedFixture([`printf x >> '${marker}'`, 'exit 7'])
		isolatedPreparedFixtures.push(fixture)
		isolatedPreparedMarkers.push(marker)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		failedRetryFixture = { fixture, first, marker }
	})

	beforeEach(async (context) => {
		if (!context.task.name.includes('an interrupted Gate retry')) return
		const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupted-retry-${randomUUID()}`)
		const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupted-ready-${randomUUID()}`)
		const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupted-release-${randomUUID()}`)
		const policy = [`printf x >> '${marker}'`, `printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done`]
		const fixture = await createPreparedFixture(policy)
		isolatedPreparedFixtures.push(fixture)
		isolatedPreparedMarkers.push(marker, ready, release)
		const controller = new AbortController()
		const run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, signal: controller.signal })
		try {
			while (await readFile(ready, 'utf8').catch(() => '') !== 'ready') await new Promise((resolve) => setTimeout(resolve, 10))
			controller.abort()
			const first = await run
			await writeFile(release, 'release before retry')
			interruptedRetryFixture = { fixture, first, marker, ready, release, policy }
		} finally {
			controller.abort()
			await writeFile(release, 'release fixture')
			await run.catch(() => undefined)
		}
	})

	for (const [key, policy, phase] of [
		['reuse', [`printf x >> '${reusableGateMarker}'`], 'implement'],
		['policy', [`printf x >> '${changedPolicyMarker}'`], 'implement'],
		['retry', [`printf x >> '${explicitRetryMarker}'`], 'implement'],
		['empty', [], 'change-assess'],
		['stop', [`touch '${reuseStopMarker}'`], 'implement'],
	] as const) beforeEach(async (context) => {
		const names = { reuse: 'reuses only an exact explicitly', policy: 'changed Gate policy', retry: 'explicit retry replays', empty: 'reuses truthful empty-policy', stop: 'a durable stop committed after' }
		if (!context.task.name.includes(names[key])) return
		const fixture = await createPreparedFixture([...policy])
		isolatedPreparedFixtures.push(fixture)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: phase,
			projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		preparedReuseFixtures.set(key, { fixture, first })
	})

	afterAll(async () => {
		latestSetupController.abort()
		await drainProducerSetups()
		await latestSetupRun?.catch(() => undefined)
		await drainFixtureGates()
		await Promise.allSettled([...pendingFixtureReadbacks])
		if (appendFailureFixture) {
			await appendFailureFixture.store.close().catch(() => undefined)
			await appendFailureFixture.cleanupRepo()
			await rm(appendFailureFixture.ownerRoot, { recursive: true, force: true })
		}
		for (const fixture of [latestGateFixture, continuationObservationFixture]) {
			if (!fixture) continue
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
		}
		for (const fixture of isolatedPreparedFixtures) {
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
		}
		await rm(appendFailureMarker, { force: true })
		if (latestGateMarker) await rm(latestGateMarker, { force: true })
		await Promise.all([changedPolicyMarker, explicitRetryMarker].map((file) => rm(file, { force: true })))
		await Promise.all(isolatedPreparedMarkers.map((marker) => rm(marker, { force: true })))
		await Promise.all([...producerSetupOwners].map((owner) => owner.cleanup()))
	})

	afterEach(async () => {
		latestSetupController.abort()
		await drainProducerSetups()
		await drainFixtureGates()
		await latestSetupRun?.catch(() => undefined)
		await drainFixtureGates()
		await Promise.allSettled([...pendingFixtureReadbacks])
		await Promise.all(fixtures.splice(0).map(async (fixture) => {
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
		}))
	})

	function createS3ProducerFixture(options: { policy?: string[]; base?: boolean; mode?: 'ready' | 'partial'; continuationInputEdit?: boolean } = {}): Promise<{
		root: string
		storePath: string
		store: WorkflowStore
		operation: OperationRecord
		attempt: AttemptRecord
		workspacePath: string
		startSha: string
		inputPath: string
		cleanupRepo: () => Promise<void>
	}> {
		const controller = new AbortController()
		let ownedRepo: Awaited<ReturnType<typeof setupTestRepo>> | undefined
		let ownedStore: WorkflowStore | undefined
		let cleanupTask: Promise<void> | undefined
		const cleanup = (): Promise<void> => cleanupTask ??= (async () => {
			await ownedStore?.close()
			await ownedRepo?.cleanup()
		})()
		const construction = (async () => {
		try {
		const repo = ownedRepo = await setupTestRepo({ prefix: 'trowel-gate-s3-producer-' })
		if (controller.signal.aborted) throw new Error('S3 producer fixture setup was cancelled.')
		const root = repo.root
		await writeFile(path.join(root, '.gitignore'), '.fixture-secret\n.trowel/\n')
		await exec('git', ['-C', root, 'add', '.gitignore'])
		await exec('git', ['-C', root, 'commit', '-q', '-m', 'S3 gate fixture ignores private input'])
		const startSha = (await exec('git', ['-C', root, 'rev-parse', 'HEAD'])).stdout.trim()
		const baseSha = options.base === false ? null : startSha
		const inputPath = path.join(root, '.fixture-secret')
		await writeFile(inputPath, 'private synthetic fixture bytes\n')
		await mkdir(path.join(root, '.trowel'), { recursive: true })
		await writeFile(pathForProject(root), JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' }, turn: { copyToWorktree: ['.fixture-secret'] }, work: { gate: options.policy ?? ['test -f .fixture-secret'] } }), 'utf8')
		const storePath = path.join(root, '.trowel', 'workflow.json')
		const store = ownedStore = await WorkflowStore.open({ filePath: storePath, projectRoot: root, projectId: 's3-gate-fixture', initialize: true })
		await producerSetupTestSeam.afterStoreOpen?.(root, store)
		if (controller.signal.aborted) throw new Error('S3 producer fixture setup was cancelled.')
		const changeId = '1'
		const operationId = randomUUID()
		const revisionId = randomUUID()
		const attempt: AttemptRecord = { id: randomUUID(), changeId, operationId, ordinal: '1', budget: '0', consumedAt: timestamp(), recoveryEpisodeId: null, reworkEpisodeId: null, grantId: null }
		const operation: OperationRecord = { id: operationId, changeId, revisionId, kind: 'sliceImplement', sliceIds: [], expectedVersion: '1', sourceRef: `refs/heads/s4-${operationId}`, destinationRef: 'refs/heads/main', expectedSource: startSha, expectedBase: baseSha, desiredControl: 'running', status: 'pending', attemptCount: '0', metadata: {}, updatedAt: timestamp() }
		const revision: RevisionRecord = { id: revisionId, changeId, revision: '1', parentRevisionId: null, contract: { title: 'S3 producer-to-gate' }, blockerGraph: {}, approvedAt: timestamp(), approvedBy: 'test fixture' }
		const change: ChangeRecord = { id: changeId, title: 'S3 gate fixture', body: 'Actual S3 Candidate admission proof', targetBranch: 'main', changeBranch: 'candidate', createdAt: timestamp(), closedAt: null, activeRevisionId: revisionId, materialization: {} }
		const git = createRepoGit(root)
		if (!operation.sourceRef?.startsWith('refs/heads/')) throw new Error('S3 fixture needs a local source branch.')
		await exec('git', ['-C', root, 'branch', operation.sourceRef.slice('refs/heads/'.length), startSha])
		await store.insertImmutable(revisionSchema, revision)
		await store.admitChange(change, { id: randomUUID(), changeId, operationId: null, kind: 'change-admitted', sourceId: null, baseId: null, payload: {}, createdAt: timestamp() })
		await store.admitOperation(operation, { id: randomUUID(), changeId, operationId, kind: 'operation-admitted', sourceId: startSha, baseId: baseSha, payload: {}, createdAt: timestamp() })
		const prepared = await prepareOwnedWorktree({ store, operation, copyToWorktree: ['.fixture-secret'] })
		const outputScript = "const fs=require('node:fs');const cp=require('node:child_process');const outputPath=process.argv[1];const mode=process.argv[2];const output=JSON.parse(fs.readFileSync(outputPath,'utf8'));if(mode!=='partial'){fs.writeFileSync('README.md','actual S3 candidate\\n');cp.execFileSync('git',['add','README.md']);cp.execFileSync('git',['-c','user.name=S3 Fixture','-c','user.email=s3@example.test','commit','-q','-m','actual S3 producer candidate']);output.verdict='ready'}else{output.verdict='partial'}output.notes='';fs.writeFileSync(outputPath,JSON.stringify(output))"
		const produced = await runOwnedExecution({
			store, git, operation, attempt, checkControl: async () => controller.signal.aborted ? 'stopping' : 'running', workspacePath: prepared.worktreePath, inputApplicationReceiptId: prepared.inputApplicationReceiptId,
			destinationKey: `s4-gate-${operation.id}`, instructions: 'Produce one committed S3 Candidate.', contextSnapshot: { fixture: 'real-s3-producer' }, maxConcurrent: 1,
			commitCount: async (worktreePath) => Number((await exec('git', ['-C', worktreePath, 'rev-list', '--count', `${startSha}..HEAD`])).stdout.trim()),
			resolveSelection: async () => ({
				harness: { name: 'fixture-node', model: null }, instructions: 'Produce one committed S3 Candidate.', contextSnapshot: {}, configIdentity: 's3-gate-fixture', configuredInputSelection: ['.fixture-secret'],
				launch: async ({ outputPath }) => {
					const child = spawnHarness(process.execPath, ['-e', outputScript, outputPath, options.mode ?? 'ready'], { cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] })
					child.stdout?.resume()
					child.stderr?.resume()
					child.stdin?.end()
					return { child, waitForExit: waitForChildExit(child) }
				},
			}),
		})
		if (options.mode === 'partial') {
			if (produced.candidate || produced.resource.state !== 'held') throw new Error('Partial S3 fixture unexpectedly admitted a Candidate.')
			const heldClaim = produced.resource.metadata.claim
			if (!isRecord(heldClaim) || typeof heldClaim.stopReceiptId !== 'string') throw new Error('Partial S3 fixture has no acknowledged terminal checkpoint.')
			if (options.continuationInputEdit) await writeFile(path.join(prepared.worktreePath, '.fixture-secret'), 'manual continuation bytes\n')
			const consumedAttempt = await store.read(attemptSchema, attempt.id)
			if (!consumedAttempt) throw new Error('Partial S3 fixture lost its consumed Attempt record.')
			const continued = await continueOwnedExecution({
				store, git, operation, checkControl: async () => controller.signal.aborted ? 'stopping' : 'running', attempt: consumedAttempt, workspacePath: prepared.worktreePath, resourceId: produced.resource.id,
				executionId: produced.execution.id, checkpointId: heldClaim.stopReceiptId, destinationKey: `s4-gate-${operation.id}`,
				instructions: 'Continue one partial S3 Candidate.', contextSnapshot: { fixture: 'real-s3-continuation' }, maxConcurrent: 1,
				commitCount: async (worktreePath) => Number((await exec('git', ['-C', worktreePath, 'rev-list', '--count', `${startSha}..HEAD`])).stdout.trim()),
				resolveSelection: async () => ({
					harness: { name: 'fixture-node', model: null }, instructions: 'Continue one partial S3 Candidate.', contextSnapshot: {}, configIdentity: 's3-gate-fixture',
					configuredInputSelection: options.continuationInputEdit ? ['.new-secret'] : ['.fixture-secret'],
					launch: async ({ outputPath }) => {
						const child = spawnHarness(process.execPath, ['-e', outputScript, outputPath, 'ready'], { cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] })
						child.stdout?.resume()
						child.stderr?.resume()
						child.stdin?.end()
						return { child, waitForExit: waitForChildExit(child) }
					},
				}),
			})
			if (!continued.candidate) throw new Error(`Real S3 continuation fixture failed to admit its Candidate: ${String(continued.execution.outcome)}`)
			return { root, storePath, store, operation, attempt: consumedAttempt, workspacePath: prepared.worktreePath, startSha, inputPath, cleanupRepo: cleanup }
		}
		if (!produced.candidate) throw new Error(`Real S3 fixture failed to admit its Candidate: ${String(produced.execution.outcome)}`)
		return { root, storePath, store, operation, attempt, workspacePath: prepared.worktreePath, startSha, inputPath, cleanupRepo: cleanup }
		} catch (error) {
			await cleanup()
			throw error
		}
		})()
		const owner = { controller, settled: construction, cleanup }
		producerSetupOwners.add(owner)
		pendingProducerSetups.add(owner)
		void construction.then(() => pendingProducerSetups.delete(owner), () => pendingProducerSetups.delete(owner))
		return construction
	}

	describe('candidate-bound verification gate core', () => {
		test('producer setup drain settles a partially constructed Repo before removing its files', async () => {
			let opened!: () => void
			let release!: () => void
			const storeOpened = new Promise<void>((resolve) => { opened = resolve })
			const held = new Promise<void>((resolve) => { release = resolve })
			let root = ''
			let store: WorkflowStore | undefined
			const previous = producerSetupTestSeam.afterStoreOpen
			producerSetupTestSeam.afterStoreOpen = async (fixtureRoot, fixtureStore) => { root = fixtureRoot; store = fixtureStore; opened(); await held }
			let construction: ReturnType<typeof createS3ProducerFixture> | undefined
			let drain: Promise<void> | undefined
			try {
				construction = createS3ProducerFixture()
				void construction.catch(() => undefined)
				await storeOpened
				expect(pendingProducerSetups.size).toBe(1)
				let drained = false
				drain = drainProducerSetups().then(() => { drained = true })
				await new Promise((resolve) => setImmediate(resolve))
				expect(drained).toBe(false)
				expect(await lstat(root)).toBeDefined()
				expect(await store!.list(gateSchema)).toEqual([])
				release()
				await expect(construction).rejects.toThrow(/setup was cancelled/)
				await drain
				expect(pendingProducerSetups.size).toBe(0)
				await expect(lstat(root)).rejects.toMatchObject({ code: 'ENOENT' })
				await expect(store!.list(gateSchema)).rejects.toThrow(/closed/)
			} finally {
				producerSetupTestSeam.afterStoreOpen = previous
				release()
				await construction?.catch(() => undefined)
				await drain
			}
		})

		test('producer setup failure closes and removes its partially created private Repo', async () => {
			let root = ''
			let store: WorkflowStore | undefined
			const previous = producerSetupTestSeam.afterStoreOpen
			producerSetupTestSeam.afterStoreOpen = async (fixtureRoot, fixtureStore) => { root = fixtureRoot; store = fixtureStore; throw new Error('injected producer setup failure') }
			try {
				await expect(createS3ProducerFixture()).rejects.toThrow('injected producer setup failure')
				expect(pendingProducerSetups.size).toBe(0)
				await expect(lstat(root)).rejects.toMatchObject({ code: 'ENOENT' })
				await expect(store!.list(gateSchema)).rejects.toThrow(/closed/)
			} finally { producerSetupTestSeam.afterStoreOpen = previous }
		})
		test('fixture teardown aborts and settles an unawaited real gate before closing its Repo', async () => {
			const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-teardown-ready-${randomUUID()}`)
			const fixture = await createFixture([`trap 'printf drained; exit 130' INT; printf ready > '${ready}'; while :; do sleep 0.01; done`])
			try {
				const run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement',
					projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				while (await readFile(ready, 'utf8').catch(() => '') !== 'ready') await new Promise((resolve) => setTimeout(resolve, 10))
				await drainFixtureGates()
				expect(pendingFixtureGates.size).toBe(0)
				const result = await run
				expect(result.gate.status).toBe('interrupted')
				const output = await fixture.store.readOutputChunks(result.executionId)
				expect(output.filter((row) => row.stream === 'stdout').map((row) => row.payload).join('')).toBe('drained')
				expect((await fixture.store.readHistory(receiptSchema)).some((row) => row.kind === 'verification-gate-terminal' && row.payload.executionId === result.executionId)).toBe(true)
			} finally { await drainFixtureGates(); await rm(ready, { force: true }) }
		}, 15_000)

		test('admits an advanced real S3 Candidate through immutable inputs and exact owned transport, then reopens gate evidence', async () => {
			const fixture = await createS3ProducerFixture()
			try {
				const candidatesBefore = await fixture.store.list(candidateSchema)
				expect(candidatesBefore).toHaveLength(1)
				const candidate = candidatesBefore[0]!
				expect(candidate.sourceSha).not.toBe(fixture.operation.expectedSource)
				expect((await fixture.store.read(operationSchema, fixture.operation.id))?.expectedSource).toBe(fixture.startSha)
				const resources = await fixture.store.list(resourceSchema)
				const resource = resources.find((row) => row.operationId === fixture.operation.id)!
				expect(resource.inventory).toEqual(['.fixture-secret'])
				expect(JSON.stringify(resource.metadata)).not.toContain('private synthetic fixture bytes')
				const result = await runFixtureGates({ candidateId: candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.root, workspace: fixture.workspacePath, store: fixture.store })
				expect(result.gate.status).toBe('passed')
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ status: 'passed', exitCode: 0 })
				const actualInputs = result.gate && await fixture.store.read(executionSchema, result.executionId)
				expect(actualInputs?.contextSnapshot.actualInputs).toMatchObject({
					candidateSha: candidate.sourceSha, startedSourceSha: fixture.startSha, baseSha: fixture.startSha,
					attemptId: fixture.attempt.id, attemptOrdinal: fixture.attempt.ordinal,
					inputInventory: ['.fixture-secret'], inputApplicationReceiptId: resource.metadata.inputApplicationReceiptId,
				})
				const producerReceipts = (await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === fixture.operation.id)
				expect(producerReceipts.map((row) => row.kind)).toEqual(expect.arrayContaining(['candidate-admitted', 'execution-inputs-applied', 'worktree-inputs-created', 'execution-terminal', 'execution-resource-stopped']))
				await fixture.store.close()
				const reopened = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.root, projectId: 's3-gate-fixture' })
				try {
					const persistedGate = await reopened.read(gateSchema, result.gate.id)
					const persistedExecution = await reopened.read(executionSchema, result.executionId)
					expect(persistedGate).toMatchObject({ candidateId: candidate.id, status: 'passed', inputKey: result.gate.inputKey })
					expect(persistedExecution?.contextSnapshot.actualInputs).toEqual(actualInputs?.contextSnapshot.actualInputs)
					expect((await reopened.read(operationSchema, fixture.operation.id))?.expectedSource).toBe(fixture.startSha)
					expect((await reopened.list(candidateSchema)).map((row) => row.id)).toEqual([candidate.id])
				} finally { await reopened.close() }
			} finally {
				await fixture.store.close().catch(() => undefined)
				await fixture.cleanupRepo()
			}
		}, 15_000)

		test('reuses only an exact explicitly selected immutable Gate without changing history or rerunning its command', async () => {
			const { fixture, first } = preparedReuseFixtures.get('reuse')!
			const gateBytes = JSON.stringify(await fixture.store.readHistory(gateSchema))
			const executionBytes = JSON.stringify(await fixture.store.readHistory(executionSchema))
			const reused = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement',
				projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id })
			expect(reused).toMatchObject({ reused: true, gate: first.gate, executionId: first.executionId, failureEvidence: null })
			expect(JSON.stringify(await fixture.store.readHistory(gateSchema))).toBe(gateBytes)
			expect(JSON.stringify(await fixture.store.readHistory(executionSchema))).toBe(executionBytes)
			expect(await readFile(reusableGateMarker, 'utf8')).toBe('x')
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
			})

		test('changed Gate policy falls through to a full command-1 run', async () => {
			const { fixture, first } = preparedReuseFixtures.get('policy')!
			const changedPolicy = await withGatePolicy(fixture, `printf y >> '${changedPolicyMarker}'`, () => runFixtureGates({
				candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id,
			}))
			expect(changedPolicy.reused).toBe(false)
			expect(changedPolicy.reuseMissReason).toContain('replaying the full policy from command 1')
			expect(changedPolicy.gate.id).not.toBe(first.gate.id)
			expect(await readFile(changedPolicyMarker, 'utf8')).toBe('xy')
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
			})

		test('explicit retry replays command 1 even when the selected Gate is otherwise reusable', async () => {
			const { fixture, first } = preparedReuseFixtures.get('retry')!
			const retry = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement',
				projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id, retry: true })
			expect(retry).toMatchObject({ reused: false, gate: { status: 'passed', commands: [{ command: `printf x >> '${explicitRetryMarker}'`, status: 'passed' }] } })
			expect(await readFile(explicitRetryMarker, 'utf8')).toBe('xx')
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
		})

		test('reuses truthful empty-policy evidence without claiming a CI pass or creating new records', async () => {
			const { fixture, first } = preparedReuseFixtures.get('empty')!
			const gateRows = JSON.stringify(await fixture.store.readHistory(gateSchema))
			const executionRows = JSON.stringify(await fixture.store.readHistory(executionSchema))
			const receiptsBefore = JSON.stringify(await fixture.store.readHistory(receiptSchema))
			const reused = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'change-assess', projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id,
			})
			expect(first.gate.status).toBe('empty')
			expect(reused).toMatchObject({ reused: true, gate: first.gate, executionId: first.executionId })
			expect(JSON.stringify(await fixture.store.readHistory(gateSchema))).toBe(gateRows)
			expect(JSON.stringify(await fixture.store.readHistory(executionSchema))).toBe(executionRows)
			expect(JSON.stringify(await fixture.store.readHistory(receiptSchema))).toBe(receiptsBefore)
		})

		test('a newer failed Gate prevents reuse of an older passed Gate for the same candidate/attempt/phase', async () => {
			const fixture = latestGateFixture
			const passed = latestPassedGate
			if (!fixture || !passed) throw new Error('Prepared latest-failure fixture was not created in beforeAll.')
			const latestPolicyRun = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace, store: fixture.store, reuseGateId: passed.gate.id,
			})
			expect(latestPolicyRun.reused).toBe(false)
			expect(latestPolicyRun.gate.id).not.toBe(passed.gate.id)
			expect(latestPolicyRun.gate.status).toBe('passed')
			expect(latestPolicyRun.gate.commands.map((command) => command.command)).toEqual(passed.gate.commands.map((command) => command.command))
			expect(latestGateMarker).not.toBeNull()
			expect(await readFile(latestGateMarker!, 'utf8')).toBe('xx')
		})

	let sourceReuseFixture: { fixture: Fixture; first: GateRunResult } | undefined
	beforeEach(async (context) => {
		if (!context.task.name.includes('refuses selected Gate reuse after a real source edit without reverting it')) return
		const fixture = await createPreparedFixture([':'])
		isolatedPreparedFixtures.push(fixture)
		const first = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
		sourceReuseFixture = { fixture, first }
	}, 15_000)

		test('refuses selected Gate reuse after a real source edit without reverting it', async () => {
			const { fixture, first } = sourceReuseFixture!
			const changed = 'S4 changed source must remain\n'
			const sourcePath = path.join(fixture.workspace, 'README.md')
			const original = await readFile(sourcePath, 'utf8')
			try {
				await writeFile(sourcePath, changed)
				await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id,
				})).rejects.toThrow(/committed source snapshot/)
				expect(await readFile(sourcePath, 'utf8')).toBe(changed)
				expect(await fixture.store.readHistory(gateSchema)).toHaveLength(1)
			} finally { await writeFile(sourcePath, original) }
		})

		test('refuses selected Gate reuse after a real applied-input change', async () => {
			const marker = preparedInputReuseMarker
			const { fixture, first } = preparedReuseFixtures.get('input')!
			try {
				await writeFile(path.join(fixture.workspace, '.fixture-secret'), 'changed applied input bytes\\n')
				await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id,
				})).rejects.toThrow(/copied input|applied-input|observation/)
				expect(await readFile(marker, 'utf8')).toBe('')
				expect(await fixture.store.readHistory(gateSchema)).toHaveLength(1)
			} finally { await rm(marker, { force: true }) }
		})

		test('a durable stop committed after the earlier binding check during final source observation prevents reuse', async () => {
			const marker = reuseStopMarker
			const { fixture, first } = preparedReuseFixtures.get('stop')!
			let releaseFinalSource!: () => void
			let finalSourceObserved!: () => void
			const finalSourcePending = new Promise<void>((resolve) => { releaseFinalSource = resolve })
			const observationHeld = new Promise<void>((resolve) => { finalSourceObserved = resolve })
			const previousSeam = reuseFenceTestSeam.holdAfterFinalObservations
			let reuse: Promise<GateRunResult> | undefined
			let stop: Promise<void> | undefined
			try {
				reuseFenceTestSeam.holdAfterFinalObservations = async () => { finalSourceObserved(); await finalSourcePending }
				const stopPromise = new Promise<void>((resolve) => { stop = (async () => {
					await observationHeld
					const current = await fixture.store.read(operationSchema, fixture.operation.id)
					if (!current) throw new Error('Reuse-boundary stop fixture lost its Operation.')
					await fixture.store.appendReceiptAndTransition(operationSchema, current.id, { desiredControl: 'running' }, {
						id: randomUUID(), changeId: current.changeId, operationId: current.id, kind: 'operation-control-requested',
						sourceId: current.expectedSource, baseId: current.expectedBase, payload: { desiredControl: 'stopping' }, createdAt: timestamp(),
					}, (operation) => ({ ...operation, desiredControl: 'stopping' as const, updatedAt: timestamp() }))
					resolve()
				})() })
				reuse = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
					workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id,
				})
				await observationHeld
				await stopPromise
				releaseFinalSource()
				await expect(reuse).rejects.toThrow('Gate producer changed before immutable reservation snapshot admission.')
				expect(await fixture.store.list(gateSchema)).toEqual([first.gate])
				expect((await fixture.store.list(resourceSchema)).filter((row) => row.kind === 'verification-gate')).toHaveLength(1)
				expect(await readFile(marker, 'utf8')).toBe('')
			} finally {
				reuseFenceTestSeam.holdAfterFinalObservations = previousSeam
				releaseFinalSource()
				await stop?.catch(() => undefined)
				await reuse?.catch(() => undefined)
				await rm(marker, { force: true })
			}
		})

		test('a failed Gate retry reruns the complete policy beginning at command 1', async () => {
			if (!failedRetryFixture) throw new Error('Failed retry fixture is not prepared.')
			const { fixture, first: failed, marker } = failedRetryFixture
			const raw = JSON.parse((await readFile(fixture.storePath, 'utf8')) as string) as { trowelExecution: Record<string, Record<string, unknown>> }
			const persisted = raw.trowelExecution[failed.executionId]
			expect(failed.gate.status).toBe('failed')
			expect(persisted?.outcome).toBe('failed')
			const persistedCommands = (await fixture.store.read(gateSchema, failed.gate.id))?.commands ?? []
			expect(persistedCommands.map((command) => command.command)).toEqual([`printf x >> '${marker}'`, 'exit 7'])
			expect(failed.failureEvidence?.category).toBe('verified-command-failure')
			expect(await readFile(marker, 'utf8')).toBe('x')
			const retry = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace, store: fixture.store, reuseGateId: failed.gate.id, retry: true,
			})
			expect(retry.reused).toBe(false)
			expect(retry.gate.commands.map((command) => command.command)).toEqual([`printf x >> '${marker}'`, 'exit 7'])
			expect(await readFile(marker, 'utf8')).toBe('xx')
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
			await rm(marker, { force: true })
		})

		test('an interrupted Gate retry reruns command 1 and does not resume at the interrupted command', async () => {
			if (!interruptedRetryFixture) throw new Error('Interrupted retry fixture is not prepared.')
			const { fixture, first: interrupted, marker, policy: interruptedPolicy } = interruptedRetryFixture
			expect(interrupted.gate.status).toBe('interrupted')
			expect(interrupted.failureEvidence?.category).toBe('interrupted')
			expect(await readFile(marker, 'utf8')).toBe('x')
			const retry = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace, store: fixture.store, reuseGateId: interrupted.gate.id, retry: true,
			})
			expect(retry.reused).toBe(false)
			expect(retry.gate.commands.map((command) => command.command)).toEqual(interruptedPolicy)
			expect(await readFile(marker, 'utf8')).toBe('xx')
			await fixture.store.close().catch(() => undefined)
			await fixture.cleanupRepo()
			await rm(fixture.ownerRoot, { recursive: true, force: true })
		})

		test.each(['slice-merge', 'change-merge', 'post-merge'] as const)('never reuses implementation evidence for assembled %s phase', async (step) => {
			const prepared = preparedAssembledFixtures.find((item) => item.step === step)
			const fixture = prepared?.fixture
			const first = prepared?.first
			if (!fixture || !first || !prepared) throw new Error('Prepared assembled-phase fixture was not created in beforeAll.')
			const before = await readFile(prepared.marker, 'utf8')
			const originalGate = await fixture.store.read(gateSchema, first.gate.id)
			const second = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step,
				projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id })
			expect(second.reused).toBe(false)
			expect(second.gate.id).not.toBe(first.gate.id)
			expect(second.gate.commands.map((command) => command.command)).toEqual([prepared.policy])
			expect(await readFile(prepared.marker, 'utf8')).toBe(`${before}x`)
			expect(await fixture.store.read(gateSchema, first.gate.id)).toEqual(originalGate)
		})

		test.each(['survival', 'replacement-refusal'] as const)('controller loss preserves the real surviving gate (%s)', async (contract) => {
			const { spawn: spawnController } = await import('node:child_process')
			const { pathToFileURL } = await import('node:url')
			const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-orphan-ready-${randomUUID()}`)
			const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-orphan-release-${randomUUID()}`)
			const finished = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-orphan-finished-${randomUUID()}`)
			const survivingChild = `const fs=require('node:fs');fs.writeFileSync(${JSON.stringify(ready)},String(process.pid));const timer=setInterval(()=>{if(fs.existsSync(${JSON.stringify(release)})){clearInterval(timer);fs.writeFileSync(${JSON.stringify(finished)},'done')}},10)`
			const fixture = await createFixture([`node -e ${JSON.stringify(survivingChild).replace(/\$/g, '\\$')}`])
			const source = `
				const { WorkflowStore } = await import(${JSON.stringify(pathToFileURL(path.resolve('src/storages/workflow-store.ts')).href)})
				const { runCandidateGates } = await import(${JSON.stringify(pathToFileURL(path.resolve('src/work/gates.ts')).href)})
				const request = JSON.parse(process.argv[1])
				const store = await WorkflowStore.open({filePath:request.storePath,projectRoot:request.projectRoot,projectId:'s3-gate-fixture'})
				try { await runCandidateGates({...request,store}) } finally { await store.close() }
			`
			const controller = spawnController(process.execPath, ['--input-type=module', '-e', source,
				JSON.stringify({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, storePath: fixture.storePath })], { stdio: ['ignore', 'ignore', 'pipe'] })
			let errors = ''
			controller.stderr?.on('data', (bytes) => { errors += String(bytes) })
			const closed = new Promise<void>((resolve) => controller.once('close', () => resolve()))
			try {
				for (let tries = 0; tries < 200 && !await readFile(ready).then(() => true, () => false); tries++) await new Promise((resolve) => setTimeout(resolve, 10))
				const shellPid = Number(await readFile(ready, 'utf8').catch(() => { throw new Error(`Gate child never started: ${errors}`) }))
				const resource = (await fixture.store.list(resourceSchema)).find((row) => row.kind === 'verification-gate')
				expect(resource).toMatchObject({ state: 'active', metadata: { claim: { phase: 'running', originalExitObserved: false } } })
				controller.kill('SIGKILL')
				await closed
				expect(() => process.kill(shellPid, 0)).not.toThrow()
				if (contract === 'survival') {
					// Controller death is not child cessation or a stopped-writer ACK.
					expect(await fixture.store.read(resourceSchema, resource!.id)).toEqual(resource)
					expect((await fixture.store.readHistory(receiptSchema)).filter((row) => row.kind === 'verification-gate-command-acknowledged' || row.kind === 'verification-gate-terminal')).toEqual([])
				} else {
					// Keep real loss -> admission -> held evidence in one callback.
					await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, retry: true })).rejects.toThrow(/stop acknowledgment/)
					expect(await fixture.store.read(resourceSchema, resource!.id)).toMatchObject({ state: 'held', metadata: { claim: { phase: 'unknown', originalExitObserved: false } } })
				}
				expect(await fixture.store.list(gateSchema)).toEqual([])
				expect((await fixture.store.readHistory(receiptSchema)).filter((row) => row.kind === 'human-stopped-writer-confirmed')).toEqual([])
			} finally {
				if (controller.exitCode === null && controller.signalCode === null) controller.kill('SIGKILL')
				await closed
				await writeFile(release, 'release exact fixture child')
				for (let tries = 0; tries < 200 && !await readFile(finished).then(() => true, () => false); tries++) await new Promise((resolve) => setTimeout(resolve, 10))
				await Promise.all([ready, release, finished].map((file) => rm(file, { force: true })))
			}
		})

		test.each([false, true])('holds an unacknowledged gate claim without manufacturing confirmation (retry=%s)', async (retry) => {
			const fixture = await createFixture([':'])
			const binding = await readGateBinding(fixture.store, fixture.candidate.id, fixture.attempt.id, fixture.workspace)
			const invocation = { invocationId: randomUUID(), storeIdentity: fixture.storePath, startedAt: timestamp() }
			const destinationKey = String(binding.resource?.metadata.destinationKey)
			const reserved = await reserveGateResource({ store: fixture.store, invocation, binding, gateId: randomUUID(), executionId: randomUUID(), workspace: fixture.workspace, destinationKey })
			await claimGateLaunch(fixture.store, reserved.resource, reserved.claim, fixture.operation, 0, [':'])
			const producerBefore = await fixture.store.read(resourceSchema, binding.resource!.id)
			await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, retry })).rejects.toThrow(/stop acknowledgment/)
			const held = await fixture.store.read(resourceSchema, reserved.resource.id)
			expect(held).toMatchObject({ state: 'held', metadata: { claim: { phase: 'unknown', originalExitObserved: false } } })
			expect(await fixture.store.read(resourceSchema, binding.resource!.id)).toEqual(producerBefore)
			const receipts = await fixture.store.readHistory(receiptSchema)
			expect(receipts.filter((row) => row.kind === 'human-stopped-writer-confirmed')).toEqual([])
			expect(receipts.filter((row) => row.kind === 'execution-writer-unknown' && row.payload.resourceId === reserved.resource.id)).toHaveLength(1)
			await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, retry: true })).rejects.toThrow(/stop acknowledgment/)
			expect(await fixture.store.list(gateSchema)).toEqual([])
			await fixture.store.close()
			fixture.store = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
			expect(await fixture.store.read(resourceSchema, reserved.resource.id)).toEqual(held)
		})

	let typedFailureFixture: Fixture | undefined
	beforeEach(async (context) => {
		if (!context.task.name.includes('returns typed failure evidence from persisted Gate/Execution and exact output rows')) return
		typedFailureFixture = await createPreparedFixture(["printf 'verified failure\\n'; exit 7"])
		isolatedPreparedFixtures.push(typedFailureFixture)
	})

		test('returns typed failure evidence from persisted Gate/Execution and exact output rows', async () => {
			const fixture = typedFailureFixture!
			const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
			expect(result.failureEvidence).toMatchObject({
				kind: 'gate-failure-evidence.v1', category: 'verified-command-failure', gateId: result.gate.id,
				executionId: result.executionId, candidateId: fixture.candidate.id, persistedOutputComplete: true,
				commands: [{ index: 0, status: 'failed', exitCode: 7, stdoutComplete: true, stderrComplete: true }], appendFailures: [],
			})
			const rows = await fixture.store.readOutputChunks(result.executionId)
			expect(result.failureEvidence?.persistedOutputChunkIds).toEqual(rows.map((row) => row.id))
		})

			test.each([
				['malformed final admission', 'admission' as const],
				['outcome drift', 'outcome' as const],
				['missing persisted Execution', 'missing-execution' as const],
			])('holds real reopened failure handoff on %s without inventing command failure', async (_label, kind) => {
			const task = (async () => {
			const prepared = failureHandoffFixtures.get(kind)
			if (!prepared) throw new Error('Failure-handoff fixture was not prepared.')
			const { fixture, result, originalExecution, originalBytes } = prepared
			let reopenedStore: WorkflowStore | undefined
			try {
				if (kind === 'admission') {
					await rewritePersistedGateEvidence(fixture, { executionId: result.executionId, execution: (current) => ({ ...current, metadata: { ...current.metadata, finalAdmission: { admissible: 'false', reason: null } } }) })
				} else if (kind === 'outcome') {
					await rewritePersistedGateEvidence(fixture, { executionId: result.executionId, execution: (current) => ({ ...current, outcome: 'passed' }) })
				} else {
					await rewritePersistedGateEvidence(fixture, { executionId: result.executionId, delete: 'execution' })
				}
				await fixture.store.close()
				const readback = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
				fixture.store = readback
				const execution = (await fixture.store.read(executionSchema, result.executionId)) ?? originalExecution
				const evidence = await makeGateFailureEvidence({ store: fixture.store, gate: result.gate, execution, appendFailures: [] })
				const reopenedState = (await readFile(fixture.storePath, 'utf8'))
				if (kind === 'admission') expect(reopenedState).toContain('"admissible":"false"')
				if (kind === 'outcome') expect(reopenedState).toContain('"outcome":"passed"')

				await fixture.store.close()
				fixture.store = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
				reopenedStore = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
				const persistedExecution = await reopenedStore.read(executionSchema, result.executionId)
				const persistedGate = await reopenedStore.read(gateSchema, result.gate.id)
				expect(persistedGate?.commands).toEqual(result.gate.commands)
				if (kind === 'admission') expect(persistedExecution?.metadata.finalAdmission).toEqual({ admissible: 'false', reason: null })
				expect(evidence.category).toBe('unknown')
					if (kind === 'missing-execution') expect(persistedExecution).toBeNull()
					if (kind === 'outcome') expect(persistedExecution?.outcome).toBe('passed')
					if (kind === 'missing-execution' || kind === 'outcome') expect(evidence.outcome).toBeNull()
					if (kind === 'admission') expect(evidence.finalAdmission).toEqual({ admissible: false, reason: 'Persisted final admission evidence is structurally unknown.' })
					expect(evidence.commands[0]?.status).toBe('failed')
				expect(evidence.persistedOutputChunkIds).toEqual((await fixture.store.readOutputChunks(result.executionId)).map((chunk) => chunk.id))
				const expectedBytes = await readFile(fixture.storePath)
				const originalProjection = JSON.parse(originalBytes.toString('utf8')) as { trowelExecution: Record<string, ExecutionRecord> }
				const expectedProjection = JSON.parse(expectedBytes.toString('utf8')) as { trowelExecution: Record<string, ExecutionRecord> }
				for (const [id, original] of Object.entries(originalProjection.trowelExecution)) {
					if (id === result.executionId) continue
					expect(expectedProjection.trowelExecution[id]).toEqual(original)
				}
				const expectedExecutionIds = Object.keys(originalProjection.trowelExecution).filter((id) => kind !== 'missing-execution' || id !== result.executionId).sort()
				expect(Object.keys(expectedProjection.trowelExecution).sort()).toEqual(expectedExecutionIds)
				if (kind === 'missing-execution') expect(expectedProjection.trowelExecution[result.executionId]).toBeUndefined()
				else expect(expectedProjection.trowelExecution[result.executionId]).toEqual(expect.objectContaining({ id: result.executionId }))
			} finally {
				await reopenedStore?.close()
			}
			// afterEach owns fixture removal, after every independently opened Repo is closed.
			})()
			pendingFixtureReadbacks.add(task)
			void task.then(() => pendingFixtureReadbacks.delete(task), () => pendingFixtureReadbacks.delete(task))
			return task
		})

		test.each(['sequence', 'bytes'] as const)('refuses selected reuse after reopened persisted chunk %s drift and then replays full policy', async (corruption) => {
			const prepared = preparedCorruptionFixtures.find((item) => item.corruption === corruption)
			if (!prepared) throw new Error(`Prepared ${corruption} corruption fixture is absent.`)
			const { fixture, first, marker: preparedMarker, policy } = prepared
			expect(policy).toContain('persisted output')
			expect(await readFile(preparedMarker, 'utf8')).toBe('x')
			await rewritePersistedGateEvidence(fixture, { executionId: first.executionId, output: (chunk) => chunk.stream !== 'stdout' ? chunk : corruption === 'sequence'
				? { ...chunk, sequence: '9' } : { ...chunk, payload: `${chunk.payload}!`, encodedBytes: chunk.encodedBytes + 1 } })
			const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot,
				workspace: fixture.workspace, store: fixture.store, reuseGateId: first.gate.id,
			})
			expect(result.reused).toBe(false)
			expect(result.gate.commands.map((command) => command.command)).toEqual([policy])
			expect(await readFile(preparedMarker, 'utf8')).toBe('xx')
		})

		test('admits current observations after S3 continuation input edit without rewriting creation receipt', async () => {
			const fixture = continuationObservationFixture
			if (!fixture) throw new Error('Real S3 continuation observation fixture was not created in beforeAll.')
			const candidate = fixture.candidate
			const resource = (await fixture.store.list(resourceSchema)).find((row) => row.operationId === fixture.operation.id)!
				const producerReceipts = (await fixture.store.readHistory(receiptSchema)).filter((row) => row.operationId === fixture.operation.id)
				const applicationReceipt = producerReceipts.find((row) => row.id === resource.metadata.inputApplicationReceiptId)!
				const creationReceipt = producerReceipts.find((row) => row.id === applicationReceipt.payload.creationReceiptId)!
				const originalSnapshot = applicationReceipt.payload.snapshot
				const parsedSnapshot = parseInputApplicationSnapshot(originalSnapshot)
				if (!parsedSnapshot) throw new Error('Continuation fixture lost its original applied-input snapshot.')
				const producerExecution = await fixture.store.read(executionSchema, applicationReceipt.payload.executionId as string)
				const candidateReceipt = producerReceipts.find((row) => row.kind === 'candidate-admitted' && row.payload.candidateId === candidate.id)!
				const originalObservationKey = candidateReceipt.payload.inputObservationKey
				const result = await runFixtureGates({ candidateId: candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				expect(result.gate.status).toBe('passed')
				expect(result.gate.commands).toHaveLength(2)
				expect(await readFile(path.join(fixture.workspace, '.fixture-secret'), 'utf8')).toBe('manual continuation bytes\n')
				expect((await fixture.store.read(resourceSchema, resource.id))?.inventory).toEqual(['.fixture-secret'])
				expect((await fixture.store.read(receiptSchema, applicationReceipt.id))?.payload.snapshot).toEqual(originalSnapshot)
				expect((await fixture.store.read(receiptSchema, creationReceipt.id))?.payload.snapshot).toEqual(originalSnapshot)
			expect((await fixture.store.read(receiptSchema, candidateReceipt.id))?.payload.inputObservationKey).toBe(originalObservationKey)
			expect((await fixture.store.read(executionSchema, producerExecution!.id))?.metadata.currentAppliedInputObservations).toEqual(producerExecution?.metadata.currentAppliedInputObservations)
				const gateExecution = await fixture.store.read(executionSchema, result.executionId)
			expect(gateExecution?.contextSnapshot.actualInputs).toMatchObject({ inputInventory: ['.fixture-secret'] })
				expect(gateExecution?.contextSnapshot.actualInputs).toMatchObject({ inputObservations: await observeAppliedInputContents(parsedSnapshot) })
				expect((await observeAppliedInputContents(parsedSnapshot))[0]?.digest).not.toBe(parsedSnapshot.entries[0]?.destinationDigest)
		})

		test('rejects fixture-lookalike input without real producer evidence before command launch', async () => {
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-fixture-lookalike-${randomUUID()}`)
			const fixture = await createUnprovenFixture([`touch '${marker}'`])
			try {
				const forgedRequest = { candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement' as const,
					projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store,
					fixtureAdmission: { kind: 'host-input-free-fixture' as const, candidateId: fixture.candidate.id,
						operationId: fixture.operation.id, sourceSha: fixture.candidate.sourceSha } }
				await expect(runFixtureGates(forgedRequest)).rejects.toThrow(/exact immutable S3 candidate-admitted receipt/)
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				expect(await fixture.store.list(gateSchema)).toEqual([])
			} finally { await fixture.store.close().catch(() => undefined); await fixture.cleanupRepo(); await rm(fixture.ownerRoot, { recursive: true, force: true }); await rm(marker, { force: true }) }
		})

		test('refuses missing producer receipt and stale copied input before any shell command', async () => {
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-refused-${randomUUID()}`)
			const fixture = await createUnprovenFixture([`touch '${marker}'`])
			await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })).rejects.toThrow(/exact immutable S3 candidate-admitted receipt/)
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			expect((await fixture.store.list(gateSchema))).toEqual([])

			const produced = await createS3ProducerFixture()
			try {
				const candidate = (await produced.store.list(candidateSchema))[0]!
				await writeFile(path.join(produced.workspacePath, '.fixture-secret'), 'changed private fixture bytes\n')
				await expect(runFixtureGates({ candidateId: candidate.id, attemptId: produced.attempt.id, step: 'implement', projectRoot: produced.root, workspace: produced.workspacePath, store: produced.store })).rejects.toThrow(/copied input|applied-input|observation/)
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				expect(await produced.store.list(gateSchema)).toEqual([])
			} finally {
				await produced.store.close().catch(() => undefined)
				await produced.cleanupRepo()
				await rm(marker, { force: true })
			}
		})
		test('fails a real S3 gate command when an applied input drifts during execution', async () => {
			const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-input-ready-${randomUUID()}`)
			const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-input-release-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-input-later-${randomUUID()}`)
			const fixture = await createS3ProducerFixture()
			let run: Promise<GateRunResult> | undefined
			try {
				const candidate = (await fixture.store.list(candidateSchema))[0]!
				const waitForDrift = `const fs=require('node:fs');fs.writeFileSync(${JSON.stringify(ready)},'ready');const timer=setInterval(()=>{if(fs.existsSync(${JSON.stringify(release)})){clearInterval(timer);process.stdout.write('done')}},10)`
				await writeFile(pathForProject(fixture.root), JSON.stringify({
					storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' }, work: { gate: [
						`node -e ${JSON.stringify(waitForDrift).replace(/\$/g, '\\$')}`,
						`touch '${marker}'`,
					] },
				}), 'utf8')
				run = runFixtureGates({ candidateId: candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.root, workspace: fixture.workspacePath, store: fixture.store })
				let commandReady = false
				for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
					commandReady = await readFile(ready, 'utf8').then((value) => value === 'ready').catch(() => false)
					if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(commandReady).toBe(true)
				await writeFile(path.join(fixture.workspacePath, '.fixture-secret'), 'during-gate drift\n')
				await writeFile(release, 'continue')
				const result = await run
				expect(result.gate).toMatchObject({ status: 'failed' })
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ status: 'failed' })
				expect(await readFile(path.join(fixture.workspacePath, '.fixture-secret'), 'utf8')).toBe('during-gate drift\n')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				const reopened = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.root, projectId: 's3-gate-fixture' })
				try {
					const persisted = { execution: await reopened.read(executionSchema, result.executionId), gate: await reopened.read(gateSchema, result.gate.id) }
					expect(persisted.gate?.status).toBe('failed')
					expect(persisted.execution?.metadata.finalAdmission).toMatchObject({ admissible: false })
				} finally { await reopened.close() }
			} finally {
				// Release the exact child and join its Gate before closing the store.
				await writeFile(release, 'continue')
				await run?.catch(() => undefined)
				await fixture.store.close().catch(() => undefined)
				await fixture.cleanupRepo()
				await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
			}
		})

		describe.each(['inode', 'bytes'] as const)('S3 transport %s tampering (integration)', (mutation) => {
			let preparation: ReturnType<typeof createS3ProducerFixture> | undefined
			let fixture: Awaited<ReturnType<typeof createS3ProducerFixture>> | undefined
			let pending: Promise<void> | undefined
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-s3-transport-${mutation}-${randomUUID()}`)
			beforeEach(async () => { preparation = createS3ProducerFixture(); fixture = await preparation })
			afterEach(async () => {
				await preparation?.catch(() => undefined)
				await pending?.catch(() => undefined)
				if (fixture) { await fixture.store.close(); await fixture.cleanupRepo() }
				await rm(marker, { force: true })
			})
			test('rejects tampering before any gate command or evidence', async () => {
				pending = (async () => {
					const produced = fixture!
					const candidate = (await produced.store.list(candidateSchema))[0]!
					const resource = (await produced.store.list(resourceSchema)).find((row) => row.operationId === produced.operation.id)!
					const transport = resource.metadata.transport as { path: string }
					if (mutation === 'bytes') await writeFile(transport.path, '{"tampered":true}')
					else {
						const bytes = await readFile(transport.path)
						const retired = `${transport.path}.old-fixture-inode`
						await (await import('node:fs/promises')).rename(transport.path, retired)
						await writeFile(transport.path, bytes)
						const oldStat = await (await import('node:fs/promises')).stat(retired)
						const newStat = await (await import('node:fs/promises')).stat(transport.path)
						expect([newStat.dev, newStat.ino]).not.toEqual([oldStat.dev, oldStat.ino])
					}
				await writeFile(pathForProject(produced.root), JSON.stringify({ storage: { type: 'json', path: '.trowel/workflow.json' }, harness: { type: 'claude' }, work: { gate: [`touch '${marker}'`] } }), 'utf8')
					await expect(runFixtureGates({ candidateId: candidate.id, attemptId: produced.attempt.id, step: 'implement', projectRoot: produced.root, workspace: produced.workspacePath, store: produced.store })).rejects.toThrow(mutation === 'inode' ? /physical path\/dev\/ino changed/ : /transport/i)
					expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
					expect(await produced.store.list(gateSchema)).toEqual([])

				})()
				await pending
			})
		})

		test('runs real ordered non-login shell commands with exact host phase/context, owner config, Unicode streams and Repo reopen', async () => {
			const marker = orderedMarker
			const fixture = preparedOrderedFixture
			const keys = ['TROWEL_GATE_STEP', 'TROWEL_CHANGE_ID', 'TROWEL_OPERATION_ID', 'TROWEL_SLICE_IDS', 'TROWEL_CANDIDATE_SHA', 'TROWEL_BASE_SHA', 'TROWEL_REVISION_ID']
			const previous = Object.fromEntries(keys.map((key) => [key, process.env[key]]))
			for (const key of keys) process.env[key] = `forged-${key}`
			process.env.GATE_SECRET_SENTINEL = 'secret-value-must-not-be-logged'
			try {
				const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: fixture.phase, projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				expect(result.gate.status).toBe('failed')
				expect(result.gate.policy).toHaveLength(3)
				expect(result.gate.commands).toHaveLength(2)
				expect(result.gate.commands[0]).toMatchObject({ status: 'passed', exitCode: 0, sourceReadOnlyAdmissible: true })
				expect(result.gate.commands[1]).toMatchObject({ status: 'failed', exitCode: 7 })
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate).toMatchObject({ step: 'implement', status: 'failed', policy: result.gate.policy })
				expect(persisted.execution).toMatchObject({ attempt: fixture.attempt.ordinal, metadata: { gateKind: 'verification', attemptId: fixture.attempt.id, attemptOrdinal: fixture.attempt.ordinal } })
				const stdout = persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')
				const stderr = persisted.output.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')
				expect(stdout).toContain(`implement|1|${fixture.operation.id}|[]|${fixture.candidate.sourceSha}|${fixture.candidate.revisionId}|${fixture.candidate.baseSha}`)
				expect(stdout).toContain('out λ🙂')
				expect(stderr).toContain('err 漢字')
				expect(stderr).toContain('failed λ')
				const commandEvidence = persisted.gate?.commands as Array<{ stdout: { chunkCount: number; firstSequence: string | null; lastSequence: string | null }; stderr: { chunkCount: number; firstSequence: string | null; lastSequence: string | null } }>
			const streamChunks = {
				stdout: persisted.output.filter((chunk) => chunk.stream === 'stdout'),
				stderr: persisted.output.filter((chunk) => chunk.stream === 'stderr'),
			}
			const streamOffsets = { stdout: 0, stderr: 0 }
			for (const command of commandEvidence) {
				for (const stream of ['stdout', 'stderr'] as const) {
					const evidence = command[stream]
					const actual = streamChunks[stream].slice(streamOffsets[stream], streamOffsets[stream] + evidence.chunkCount)
					expect(actual).toHaveLength(evidence.chunkCount)
					expect(evidence.firstSequence).toBe(actual[0]?.sequence ?? null)
					expect(evidence.lastSequence).toBe(actual.at(-1)?.sequence ?? null)
					streamOffsets[stream] += evidence.chunkCount
				}
			}
			expect(streamOffsets).toEqual({ stdout: streamChunks.stdout.length, stderr: streamChunks.stderr.length })
				expect(JSON.stringify({ gate: persisted.gate, execution: persisted.execution, output: persisted.output })).not.toContain('secret-value-must-not-be-logged')
				expect(await readFile(path.join(fixture.workspace, 'candidate-config-was-used'), 'utf8').catch(() => null)).toBeNull()
			} finally {
				for (const [key, value] of Object.entries(previous)) value === undefined ? delete process.env[key] : process.env[key] = value
				delete process.env.GATE_SECRET_SENTINEL
				await rm(marker, { force: true })
			}
		})

		test('records an empty owner policy as empty, never as a CI pass', async () => {
			const fixture = await createFixture([], { phase: 'change-assess' })
			const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'change-assess', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(result.gate).toMatchObject({ status: 'empty', policy: [], commands: [] })
			expect(persisted.output).toEqual([])
			expect(persisted.execution?.outcome).toBe('empty')
		})

		test('uses the exact phase vocabulary and clears inherited base when the candidate has none', async () => {
			expect(gatePhases).toEqual(['implement', 'repair', 'resolve-conflict', 'change-assess', 'slice-merge', 'change-merge', 'post-merge'])
			const fixture = await createFixture([`printf '%s' "${'${TROWEL_BASE_SHA-absent}'}"`], { phase: 'post-merge', base: false })
			const priorBase = process.env.TROWEL_BASE_SHA
			process.env.TROWEL_BASE_SHA = 'ambient-must-be-cleared'
			try {
				const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'post-merge', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(result.gate.status).toBe('passed')
				expect(persisted.gate?.step).toBe('post-merge')
				expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('absent')
				expect(persisted.execution?.contextSnapshot).not.toHaveProperty('reservedEnvironment.TROWEL_BASE_SHA')
				expect(persisted.execution?.metadata.finalAdmission).toEqual({ admissible: true, reason: null })
			} finally {
				if (priorBase === undefined) delete process.env.TROWEL_BASE_SHA
				else process.env.TROWEL_BASE_SHA = priorBase
			}
		})

		test('retains every byte above the former 1 MiB cap in UTF-8 bounded chunks', async () => {
			const largeBytes = 1_100_000
			const fixture = await createFixture([`printf '%*s' ${largeBytes} '' | tr ' ' 'a'; printf ' λ🙂'`], { phase: 'repair' })
			const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'repair', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			const output = persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')
			const expected = `${'a'.repeat(largeBytes)} λ🙂`
			expect(result.gate.status).toBe('passed')
			expect(createHash('sha256').update(output).digest('hex')).toBe(createHash('sha256').update(expected).digest('hex'))
			expect(output).toBe(expected)
			expect(persisted.output.every((chunk) => chunk.encodedBytes <= 64 * 1024)).toBe(true)
			expect(persisted.output.every((chunk) => chunk.encodedBytes === Buffer.byteLength(chunk.payload, 'utf8'))).toBe(true)
		})

		test('keeps the actual Repo append rejection as an unknown bounded chunk and skips later commands', async () => {
			const marker = appendFailureMarker
			const fixture = appendFailureFixture
			if (!fixture) throw new Error('Append-failure real S3 fixture was not prepared before the test.')
			const append = fixture.store.appendOutputChunk.bind(fixture.store)
			let injected = false
			fixture.store.appendOutputChunk = async (chunk) => {
				if (!injected) {
					injected = true
					const { WorkflowRepositoryError } = await import('../storages/workflow-store.ts')
					throw new WorkflowRepositoryError('stale-transition', 'typed transient sequence rejection')
				}
				return append(chunk)
			}
			try {
				const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				expect(result.gate.status).toBe('failed')
				expect(result.gate.commands).toHaveLength(1)
				expect(result.outputAppendFailures).toHaveLength(1)
				expect(result.outputAppendFailures[0]).toMatchObject({ persistence: 'unknown', error: 'typed transient sequence rejection', chunk: { stream: 'stdout', sequence: '1', payload: 'unacknowledged λ🙂' } })
				expect(result.failureEvidence).toMatchObject({
					kind: 'gate-failure-evidence.v1', category: 'output-incomplete', persistedOutputComplete: false,
					appendFailures: [{ stream: 'stdout', sequence: '1', persistence: 'unknown', error: 'typed transient sequence rejection', payloadStatus: 'not-known-persisted' }],
				})
				expect(JSON.stringify(result.failureEvidence)).not.toContain('unacknowledged λ🙂')
				expect(Buffer.byteLength(result.outputAppendFailures[0].chunk.payload, 'utf8')).toBeLessThanOrEqual(maximumOutputChunkBytes)
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate?.status).toBe('failed')
				expect(persisted.output).toEqual([])
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			} finally { await rm(marker, { force: true }) }
		})

		test.each(['changed', 'invalid', 'missing'] as const)('holds active Gate policy %s without later shell effects or fabricated command failure', async (mutation) => {
			const ready = path.join(tmpdir(), `trowel-gate-policy-ready-${randomUUID()}`)
			const release = path.join(tmpdir(), `trowel-gate-policy-release-${randomUUID()}`)
			const marker = path.join(tmpdir(), `trowel-gate-policy-later-${randomUUID()}`)
			const policy = [`printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done; printf done`, `touch '${marker}'`]
			const fixture = await createFixture(policy)
			const configPath = pathForProject(fixture.ownerRoot)
			let run: Promise<GateRunResult> | undefined
			try {
				run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				let commandReady = false
				for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
					commandReady = await readFile(ready, 'utf8').then((value) => value === 'ready').catch(() => false)
					if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(commandReady).toBe(true)
				if (mutation === 'missing') await rm(configPath)
				else if (mutation === 'invalid') await writeFile(configPath, '{invalid policy bytes')
				else {
					const config = JSON.parse(await readFile(configPath, 'utf8'))
					config.work.gate = [...policy].reverse()
					await writeFile(configPath, JSON.stringify(config))
				}
				await writeFile(release, 'continue')
				const result = await run
				expect(result.gate).toMatchObject({ status: 'failed', policy })
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ exitCode: 0, spawnError: null, streamError: null, sourceReadOnlyAdmissible: true })
				expect(result.failureEvidence).toMatchObject({ category: 'admission-hold', finalAdmission: { admissible: false, reason: expect.stringMatching(/policy/i) } })
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate).toMatchObject({ status: 'failed', policy })
				expect(persisted.execution).toMatchObject({ outcome: 'failed', metadata: { finalAdmission: { admissible: false }, outcomeSnapshot: 'failed' } })
				expect(persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('done')
			} finally {
				await writeFile(release, 'release fixture')
				await run?.catch(() => undefined)
				await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
			}
		})

		test('holds Gate policy drift at terminal insertion with coherent reopened evidence', async () => {
			const fixture = await createFixture(['printf terminal'])
			const configPath = pathForProject(fixture.ownerRoot)
			const insertImmutable = fixture.store.insertImmutable.bind(fixture.store)
			let changed = false
			fixture.store.insertImmutable = async (schema, record) => {
				const inserted = await insertImmutable(schema, record)
				if (schema === gateSchema && !changed) {
					changed = true
					const config = JSON.parse(await readFile(configPath, 'utf8'))
					config.work.gate = ['printf replacement']
					await writeFile(configPath, JSON.stringify(config))
				}
				return inserted
			}
			try {
				const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				expect(changed).toBe(true)
				expect(result.gate).toMatchObject({ status: 'failed', policy: ['printf terminal'] })
				expect(result.gate.commands[0]).toMatchObject({ status: 'passed', exitCode: 0 })
				expect(result.failureEvidence).toMatchObject({ category: 'admission-hold', finalAdmission: { admissible: false, reason: expect.stringMatching(/policy/i) } })
				expect(await fixture.store.list(gateSchema)).toHaveLength(1)
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate).toMatchObject({ status: 'failed', policy: ['printf terminal'] })
				expect(persisted.execution).toMatchObject({ outcome: 'failed', metadata: { outcomeSnapshot: 'failed', finalAdmission: { admissible: false } } })
				expect(persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('terminal')
			} finally { fixture.store.insertImmutable = insertImmutable }
		})

		test('rejects an unconsumed or foreign Attempt before shell effects', async () => {
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-attempt-rejected-${randomUUID()}`)
			const fixture = await createFixture([`touch '${marker}'`])
			await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: randomUUID(), step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })).rejects.toThrow(/consumed Attempt binding/)
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			expect(await fixture.store.list(gateSchema)).toEqual([])
			await rm(marker, { force: true })
		})

		test('rechecks current Operation version immediately before the first shell launch', async () => {
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-stale-version-before-launch-${randomUUID()}`)
			const fixture = await createFixture([`touch '${marker}'`])
			const withSession = fixture.store.withSession.bind(fixture.store)
			let sessionCalls = 0
			let changed = false
			fixture.store.withSession = async (fn) => {
				if (++sessionCalls === 2 && !changed) {
					changed = true
					await setExpectedVersionThroughRepo(fixture, '2')
				}
				return withSession(fn)
			}
			try {
				await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store }))
					.rejects.toThrow('Gate producer changed before immutable reservation snapshot admission.')
				expect(changed).toBe(true)
				expect(await fixture.store.list(gateSchema)).toEqual([])
				expect((await fixture.store.list(resourceSchema)).filter((row) => row.kind === 'verification-gate')).toEqual([])
				expect((await fixture.store.read(operationSchema, fixture.operation.id))?.expectedVersion).toBe('2')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			} finally { await rm(marker, { force: true }) }
		})

		test('does not pass or launch later shell commands when Operation version changes during a real shell command', async () => {
			const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-ready-${randomUUID()}`)
			const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-release-${randomUUID()}`)
			const signaled = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-signaled-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-version-later-${randomUUID()}`)
			const fixture = await createFixture([`trap 'printf "child finished"; printf "SIGINT" > "${signaled}"; exit 0' INT; printf 'ready' > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done; printf 'child finished'`, `touch '${marker}'`])
			let run: Promise<GateRunResult> | undefined
			try {
				run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				let commandReady = false
				for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
					commandReady = await readFile(ready, 'utf8').then((value) => value === 'ready').catch(() => false)
					if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(commandReady).toBe(true)
				await setExpectedVersionThroughRepo(fixture, '2')
				let childSignaled = false
				for (let tries = 0; tries < 500 && !childSignaled; tries += 1) {
					childSignaled = await readFile(signaled, 'utf8').then((value) => value === 'SIGINT').catch(() => false)
					if (!childSignaled) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(childSignaled).toBe(true)
				await writeFile(release, 'release shell')
				const result = await run
				expect(result.gate.status).toBe('failed')
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ status: 'failed', stdout: { complete: true } })
				expect(result.gate.commands[0].command).toContain('child finished')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate?.status).toBe('failed')
				expect(persisted.execution?.outcome).toBe('failed')
				expect(persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toContain('child finished')
			} finally {
				await writeFile(release, 'release shell during teardown')
				await run?.catch(() => undefined)
				await Promise.all([ready, release, signaled, marker].map((file) => rm(file, { force: true })))
			}
		}, 15_000)

		test.each(['change', 'candidate', 'attempt', 'resource', 'status'] as const)('terminal transaction rejects current %s drift after the external full check', async (target) => {
			await withReusableAppendFailureFixture(async (fixture) => {
			const snapshot = await currentBindingSnapshot(fixture)
			const withSession = fixture.store.withSession.bind(fixture.store)
			let sessionCalls = 0
			let changed = false
			fixture.store.withSession = async (fn) => {
				if (++sessionCalls === 5 && !changed) {
					changed = true
					if (target === 'status') {
						const { Repo } = await import('equipped/orm')
					const { JsonAdapter } = await import('equipped/orm/adapters/json')
					const adapter = JsonAdapter.create({ filePath: fixture.storePath })
					const repo = Repo.from(adapter).resolve((name: string) => ({ table: name })).build()
					await adapter.connect()
					try { await repo.session(async () => { await repo.on(operationSchema).one().id(fixture.operation.id).update({ ...snapshot.operation, status: 'completed' }) }) }
					finally { await adapter.disconnect() }
					} else await driftBindingThroughRepo(fixture, target)
				}
				return withSession(fn)
			}
			try {
				await withGatePolicy(fixture, "printf 'terminal retained output'", async () => {
					const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
					expect(changed).toBe(true)
					expect(result.gate.status).toBe('failed')
					const persisted = await readBack(fixture, result.executionId, result.gate.id)
					expect(persisted.gate?.status).toBe('failed')
					expect(persisted.execution?.metadata.finalAdmission).toMatchObject({ admissible: false })
					expect(persisted.execution?.metadata.outcomeSnapshot).toBe(persisted.execution?.outcome)
					if (target === 'status') expect(persisted.execution?.metadata.finalAdmission).toMatchObject({ reason: 'Current Operation status changed.' })
					expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('terminal retained output')
				})
			} finally { await restoreBindingThroughRepo(fixture, target, snapshot) }
			})
		}, 30_000)

		test.each(['execution-pending', 'execution-staged', 'gate-pending', 'gate-staged'] as const)('aborts at real %s insertion without passed or orphaned evidence', async (point) => {
			const fixture = await createFixture(["printf 'terminal insert output'"])
			const insertImmutable = fixture.store.insertImmutable.bind(fixture.store)
			const controller = new AbortController()
			fixture.store.insertImmutable = async <S extends ImmutableSchema>(schema: S, record: StoredRecord<S>): Promise<StoredRecord<S>> => {
				const isExecution = schema === executionSchema
				const isGate = schema === gateSchema
				const pendingPoint = (point === 'execution-pending' && isExecution) || (point === 'gate-pending' && isGate)
				const stagedPoint = (point === 'execution-staged' && isExecution) || (point === 'gate-staged' && isGate)
				if (pendingPoint) controller.abort()
				const inserted = await insertImmutable(schema, record)
				if (stagedPoint) controller.abort()
				return inserted
			}
			try {
				await withGatePolicy(fixture, "printf 'terminal insert output'", async () => {
					const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, signal: controller.signal })
					const persisted = await readBack(fixture, result.executionId, result.gate.id)
					expect(controller.signal.aborted).toBe(true)
					expect(result.gate.status).toBe('interrupted')
					expect(result.gate.commands).toHaveLength(1)
					expect(result.gate.commands[0]).toMatchObject({ status: 'passed', exitCode: 0, stdout: { complete: true } })
					expect(persisted.gate?.status).toBe('interrupted')
					expect(persisted.execution?.outcome).toBe('interrupted')
					expect(persisted.execution?.metadata).toMatchObject({ gateId: result.gate.id, finalAdmission: { admissible: false } })
					expect(persisted.execution?.metadata.outcomeSnapshot).toBe(persisted.execution?.outcome)
					expect(persisted.gate?.status).toBe(result.gate.status)
					expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('terminal insert output')
					const reopened = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
					try {
						expect((await reopened.list(gateSchema)).filter((gate) => gate.id === result.gate.id)).toHaveLength(1)
						expect((await reopened.list(executionSchema)).filter((execution) => execution.id === result.executionId)).toHaveLength(1)
					} finally { await reopened.close() }
				})
			} finally { fixture.store.insertImmutable = insertImmutable }
		}, 15_000)

		test('propagates unrelated terminal insert rejection without converting it into interrupted evidence', async () => {
			const fixture = await createFixture(["printf 'terminal insert output'"])
			const operationBefore = await fixture.store.readOperationView(fixture.operation.id)
			if (!operationBefore) throw new Error('Terminal insert rejection fixture lost its Operation view.')
			const insertImmutable = fixture.store.insertImmutable.bind(fixture.store)
			const failure = new Error('injected terminal execution insert rejection')
			fixture.store.insertImmutable = async <S extends ImmutableSchema>(schema: S, record: StoredRecord<S>): Promise<StoredRecord<S>> => {
				if (schema === executionSchema) throw failure
				return insertImmutable(schema, record)
			}
			try {
				await withGatePolicy(fixture, "printf 'terminal insert output'", async () => {
					await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })).rejects.toBe(failure)
				})
			} finally { fixture.store.insertImmutable = insertImmutable }
			await fixture.store.close()
			const reopened = await WorkflowStore.open({ filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' })
			fixture.store = reopened
			const after = await reopened.readOperationView(fixture.operation.id)
			if (!after) throw new Error('Terminal failure lost the Operation view.')
			expect(after.operation).toEqual(operationBefore.operation)
			expect(after.executions).toEqual(operationBefore.executions)
			expect(after.gates).toEqual(operationBefore.gates)
			expect(after.attempts).toEqual(operationBefore.attempts)
			expect(after.candidates).toEqual(operationBefore.candidates)
			for (const original of operationBefore.resources) expect(after.resources.find((row) => row.id === original.id)).toEqual(original)
			for (const original of operationBefore.receipts) expect(after.receipts.find((row) => row.id === original.id)).toEqual(original)
			const gateResource = after.resources.find((row) => row.kind === 'verification-gate')
			expect(gateResource).toMatchObject({ state: 'held', metadata: { claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true } } })
			expect(after.receipts.filter((row) => row.kind === 'verification-gate-terminal')).toEqual([])
			expect(after.receipts.filter((row) => row.kind === 'human-stopped-writer-confirmed')).toEqual([])
		}, 15_000)

		test('an AbortSignal arriving before terminal writes persists one interrupted outcome', async () => {
			await withReusableAppendFailureFixture(async (fixture) => {
			const controller = new AbortController()
			await withGatePolicy(fixture, "printf 'terminal signal output'", async () => {
				const result = await abortAtTerminalSession(fixture.store, controller, () => runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, signal: controller.signal }))
				expect(controller.signal.aborted).toBe(true)
				expect(result.gate.status).toBe('interrupted')
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate?.status).toBe('interrupted')
				expect(persisted.execution?.outcome).toBe('interrupted')
				expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('terminal signal output')
				})
			})
		}, 30_000)

		test('final admission rejects a version that changed after command admission', async () => {
			const fixture = await createFixture(["printf 'command output retained'"])
			let changed = false
			// Inject at the actual terminal boundary after command admission,
			// independent of how many transactional launch checks precede it.
			terminalFenceTestSeam.beforeAdmission = async () => {
				changed = true
				await setExpectedVersionThroughRepo(fixture, '2')
			}
			let result: GateRunResult
			try { result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store }) }
			finally { terminalFenceTestSeam.beforeAdmission = null }
			expect(changed).toBe(true)
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0], JSON.stringify(result.gate.commands[0])).toMatchObject({ status: 'passed', stdout: { complete: true } })
			expect(result.gate.status).toBe('failed')
			expect((await fixture.store.read(operationSchema, fixture.operation.id))?.expectedVersion).toBe('2')
			const persisted = await readBack(fixture, result.executionId, result.gate.id)
			expect(persisted.gate?.status).toBe('failed')
			expect(persisted.execution?.metadata.finalAdmission).toMatchObject({ admissible: false, reason: 'Current Operation expected version changed.' })
			expect(persisted.output.map((chunk) => chunk.payload).join('')).toBe('command output retained')
		}, 15_000)

		test('rechecks current closed Change and Operation metadata before admitting a later command', async () => {
			const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-binding-ready-${randomUUID()}`)
			const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-binding-release-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-binding-later-${randomUUID()}`)
			const fixture = await createFixture([`printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.01; done; printf done`, `touch '${marker}'`])
			let run: Promise<GateRunResult> | undefined
			try {
				run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				let commandReady = false
				for (let tries = 0; tries < 500 && !commandReady; tries += 1) {
					commandReady = await readFile(ready, 'utf8').then((value) => value === 'ready').catch(() => false)
					if (!commandReady) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(commandReady).toBe(true)
				await closeChangeAndDriftOperationThroughRepo(fixture)
				await writeFile(release, 'release shell')
				const result = await run
				expect(result.gate).toMatchObject({ status: 'failed' })
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ status: 'failed' })
				expect((await fixture.store.read(changeSchema, fixture.operation.changeId))?.closedAt).not.toBeNull()
				expect((await fixture.store.read(operationSchema, fixture.operation.id))?.metadata).toMatchObject({ lateGateDrift: true })
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				} finally { await run?.catch(() => undefined); await Promise.all([ready, release, marker].map((file) => rm(file, { force: true }))) }
				}, 30_000)

				test('rechecks desired control immediately before the first shell launch through a real receipt transition', async () => {
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-stopped-before-launch-${randomUUID()}`)
			const fixture = await createFixture([`touch '${marker}'`])
			const withSession = fixture.store.withSession.bind(fixture.store)
			let sessionCalls = 0
			let stopped = false
			fixture.store.withSession = async (fn) => {
				if (++sessionCalls === 2 && !stopped) {
					stopped = true
					await fixture.store.appendReceiptAndTransition(operationSchema, fixture.operation.id, { desiredControl: 'running' }, {
						id: randomUUID(), changeId: fixture.operation.changeId, operationId: fixture.operation.id, kind: 'gate-control-stopped', sourceId: fixture.operation.expectedSource,
						baseId: fixture.operation.expectedBase, payload: {}, createdAt: timestamp(),
					}, (current) => ({ ...current, desiredControl: 'stopping' as const, updatedAt: timestamp() }))
				}
				return withSession(fn)
			}
			try {
				await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store }))
					.rejects.toThrow('Gate producer changed before immutable reservation snapshot admission.')
				expect(stopped).toBe(true)
				expect(await fixture.store.list(gateSchema)).toEqual([])
				expect((await fixture.store.read(operationSchema, fixture.operation.id))?.desiredControl).toBe('stopping')
				const controlHistory = (await fixture.store.readHistory(receiptSchema)).filter((receipt) => receipt.operationId === fixture.operation.id)
				expect(controlHistory.filter((receipt) => receipt.kind === 'gate-control-stopped')).toHaveLength(1)
				expect(controlHistory.filter((receipt) => receipt.kind === 'verification-gate-launch-claimed')).toEqual([])
				expect(controlHistory.filter((receipt) => receipt.kind === 'verification-gate-resource-reserved')).toEqual([])
				expect(controlHistory.filter((receipt) => receipt.kind === 'verification-gate-terminal')).toEqual([])
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			} finally { await rm(marker, { force: true }) }
		})

		test('rejects a non-phase Operation-kind token as phase and an unknown phase schema value', async () => {
			const fixture = await createFixture([':'])
			await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'sliceImplement' as GatePhase, projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })).rejects.toThrow(/Invalid host-selected gate phase/)
		})

		test('fails read-only source mutation, preserves changed bytes and skips later commands', async () => {
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-source-write-later-${randomUUID()}`)
			const fixture = await createFixture([`printf 'changed λ\\n' > README.md`, `touch '${marker}'`])
			const result = await runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'repair', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
			expect(result.gate.status).toBe('failed')
			expect(result.gate.commands).toHaveLength(1)
			expect(result.gate.commands[0]).toMatchObject({ status: 'failed', sourceReadOnlyAdmissible: false, sourceChangedPaths: { paths: ['README.md'], count: 1 } })
			expect(await readFile(path.join(fixture.workspace, 'README.md'), 'utf8')).toBe('changed λ\n')
			expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
		})

		test.each(['tracked', 'untracked'] as const)('rejects dirty %s source before spawning', async (kind) => {
				const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-dirty-${kind}-${randomUUID()}`)
				const fixture = await createFixture([`touch '${marker}'`])
				if (kind === 'tracked') await writeFile(path.join(fixture.workspace, 'README.md'), 'uncommitted tracked edit\n', 'utf8')
				else await writeFile(path.join(fixture.workspace, 'new-source.txt'), 'untracked source\n', 'utf8')
				await expect(runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })).rejects.toThrow(/not a clean committed source snapshot/)
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				expect(await fixture.store.list(gateSchema)).toEqual([])
				await rm(marker, { force: true })
		})

		test('durable stopping control interrupts the owned shell and persists drained terminal evidence', async () => {
			const started = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-durable-stop-start-${randomUUID()}`)
			const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-durable-stop-release-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-durable-stop-skipped-${randomUUID()}`)
			const command = `trap 'printf "durable stop stdout λ\\\\n"; printf "durable stop stderr 漢字\\\\n" >&2; sleep 1.2; exit 130' INT; printf READY > '${started}'; while [ ! -e '${release}' ]; do sleep 0.02; done; printf "natural finish\\\\n"`
			const fixture = await createFixture([command, `touch '${marker}'`])
			let run: Promise<GateRunResult> | undefined
			const fallback = setTimeout(() => { void writeFile(release, 'bounded fixture fallback') }, 8_000)
			try {
				run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				let ready = false
				for (let tries = 0; tries < 500 && !ready; tries += 1) {
					ready = await readFile(started, 'utf8').then((value) => value === 'READY').catch(() => false)
					if (!ready) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(ready).toBe(true)
				const current = await fixture.store.read(operationSchema, fixture.operation.id)
				if (!current) throw new Error('Durable-stop fixture lost its Operation.')
				await fixture.store.appendReceiptAndTransition(operationSchema, current.id, { desiredControl: 'running' }, {
					id: randomUUID(), changeId: current.changeId, operationId: current.id, kind: 'operation-control-requested',
					sourceId: current.expectedSource, baseId: current.expectedBase, payload: { desiredControl: 'stopping' }, createdAt: timestamp(),
				}, (operation) => ({ ...operation, desiredControl: 'stopping' as const, updatedAt: timestamp() }))
				const result = await run
				expect(result.gate.status).toBe('interrupted')
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ status: 'interrupted', exitCode: 130, stdout: { complete: true }, stderr: { complete: true } })
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.gate?.status).toBe('interrupted')
				expect(persisted.execution?.outcome).toBe('interrupted')
				expect(persisted.execution?.metadata.outcomeSnapshot).toBe(persisted.execution?.outcome)
				expect(persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toContain('durable stop stdout λ')
				expect(persisted.output.filter((chunk) => chunk.stream === 'stderr').map((chunk) => chunk.payload).join('')).toContain('durable stop stderr 漢字')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			} finally {
				clearTimeout(fallback)
				await writeFile(release, 'release fixture if interrupted path regresses')
				await run?.catch(() => undefined)
				await Promise.all([started, release, marker].map((file) => rm(file, { force: true })))
			}
		}, 15_000)

			test('public gate entry excludes a native competing process before its shell effect', async () => {
			const ready = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-claim-ready-${randomUUID()}`)
			const release = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-claim-release-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-claim-loser-${randomUUID()}`)
			const fixture = await createFixture([`if [ "$TROWEL_GATE_STEP" = repair ]; then touch '${marker}'; fi; printf ready > '${ready}'; while [ ! -e '${release}' ]; do sleep 0.02; done`])
			let owner: Promise<GateRunResult> | undefined
			let contender: ChildProcess | undefined
			try {
				owner = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store })
				let started = false
				for (let tries = 0; tries < 500 && !started; tries += 1) {
					started = await readFile(ready, 'utf8').then((value) => value === 'ready').catch(() => false)
					if (!started) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(started).toBe(true)
				const childSource = `
					import { WorkflowStore } from ${JSON.stringify(new URL('../storages/workflow-store.ts', import.meta.url).href)}
					import { runCandidateGates } from ${JSON.stringify(new URL('./gates.ts', import.meta.url).href)}
					const request = JSON.parse(process.argv[1])
					const store = await WorkflowStore.open(request.store)
					try { await runCandidateGates({ ...request.run, store }); process.stdout.write('UNEXPECTED_ADMISSION\\n') }
					catch (error) { process.stdout.write((error instanceof Error ? error.message : String(error)) + '\\n') }
					finally { await store.close() }
				`
				contender = spawn(process.execPath, ['--input-type=module', '-e', childSource, JSON.stringify({
					store: { filePath: fixture.storePath, projectRoot: fixture.ownerRoot, projectId: 's3-gate-fixture' },
					run: { candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'repair', projectRoot: fixture.ownerRoot, workspace: fixture.workspace },
				})], { cwd: process.cwd(), env: { ...process.env, TMPDIR: fixture.ownerRoot }, stdio: ['ignore', 'pipe', 'pipe'] })
				let stdout = ''
				let stderr = ''
				contender.stdout?.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk })
				contender.stderr?.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })
				const closed = new Promise<{ code: number | null; signal: string | null }>((resolve) => contender!.once('close', (code, signal) => resolve({ code, signal })))
				const result = await closed
				expect(result).toMatchObject({ code: 0, signal: null })
				expect(stdout).toMatch(/Another Trowel invocation owns this workflow store/)
				expect(stderr).toBe('')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
				await writeFile(release, 'release')
				expect((await owner).gate.status).toBe('passed')
			} finally {
				await writeFile(release, 'release fixture if contender path regresses')
				if (contender && contender.exitCode === null && contender.signalCode === null) contender.kill('SIGINT')
				await owner?.catch(() => undefined)
				await Promise.all([ready, release, marker].map((file) => rm(file, { force: true })))
			}
		}, 15_000)

		test.each(['AbortSignal', 'controller SIGINT'] as const)('%s interrupts the owned shell, drains trap output, and skips later commands', async (trigger) => {
			const started = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupt-start-${randomUUID()}`)
			const marker = path.join(process.env.TMPDIR ?? tmpdir(), `trowel-gate-interrupt-skipped-${randomUUID()}`)
			const command = `trap 'sleep 1.2; printf "stopped λ\\n"; exit 130' INT; printf 'READY\\n' > '${started}'; while :; do sleep 0.02; done`
			const fixture = await createFixture([command, `touch '${marker}'`])
			const controller = new AbortController()
			let run: Promise<GateRunResult> | undefined
			try {
				run = runFixtureGates({ candidateId: fixture.candidate.id, attemptId: fixture.attempt.id, step: 'implement', projectRoot: fixture.ownerRoot, workspace: fixture.workspace, store: fixture.store, signal: controller.signal })
				let ready = false
				for (let tries = 0; tries < 500 && !ready; tries += 1) {
					ready = await readFile(started, 'utf8').then((value) => value === 'READY\n').catch(() => false)
					if (!ready) await new Promise((resolve) => setTimeout(resolve, 10))
				}
				expect(ready).toBe(true)
				if (trigger === 'AbortSignal') controller.abort()
				else process.emit('SIGINT')
				const result = await run
				expect(result.gate.status).toBe('interrupted')
				expect(result.gate.commands).toHaveLength(1)
				expect(result.gate.commands[0]).toMatchObject({ status: 'interrupted', command, exitCode: 130, stdout: { complete: true } })
				const persisted = await readBack(fixture, result.executionId, result.gate.id)
				expect(persisted.output.filter((chunk) => chunk.stream === 'stdout').map((chunk) => chunk.payload).join('')).toBe('stopped λ\n')
				expect(await readFile(marker, 'utf8').catch(() => null)).toBeNull()
			} finally {
				controller.abort()
				await run?.catch(() => undefined)
				await rm(started, { force: true })
				await rm(marker, { force: true })
			}
		}, 15_000)
	})
}
