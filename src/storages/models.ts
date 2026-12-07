import { randomUUID } from 'node:crypto'

import { Schema, type SchemaOutput } from 'equipped/orm'
import { PipeError, v, type Pipe } from 'valleyed'

export const storageFormatVersion = 1
export const maximumOutputChunkBytes = 64 * 1024

export function newWorkflowId(): string {
	return randomUUID()
}

const singletonIdPipe: Pipe<string, string> = v.string().pipe(v.is('singleton' as const))
const entityIdPipe = v
	.string()
	.pipe(v.custom((value) => /^[1-9][0-9]*$/.test(value), 'must be a positive decimal identifier'))
const nonnegativeCountPipe = v
	.string()
	.pipe(v.custom((value) => /^(0|[1-9][0-9]*)$/.test(value), 'must be a non-negative decimal count'))
const uuidPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(value),
			'must be a canonical UUID',
		),
	)
const nullableUuidPipe = v.nullable(uuidPipe)
const timestampPipe = v
	.string()
	.pipe(v.custom((value) => /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/.test(value), 'must be an ISO UTC timestamp'))
const jsonValuePipe: Pipe<unknown, unknown> = v.lazy(() => jsonValueBranches)
// Keep lazy node validation while reusing its compiled branch graph.
const jsonValueBranches = v.or([
	v.string(),
	v.number(),
	v.boolean(),
	v.null(),
	v.array(jsonValuePipe),
	v.record(v.string(), jsonValuePipe),
])
const jsonObjectPipe = v.record(v.string(), jsonValuePipe)
const stringArrayPipe = v.array(v.string())
const nullableStringPipe = v.nullable(v.string())

const storeFields = {
	id: singletonIdPipe,
	formatVersion: v.number().pipe(v.int()).pipe(v.gte(1)),
	projectRoot: v.string(),
	projectId: v.string(),
	nextEntityId: entityIdPipe,
	nextLaneId: entityIdPipe,
	createdAt: timestampPipe,
}
export const storePipe = v.object(storeFields)
export const storeSchema = Schema.from('trowelStore')
	.pk('id', storeFields.id, () => 'singleton')
	.field('formatVersion', storeFields.formatVersion)
	.field('projectRoot', storeFields.projectRoot)
	.field('projectId', storeFields.projectId)
	.field('nextEntityId', storeFields.nextEntityId)
	.field('nextLaneId', storeFields.nextLaneId)
	.field('createdAt', storeFields.createdAt)
	.build()

const changeFields = {
	id: entityIdPipe,
	title: v.string(),
	body: v.string(),
	targetBranch: v.string(),
	changeBranch: nullableStringPipe,
	createdAt: timestampPipe,
	closedAt: nullableStringPipe,
	activeRevisionId: nullableStringPipe,
	materialization: jsonObjectPipe,
}
export const changePipe = v.object(changeFields)
export const changeSchema = Schema.from('trowelChange')
	.pk('id', changeFields.id, () => '1')
	.field('title', changeFields.title)
	.field('body', changeFields.body)
	.field('targetBranch', changeFields.targetBranch)
	.field('changeBranch', changeFields.changeBranch)
	.field('createdAt', changeFields.createdAt)
	.field('closedAt', changeFields.closedAt)
	.field('activeRevisionId', changeFields.activeRevisionId)
	.field('materialization', changeFields.materialization)
	.build()

const sliceFields = {
	id: entityIdPipe,
	changeId: entityIdPipe,
	title: v.string(),
	body: v.string(),
	blockedBy: stringArrayPipe,
	readyForAgent: v.boolean(),
	sliceBranch: nullableStringPipe,
	createdAt: timestampPipe,
	closedAt: nullableStringPipe,
	implementedAt: nullableStringPipe,
	auditedAt: nullableStringPipe,
	materialization: jsonObjectPipe,
}
export const slicePipe = v.object(sliceFields)
export const sliceSchema = Schema.from('trowelSlice')
	.pk('id', sliceFields.id, () => '1')
	.field('changeId', sliceFields.changeId)
	.field('title', sliceFields.title)
	.field('body', sliceFields.body)
	.field('blockedBy', sliceFields.blockedBy)
	.field('readyForAgent', sliceFields.readyForAgent)
	.field('sliceBranch', sliceFields.sliceBranch)
	.field('createdAt', sliceFields.createdAt)
	.field('closedAt', sliceFields.closedAt)
	.field('implementedAt', sliceFields.implementedAt)
	.field('auditedAt', sliceFields.auditedAt)
	.field('materialization', sliceFields.materialization)
	.build()

const laneFields = {
	id: entityIdPipe,
	title: v.string(),
	targetBranch: v.string(),
	branch: v.string(),
	worktreePath: v.string(),
	createdAt: timestampPipe,
	closedAt: nullableStringPipe,
	mergedAt: nullableStringPipe,
	metadata: jsonObjectPipe,
}
export const lanePipe = v.object(laneFields)
export const laneSchema = Schema.from('trowelLane')
	.pk('id', laneFields.id, () => '1')
	.field('title', laneFields.title)
	.field('targetBranch', laneFields.targetBranch)
	.field('branch', laneFields.branch)
	.field('worktreePath', laneFields.worktreePath)
	.field('createdAt', laneFields.createdAt)
	.field('closedAt', laneFields.closedAt)
	.field('mergedAt', laneFields.mergedAt)
	.field('metadata', laneFields.metadata)
	.build()

const grillFields = {
	id: uuidPipe,
	initialRequest: v.string(),
	acceptedOutcome: nullableStringPipe,
	resumeDisposition: v.in(['pending', 'accepted', 'discarded'] as const),
	materializedChangeId: v.nullable(entityIdPipe),
	createdAt: timestampPipe,
	updatedAt: timestampPipe,
	snapshot: jsonObjectPipe,
}
export const grillPipe = v.object(grillFields)
export const grillSchema = Schema.from('trowelGrill')
	.pk('id', grillFields.id, newWorkflowId)
	.field('initialRequest', grillFields.initialRequest)
	.field('acceptedOutcome', grillFields.acceptedOutcome)
	.field('resumeDisposition', grillFields.resumeDisposition)
	.field('materializedChangeId', grillFields.materializedChangeId)
	.field('createdAt', grillFields.createdAt)
	.field('updatedAt', grillFields.updatedAt)
	.field('snapshot', grillFields.snapshot)
	.build()

const revisionFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	revision: entityIdPipe,
	parentRevisionId: nullableStringPipe,
	contract: jsonObjectPipe,
	blockerGraph: jsonObjectPipe,
	approvedAt: timestampPipe,
	approvedBy: v.string(),
}
export const revisionPipe = v.object(revisionFields)
export const revisionSchema = Schema.from('trowelRevision')
	.pk('id', revisionFields.id, newWorkflowId)
	.field('changeId', revisionFields.changeId)
	.field('revision', revisionFields.revision)
	.field('parentRevisionId', revisionFields.parentRevisionId)
	.field('contract', revisionFields.contract)
	.field('blockerGraph', revisionFields.blockerGraph)
	.field('approvedAt', revisionFields.approvedAt)
	.field('approvedBy', revisionFields.approvedBy)
	.build()

const proposalFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	expectedRevisionId: uuidPipe,
	diff: v.string(),
	digest: v.string(),
	impact: jsonObjectPipe,
	existingWorkDisposition: v.string(),
	decision: v.in(['pending', 'approved', 'rejected'] as const),
	createdAt: timestampPipe,
	decidedAt: nullableStringPipe,
}
export const proposalPipe = v.object(proposalFields)
export const proposalSchema = Schema.from('trowelProposal')
	.pk('id', proposalFields.id, newWorkflowId)
	.field('changeId', proposalFields.changeId)
	.field('expectedRevisionId', proposalFields.expectedRevisionId)
	.field('diff', proposalFields.diff)
	.field('digest', proposalFields.digest)
	.field('impact', proposalFields.impact)
	.field('existingWorkDisposition', proposalFields.existingWorkDisposition)
	.field('decision', proposalFields.decision)
	.field('createdAt', proposalFields.createdAt)
	.field('decidedAt', proposalFields.decidedAt)
	.build()

const operationFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	revisionId: uuidPipe,
	kind: v.string(),
	sliceIds: stringArrayPipe,
	expectedVersion: entityIdPipe,
	sourceRef: nullableStringPipe,
	destinationRef: nullableStringPipe,
	expectedSource: nullableStringPipe,
	expectedBase: nullableStringPipe,
	desiredControl: v.in(['running', 'stopping', 'stopped'] as const),
	status: v.string(),
	attemptCount: nonnegativeCountPipe,
	metadata: jsonObjectPipe,
	updatedAt: timestampPipe,
}
export const operationPipe = v.object(operationFields)
export const operationSchema = Schema.from('trowelOperation')
	.pk('id', operationFields.id, newWorkflowId)
	.field('changeId', operationFields.changeId)
	.field('revisionId', operationFields.revisionId)
	.field('kind', operationFields.kind)
	.field('sliceIds', operationFields.sliceIds)
	.field('expectedVersion', operationFields.expectedVersion)
	.field('sourceRef', operationFields.sourceRef)
	.field('destinationRef', operationFields.destinationRef)
	.field('expectedSource', operationFields.expectedSource)
	.field('expectedBase', operationFields.expectedBase)
	.field('desiredControl', operationFields.desiredControl)
	.field('status', operationFields.status)
	.field('attemptCount', operationFields.attemptCount)
	.field('metadata', operationFields.metadata)
	.field('updatedAt', operationFields.updatedAt)
	.build()

const resourceFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	executionId: nullableUuidPipe,
	kind: v.string(),
	path: v.string(),
	branch: nullableStringPipe,
	ownerInvocationId: nullableUuidPipe,
	state: v.in(['reserved', 'active', 'held', 'released'] as const),
	inventory: stringArrayPipe,
	metadata: jsonObjectPipe,
	updatedAt: timestampPipe,
}
export const resourcePipe = v.object(resourceFields)
export const resourceSchema = Schema.from('trowelResource')
	.pk('id', resourceFields.id, newWorkflowId)
	.field('changeId', resourceFields.changeId)
	.field('operationId', resourceFields.operationId)
	.field('executionId', resourceFields.executionId)
	.field('kind', resourceFields.kind)
	.field('path', resourceFields.path)
	.field('branch', resourceFields.branch)
	.field('ownerInvocationId', resourceFields.ownerInvocationId)
	.field('state', resourceFields.state)
	.field('inventory', resourceFields.inventory)
	.field('metadata', resourceFields.metadata)
	.field('updatedAt', resourceFields.updatedAt)
	.build()

const executionFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	revisionId: uuidPipe,
	attempt: entityIdPipe,
	harness: jsonObjectPipe,
	instructions: v.string(),
	contextSnapshot: jsonObjectPipe,
	startedAt: timestampPipe,
	stoppedAt: nullableStringPipe,
	outcome: nullableStringPipe,
	metadata: jsonObjectPipe,
}
export const executionPipe = v.object(executionFields)
export const executionSchema = Schema.from('trowelExecution')
	.pk('id', executionFields.id, newWorkflowId)
	.field('changeId', executionFields.changeId)
	.field('operationId', executionFields.operationId)
	.field('revisionId', executionFields.revisionId)
	.field('attempt', executionFields.attempt)
	.field('harness', executionFields.harness)
	.field('instructions', executionFields.instructions)
	.field('contextSnapshot', executionFields.contextSnapshot)
	.field('startedAt', executionFields.startedAt)
	.field('stoppedAt', executionFields.stoppedAt)
	.field('outcome', executionFields.outcome)
	.field('metadata', executionFields.metadata)
	.build()

const attemptFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	ordinal: entityIdPipe,
	budget: nonnegativeCountPipe,
	consumedAt: timestampPipe,
	recoveryEpisodeId: nullableUuidPipe,
	reworkEpisodeId: nullableUuidPipe,
	grantId: nullableUuidPipe,
}
export const attemptPipe = v.object(attemptFields)
export const attemptSchema = Schema.from('trowelAttempt')
	.pk('id', attemptFields.id, newWorkflowId)
	.field('changeId', attemptFields.changeId)
	.field('operationId', attemptFields.operationId)
	.field('ordinal', attemptFields.ordinal)
	.field('budget', attemptFields.budget)
	.field('consumedAt', attemptFields.consumedAt)
	.field('recoveryEpisodeId', attemptFields.recoveryEpisodeId)
	.field('reworkEpisodeId', attemptFields.reworkEpisodeId)
	.field('grantId', attemptFields.grantId)
	.build()

const failureEpisodeFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	kind: v.in(['recovery', 'rework'] as const),
	used: nonnegativeCountPipe,
	limit: nonnegativeCountPipe,
	open: v.boolean(),
	createdAt: timestampPipe,
	closedAt: nullableStringPipe,
}
export const failureEpisodePipe = v.object(failureEpisodeFields)
export const failureEpisodeSchema = Schema.from('trowelFailureEpisode')
	.pk('id', failureEpisodeFields.id, newWorkflowId)
	.field('changeId', failureEpisodeFields.changeId)
	.field('operationId', failureEpisodeFields.operationId)
	.field('kind', failureEpisodeFields.kind)
	.field('used', failureEpisodeFields.used)
	.field('limit', failureEpisodeFields.limit)
	.field('open', failureEpisodeFields.open)
	.field('createdAt', failureEpisodeFields.createdAt)
	.field('closedAt', failureEpisodeFields.closedAt)
	.build()

const grantFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	episodeId: uuidPipe,
	kind: v.in(['retry', 'redo', 'recovery', 'rework'] as const),
	count: nonnegativeCountPipe,
	grantedBy: v.string(),
	createdAt: timestampPipe,
}
export const grantPipe = v.object(grantFields)
export const grantSchema = Schema.from('trowelGrant')
	.pk('id', grantFields.id, newWorkflowId)
	.field('changeId', grantFields.changeId)
	.field('operationId', grantFields.operationId)
	.field('episodeId', grantFields.episodeId)
	.field('kind', grantFields.kind)
	.field('count', grantFields.count)
	.field('grantedBy', grantFields.grantedBy)
	.field('createdAt', grantFields.createdAt)
	.build()

const candidateFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	revisionId: uuidPipe,
	sourceSha: v.string(),
	baseSha: nullableStringPipe,
	treeSha: v.string(),
	assembledTreeSha: nullableStringPipe,
	createdAt: timestampPipe,
	evidenceRefs: stringArrayPipe,
}
export const candidatePipe = v.object(candidateFields)
export const candidateSchema = Schema.from('trowelCandidate')
	.pk('id', candidateFields.id, newWorkflowId)
	.field('changeId', candidateFields.changeId)
	.field('operationId', candidateFields.operationId)
	.field('revisionId', candidateFields.revisionId)
	.field('sourceSha', candidateFields.sourceSha)
	.field('baseSha', candidateFields.baseSha)
	.field('treeSha', candidateFields.treeSha)
	.field('assembledTreeSha', candidateFields.assembledTreeSha)
	.field('createdAt', candidateFields.createdAt)
	.field('evidenceRefs', candidateFields.evidenceRefs)
	.build()

const gateFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	candidateId: uuidPipe,
	step: v.string(),
	policy: stringArrayPipe,
	status: v.in(['passed', 'failed', 'interrupted', 'empty'] as const),
	commands: v.array(jsonObjectPipe),
	sourceKey: v.string(),
	baseSha: nullableStringPipe,
	inputKey: v.string(),
	createdAt: timestampPipe,
}
export const gatePipe = v.object(gateFields)
export const gateSchema = Schema.from('trowelGate')
	.pk('id', gateFields.id, newWorkflowId)
	.field('changeId', gateFields.changeId)
	.field('candidateId', gateFields.candidateId)
	.field('step', gateFields.step)
	.field('policy', gateFields.policy)
	.field('status', gateFields.status)
	.field('commands', gateFields.commands)
	.field('sourceKey', gateFields.sourceKey)
	.field('baseSha', gateFields.baseSha)
	.field('inputKey', gateFields.inputKey)
	.field('createdAt', gateFields.createdAt)
	.build()

const assessmentFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	candidateId: uuidPipe,
	role: v.in(['audit', 'review', 'classifier', 'revision-plan', 'conflict-resolve', 'environment-repair'] as const),
	report: jsonObjectPipe,
	sourceKey: v.string(),
	createdAt: timestampPipe,
}
export const assessmentPipe = v.object(assessmentFields)
export const assessmentSchema = Schema.from('trowelAssessment')
	.pk('id', assessmentFields.id, newWorkflowId)
	.field('changeId', assessmentFields.changeId)
	.field('operationId', assessmentFields.operationId)
	.field('candidateId', assessmentFields.candidateId)
	.field('role', assessmentFields.role)
	.field('report', assessmentFields.report)
	.field('sourceKey', assessmentFields.sourceKey)
	.field('createdAt', assessmentFields.createdAt)
	.build()

const findingFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: uuidPipe,
	feedbackId: nullableUuidPipe,
	version: v.string(),
	disposition: v.string(),
	verificationRefs: stringArrayPipe,
	createdAt: timestampPipe,
}
export const findingPipe = v.object(findingFields)
export const findingSchema = Schema.from('trowelFinding')
	.pk('id', findingFields.id, newWorkflowId)
	.field('changeId', findingFields.changeId)
	.field('operationId', findingFields.operationId)
	.field('feedbackId', findingFields.feedbackId)
	.field('version', findingFields.version)
	.field('disposition', findingFields.disposition)
	.field('verificationRefs', findingFields.verificationRefs)
	.field('createdAt', findingFields.createdAt)
	.build()

const feedbackFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	providerRepo: v.string(),
	pullRequest: v.string(),
	kind: v.string(),
	externalId: v.string(),
	version: v.string(),
	state: v.string(),
	content: v.string(),
	updatedAt: nullableStringPipe,
	processedAt: nullableStringPipe,
}
export const feedbackPipe = v.object(feedbackFields)
export const feedbackSchema = Schema.from('trowelFeedback')
	.pk('id', feedbackFields.id, newWorkflowId)
	.field('changeId', feedbackFields.changeId)
	.field('providerRepo', feedbackFields.providerRepo)
	.field('pullRequest', feedbackFields.pullRequest)
	.field('kind', feedbackFields.kind)
	.field('externalId', feedbackFields.externalId)
	.field('version', feedbackFields.version)
	.field('state', feedbackFields.state)
	.field('content', feedbackFields.content)
	.field('updatedAt', feedbackFields.updatedAt)
	.field('processedAt', feedbackFields.processedAt)
	.build()

const replyFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	findingId: uuidPipe,
	providerRepo: v.string(),
	pullRequest: v.string(),
	externalId: v.string(),
	contentDigest: v.string(),
	createdAt: timestampPipe,
}
export const replyPipe = v.object(replyFields)
export const replySchema = Schema.from('trowelReply')
	.pk('id', replyFields.id, newWorkflowId)
	.field('changeId', replyFields.changeId)
	.field('findingId', replyFields.findingId)
	.field('providerRepo', replyFields.providerRepo)
	.field('pullRequest', replyFields.pullRequest)
	.field('externalId', replyFields.externalId)
	.field('contentDigest', replyFields.contentDigest)
	.field('createdAt', replyFields.createdAt)
	.build()

const pullRequestFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	sliceId: nullableStringPipe,
	providerRepo: v.string(),
	number: v.string(),
	sourceBranch: v.string(),
	destinationBranch: v.string(),
	draft: v.boolean(),
	state: v.string(),
	observedHead: nullableStringPipe,
	observedBase: nullableStringPipe,
	updatedAt: nullableStringPipe,
}
export const pullRequestPipe = v.object(pullRequestFields)
export const pullRequestSchema = Schema.from('trowelPullRequest')
	.pk('id', pullRequestFields.id, newWorkflowId)
	.field('changeId', pullRequestFields.changeId)
	.field('sliceId', pullRequestFields.sliceId)
	.field('providerRepo', pullRequestFields.providerRepo)
	.field('number', pullRequestFields.number)
	.field('sourceBranch', pullRequestFields.sourceBranch)
	.field('destinationBranch', pullRequestFields.destinationBranch)
	.field('draft', pullRequestFields.draft)
	.field('state', pullRequestFields.state)
	.field('observedHead', pullRequestFields.observedHead)
	.field('observedBase', pullRequestFields.observedBase)
	.field('updatedAt', pullRequestFields.updatedAt)
	.build()

const receiptFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	operationId: nullableUuidPipe,
	kind: v.string(),
	sourceId: nullableStringPipe,
	baseId: nullableStringPipe,
	payload: jsonObjectPipe,
	createdAt: timestampPipe,
}
export const receiptPipe = v.object(receiptFields)
export const receiptSchema = Schema.from('trowelReceipt')
	.pk('id', receiptFields.id, newWorkflowId)
	.field('changeId', receiptFields.changeId)
	.field('operationId', receiptFields.operationId)
	.field('kind', receiptFields.kind)
	.field('sourceId', receiptFields.sourceId)
	.field('baseId', receiptFields.baseId)
	.field('payload', receiptFields.payload)
	.field('createdAt', receiptFields.createdAt)
	.build()

const decisionFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	kind: v.string(),
	checkpointId: uuidPipe,
	digest: v.string(),
	disposition: v.string(),
	decidedBy: v.string(),
	createdAt: timestampPipe,
}
export const decisionPipe = v.object(decisionFields)
export const decisionSchema = Schema.from('trowelDecision')
	.pk('id', decisionFields.id, newWorkflowId)
	.field('changeId', decisionFields.changeId)
	.field('kind', decisionFields.kind)
	.field('checkpointId', decisionFields.checkpointId)
	.field('digest', decisionFields.digest)
	.field('disposition', decisionFields.disposition)
	.field('decidedBy', decisionFields.decidedBy)
	.field('createdAt', decisionFields.createdAt)
	.build()

const shippingRequestFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	revisionId: uuidPipe,
	scope: jsonObjectPipe,
	state: v.in(['active', 'waiting', 'cancelling', 'cancelled', 'complete', 'suspended'] as const),
	createdAt: timestampPipe,
	updatedAt: timestampPipe,
}
export const shippingRequestPipe = v.object(shippingRequestFields)
export const shippingRequestSchema = Schema.from('trowelShippingRequest')
	.pk('id', shippingRequestFields.id, newWorkflowId)
	.field('changeId', shippingRequestFields.changeId)
	.field('revisionId', shippingRequestFields.revisionId)
	.field('scope', shippingRequestFields.scope)
	.field('state', shippingRequestFields.state)
	.field('createdAt', shippingRequestFields.createdAt)
	.field('updatedAt', shippingRequestFields.updatedAt)
	.build()

const outputChunkFields = {
	id: uuidPipe,
	changeId: entityIdPipe,
	executionId: uuidPipe,
	stream: v.in(['stdout', 'stderr', 'system'] as const),
	sequence: entityIdPipe,
	payload: v
		.string()
		.pipe(
			v.custom(
				(value) => typeof value === 'string' && Buffer.byteLength(value, 'utf8') <= maximumOutputChunkBytes,
				'exceeds maximum encoded chunk size',
			),
		),
	encodedBytes: v.number().pipe(v.int()).pipe(v.gte(0)).pipe(v.lte(maximumOutputChunkBytes)),
	createdAt: timestampPipe,
}
export const outputChunkPipe = v
	.object(outputChunkFields)
	.pipe(
		v.custom(
			(value) =>
				typeof value.payload === 'string' && value.encodedBytes === Buffer.byteLength(value.payload, 'utf8'),
			'encoded byte count must match the UTF-8 payload length',
		),
	)
export const outputChunkSchema = Schema.from('trowelOutputChunk')
	.pk('id', outputChunkFields.id, newWorkflowId)
	.field('changeId', outputChunkFields.changeId)
	.field('executionId', outputChunkFields.executionId)
	.field('stream', outputChunkFields.stream)
	.field('sequence', outputChunkFields.sequence)
	.field('payload', outputChunkFields.payload)
	.field('encodedBytes', outputChunkFields.encodedBytes)
	.field('createdAt', outputChunkFields.createdAt)
	.build()

export type StoreRecord = SchemaOutput<typeof storeSchema>
export type ChangeRecord = SchemaOutput<typeof changeSchema>
export type SliceRecord = SchemaOutput<typeof sliceSchema>
export type LaneRecord = SchemaOutput<typeof laneSchema>
export type GrillRecord = SchemaOutput<typeof grillSchema>
export type RevisionRecord = SchemaOutput<typeof revisionSchema>
export type ProposalRecord = SchemaOutput<typeof proposalSchema>
export type OperationRecord = SchemaOutput<typeof operationSchema>
export type ResourceRecord = SchemaOutput<typeof resourceSchema>
export type ExecutionRecord = SchemaOutput<typeof executionSchema>
export type AttemptRecord = SchemaOutput<typeof attemptSchema>
export type FailureEpisodeRecord = SchemaOutput<typeof failureEpisodeSchema>
export type GrantRecord = SchemaOutput<typeof grantSchema>
export type CandidateRecord = SchemaOutput<typeof candidateSchema>
export type GateRecord = SchemaOutput<typeof gateSchema>
export type AssessmentRecord = SchemaOutput<typeof assessmentSchema>
export type FindingRecord = SchemaOutput<typeof findingSchema>
export type FeedbackRecord = SchemaOutput<typeof feedbackSchema>
export type ReplyRecord = SchemaOutput<typeof replySchema>
export type PullRequestRecord = SchemaOutput<typeof pullRequestSchema>
export type ReceiptRecord = SchemaOutput<typeof receiptSchema>
export type DecisionRecord = SchemaOutput<typeof decisionSchema>
export type ShippingRequestRecord = SchemaOutput<typeof shippingRequestSchema>
export type OutputChunkRecord = SchemaOutput<typeof outputChunkSchema>

export const storageSchemas = [
	storeSchema,
	changeSchema,
	sliceSchema,
	laneSchema,
	grillSchema,
	revisionSchema,
	proposalSchema,
	operationSchema,
	resourceSchema,
	executionSchema,
	attemptSchema,
	failureEpisodeSchema,
	grantSchema,
	candidateSchema,
	gateSchema,
	assessmentSchema,
	findingSchema,
	feedbackSchema,
	replySchema,
	pullRequestSchema,
	receiptSchema,
	decisionSchema,
	shippingRequestSchema,
	outputChunkSchema,
] as const

export type StorageSchema = (typeof storageSchemas)[number]
export type StoredRecord<S extends StorageSchema> = SchemaOutput<S>
export type RecordFor<Name extends StorageSchema['name']> = StoredRecord<
	Extract<StorageSchema, { readonly name: Name }>
>

export type ImmutableSchema =
	| typeof revisionSchema
	| typeof proposalSchema
	| typeof executionSchema
	| typeof attemptSchema
	| typeof grantSchema
	| typeof candidateSchema
	| typeof gateSchema
	| typeof assessmentSchema
	| typeof feedbackSchema
	| typeof replySchema
	| typeof receiptSchema
	| typeof decisionSchema
	| typeof outputChunkSchema

export type ProjectionSchema =
	| typeof changeSchema
	| typeof sliceSchema
	| typeof laneSchema
	| typeof grillSchema
	| typeof pullRequestSchema
	| typeof operationSchema
	| typeof resourceSchema
	| typeof failureEpisodeSchema
	| typeof findingSchema
	| typeof shippingRequestSchema

const compiledReadPipes = new Map<StorageSchema, ReturnType<typeof v.compile>>()
const compiledObservationPipes = new Map<StorageSchema, Map<string, ReturnType<typeof v.compile>>>()

function storedRecordPipe(schema: StorageSchema) {
	const fields = Object.fromEntries(Object.entries(schema.fields).map(([name, field]) => [name, field.pipe]))
	return v.merge(
		v.record(v.in(Object.keys(schema.fields)), v.any()),
		schema === outputChunkSchema ? outputChunkPipe : v.object(fields),
	)
}

function expectedObservationPipe(schema: StorageSchema, keys: string[]) {
	const fields = Object.fromEntries(
		Object.entries(schema.fields)
			.filter(([name]) => keys.includes(name))
			.map(([name, field]) => [name, v.optional(field.pipe).pipe(v.ne(undefined))]),
	)
	const selected = v.object(fields)
	return v.merge(v.record(v.in(Object.keys(schema.fields)), v.any()), selected)
}

export function validateExpectedObservations<S extends StorageSchema>(
	schema: S,
	value: unknown,
	id: string,
): Partial<StoredRecord<S>> {
	const record = value as Record<string, unknown>
	const keys = [...new Set([...Object.keys(record), schema.pkField.name])]
	if (!keys.some((key) => key !== schema.pkField.name))
		throw new Error(
			`Invalid expected '${schema.name}' observations: at least one non-key current field is required.`,
		)
	let byKeys = compiledObservationPipes.get(schema)
	if (!byKeys) compiledObservationPipes.set(schema, (byKeys = new Map()))
	const cacheKey = JSON.stringify(keys)
	let pipe = byKeys.get(cacheKey)
	if (!pipe) byKeys.set(cacheKey, (pipe = v.compile(expectedObservationPipe(schema, keys), { allErrors: true })))
	const candidate = {
		...record,
		[schema.pkField.name]: schema.pkField.name in record ? record[schema.pkField.name] : id,
	}
	const result = pipe(candidate)
	if (result instanceof PipeError)
		throw new Error(
			`Invalid expected '${schema.name}' observations: ${result.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
		)
	return candidate as unknown as Partial<StoredRecord<S>>
}
export type WorkflowRecord =
	| StoreRecord
	| ChangeRecord
	| SliceRecord
	| LaneRecord
	| GrillRecord
	| RevisionRecord
	| ProposalRecord
	| OperationRecord
	| ResourceRecord
	| ExecutionRecord
	| AttemptRecord
	| FailureEpisodeRecord
	| GrantRecord
	| CandidateRecord
	| GateRecord
	| AssessmentRecord
	| FindingRecord
	| FeedbackRecord
	| ReplyRecord
	| PullRequestRecord
	| ReceiptRecord
	| DecisionRecord
	| ShippingRequestRecord
	| OutputChunkRecord

export function validateStoredRecord<S extends StorageSchema>(schema: S, value: unknown): StoredRecord<S> {
	let pipe = compiledReadPipes.get(schema)
	if (!pipe) {
		pipe = v.compile(storedRecordPipe(schema), { allErrors: true })
		compiledReadPipes.set(schema, pipe)
	}
	const result = pipe(value)
	if (result instanceof PipeError)
		throw new Error(
			`Invalid persisted '${schema.name}' record: ${result.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
		)
	return result as StoredRecord<S>
}

if (import.meta.vitest) {
	const { describe, test, expect, expectTypeOf } = import.meta.vitest

	describe('Equipped workflow schemas', () => {
		test('declares one complete family schema for each runtime record family', () => {
			expect(storageSchemas.map((schema) => schema.name)).toEqual([
				'trowelStore',
				'trowelChange',
				'trowelSlice',
				'trowelLane',
				'trowelGrill',
				'trowelRevision',
				'trowelProposal',
				'trowelOperation',
				'trowelResource',
				'trowelExecution',
				'trowelAttempt',
				'trowelFailureEpisode',
				'trowelGrant',
				'trowelCandidate',
				'trowelGate',
				'trowelAssessment',
				'trowelFinding',
				'trowelFeedback',
				'trowelReply',
				'trowelPullRequest',
				'trowelReceipt',
				'trowelDecision',
				'trowelShippingRequest',
				'trowelOutputChunk',
			])
		})

		test('rejects malformed persisted workflow records through their source schema', () => {
			expect(
				validateStoredRecord(storeSchema, {
					id: 'singleton',
					formatVersion: storageFormatVersion,
					projectRoot: '/p',
					projectId: 'p',
					nextEntityId: '1',
					nextLaneId: '1',
					createdAt: '2026-11-24T00:00:00.000Z',
				}),
			).toMatchObject({ nextEntityId: '1' })
			expect(() =>
				validateStoredRecord(storeSchema, {
					id: 'singleton',
					formatVersion: storageFormatVersion,
					projectRoot: '/p',
					projectId: 'p',
					nextEntityId: '01',
					nextLaneId: '1',
					createdAt: '2026-11-24T00:00:00.000Z',
				}),
			).toThrow(/Invalid persisted 'trowelStore'/)
			const schemaKeys = Object.keys(changeSchema.fields)
			const unknownRecordPipe = v.merge(v.record(v.in(schemaKeys), v.any()), changePipe)
			expect(
				v.compile(unknownRecordPipe, { allErrors: true })({
					id: '1',
					title: 'Change',
					body: '',
					targetBranch: 'main',
					changeBranch: null,
					createdAt: '2026-11-24T00:00:00.000Z',
					closedAt: null,
					activeRevisionId: null,
					materialization: {},
					invented: undefined,
				}),
			).toBeInstanceOf(PipeError)
		})

		test('infers JSON-record types for downstream repositories', () => {
			expectTypeOf<StoreRecord['nextEntityId']>().toEqualTypeOf<string>()
			expectTypeOf<OperationRecord['desiredControl']>().toEqualTypeOf<'running' | 'stopping' | 'stopped'>()
			expectTypeOf<OutputChunkRecord['encodedBytes']>().toEqualTypeOf<number>()
		})

		test('zero-valued budgets validate but entity identifiers remain positive and opaque IDs remain UUIDs', () => {
			const episode = {
				id: '10000000-0000-4000-8000-000000000041',
				changeId: '1',
				operationId: '10000000-0000-4000-8000-000000000042',
				kind: 'recovery',
				used: '0',
				limit: '0',
				open: true,
				createdAt: '2026-11-24T00:00:00.000Z',
				closedAt: null,
			}
			expect(validateStoredRecord(failureEpisodeSchema, episode)).toEqual(episode)
			expect(() => validateStoredRecord(failureEpisodeSchema, { ...episode, changeId: '0' })).toThrow(
				/Invalid persisted/,
			)
			expect(() => validateStoredRecord(failureEpisodeSchema, { ...episode, id: 'episode' })).toThrow(
				/Invalid persisted/,
			)
		})

		test('rejects output payloads larger than the encoded chunk bound', () => {
			const payload = 'a'.repeat(maximumOutputChunkBytes + 1)
			expect(() =>
				validateStoredRecord(outputChunkSchema, {
					id: 'chunk',
					changeId: '1',
					executionId: 'e',
					stream: 'stdout',
					sequence: '1',
					payload,
					encodedBytes: Buffer.byteLength(payload),
					createdAt: '2026-11-24T00:00:00.000Z',
				}),
			).toThrow(/maximum encoded chunk size/)
		})
	})
}
