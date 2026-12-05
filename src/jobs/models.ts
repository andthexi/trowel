import { randomUUID } from 'node:crypto'
import { isAbsolute, join, resolve } from 'node:path'

import { Schema, type SchemaOutput } from 'equipped/orm'
import { PipeError, v, type Pipe, type PipeOutput } from 'valleyed'

import { jobsError } from './errors.ts'

export const jobsFormatVersion = 1
export const jobsDefinitionVersion = 1
export const jobsOperationVersion = 1
export const maximumJobNameLength = 63
export const maximumNamespaceLength = 63
export const maximumCommandLength = 32_768
export const maximumWorkingDirectoryLength = 4_096
export const maximumEnvironmentEntries = 256
export const maximumEnvironmentNameLength = 255
export const maximumEnvironmentValueLength = 32_768
export const maximumSecretFiles = 64

const safeNonNegativeIntegerPipe = v
	.number()
	.pipe(v.int())
	.pipe(v.gte(0))
	.pipe(v.custom((value) => Number.isSafeInteger(value), 'must be a safe non-negative integer'))
const safePositiveIntegerPipe = v
	.number()
	.pipe(v.int())
	.pipe(v.gte(1))
	.pipe(v.custom((value) => Number.isSafeInteger(value), 'must be a safe positive integer'))
const exactSafeVersionPipe = (version: number): Pipe<number, number> => safePositiveIntegerPipe.pipe(v.is(version))

const uuidV4Pipe = v
	.string()
	.pipe(
		v.custom(
			(value) => /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(value),
			'must be a canonical lowercase UUIDv4',
		),
	)
export const jobsRequestIdPipe = uuidV4Pipe
const timestampPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/.test(value) && Number.isFinite(Date.parse(value)),
			'must be an ISO UTC timestamp',
		),
	)
const namePattern = /^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$/
export const namespacePipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && value.length <= maximumNamespaceLength && namePattern.test(value),
			`must be 1–${maximumNamespaceLength} lowercase letters, digits, or hyphen-separated words starting with a letter`,
		),
	)
export const jobNamePipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && value.length <= maximumJobNameLength && namePattern.test(value),
			`must be 1–${maximumJobNameLength} lowercase letters, digits, or hyphen-separated words starting with a letter`,
		),
	)
const absoluteLiteralPathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && value.length <= maximumWorkingDirectoryLength && !value.includes('\0') && isAbsolute(value),
			'must be a bounded absolute path without NUL',
		),
	)
const commandPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && value.length <= maximumCommandLength && value.trim().length > 0 && !value.includes('\0'),
			`must be a non-empty, NUL-free command of at most ${maximumCommandLength} characters`,
		),
	)
const environmentNamePipe = v
	.string()
	.pipe(v.custom((value) => value !== '__proto__', 'must not use the reserved environment name __proto__'))
	.pipe(
		v.custom(
			(value) => value.length <= maximumEnvironmentNameLength && /^[A-Za-z_][A-Za-z0-9_]*$/.test(value),
			`must be a valid environment name of at most ${maximumEnvironmentNameLength} characters`,
		),
	)
const environmentValuePipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length <= maximumEnvironmentValueLength && !value.includes('\0'),
			`must be a NUL-free string of at most ${maximumEnvironmentValueLength} characters`,
		),
	)
const environmentPipe: Pipe<Record<string, string>, Record<string, string>> = v.record(environmentNamePipe, environmentValuePipe)
const secretPathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && value.length <= maximumWorkingDirectoryLength && !value.includes('\0') && isAbsolute(value),
			'must be a bounded absolute path without NUL',
		),
	)
const secretFilesPipe = v
	.array(secretPathPipe)
	.pipe(v.custom((value) => value.length <= maximumSecretFiles, `must contain at most ${maximumSecretFiles} paths`))

export const jobDefinitionPipe = v.object({
	name: jobNamePipe,
	command: commandPipe,
	cwd: absoluteLiteralPathPipe,
	env: environmentPipe.pipe(
		v.custom(
			(value) => Object.keys(value).length <= maximumEnvironmentEntries,
			`must contain at most ${maximumEnvironmentEntries} variables`,
		),
	),
	secretFiles: secretFilesPipe,
})
export type JobDefinition = PipeOutput<typeof jobDefinitionPipe>

const markerFields = {
	id: v.string().pipe(v.custom((value) => value === 'singleton', 'must be singleton')),
	formatVersion: exactSafeVersionPipe(jobsFormatVersion),
	storeId: uuidV4Pipe,
	stateFile: absoluteLiteralPathPipe,
	createdAt: timestampPipe,
}
export const jobsStorePipe = v.object(markerFields)
export const jobsStoreSchema = Schema.from('trowelJobsStore')
	.pk('id', v.string().pipe(v.custom((value) => value === 'singleton', 'must be singleton')), () => 'singleton')
	.field('formatVersion', markerFields.formatVersion)
	.field('storeId', markerFields.storeId)
	.field('stateFile', markerFields.stateFile)
	.field('createdAt', markerFields.createdAt)
	.build()

const jobFields = {
	id: uuidV4Pipe,
	storeId: uuidV4Pipe,
	namespace: namespacePipe,
	name: jobNamePipe,
	command: commandPipe,
	cwd: absoluteLiteralPathPipe,
	env: environmentPipe.pipe(
		v.custom(
			(value) => Object.keys(value).length <= maximumEnvironmentEntries,
			`must contain at most ${maximumEnvironmentEntries} variables`,
		),
	),
	secretFiles: secretFilesPipe,
	createdAt: timestampPipe,
	definitionVersion: safePositiveIntegerPipe,
	generation: safeNonNegativeIntegerPipe,
	eligible: v.boolean(),
	currentInvocationId: v.nullable(uuidV4Pipe),
	currentBootId: v.nullable(uuidV4Pipe),
}
export const jobPipe = v.object(jobFields)
export const jobSchema = Schema.from('trowelJob')
	.pk('id', jobFields.id, () => randomUUID())
	.field('storeId', jobFields.storeId)
	.field('namespace', jobFields.namespace)
	.field('name', jobFields.name)
	.field('command', jobFields.command)
	.field('cwd', jobFields.cwd)
	.field('env', jobFields.env)
	.field('secretFiles', jobFields.secretFiles)
	.field('createdAt', jobFields.createdAt)
	.field('definitionVersion', jobFields.definitionVersion)
	.field('generation', jobFields.generation)
	.field('eligible', jobFields.eligible)
	.field('currentInvocationId', jobFields.currentInvocationId)
	.field('currentBootId', jobFields.currentBootId)
	.build()

const jobDefinitionTombstoneFields = {
	jobId: uuidV4Pipe,
	storeId: uuidV4Pipe,
	namespace: namespacePipe,
	name: jobNamePipe,
	deletedByRequestId: uuidV4Pipe,
}
export const jobDefinitionTombstonePipe = v.object(jobDefinitionTombstoneFields)
export const jobDefinitionTombstoneSchema = Schema.from('trowelJobDefinitionTombstone')
	.pk('jobId', jobDefinitionTombstoneFields.jobId, () => randomUUID())
	.field('storeId', jobDefinitionTombstoneFields.storeId)
	.field('namespace', jobDefinitionTombstoneFields.namespace)
	.field('name', jobDefinitionTombstoneFields.name)
	.field('deletedByRequestId', jobDefinitionTombstoneFields.deletedByRequestId)
	.build()

const strictJobDefinitionPipe = v.merge(
	v.record(v.in(['name', 'command', 'cwd', 'env', 'secretFiles'] as const), v.any()),
	jobDefinitionPipe,
)
const expectedDefinitionVersionPipe = safePositiveIntegerPipe
const expectedGenerationPipe = safeNonNegativeIntegerPipe
const expectedObservationFields = {
	expectedDefinitionVersion: expectedDefinitionVersionPipe,
	expectedGeneration: expectedGenerationPipe,
}
const targetFields = {
	jobId: uuidV4Pipe,
	...expectedObservationFields,
}

const definitionFinalizationProofKeys = [
	'version',
	'storeId',
	'requestId',
	'jobId',
	'namespace',
	'jobReference',
	'operationKind',
	'expectedDefinitionVersion',
	'expectedGeneration',
	'ownership',
	'serviceState',
	'cgroupState',
	'competingMutation',
	'observedDefinition',
] as const
const definitionFinalizationProofFields = {
	version: exactSafeVersionPipe(jobsOperationVersion),
	storeId: uuidV4Pipe,
	requestId: uuidV4Pipe,
	jobId: uuidV4Pipe,
	namespace: namespacePipe,
	jobReference: v
		.string()
		.pipe(v.custom((value) => value.length > 0 && !value.includes('\0'), 'must be a non-empty literal job reference')),
	...expectedObservationFields,
	ownership: v.is('verified-owned' as const),
	serviceState: v.is('inactive' as const),
	cgroupState: v.is('empty' as const),
	competingMutation: v.is(false as const),
}
const definitionFinalizationProofKeysPipe = v.record(v.in(definitionFinalizationProofKeys), v.any())
const editDefinitionFinalizationProofPipe = v.merge(
	definitionFinalizationProofKeysPipe,
	v.object({ ...definitionFinalizationProofFields, operationKind: v.is('edit' as const), observedDefinition: strictJobDefinitionPipe }),
)
const deleteDefinitionFinalizationProofPipe = v.merge(
	definitionFinalizationProofKeysPipe,
	v.object({ ...definitionFinalizationProofFields, operationKind: v.is('delete' as const), observedDefinition: v.is(null) }),
)
const definitionFinalizationProofPipe = v.discriminate((value) => value?.operationKind, {
	edit: editDefinitionFinalizationProofPipe,
	delete: deleteDefinitionFinalizationProofPipe,
})
const compiledDefinitionFinalizationProofPipe = v.compile(definitionFinalizationProofPipe, { allErrors: true })
const compiledEditDefinitionFinalizationProofPipe = v.compile(editDefinitionFinalizationProofPipe, { allErrors: true })
const compiledDeleteDefinitionFinalizationProofPipe = v.compile(deleteDefinitionFinalizationProofPipe, { allErrors: true })
export type JobDefinitionEditFinalizationProof = PipeOutput<typeof editDefinitionFinalizationProofPipe>
export type JobDefinitionDeletionFinalizationProof = PipeOutput<typeof deleteDefinitionFinalizationProofPipe>
export type JobDefinitionFinalizationProof = Record<string, unknown>

const createPayloadPipe = v.merge(
	v.record(v.in(['version', 'kind', 'namespace', 'definition'] as const), v.any()),
	v.object({
		version: exactSafeVersionPipe(jobsOperationVersion),
		kind: v.is('create' as const),
		namespace: namespacePipe,
		definition: strictJobDefinitionPipe,
	}),
)
const editPayloadPipe = v.merge(
	v.record(v.in(['version', 'kind', 'jobId', 'expectedDefinitionVersion', 'expectedGeneration', 'definition'] as const), v.any()),
	v.object({
		version: exactSafeVersionPipe(jobsOperationVersion),
		kind: v.is('edit' as const),
		...targetFields,
		definition: strictJobDefinitionPipe,
	}),
)
const deletePayloadPipe = v.merge(
	v.record(v.in(['version', 'kind', 'jobId', 'expectedDefinitionVersion', 'expectedGeneration'] as const), v.any()),
	v.object({ version: exactSafeVersionPipe(jobsOperationVersion), kind: v.is('delete' as const), ...targetFields }),
)
const startPayloadPipe = v.merge(
	v.record(v.in(['version', 'kind', 'jobId', 'expectedDefinitionVersion', 'expectedGeneration'] as const), v.any()),
	v.object({ version: exactSafeVersionPipe(jobsOperationVersion), kind: v.is('start' as const), ...targetFields }),
)
const stopPayloadPipe = v.merge(
	v.record(v.in(['version', 'kind', 'jobId', 'expectedDefinitionVersion', 'expectedGeneration'] as const), v.any()),
	v.object({ version: exactSafeVersionPipe(jobsOperationVersion), kind: v.is('stop' as const), ...targetFields }),
)
const jsonNumberPipe = v.number().pipe(v.custom((value) => Number.isFinite(value), 'must be a finite JSON number'))
export type JobsJsonValue = string | number | boolean | null | JobsJsonValue[] | { [key: string]: JobsJsonValue }
const jsonValuePipe: Pipe<unknown, JobsJsonValue> = v.lazy(() => jsonValueBranches)
const jsonValueBranches = v.discriminate((value) => (value === null ? 'null' : Array.isArray(value) ? 'array' : typeof value), {
	string: v.string(),
	number: jsonNumberPipe,
	boolean: v.boolean(),
	null: v.null(),
	array: v.array(jsonValuePipe),
	object: v.record(v.string(), jsonValuePipe),
})
const stopPhysicalFields = {
	unitFile: absoluteLiteralPathPipe.pipe(v.custom((value) => resolve(value) === value, 'must be a canonical absolute path')),
	specFile: absoluteLiteralPathPipe.pipe(v.custom((value) => resolve(value) === value, 'must be a canonical absolute path')),
	unitDigest: v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest')),
	specDigest: v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest')),
	unitDevice: safeNonNegativeIntegerPipe,
	unitInode: safePositiveIntegerPipe,
	specDevice: safeNonNegativeIntegerPipe,
	specInode: safePositiveIntegerPipe,
}
const stopPhysicalPipe = v.merge(v.record(v.in(Object.keys(stopPhysicalFields)), v.any()), v.object(stopPhysicalFields))
const stopCommandResponsePipe = v.merge(
	v.record(v.in(['exitCode'] as const), v.any()),
	v.object({ exitCode: safeNonNegativeIntegerPipe.pipe(v.lte(255)) }),
)
const stopCommandControlFields = {
	result: v.is('stop-command-control' as const),
	requestId: jobsRequestIdPipe,
	attemptId: jobsRequestIdPipe,
	storeId: uuidV4Pipe,
	jobId: uuidV4Pipe,
	stateFile: absoluteLiteralPathPipe,
	definitionVersion: safePositiveIntegerPipe,
	generation: safePositiveIntegerPipe,
	physical: stopPhysicalPipe,
}
const stopCommandControlPipe = v.discriminate((value) => value?.status, {
	started: v.merge(
		v.record(v.in([...Object.keys(stopCommandControlFields), 'status']), v.any()),
		v.object({ ...stopCommandControlFields, status: v.is('started' as const) }),
	),
	unknown: v.merge(
		v.record(v.in([...Object.keys(stopCommandControlFields), 'status']), v.any()),
		v.object({ ...stopCommandControlFields, status: v.is('unknown' as const) }),
	),
	responded: v.merge(
		v.record(v.in([...Object.keys(stopCommandControlFields), 'status', 'response']), v.any()),
		v.object({ ...stopCommandControlFields, status: v.is('responded' as const), response: stopCommandResponsePipe }),
	),
})
const compiledStopCommandControlPipe = v.compile(stopCommandControlPipe, { allErrors: true })
const compiledStopCommandResponsePipe = v.compile(stopCommandResponsePipe, { allErrors: true })
export type StopCommandControl = PipeOutput<typeof stopCommandControlPipe>
export type StopPhysicalBinding = PipeOutput<typeof stopPhysicalPipe>
export function readStopCommandControl(value: unknown): StopCommandControl | null {
	const result = compiledStopCommandControlPipe(value)
	return result instanceof PipeError ? null : structuredClone(result)
}
export function validateStopCommandResponse(value: unknown): PipeOutput<typeof stopCommandResponsePipe> {
	const result = compiledStopCommandResponsePipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid USER Stop command response.')
	return structuredClone(result)
}
const operationOutcomePipe = v
	.record(v.string(), jsonValuePipe)
	.pipe(
		v.custom(
			(value) =>
				(value.result !== 'stop-command-control' || readStopCommandControl(value) !== null) &&
				(value.result !== 'create-finalized' || readFinalizedCreateReceipt(value) !== null),
			'must contain strict Stop command control metadata',
		),
	)
export const operationPayloadPipe = v.discriminate((value) => value?.kind, {
	create: createPayloadPipe,
	edit: editPayloadPipe,
	delete: deletePayloadPipe,
	start: startPayloadPipe,
	stop: stopPayloadPipe,
})
const compiledOperationPayloadPipe = v.compile(operationPayloadPipe, { allErrors: true })
const compiledEditPayloadPipe = v.compile(editPayloadPipe, { allErrors: true })
const compiledCreatePayloadPipe = v.compile(createPayloadPipe, { allErrors: true })
export type OperationPayload = PipeOutput<typeof operationPayloadPipe>
export type OperationKind = OperationPayload['kind']

const operationFields = {
	requestId: uuidV4Pipe,
	storeId: uuidV4Pipe,
	version: exactSafeVersionPipe(jobsOperationVersion),
	payload: operationPayloadPipe,
	jobId: v.nullable(uuidV4Pipe),
	generation: v.nullable(safeNonNegativeIntegerPipe),
	state: v.in(['pending', 'completed', 'uncertain'] as const),
	outcome: v.nullable(operationOutcomePipe),
	createdAt: timestampPipe,
	updatedAt: timestampPipe,
}
export const jobOperationPipe = v.object(operationFields)
export const jobOperationSchema = Schema.from('trowelJobOperation')
	.pk('requestId', operationFields.requestId, () => randomUUID())
	.field('storeId', operationFields.storeId)
	.field('version', operationFields.version)
	.field('payload', operationFields.payload)
	.field('jobId', operationFields.jobId)
	.field('generation', operationFields.generation)
	.field('state', operationFields.state)
	.field('outcome', operationFields.outcome)
	.field('createdAt', operationFields.createdAt)
	.field('updatedAt', operationFields.updatedAt)
	.build()

const compiledOperationOutcomePipe = v.compile(operationOutcomePipe, { allErrors: true })
const operationTransitionPipe = v.merge(
	v.record(v.in(Object.keys(operationFields)), v.any()),
	v.object({ ...operationFields, state: v.in(['completed', 'uncertain'] as const), outcome: operationOutcomePipe }),
)
const compiledOperationTransitionPipe = v.compile(operationTransitionPipe, { allErrors: true })
const schemas = [jobsStoreSchema, jobSchema, jobOperationSchema, jobDefinitionTombstoneSchema] as const
export type JobsSchema = (typeof schemas)[number]
export type JobsRecord<S extends JobsSchema> = SchemaOutput<S>
export type JobsStoreRecord = JobsRecord<typeof jobsStoreSchema>
export type JobRecord = JobsRecord<typeof jobSchema>
export type JobOperationRecord = JobsRecord<typeof jobOperationSchema>
export type JobDefinitionTombstoneRecord = JobsRecord<typeof jobDefinitionTombstoneSchema>
export const jobsSchemas: readonly JobsSchema[] = schemas

const createEffectClaimPhases = ['claimed', 'publishing', 'published', 'reloading', 'reloaded'] as const

const createArtifactDigestPipe = v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest'))
const createArtifactPathPipe = absoluteLiteralPathPipe.pipe(
	v.custom((value) => resolve(value) === value, 'must be a canonical absolute path'),
)
export const jobUnitPathPipe = absoluteLiteralPathPipe.pipe(
	v.custom(
		(value) =>
			Buffer.byteLength(value, 'utf8') <= maximumWorkingDirectoryLength &&
			!/[\p{Cc}\p{Zl}\p{Zp}]/u.test(value.replaceAll('	', '')) &&
			Buffer.from(value, 'utf8').toString('utf8') === value,
		'must be a bounded absolute path without unsupported control or line-separator characters',
	),
)
const nodeExecutablePipe = jobUnitPathPipe.pipe(
	v.custom(
		(value) =>
			!Array.from(value, (character) => character.charCodeAt(0)).some((code) => code < 32 || code === 127) && !/["'\\]/u.test(value),
		'must not contain control characters, quotes, backslashes, or DEL unsupported in systemd executable paths',
	),
)
export const jobUnitRuntimePipe = v.merge(
	v.record(v.in(['nodeExecutable', 'tsxLoader', 'internalMain'] as const), v.any()),
	v.object({
		nodeExecutable: nodeExecutablePipe,
		tsxLoader: jobUnitPathPipe,
		internalMain: jobUnitPathPipe,
	}),
)
const artifactIntentFields = {
	artifact: v.in(['spec', 'unit'] as const),
	stateFile: absoluteLiteralPathPipe,
	storeId: uuidV4Pipe,
	jobId: uuidV4Pipe,
	requestId: uuidV4Pipe,
	claimId: uuidV4Pipe,
	payloadDigest: createArtifactDigestPipe,
	root: createArtifactPathPipe,
	finalFile: createArtifactPathPipe,
	stageFile: createArtifactPathPipe,
	stageId: uuidV4Pipe,
	sha256: createArtifactDigestPipe,
	size: safePositiveIntegerPipe.pipe(v.lte(16 * 1024 * 1024)),
	device: safeNonNegativeIntegerPipe,
	inode: safePositiveIntegerPipe,
	runtime: jobUnitRuntimePipe,
}
const createArtifactIntentPipe = v.merge(v.record(v.in(Object.keys(artifactIntentFields)), v.any()), v.object(artifactIntentFields)).pipe(
	v.custom((value) => {
		const name = value.artifact === 'spec' ? `create-${value.jobId}-${value.requestId}.json` : `trowel-job-${value.jobId}.service`
		return (
			value.root !== '/' &&
			value.finalFile === join(value.root, name) &&
			value.stageFile === join(value.root, `.${name}.stage.${value.stageId}`)
		)
	}, 'must bind the canonical final and UUID-suffixed staging paths to the artifact root'),
)
const artifactReceiptFields = {
	finalFile: createArtifactPathPipe,
	sha256: createArtifactDigestPipe,
	size: safePositiveIntegerPipe.pipe(v.lte(16 * 1024 * 1024)),
	device: safeNonNegativeIntegerPipe,
	inode: safePositiveIntegerPipe,
}
const createArtifactReceiptPipe = v.merge(v.record(v.in(Object.keys(artifactReceiptFields)), v.any()), v.object(artifactReceiptFields))
const createArtifactEntryPipe = v.or([
	v.merge(v.record(v.in(['intent'] as const), v.any()), v.object({ intent: createArtifactIntentPipe })),
	v.merge(
		v.record(v.in(['intent', 'receipt'] as const), v.any()),
		v.object({ intent: createArtifactIntentPipe, receipt: createArtifactReceiptPipe }),
	),
])
const createPublicationJournalPipe = v.or([
	v.merge(v.record(v.in(['spec'] as const), v.any()), v.object({ spec: createArtifactEntryPipe })),
	v.merge(v.record(v.in(['spec', 'unit'] as const), v.any()), v.object({ spec: createArtifactEntryPipe, unit: createArtifactEntryPipe })),
])
export type CreateArtifactIntent = PipeOutput<typeof createArtifactIntentPipe>
export type CreateArtifactReceipt = PipeOutput<typeof createArtifactReceiptPipe>
export type CreateArtifactEntry = { intent: CreateArtifactIntent; receipt?: CreateArtifactReceipt }
export type CreatePublicationJournal = { spec: CreateArtifactEntry; unit?: CreateArtifactEntry }
const createEffectClaimFields = {
	result: v.is('create-effect-claim' as const),
	requestId: jobsRequestIdPipe,
	claimId: jobsRequestIdPipe,
	payloadDigest: createArtifactDigestPipe,
	phase: v.in(createEffectClaimPhases),
}
const reloadResponsePipe = v.merge(
	v.record(v.in(['exitCode'] as const), v.any()),
	v.object({ exitCode: safeNonNegativeIntegerPipe.pipe(v.lte(255)) }),
)
const compiledReloadResponsePipe = v.compile(reloadResponsePipe, { allErrors: true })
export type CreateReloadResponse = PipeOutput<typeof reloadResponsePipe>
export function validateCreateReloadResponse(value: unknown): CreateReloadResponse {
	const result = compiledReloadResponsePipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid USER daemon-reload response.')
	return structuredClone(result)
}
const reloadStatePipe = v
	.string()
	.pipe(v.custom((value) => value.length <= 128 && /^[a-z][a-z0-9-]*$/.test(value), 'must be a bounded state token'))
const reloadObservedPathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) =>
				value === '' ||
				(value.length <= 4096 && Buffer.byteLength(value, 'utf8') <= 4096 && value.startsWith('/') && !/[\p{Cc}]/u.test(value)),
			'must be an empty or bounded absolute observation path',
		),
	)
const reloadPhysicalFields = {
	result: v.is('verified-create-service-unit' as const),
	unitName: v
		.string()
		.pipe(
			v.custom(
				(value) =>
					value.startsWith('trowel-job-') &&
					value.endsWith('.service') &&
					validJobsRequestId(value.slice('trowel-job-'.length, -'.service'.length)),
				'must be a canonical job unit name',
			),
		),
	unitFile: createArtifactPathPipe,
	stateFile: artifactIntentFields.stateFile,
	storeId: artifactIntentFields.storeId,
	jobId: artifactIntentFields.jobId,
	requestId: artifactIntentFields.requestId,
	claimId: artifactIntentFields.claimId,
	payloadDigest: artifactIntentFields.payloadDigest,
	specFile: createArtifactPathPipe,
	specDigest: createArtifactDigestPipe,
	runtime: jobUnitRuntimePipe,
	sha256: artifactIntentFields.sha256,
	device: artifactIntentFields.device,
	inode: artifactIntentFields.inode,
	specDevice: artifactIntentFields.device,
	specInode: artifactIntentFields.inode,
}
const reloadObservationFields = {
	kind: v.is('loaded-owned-create-unit' as const),
	physical: v.merge(v.record(v.in(Object.keys(reloadPhysicalFields)), v.any()), v.object(reloadPhysicalFields)),
	loadState: v.is('loaded' as const),
	activeState: reloadStatePipe,
	subState: reloadStatePipe,
	fragmentPath: createArtifactPathPipe,
	invocationId: v
		.string()
		.pipe(v.custom((value) => value === '' || /^[0-9a-f]{32}$/.test(value), 'must be empty or raw lowercase 128-bit hex')),
	controlGroup: reloadObservedPathPipe,
}
const reloadObservationPipe = v.merge(v.record(v.in(Object.keys(reloadObservationFields)), v.any()), v.object(reloadObservationFields))
const reloadAttemptFields = { attemptId: jobsRequestIdPipe }
const createReloadPipe = v.or([
	v.merge(
		v.record(v.in(['attemptId', 'status'] as const), v.any()),
		v.object({ ...reloadAttemptFields, status: v.in(['reserved', 'unknown'] as const) }),
	),
	v.merge(
		v.record(v.in(['attemptId', 'status', 'response'] as const), v.any()),
		v.object({
			...reloadAttemptFields,
			status: v.is('failed' as const),
			response: reloadResponsePipe.pipe(v.custom((value) => value.exitCode !== 0, 'must be an unsuccessful response')),
		}),
	),
	v.merge(
		v.record(v.in(['attemptId', 'status', 'response'] as const), v.any()),
		v.object({
			...reloadAttemptFields,
			status: v.is('succeeded' as const),
			response: reloadResponsePipe.pipe(v.custom((value) => value.exitCode === 0, 'must be a successful response')),
		}),
	),
	v.merge(
		v.record(v.in(['attemptId', 'status', 'response', 'observation'] as const), v.any()),
		v.object({
			...reloadAttemptFields,
			status: v.is('succeeded' as const),
			response: reloadResponsePipe.pipe(v.custom((value) => value.exitCode === 0, 'must be a successful response')),
			observation: reloadObservationPipe,
		}),
	),
])
export type CreateReload = { attemptId: string } & (
	| { status: 'reserved' | 'unknown' }
	| { status: 'failed'; response: CreateReloadResponse }
	| { status: 'succeeded'; response: CreateReloadResponse; observation?: PipeOutput<typeof reloadObservationPipe> }
)
const createDispatchBindingFields = {
	stateFile: createArtifactPathPipe,
	storeId: uuidV4Pipe,
	jobId: uuidV4Pipe,
	requestId: jobsRequestIdPipe,
	claimId: jobsRequestIdPipe,
	payloadDigest: createArtifactDigestPipe,
	privateSpecRoot: createArtifactPathPipe,
	privateUnitRoot: createArtifactPathPipe,
	runtime: jobUnitRuntimePipe,
	attemptId: jobsRequestIdPipe,
	workerClaimId: jobsRequestIdPipe,
}
const createDispatchBindingPipe = v.merge(
	v.record(v.in(Object.keys(createDispatchBindingFields)), v.any()),
	v.object(createDispatchBindingFields),
)
export type CreateDispatchBinding = PipeOutput<typeof createDispatchBindingPipe>
const createWorkerDispatchPipe = v.merge(
	v.record(v.in(['binding', 'launch', 'worker'] as const), v.any()),
	v.object({
		binding: createDispatchBindingPipe,
		launch: v.in(['reserved', 'unknown', 'failed', 'enqueued'] as const),
		worker: v.in(['unclaimed', 'claimed', 'held', 'reloaded'] as const),
	}),
)
export type CreateWorkerDispatch = PipeOutput<typeof createWorkerDispatchPipe>
const compiledCreateDispatchBindingPipe = v.compile(createDispatchBindingPipe, { allErrors: true })
export function validateCreateDispatchBinding(value: unknown): CreateDispatchBinding {
	const result = compiledCreateDispatchBindingPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid Create worker launch binding.')
	return structuredClone(result)
}
function undispatchedCreateEffectClaimPipe() {
	return v.or([
		v.merge(
			v.record(v.in([...Object.keys(createEffectClaimFields), 'journal', 'reload']), v.any()),
			v
				.object({ ...createEffectClaimFields, journal: createPublicationJournalPipe, reload: createReloadPipe })
				.pipe(
					v.custom(
						(value) =>
							(value.phase === 'reloading' && !('observation' in value.reload)) ||
							(value.phase === 'reloaded' && value.reload.status === 'succeeded' && 'observation' in value.reload),
						'reload metadata must match its control phase',
					),
				),
		),
		v.merge(v.record(v.in(Object.keys(createEffectClaimFields)), v.any()), baseCreateEffectClaimPipe()),
		v.merge(
			v.record(v.in([...Object.keys(createEffectClaimFields), 'journal']), v.any()),
			v.object({ ...createEffectClaimFields, journal: createPublicationJournalPipe }),
		),
	])
}
function createEffectClaimPipe() {
	const dispatchedFields = { ...createEffectClaimFields, journal: createPublicationJournalPipe, workerDispatch: createWorkerDispatchPipe }
	const dispatched = v.or([
		v.merge(
			v.record(v.in(Object.keys(dispatchedFields)), v.any()),
			v.object(dispatchedFields).pipe(v.custom((value) => value.phase === 'published', 'dispatch requires published artifacts')),
		),
		v.merge(
			v.record(v.in([...Object.keys(dispatchedFields), 'reload']), v.any()),
			v
				.object({ ...dispatchedFields, reload: createReloadPipe })
				.pipe(
					v.custom(
						(value) =>
							(value.phase === 'reloading' && !('observation' in value.reload)) ||
							(value.phase === 'reloaded' && value.reload.status === 'succeeded' && 'observation' in value.reload),
						'dispatched claim must retain its reload phase metadata',
					),
				),
		),
	])
	return v.discriminate((value) => (value && Object.hasOwn(value, 'workerDispatch') ? 'dispatched' : 'plain'), {
		plain: undispatchedCreateEffectClaimPipe(),
		dispatched,
	})
}
const compiledCreateEffectClaimPipe = v.compile(createEffectClaimPipe(), { allErrors: true })
export type CreateEffectClaim = PipeOutput<ReturnType<typeof baseCreateEffectClaimPipe>> & {
	journal?: CreatePublicationJournal
	reload?: CreateReload
	workerDispatch?: CreateWorkerDispatch
}
function baseCreateEffectClaimPipe() {
	return v.object(createEffectClaimFields)
}
export type CreateEffectClaimPhase = CreateEffectClaim['phase']

const emptyBusArrayPipe = v.array(v.any()).pipe(v.custom((value) => value.length === 0, 'must be an empty typed bus array'))
const busStringPipe = v
	.string()
	.pipe(v.custom((value) => Buffer.byteLength(value, 'utf8') <= 16384 && !value.includes('\0'), 'must be a bounded bus string'))
const busStringsPipe = v.array(busStringPipe).pipe(v.custom((value) => value.length <= 256, 'must be a bounded bus string array'))
const busUnsignedPipe = v
	.number()
	.pipe(v.custom((value) => Number.isSafeInteger(value) && value >= 0, 'must be a losslessly represented unsigned integer'))
const busSignedPipe = v
	.number()
	.pipe(v.custom((value) => Number.isSafeInteger(value) && value >= -2147483648 && value <= 2147483647, 'must be a signed bus integer'))
function typedBusProperty<T>(type: string, data: import('valleyed').Pipe<any, T>) {
	return v.merge(v.record(v.in(['type', 'data'] as const), v.any()), v.object({ type: v.is(type), data }))
}
const busExecPipe = v.merge(
	v.array(v.any()).pipe(v.custom((value) => value.length === 10, 'must contain exactly ten execution fields')),
	v.tuple([
		busStringPipe,
		busStringsPipe,
		v.boolean(),
		busUnsignedPipe,
		busUnsignedPipe,
		busUnsignedPipe,
		busUnsignedPipe,
		busUnsignedPipe.pipe(v.lte(4294967295)),
		busSignedPipe,
		busSignedPipe,
	]),
)
const busExecExPipe = v.merge(
	v.array(v.any()).pipe(v.custom((value) => value.length === 10, 'must contain exactly ten execution fields')),
	v.tuple([
		busStringPipe,
		busStringsPipe,
		busStringsPipe,
		busUnsignedPipe,
		busUnsignedPipe,
		busUnsignedPipe,
		busUnsignedPipe,
		busUnsignedPipe.pipe(v.lte(4294967295)),
		busSignedPipe,
		busSignedPipe,
	]),
)
const loadedUnitFields = {
	Id: typedBusProperty('s', busStringPipe),
	Description: typedBusProperty('s', busStringPipe),
	LoadState: typedBusProperty('s', v.is('loaded')),
	ActiveState: typedBusProperty('s', v.is('inactive')),
	SubState: typedBusProperty('s', v.is('dead')),
	FragmentPath: typedBusProperty('s', reloadObservedPathPipe),
	SourcePath: typedBusProperty('s', v.is('')),
	DropInPaths: typedBusProperty('as', emptyBusArrayPipe),
	InvocationID: typedBusProperty('ay', emptyBusArrayPipe),
	NeedDaemonReload: typedBusProperty('b', v.is(false)),
	Transient: typedBusProperty('b', v.is(false)),
	Job: typedBusProperty(
		'(uo)',
		v.merge(
			v.array(v.any()).pipe(v.custom((value) => value.length === 2, 'must have exactly two job fields')),
			v.tuple([v.is(0), v.is('/')]),
		),
	),
}
const loadedServiceFields = {
	Type: typedBusProperty('s', v.is('exec')),
	Restart: typedBusProperty('s', v.is('no')),
	KillMode: typedBusProperty('s', v.is('control-group')),
	TimeoutStopUSec: typedBusProperty('t', v.is(3000000)),
	TimeoutStopFailureMode: typedBusProperty('s', v.is('terminate')),
	KillSignal: typedBusProperty('i', v.is(15)),
	FinalKillSignal: typedBusProperty('i', v.is(9)),
	SendSIGKILL: typedBusProperty('b', v.is(true)),
	StandardInput: typedBusProperty('s', v.is('null')),
	StandardOutput: typedBusProperty('s', v.is('journal')),
	StandardError: typedBusProperty('s', v.is('journal')),
	UMask: typedBusProperty('u', v.is(0o077)),
	WorkingDirectory: typedBusProperty('s', v.is('')),
	RootDirectory: typedBusProperty('s', v.is('')),
	RootImage: typedBusProperty('s', v.is('')),
	User: typedBusProperty('s', v.is('')),
	Group: typedBusProperty('s', v.is('')),
	Environment: typedBusProperty('as', emptyBusArrayPipe),
	EnvironmentFiles: typedBusProperty('a(sb)', emptyBusArrayPipe),
	PassEnvironment: typedBusProperty('as', emptyBusArrayPipe),
	UnsetEnvironment: typedBusProperty('as', emptyBusArrayPipe),
	ControlGroup: typedBusProperty('s', v.is('')),
	MainPID: typedBusProperty('u', v.is(0)),
	ControlPID: typedBusProperty('u', v.is(0)),
	RemainAfterExit: typedBusProperty('b', v.is(false)),
	Result: typedBusProperty('s', v.is('success')),
	ExecCondition: typedBusProperty(
		'a(sasbttttuii)',
		v.array(busExecPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStart: typedBusProperty(
		'a(sasbttttuii)',
		v.array(busExecPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStop: typedBusProperty(
		'a(sasbttttuii)',
		v.array(busExecPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStopPost: typedBusProperty(
		'a(sasbttttuii)',
		v.array(busExecPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStartPre: typedBusProperty('a(sasbttttuii)', emptyBusArrayPipe),
	ExecStartPost: typedBusProperty('a(sasbttttuii)', emptyBusArrayPipe),
	ExecReload: typedBusProperty('a(sasbttttuii)', emptyBusArrayPipe),
	ExecConditionEx: typedBusProperty(
		'a(sasasttttuii)',
		v.array(busExecExPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStartEx: typedBusProperty(
		'a(sasasttttuii)',
		v.array(busExecExPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStopEx: typedBusProperty(
		'a(sasasttttuii)',
		v.array(busExecExPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStopPostEx: typedBusProperty(
		'a(sasasttttuii)',
		v.array(busExecExPipe).pipe(v.custom((value) => value.length <= 1, 'must contain at most one renderer command')),
	),
	ExecStartPreEx: typedBusProperty('a(sasasttttuii)', emptyBusArrayPipe),
	ExecStartPostEx: typedBusProperty('a(sasasttttuii)', emptyBusArrayPipe),
	ExecReloadEx: typedBusProperty('a(sasasttttuii)', emptyBusArrayPipe),
}
const loadedUnitPipe = v.object(loadedUnitFields)
const loadedServicePipe = v.object(loadedServiceFields)
const compiledLoadedUnitPipe = v.compile(loadedUnitPipe, { allErrors: true })
const compiledLoadedServicePipe = v.compile(loadedServicePipe, { allErrors: true })
const busObjectPathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length <= 4096 && /^\/org\/freedesktop\/systemd1\/unit\/[A-Za-z0-9_]+$/.test(value),
			'must be a literal systemd unit object path',
		),
	)
const compiledBusObjectPathPipe = v.compile(
	typedBusProperty(
		'o',
		v.merge(
			v.array(v.any()).pipe(v.custom((value) => value.length === 1, 'must contain exactly one object path')),
			v.tuple([busObjectPathPipe]),
		),
	),
	{ allErrors: true },
)
export type LoadedCreateConfiguration = {
	objectPath: string
	unit: PipeOutput<typeof loadedUnitPipe>
	service: PipeOutput<typeof loadedServicePipe>
}
const loadedConfigurationFields = {
	objectPath: busObjectPathPipe,
	unit: v.merge(v.record(v.in(Object.keys(loadedUnitFields)), v.any()), loadedUnitPipe),
	service: v.merge(v.record(v.in(Object.keys(loadedServiceFields)), v.any()), loadedServicePipe),
}
const compiledLoadedConfigurationPipe = v.compile(
	v.merge(v.record(v.in(Object.keys(loadedConfigurationFields)), v.any()), v.object(loadedConfigurationFields)),
	{ allErrors: true },
)
export function validateLoadedCreateConfiguration(value: unknown): LoadedCreateConfiguration {
	const admitted = compiledLoadedConfigurationPipe(value)
	if (admitted instanceof PipeError) throw jobsError('operation-conflict', 'Invalid complete loaded configuration proof.')
	return structuredClone(admitted)
}
export function validateLoadedCreateUnit(value: unknown): PipeOutput<typeof loadedUnitPipe> {
	const supplied = validateOperationOutcome(value)
	const admitted = compiledLoadedUnitPipe(Object.fromEntries(Object.keys(loadedUnitFields).map((key) => [key, supplied[key]])))
	if (admitted instanceof PipeError)
		throw jobsError('operation-conflict', 'Missing, contradictory or ill-typed loaded Unit configuration.')
	return structuredClone(admitted)
}
export function validateLoadedCreateService(value: unknown): PipeOutput<typeof loadedServicePipe> {
	const supplied = validateOperationOutcome(value)
	const admitted = compiledLoadedServicePipe(Object.fromEntries(Object.keys(loadedServiceFields).map((key) => [key, supplied[key]])))
	if (admitted instanceof PipeError)
		throw jobsError('operation-conflict', 'Missing, contradictory or ill-typed loaded Service configuration.')
	return structuredClone(admitted)
}
export function validateCreateBusObjectPath(value: unknown): string {
	const admitted = compiledBusObjectPathPipe(value)
	if (admitted instanceof PipeError) throw jobsError('operation-conflict', 'GetUnit did not return a bounded typed unit object path.')
	return admitted.data[0]
}

const terminalCreateFields = {
	result: v.is('create-finalized' as const),
	claim: createEffectClaimPipe().pipe(
		v.custom(
			(value) =>
				value.phase === 'reloaded' &&
				(value as CreateEffectClaim).workerDispatch?.worker === 'reloaded' &&
				(value as CreateEffectClaim).workerDispatch!.launch !== 'failed',
			'must retain a successfully reloaded authentic worker claim',
		),
	),
	initialDefinitionVersion: v.is(1),
	initialGeneration: v.is(0),
	launch: v.in(['reserved', 'unknown', 'enqueued'] as const),
	proof: v.merge(
		v.record(v.in(['kind', 'observation', 'configuration'] as const), v.any()),
		v.object({
			kind: v.is('stopped-first-create-ownership'),
			observation: reloadObservationPipe.pipe(
				v.custom(
					(value) =>
						value.activeState === 'inactive' &&
						value.subState === 'dead' &&
						value.invocationId === '' &&
						value.controlGroup === '',
					'must prove stopped-first identity',
				),
			),
			configuration: v.merge(v.record(v.in(Object.keys(loadedConfigurationFields)), v.any()), v.object(loadedConfigurationFields)),
		}),
	),
}
const compiledTerminalCreatePipe = v.compile(
	v.merge(v.record(v.in(Object.keys(terminalCreateFields)), v.any()), v.object(terminalCreateFields)),
	{ allErrors: true },
)
export type FinalizedCreateReceipt = {
	result: 'create-finalized'
	claim: CreateEffectClaim
	initialDefinitionVersion: 1
	initialGeneration: 0
	launch: 'reserved' | 'unknown' | 'enqueued'
	proof: import('./coordination.ts').CreateOwnershipProof
}
export function readFinalizedCreateReceipt(value: unknown): FinalizedCreateReceipt | null {
	const admitted = compiledTerminalCreatePipe(value)
	if (admitted instanceof PipeError) return null
	return structuredClone(admitted) as FinalizedCreateReceipt
}

const createDispatchReservationFields = {
	binding: createDispatchBindingPipe,
	expectedClaim: createEffectClaimPipe(),
	payload: createPayloadPipe,
}
const compiledCreateDispatchReservationPipe = v.compile(
	v.merge(v.record(v.in(Object.keys(createDispatchReservationFields)), v.any()), v.object(createDispatchReservationFields)),
	{ allErrors: true },
)
export function validateCreateDispatchReservation(value: unknown): {
	binding: CreateDispatchBinding
	expectedClaim: CreateEffectClaim
	payload: Extract<OperationPayload, { kind: 'create' }>
} {
	const result = compiledCreateDispatchReservationPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid prepared Create dispatch reservation.')
	return structuredClone(result) as {
		binding: CreateDispatchBinding
		expectedClaim: CreateEffectClaim
		payload: Extract<OperationPayload, { kind: 'create' }>
	}
}
const createPublicationInputPipe = v.merge(
	v.record(v.in(['requestId', 'claimId', 'privateSpecRoot', 'privateUnitRoot', 'runtime'] as const), v.any()),
	v.object({
		requestId: uuidV4Pipe,
		claimId: uuidV4Pipe,
		privateSpecRoot: createArtifactPathPipe,
		privateUnitRoot: createArtifactPathPipe,
		runtime: jobUnitRuntimePipe,
	}),
)
const stopCommandInputFields = {
	operation: v.merge(v.record(v.in(Object.keys(operationFields)), v.any()), jobOperationPipe),
	unitFile: stopPhysicalFields.unitFile,
	runtime: jobUnitRuntimePipe,
}
const compiledStopCommandInputPipe = v.compile(
	v.merge(v.record(v.in(Object.keys(stopCommandInputFields)), v.any()), stopCommandInputPipe()),
	{ allErrors: true },
)
export function validateStopCommandInput(value: unknown): PipeOutput<ReturnType<typeof stopCommandInputPipe>> {
	const result = compiledStopCommandInputPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid canonical Stop command input.')
	return structuredClone(result)
}
function stopCommandInputPipe() {
	return v.object(stopCommandInputFields)
}
const ownedStopSpecFields = {
	version: exactSafeVersionPipe(jobsDefinitionVersion),
	storeId: uuidV4Pipe,
	stateFile: absoluteLiteralPathPipe,
	jobId: uuidV4Pipe,
	namespace: namespacePipe,
	requestId: jobsRequestIdPipe,
	claim: v.merge(
		v.record(v.in(Object.keys(createEffectClaimFields)), v.any()),
		v.object({ ...createEffectClaimFields, phase: v.is('claimed' as const) }),
	),
	initialDefinitionVersion: safePositiveIntegerPipe.pipe(v.is(1)),
	initialGeneration: safeNonNegativeIntegerPipe.pipe(v.is(0)),
	definition: strictJobDefinitionPipe,
}
const ownedStopSpecPipe = v.merge(v.record(v.in(Object.keys(ownedStopSpecFields)), v.any()), v.object(ownedStopSpecFields))
const compiledOwnedStopSpecPipe = v.compile(ownedStopSpecPipe, { allErrors: true })
export function validateOwnedStopSpec(value: unknown): PipeOutput<typeof ownedStopSpecPipe> {
	const result = compiledOwnedStopSpecPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid immutable owned Stop specification.')
	return structuredClone(result)
}
const compiledCreatePublicationInputPipe = v.compile(createPublicationInputPipe, { allErrors: true })
export function validateCreatePublicationInput(value: unknown): PipeOutput<typeof createPublicationInputPipe> {
	const result = compiledCreatePublicationInputPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid journaled Create publication input.')
	return structuredClone(result)
}

const journalTransitionFields = {
	requestId: uuidV4Pipe,
	claimId: uuidV4Pipe,
	expectedClaim: createEffectClaimPipe(),
	intent: createArtifactIntentPipe,
}
const createJournalTransitionPipe = v.or([
	v.merge(v.record(v.in(Object.keys(journalTransitionFields)), v.any()), v.object(journalTransitionFields)),
	v.merge(
		v.record(v.in([...Object.keys(journalTransitionFields), 'receipt']), v.any()),
		v.object({ ...journalTransitionFields, receipt: createArtifactReceiptPipe }),
	),
])
const compiledCreateJournalTransitionPipe = v.compile(createJournalTransitionPipe, { allErrors: true })
export type CreateJournalTransition = {
	requestId: string
	claimId: string
	expectedClaim: CreateEffectClaim
	intent: CreateArtifactIntent
	receipt?: CreateArtifactReceipt
}

export function validateCreateJournalTransition(value: unknown): CreateJournalTransition {
	const result = compiledCreateJournalTransitionPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid Create publication journal transition.')
	return structuredClone(result) as CreateJournalTransition
}

const createReloadBeginFields = {
	requestId: jobsRequestIdPipe,
	claimId: jobsRequestIdPipe,
	attemptId: jobsRequestIdPipe,
	expectedClaim: createEffectClaimPipe(),
}
const compiledCreateReloadBeginPipe = v.compile(
	v.merge(v.record(v.in(Object.keys(createReloadBeginFields)), v.any()), v.object(createReloadBeginFields)),
	{ allErrors: true },
)
export function validateCreateReloadBegin(value: unknown): {
	requestId: string
	claimId: string
	attemptId: string
	expectedClaim: CreateEffectClaim
} {
	const result = compiledCreateReloadBeginPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid Create reload reservation.')
	return structuredClone(result) as { requestId: string; claimId: string; attemptId: string; expectedClaim: CreateEffectClaim }
}
const createReloadTransitionFields = {
	requestId: jobsRequestIdPipe,
	claimId: jobsRequestIdPipe,
	expectedClaim: createEffectClaimPipe(),
	nextClaim: createEffectClaimPipe(),
}
const compiledCreateReloadTransitionPipe = v.compile(
	v.merge(v.record(v.in(Object.keys(createReloadTransitionFields)), v.any()), v.object(createReloadTransitionFields)),
	{ allErrors: true },
)
export function validateCreateReloadTransition(value: unknown): {
	requestId: string
	claimId: string
	expectedClaim: CreateEffectClaim
	nextClaim: CreateEffectClaim
} {
	const result = compiledCreateReloadTransitionPipe(value)
	if (result instanceof PipeError) throw jobsError('operation-conflict', 'Invalid Create reload transition.')
	return structuredClone(result) as { requestId: string; claimId: string; expectedClaim: CreateEffectClaim; nextClaim: CreateEffectClaim }
}

export function readCreateEffectClaim(value: unknown): CreateEffectClaim | null {
	const result = compiledCreateEffectClaimPipe(value)
	return result instanceof PipeError ? null : (result as CreateEffectClaim)
}

function createEffectClaimInputPipe() {
	return v.merge(
		v.record(v.in(['requestId', 'claimId'] as const), v.any()),
		v.object({ requestId: jobsRequestIdPipe, claimId: jobsRequestIdPipe }),
	)
}
const compiledCreateEffectClaimInputPipe = v.compile(createEffectClaimInputPipe(), { allErrors: true })
export type CreateEffectClaimInput = PipeOutput<ReturnType<typeof createEffectClaimInputPipe>>

function createEffectPhaseTransitionPipe() {
	return v
		.merge(
			v.record(v.in(['requestId', 'claimId', 'expectedPhase', 'nextPhase'] as const), v.any()),
			v.object({
				requestId: jobsRequestIdPipe,
				claimId: jobsRequestIdPipe,
				expectedPhase: v.in(createEffectClaimPhases),
				nextPhase: v.in(createEffectClaimPhases),
			}),
		)
		.pipe(
			v.custom(
				(value) => createEffectClaimPhases.indexOf(value.nextPhase) === createEffectClaimPhases.indexOf(value.expectedPhase) + 1,
				'nextPhase must be the immediate forward Create publication phase',
			),
		)
}
const compiledCreateEffectPhaseTransitionPipe = v.compile(createEffectPhaseTransitionPipe(), { allErrors: true })
export type CreateEffectPhaseTransition = PipeOutput<ReturnType<typeof createEffectPhaseTransitionPipe>>

export function validateCreateEffectClaimInput(value: unknown): CreateEffectClaimInput {
	const result = compiledCreateEffectClaimInputPipe(value)
	if (result instanceof PipeError) {
		const invalidRequestId = result.messages.some((entry) => entry.path === 'requestId')
		const code = invalidRequestId ? 'invalid-request-id' : 'operation-conflict'
		throw jobsError(
			code,
			`Invalid Create publication claim input: ${result.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	}
	return result
}

export function validateCreateEffectPhaseTransition(value: unknown): CreateEffectPhaseTransition {
	const result = compiledCreateEffectPhaseTransitionPipe(value)
	if (result instanceof PipeError) {
		const invalidRequestId = result.messages.some((entry) => entry.path === 'requestId')
		const code = invalidRequestId ? 'invalid-request-id' : 'operation-conflict'
		throw jobsError(
			code,
			`Invalid Create publication phase transition: ${result.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	}
	return result
}

const compiledRecordPipes = new Map<JobsSchema, ReturnType<typeof v.compile>>()
const compiledLookupPipes = new Map<JobsSchema, ReturnType<typeof v.compile>>()

export function validateDefinitionFinalizationProof(value: unknown): PipeOutput<typeof definitionFinalizationProofPipe> {
	const result = compiledDefinitionFinalizationProofPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'operation-conflict',
			`Invalid definition finalization readback: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateEditDefinitionFinalizationProof(value: unknown): JobDefinitionEditFinalizationProof {
	const result = compiledEditDefinitionFinalizationProofPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'operation-conflict',
			`Invalid definition finalization readback: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateDeleteDefinitionFinalizationProof(value: unknown): JobDefinitionDeletionFinalizationProof {
	const result = compiledDeleteDefinitionFinalizationProofPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'operation-conflict',
			`Invalid definition finalization readback: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateJobsRecord<S extends JobsSchema>(schema: S, value: unknown): JobsRecord<S> {
	let pipe = compiledRecordPipes.get(schema)
	if (!pipe) {
		const fields = Object.fromEntries(Object.entries(schema.fields).map(([key, field]) => [key, field.pipe]))
		const strict = v.merge(v.record(v.in(Object.keys(schema.fields)), v.any()), v.object(fields))
		pipe = v.compile(strict, { allErrors: true })
		compiledRecordPipes.set(schema, pipe)
	}
	const result = pipe(value)
	if (result instanceof PipeError) {
		if (
			schema === jobsStoreSchema &&
			result.messages.some((entry) => entry.path === 'formatVersion' && entry.message?.startsWith('is not equal to '))
		)
			throw jobsError('store-unsupported', `Unsupported persisted '${schema.name}' version.`)
		throw jobsError(
			'store-corrupt',
			`Invalid persisted '${schema.name}' record: ${result.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	}
	return result as JobsRecord<S>
}

export function validateJobDefinition(value: unknown): JobDefinition {
	const result = v.compile(strictJobDefinitionPipe, { allErrors: true })(value)
	if (result instanceof PipeError)
		throw jobsError('invalid-definition', result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; '))
	return result
}

export function validateOperationPayload(value: unknown): OperationPayload {
	const result = compiledOperationPayloadPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'invalid-definition',
			`Invalid operation payload: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateEditOperationPayload(value: unknown): Extract<OperationPayload, { kind: 'edit' }> {
	const result = compiledEditPayloadPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'invalid-definition',
			`Invalid operation payload: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateCreateOperationPayload(value: unknown): Extract<OperationPayload, { kind: 'create' }> {
	const result = compiledCreatePayloadPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'invalid-definition',
			`Invalid operation payload: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateOperationOutcome(value: unknown): Record<string, JobsJsonValue> {
	const result = compiledOperationOutcomePipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'operation-conflict',
			`Invalid operation outcome: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
		)
	return result
}

export function validateOperationTransition(value: unknown): JobOperationRecord {
	const result = compiledOperationTransitionPipe(value)
	if (result instanceof PipeError)
		throw jobsError(
			'operation-conflict',
			`Invalid operation transition: ${result.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	return result
}

export function validateLookupId<S extends JobsSchema>(schema: S, id: string): void {
	let pipe = compiledLookupPipes.get(schema)
	if (!pipe) {
		pipe = v.compile(schema.pkField.pipe, { allErrors: true })
		compiledLookupPipes.set(schema, pipe)
	}
	const result = pipe(id)
	if (result instanceof PipeError)
		throw jobsError('invalid-job-reference', result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; '))
}

const compiledRequestIdPipe = v.compile(jobsRequestIdPipe, { allErrors: true })
export function validJobsRequestId(requestId: string): boolean {
	return !(compiledRequestIdPipe(requestId) instanceof PipeError)
}

if (import.meta.vitest) {
	const { describe, test, expect, expectTypeOf } = import.meta.vitest
	const request = '10000000-0000-4000-8000-000000000001'
	const jobId = '10000000-0000-4000-8000-000000000002'

	describe('machine jobs schemas', () => {
		test('owns definition value validation and preserves command, cwd, env and path literals', () => {
			const input = {
				name: 'my-job',
				command: 'printf "$(not evaluated)"  ',
				cwd: '/tmp/../literal',
				env: { TOKEN: 'literal\nvalue' },
				secretFiles: ['/tmp/private.env'],
			}
			expect(validateJobDefinition(input)).toEqual(input)
		})

		test('rejects malformed definition shape, env keys, limits, empty commands and non-absolute paths', () => {
			const definition = { name: 'my-job', command: 'true', cwd: '/work', env: {}, secretFiles: [] }
			for (const candidate of [
				{ ...definition, extra: true },
				{ ...definition, name: 'My-job' },
				{ ...definition, command: '  ' },
				{ ...definition, command: 'true\0false' },
				{ ...definition, env: { KEY: 'x'.repeat(maximumEnvironmentValueLength + 1) } },
				{ ...definition, cwd: 'relative' },
				{ ...definition, env: { 'bad name': 'x' } },
				{ ...definition, env: { KEY: 'x\0y' } },
				{ ...definition, secretFiles: ['relative'] },
				{ ...definition, name: 'a'.repeat(maximumJobNameLength + 1) },
				{ ...definition, command: 'x'.repeat(maximumCommandLength + 1) },
				{ ...definition, env: Object.fromEntries(Array.from({ length: maximumEnvironmentEntries + 1 }, (_, i) => [`V${i}`, 'x'])) },
			])
				expect(() => validateJobDefinition(candidate)).toThrowError(expect.objectContaining({ code: 'invalid-definition' }))
		})

		test('rejects only the exact __proto__ environment name across definition and persisted schemas', () => {
			const reserved = JSON.parse('{"__proto__":"fixture-only"}') as Record<string, string>
			const reservedFromEntries = Object.fromEntries([['__proto__', 'fixture-only']])
			const definition = { name: 'my-job', command: 'true', cwd: '/work', secretFiles: [] }
			for (const env of [reserved, reservedFromEntries]) {
				let error: unknown
				try {
					validateJobDefinition({ ...definition, env })
				} catch (caught) {
					error = caught
				}
				expect(error).toMatchObject({ code: 'invalid-definition' })
				expect(String(error)).not.toContain('fixture-only')
				expect(() =>
					validateOperationPayload({ version: 1, kind: 'create', namespace: 'default', definition: { ...definition, env } }),
				).toThrowError(expect.objectContaining({ code: 'invalid-definition' }))
				expect(() =>
					validateJobsRecord(jobSchema, {
						id: jobId,
						storeId: request,
						namespace: 'default',
						...definition,
						env,
						createdAt: '2026-11-24T00:00:00.000Z',
						definitionVersion: 1,
						generation: 0,
						eligible: false,
						currentInvocationId: null,
						currentBootId: null,
					}),
				).toThrowError(expect.objectContaining({ code: 'store-corrupt' }))
			}

			const allowed = {
				_: 'single-underscore',
				__FOO: 'double-underscore-prefix',
				constructor: 'constructor-value',
				toString: 'toString-value',
				FOO__BAR: 'double-underscore-value',
				__: 'double-underscore',
			}
			expect(validateJobDefinition({ ...definition, env: allowed }).env).toEqual(allowed)
		})

		test('validates exact canonical lowercase UUIDv4 requests and rejects format aliases', () => {
			for (const invalid of [
				'abcdefab-cdef-4abc-8abc-abcdefabcdef'.toUpperCase(),
				'10000000-0000-1000-8000-000000000001',
				'10000000-0000-4000-7000-000000000001',
				`${request}/x`,
				`${request}\0`,
				` ${request}`,
			])
				expect(validJobsRequestId(invalid)).toBe(false)
			expect(validJobsRequestId(request)).toBe(true)
			expectTypeOf<JobDefinition['command']>().toEqualTypeOf<string>()
			expectTypeOf<JobOperationRecord['state']>().toEqualTypeOf<'pending' | 'completed' | 'uncertain'>()
		})

		test('rejects actual NULs but preserves literal backslash-zero job references', () => {
			const proof = {
				version: 1,
				storeId: jobId,
				requestId: request,
				jobId,
				namespace: 'default',
				jobReference: 'worker\\0name',
				operationKind: 'delete',
				expectedDefinitionVersion: 1,
				expectedGeneration: 0,
				ownership: 'verified-owned',
				serviceState: 'inactive',
				cgroupState: 'empty',
				competingMutation: false,
				observedDefinition: null,
			}
			expect(validateDefinitionFinalizationProof(proof).jobReference).toBe('worker\\0name')
			expect(() => validateDefinitionFinalizationProof({ ...proof, jobReference: 'worker\0name' })).toThrowError(
				expect.objectContaining({ code: 'operation-conflict' }),
			)
		})

		test('admits finalization proof variants and JSON outcomes with their schemas', () => {
			const common = {
				version: 1,
				storeId: jobId,
				requestId: request,
				jobId,
				namespace: 'default',
				jobReference: 'worker',
				expectedDefinitionVersion: 1,
				expectedGeneration: 0,
				ownership: 'verified-owned',
				serviceState: 'inactive',
				cgroupState: 'empty',
				competingMutation: false,
			}
			const definition = { name: 'worker', command: 'true', cwd: '/work', env: {}, secretFiles: [] }
			expect(
				validateEditDefinitionFinalizationProof({ ...common, operationKind: 'edit', observedDefinition: definition }),
			).toMatchObject({ operationKind: 'edit', observedDefinition: definition })
			expect(
				validateDeleteDefinitionFinalizationProof({ ...common, operationKind: 'delete', observedDefinition: null }),
			).toMatchObject({ operationKind: 'delete', observedDefinition: null })
			for (const proof of [
				{ ...common, operationKind: 'edit', observedDefinition: null },
				{ ...common, operationKind: 'delete', observedDefinition: definition },
				{ ...common, operationKind: 'edit', observedDefinition: { ...definition, injected: true } },
				{ ...common, operationKind: 'delete', observedDefinition: null, injected: true },
				{ ...common, operationKind: 'edit', observedDefinition: definition, ownership: 'foreign-or-unknown' },
			])
				expect(() => validateDefinitionFinalizationProof(proof)).toThrowError(
					expect.objectContaining({ code: 'operation-conflict' }),
				)
			expect(validateOperationOutcome({ result: 'ok', nested: [true, 3] })).toEqual({ result: 'ok', nested: [true, 3] })
			for (const outcome of [null, [], { value: Number.NaN }, { nested: [Number.POSITIVE_INFINITY] }, { value: undefined }])
				expect(() => validateOperationOutcome(outcome)).toThrowError(expect.objectContaining({ code: 'operation-conflict' }))
		})

		test('reuses compiled JSON branches while validating every current nested outcome value', () => {
			const outcome = { result: 'ok', nested: [true, 3, { literal: 'a\\0b' }] }
			expect(validateOperationOutcome(outcome)).toEqual(outcome)
			const compiled = jsonValueBranches.__compiled
			expect(compiled).toBeTypeOf('function')
			for (let index = 0; index < 10; index += 1) {
				outcome.nested[1] = index
				expect(validateOperationOutcome(outcome)).toEqual(outcome)
				expect(() => validateOperationOutcome({ ...outcome, nested: [true, [Number.NaN]] })).toThrowError(
					expect.objectContaining({ code: 'operation-conflict' }),
				)
				expect(jsonValueBranches.__compiled).toBe(compiled)
			}
			for (const invalid of [undefined, Number.POSITIVE_INFINITY, () => true, Symbol('invalid'), 1n])
				expect(() => validateOperationOutcome({ nested: [[invalid]] })).toThrowError(
					expect.objectContaining({ code: 'operation-conflict' }),
				)
			for (const invalid of [
				Number.NaN,
				Number.POSITIVE_INFINITY,
				Number.NEGATIVE_INFINITY,
				undefined,
				() => true,
				Symbol('invalid'),
				1n,
			])
				for (const nested of [{ invalid }, [{ invalid }], [{ nested: [{ invalid }] }]])
					expect(() => validateOperationOutcome({ valid: 'preserved', nested })).toThrowError(
						expect.objectContaining({ code: 'operation-conflict' }),
					)
			expect(jsonValueBranches.__compiled).toBe(compiled)
		})

		test('validates all five canonical operation payload variants', () => {
			const definition = {
				name: 'my-job',
				command: 'echo exact  ',
				cwd: '/work/../literal',
				env: { N: '9' },
				secretFiles: ['/tmp/a'],
			}
			const targets = { jobId, expectedDefinitionVersion: 1, expectedGeneration: 0 }
			const payloads = [
				{ version: 1, kind: 'create', namespace: 'default', definition },
				{ version: 1, kind: 'edit', ...targets, definition },
				{ version: 1, kind: 'delete', ...targets },
				{ version: 1, kind: 'start', ...targets },
				{ version: 1, kind: 'stop', ...targets },
			] as const
			for (const payload of payloads) expect(validateOperationPayload(payload)).toEqual(payload)
		})

		test('reads only well-formed Create publication claims and all allowed phase shapes', () => {
			const claim = {
				result: 'create-effect-claim',
				requestId: request,
				claimId: jobId,
				payloadDigest: 'a'.repeat(64),
				phase: 'claimed',
			} as const
			for (const phase of ['claimed', 'publishing', 'published', 'reloading', 'reloaded'] as const) {
				expect(readCreateEffectClaim({ ...claim, phase })).toEqual({ ...claim, phase })
			}
			for (const invalid of [
				{ ...claim, requestId: `${request}/alias` },
				{ ...claim, claimId: 'bad' },
				{ ...claim, payloadDigest: 'A'.repeat(64) },
				{ ...claim, payloadDigest: 'a'.repeat(63) },
				{ ...claim, phase: 'completed' },
				{ ...claim, injected: true },
				null,
			])
				expect(readCreateEffectClaim(invalid)).toBeNull()
		})

		test('validates expected version and generation observations with schema-owned safe integer bounds', () => {
			for (const expected of [
				{ expectedDefinitionVersion: 1, expectedGeneration: 0 },
				{ expectedDefinitionVersion: Number.MAX_SAFE_INTEGER, expectedGeneration: Number.MAX_SAFE_INTEGER },
			])
				expect(validateOperationPayload({ version: 1, kind: 'start', jobId, ...expected })).toEqual({
					version: 1,
					kind: 'start',
					jobId,
					...expected,
				})
			for (const invalid of [
				null,
				'1',
				0.5,
				Number.MAX_SAFE_INTEGER + 1,
				Number.POSITIVE_INFINITY,
				Number.NEGATIVE_INFINITY,
				Number.NaN,
			]) {
				for (const field of ['expectedDefinitionVersion', 'expectedGeneration'] as const) {
					const expected = { expectedDefinitionVersion: 1, expectedGeneration: 0, [field]: invalid }
					for (const kind of ['edit', 'delete', 'start'] as const) {
						const payload =
							kind === 'edit'
								? {
										version: 1,
										kind,
										jobId,
										...expected,
										definition: { name: 'my-job', command: 'true', cwd: '/work', env: {}, secretFiles: [] },
									}
								: { version: 1, kind, jobId, ...expected }
						expect(() => validateOperationPayload(payload)).toThrowError(
							expect.objectContaining({ code: 'invalid-definition' }),
						)
					}
				}
			}
		})

		test('rejects wrong-variant fields and malformed nested definitions in every admission path', () => {
			const definition = { name: 'my-job', command: 'echo exact', cwd: '/work', env: { N: '9' }, secretFiles: [] }
			const targets = { jobId, expectedDefinitionVersion: 1, expectedGeneration: 0 }
			const payloads = [
				{ version: 1, kind: 'create', namespace: 'default', definition, jobId },
				{ version: 1, kind: 'edit', ...targets, definition, namespace: 'default' },
				{ version: 1, kind: 'delete', ...targets, definition },
				{ version: 1, kind: 'start', ...targets, namespace: 'default' },
				{ version: 1, kind: 'stop', ...targets, definition },
				{ version: 1, kind: 'create', namespace: 'default', definition: { ...definition, unexpected: true } },
				{ version: 1, kind: 'edit', ...targets, definition: { ...definition, env: { 'bad key': 'value' } } },
			] as const
			for (const payload of payloads) {
				expect(() => validateOperationPayload(payload)).toThrowError(expect.objectContaining({ code: 'invalid-definition' }))
				expect(() =>
					validateJobsRecord(jobOperationSchema, {
						requestId: request,
						storeId: jobId,
						version: 1,
						payload,
						jobId: null,
						generation: null,
						state: 'pending',
						outcome: null,
						createdAt: '2026-11-24T00:00:00.000Z',
						updatedAt: '2026-11-24T00:00:00.000Z',
					}),
				).toThrowError(expect.objectContaining({ code: 'store-corrupt' }))
			}
		})

		test('stored-record admission rejects injected fields and malformed identifiers', () => {
			const now = '2026-11-24T00:00:00.000Z'
			const marker = { id: 'singleton', formatVersion: jobsFormatVersion, storeId: jobId, stateFile: '/state.json', createdAt: now }
			expect(validateJobsRecord(jobsStoreSchema, marker)).toEqual(marker)
			expect(() => validateJobsRecord(jobsStoreSchema, { ...marker, formatVersion: 2 })).toThrowError(
				expect.objectContaining({ code: 'store-unsupported' }),
			)
			expect(() => validateJobsRecord(jobsStoreSchema, { ...marker, injected: true })).toThrowError(
				expect.objectContaining({ code: 'store-corrupt' }),
			)
		})

		test('stored counters and supported versions use exact safe schema bounds', () => {
			const now = '2026-11-24T00:00:00.000Z'
			const job = {
				id: jobId,
				storeId: request,
				namespace: 'default',
				name: 'my-job',
				command: 'true',
				cwd: '/',
				env: {},
				secretFiles: [],
				createdAt: now,
				definitionVersion: Number.MAX_SAFE_INTEGER,
				generation: Number.MAX_SAFE_INTEGER,
				eligible: false,
				currentInvocationId: null,
				currentBootId: null,
			}
			const operation = {
				requestId: request,
				storeId: jobId,
				version: jobsOperationVersion,
				payload: {
					version: jobsOperationVersion,
					kind: 'start',
					jobId,
					expectedDefinitionVersion: Number.MAX_SAFE_INTEGER,
					expectedGeneration: Number.MAX_SAFE_INTEGER,
				},
				jobId,
				generation: Number.MAX_SAFE_INTEGER,
				state: 'pending',
				outcome: null,
				createdAt: now,
				updatedAt: now,
			}
			const marker = { id: 'singleton', formatVersion: jobsFormatVersion, storeId: jobId, stateFile: '/state.json', createdAt: now }
			expect(validateJobsRecord(jobSchema, job)).toEqual(job)
			expect(validateJobsRecord(jobOperationSchema, operation)).toEqual(operation)
			expect(validateJobsRecord(jobOperationSchema, { ...operation, generation: null })).toEqual({ ...operation, generation: null })
			for (const invalid of [Number.MAX_SAFE_INTEGER + 1, Number.POSITIVE_INFINITY, Number.NaN]) {
				for (const field of ['definitionVersion', 'generation'] as const)
					expect(() => validateJobsRecord(jobSchema, { ...job, [field]: invalid })).toThrowError(
						expect.objectContaining({ code: 'store-corrupt' }),
					)
				expect(() => validateJobsRecord(jobOperationSchema, { ...operation, generation: invalid })).toThrowError(
					expect.objectContaining({ code: 'store-corrupt' }),
				)
			}
			expect(() => validateJobsRecord(jobsStoreSchema, { ...marker, formatVersion: 2 })).toThrowError(
				expect.objectContaining({ code: 'store-unsupported' }),
			)
			expect(() => validateJobsRecord(jobOperationSchema, { ...operation, version: 2 })).toThrowError(
				expect.objectContaining({ code: 'store-corrupt' }),
			)
			expect(() =>
				validateJobsRecord(jobOperationSchema, { ...operation, payload: { ...operation.payload, version: 2 } }),
			).toThrowError(expect.objectContaining({ code: 'store-corrupt' }))
		})
	})
}
