import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, mkdir, open, realpath } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import { Repo, type RepoSurface } from 'equipped/orm'
import { JsonAdapter } from 'equipped/orm/adapters/json'
import { tryLock, unlock } from 'fs-native-extensions'
import { PipeError, v } from 'valleyed'

import type { JobsBootstrap } from './bootstrap.ts'
import { provePublishedCreateOwnership, assertCreateLoadedCommands } from './coordination.ts'
import { validateJobPaths } from './definition.ts'
import { JobsError, jobsError, type JobsErrorCode } from './errors.ts'
import { readFinalizedCreateReceipt, type FinalizedCreateReceipt } from './models.ts'
import {
	jobOperationSchema,
	jobSchema,
	jobDefinitionTombstoneSchema,
	jobsSchemas,
	jobsStoreSchema,
	namespacePipe,
	type JobDefinition,
	type JobOperationRecord,
	type JobRecord,
	type JobsRecord,
	type JobsSchema,
	type JobsStoreRecord,
	type OperationPayload,
	validateCreateOperationPayload,
	validateJobsRecord,
	validateLookupId,
	validateOperationPayload,
	validateEditDefinitionFinalizationProof,
	validateDeleteDefinitionFinalizationProof,
	validateEditOperationPayload,
	validateOperationOutcome,
	validateOperationTransition,
	readCreateEffectClaim,
	validJobsRequestId,
	validateCreateEffectClaimInput,
	validateCreateEffectPhaseTransition,
	validateCreateJournalTransition,
	validateCreateReloadBegin,
	validateCreateReloadTransition,
	type CreatePublicationJournal,
	type CreateEffectClaim,
	type CreateDispatchBinding,
	validateCreateDispatchBinding,
	validateCreateDispatchReservation,
	readStopCommandControl,
	type StopCommandControl,
	type StopPhysicalBinding,
	validateOwnedStopSpec,
} from './models.ts'
import { reloadJournaledCreate, type CreateFinalizationExecutors, type CreateFinalizationResult } from './operations.ts'
import { observeDispatchManagers } from './systemd.ts'

type JobsRepositoryOptions = JobsBootstrap & { initialize?: boolean; now?: () => Date; newId?: () => string }
type JobsRepositoryIdentity = { stateFile: string; storeId: string }
type JobView = JobRecord & { isEligible: boolean }

function fail(code: JobsErrorCode, message: string, cause?: unknown): never {
	throw new JobsError(code, message, cause === undefined ? undefined : { cause })
}

function assertNoCreateTerminalInput(outcome: unknown): void {
	if (outcome && typeof outcome === 'object' && Reflect.get(outcome, 'result') === 'create-finalized')
		fail('operation-conflict', 'Only the controlled Create finalizer may mint terminal authority.')
}

function readOrdinaryOperationOutcome(outcome: unknown): ReturnType<typeof validateOperationOutcome> {
	assertNoCreateTerminalInput(outcome)
	const supplied = structuredClone(validateOperationOutcome(outcome))
	assertNoCreateTerminalInput(supplied)
	return supplied
}

function assertPrivateUmask(): void {
	const mask = process.umask()
	if ((mask & 0o077) !== 0o077 || (mask & 0o600) !== 0)
		fail(
			'permission-denied',
			'Machine jobs writes require a process umask that denies group/other access while retaining owner read/write access.',
		)
}

function strictRecord<S extends JobsSchema>(schema: S, value: unknown): JobsRecord<S> {
	try {
		return validateJobsRecord(schema, value)
	} catch (error) {
		if (error instanceof JobsError && error.code === 'store-corrupt') fail('store-corrupt', error.message, error)
		throw error
	}
}

function validatePk(schema: JobsSchema, id: string): void {
	if (schema === jobOperationSchema || schema === jobDefinitionTombstoneSchema) {
		try {
			validateLookupId(schema, id)
		} catch (error) {
			if (error instanceof JobsError) fail('invalid-request-id', error.message, error)
			throw error
		}
	} else {
		try {
			validateLookupId(schema, id)
		} catch (error) {
			if (error instanceof JobsError) fail('invalid-job-reference', error.message, error)
			throw error
		}
	}
}

function canonicalJson(value: unknown): string {
	if (value === null || typeof value !== 'object') return JSON.stringify(value) ?? 'null'
	if (Array.isArray(value)) return `[${value.map((item) => canonicalJson(item)).join(',')}]`
	return `{${Object.entries(value)
		.sort(([left], [right]) => left.localeCompare(right))
		.map(([key, child]) => `${JSON.stringify(key)}:${canonicalJson(child)}`)
		.join(',')}}`
}

async function verifyParents(filePath: string, create: boolean): Promise<void> {
	const parent = dirname(filePath)
	const components = parent.split('/').filter(Boolean)
	let current = ''
	const checked = new Map<string, { dev: number; ino: number; physicalPath: string }>()
	let firstMissing = components.length

	for (let index = 0; index < components.length; index += 1) {
		current += `/${components[index]}`
		let info
		try {
			info = await lstat(current)
		} catch (error) {
			if (!(error instanceof Error && 'code' in error && error.code === 'ENOENT'))
				fail('permission-denied', `Cannot safely inspect jobs store parent '${current}'.`, error)
			firstMissing = index
			break
		}
		if (info.isSymbolicLink() || !info.isDirectory())
			fail('permission-denied', `Jobs store parent '${current}' is not a physical directory.`)
		if (info.uid !== process.getuid?.() && (info.mode & 0o002) !== 0 && (info.mode & 0o1000) === 0)
			fail('permission-denied', `Jobs store parent '${current}' is writable by unrelated users.`)
		checked.set(current, { dev: info.dev, ino: info.ino, physicalPath: await realpath(current) })
	}

	if (firstMissing < components.length) {
		if (!create) fail('permission-denied', `Jobs store parent '${parent}' is absent; read-only access will not create directories.`)
		current = `/${components.slice(0, firstMissing).join('/')}`
		for (let index = firstMissing; index < components.length; index += 1) {
			current += `/${components[index]}`
			try {
				await mkdir(current, { mode: 0o700 })
			} catch (error) {
				fail('permission-denied', `Cannot create private jobs store parent '${current}'.`, error)
			}
			let info
			try {
				info = await lstat(current)
			} catch (error) {
				fail('permission-denied', `Cannot safely recheck created jobs store parent '${current}'.`, error)
			}
			if (info.isSymbolicLink() || !info.isDirectory() || info.uid !== process.getuid?.() || (info.mode & 0o077) !== 0)
				fail('permission-denied', `Created jobs store parent '${current}' is not a private current-user directory.`)
			const physicalPath = await realpath(current)
			const repeated = await lstat(current)
			if (
				repeated.isSymbolicLink() ||
				!repeated.isDirectory() ||
				repeated.dev !== info.dev ||
				repeated.ino !== info.ino ||
				(await realpath(current)) !== physicalPath
			)
				fail('permission-denied', `Created jobs store parent '${current}' changed physical identity during admission.`)
			checked.set(current, { dev: info.dev, ino: info.ino, physicalPath })
		}
	}

	const info = await lstat(parent)
	if (info.isSymbolicLink() || !info.isDirectory() || info.uid !== process.getuid?.() || (info.mode & 0o077) !== 0)
		fail('permission-denied', `Jobs store parent '${parent}' must be owned by this OS user and private (0700).`)
	for (const [directory, identity] of checked) {
		const repeated = await lstat(directory)
		if (
			repeated.isSymbolicLink() ||
			!repeated.isDirectory() ||
			repeated.dev !== identity.dev ||
			repeated.ino !== identity.ino ||
			(await realpath(directory)) !== identity.physicalPath
		)
			fail('permission-denied', `Jobs store parent '${directory}' changed physical identity during admission.`)
	}
}

async function assertKnownEquippedMetadata(adapter: JsonAdapter): Promise<void> {
	const tables = await adapter.introspect()
	const allowed = new Set<string>(jobsSchemas.map((schema) => schema.name))
	for (const table of tables)
		if (!allowed.has(table.name)) fail('store-foreign', `Equipped JSON adapter reports foreign table '${table.name}'.`)
}

async function checkBackingFile(filePath: string, create: boolean): Promise<void> {
	await verifyParents(filePath, create)
	try {
		const info = await lstat(filePath)
		if (
			info.isSymbolicLink() ||
			!info.isFile() ||
			info.uid !== process.getuid?.() ||
			info.nlink !== 1 ||
			(info.mode & 0o077) !== 0 ||
			(info.mode & 0o400) === 0
		)
			fail('permission-denied', `Jobs store '${filePath}' must be a private current-user regular file with one link.`)
		if ((await realpath(filePath)) !== filePath)
			fail('permission-denied', 'Jobs store path must preserve its exact literal physical identity.')
	} catch (error) {
		if (error instanceof JobsError) throw error
		if (error instanceof Error && 'code' in error && error.code === 'ENOENT') {
			if (create) return
			throw jobsError('store-unsupported', `Machine jobs store '${filePath}' is absent; no records were created.`)
		}
		fail('permission-denied', `Cannot inspect machine jobs file '${filePath}'.`, error)
	}
}
export class JobsRepository {
	readonly #adapter: JsonAdapter
	readonly #repo: RepoSurface<JsonAdapter>
	readonly #clock: () => Date
	readonly #id: () => string
	readonly #identity: JobsRepositoryIdentity
	#closed = false

	private constructor(adapter: JsonAdapter, stateFile: string, clock: () => Date, id: () => string) {
		this.#adapter = adapter
		this.#repo = Repo.from(adapter)
			.resolve((name: string) => ({ table: name }))
			.build()
		this.#clock = clock
		this.#id = id
		this.#identity = { stateFile, storeId: '' }
	}

	static async open(options: JobsRepositoryOptions): Promise<JobsRepository> {
		if (options.initialize) assertPrivateUmask()
		await checkBackingFile(options.stateFile, options.initialize === true)
		const repository = new JobsRepository(
			JsonAdapter.create({ filePath: options.stateFile }),
			options.stateFile,
			options.now ?? (() => new Date()),
			options.newId ?? randomUUID,
		)
		try {
			await repository.#adapter.connect()
			await assertKnownEquippedMetadata(repository.#adapter)
			await repository.#verifyContents()
			const marker = await repository.#findMarker()
			if (!marker && options.initialize) await repository.initialize()
			else if (marker) await repository.getStore()
			return repository
		} catch (error) {
			await repository.close().catch(() => undefined)
			if (error instanceof JobsError) throw error
			throw new JobsError('store-corrupt', `Cannot safely open machine jobs store '${options.stateFile}'.`, { cause: error })
		}
	}

	get identity(): JobsRepositoryIdentity {
		return this.#identity
	}

	async close(): Promise<void> {
		if (this.#closed) return
		this.#closed = true
		await this.#adapter.disconnect()
	}

	async initialize(): Promise<JobsStoreRecord> {
		this.#assertOpen()
		assertPrivateUmask()
		const marker = await this.#repo.session(async () => {
			await this.#verifyContents()
			const existing = await this.#findMarker()
			if (existing) return existing
			for (const schema of jobsSchemas) {
				if (schema !== jobsStoreSchema && (await this.#repo.on(schema).all().count()) !== 0)
					fail('store-foreign', `Cannot initialize store containing '${schema.name}' records without marker.`)
			}
			const created = this.#admit(jobsStoreSchema, {
				id: 'singleton',
				formatVersion: 1,
				storeId: this.#id(),
				stateFile: this.#identity.stateFile,
				createdAt: this.#now(),
			})
			await this.#repo.on(jobsStoreSchema).one().create(created)
			return created
		})
		await this.#assertPrivateFile()
		return marker
	}

	async getStore(): Promise<JobsStoreRecord> {
		this.#assertOpen()
		const marker = await this.#findMarker()
		if (!marker) fail('store-unsupported', 'Machine jobs store has no format marker. No implicit initialize/repair is permitted.')
		if (marker.stateFile !== this.#identity.stateFile)
			fail('store-foreign', 'Machine store is bound to a different literal state-file path.')
		this.#identity.storeId = marker.storeId
		return marker
	}

	async list(namespace: string, allNamespaces = false): Promise<JobView[]> {
		const store = await this.getStore()
		const label = this.#namespace(namespace)
		const rows = (await this.#repo.on(jobSchema).all().find()).map((row) => this.#admit(jobSchema, row))
		return rows
			.filter((job) => job.storeId === store.storeId && (allNamespaces || job.namespace === label))
			.sort((a, b) => a.namespace.localeCompare(b.namespace) || a.name.localeCompare(b.name))
			.map((job) => ({ ...job, isEligible: job.eligible }))
	}

	async show(namespace: string, idOrName: string): Promise<JobView> {
		return { ...(await this.#findJob(namespace, idOrName)), isEligible: (await this.#findJob(namespace, idOrName)).eligible }
	}

	async create(
		namespace: string,
		input: JobDefinition,
		requestId: string,
	): Promise<{ job: JobView; operation: JobOperationRecord; replayed: boolean }> {
		this.#validateRequestId(requestId)
		const label = this.#namespace(namespace)
		const payload = validateCreateOperationPayload({ version: 1, kind: 'create', namespace: label, definition: input })
		const prior = await this.#replay(requestId, payload)
		if (prior) {
			if (!prior.operation.jobId) fail('store-corrupt', 'Create request has no bound job UUID.')
			const job = await this.#findJobById(prior.operation.jobId)
			return { job: { ...job, isEligible: job.eligible }, operation: prior.operation, replayed: true }
		}
		const definition = await validateJobPaths(payload.definition)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const store = await this.getStore()
			const replay = await this.#replay(requestId, payload)
			if (replay) {
				if (!replay.operation.jobId) fail('store-corrupt', 'Create request has no bound job UUID.')
				return { job: await this.#findJobById(replay.operation.jobId), operation: replay.operation, replayed: true }
			}
			const currentOperation = await this.#readOperation(requestId)
			if (currentOperation) fail('request-conflict', `Request ID '${requestId}' is already reserved.`)
			if (await this.#nameConflict(store.storeId, label, definition.name))
				fail('job-conflict', `Job '${label}/${definition.name}' already exists.`)
			const jobId = this.#id()
			validatePk(jobSchema, jobId)
			if (await this.#repo.on(jobSchema).one().id(jobId).find())
				fail('job-conflict', `Generated job UUID '${jobId}' already exists; no row was overwritten.`)
			const job = this.#admit(jobSchema, {
				id: jobId,
				storeId: store.storeId,
				namespace: label,
				...definition,
				createdAt: this.#now(),
				definitionVersion: 1,
				generation: 0,
				eligible: false,
				currentInvocationId: null,
				currentBootId: null,
			})
			const operation = this.#newOperation(requestId, payload, job.id, null)
			await this.#insertOperation(operation)
			await this.#repo.on(jobSchema).one().create(job)
			return { job, operation, replayed: false }
		})
		await this.#assertPrivateFile()
		return { ...result, job: { ...result.job, isEligible: result.job.eligible } }
	}

	async edit(
		namespace: string,
		idOrName: string,
		expected: Pick<JobRecord, 'definitionVersion' | 'generation'>,
		input: JobDefinition,
		requestId: string,
	): Promise<{ job: JobRecord | null; operation: JobOperationRecord; replayed: boolean }> {
		this.#validateRequestId(requestId)
		const label = this.#namespace(namespace)
		const operation = await this.#readOperation(requestId)
		if (operation && operation.payload.kind !== 'edit')
			fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
		if (operation?.payload.kind === 'edit') {
			if (!operation.jobId) fail('store-corrupt', 'Edit request has no bound job UUID.')
			const replayPayload = validateEditOperationPayload({
				version: 1,
				kind: 'edit',
				jobId: operation.jobId,
				expectedDefinitionVersion: expected.definitionVersion,
				expectedGeneration: expected.generation,
				definition: input,
			})
			if (canonicalJson(operation.payload) !== canonicalJson(replayPayload))
				fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
			const job = await this.#readJob(operation.jobId)
			if (job) {
				if (job.storeId !== this.#identity.storeId || job.namespace !== label || (job.id !== idOrName && job.name !== idOrName))
					fail('request-conflict', `Request ID '${requestId}' is bound to a different job reference, namespace, or store.`)
				return { job, operation, replayed: true }
			}
			if (await this.#readDeletedJob(operation.jobId, operation.requestId, label, idOrName))
				return { job: null, operation, replayed: true }
			fail('store-corrupt', `Edit operation '${requestId}' has neither a current job nor a matching deletion tombstone.`)
		}
		const old = await this.#findJob(label, idOrName)
		const payload = validateEditOperationPayload({
			version: 1,
			kind: 'edit',
			jobId: old.id,
			expectedDefinitionVersion: expected.definitionVersion,
			expectedGeneration: expected.generation,
			definition: input,
		})
		await validateJobPaths(payload.definition)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			await this.getStore()
			const replay = await this.#replayForJob(requestId, payload, label, idOrName)
			if (replay) return { job: replay.job, operation: replay.operation, replayed: true }
			const current = await this.#readJob(old.id)
			if (!current) fail('job-not-found', `Job '${old.id}' no longer exists.`)
			this.#assertExpected(current, expected)
			if (current.eligible) fail('operation-conflict', 'Stopped and ineligible job required for definition edit.')
			await this.#assertNoClaimedCreate(current.id)
			const competingOperation = (await this.#repo.on(jobOperationSchema).all().find())
				.map((row) => this.#admit(jobOperationSchema, row))
				.find(
					(candidate) =>
						candidate.jobId === current.id &&
						candidate.state === 'pending' &&
						['edit', 'delete', 'start', 'stop'].includes(candidate.payload.kind),
				)
			if (competingOperation) fail('operation-conflict', 'A competing job mutation is already pending.')
			if (await this.#nameConflict(current.storeId, current.namespace, payload.definition.name, current.id))
				fail('job-conflict', `Job name '${payload.definition.name}' is already used in this namespace.`)
			try {
				this.#admit(jobSchema, { ...current, ...payload.definition, definitionVersion: current.definitionVersion + 1 })
			} catch (error) {
				if (error instanceof JobsError && error.code === 'store-corrupt' && error.message.includes('definitionVersion:'))
					fail('operation-conflict', 'Job definition version counter is exhausted; no edit operation was reserved.', error)
				throw error
			}
			const operation = this.#newOperation(requestId, payload, current.id, current.generation)
			await this.#insertOperation(operation)
			return { job: current, operation, replayed: false }
		})
		await this.#assertPrivateFile()
		return result
	}

	async delete(
		namespace: string,
		idOrName: string,
		expected: Pick<JobRecord, 'definitionVersion' | 'generation'>,
		requestId: string,
	): Promise<{ job: JobRecord | null; operation: JobOperationRecord; replayed: boolean }> {
		this.#validateRequestId(requestId)
		const label = this.#namespace(namespace)
		const prior = await this.#readOperation(requestId)
		if (prior && prior.payload.kind !== 'delete')
			fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
		if (prior?.payload.kind === 'delete') {
			const payload = validateOperationPayload({
				version: 1,
				kind: 'delete',
				jobId: prior.jobId!,
				expectedDefinitionVersion: expected.definitionVersion,
				expectedGeneration: expected.generation,
			})
			if (canonicalJson(prior.payload) !== canonicalJson(payload))
				fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
			const job = await this.#readJob(prior.jobId!)
			if (job) {
				if (job.storeId !== this.#identity.storeId || job.namespace !== label || (job.id !== idOrName && job.name !== idOrName))
					fail('request-conflict', `Request ID '${requestId}' is bound to a different job reference, namespace, or store.`)
				return { job, operation: prior, replayed: true }
			}
			if (await this.#readDeletedJob(prior.jobId!, prior.requestId, label, idOrName))
				return { job: null, operation: prior, replayed: true }
			fail('store-corrupt', `Delete operation '${requestId}' has no matching deletion tombstone.`)
		}
		const found = await this.#findJob(label, idOrName)
		const payload = validateOperationPayload({
			version: 1,
			kind: 'delete',
			jobId: found.id,
			expectedDefinitionVersion: expected.definitionVersion,
			expectedGeneration: expected.generation,
		})
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			await this.getStore()
			const replay = await this.#replayForJob(requestId, payload, label, idOrName)
			if (replay) return { job: replay.job, operation: replay.operation, replayed: true }
			const current = await this.#readJob(found.id)
			if (!current) fail('job-not-found', `Job '${found.id}' no longer exists.`)
			this.#assertExpected(current, expected)
			if (current.eligible) fail('operation-conflict', 'Stopped and ineligible job required for definition deletion.')
			await this.#assertNoClaimedCreate(current.id)
			const deletionMutation = (await this.#repo.on(jobOperationSchema).all().find())
				.map((row) => this.#admit(jobOperationSchema, row))
				.find((candidate) => candidate.jobId === current.id && candidate.state === 'pending' && candidate.payload.kind === 'delete')
			if (deletionMutation && deletionMutation.requestId !== requestId)
				fail('operation-conflict', 'A competing delete mutation is already pending.')
			const operation = this.#newOperation(requestId, payload, current.id, current.generation)
			await this.#insertOperation(operation)
			return { job: current, operation, replayed: false }
		})
		await this.#assertPrivateFile()
		return result
	}

	async reserveControl(
		namespace: string,
		idOrName: string,
		action: 'start' | 'stop',
		expected: Pick<JobRecord, 'definitionVersion' | 'generation'>,
		requestId: string,
	): Promise<{ job: JobView; operation: JobOperationRecord; replayed: boolean }> {
		this.#validateRequestId(requestId)
		const label = this.#namespace(namespace)
		const prior = await this.#readOperation(requestId)
		if (prior) {
			if (prior.payload.kind !== action || !prior.jobId)
				fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
			const payload = validateOperationPayload({
				version: 1,
				kind: action,
				jobId: prior.jobId,
				expectedDefinitionVersion: expected.definitionVersion,
				expectedGeneration: expected.generation,
			})
			if (canonicalJson(prior.payload) !== canonicalJson(payload))
				fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
			const job = await this.#readJob(prior.jobId)
			if (!job || job.storeId !== this.#identity.storeId || job.namespace !== label || (job.id !== idOrName && job.name !== idOrName))
				fail('request-conflict', `Request ID '${requestId}' is bound to a different job reference, namespace, or store.`)
			return { job: { ...job, isEligible: job.eligible }, operation: prior, replayed: true }
		}
		const found = await this.#findJob(label, idOrName)
		const payload = validateOperationPayload({
			version: 1,
			kind: action,
			jobId: found.id,
			expectedDefinitionVersion: expected.definitionVersion,
			expectedGeneration: expected.generation,
		})
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			await this.getStore()
			const replay = await this.#replayForJob(requestId, payload, label, idOrName)
			if (replay) return { job: replay.job, operation: replay.operation, replayed: true }
			const current = await this.#readJob(found.id)
			if (!current) fail('job-not-found', `Job '${found.id}' no longer exists.`)
			this.#assertExpected(current, expected)
			await this.#assertNoClaimedCreate(current.id)
			let next: JobRecord
			try {
				next = this.#admit(jobSchema, {
					...current,
					generation: current.generation + 1,
					eligible: action === 'start',
					currentInvocationId: null,
					currentBootId: null,
				})
			} catch (error) {
				if (error instanceof JobsError && error.code === 'store-corrupt' && error.message.includes('generation:'))
					fail('operation-conflict', 'Job generation counter is exhausted; no control operation was reserved.', error)
				throw error
			}
			const generation = next.generation
			const operation = this.#newOperation(requestId, payload, current.id, generation)
			await this.#repo.on(jobSchema).one().id(current.id).update(this.#withoutPk(jobSchema, next))
			await this.#insertOperation(operation)
			return { job: next, operation, replayed: false }
		})
		await this.#assertPrivateFile()
		return { ...result, job: { ...result.job, isEligible: result.job.eligible } }
	}
	async readPendingStop(expected: JobOperationRecord): Promise<{ operation: JobOperationRecord; job: JobRecord }> {
		const supplied = validateJobsRecord(jobOperationSchema, expected)
		return this.#repo.session(() => this.#readPendingStop(supplied))
	}

	async #readPendingStop(expected: JobOperationRecord): Promise<{ operation: JobOperationRecord; job: JobRecord }> {
		const store = await this.getStore()
		const operation = await this.getOperation(expected.requestId)
		if (
			operation.payload.kind !== 'stop' ||
			operation.state !== 'pending' ||
			!operation.jobId ||
			operation.storeId !== store.storeId ||
			expected.storeId !== store.storeId ||
			!isDeepStrictEqual({ ...operation, outcome: null, updatedAt: expected.updatedAt }, { ...expected, outcome: null })
		)
			fail('operation-conflict', 'Stop requires its exact canonical pending reservation in the current store.')
		const job = await this.#readJob(operation.jobId)
		if (
			!job ||
			job.eligible ||
			job.definitionVersion !== operation.payload.expectedDefinitionVersion ||
			job.generation !== operation.generation ||
			job.generation !== operation.payload.expectedGeneration + 1
		)
			fail('stale-operation', 'Stop reservation no longer owns the current ineligible definition and generation.')
		await this.#assertNoClaimedCreate(job.id)
		await this.#assertJobMutationAvailable(job.id, operation.requestId, ['edit', 'delete', 'start', 'stop'])
		const control = readStopCommandControl(operation.outcome)
		if (operation.outcome !== null && !control) fail('operation-conflict', 'Stop has an incompatible durable outcome.')
		if (
			control &&
			(control.requestId !== operation.requestId ||
				control.jobId !== job.id ||
				control.storeId !== store.storeId ||
				control.stateFile !== store.stateFile ||
				control.definitionVersion !== job.definitionVersion ||
				control.generation !== job.generation)
		)
			fail('operation-conflict', 'Stop command intent has a different durable binding.')
		return { operation, job }
	}

	async beginStopCommand(
		expected: JobOperationRecord,
		physical: StopPhysicalBinding,
	): Promise<{ dispatched: boolean; control: StopCommandControl }> {
		const supplied = validateJobsRecord(jobOperationSchema, expected)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const current = await this.#readPendingStop(supplied)
			this.#assertStopCommandMutationAvailable()
			const existing = readStopCommandControl(current.operation.outcome)
			if (existing) return { dispatched: false, control: existing }
			if (!isDeepStrictEqual(current.operation, supplied)) fail('stale-operation', 'Stop reservation changed before command intent.')
			const outcome = validateOperationOutcome({
				result: 'stop-command-control',
				status: 'started',
				requestId: supplied.requestId,
				attemptId: this.#id(),
				storeId: supplied.storeId,
				stateFile: this.#identity.stateFile,
				jobId: current.job.id,
				definitionVersion: current.job.definitionVersion,
				generation: current.job.generation,
				physical,
			})
			const next = this.#admit(jobOperationSchema, { ...current.operation, outcome, updatedAt: this.#now() })
			await this.#repo.on(jobOperationSchema).one().id(supplied.requestId).update(this.#withoutPk(jobOperationSchema, next))
			return { dispatched: true, control: readStopCommandControl(outcome)! }
		})
		await this.#assertPrivateFile()
		return result
	}

	async readOwnedStopDefinition(
		expected: JobOperationRecord,
		value: unknown,
		physical: StopPhysicalBinding,
		runtime: ReturnType<typeof validateCreateDispatchBinding>['runtime'],
	): Promise<void> {
		const supplied = validateJobsRecord(jobOperationSchema, expected)
		const spec = validateOwnedStopSpec(value)
		await this.#repo.session(async () => {
			const current = await this.#readPendingStop(supplied)
			const create = await this.getOperation(spec.requestId)
			const claim = readCreateEffectClaim(create.outcome)
			if (!claim) fail('operation-conflict', 'Stop requires authentic recorded Create publication authority.')
			this.#assertCreateReloadBinding(claim, create, current.job)
			if (claim.workerDispatch) this.#assertCreateDispatchBinding(claim.workerDispatch.binding, claim, create, current.job)
			const specEntry = claim.journal?.spec
			const unitEntry = claim.journal?.unit
			if (
				!specEntry?.receipt ||
				!unitEntry?.receipt ||
				!isDeepStrictEqual(spec.claim, {
					result: claim.result,
					requestId: claim.requestId,
					claimId: claim.claimId,
					payloadDigest: claim.payloadDigest,
					phase: 'claimed',
				}) ||
				!isDeepStrictEqual(specEntry.intent.runtime, runtime) ||
				!isDeepStrictEqual(unitEntry.intent.runtime, runtime) ||
				!isDeepStrictEqual(physical, {
					unitFile: unitEntry.receipt.finalFile,
					specFile: specEntry.receipt.finalFile,
					unitDigest: unitEntry.receipt.sha256,
					specDigest: specEntry.receipt.sha256,
					unitDevice: unitEntry.receipt.device,
					unitInode: unitEntry.receipt.inode,
					specDevice: specEntry.receipt.device,
					specInode: specEntry.receipt.inode,
				})
			)
				fail('operation-conflict', 'Stop requires the exact durable Create claim, journaled physical receipts and pinned runtime.')
			if (
				spec.storeId !== this.#identity.storeId ||
				spec.stateFile !== this.#identity.stateFile ||
				spec.jobId !== current.job.id ||
				spec.namespace !== current.job.namespace ||
				spec.requestId !== spec.claim.requestId ||
				create.payload.kind !== 'create' ||
				create.jobId !== current.job.id ||
				create.payload.namespace !== spec.namespace ||
				create.generation !== null ||
				canonicalJson(create.payload.definition) !== canonicalJson(spec.definition) ||
				spec.claim.payloadDigest !== createHash('sha256').update(canonicalJson(create.payload)).digest('hex') ||
				current.job.definitionVersion !== spec.initialDefinitionVersion ||
				!isDeepStrictEqual(spec.definition, {
					name: current.job.name,
					command: current.job.command,
					cwd: current.job.cwd,
					env: current.job.env,
					secretFiles: current.job.secretFiles,
				})
			)
				fail(
					'operation-conflict',
					'Stop physical specification must bind the unchanged repository definition and actual Create request.',
				)
			fail('operation-conflict', 'Stop requires publication-owner Create completion; no finalized authority admission is available.')
		})
	}

	async recordStopCommand(
		expected: JobOperationRecord,
		prior: StopCommandControl,
		outcome: StopCommandControl,
	): Promise<StopCommandControl> {
		assertNoCreateTerminalInput(outcome)
		const supplied = validateJobsRecord(jobOperationSchema, expected)
		const nextOutcome = validateOperationOutcome(outcome)
		const nextControl = readStopCommandControl(nextOutcome)
		if (
			!nextControl ||
			prior.status !== 'started' ||
			nextControl.status === 'started' ||
			!isDeepStrictEqual({ ...nextControl, status: 'started', response: undefined }, { ...prior, response: undefined })
		)
			fail('operation-conflict', 'Stop command result must retain the one-use immutable intent.')
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const current = await this.#readPendingStop(supplied)
			this.#assertStopCommandMutationAvailable()
			if (!isDeepStrictEqual(current.operation.outcome, prior))
				fail('stale-operation', 'Stop command intent changed during dispatch.')
			const next = this.#admit(jobOperationSchema, { ...current.operation, outcome: nextOutcome, updatedAt: this.#now() })
			await this.#repo.on(jobOperationSchema).one().id(supplied.requestId).update(this.#withoutPk(jobOperationSchema, next))
			return nextControl
		})
		await this.#assertPrivateFile()
		return result
	}

	async readFinalizedCreateAuthority(input: unknown): Promise<{ operation: JobOperationRecord; receipt: FinalizedCreateReceipt } | null> {
		const binding = validateCreateDispatchBinding(input)
		return this.#repo.session(async () => {
			const operation = await this.getOperation(binding.requestId)
			if (operation.outcome?.result !== 'create-finalized') return null
			const receipt = readFinalizedCreateReceipt(operation.outcome)
			if (
				!receipt ||
				operation.state !== 'completed' ||
				operation.payload.kind !== 'create' ||
				operation.generation !== null ||
				operation.storeId !== this.#identity.storeId ||
				operation.jobId !== binding.jobId ||
				!isDeepStrictEqual(receipt.claim.workerDispatch?.binding, binding)
			)
				fail('operation-conflict', 'Terminal Create authority is malformed or bound to another operation.')
			const historicalJob = { id: binding.jobId }
			this.#assertCreateReloadBinding(receipt.claim, operation, historicalJob)
			this.#assertCreateDispatchBinding(binding, receipt.claim, operation, historicalJob)
			if (
				receipt.claim.payloadDigest !== createHash('sha256').update(canonicalJson(operation.payload)).digest('hex') ||
				!isDeepStrictEqual(
					receipt.claim.reload?.status === 'succeeded' ? receipt.claim.reload.observation : null,
					receipt.proof.observation,
				)
			)
				fail('operation-conflict', 'Terminal Create receipt changed its original claim or immutable physical binding.')
			assertCreateLoadedCommands(receipt.proof)
			return structuredClone({ operation, receipt })
		})
	}

	async finalizeCreateEffect(input: unknown, executors: CreateFinalizationExecutors): Promise<CreateFinalizationResult> {
		const binding = validateCreateDispatchBinding(input)
		if (
			!executors ||
			!['reload', 'show', 'managers', 'configuration'].every((key) => typeof Reflect.get(executors, key) === 'function')
		)
			fail('operation-conflict', 'Create finalization requires explicit fixed command proof executors.')
		const owned = {
			reload: executors.reload,
			show: executors.show,
			managers: executors.managers,
			configuration: executors.configuration,
		}
		const replay = await this.readFinalizedCreateAuthority(binding)
		if (replay) return { status: 'finalized', ...replay, replayed: true }
		const current = await this.readExistingCreateEffectClaim(binding.requestId, binding.claimId)
		if (!isDeepStrictEqual(current.claim.workerDispatch?.binding, binding))
			fail('operation-conflict', 'Finalizing worker lacks its authentic dispatch.')
		if (!(await observeDispatchManagers(owned.managers)))
			return { status: 'held', operation: await this.getOperation(binding.requestId) }
		const admitted = await this.claimCreateWorker(binding)
		if (!admitted.claimed) return { status: 'held', operation: await this.getOperation(binding.requestId) }
		let proof: import('./coordination.ts').CreateOwnershipProof
		let expected: CreateEffectClaim
		try {
			const reloaded = await reloadJournaledCreate(
				this,
				{
					requestId: binding.requestId,
					claimId: binding.claimId,
					privateSpecRoot: binding.privateSpecRoot,
					privateUnitRoot: binding.privateUnitRoot,
					runtime: binding.runtime,
				},
				owned,
			)
			if (reloaded.status !== 'reloaded') {
				await this.recordCreateWorkerStage(binding, 'held')
				return { status: 'held', operation: await this.getOperation(binding.requestId) }
			}
			expected = await this.recordCreateWorkerStage(binding, 'reloaded')
			proof = await provePublishedCreateOwnership(this, binding, owned)
		} catch {
			const latest = await this.readExistingCreateEffectClaim(binding.requestId, binding.claimId)
			if (latest.claim.workerDispatch?.worker === 'claimed') await this.recordCreateWorkerStage(binding, 'held')
			return { status: 'held', operation: await this.getOperation(binding.requestId) }
		}
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const latest = await this.readExistingCreateEffectClaim(binding.requestId, binding.claimId)
			this.#assertCreateDispatchBinding(binding, latest.claim, latest.operation, latest.job)
			if (
				!isDeepStrictEqual(
					{ ...expected, workerDispatch: { ...expected.workerDispatch!, launch: latest.claim.workerDispatch!.launch } },
					latest.claim,
				)
			)
				fail('stale-operation', 'Finalizing Create claim changed across external proof awaits.')
			if (
				latest.claim.workerDispatch!.launch === 'failed' ||
				!isDeepStrictEqual(latest.claim.reload?.status === 'succeeded' ? latest.claim.reload.observation : null, proof.observation)
			)
				fail('operation-conflict', 'Finalizing Create lacks unchanged successful reload and launch authority.')
			const receipt = readFinalizedCreateReceipt({
				result: 'create-finalized',
				claim: latest.claim,
				initialDefinitionVersion: 1,
				initialGeneration: 0,
				launch: latest.claim.workerDispatch!.launch,
				proof,
			})
			if (!receipt) fail('operation-conflict', 'Invalid controlled Create terminal receipt.')
			const operation = this.#admitOperationTransition({
				...latest.operation,
				state: 'completed',
				outcome: receipt,
				updatedAt: this.#now(),
			})
			await this.#repo.on(jobOperationSchema).one().id(binding.requestId).update(this.#withoutPk(jobOperationSchema, operation))
			return { status: 'finalized' as const, operation, receipt, replayed: false }
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	async readExistingCreateEffectClaim(
		requestId: string,
		claimId: string,
	): Promise<{ store: JobsStoreRecord; job: JobView; operation: JobOperationRecord; claim: CreateEffectClaim; replayed: true }> {
		const input = validateCreateEffectClaimInput({ requestId, claimId })
		const admitted = await this.#repo.session(async () => {
			const store = await this.getStore()
			const operation = await this.#readOperation(input.requestId)
			if (!operation) fail('operation-not-found', `No service-control operation '${input.requestId}' exists.`)
			if (operation.storeId !== store.storeId)
				fail('store-foreign', `Operation '${input.requestId}' belongs to another machine jobs store.`)
			if (operation.payload.kind !== 'create' || !operation.jobId)
				fail('operation-conflict', 'Read-only Create claim admission requires a bound Create operation.')
			const row = await this.#repo.on(jobSchema).one().id(operation.jobId).find()
			if (!row) fail('store-corrupt', 'Create publication claim is not bound to its persisted job.')
			const job = this.#admit(jobSchema, row)
			if (job.storeId !== store.storeId || job.namespace !== operation.payload.namespace)
				fail('store-corrupt', 'Create publication claim is not bound to its persisted job.')
			const existing = await this.#admitPersistedCreateClaim(input, operation, job)
			if (!existing) fail('operation-conflict', 'Read-only Create claim admission requires an already-persisted claim.')
			if (operation.state !== 'pending' || operation.outcome?.result !== 'create-effect-claim')
				fail('operation-conflict', 'Read-only Create claim admission requires an active pending claim.')
			return { store, job, operation, claim: existing, replayed: true as const }
		})
		return structuredClone({
			...admitted,
			job: { ...admitted.job, isEligible: admitted.job.eligible },
		})
	}

	async claimCreateEffect(
		requestId: string,
		claimId: string,
	): Promise<{ job: JobView; operation: JobOperationRecord; claim: CreateEffectClaim; replayed: boolean }> {
		const input = validateCreateEffectClaimInput({ requestId, claimId })
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const store = await this.getStore()
			const operation = await this.#readOperation(input.requestId)
			if (!operation) fail('operation-not-found', `No service-control operation '${input.requestId}' exists.`)
			if (operation.storeId !== store.storeId) {
				fail('store-foreign', `Operation '${input.requestId}' belongs to another machine jobs store.`)
			}
			if (operation.payload.kind !== 'create' || !operation.jobId) {
				fail('operation-conflict', 'Create publication claim requires a bound Create operation.')
			}
			const row = await this.#repo.on(jobSchema).one().id(operation.jobId).find()
			if (!row) fail('store-corrupt', 'Create publication claim is not bound to its persisted job.')
			const job = this.#admit(jobSchema, row)
			if (job.storeId !== store.storeId || job.namespace !== operation.payload.namespace)
				fail('store-corrupt', 'Create publication claim is not bound to its persisted job.')
			if (operation.state === 'pending' && operation.outcome === null) this.#assertCreateClaimEligible(operation, job)
			const existing = await this.#admitPersistedCreateClaim(input, operation, job)
			if (existing) return { job, operation, claim: existing, replayed: true }
			if (operation.outcome !== null || operation.state !== 'pending')
				fail('operation-conflict', 'Create operation is not available for publication-claim admission.')
			await this.#validateCreateEffectClaim(operation, job)
			this.#assertCreateClaimEligible(operation, job)
			await this.#assertJobMutationAvailable(job.id, operation.requestId, ['edit', 'delete', 'start', 'stop'])
			const payloadDigest = createHash('sha256').update(canonicalJson(operation.payload)).digest('hex')
			const claim = readCreateEffectClaim({ ...input, result: 'create-effect-claim', payloadDigest, phase: 'claimed' })
			if (!claim) fail('operation-conflict', 'Invalid Create publication claim.')
			const claimed = this.#admit(jobOperationSchema, { ...operation, outcome: claim, updatedAt: this.#now() })
			await this.#repo.on(jobOperationSchema).one().id(input.requestId).update(this.#withoutPk(jobOperationSchema, claimed))
			return { job, operation: claimed, claim, replayed: false }
		})
		await this.#assertPrivateFile()
		return { ...result, job: { ...result.job, isEligible: result.job.eligible } }
	}
	async advanceCreateEffectPhase(
		input: unknown,
	): Promise<{ job: JobView; operation: JobOperationRecord; claim: CreateEffectClaim; replayed: boolean }> {
		const transition = validateCreateEffectPhaseTransition(input)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const store = await this.getStore()
			const operation = await this.#readOperation(transition.requestId)
			if (!operation) fail('operation-not-found', `No service-control operation '${transition.requestId}' exists.`)
			if (operation.storeId !== store.storeId)
				fail('store-foreign', `Operation '${transition.requestId}' belongs to another machine jobs store.`)
			if (operation.payload.kind !== 'create' || !operation.jobId)
				fail('operation-conflict', 'Create publication phase progression requires a bound Create operation.')
			const row = await this.#repo.on(jobSchema).one().id(operation.jobId).find()
			if (!row) fail('store-corrupt', 'Create publication claim is not bound to its persisted job.')
			const job = this.#admit(jobSchema, row)
			if (job.storeId !== store.storeId || job.namespace !== operation.payload.namespace)
				fail('store-corrupt', 'Create publication claim is not bound to its persisted job.')
			const claimInput = { requestId: transition.requestId, claimId: transition.claimId }
			const claim = await this.#admitPersistedCreateClaim(claimInput, operation, job)
			if (!claim) fail('operation-conflict', 'Create publication phase progression requires an existing persisted claim.')
			if (operation.state !== 'pending' || operation.outcome?.result !== 'create-effect-claim')
				fail('operation-conflict', 'Create publication phase progression requires an active pending claim.')
			if (claim.phase === transition.nextPhase) return { job, operation, claim, replayed: true }
			if (claim.phase !== transition.expectedPhase)
				fail('stale-operation', `Create publication claim is '${claim.phase}', expected '${transition.expectedPhase}'.`)
			const nextClaim = readCreateEffectClaim({ ...claim, phase: transition.nextPhase })
			if (!nextClaim) fail('operation-conflict', 'Invalid next Create publication phase.')
			this.#assertCreateJournalBinding(nextClaim, operation, job)
			const nextOperation = this.#admit(jobOperationSchema, { ...operation, outcome: nextClaim, updatedAt: this.#now() })
			await this.#repo
				.on(jobOperationSchema)
				.one()
				.id(transition.requestId)
				.update(this.#withoutPk(jobOperationSchema, nextOperation))
			return { job, operation: nextOperation, claim: nextClaim, replayed: false }
		})
		await this.#assertPrivateFile()
		return { ...result, job: { ...result.job, isEligible: result.job.eligible } }
	}

	async recordCreatePublicationArtifact(
		input: unknown,
	): Promise<{ claim: CreateEffectClaim; operation: JobOperationRecord; replayed: boolean }> {
		const transition = validateCreateJournalTransition(input)
		const expected = transition.expectedClaim
		const intent = transition.intent
		if (expected.phase !== 'publishing' || expected.requestId !== transition.requestId || expected.claimId !== transition.claimId)
			fail('operation-conflict', 'Journal transitions require the exact publishing claim.')
		const prior = expected.journal?.[intent.artifact]
		if (transition.receipt) {
			if (!prior || !isDeepStrictEqual(prior.intent, intent))
				fail('operation-conflict', 'Receipt requires the exact prior staging intent.')
			if (prior.receipt && !isDeepStrictEqual(prior.receipt, transition.receipt))
				fail('operation-conflict', 'Publication receipt is immutable.')
		} else if (prior && !isDeepStrictEqual(prior.intent, intent)) fail('operation-conflict', 'Publication intent is immutable.')
		const entry = transition.receipt ? { intent, receipt: transition.receipt } : (prior ?? { intent })
		const journal = { ...expected.journal, [intent.artifact]: entry } as CreatePublicationJournal
		const nextClaim = readCreateEffectClaim({ ...expected, journal })
		if (!nextClaim) fail('operation-conflict', 'Invalid next Create publication journal.')
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const admitted = await this.readExistingCreateEffectClaim(transition.requestId, transition.claimId)
			this.#assertCreateJournalBinding(nextClaim, admitted.operation, admitted.job)
			if (admitted.claim.phase !== 'publishing')
				fail('stale-operation', 'Publication journal can only be persisted in publishing phase.')
			if (isDeepStrictEqual(admitted.claim, nextClaim))
				return { claim: admitted.claim, operation: admitted.operation, replayed: true }
			if (!isDeepStrictEqual(admitted.claim, expected))
				fail('stale-operation', 'Create publication journal compare-and-swap snapshot changed.')
			const nextOperation = this.#admit(jobOperationSchema, { ...admitted.operation, outcome: nextClaim, updatedAt: this.#now() })
			await this.#repo
				.on(jobOperationSchema)
				.one()
				.id(transition.requestId)
				.update(this.#withoutPk(jobOperationSchema, nextOperation))
			return { claim: nextClaim, operation: nextOperation, replayed: false }
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	async readPreparedCreateDispatch(input: unknown): Promise<CreateEffectClaim> {
		const supplied = validateCreateDispatchReservation(input)
		return await this.#repo.session(async () => {
			const current = await this.readExistingCreateEffectClaim(supplied.binding.requestId, supplied.binding.claimId)
			this.#assertCreateDispatchBinding(supplied.binding, current.claim, current.operation, current.job)
			if (!isDeepStrictEqual(supplied.payload, current.operation.payload))
				fail('operation-conflict', 'Create dispatch payload changed.')
			if (current.claim.workerDispatch) {
				if (!isDeepStrictEqual(current.claim.workerDispatch.binding, supplied.binding))
					fail('operation-conflict', 'A different launch is already held.')
			} else if (
				!isDeepStrictEqual(current.claim, supplied.expectedClaim) ||
				current.claim.phase !== 'published' ||
				current.claim.reload
			)
				fail('stale-operation', 'Create dispatch requires the exact published claim without a reload attempt.')
			return current.claim
		})
	}

	async reserveCreateDispatch(input: unknown): Promise<{ claim: CreateEffectClaim; dispatched: boolean }> {
		const supplied = validateCreateDispatchReservation(input)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const current = await this.readExistingCreateEffectClaim(supplied.binding.requestId, supplied.binding.claimId)
			this.#assertCreateDispatchBinding(supplied.binding, current.claim, current.operation, current.job)
			if (!isDeepStrictEqual(supplied.payload, current.operation.payload))
				fail('operation-conflict', 'Create dispatch payload changed.')
			const { workerDispatch: _dispatch, reload: _reload, ...base } = current.claim
			const { workerDispatch: _expectedDispatch, reload: _expectedReload, ...expected } = supplied.expectedClaim
			if (!isDeepStrictEqual({ ...base, phase: 'published' }, { ...expected, phase: 'published' }))
				fail('stale-operation', 'Create dispatch claim snapshot changed.')
			if (current.claim.workerDispatch) {
				if (!isDeepStrictEqual(current.claim.workerDispatch.binding, supplied.binding))
					fail('operation-conflict', 'A different launch is already held.')
				return { claim: current.claim, dispatched: false }
			}
			if (current.claim.phase !== 'published' || current.claim.reload || !isDeepStrictEqual(current.claim, supplied.expectedClaim))
				fail('stale-operation', 'Create dispatch requires the exact published claim without a reload attempt.')
			const next = readCreateEffectClaim({
				...current.claim,
				workerDispatch: { binding: supplied.binding, launch: 'reserved', worker: 'unclaimed' },
			})
			if (!next) fail('operation-conflict', 'Invalid Create launch reservation.')
			await this.#writeCreateReload(current.operation, next)
			return { claim: next, dispatched: true }
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	async claimCreateWorker(input: unknown): Promise<{ claim: CreateEffectClaim; claimed: boolean }> {
		const binding = validateCreateDispatchBinding(input)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const current = await this.readExistingCreateEffectClaim(binding.requestId, binding.claimId)
			this.#assertCreateDispatchBinding(binding, current.claim, current.operation, current.job)
			const dispatch = current.claim.workerDispatch
			if (!dispatch || !isDeepStrictEqual(dispatch.binding, binding))
				fail('operation-conflict', 'Worker lacks the exact authorized launch.')
			if (dispatch.worker !== 'unclaimed' || dispatch.launch === 'failed') return { claim: current.claim, claimed: false }
			const next = readCreateEffectClaim({ ...current.claim, workerDispatch: { ...dispatch, worker: 'claimed' } })
			if (!next) fail('operation-conflict', 'Invalid Create worker claim.')
			await this.#writeCreateReload(current.operation, next)
			return { claim: next, claimed: true }
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	async recordCreateDispatchLaunch(input: unknown, status: 'unknown' | 'failed' | 'enqueued'): Promise<CreateEffectClaim> {
		return await this.#recordCreateDispatchState(input, 'launch', status)
	}

	async recordCreateWorkerStage(input: unknown, status: 'held' | 'reloaded'): Promise<CreateEffectClaim> {
		return await this.#recordCreateDispatchState(input, 'worker', status)
	}

	async #recordCreateDispatchState(input: unknown, field: 'launch' | 'worker', status: string): Promise<CreateEffectClaim> {
		const binding = validateCreateDispatchBinding(input)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const terminal = await this.readFinalizedCreateAuthority(binding)
			if (terminal) {
				if (field !== 'launch' || !['unknown', 'enqueued'].includes(status))
					fail('operation-conflict', 'Terminal Create permits only bound late launch acknowledgment metadata.')
				if (terminal.receipt.launch === status) return terminal.receipt.claim
				if (terminal.receipt.launch !== 'reserved') fail('stale-operation', 'Terminal launch acknowledgment is immutable.')
				const outcome = { ...terminal.receipt, launch: status }
				const operation = this.#admit(jobOperationSchema, { ...terminal.operation, outcome, updatedAt: this.#now() })
				await this.#repo.on(jobOperationSchema).one().id(binding.requestId).update(this.#withoutPk(jobOperationSchema, operation))
				return terminal.receipt.claim
			}

			const current = await this.readExistingCreateEffectClaim(binding.requestId, binding.claimId)
			this.#assertCreateDispatchBinding(binding, current.claim, current.operation, current.job)
			const dispatch = current.claim.workerDispatch
			if (!dispatch || !isDeepStrictEqual(dispatch.binding, binding)) fail('operation-conflict', 'Create launch binding changed.')
			if (dispatch[field] === status) return current.claim
			if (dispatch[field] !== (field === 'launch' ? 'reserved' : 'claimed'))
				fail('stale-operation', 'Create dispatch state is immutable after its one transition.')
			if (field === 'worker' && status === 'reloaded' && current.claim.phase !== 'reloaded')
				fail('operation-conflict', 'Worker has no reloaded evidence.')
			const next = readCreateEffectClaim({ ...current.claim, workerDispatch: { ...dispatch, [field]: status } })
			if (!next) fail('operation-conflict', 'Invalid Create dispatch transition.')
			await this.#writeCreateReload(current.operation, next)
			return next
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	#assertCreateDispatchBinding(
		binding: CreateDispatchBinding,
		claim: CreateEffectClaim,
		operation: JobOperationRecord,
		job: Pick<JobRecord, 'id'>,
	): void {
		const spec = claim.journal?.spec
		const unit = claim.journal?.unit
		if (
			!spec?.receipt ||
			!unit?.receipt ||
			!isDeepStrictEqual(
				{
					stateFile: binding.stateFile,
					storeId: binding.storeId,
					jobId: binding.jobId,
					requestId: binding.requestId,
					claimId: binding.claimId,
					payloadDigest: binding.payloadDigest,
					privateSpecRoot: binding.privateSpecRoot,
					privateUnitRoot: binding.privateUnitRoot,
					runtime: binding.runtime,
				},
				{
					stateFile: this.#identity.stateFile,
					storeId: operation.storeId,
					jobId: job.id,
					requestId: operation.requestId,
					claimId: claim.claimId,
					payloadDigest: claim.payloadDigest,
					privateSpecRoot: spec.intent.root,
					privateUnitRoot: unit.intent.root,
					runtime: unit.intent.runtime,
				},
			)
		)
			fail(
				'operation-conflict',
				'Create launch must bind the current published physical roots, runtime, store, job, request and claim.',
			)
	}

	async beginCreateReload(input: unknown): Promise<{ claim: CreateEffectClaim; dispatched: boolean }> {
		const supplied = validateCreateReloadBegin(input)
		if (
			supplied.expectedClaim.requestId !== supplied.requestId ||
			supplied.expectedClaim.claimId !== supplied.claimId ||
			supplied.expectedClaim.phase !== 'published' ||
			supplied.expectedClaim.reload
		)
			fail('operation-conflict', 'Reload reservation must identify its exact published claim without a prior attempt.')
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const current = await this.readExistingCreateEffectClaim(supplied.requestId, supplied.claimId)
			if (current.claim.reload) {
				const { reload: _reload, ...base } = current.claim
				const { reload: _expectedReload, ...expectedBase } = supplied.expectedClaim
				if (!isDeepStrictEqual({ ...base, phase: 'published' }, { ...expectedBase, phase: 'published' }))
					fail('stale-operation', 'Reload reservation claim snapshot changed.')
				return { claim: current.claim, dispatched: false }
			}
			if (current.claim.phase !== 'published' || !isDeepStrictEqual(current.claim, supplied.expectedClaim))
				fail('stale-operation', 'Reload reservation requires the exact published claim without a prior attempt.')
			const nextClaim = readCreateEffectClaim({
				...current.claim,
				phase: 'reloading',
				reload: { attemptId: supplied.attemptId, status: 'reserved' },
			})
			if (!nextClaim) fail('operation-conflict', 'Invalid reserved reload claim.')
			this.#assertCreateReloadBinding(nextClaim, current.operation, current.job)
			await this.#writeCreateReload(current.operation, nextClaim)
			return { claim: nextClaim, dispatched: true }
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	async recordCreateReload(input: unknown): Promise<{ claim: CreateEffectClaim; replayed: boolean }> {
		const supplied = validateCreateReloadTransition(input)
		const { expectedClaim: expected, nextClaim: next } = supplied
		const { reload: priorReload, phase: priorPhase, ...priorBase } = expected
		const { reload: nextReload, phase: nextPhase, ...nextBase } = next
		if (
			expected.requestId !== supplied.requestId ||
			expected.claimId !== supplied.claimId ||
			!isDeepStrictEqual(priorBase, nextBase) ||
			!priorReload ||
			!nextReload ||
			priorReload.attemptId !== nextReload.attemptId ||
			priorPhase !== 'reloading'
		)
			fail('operation-conflict', 'Reload transitions require the same immutable claim and one attempt.')
		const responseTransition = priorReload.status === 'reserved' && nextPhase === 'reloading' && nextReload.status !== 'reserved'
		const observationTransition =
			priorReload.status === 'succeeded' &&
			nextReload.status === 'succeeded' &&
			nextPhase === 'reloaded' &&
			!!nextReload.observation &&
			isDeepStrictEqual(priorReload.response, nextReload.response)
		if (!responseTransition && !observationTransition) fail('operation-conflict', 'Reload status cannot be retried or rewritten.')
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const current = await this.readExistingCreateEffectClaim(supplied.requestId, supplied.claimId)
			let expectedCurrent = expected
			let nextCurrent = next
			if (expected.workerDispatch && next.workerDispatch && current.claim.workerDispatch) {
				expectedCurrent = {
					...expected,
					workerDispatch: { ...expected.workerDispatch, launch: current.claim.workerDispatch.launch },
				}
				nextCurrent = { ...next, workerDispatch: { ...next.workerDispatch, launch: current.claim.workerDispatch.launch } }
			}
			this.#assertCreateReloadBinding(nextCurrent, current.operation, current.job)
			if (isDeepStrictEqual(current.claim, nextCurrent)) return { claim: current.claim, replayed: true }
			if (!isDeepStrictEqual(current.claim, expectedCurrent)) fail('stale-operation', 'Reload compare-and-swap snapshot changed.')
			await this.#writeCreateReload(current.operation, nextCurrent)
			return { claim: nextCurrent, replayed: false }
		})
		await this.#assertPrivateFile()
		return structuredClone(result)
	}

	async #writeCreateReload(operation: JobOperationRecord, claim: CreateEffectClaim): Promise<void> {
		const next = this.#admit(jobOperationSchema, { ...operation, outcome: claim, updatedAt: this.#now() })
		await this.#repo.on(jobOperationSchema).one().id(operation.requestId).update(this.#withoutPk(jobOperationSchema, next))
	}

	#assertCreateReloadBinding(claim: CreateEffectClaim, operation: JobOperationRecord, job: Pick<JobRecord, 'id'>): void {
		this.#assertCreateJournalBinding(claim, operation, job)
		if (!claim.reload) return
		const spec = claim.journal?.spec
		const unit = claim.journal?.unit
		if (!spec?.receipt || !unit?.receipt) fail('operation-conflict', 'Reload requires both journaled physical receipts.')
		const observation = claim.reload.status === 'succeeded' ? claim.reload.observation : undefined
		if (!observation) return
		const expectedPhysical = {
			result: 'verified-create-service-unit',
			unitName: `trowel-job-${job.id}.service`,
			unitFile: unit.receipt.finalFile,
			stateFile: this.#identity.stateFile,
			storeId: operation.storeId,
			jobId: job.id,
			requestId: operation.requestId,
			claimId: claim.claimId,
			payloadDigest: claim.payloadDigest,
			specFile: spec.receipt.finalFile,
			specDigest: spec.receipt.sha256,
			runtime: unit.intent.runtime,
			sha256: unit.receipt.sha256,
			device: unit.receipt.device,
			inode: unit.receipt.inode,
			specDevice: spec.receipt.device,
			specInode: spec.receipt.inode,
		}
		if (!isDeepStrictEqual(observation.physical, expectedPhysical) || observation.fragmentPath !== unit.receipt.finalFile)
			fail('operation-conflict', 'Reload observation must bind the exact recorded physical ownership.')
	}

	async markCompleted(requestId: string, expectedState: 'pending' | 'uncertain', outcome: unknown): Promise<JobOperationRecord> {
		outcome = readOrdinaryOperationOutcome(outcome)
		const operation = await this.#readOperation(requestId)
		if (operation?.payload.kind === 'edit' || operation?.payload.kind === 'delete')
			fail('operation-conflict', 'Definition operation completion requires the dedicated host-readback finalizer.')
		return this.#transitionOperation(requestId, expectedState, 'completed', outcome)
	}

	async finalizeDefinitionMutation(
		proof: unknown,
		outcome: unknown,
	): Promise<{ job: JobRecord | null; operation: JobOperationRecord; replayed: boolean }> {
		outcome = readOrdinaryOperationOutcome(outcome)
		const admittedProof = validateEditDefinitionFinalizationProof(proof)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const store = await this.getStore()
			if (store.storeId !== admittedProof.storeId)
				fail('operation-conflict', 'Definition finalization proof is bound to a different store.')
			const operation = await this.#readOperation(admittedProof.requestId)
			if (!operation) fail('operation-not-found', `No service-control operation '${admittedProof.requestId}' exists.`)
			if (
				operation.storeId !== admittedProof.storeId ||
				operation.jobId !== admittedProof.jobId ||
				operation.payload.kind !== admittedProof.operationKind
			)
				fail('operation-conflict', 'Definition finalization proof does not match the reserved operation.')
			if (operation.state === 'completed') {
				validateOperationOutcome(outcome)
				const job = await this.#readJob(admittedProof.jobId)
				if (
					job &&
					(job.namespace !== admittedProof.namespace ||
						(job.id !== admittedProof.jobReference && job.name !== admittedProof.jobReference))
				)
					fail('request-conflict', 'Definition finalization proof is bound to a different job reference or namespace.')
				return { job, operation, replayed: true }
			}
			if (operation.state !== 'pending')
				fail('stale-operation', `Definition operation '${operation.requestId}' is '${operation.state}', expected 'pending'.`)
			if (
				operation.payload.expectedDefinitionVersion !== admittedProof.expectedDefinitionVersion ||
				operation.payload.expectedGeneration !== admittedProof.expectedGeneration ||
				operation.generation !== admittedProof.expectedGeneration
			)
				fail('stale-operation', 'Definition finalization proof observations do not match the reserved payload.')
			const current = await this.#readJob(admittedProof.jobId)
			if (!current) fail('job-not-found', `Job '${admittedProof.jobId}' no longer exists.`)
			if (
				current.storeId !== store.storeId ||
				current.namespace !== admittedProof.namespace ||
				(current.id !== admittedProof.jobReference && current.name !== admittedProof.jobReference)
			)
				fail('operation-conflict', 'Definition finalization proof is bound to a different job reference or namespace.')
			if (
				current.definitionVersion !== admittedProof.expectedDefinitionVersion ||
				current.generation !== admittedProof.expectedGeneration ||
				current.eligible
			)
				fail('stale-operation', 'Job definition or generation changed before finalization.')
			await this.#assertNoClaimedCreate(current.id)
			const competingOperation = (await this.#repo.on(jobOperationSchema).all().find())
				.map((row) => this.#admit(jobOperationSchema, row))
				.find(
					(candidate) =>
						candidate.jobId === current.id &&
						candidate.requestId !== operation.requestId &&
						candidate.state === 'pending' &&
						['edit', 'delete', 'start', 'stop'].includes(candidate.payload.kind),
				)
			if (competingOperation) fail('operation-conflict', 'A competing job mutation remains pending.')
			const matchesPayload = isDeepStrictEqual(operation.payload.definition, admittedProof.observedDefinition)
			if (!matchesPayload) fail('operation-conflict', 'The readback definition does not match the reserved edit definition.')
			const nextDefinition = admittedProof.observedDefinition
			if (await this.#nameConflict(current.storeId, current.namespace, nextDefinition.name, current.id))
				fail('job-conflict', `Job name '${nextDefinition.name}' is already used in this namespace.`)
			let nextJob: JobRecord
			try {
				nextJob = this.#admit(jobSchema, { ...current, ...nextDefinition, definitionVersion: current.definitionVersion + 1 })
			} catch (error) {
				if (error instanceof JobsError && error.code === 'store-corrupt' && error.message.includes('definitionVersion'))
					fail('operation-conflict', 'Job definition version counter is exhausted; no definition was applied.', error)
				throw error
			}
			const completed = this.#admitOperationTransition({ ...operation, state: 'completed', outcome, updatedAt: this.#now() })
			await this.#repo.on(jobSchema).one().id(current.id).update(this.#withoutPk(jobSchema, nextJob))
			await this.#repo.on(jobOperationSchema).one().id(operation.requestId).update(this.#withoutPk(jobOperationSchema, completed))
			return { job: nextJob, operation: completed, replayed: false }
		})
		await this.#assertPrivateFile()
		return result
	}

	async finalizeDefinitionDeletion(
		proof: unknown,
		outcome: unknown,
	): Promise<{ job: JobRecord | null; operation: JobOperationRecord; replayed: boolean }> {
		outcome = readOrdinaryOperationOutcome(outcome)
		const admittedProof = validateDeleteDefinitionFinalizationProof(proof)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			const store = await this.getStore()
			if (store.storeId !== admittedProof.storeId)
				fail('operation-conflict', 'Definition finalization proof is bound to a different store.')
			const operation = await this.#readOperation(admittedProof.requestId)
			if (!operation) fail('operation-not-found', `No service-control operation '${admittedProof.requestId}' exists.`)
			if (
				operation.storeId !== admittedProof.storeId ||
				operation.jobId !== admittedProof.jobId ||
				operation.payload.kind !== 'delete'
			)
				fail('operation-conflict', 'Definition finalization proof does not match the reserved operation.')
			if (operation.state === 'completed') validateOperationOutcome(outcome)
			if (
				operation.state === 'completed' &&
				(await this.#readDeletedJob(operation.jobId!, operation.requestId, admittedProof.namespace, admittedProof.jobReference))
			)
				return { job: null, operation, replayed: true }
			if (operation.state === 'completed') fail('store-corrupt', 'Completed delete operation has no matching deletion tombstone.')
			if (
				operation.payload.expectedDefinitionVersion !== admittedProof.expectedDefinitionVersion ||
				operation.payload.expectedGeneration !== admittedProof.expectedGeneration ||
				operation.generation !== admittedProof.expectedGeneration
			)
				fail('stale-operation', 'Delete operation or expected observations are stale.')
			if (operation.state !== 'pending')
				fail('stale-operation', `Delete operation '${operation.requestId}' is '${operation.state}', expected 'pending'.`)
			const current = await this.#readJob(admittedProof.jobId)
			if (!current) fail('job-not-found', `Job '${admittedProof.jobId}' no longer exists.`)
			if (
				current.storeId !== store.storeId ||
				current.namespace !== admittedProof.namespace ||
				(current.id !== admittedProof.jobReference && current.name !== admittedProof.jobReference)
			)
				fail('operation-conflict', 'Definition finalization proof is bound to a different job reference or namespace.')
			if (
				current.definitionVersion !== admittedProof.expectedDefinitionVersion ||
				current.generation !== admittedProof.expectedGeneration ||
				current.eligible
			)
				fail('stale-operation', 'Job definition or generation changed before deletion finalization.')
			await this.#assertNoClaimedCreate(current.id)
			const competingOperation = (await this.#repo.on(jobOperationSchema).all().find())
				.map((row) => this.#admit(jobOperationSchema, row))
				.find(
					(candidate) =>
						candidate.jobId === current.id &&
						candidate.requestId !== operation.requestId &&
						candidate.state === 'pending' &&
						['edit', 'delete', 'start', 'stop'].includes(candidate.payload.kind),
				)
			if (competingOperation) fail('operation-conflict', 'A competing job mutation remains pending.')
			const tombstone = this.#admit(jobDefinitionTombstoneSchema, {
				jobId: current.id,
				storeId: store.storeId,
				namespace: current.namespace,
				name: current.name,
				deletedByRequestId: operation.requestId,
			})
			const completed = this.#admitOperationTransition({ ...operation, state: 'completed', outcome, updatedAt: this.#now() })
			await this.#repo.on(jobSchema).one().id(current.id).delete()
			await this.#repo.on(jobDefinitionTombstoneSchema).one().create(tombstone)
			await this.#repo.on(jobOperationSchema).one().id(operation.requestId).update(this.#withoutPk(jobOperationSchema, completed))
			return { job: current, operation: completed, replayed: false }
		})
		await this.#assertPrivateFile()
		return result
	}

	async #readDeletedJob(jobId: string, requestId: string, namespace: string, reference: string): Promise<boolean> {
		validatePk(jobSchema, jobId)
		const tombstone = await this.#repo.on(jobDefinitionTombstoneSchema).one().id(jobId).find()
		if (!tombstone) return false
		const admitted = this.#admit(jobDefinitionTombstoneSchema, tombstone)
		if (
			admitted.storeId !== this.#identity.storeId ||
			admitted.deletedByRequestId !== requestId ||
			admitted.namespace !== namespace ||
			(admitted.jobId !== reference && admitted.name !== reference)
		)
			fail('request-conflict', 'Deleted job tombstone is bound to a different request, reference, namespace, or store.')
		return true
	}

	async markUncertain(requestId: string, expectedState: 'pending', outcome: unknown): Promise<JobOperationRecord> {
		return this.#transitionOperation(requestId, expectedState, 'uncertain', outcome)
	}

	async getOperation(requestId: string): Promise<JobOperationRecord> {
		this.#validateRequestId(requestId)
		const operation = await this.#readOperation(requestId)
		if (!operation) fail('operation-not-found', `No service-control operation '${requestId}' exists.`)
		return operation
	}

	async #transitionOperation(
		requestId: string,
		expectedState: 'pending' | 'uncertain',
		state: 'completed' | 'uncertain',
		outcome: unknown,
	): Promise<JobOperationRecord> {
		outcome = readOrdinaryOperationOutcome(outcome)
		this.#validateRequestId(requestId)
		assertPrivateUmask()
		const result = await this.#repo.session(async () => {
			await this.getStore()
			const current = await this.#readOperation(requestId)
			if (!current) fail('operation-not-found', `No service-control operation '${requestId}' exists.`)
			if (current.state !== expectedState) {
				fail('stale-operation', `Operation '${requestId}' is '${current.state}', expected '${expectedState}'.`)
			}
			if (current.payload.kind === 'stop')
				fail('operation-conflict', 'Reserved Stop remains pending until a qualified Stop finalizer is available.')
			if (current.payload.kind === 'create' && current.outcome?.result === 'create-effect-claim') {
				fail('operation-conflict', 'Claimed Create operation transitions require the publication owner finalizer.')
			}
			const next = this.#admitOperationTransition({ ...current, state, outcome, updatedAt: this.#now() })
			await this.#repo.on(jobOperationSchema).one().id(requestId).update(this.#withoutPk(jobOperationSchema, next))
			return next
		})
		await this.#assertPrivateFile()
		return result
	}

	async #assertPrivateFile(): Promise<void> {
		let info
		try {
			info = await lstat(this.#identity.stateFile)
		} catch (error) {
			fail('permission-denied', `Equipped JSON write removed or failed to publish '${this.#identity.stateFile}'.`, error)
		}
		if (!info.isFile() || info.isSymbolicLink() || info.uid !== process.getuid?.() || info.nlink !== 1)
			fail('permission-denied', `Equipped JSON backing file identity changed for '${this.#identity.stateFile}'.`)
		if ((info.mode & 0o777) !== 0o600)
			fail(
				'permission-denied',
				`Equipped JSON replacement did not retain private owner-only permissions for '${this.#identity.stateFile}'.`,
			)
	}

	async #verifyContents(): Promise<void> {
		await assertKnownEquippedMetadata(this.#adapter)
		const stores = this.#adapter.stores
		const allowed = new Set([...jobsSchemas.map((schema) => schema.name), '__tables', '__indexes', '__foreignKeys', '__migrations'])
		for (const name of stores.keys())
			if (!allowed.has(name)) fail('store-foreign', `Equipped JSON adapter reports foreign table '${name}'.`)
		for (const [name, store] of stores) {
			const schema = jobsSchemas.find((candidate) => candidate.name === name)
			if (!schema) continue
			for (const [pk, row] of store) {
				const admitted = this.#admit(schema, row)
				if (admitted[schema.pkField.name as keyof typeof admitted] !== pk)
					fail('store-corrupt', `Persisted '${schema.name}' primary key does not match its record identifier.`)
			}
		}
		const marker = await this.#findMarker()
		if (!marker) {
			for (const schema of jobsSchemas) {
				if (schema !== jobsStoreSchema && (await this.#repo.on(schema).all().count()) !== 0)
					fail('store-foreign', `Unmarked store contains '${schema.name}'.`)
			}
			return
		}
		if (marker.stateFile !== this.#identity.stateFile) fail('store-foreign', 'Store marker is bound to another literal path.')
		this.#identity.storeId = marker.storeId
		for (const row of await this.#repo.on(jobSchema).all().find())
			if (row.storeId !== marker.storeId) fail('store-foreign', `Job '${row.id}' belongs to another store identity.`)
		for (const row of await this.#repo.on(jobOperationSchema).all().find())
			if (row.storeId !== marker.storeId) fail('store-foreign', `Operation '${row.requestId}' belongs to another store identity.`)
		for (const row of await this.#repo.on(jobDefinitionTombstoneSchema).all().find())
			if (row.storeId !== marker.storeId) fail('store-foreign', `Deleted job '${row.jobId}' belongs to another store identity.`)
		const rows = (await this.#repo.on(jobOperationSchema).all().find()).map((row) => this.#admit(jobOperationSchema, row))
		for (const tombstoneRow of await this.#repo.on(jobDefinitionTombstoneSchema).all().find()) {
			const tombstone = this.#admit(jobDefinitionTombstoneSchema, tombstoneRow)
			const deletedOperation = rows.find((operation) => operation.requestId === tombstone.deletedByRequestId)
			if (
				!deletedOperation ||
				deletedOperation.storeId !== marker.storeId ||
				deletedOperation.payload.kind !== 'delete' ||
				deletedOperation.state !== 'completed' ||
				deletedOperation.jobId !== tombstone.jobId
			)
				fail('store-corrupt', `Deleted job tombstone '${tombstone.jobId}' has no matching completed delete operation.`)
		}
		const names = new Set<string>()
		for (const row of await this.#repo.on(jobSchema).all().find()) {
			const key = `${row.namespace}\0${row.name}`
			if (names.has(key)) fail('store-corrupt', `Duplicate job name '${row.namespace}/${row.name}'.`)
			names.add(key)
		}
	}

	async #findMarker(): Promise<JobsStoreRecord | null> {
		validatePk(jobsStoreSchema, 'singleton')
		const row = await this.#repo.on(jobsStoreSchema).one().id('singleton').find()
		return row ? this.#admit(jobsStoreSchema, row) : null
	}

	async #findJob(namespace: string, reference: string): Promise<JobRecord> {
		this.#assertOpen()
		const label = this.#namespace(namespace)
		if (typeof reference !== 'string' || reference.length === 0 || reference.includes('\0'))
			fail('invalid-job-reference', 'Job reference must be a non-empty literal ID or name.')
		const marker = await this.getStore()
		const rows = (await this.#repo.on(jobSchema).all().find()).map((row) => this.#admit(jobSchema, row))
		const found = rows.filter(
			(job) => job.storeId === marker.storeId && job.namespace === label && (job.id === reference || job.name === reference),
		)
		if (found.length === 0) fail('job-not-found', `No service job '${label}/${reference}' exists.`)
		if (found.length !== 1) fail('job-conflict', 'Ambiguous job reference; use its exact UUID.')
		return found[0]!
	}

	async #findJobById(id: string): Promise<JobRecord> {
		validatePk(jobSchema, id)
		const row = await this.#repo.on(jobSchema).one().id(id).find()
		if (!row) fail('job-not-found', `Job '${id}' does not exist.`)
		const job = this.#admit(jobSchema, row)
		if (job.storeId !== (await this.getStore()).storeId) fail('store-foreign', `Job '${id}' belongs to another store.`)
		return job
	}

	async #readJob(id: string): Promise<JobRecord | null> {
		validatePk(jobSchema, id)
		const row = await this.#repo.on(jobSchema).one().id(id).find()
		if (!row) return null
		const job = this.#admit(jobSchema, row)
		if (job.storeId !== (await this.getStore()).storeId) fail('store-foreign', `Job '${id}' belongs to another store.`)
		return job
	}

	async #readOperation(id: string): Promise<JobOperationRecord | null> {
		validatePk(jobOperationSchema, id)
		const row = await this.#repo.on(jobOperationSchema).one().id(id).find()
		if (!row) return null
		const operation = this.#admit(jobOperationSchema, row)
		if (operation.storeId !== this.#identity.storeId) fail('store-foreign', `Operation '${id}' belongs to another store.`)
		return operation
	}

	async #assertNoClaimedCreate(jobId: string): Promise<void> {
		const operations = (await this.#repo.on(jobOperationSchema).all().find()).map((row) => this.#admit(jobOperationSchema, row))
		const claimed = operations.find(
			(candidate) =>
				candidate.jobId === jobId &&
				candidate.state === 'pending' &&
				candidate.payload.kind === 'create' &&
				candidate.outcome?.result === 'create-effect-claim',
		)
		if (claimed) fail('operation-conflict', 'A Create publication claim is pending for this job.')
	}

	async #admitPersistedCreateClaim(
		input: ReturnType<typeof validateCreateEffectClaimInput>,
		operation: JobOperationRecord,
		job: JobRecord,
	): Promise<CreateEffectClaim | null> {
		const rawClaimMarker =
			operation.outcome !== null &&
			typeof operation.outcome === 'object' &&
			!Array.isArray(operation.outcome) &&
			Reflect.get(operation.outcome, 'result') === 'create-effect-claim'
		const existing = readCreateEffectClaim(operation.outcome)
		if (rawClaimMarker && !existing) fail('store-corrupt', 'Persisted Create publication claim is malformed.')
		if (!existing) return null
		if (
			existing.requestId !== operation.requestId ||
			existing.payloadDigest !== createHash('sha256').update(canonicalJson(operation.payload)).digest('hex')
		)
			fail('store-corrupt', 'Persisted Create publication claim has malformed binding or digest.')
		if (existing.requestId !== input.requestId || existing.claimId !== input.claimId)
			fail('operation-conflict', 'Create operation already has a different publication claim.')
		this.#assertCreateReloadBinding(existing, operation, job)
		if (existing.workerDispatch) this.#assertCreateDispatchBinding(existing.workerDispatch.binding, existing, operation, job)
		await this.#validateCreateEffectClaim(operation, job)
		this.#assertCreateClaimEligible(operation, job)
		await this.#assertJobMutationAvailable(job.id, operation.requestId, ['edit', 'delete', 'start', 'stop'])
		return existing
	}

	#assertCreateJournalBinding(claim: CreateEffectClaim, operation: JobOperationRecord, job: Pick<JobRecord, 'id'>): void {
		if (!claim.journal) return
		if (claim.phase === 'claimed') fail('store-corrupt', 'A claimed Create cannot contain a publication journal.')
		if (claim.phase !== 'publishing' && (!claim.journal.spec.receipt || !claim.journal.unit?.receipt))
			fail('operation-conflict', 'Published Create journal requires both final receipts.')
		for (const artifact of ['spec', 'unit'] as const) {
			const entry = claim.journal[artifact]
			if (!entry) continue
			const intent = entry.intent
			if (
				intent.artifact !== artifact ||
				intent.stateFile !== this.#identity.stateFile ||
				intent.storeId !== operation.storeId ||
				intent.jobId !== job.id ||
				intent.requestId !== operation.requestId ||
				intent.claimId !== claim.claimId ||
				intent.payloadDigest !== claim.payloadDigest
			)
				fail('operation-conflict', 'Publication journal does not bind the current store, job, request, and claim.')
			if (
				entry.receipt &&
				!isDeepStrictEqual(entry.receipt, {
					finalFile: intent.finalFile,
					sha256: intent.sha256,
					size: intent.size,
					device: intent.device,
					inode: intent.inode,
				})
			)
				fail('operation-conflict', 'Publication receipt does not match its immutable staging identity.')
		}
		if (
			claim.journal.unit &&
			(!claim.journal.spec.receipt || !isDeepStrictEqual(claim.journal.spec.intent.runtime, claim.journal.unit.intent.runtime))
		)
			fail('operation-conflict', 'Unit publication requires a spec receipt and the same runtime tuple.')
	}

	async #assertJobMutationAvailable(
		jobId: string,
		exceptRequestId: string,
		pendingMutationKinds: readonly ('edit' | 'delete' | 'start' | 'stop')[],
	): Promise<void> {
		const operations = (await this.#repo.on(jobOperationSchema).all().find()).map((row) => this.#admit(jobOperationSchema, row))
		for (const candidate of operations) {
			if (candidate.jobId !== jobId || candidate.requestId === exceptRequestId || candidate.state !== 'pending') continue
			const claimedCreate = candidate.payload.kind === 'create' && candidate.outcome?.result === 'create-effect-claim'
			if (claimedCreate || pendingMutationKinds.includes(candidate.payload.kind as (typeof pendingMutationKinds)[number]))
				fail('operation-conflict', 'A competing job mutation or Create publication claim is pending.')
		}
	}
	#assertCreateClaimEligible(operation: JobOperationRecord, job: JobRecord): void {
		if (operation.state !== 'pending') fail('operation-conflict', 'Create operation is not available for publication-claim admission.')
		if (
			operation.generation !== null ||
			job.eligible ||
			job.definitionVersion !== 1 ||
			job.generation !== 0 ||
			job.currentInvocationId !== null ||
			job.currentBootId !== null
		) {
			fail('stale-operation', 'Create publication claim requires the unchanged, stopped initial job version and generation.')
		}
	}

	async #validateCreateEffectClaim(operation: JobOperationRecord, job: JobRecord): Promise<void> {
		if (operation.payload.kind !== 'create') fail('operation-conflict', 'Create operation payload is required for claim admission.')
		const jobDefinition = { name: job.name, command: job.command, cwd: job.cwd, env: job.env, secretFiles: job.secretFiles }
		if (canonicalJson(jobDefinition) !== canonicalJson(operation.payload.definition)) {
			if (job.definitionVersion !== 1 || job.generation !== 0)
				fail('stale-operation', 'Create publication claim job definition version or generation changed.')
			fail('store-corrupt', 'Create operation payload does not match its persisted job definition.')
		}
	}

	async #insertOperation(operation: JobOperationRecord): Promise<void> {
		if (await this.#readOperation(operation.requestId))
			fail('request-conflict', `Request ID '${operation.requestId}' is already reserved.`)
		await this.#repo.on(jobOperationSchema).one().create(operation)
	}

	async #nameConflict(storeId: string, namespace: string, name: string, except?: string): Promise<boolean> {
		for (const row of await this.#repo.on(jobSchema).all().find()) {
			const job = this.#admit(jobSchema, row)
			if (job.storeId === storeId && job.namespace === namespace && job.name === name && job.id !== except) return true
		}
		return false
	}

	async #replay(requestId: string, payload: OperationPayload): Promise<{ operation: JobOperationRecord } | null> {
		const canonicalPayload = canonicalJson(payload)
		const store = await this.getStore()
		const current = await this.#readOperation(requestId)
		if (!current) return null
		if (current.storeId !== store.storeId) fail('store-foreign', `Operation '${requestId}' belongs to another machine jobs store.`)
		if (canonicalJson(current.payload) !== canonicalPayload)
			fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
		return { operation: current }
	}

	async #replayForJob(
		requestId: string,
		payload: OperationPayload,
		namespace: string,
		reference: string,
	): Promise<{ job: JobRecord; operation: JobOperationRecord } | null> {
		const current = await this.#readOperation(requestId)
		if (!current) return null
		if (current.storeId !== this.#identity.storeId)
			fail('store-foreign', `Operation '${requestId}' belongs to another machine jobs store.`)
		if (canonicalJson(current.payload) !== canonicalJson(payload))
			fail('request-conflict', `Request ID '${requestId}' has a different canonical payload.`)
		if (!current.jobId) fail('store-corrupt', 'Job request has no bound job UUID.')
		const job = await this.#readJob(current.jobId)
		if (
			!job ||
			job.namespace !== namespace ||
			job.storeId !== this.#identity.storeId ||
			(job.id !== reference && job.name !== reference)
		)
			fail('request-conflict', `Request ID '${requestId}' is bound to a different job reference, namespace, or store.`)
		return { job, operation: current }
	}

	#newOperation(requestId: string, payload: OperationPayload, jobId: string | null, generation: number | null): JobOperationRecord {
		const canonicalPayload = JSON.parse(canonicalJson(payload)) as JobOperationRecord['payload']
		const now = this.#now()
		return this.#admit(jobOperationSchema, {
			requestId,
			storeId: this.#identity.storeId,
			version: 1,
			payload: canonicalPayload,
			jobId,
			generation,
			state: 'pending',
			outcome: null,
			createdAt: now,
			updatedAt: now,
		})
	}

	#validateRequestId(value: string): void {
		if (!validJobsRequestId(value))
			fail('invalid-request-id', 'Request ID must be exact canonical lowercase UUIDv4 before lookup or reservation.')
	}

	#namespace(value: string): string {
		const result = v.compile(namespacePipe, { allErrors: true })(value)
		if (result instanceof PipeError)
			fail(
				'invalid-namespace',
				`Invalid namespace: ${result.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; ')}`,
			)
		return result
	}

	#assertExpected(current: JobRecord, expected: Pick<JobRecord, 'definitionVersion' | 'generation'>): void {
		if (current.definitionVersion !== expected.definitionVersion || current.generation !== expected.generation)
			fail('stale-operation', `Job '${current.id}' version/generation changed.`)
	}

	#admit<S extends JobsSchema>(schema: S, value: unknown): JobsRecord<S> {
		return strictRecord(schema, value)
	}

	#assertStopCommandMutationAvailable(): void {
		fail(
			'operation-conflict',
			'Stop command evidence mutation is disabled until publication-owner Create completion and an ownership-admitted dispatcher are available.',
		)
	}

	#admitOperationTransition(value: unknown): JobOperationRecord {
		const operation = validateOperationTransition(value)
		if (operation.outcome?.result === 'stop-command-control')
			fail('operation-conflict', 'Generic operation transitions cannot author Stop command evidence.')
		return operation
	}

	#withoutPk<S extends JobsSchema>(schema: S, value: JobsRecord<S>): Record<string, unknown> {
		const record: Record<string, unknown> = { ...value }
		delete record[schema.pkField.name]
		return record
	}
	#now(): string {
		return this.#clock().toISOString()
	}
	#assertOpen(): void {
		if (this.#closed) fail('repository-closed', 'Machine jobs repository is closed.')
	}
}

export function openJobsRepository(options: JobsRepositoryOptions): Promise<JobsRepository> {
	return JobsRepository.open(options)
}

export async function withJobLifecycleLock<T>(stateFile: string, jobId: string, run: () => Promise<T>): Promise<T> {
	validatePk(jobSchema, jobId)
	const directory = join(dirname(stateFile), 'locks')
	const lockPath = join(directory, `job-${jobId}.lock`)
	assertPrivateUmask()
	await verifyParents(lockPath, true)
	const parent = await lstat(directory)
	if (!parent.isDirectory() || parent.isSymbolicLink() || parent.uid !== process.getuid?.() || (parent.mode & 0o077) !== 0)
		fail('permission-denied', `Lifecycle lock directory '${directory}' must be current-user private.`)
	const fd = await open(lockPath, constants.O_CREAT | constants.O_RDWR | constants.O_NOFOLLOW, 0o600)
	try {
		const info = await fd.stat()
		if (!info.isFile() || info.uid !== process.getuid?.() || info.nlink !== 1 || (info.mode & 0o077) !== 0)
			fail('permission-denied', `Lifecycle lock '${lockPath}' is not private.`)
		if (!tryLock(fd.fd)) fail('operation-conflict', `Lifecycle lock for '${jobId}' is already held.`)
		try {
			return await run()
		} finally {
			unlock(fd.fd)
		}
	} finally {
		await fd.close()
	}
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const { chmod, lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink, writeFile } = await import('node:fs/promises')
	const os = await import('node:os')
	const path = await import('node:path')
	const createId = '20000000-0000-4000-8000-000000000001'
	const controlId = '20000000-0000-4000-8000-000000000002'
	const jobId = '30000000-0000-4000-8000-000000000003'
	const time = new Date('2026-11-24T00:00:00.000Z')
	const definition = (name = 'worker') => ({ name, command: 'printf "literal"', cwd: '/', env: { X: 'Y' }, secretFiles: [] })

	async function fixture(): Promise<{ root: string; stateFile: string; repo: JobsRepository }> {
		const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-repo-'))
		const parent = path.join(root, 'private')
		await mkdir(parent, { recursive: true, mode: 0o700 })
		const stateFile = path.join(parent, 'state.json')
		let nextId = 0
		let nextJobId = 0
		const repo = await openJobsRepository({
			stateFile,
			initialize: true,
			now: () => time,
			newId: () => {
				nextId += 1
				if (nextId === 1) return '10000000-0000-4000-8000-000000000001'
				nextJobId += 1
				return `30000000-0000-4000-8000-${String(nextJobId + 2).padStart(12, '0')}`
			},
		})
		return { root, stateFile, repo }
	}

	function shellQuote(value: string): string {
		return `'${value.replaceAll("'", "'\\''")}'`
	}

	async function runWithUmask(
		mask: '022' | '077',
		script: string,
		env: Record<string, string | undefined>,
	): Promise<{ stdout: string; stderr: string }> {
		const { execFile } = await import('node:child_process')
		const { promisify } = await import('node:util')
		return promisify(execFile)(
			'/bin/sh',
			[
				'-c',
				`umask ${mask}; exec ${shellQuote(process.execPath)} --no-warnings --import tsx/esm --input-type=module -e ${shellQuote(script)}`,
			],
			{ cwd: process.cwd(), env },
		)
	}

	async function withConcurrentRequestMisses<T>(requestId: string, run: () => Promise<T>): Promise<T> {
		const original = JsonAdapter.prototype.findMany
		let misses = 0
		let release!: () => void
		const bothMissed = new Promise<void>((resolve) => {
			release = resolve
		})
		Object.defineProperty(JsonAdapter.prototype, 'findMany', {
			configurable: true,
			value: async function (this: JsonAdapter, ...args: Parameters<typeof original>) {
				const rows = await original.apply(this, args)
				const [schema, , filters, options] = args
				const matchesRequestId = filters.children.some(
					(filter) => 'field' in filter && filter.field === 'requestId' && filter.value === requestId,
				)
				if (
					schema.name === jobOperationSchema.name &&
					options?.limit === 1 &&
					rows.length === 0 &&
					matchesRequestId &&
					misses < 2
				) {
					misses += 1
					if (misses === 2) release()
					await bothMissed
				}
				return rows
			},
		})
		try {
			const result = await run()
			expect(misses).toBe(2)
			return result
		} finally {
			Object.defineProperty(JsonAdapter.prototype, 'findMany', { configurable: true, writable: true, value: original })
		}
	}

	describe('Equipped machine jobs repository', () => {
		test('persists a stopped definition with JSON-native env and private reopen permissions', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				const created = await repo.create('default', definition(), createId)
				expect(created.job).toMatchObject({ id: jobId, name: 'worker', cwd: '/', env: { X: 'Y' }, generation: 0, eligible: false })
				expect(JSON.parse(await readFile(stateFile, 'utf8')).trowelJob[jobId].env).toEqual({ X: 'Y' })
				expect((await lstat(stateFile)).mode & 0o777).toBe(0o600)
				await repo.close()
				const reopened = await openJobsRepository({ stateFile })
				try {
					expect((await reopened.show('default', jobId)).name).toBe('worker')
				} finally {
					await reopened.close()
				}
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects a symlink ancestor before creating any descendant in its target', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-symlink-parent-'))
			const target = path.join(root, 'target')
			await mkdir(target, { mode: 0o700 })
			await symlink(target, path.join(root, 'link'))
			try {
				const child = await runWithUmask(
					'077',
					`
					const { openJobsRepository } = await import('./src/jobs/repository.ts')
					let code = 'opened'
					try { const repo = await openJobsRepository({ stateFile: process.env.TROWEL_TEST_STATE_FILE, initialize: true }); await repo.close() }
					catch (error) { code = error.code ?? error.name }
					console.log(JSON.stringify({ code }))
				`,
					{ ...process.env, TROWEL_TEST_STATE_FILE: path.join(root, 'link', 'new', 'nested', 'state.json') },
				)
				expect(child.stderr).toBe('')
				expect(JSON.parse(child.stdout)).toEqual({ code: 'permission-denied' })
				expect(await readdir(target)).toEqual([])
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects a non-directory ancestor before creating descendants', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-file-parent-'))
			const obstacle = path.join(root, 'not-a-directory')
			await writeFile(obstacle, 'preserve')
			try {
				const child = await runWithUmask(
					'077',
					`
					const { openJobsRepository } = await import('./src/jobs/repository.ts')
					let code = 'opened'
					try { const repo = await openJobsRepository({ stateFile: process.env.TROWEL_TEST_STATE_FILE, initialize: true }); await repo.close() }
					catch (error) { code = error.code ?? error.name }
					console.log(JSON.stringify({ code }))
				`,
					{ ...process.env, TROWEL_TEST_STATE_FILE: path.join(obstacle, 'new', 'nested', 'state.json') },
				)
				expect(child.stderr).toBe('')
				expect(JSON.parse(child.stdout)).toEqual({ code: 'permission-denied' })
				expect(await readdir(root)).toEqual(['not-a-directory'])
				expect(await readFile(obstacle, 'utf8')).toBe('preserve')
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('creates normal missing nested parents privately before store initialization', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-nested-parent-'))
			const stateFile = path.join(root, 'one', 'two', 'state.json')
			try {
				const child = await runWithUmask(
					'077',
					`
					const { openJobsRepository } = await import('./src/jobs/repository.ts')
					const { lstat } = await import('node:fs/promises')
					const repo = await openJobsRepository({ stateFile: process.env.TROWEL_TEST_STATE_FILE, initialize: true })
					await repo.close()
					console.log(JSON.stringify({ one: (await lstat(process.env.TROWEL_TEST_ONE)).mode & 0o777, two: (await lstat(process.env.TROWEL_TEST_TWO)).mode & 0o777, store: (await lstat(process.env.TROWEL_TEST_STATE_FILE)).mode & 0o777 }))
				`,
					{
						...process.env,
						TROWEL_TEST_STATE_FILE: stateFile,
						TROWEL_TEST_ONE: path.join(root, 'one'),
						TROWEL_TEST_TWO: path.join(root, 'one', 'two'),
					},
				)
				expect(child.stderr).toBe('')
				expect(JSON.parse(child.stdout)).toEqual({ one: 0o700, two: 0o700, store: 0o600 })
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('readonly open of a missing store does not create files or parent directories', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-readonly-missing-'))
			try {
				await expect(openJobsRepository({ stateFile: path.join(root, 'state.json') })).rejects.toMatchObject({
					code: 'store-unsupported',
				})
				await expect(openJobsRepository({ stateFile: path.join(root, 'missing', 'nested', 'state.json') })).rejects.toMatchObject({
					code: 'permission-denied',
				})
				expect(await readdir(root)).toEqual([])
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects an unmarked foreign store without rewriting its original bytes', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-foreign-'))
			const stateFile = path.join(root, 'state.json')
			await mkdir(root, { recursive: true, mode: 0o700 })
			const original = '{"foreignTable":{}}'
			await writeFile(stateFile, original, { mode: 0o600 })
			await chmod(stateFile, 0o600)
			try {
				await expect(openJobsRepository({ stateFile, initialize: true })).rejects.toMatchObject({ code: 'store-foreign' })
				expect(await readFile(stateFile, 'utf8')).toBe(original)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects unmarked, foreign-store, and unbound tombstones before initialization writes', async () => {
			const markerStoreId = '10000000-0000-4000-8000-000000000001'
			const foreignStoreId = '10000000-0000-4000-8000-000000000009'
			const deleteId = '53000000-0000-4000-8000-000000000001'
			const createdAt = '2026-11-24T00:00:00.000Z'
			for (const item of [
				{ name: 'unmarked', marker: false, tombstoneStoreId: markerStoreId, operation: false, code: 'store-foreign' },
				{ name: 'foreign', marker: true, tombstoneStoreId: foreignStoreId, operation: true, code: 'store-foreign' },
				{ name: 'unbound', marker: true, tombstoneStoreId: markerStoreId, operation: false, code: 'store-corrupt' },
			] as const) {
				const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), `trowel-jobs-${item.name}-tombstone-`))
				const stateFile = path.join(root, 'state.json')
				await mkdir(root, { recursive: true, mode: 0o700 })
				const adapter = JsonAdapter.create({ filePath: stateFile })
				try {
					await adapter.connect()
					const writer = Repo.from(adapter)
						.resolve((name: string) => ({ table: name }))
						.build()
					if (item.marker)
						await writer
							.on(jobsStoreSchema)
							.one()
							.create({ id: 'singleton', formatVersion: 1, storeId: markerStoreId, stateFile, createdAt })
					if (item.operation)
						await writer
							.on(jobOperationSchema)
							.one()
							.create({
								requestId: deleteId,
								storeId: markerStoreId,
								version: 1,
								payload: { version: 1, kind: 'delete', jobId, expectedDefinitionVersion: 1, expectedGeneration: 0 },
								jobId,
								generation: 0,
								state: 'completed',
								outcome: { status: 'done' },
								createdAt,
								updatedAt: createdAt,
							})
					const tombstone = {
						jobId,
						storeId: item.tombstoneStoreId,
						namespace: 'default',
						name: 'worker',
						deletedByRequestId: deleteId,
					}
					await writer.on(jobDefinitionTombstoneSchema).one().create(tombstone)
					expect(await writer.on(jobDefinitionTombstoneSchema).one().id(jobId).find()).toEqual(tombstone)
				} finally {
					await adapter.disconnect()
				}
				await chmod(stateFile, 0o600)
				const original = await readFile(stateFile, 'utf8')
				try {
					await expect(openJobsRepository({ stateFile, initialize: true })).rejects.toMatchObject({ code: item.code })
					expect(await readFile(stateFile, 'utf8')).toBe(original)
				} finally {
					await rm(root, { recursive: true, force: true })
				}
			}
		})

		test('rejects foreign Equipped metadata without rewriting original bytes during initialization', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-metadata-'))
			const stateFile = path.join(root, 'state.json')
			await mkdir(root, { recursive: true, mode: 0o700 })
			const original = JSON.stringify({ __tables: { foreignTable: { pk: { name: 'id', type: 'string' }, fields: {} } } })
			await writeFile(stateFile, original, { mode: 0o600 })
			await chmod(stateFile, 0o600)
			try {
				await expect(openJobsRepository({ stateFile, initialize: true })).rejects.toMatchObject({ code: 'store-foreign' })
				expect(await readFile(stateFile, 'utf8')).toBe(original)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects mismatched persisted table keys before any write', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				await repo.close()
				const data = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, unknown>>
				const records = data['trowelJob'] as Record<string, unknown>
				const [record] = Object.values(records)
				delete records[jobId]
				records['30000000-0000-4000-8000-000000000009'] = record!
				const original = JSON.stringify(data)
				await writeFile(stateFile, original, { mode: 0o600 })
				await expect(openJobsRepository({ stateFile, initialize: true })).rejects.toMatchObject({ code: 'store-corrupt' })
				expect(await readFile(stateFile, 'utf8')).toBe(original)
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('initializes and updates with private permissions in a process launched under umask 077', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-umask-'))
			const stateFile = path.join(root, 'state.json')
			await mkdir(root, { recursive: true, mode: 0o700 })
			try {
				const script = `
					const { openJobsRepository } = await import('./src/jobs/repository.ts')
					const { lstat } = await import('node:fs/promises')
					const stateFile = process.env.TROWEL_TEST_STATE_FILE
					const repo = await openJobsRepository({ stateFile, initialize: true, now: () => new Date('2026-11-24T00:00:00.000Z'), newId: (() => { let id = 0; return () => ['10000000-0000-4000-8000-000000000001', '30000000-0000-4000-8000-000000000003'][id++] })() })
					const created = await repo.create('default', ${JSON.stringify(definition())}, '${createId}')
					const afterCreate = (await lstat(stateFile)).mode & 0o777
					await repo.reserveControl('default', created.job.id, 'start', { definitionVersion: 1, generation: 0 }, '${controlId}')
					const afterUpdate = (await lstat(stateFile)).mode & 0o777
					await repo.close()
					const reopened = await openJobsRepository({ stateFile })
					const readback = await reopened.show('default', created.job.id)
					await reopened.close()
					console.log(JSON.stringify({ afterCreate, afterUpdate, readback: { id: readback.id, generation: readback.generation, eligible: readback.eligible } }))
				`
				const result = await runWithUmask('077', script, { ...process.env, TROWEL_TEST_STATE_FILE: stateFile })
				expect(result.stderr).toBe('')
				expect(JSON.parse(result.stdout)).toEqual({
					afterCreate: 0o600,
					afterUpdate: 0o600,
					readback: { id: jobId, generation: 1, eligible: true },
				})
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('refuses every publishing path under umask 022 without changing existing bytes', async () => {
			const { root, stateFile, repo } = await fixture()
			const absentFile = path.join(root, 'absent.json')
			try {
				await repo.create('default', definition(), createId)
				await repo.close()
				const original = await readFile(stateFile, 'utf8')
				const script = `
					const { openJobsRepository } = await import('./src/jobs/repository.ts')
					const { readFile, lstat } = await import('node:fs/promises')
					const stateFile = process.env.TROWEL_TEST_STATE_FILE
					const absentFile = process.env.TROWEL_TEST_ABSENT_FILE
					const repo = await openJobsRepository({ stateFile })
					const codes = []
					for (const write of [
						() => repo.initialize(),
						() => repo.create('default', ${JSON.stringify(definition('second'))}, '${controlId}'),
						() => repo.edit('default', '${jobId}', { definitionVersion: 1, generation: 0 }, ${JSON.stringify(definition('changed'))}, '50000000-0000-4000-8000-000000000001'),
						() => repo.delete('default', '${jobId}', { definitionVersion: 1, generation: 0 }, '50000000-0000-4000-8000-000000000002'),
						() => repo.reserveControl('default', '${jobId}', 'start', { definitionVersion: 1, generation: 0 }, '50000000-0000-4000-8000-000000000003'),
						() => repo.markCompleted('${createId}', 'pending', { status: 'complete' }),
						() => repo.markUncertain('${createId}', 'pending', { status: 'unknown' }),
					]) {
						try { await write(); codes.push('unexpected-success') } catch (error) { codes.push(error.code ?? error.name) }
					}
					const readback = await repo.show('default', '${jobId}')
					await repo.close()
					const reopened = await openJobsRepository({ stateFile })
					const reopenedJob = await reopened.show('default', '${jobId}')
					await reopened.close()
					let initializeCode = 'unexpected-success'
					try { await openJobsRepository({ stateFile: absentFile, initialize: true }) } catch (error) { initializeCode = error.code ?? error.name }
					const absentExists = await lstat(absentFile).then(() => true, () => false)
					console.log(JSON.stringify({ codes, initializeCode, bytes: await readFile(stateFile, 'utf8'), readback: readback.name, reopened: reopenedJob.name, absentExists }))
				`
				const result = await runWithUmask('022', script, {
					...process.env,
					TROWEL_TEST_STATE_FILE: stateFile,
					TROWEL_TEST_ABSENT_FILE: absentFile,
				})
				expect(result.stderr).toBe('')
				const childResult = JSON.parse(result.stdout) as {
					codes: string[]
					initializeCode: string
					bytes: string
					readback: string
					reopened: string
					absentExists: boolean
				}
				expect(childResult.codes).toEqual(Array(7).fill('permission-denied'))
				expect(childResult.initializeCode).toBe('permission-denied')
				expect(childResult.bytes).toBe(original)
				expect(childResult.reopened).toBe('worker')
				expect(childResult.absentExists).toBe(false)
				expect(await readFile(stateFile, 'utf8')).toBe(original)
				expect((await readdir(path.dirname(stateFile))).some((file) => file.startsWith('state.json.tmp.'))).toBe(false)
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects absent, malformed, foreign and unsupported stores without reset', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-corrupt-'))
			const stateFile = path.join(root, 'state.json')
			await mkdir(root, { recursive: true, mode: 0o700 })
			const absent = await openJobsRepository({ stateFile, initialize: true })
			await absent.close()
			await writeFile(stateFile, '{')
			await chmod(stateFile, 0o600)
			await expect(openJobsRepository({ stateFile })).rejects.toMatchObject({ code: 'store-corrupt' })
			expect(await readFile(stateFile, 'utf8')).toBe('{')
			await writeFile(stateFile, JSON.stringify({ foreignTable: {} }), { mode: 0o600 })
			await expect(openJobsRepository({ stateFile })).rejects.toMatchObject({ code: 'store-foreign' })
			await rm(root, { recursive: true, force: true })
		})

		test('validates every persisted definition row before later reads', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				await repo.close()
				const data = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
				data['trowelJob']![jobId]!.env = { 'not valid': 'fixture' }
				await writeFile(stateFile, JSON.stringify(data), { mode: 0o600 })
				await expect(openJobsRepository({ stateFile })).rejects.toMatchObject({ code: 'store-corrupt' })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects unsafe persisted job and operation counters on actual repository reopen without rewriting bytes', async () => {
			for (const invalidRow of [
				'job-definition-version',
				'job-generation',
				'operation-generation',
				'operation-payload-definition-version',
				'operation-payload-generation',
			] as const) {
				const { root, stateFile, repo } = await fixture()
				try {
					await repo.create('default', definition(), createId)
					await repo.close()
					const data = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
					if (invalidRow === 'job-definition-version') data['trowelJob']![jobId]!.definitionVersion = Number.MAX_SAFE_INTEGER + 1
					if (invalidRow === 'job-generation') data['trowelJob']![jobId]!.generation = Number.MAX_SAFE_INTEGER + 1
					if (invalidRow === 'operation-generation')
						data['trowelJobOperation']![createId]!.generation = Number.MAX_SAFE_INTEGER + 1
					if (invalidRow === 'operation-payload-definition-version' || invalidRow === 'operation-payload-generation') {
						const operation = data['trowelJobOperation']![createId]!
						operation.payload = {
							version: 1,
							kind: 'start',
							jobId,
							expectedDefinitionVersion:
								invalidRow === 'operation-payload-definition-version' ? Number.MAX_SAFE_INTEGER + 1 : 1,
							expectedGeneration: invalidRow === 'operation-payload-generation' ? Number.MAX_SAFE_INTEGER + 1 : 0,
						}
					}
					const original = JSON.stringify(data)
					await writeFile(stateFile, original, { mode: 0o600 })
					await chmod(stateFile, 0o600)
					await expect(openJobsRepository({ stateFile })).rejects.toMatchObject({ code: 'store-corrupt' })
					expect(await readFile(stateFile, 'utf8')).toBe(original)
				} finally {
					await repo.close()
					await rm(root, { recursive: true, force: true })
				}
			}
		})

		test('rejects max-safe counter increments before writes and preserves bytes/history across reopen', async () => {
			const { root, stateFile, repo } = await fixture()
			let reopened: JobsRepository | undefined
			const maxSafe = Number.MAX_SAFE_INTEGER
			const startId = '73000000-0000-4000-8000-000000000001'
			const stopId = '73000000-0000-4000-8000-000000000002'
			const editId = '73000000-0000-4000-8000-000000000003'
			try {
				await repo.create('default', definition(), createId)
				await repo.close()
				const data = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
				data['trowelJob']![jobId]!.definitionVersion = maxSafe
				data['trowelJob']![jobId]!.generation = maxSafe
				await writeFile(stateFile, JSON.stringify(data), { mode: 0o600 })
				await chmod(stateFile, 0o600)
				reopened = await openJobsRepository({ stateFile })
				const beforeControl = await readFile(stateFile, 'utf8')
				await expect(
					reopened.reserveControl('default', jobId, 'start', { definitionVersion: maxSafe, generation: maxSafe }, startId),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await readFile(stateFile, 'utf8')).toBe(beforeControl)
				await expect(reopened.getOperation(startId)).rejects.toMatchObject({ code: 'operation-not-found' })
				await expect(
					reopened.reserveControl('default', jobId, 'stop', { definitionVersion: maxSafe, generation: maxSafe }, stopId),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await readFile(stateFile, 'utf8')).toBe(beforeControl)
				await expect(reopened.getOperation(stopId)).rejects.toMatchObject({ code: 'operation-not-found' })
				await expect(
					reopened.edit('default', jobId, { definitionVersion: maxSafe, generation: maxSafe }, definition('replacement'), editId),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await readFile(stateFile, 'utf8')).toBe(beforeControl)
				await expect(reopened.getOperation(editId)).rejects.toMatchObject({ code: 'operation-not-found' })

				await reopened.close()
				reopened = await openJobsRepository({ stateFile })
				expect(await reopened.show('default', jobId)).toMatchObject({ definitionVersion: maxSafe, generation: maxSafe })
				expect(await readFile(stateFile, 'utf8')).toBe(beforeControl)
				await expect(reopened.getOperation(editId)).rejects.toMatchObject({ code: 'operation-not-found' })
			} finally {
				await reopened?.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects persisted operation payload variants that do not satisfy their own schema', async () => {
			const targets = { jobId, expectedDefinitionVersion: 1, expectedGeneration: 0 }
			for (const payload of [
				{ version: 1, kind: 'create', namespace: 'default', definition: definition(), jobId },
				{ version: 1, kind: 'edit', ...targets, definition: definition(), unexpected: true },
				{ version: 1, kind: 'start', ...targets, namespace: 'default' },
				{ version: 1, kind: 'create', namespace: 'default', definition: { ...definition(), unexpected: true } },
			]) {
				const { root, stateFile, repo } = await fixture()
				try {
					await repo.create('default', definition(), createId)
					await repo.close()
					const data = JSON.parse(await readFile(stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
					data['trowelJobOperation']![createId]!.payload = payload
					const original = JSON.stringify(data)
					await writeFile(stateFile, original, { mode: 0o600 })
					await expect(openJobsRepository({ stateFile })).rejects.toMatchObject({ code: 'store-corrupt' })
					expect(await readFile(stateFile, 'utf8')).toBe(original)
				} finally {
					await repo.close()
					await rm(root, { recursive: true, force: true })
				}
			}
		})

		test('checks namespace/name collision transactionally and allows another namespace', async () => {
			const { root, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				await expect(repo.create('default', definition(), controlId)).rejects.toMatchObject({ code: 'job-conflict' })
				await expect(repo.create('other', definition(), controlId)).resolves.toMatchObject({ job: { namespace: 'other' } })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects generated UUID collision without overwriting the existing job', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-collision-'))
			const stateFile = path.join(root, 'state.json')
			await mkdir(root, { recursive: true, mode: 0o700 })
			let next = 0
			const repo = await openJobsRepository({
				stateFile,
				initialize: true,
				newId: () => {
					next += 1
					return next === 1 ? '60000000-0000-4000-8000-000000000001' : '60000000-0000-4000-8000-000000000002'
				},
			})
			const first = await repo.create('default', definition('first'), '60000000-0000-4000-8000-000000000003')
			await repo.close()
			const collisionRepo = await openJobsRepository({ stateFile, newId: () => first.job.id })
			try {
				await expect(
					collisionRepo.create('other', definition('second'), '60000000-0000-4000-8000-000000000004'),
				).rejects.toMatchObject({ code: 'job-conflict' })
				expect(await collisionRepo.show('default', first.job.id)).toMatchObject({ name: 'first' })
				expect(await collisionRepo.list('other')).toHaveLength(0)
			} finally {
				await collisionRepo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('replays a stored create before cwd and private-secret checks, without writing', async () => {
			const { root, stateFile, repo } = await fixture()
			const cwd = path.join(root, 'work')
			const secret = path.join(root, 'fixture-secret.env')
			await mkdir(cwd, { mode: 0o700 })
			await writeFile(secret, 'FIXTURE=only\n', { mode: 0o600 })
			try {
				const input = { ...definition(), cwd, secretFiles: [secret] }
				const first = await repo.create('default', input, createId)
				await rm(cwd, { recursive: true })
				await rm(secret)
				const original = await readFile(stateFile, 'utf8')
				await expect(repo.create('default', input, createId)).resolves.toEqual({ ...first, replayed: true })
				await expect(repo.create('default', { ...input, name: 'different' }, createId)).rejects.toMatchObject({
					code: 'request-conflict',
				})
				const missingCwd = path.join(root, 'new-request-cwd')
				await expect(repo.create('default', { ...input, name: 'new-job', cwd: missingCwd }, controlId)).rejects.toMatchObject({
					code: 'invalid-definition',
				})
				await expect(repo.getOperation(controlId)).rejects.toMatchObject({ code: 'operation-not-found' })
				await repo.close()
				const replayScript = `
					const { openJobsRepository } = await import('./src/jobs/repository.ts')
					const repo = await openJobsRepository({ stateFile: process.env.TROWEL_TEST_STATE_FILE })
					const result = await repo.create('default', ${JSON.stringify(input)}, '${createId}')
					await repo.close()
					console.log(JSON.stringify(result))
				`
				const child = await runWithUmask('022', replayScript, { ...process.env, TROWEL_TEST_STATE_FILE: stateFile })
				expect(child.stderr).toBe('')
				expect(JSON.parse(child.stdout)).toEqual({ ...first, replayed: true })
				expect(await readFile(stateFile, 'utf8')).toBe(original)
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('replays completed and uncertain create operation records unchanged', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				for (const item of [
					{ id: '20000000-0000-4000-8000-000000000003', name: 'completed', terminal: 'completed' as const },
					{ id: '20000000-0000-4000-8000-000000000004', name: 'uncertain', terminal: 'uncertain' as const },
				]) {
					const cwd = path.join(root, item.name)
					await mkdir(cwd, { mode: 0o700 })
					const first = await repo.create('default', { ...definition(item.name), cwd }, item.id)
					const terminal =
						item.terminal === 'completed'
							? await repo.markCompleted(item.id, 'pending', { result: 'fixture-complete' })
							: await repo.markUncertain(item.id, 'pending', { result: 'fixture-uncertain' })
					await rm(cwd, { recursive: true })
					const original = await readFile(stateFile, 'utf8')
					await expect(repo.create('default', { ...definition(item.name), cwd }, item.id)).resolves.toEqual({
						job: { ...first.job, isEligible: first.job.eligible },
						operation: terminal,
						replayed: true,
					})
					expect(await readFile(stateFile, 'utf8')).toBe(original)
				}
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('replays same canonical payload exactly; different payload conflicts', async () => {
			const { root, repo } = await fixture()
			try {
				const first = await repo.create('default', definition(), createId)
				const replay = await repo.create('default', definition(), createId)
				expect(replay.replayed).toBe(true)
				expect(replay.operation).toEqual(first.operation)
				expect(replay.job).toEqual(first.job)
				await expect(repo.create('default', definition('changed'), createId)).rejects.toMatchObject({ code: 'request-conflict' })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('replays edit, delete and control against changed observations without writes and preserves namespace binding', async () => {
			const { root, stateFile, repo } = await fixture()
			const cwd = path.join(root, 'changed-cwd')
			const secret = path.join(root, 'changed-secret.env')
			const editId = '50000000-0000-4000-8000-000000000001'
			const deleteId = '50000000-0000-4000-8000-000000000002'
			const editedDefinition = { ...definition('replacement'), cwd, secretFiles: [secret] }
			await mkdir(cwd, { mode: 0o700 })
			await writeFile(secret, 'FIXTURE=only\\n', { mode: 0o600 })
			let replayRepo: JobsRepository | undefined
			try {
				await repo.create('default', definition(), createId)
				const edit = await repo.edit('default', jobId, { definitionVersion: 1, generation: 0 }, editedDefinition, editId)
				expect(edit.operation).toMatchObject({ state: 'pending', payload: { kind: 'edit' } })
				await expect(
					repo.edit('other', jobId, { definitionVersion: 1, generation: 0 }, editedDefinition, editId),
				).rejects.toMatchObject({ code: 'request-conflict' })
				await expect(
					repo.edit(
						'default',
						jobId,
						{ definitionVersion: 1, generation: 0 },
						{ ...editedDefinition, name: 'different' },
						editId,
					),
				).rejects.toMatchObject({ code: 'request-conflict' })
				const deleted = await repo.delete('default', jobId, { definitionVersion: 1, generation: 0 }, deleteId)
				const control = await repo.reserveControl('default', jobId, 'start', { definitionVersion: 1, generation: 0 }, controlId)
				expect(control.job.generation).toBe(1)
				await rm(cwd, { recursive: true })
				await rm(secret)
				await repo.close()
				replayRepo = await openJobsRepository({ stateFile })
				const editOperation = await replayRepo.getOperation(editId)
				const deleteOperation = await replayRepo.getOperation(deleteId)
				const controlOperation = await replayRepo.getOperation(controlId)
				const before = await readFile(stateFile, 'utf8')
				await expect(
					replayRepo.edit('default', jobId, { definitionVersion: 1, generation: 0 }, editedDefinition, editId),
				).resolves.toMatchObject({ replayed: true, operation: editOperation })
				await expect(
					replayRepo.edit(
						'default',
						jobId,
						{ definitionVersion: 1, generation: 0 },
						{ ...editedDefinition, name: 'changed' },
						editId,
					),
				).rejects.toMatchObject({ code: 'request-conflict' })
				await expect(replayRepo.delete('default', jobId, { definitionVersion: 1, generation: 0 }, deleteId)).resolves.toMatchObject(
					{ replayed: true, operation: deleteOperation, job: expect.objectContaining({ id: jobId }) },
				)
				await expect(
					replayRepo.reserveControl('default', jobId, 'start', { definitionVersion: 1, generation: 0 }, controlId),
				).resolves.toMatchObject({ replayed: true, operation: controlOperation, job: expect.objectContaining({ generation: 1 }) })
				await expect(
					replayRepo.delete('default', jobId, { definitionVersion: 1, generation: 1 }, '50000000-0000-4000-8000-000000000003'),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await readFile(stateFile, 'utf8')).toBe(before)
				const data = JSON.parse(before) as Record<string, Record<string, Record<string, unknown>>>
				expect(data['trowelJobOperation']![editId]).toEqual(editOperation)
				expect(data['trowelJobOperation']![deleteId]).toEqual(deleted.operation)
				expect(data['trowelJobOperation']![controlId]).toEqual(controlOperation)
			} finally {
				await replayRepo?.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('accepts a public job name for edit/delete/start and stop control', async () => {
			const { root, repo } = await fixture()
			try {
				await repo.create('default', definition('my-job'), createId)
				const editId = '51000000-0000-4000-8000-000000000001'
				const edit = await repo.edit(
					'default',
					'my-job',
					{ definitionVersion: 1, generation: 0 },
					definition('replacement'),
					editId,
				)
				await repo.finalizeDefinitionMutation(
					{
						version: 1,
						storeId: edit.operation.storeId,
						requestId: editId,
						jobId,
						namespace: 'default',
						jobReference: 'my-job',
						operationKind: 'edit',
						expectedDefinitionVersion: 1,
						expectedGeneration: 0,
						ownership: 'verified-owned',
						serviceState: 'inactive',
						cgroupState: 'empty',
						competingMutation: false,
						observedDefinition: definition('replacement'),
					},
					{ updated: true },
				)
				const startId = '51000000-0000-4000-8000-000000000003'
				const start = await repo.reserveControl('default', jobId, 'start', { definitionVersion: 2, generation: 0 }, startId)
				await repo.markCompleted(startId, 'pending', { stopped: true })
				await repo.reserveControl(
					'default',
					jobId,
					'stop',
					{ definitionVersion: 2, generation: 1 },
					'51000000-0000-4000-8000-000000000004',
				)
				const stopped = await repo.reserveControl(
					'default',
					jobId,
					'start',
					{ definitionVersion: 2, generation: 2 },
					'51000000-0000-4000-8000-000000000005',
				)
				expect([start.operation.payload, stopped.operation.payload]).toMatchObject([
					{ kind: 'start', jobId },
					{ kind: 'start', jobId },
				])
				expect(stopped.job.generation).toBe(3)
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('validates expected numeric observations through the operation schema before reservation', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				const original = await readFile(stateFile, 'utf8')
				let sequence = 0
				for (const invalid of [
					null,
					'1',
					0.5,
					Number.MAX_SAFE_INTEGER + 1,
					Number.POSITIVE_INFINITY,
					Number.NEGATIVE_INFINITY,
					Number.NaN,
				]) {
					for (const field of ['definitionVersion', 'generation'] as const) {
						const expected = { definitionVersion: 1, generation: 0, [field]: invalid } as unknown as Pick<
							JobRecord,
							'definitionVersion' | 'generation'
						>
						sequence += 1
						const suffix = String(sequence).padStart(12, '0')
						const requestId = `70000000-0000-4000-8000-${suffix}`
						const editId = `71000000-0000-4000-8000-${suffix}`
						const deleteId = `72000000-0000-4000-8000-${suffix}`
						for (const action of [
							() => repo.edit('default', jobId, expected, definition('changed'), editId),
							() => repo.delete('default', jobId, expected, deleteId),
							() => repo.reserveControl('default', jobId, 'start', expected, requestId),
						])
							await expect(action()).rejects.toMatchObject({ code: 'invalid-definition' })
					}
				}
				expect(await readFile(stateFile, 'utf8')).toBe(original)
				expect(await repo.list('default')).toHaveLength(1)
				await expect(repo.getOperation('70000000-0000-4000-8000-000000000001')).rejects.toMatchObject({
					code: 'operation-not-found',
				})
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('reserves edit/delete intent without applying lifecycle effects in the repository', async () => {
			const { root, repo } = await fixture()
			try {
				const created = await repo.create('default', definition(), createId)
				const edited = await repo.edit(
					'default',
					jobId,
					{ definitionVersion: 1, generation: 0 },
					definition('replacement'),
					'50000000-0000-4000-8000-000000000001',
				)
				expect(edited.operation).toMatchObject({ state: 'pending', payload: { kind: 'edit' } })
				expect(await repo.show('default', jobId)).toMatchObject({ name: 'worker', definitionVersion: 1 })
				const deleted = await repo.delete(
					'default',
					jobId,
					{ definitionVersion: 1, generation: 0 },
					'50000000-0000-4000-8000-000000000002',
				)
				expect(deleted.operation).toMatchObject({ state: 'pending', payload: { kind: 'delete' } })
				expect(await repo.show('default', jobId)).toMatchObject({ id: created.job.id, name: 'worker' })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('cannot mark a pending definition edit complete without readback-backed finalization', async () => {
			const { root, repo } = await fixture()
			const editId = '50000000-0000-4000-8000-000000000005'
			try {
				await repo.create('default', definition(), createId)
				await repo.edit('default', jobId, { definitionVersion: 1, generation: 0 }, definition('replacement'), editId)
				const beforeFinalization = await readFile(repo.identity.stateFile, 'utf8')
				await expect(repo.markCompleted(editId, 'pending', { result: 'success' })).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				expect(await readFile(repo.identity.stateFile, 'utf8')).toBe(beforeFinalization)
				expect(await repo.getOperation(editId)).toMatchObject({ state: 'pending', payload: { kind: 'edit' } })
				expect(await repo.show('default', jobId)).toMatchObject({ name: 'worker', definitionVersion: 1 })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('keeps a delete tombstone and completed receipt replayable after job deletion and repository reopen', async () => {
			const { root, stateFile, repo } = await fixture()
			const deleteId = '53000000-0000-4000-8000-000000000001'
			const proof = {
				version: 1 as const,
				storeId: '10000000-0000-4000-8000-000000000001',
				requestId: deleteId,
				jobId,
				namespace: 'default',
				jobReference: 'worker',
				operationKind: 'delete' as const,
				expectedDefinitionVersion: 1,
				expectedGeneration: 0,
				ownership: 'verified-owned' as const,
				serviceState: 'inactive' as const,
				cgroupState: 'empty' as const,
				competingMutation: false as const,
				observedDefinition: null,
			}
			let reopened: JobsRepository | undefined
			try {
				await repo.create('default', definition(), createId)
				await repo.delete('default', jobId, { definitionVersion: 1, generation: 0 }, deleteId)
				const beforeFinalization = await readFile(stateFile, 'utf8')
				await expect(
					repo.finalizeDefinitionDeletion({ ...proof, observedDefinition: definition() }, { status: 'done' }),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				await expect(repo.finalizeDefinitionDeletion({ ...proof, namespace: 'other' }, { status: 'done' })).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				await expect(
					repo.finalizeDefinitionDeletion({ ...proof, jobReference: 'wrong-name' }, { status: 'done' }),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await readFile(stateFile, 'utf8')).toBe(beforeFinalization)
				const finalized = await repo.finalizeDefinitionDeletion(proof, { status: 'done' })
				expect(finalized).toMatchObject({
					replayed: false,
					job: expect.objectContaining({ id: jobId, name: 'worker' }),
					operation: { state: 'completed', payload: { kind: 'delete' } },
				})
				await expect(repo.show('default', jobId)).rejects.toMatchObject({ code: 'job-not-found' })
				await expect(repo.delete('default', jobId, { definitionVersion: 1, generation: 0 }, deleteId)).resolves.toMatchObject({
					replayed: true,
					operation: finalized.operation,
					job: null,
				})
				const bytesAfterDelete = await readFile(stateFile, 'utf8')
				await repo.close()
				reopened = await openJobsRepository({ stateFile })
				const operation = await reopened.getOperation(deleteId)
				expect(operation).toEqual(finalized.operation)
				await expect(
					reopened.finalizeDefinitionDeletion({ ...proof, namespace: 'other' }, { status: 'different' }),
				).rejects.toMatchObject({ code: 'request-conflict' })
				await expect(
					reopened.finalizeDefinitionDeletion({ ...proof, jobReference: 'wrong-name' }, { status: 'different' }),
				).rejects.toMatchObject({ code: 'request-conflict' })
				await expect(reopened.finalizeDefinitionDeletion(proof, { status: 'different' })).resolves.toMatchObject({
					replayed: true,
					operation,
				})
				await expect(reopened.delete('default', jobId, { definitionVersion: 1, generation: 0 }, deleteId)).resolves.toMatchObject({
					replayed: true,
					operation,
					job: null,
				})
				expect(await readFile(stateFile, 'utf8')).toBe(bytesAfterDelete)
				const persisted = JSON.parse(bytesAfterDelete) as Record<string, Record<string, Record<string, unknown>>>
				expect(persisted['trowelJobDefinitionTombstone']![jobId]).toEqual({
					jobId,
					storeId: proof.storeId,
					namespace: 'default',
					name: 'worker',
					deletedByRequestId: deleteId,
				})
				expect(persisted['trowelJob']?.[jobId]).toBeUndefined()
			} finally {
				await reopened?.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('requires J2-owned stopped and empty proof, exact operation binding and expected version before edit finalization', async () => {
			const { root, stateFile, repo } = await fixture()
			const editId = '53000000-0000-4000-8000-000000000002'
			const proof = {
				version: 1 as const,
				storeId: '10000000-0000-4000-8000-000000000001',
				requestId: editId,
				jobId,
				namespace: 'default',
				jobReference: jobId,
				operationKind: 'edit' as const,
				expectedDefinitionVersion: 1,
				expectedGeneration: 0,
				ownership: 'verified-owned' as const,
				serviceState: 'inactive' as const,
				cgroupState: 'empty' as const,
				competingMutation: false as const,
				observedDefinition: definition('replacement'),
			}
			try {
				await repo.create('default', definition(), createId)
				await repo.edit('default', jobId, { definitionVersion: 1, generation: 0 }, definition('replacement'), editId)
				const before = await readFile(stateFile, 'utf8')
				const invalid: Array<{ proof: unknown; code: 'operation-conflict' | 'stale-operation' }> = [
					{ proof: { ...proof, storeId: '10000000-0000-4000-8000-000000000009' }, code: 'operation-conflict' },
					{ proof: { ...proof, jobId: '30000000-0000-4000-8000-000000000009' }, code: 'operation-conflict' },
					{ proof: { ...proof, namespace: 'other' }, code: 'operation-conflict' },
					{ proof: { ...proof, jobReference: 'wrong-name' }, code: 'operation-conflict' },
					{ proof: { ...proof, expectedGeneration: 1 }, code: 'stale-operation' },
					{ proof: { ...proof, serviceState: 'active-or-unknown' }, code: 'operation-conflict' },
					{ proof: { ...proof, cgroupState: 'populated-or-unknown' }, code: 'operation-conflict' },
					{ proof: { ...proof, competingMutation: true }, code: 'operation-conflict' },
					{ proof: { ...proof, operationKind: 'delete' }, code: 'operation-conflict' },
					{ proof: { ...proof, observedDefinition: definition('not-requested') }, code: 'operation-conflict' },
				]
				for (const candidate of invalid)
					await expect(repo.finalizeDefinitionMutation(candidate.proof, { status: 'done' })).rejects.toMatchObject({
						code: candidate.code,
					})
				expect(await readFile(stateFile, 'utf8')).toBe(before)
				const finalized = await repo.finalizeDefinitionMutation(proof, { status: 'updated' })
				expect(finalized).toMatchObject({
					replayed: false,
					job: { name: 'replacement', definitionVersion: 2, generation: 0 },
					operation: { state: 'completed', payload: { kind: 'edit' } },
				})
				const bytesAfter = await readFile(stateFile, 'utf8')
				await repo.close()
				const reopened = await openJobsRepository({ stateFile })
				try {
					await expect(
						reopened.finalizeDefinitionMutation({ ...proof, namespace: 'other' }, { status: 'different' }),
					).rejects.toMatchObject({ code: 'request-conflict' })
					await expect(
						reopened.finalizeDefinitionMutation({ ...proof, jobReference: 'wrong-name' }, { status: 'different' }),
					).rejects.toMatchObject({ code: 'request-conflict' })
					await expect(reopened.finalizeDefinitionMutation(proof, { status: 'different' })).resolves.toMatchObject({
						replayed: true,
						operation: finalized.operation,
						job: finalized.job,
					})
					expect(await reopened.show('default', 'replacement')).toMatchObject({ definitionVersion: 2 })
					expect(await readFile(stateFile, 'utf8')).toBe(bytesAfter)
				} finally {
					await reopened.close()
				}
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects a competing pending start before reserving definition mutation', async () => {
			const { root, stateFile, repo } = await fixture()
			const startId = '53000000-0000-4000-8000-000000000003'
			const editId = '53000000-0000-4000-8000-000000000004'
			try {
				await repo.create('default', definition(), createId)
				await repo.reserveControl('default', jobId, 'start', { definitionVersion: 1, generation: 0 }, startId)
				const before = await readFile(stateFile, 'utf8')
				await expect(
					repo.edit('default', jobId, { definitionVersion: 1, generation: 0 }, definition('replacement'), editId),
				).rejects.toMatchObject({ code: 'stale-operation' })
				expect(await readFile(stateFile, 'utf8')).toBe(before)
				await expect(repo.getOperation(editId)).rejects.toMatchObject({ code: 'operation-not-found' })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('persists start generation before future effect and rejects stale observations', async () => {
			const { root, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				const start = await repo.reserveControl('default', jobId, 'start', { definitionVersion: 1, generation: 0 }, controlId)
				expect(start.job).toMatchObject({ generation: 1, eligible: true })
				expect(
					(await repo.reserveControl('default', jobId, 'start', { definitionVersion: 1, generation: 0 }, controlId)).replayed,
				).toBe(true)
				await expect(
					repo.edit(
						'default',
						jobId,
						{ definitionVersion: 1, generation: 0 },
						definition('new'),
						'20000000-0000-4000-8000-000000000003',
					),
				).rejects.toMatchObject({ code: 'stale-operation' })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rechecks same-request replay inside real concurrent sessions and persists one original operation', async () => {
			const { root, stateFile, repo } = await fixture()
			const other = await openJobsRepository({ stateFile })
			const stopId = '52000000-0000-4000-8000-000000000001'
			const deleteId = '52000000-0000-4000-8000-000000000002'
			const mismatchId = '52000000-0000-4000-8000-000000000003'
			try {
				await repo.create('default', definition(), createId)
				for (const [action, requestId, generation] of [
					['start', controlId, 0],
					['stop', stopId, 1],
				] as const) {
					const outcomes = await withConcurrentRequestMisses(requestId, () =>
						Promise.allSettled([
							repo.reserveControl('default', 'worker', action, { definitionVersion: 1, generation }, requestId),
							other.reserveControl('default', 'worker', action, { definitionVersion: 1, generation }, requestId),
						]),
					)
					expect(outcomes.every((outcome) => outcome.status === 'fulfilled')).toBe(true)
					const results = outcomes.map((outcome) => (outcome.status === 'fulfilled' ? outcome.value : null))
					expect(results[0]?.job).toEqual(results[1]?.job)
					expect(results[0]?.operation).toEqual(results[1]?.operation)
					expect(results.filter((result) => result?.replayed)).toHaveLength(1)
					expect(results[0]?.job.generation).toBe(generation + 1)
				}
				const deleteOutcomes = await withConcurrentRequestMisses(deleteId, () =>
					Promise.allSettled([
						repo.delete('default', 'worker', { definitionVersion: 1, generation: 2 }, deleteId),
						other.delete('default', 'worker', { definitionVersion: 1, generation: 2 }, deleteId),
					]),
				)
				expect(deleteOutcomes.every((outcome) => outcome.status === 'fulfilled')).toBe(true)
				const deletions = deleteOutcomes.map((outcome) => (outcome.status === 'fulfilled' ? outcome.value : null))
				expect(deletions[0]?.job).toEqual(deletions[1]?.job)
				expect(deletions[0]?.operation).toEqual(deletions[1]?.operation)
				expect(deletions.filter((result) => result?.replayed)).toHaveLength(1)
				const beforeConflict = await readFile(stateFile, 'utf8')
				const mismatchOutcomes = await withConcurrentRequestMisses(mismatchId, () =>
					Promise.allSettled([
						repo.reserveControl('default', 'worker', 'start', { definitionVersion: 1, generation: 2 }, mismatchId),
						other.reserveControl('default', 'worker', 'stop', { definitionVersion: 1, generation: 2 }, mismatchId),
					]),
				)
				expect(mismatchOutcomes.filter((outcome) => outcome.status === 'fulfilled')).toHaveLength(1)
				expect(mismatchOutcomes.filter((outcome) => outcome.status === 'rejected')).toHaveLength(1)
				const rejected = mismatchOutcomes.find((outcome) => outcome.status === 'rejected')
				expect(rejected).toMatchObject({ reason: { code: 'request-conflict' } })
				const afterConflict = JSON.parse(await readFile(stateFile, 'utf8')) as Record<
					string,
					Record<string, Record<string, unknown>>
				>
				expect(afterConflict['trowelJob']![jobId]!.generation).toBe(3)
				expect(afterConflict['trowelJobOperation']![mismatchId]).toMatchObject({
					requestId: mismatchId,
					payload: { kind: expect.any(String) },
				})
				expect(Object.keys(afterConflict['trowelJobOperation']!)).toHaveLength(
					Object.keys(JSON.parse(beforeConflict)['trowelJobOperation'] as object).length + 1,
				)
				const bytesBeforeMismatchedReplay = await readFile(stateFile, 'utf8')
				const conflictingAction =
					(afterConflict['trowelJobOperation']![mismatchId]!.payload as { kind: string }).kind === 'start' ? 'stop' : 'start'
				await expect(
					repo.reserveControl('default', 'worker', conflictingAction, { definitionVersion: 1, generation: 2 }, mismatchId),
				).rejects.toMatchObject({ code: 'request-conflict' })
				expect(await readFile(stateFile, 'utf8')).toBe(bytesBeforeMismatchedReplay)
				await repo.close()
				const reopened = await openJobsRepository({ stateFile })
				try {
					expect(await reopened.show('default', 'worker')).toMatchObject({ generation: 3, eligible: expect.any(Boolean) })
					expect(await reopened.getOperation(mismatchId)).toEqual(afterConflict['trowelJobOperation']![mismatchId])
				} finally {
					await reopened.close()
				}
			} finally {
				await other.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('serializes competing real Repo sessions and prevents duplicate namespace/name admission', async () => {
			const { root, stateFile, repo } = await fixture()
			const other = await openJobsRepository({ stateFile })
			try {
				const outcomes = await Promise.allSettled([
					repo.create('parallel', definition('single'), '40000000-0000-4000-8000-000000000001'),
					other.create('parallel', definition('single'), '40000000-0000-4000-8000-000000000002'),
				])
				expect(outcomes.filter((outcome) => outcome.status === 'fulfilled')).toHaveLength(1)
				expect(outcomes.filter((outcome) => outcome.status === 'rejected')).toHaveLength(1)
				expect(await repo.list('parallel')).toHaveLength(1)
			} finally {
				await other.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects noncanonical request IDs before lookup/reservation', async () => {
			const { root, repo } = await fixture()
			try {
				for (const invalid of [
					'abcdefab-cdef-4abc-8abc-abcdefabcdef'.toUpperCase(),
					'20000000-0000-1000-8000-000000000001',
					'20000000-0000-4000-7000-000000000001',
					`${createId}/x`,
					`${createId}\0`,
					` ${createId}`,
				]) {
					await expect(repo.create('default', definition(), invalid)).rejects.toMatchObject({ code: 'invalid-request-id' })
				}
				expect((await repo.list('default')).length).toBe(0)
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects malformed schema outcomes before writing while admitting finite JSON', async () => {
			const { root, stateFile, repo } = await fixture()
			let reopened: JobsRepository | undefined
			try {
				await repo.create('default', definition(), createId)
				const original = await readFile(stateFile, 'utf8')
				for (const outcome of [
					null,
					[],
					{ value: Number.NaN },
					{ nested: [Number.POSITIVE_INFINITY] },
					{ value: undefined },
					{ value: 1n },
				]) {
					await expect(repo.markCompleted(createId, 'pending', outcome)).rejects.toMatchObject({ code: 'operation-conflict' })
					expect(await readFile(stateFile, 'utf8')).toBe(original)
				}
				for (const invalid of [Number.NaN, Number.NEGATIVE_INFINITY, undefined, () => true, Symbol('invalid'), 1n]) {
					for (const nested of [{ invalid }, [{ invalid }], [{ nested: [{ invalid }] }]]) {
						for (const transition of [
							() => repo.markCompleted(createId, 'pending', { preserved: { value: 'literal' }, nested }),
							() => repo.markUncertain(createId, 'pending', { preserved: { value: 'literal' }, nested }),
						]) {
							await expect(transition()).rejects.toMatchObject({ code: 'operation-conflict' })
							expect(await readFile(stateFile, 'utf8')).toBe(original)
						}
					}
				}
				const acceptedOutcome = {
					preserved: { value: 'literal', list: [1, true, null, { text: 'nested' }] },
					deep: [{ deeper: { values: ['a', 2, false] } }],
				}
				await expect(repo.markCompleted(createId, 'pending', acceptedOutcome)).resolves.toMatchObject({
					state: 'completed',
					outcome: acceptedOutcome,
				})
				const persisted = await readFile(stateFile, 'utf8')
				await repo.close()
				reopened = await openJobsRepository({ stateFile })
				expect(await reopened.getOperation(createId)).toMatchObject({ state: 'completed', outcome: acceptedOutcome })
				expect(await readFile(stateFile, 'utf8')).toBe(persisted)
			} finally {
				if (reopened) await reopened.close()
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('fences stale outcome updates and reserves delete intent before effects', async () => {
			const { root, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				await repo.markUncertain(createId, 'pending', { observed: 'unknown' })
				await expect(repo.markUncertain(createId, 'pending', { stale: true })).rejects.toMatchObject({ code: 'stale-operation' })
				const deleted = await repo.delete('default', jobId, { definitionVersion: 1, generation: 0 }, controlId)
				expect(deleted.job?.id).toBe(jobId)
				expect(await repo.getOperation(controlId)).toMatchObject({ state: 'pending', jobId })
				expect(await repo.show('default', jobId)).toMatchObject({ id: jobId })
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('admits lifecycle locks only through physical directories before callbacks', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-jobs-lifecycle-parents-'))
			const target = path.join(root, 'target')
			const obstacle = path.join(root, 'not-a-directory')
			await mkdir(target, { mode: 0o700 })
			await symlink(target, path.join(root, 'link'))
			await writeFile(obstacle, 'preserve')
			const id = '10000000-0000-4000-8000-000000000001'
			try {
				let callbackRan = false
				await expect(
					withJobLifecycleLock(path.join(root, 'link', 'new', 'nested', 'state.json'), id, async () => {
						callbackRan = true
					}),
				).rejects.toMatchObject({ code: 'permission-denied' })
				expect(callbackRan).toBe(false)
				expect(await readdir(target)).toEqual([])
				await expect(
					withJobLifecycleLock(path.join(obstacle, 'new', 'nested', 'state.json'), id, async () => {
						callbackRan = true
					}),
				).rejects.toMatchObject({ code: 'permission-denied' })
				expect(callbackRan).toBe(false)
				expect(await readdir(root)).toEqual(['link', 'not-a-directory', 'target'])
				expect(await readFile(obstacle, 'utf8')).toBe('preserve')

				const stateFile = path.join(root, 'one', 'two', 'state.json')
				await withJobLifecycleLock(stateFile, id, async () => {
					callbackRan = true
				})
				expect(callbackRan).toBe(true)
				expect((await lstat(path.join(root, 'one'))).mode & 0o777).toBe(0o700)
				expect((await lstat(path.join(root, 'one', 'two'))).mode & 0o777).toBe(0o700)
				expect((await lstat(path.join(root, 'one', 'two', 'locks'))).mode & 0o777).toBe(0o700)
				expect((await lstat(path.join(root, 'one', 'two', 'locks', `job-${id}.lock`))).mode & 0o777).toBe(0o600)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects a concurrently held native per-job lifecycle lock', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				let release: (() => void) | undefined
				let acquired: (() => void) | undefined
				const gotLock = new Promise<void>((resolve) => {
					acquired = resolve
				})
				const waitRelease = new Promise<void>((resolve) => {
					release = resolve
				})
				const held = withJobLifecycleLock(stateFile, jobId, async () => {
					acquired?.()
					await waitRelease
				})
				await gotLock
				await expect(withJobLifecycleLock(stateFile, jobId, async () => undefined)).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				release?.()
				await held
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('uses native OS-released per-job lock and preserves lockfile identity', async () => {
			const { root, stateFile, repo } = await fixture()
			try {
				await repo.create('default', definition(), createId)
				let ran = false
				await withJobLifecycleLock(stateFile, jobId, async () => {
					ran = true
				})
				expect(ran).toBe(true)
				const lock = await lstat(join(path.dirname(stateFile), 'locks', `job-${jobId}.lock`))
				expect(lock.isFile()).toBe(true)
			} finally {
				await repo.close()
				await rm(root, { recursive: true, force: true })
			}
		})
	})
}
