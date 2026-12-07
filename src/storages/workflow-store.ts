import { AsyncLocalStorage } from 'node:async_hooks'
import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { Field, Repo, type OrmAdapter, type RepoSurface } from 'equipped/orm'
import type { InMemoryAdapter } from 'equipped/orm/adapters/in-memory'
import { JsonAdapter } from 'equipped/orm/adapters/json'
import { PipeError, v } from 'valleyed'

import { createRepoGit } from '../utils/git-ops.ts'
import { withGitReadController } from '../utils/git-read-controller.ts'
import { slug } from '../utils/slug.ts'
import { authenticateRevisionProposal, createRevisionSnapshot, type RevisionCessation } from '../work/revisions.ts'
import {
	changeSchema,
	candidateSchema,
	executionSchema,
	failureEpisodeSchema,
	findingSchema,
	assessmentSchema,
	attemptSchema,
	gateSchema,
	grantSchema,
	outputChunkSchema,
	revisionSchema,
	receiptSchema,
	grillSchema,
	laneSchema,
	operationSchema,
	proposalSchema,
	decisionSchema,
	resourceSchema,
	shippingRequestSchema,
	sliceSchema,
	storeSchema,
	storageSchemas,
	validateExpectedObservations,
	validateStoredRecord,
	type ImmutableSchema,
	type ProjectionSchema,
	type FailureEpisodeRecord,
	type CandidateRecord,
	type ChangeRecord,
	type ExecutionRecord,
	type OperationRecord,
	type ReceiptRecord,
	type ResourceRecord,
	type RevisionRecord,
	type ShippingRequestRecord,
	type SliceRecord,
	type GrantRecord,
	type OutputChunkRecord,
	type AssessmentRecord,
	type AttemptRecord,
	type GateRecord,
	type StoreRecord,
	type StorageSchema,
	type StoredRecord,
} from './models.ts'

export type WorkflowStoreIdentity = {
	projectRoot: string
	projectId: string
	filePath: string
}

export type WorkflowStoreOptions = WorkflowStoreIdentity & {
	initialize?: boolean
	adapter?: WorkflowAdapter
}

type WorkflowAdapter = (JsonAdapter | InMemoryAdapter) & Pick<OrmAdapter, 'connect' | 'disconnect'>

export type RepositoryErrorCode =
	| 'not-initialized'
	| 'foreign-store'
	| 'unsupported-format'
	| 'record-not-found'
	| 'record-conflict'
	| 'immutable-record'
	| 'identity-change'
	| 'stale-transition'
	| 'invalid-record'
	| 'closed'

export type ProjectView = { changes: ChangeRecord[]; lanes: Array<StoredRecord<typeof laneSchema>> }
export type ChangeView = {
	change: ChangeRecord
	slices: SliceRecord[]
	activeRevision: RevisionRecord | null
	operations: OperationRecord[]
}
export type OperationView = {
	operation: OperationRecord
	resources: ResourceRecord[]
	executions: ExecutionRecord[]
	attempts: AttemptRecord[]
	failureEpisodes: FailureEpisodeRecord[]
	grants: GrantRecord[]
	candidates: CandidateRecord[]
	gates: GateRecord[]
	assessments: AssessmentRecord[]
	receipts: ReceiptRecord[]
	output: OutputChunkRecord[]
}

type OperationChildSchema =
	| typeof resourceSchema
	| typeof executionSchema
	| typeof attemptSchema
	| typeof failureEpisodeSchema
	| typeof grantSchema
	| typeof candidateSchema
	| typeof gateSchema
	| typeof assessmentSchema
	| typeof receiptSchema
type OperationChildRecord<S extends OperationChildSchema> = StoredRecord<S> & { operationId: string }

// Imported storage schemas have fixed fields/pipe graphs; compile metadata may change.
const compiledLookupPipes = new Map<StorageSchema, ReturnType<typeof v.compile>>()
const compiledKnownFieldPipes = new Map<StorageSchema, ReturnType<typeof v.compile>>()

function validateLookupId(schema: StorageSchema, id: string, label: string): void {
	let pipe = compiledLookupPipes.get(schema)
	if (!pipe) {
		pipe = v.compile(schema.pkField.pipe, { allErrors: true })
		if (storageSchemas.includes(schema)) compiledLookupPipes.set(schema, pipe)
	}
	const result = pipe(id)
	if (result instanceof PipeError)
		throw new WorkflowRepositoryError(
			'invalid-record',
			`Invalid ${label} identifier: ${result.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
		)
}

function assertKnownFields(schema: StorageSchema, value: unknown): void {
	let pipe = compiledKnownFieldPipes.get(schema)
	if (!pipe) {
		pipe = v.compile(v.record(v.in(Object.keys(schema.fields)), v.any()), { allErrors: true })
		if (storageSchemas.includes(schema)) compiledKnownFieldPipes.set(schema, pipe)
	}
	const result = pipe(value)
	if (result instanceof PipeError)
		throw new WorkflowRepositoryError(
			'invalid-record',
			`Invalid '${schema.name}' record: ${result.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
		)
}

export class WorkflowRepositoryError extends Error {
	readonly code: RepositoryErrorCode
	constructor(code: RepositoryErrorCode, message: string) {
		super(message)
		this.code = code
		this.name = 'WorkflowRepositoryError'
	}
}

export class WorkflowStore {
	#sessionReads = new AsyncLocalStorage<{ open: boolean }>()
	readonly identity: WorkflowStoreIdentity
	#repo: RepoSurface<WorkflowAdapter>
	#adapter: WorkflowAdapter
	#closed = false
	#connected = false

	private constructor(adapter: WorkflowAdapter, identity: WorkflowStoreIdentity) {
		this.#adapter = adapter
		this.#repo = Repo.from(adapter)
			.resolve((name: string) => ({ table: name }))
			.build()
		this.identity = identity
	}

	static async open(options: WorkflowStoreOptions): Promise<WorkflowStore> {
		const store = new WorkflowStore(options.adapter ?? JsonAdapter.create({ filePath: options.filePath }), {
			projectRoot: options.projectRoot,
			projectId: options.projectId,
			filePath: options.filePath,
		})
		try {
			await store.#adapter.connect?.()
			store.#connected = true
			await store.#validateAllRecords()
			const marker = await store.readMarkerOrNull()
			if (marker) store.#assertIdentity(marker)
			else if (options.initialize) await store.withRunnerLock(async () => {}, true)
			return store
		} catch (error) {
			await store.close().catch(() => undefined)
			throw error
		}
	}

	async initialize(): Promise<StoreRecord> {
		this.#assertOpen()
		return this.#repo.session(async () => {
			await this.#validateAllRecords()
			const existing = await this.readMarkerOrNull()
			if (existing) {
				this.#assertIdentity(existing)
				return existing
			}
			for (const schema of storageSchemas) {
				if (schema.name === storeSchema.name) continue
				if ((await this.#repo.on(schema).all().count()) !== 0)
					throw new WorkflowRepositoryError(
						'foreign-store',
						`Cannot initialize workflow store: non-empty table '${schema.name}' has no store marker.`,
					)
			}
			const marker: StoreRecord = {
				id: 'singleton',
				formatVersion: 1,
				projectRoot: this.identity.projectRoot,
				projectId: this.identity.projectId,
				nextEntityId: '1',
				nextLaneId: '1',
				createdAt: new Date().toISOString(),
			}
			return this.#repo.on(storeSchema).one().create(marker)
		})
	}

	async readMarker(): Promise<StoreRecord> {
		const marker = await this.readMarkerOrNull()
		if (!marker)
			throw new WorkflowRepositoryError(
				'not-initialized',
				`Workflow store is not initialized at '${this.identity.filePath}'; initialize it with a valid mutating request first.`,
			)
		this.#assertIdentity(marker)
		return marker
	}

	async readMarkerOrNull(): Promise<StoreRecord | null> {
		this.#assertOpen()
		validateLookupId(storeSchema, 'singleton', 'store marker')
		if (this.#sessionReads.getStore()?.open) {
			const row = this.#adapter.stores.get(storeSchema.name)?.get('singleton')
			return row ? this.#admit(storeSchema, row) : null
		}
		const row = await this.#repo.on(storeSchema).one().id('singleton').find()
		return row ? this.#admit(storeSchema, row) : null
	}

	async read<S extends StorageSchema>(schema: S, id: string): Promise<StoredRecord<S> | null> {
		this.#assertOpen()
		validateLookupId(schema, id, `${schema.name} row`)
		await this.readMarker()
		if (this.#sessionReads.getStore()?.open) {
			const row = this.#adapter.stores.get(schema.name)?.get(id)
			return row ? this.#admit(schema, row) : null
		}
		const row = await this.#repo
			.on(schema)
			.one()
			.id(id as never)
			.find()
		return row ? this.#admit(schema, row) : null
	}

	async list<S extends StorageSchema>(schema: S): Promise<StoredRecord<S>[]> {
		this.#assertOpen()
		await this.readMarker()
		if (this.#sessionReads.getStore()?.open) {
			const rows = this.#adapter.stores.get(schema.name)
			return rows ? [...rows.values()].map((row) => this.#admit(schema, row)) : []
		}
		const rows = await this.#repo.on(schema).all().find()
		return rows.map((row) => this.#admit(schema, row))
	}

	async allocateEntityId(): Promise<string> {
		return this.#allocate('nextEntityId')
	}

	async allocateLaneId(): Promise<string> {
		return this.#allocate('nextLaneId')
	}

	async insertImmutable<S extends ImmutableSchema>(schema: S, record: StoredRecord<S>): Promise<StoredRecord<S>> {
		this.#assertOpen()
		if (!immutableSchemaNames.has(schema.name))
			throw new WorkflowRepositoryError('immutable-record', `Schema '${schema.name}' is not append-only history.`)
		if (schema === outputChunkSchema)
			throw new WorkflowRepositoryError(
				'immutable-record',
				'Output chunks must use appendOutputChunk to enforce stream sequence admission.',
			)
		return this.#withSession(async () => {
			await this.readMarker()
			const recordId = (record as StoredRecord<StorageSchema>).id
			const currentRaw = await this.#repo
				.on(schema)
				.one()
				.id(recordId as never)
				.find()
			const current = currentRaw ? this.#admit(schema, currentRaw) : null
			if (current)
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert '${schema.name}' record '${recordId}': the identifier is already in use.`,
				)
			const admitted = this.#admit(schema, record)
			return this.#repo
				.on(schema)
				.one()
				.create(admitted as never) as unknown as StoredRecord<S>
		})
	}

	async insertProjection<S extends ProjectionSchema>(schema: S, record: StoredRecord<S>): Promise<StoredRecord<S>> {
		if (!projectionSchemaNames.has(schema.name))
			throw new WorkflowRepositoryError(
				'immutable-record',
				`Schema '${schema.name}' is not a mutable projection.`,
			)
		if (
			schema === changeSchema ||
			schema === sliceSchema ||
			schema === operationSchema ||
			schema === resourceSchema ||
			schema === failureEpisodeSchema
		)
			throw new WorkflowRepositoryError(
				'immutable-record',
				`Schema '${schema.name}' requires its named domain admission path.`,
			)
		return this.#insertProjection(schema, record)
	}

	async insertLane(record: StoredRecord<typeof laneSchema>): Promise<StoredRecord<typeof laneSchema>> {
		return this.insertProjection(laneSchema, record)
	}
	async insertGrill(record: StoredRecord<typeof grillSchema>): Promise<StoredRecord<typeof grillSchema>> {
		return this.insertProjection(grillSchema, record)
	}
	async transitionGrill(
		expected: StoredRecord<typeof grillSchema>,
		next: StoredRecord<typeof grillSchema>,
		event: Record<string, unknown>,
	): Promise<StoredRecord<typeof grillSchema>> {
		const admitted = this.#admit(grillSchema, next)
		if (
			expected.initialRequest !== admitted.initialRequest ||
			expected.createdAt !== admitted.createdAt ||
			(expected.materializedChangeId !== null &&
				admitted.materializedChangeId !== expected.materializedChangeId) ||
			(expected.acceptedOutcome !== null && admitted.acceptedOutcome !== expected.acceptedOutcome) ||
			(expected.resumeDisposition !== 'pending' && admitted.resumeDisposition !== expected.resumeDisposition)
		)
			throw new WorkflowRepositoryError(
				'identity-change',
				'Grill original request/outcome/disposition history cannot be rewritten.',
			)
		return this.#transition(grillSchema, expected.id, expected, () => ({
			...admitted,
			snapshot: {
				...admitted.snapshot,
				history: [...((expected.snapshot.history as unknown[]) ?? []), { ...event, at: admitted.updatedAt }],
			},
		}))
	}
	async transitionLane(
		expected: StoredRecord<typeof laneSchema>,
		next: StoredRecord<typeof laneSchema>,
		event: Record<string, unknown>,
	): Promise<StoredRecord<typeof laneSchema>> {
		const admitted = this.#admit(laneSchema, next)
		if (
			expected.targetBranch !== admitted.targetBranch ||
			expected.branch !== admitted.branch ||
			expected.worktreePath !== admitted.worktreePath ||
			expected.createdAt !== admitted.createdAt ||
			(expected.closedAt !== null && admitted.closedAt !== expected.closedAt)
		)
			throw new WorkflowRepositoryError(
				'identity-change',
				'Lane local identity/closed history cannot be rewritten.',
			)
		return this.#transition(laneSchema, expected.id, expected, () => ({
			...admitted,
			metadata: {
				...admitted.metadata,
				history: [
					...((expected.metadata.history as unknown[]) ?? []),
					{ ...event, at: new Date().toISOString() },
				],
			},
		}))
	}
	async insertFinding(record: StoredRecord<typeof findingSchema>): Promise<StoredRecord<typeof findingSchema>> {
		return this.insertProjection(findingSchema, record)
	}
	async insertShippingRequest(
		record: StoredRecord<typeof shippingRequestSchema>,
	): Promise<StoredRecord<typeof shippingRequestSchema>> {
		return this.insertProjection(shippingRequestSchema, record)
	}
	async insertInitialSlice(record: SliceRecord): Promise<SliceRecord> {
		return this.#repo.session(async () => {
			await this.readMarker()
			const sliceChangeId = record.changeId
			if (!(await this.read(changeSchema, sliceChangeId)))
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot admit Slice '${record.id}' for missing Change '${sliceChangeId}'.`,
				)
			const admitted = this.#admit(sliceSchema, record)
			return this.#createProjection(sliceSchema, admitted)
		})
	}

	async admitFailureEpisode(record: FailureEpisodeRecord, receipt: ReceiptRecord): Promise<FailureEpisodeRecord> {
		const admitted = this.#admit(failureEpisodeSchema, record)
		this.#assertBinding(admitted.changeId, admitted.operationId, receipt)
		return this.#withSession(async () => {
			await this.readMarker()
			const persisted = this.#admit(failureEpisodeSchema, record)
			if (!(await this.read(changeSchema, persisted.changeId)))
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot admit FailureEpisode '${persisted.id}' for missing Change '${persisted.changeId}'.`,
				)
			const operation = await this.read(operationSchema, persisted.operationId)
			if (!operation || operation.changeId !== persisted.changeId)
				throw new WorkflowRepositoryError(
					'identity-change',
					`FailureEpisode '${persisted.id}' must match an existing Operation and Change.`,
				)
			if (await this.read(failureEpisodeSchema, persisted.id))
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert FailureEpisode '${persisted.id}': the identifier is already in use.`,
				)
			await this.#appendReceipt(receipt)
			return this.#createProjection(failureEpisodeSchema, persisted)
		})
	}

	async admitChange(record: ChangeRecord, receipt: ReceiptRecord): Promise<ChangeRecord> {
		this.#assertBinding(record.id, null, receipt)
		return this.#repo.session(async () => {
			await this.readMarker()
			const admitted = this.#admit(changeSchema, record)
			if (await this.read(changeSchema, admitted.id))
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert Change '${admitted.id}': the identifier is already in use.`,
				)
			await this.insertImmutable(receiptSchema, this.#admit(receiptSchema, receipt))
			return this.#createProjection(changeSchema, admitted)
		})
	}

	async admitSlice(record: SliceRecord, receipt: ReceiptRecord): Promise<SliceRecord> {
		this.#assertBinding(record.changeId, null, receipt)
		return this.#repo.session(async () => {
			await this.readMarker()
			if (!(await this.read(changeSchema, record.changeId)))
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot admit Slice '${record.id}' for missing Change '${record.changeId}'.`,
				)
			const admitted = this.#admit(sliceSchema, record)
			if (await this.read(sliceSchema, admitted.id))
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert Slice '${admitted.id}': the identifier is already in use.`,
				)
			await this.insertImmutable(receiptSchema, this.#admit(receiptSchema, receipt))
			return this.#createProjection(sliceSchema, admitted)
		})
	}

	async assertChangeDispatchable(changeId: string): Promise<ChangeRecord> {
		return this.#withSession(async () => {
			const change = await this.read(changeSchema, changeId),
				history = await this.readReceiptKinds(['change-abort-requested'])
			if (
				!change ||
				change.closedAt !== null ||
				history.some((r) => r.changeId === changeId && r.kind === 'change-abort-requested')
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Change is closed or Abort requested; no new work dispatch.',
				)
			return change
		})
	}

	async admitOperation(record: OperationRecord, receipt: ReceiptRecord): Promise<OperationRecord> {
		this.#assertBinding(record.changeId, record.id, receipt)
		this.#assertOperationReceipt(record, receipt)
		return this.#repo.session(async () => {
			await this.readMarker()
			const admitted = this.#admit(operationSchema, record)
			const change = await this.read(changeSchema, admitted.changeId)
			if (!change)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot admit Operation '${admitted.id}' for missing Change '${admitted.changeId}'.`,
				)
			await this.assertChangeDispatchable(admitted.changeId)
			if (change.activeRevisionId !== null && change.activeRevisionId !== admitted.revisionId)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Operation '${admitted.id}' revision does not match the current Change revision.`,
				)
			const revision = await this.read(revisionSchema, admitted.revisionId)
			if (!revision || revision.changeId !== admitted.changeId)
				throw new WorkflowRepositoryError(
					'identity-change',
					`Operation '${admitted.id}' must use a Revision belonging to its Change.`,
				)
			if (await this.read(operationSchema, admitted.id))
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert Operation '${admitted.id}': the identifier is already in use.`,
				)
			await this.insertImmutable(receiptSchema, this.#admit(receiptSchema, receipt))
			return this.#createProjection(operationSchema, admitted)
		})
	}

	async admitResource(record: ResourceRecord, receipt: ReceiptRecord): Promise<ResourceRecord> {
		this.#assertBinding(record.changeId, record.operationId, receipt)
		return this.#withSession(async () => {
			await this.readMarker()
			const operation = await this.read(operationSchema, record.operationId)
			if (!operation)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot admit Resource for missing Operation '${record.operationId}'.`,
				)
			if (operation.changeId !== record.changeId)
				throw new WorkflowRepositoryError(
					'identity-change',
					'Resource and Operation belong to different Changes.',
				)
			if (record.executionId !== null) {
				const execution = await this.read(executionSchema, record.executionId)
				if (!execution)
					throw new WorkflowRepositoryError(
						'record-not-found',
						`Cannot admit Resource for missing Execution '${record.executionId}'.`,
					)
				if (execution.changeId !== record.changeId || execution.operationId !== record.operationId)
					throw new WorkflowRepositoryError(
						'identity-change',
						'Resource and Execution must belong to the same Change and Operation.',
					)
			}
			const admitted = this.#admit(resourceSchema, record)
			if (await this.read(resourceSchema, admitted.id))
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert Resource '${admitted.id}': the identifier is already in use.`,
				)
			await this.insertImmutable(receiptSchema, this.#admit(receiptSchema, receipt))
			return this.#createProjection(resourceSchema, admitted)
		})
	}

	async recordFailureGrant(grant: GrantRecord, expectedLimit: string): Promise<FailureEpisodeRecord> {
		this.#assertOpen()
		const admitted = this.#admit(grantSchema, grant)
		try {
			validateExpectedObservations(failureEpisodeSchema, { limit: expectedLimit }, admitted.episodeId)
		} catch (error) {
			throw new WorkflowRepositoryError('invalid-record', error instanceof Error ? error.message : String(error))
		}
		return this.#withSession(async () => {
			await this.readMarker()
			const episode = await this.read(failureEpisodeSchema, admitted.episodeId)
			if (!episode)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot grant allowance for missing failure episode '${admitted.episodeId}'.`,
				)
			if (admitted.changeId !== episode.changeId || admitted.operationId !== episode.operationId)
				throw new WorkflowRepositoryError(
					'identity-change',
					`Grant '${admitted.id}' must match failure episode Change and Operation identity.`,
				)
			if (
				(admitted.kind === 'recovery' && episode.kind !== 'recovery') ||
				(admitted.kind === 'rework' && episode.kind !== 'rework')
			)
				throw new WorkflowRepositoryError(
					'identity-change',
					`Grant kind must match failure episode '${episode.id}'.`,
				)
			if (!episode.open)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Cannot add allowance to closed failure episode '${episode.id}'.`,
				)
			if (episode.limit !== expectedLimit)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Failure episode '${episode.id}' allowance changed.`,
				)
			const nextLimit = (BigInt(episode.limit) + BigInt(admitted.count)).toString()
			const updated = await this.#transition(
				failureEpisodeSchema,
				episode.id,
				{ limit: expectedLimit, open: true },
				(current) => ({ ...current, limit: nextLimit }),
				'grant',
			)
			await this.insertImmutable(grantSchema, admitted)
			return updated
		})
	}

	async admitFailureAttempt(
		episodeId: string,
		expectedUsed: string,
		receipt: ReceiptRecord,
	): Promise<FailureEpisodeRecord> {
		this.#assertOpen()
		try {
			validateExpectedObservations(failureEpisodeSchema, { used: expectedUsed }, episodeId)
		} catch (error) {
			throw new WorkflowRepositoryError('invalid-record', error instanceof Error ? error.message : String(error))
		}
		validateLookupId(failureEpisodeSchema, episodeId, 'failure episode')
		return this.#withSession(async () => {
			await this.readMarker()
			const episode = await this.read(failureEpisodeSchema, episodeId)
			if (!episode)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot consume missing failure episode '${episodeId}'.`,
				)
			if (!episode.open || episode.used !== expectedUsed)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Failure episode '${episodeId}' is closed or its consumed count changed.`,
				)
			if (receipt.changeId !== episode.changeId || receipt.operationId !== episode.operationId)
				throw new WorkflowRepositoryError(
					'identity-change',
					`Attempt receipt must match failure episode '${episodeId}' Change and Operation identity.`,
				)
			if (BigInt(episode.used) >= BigInt(episode.limit))
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Failure episode '${episodeId}' has no remaining allowance.`,
				)
			const nextUsed = (BigInt(episode.used) + 1n).toString()
			const updated = await this.#transition(
				failureEpisodeSchema,
				episodeId,
				{ used: expectedUsed, limit: episode.limit, open: true },
				(current) => ({ ...current, used: nextUsed }),
				'consume',
			)
			await this.#appendReceipt(receipt)
			return updated
		})
	}

	async closeFailureEpisode(
		episodeId: string,
		expectedUsed: string,
		closedAt: string,
		receipt: ReceiptRecord,
	): Promise<FailureEpisodeRecord> {
		this.#assertOpen()
		try {
			validateExpectedObservations(failureEpisodeSchema, { used: expectedUsed }, episodeId)
		} catch (error) {
			throw new WorkflowRepositoryError('invalid-record', error instanceof Error ? error.message : String(error))
		}
		validateLookupId(failureEpisodeSchema, episodeId, 'failure episode')
		return this.#withSession(async () => {
			await this.readMarker()
			const episode = await this.read(failureEpisodeSchema, episodeId)
			if (!episode)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot close missing failure episode '${episodeId}'.`,
				)
			if (!episode.open || episode.used !== expectedUsed)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Failure episode '${episodeId}' is closed or its consumed count changed.`,
				)
			if (receipt.changeId !== episode.changeId || receipt.operationId !== episode.operationId)
				throw new WorkflowRepositoryError(
					'identity-change',
					`Closure receipt must match failure episode '${episodeId}' Change and Operation identity.`,
				)
			// Bind closure admission to already-published host Gate history, not a caller's
			// invented createdAt cutoff. The historical reader repeats this join at the
			// immutable closure's insertion position; future Gates do not revoke it.
			const gateId = receipt.payload.gateId
			if (typeof gateId === 'string') {
				validateLookupId(gateSchema, gateId, 'closure Gate')
				const gate = await this.read(gateSchema, gateId)
				if (gate?.status === 'passed') {
					const history = await this.readReceiptPublicationHistory()
					const phaseIds = new Set(
						(await this.list(gateSchema))
							.filter(
								(row) =>
									row.changeId === gate.changeId &&
									row.candidateId === gate.candidateId &&
									row.step === gate.step,
							)
							.map((row) => row.id),
					)
					const terminals = history.filter(
						(row) => row.kind === 'verification-gate-terminal' && phaseIds.has(String(row.payload.gateId)),
					)
					const latest = terminals.at(-1)
					if (!latest || latest.payload.gateId !== gate.id || latest.payload.outcome !== 'passed')
						throw new WorkflowRepositoryError(
							'stale-transition',
							'Closure publication requires the latest already-published successful Gate terminal.',
						)
				}
			}
			const updated = await this.#transition(
				failureEpisodeSchema,
				episodeId,
				{ used: expectedUsed, limit: episode.limit, open: true },
				(current) => ({ ...current, open: false, closedAt }),
				'close',
			)
			await this.#appendReceipt(receipt)
			return updated
		})
	}

	async appendReceiptAndTransition<S extends ProjectionSchema>(
		schema: S,
		id: string,
		expected: Partial<StoredRecord<S>>,
		receipt: ReceiptRecord,
		admit: (current: StoredRecord<S>) => StoredRecord<S>,
	): Promise<StoredRecord<S>> {
		this.#assertOpen()
		const shape = v.compile(v.object({}), { allErrors: true })(expected)
		if (shape instanceof PipeError)
			throw new WorkflowRepositoryError(
				'invalid-record',
				`Invalid expected '${schema.name}' observations: ${shape.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
			)
		const expectedKeys = Object.keys(expected)
		if (expectedKeys.length === 0)
			throw new WorkflowRepositoryError(
				'stale-transition',
				`Refused '${schema.name}' transition without expected observations.`,
			)
		try {
			validateExpectedObservations(schema, expected, id)
		} catch (error) {
			throw new WorkflowRepositoryError('invalid-record', error instanceof Error ? error.message : String(error))
		}
		if ('id' in expected && !isDeepStrictEqual(expected.id, id))
			throw new WorkflowRepositoryError(
				'identity-change',
				`Expected '${schema.name}' primary key does not match lookup identifier '${id}'.`,
			)
		validateLookupId(schema, id, `${schema.name} row`)
		if (schema === changeSchema && receipt.changeId !== id)
			throw new WorkflowRepositoryError('identity-change', 'Receipt and Change identity differ.')
		return this.#withSession(async () => {
			const current = await this.read(schema, id)
			if (!current)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot transition missing '${schema.name}' record '${id}'.`,
				)
			const currentOperationId =
				schema === operationSchema
					? (current as OperationRecord).id
					: schema === resourceSchema || schema === failureEpisodeSchema || schema === findingSchema
						? (current as { operationId: string }).operationId
						: null
			this.#assertBinding((current as { changeId?: string }).changeId, currentOperationId, receipt)
			if (schema === operationSchema) this.#assertOperationReceipt(current as OperationRecord, receipt)
			const expectedForTransition = { ...expected, id } as Partial<StoredRecord<S>>
			await this.insertImmutable(receiptSchema, this.#admit(receiptSchema, receipt))
			return this.#transition(schema, id, expectedForTransition, admit)
		})
	}

	async updateChangeBranch(
		record: ChangeRecord,
		expected: Pick<ChangeRecord, 'changeBranch'>,
		receipt: ReceiptRecord,
	): Promise<ChangeRecord> {
		return this.appendReceiptAndTransition(changeSchema, record.id, expected, receipt, (current) => ({
			...current,
			changeBranch: record.changeBranch,
		}))
	}

	async assertLazySliceBranchReady(args: {
		change: ChangeRecord
		slice: SliceRecord
		revision: RevisionRecord
		operation: OperationRecord
		shippingRequest: ShippingRequestRecord | null
	}): Promise<void> {
		const expectedChange = this.#admit(changeSchema, args.change)
		const expectedSlice = this.#admit(sliceSchema, args.slice)
		const expectedRevision = this.#admit(revisionSchema, args.revision)
		const operation = this.#admit(operationSchema, args.operation)
		const request = args.shippingRequest === null ? null : this.#admit(shippingRequestSchema, args.shippingRequest)
		await this.#withSession(async () => {
			const change = await this.assertChangeDispatchable(expectedChange.id)
			const slice = await this.read(sliceSchema, expectedSlice.id)
			const revision = await this.read(revisionSchema, expectedRevision.id)
			const slices = (await this.list(sliceSchema)).filter((row) => row.changeId === change.id)
			const branch = `change-${change.id}/slice-${expectedSlice.id}-${slug(expectedSlice.title)}`
			if (
				!isDeepStrictEqual(change, expectedChange) ||
				!slice ||
				slice.changeId !== change.id ||
				!isDeepStrictEqual({ ...slice, sliceBranch: null }, { ...expectedSlice, sliceBranch: null }) ||
				(expectedSlice.sliceBranch !== null && expectedSlice.sliceBranch !== branch) ||
				(slice.sliceBranch !== null && slice.sliceBranch !== branch) ||
				!slice.readyForAgent ||
				slice.closedAt !== null ||
				!revision ||
				!isDeepStrictEqual(revision, expectedRevision) ||
				revision.changeId !== change.id ||
				change.activeRevisionId !== revision.id ||
				change.materialization.state !== 'complete' ||
				change.changeBranch === null ||
				operation.changeId !== change.id ||
				operation.revisionId !== revision.id ||
				operation.kind !== 'sliceImplement' ||
				!isDeepStrictEqual(operation.sliceIds, [slice.id]) ||
				operation.sourceRef !== `refs/heads/${branch}` ||
				operation.destinationRef !== `refs/heads/${change.changeBranch}` ||
				operation.expectedSource === null ||
				operation.expectedSource !== operation.expectedBase
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice exact ready Change, Slice or Revision contract changed.',
				)
			const snapshot = createRevisionSnapshot(change, slices, revision)
			if (
				!isDeepStrictEqual(snapshot.contract, revision.contract) ||
				!isDeepStrictEqual(snapshot.blockerGraph, revision.blockerGraph)
			)
				throw new WorkflowRepositoryError('stale-transition', 'Lazy Slice approved Revision scope changed.')
			const requests = (await this.list(shippingRequestSchema)).filter(
				(row) => row.changeId === change.id && (row.state === 'active' || row.state === 'waiting'),
			)
			if (
				request
					? requests.length !== 1 ||
						!isDeepStrictEqual(requests[0], request) ||
						request.revisionId !== revision.id ||
						!isDeepStrictEqual(request.scope, snapshot)
					: requests.length !== 0
			)
				throw new WorkflowRepositoryError('stale-transition', 'Lazy Slice exact Ship intent changed.')
			const history = await this.readReceiptPublicationHistory()
			const operations = await this.list(operationSchema)
			if (
				operations.some(
					(row) => row.changeId === change.id && row.id !== operation.id && row.sliceIds.includes(slice.id),
				) ||
				operations.some((row) => row.id === operation.id && !isDeepStrictEqual(row, operation))
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice exact Operation owner changed; no adoption.',
				)
			const decisions = await this.readHistory(decisionSchema)
			const proposals = await this.list(proposalSchema)
			const revisions = await this.readHistory(revisionSchema)
			const resources = await this.list(resourceSchema)
			const { listCurrentFindings } = await import('../work/findings.ts')
			if (
				(await listCurrentFindings({ store: this, changeId: change.id })).some(
					(row) => row.finding.disposition === 'unresolved',
				)
			)
				throw new WorkflowRepositoryError('stale-transition', 'Lazy Slice has unresolved Finding holds.')
			const { selectAcceptedSliceIds, selectCurrentOperationHolds } = await import('../work/operations.ts')
			const accepted = new Set(
				selectAcceptedSliceIds({
					changeId: change.id,
					revisionId: revision.id,
					operations,
					receipts: history,
					decisions,
				}),
			)
			for (const proof of history.filter(
				(row) =>
					row.kind === 'workflow-slices-accepted' &&
					row.changeId === change.id &&
					row.payload.revisionId === revision.id,
			)) {
				const { readWorkflowSliceAcceptance } = await import('../work/workflow-acceptance.ts')
				for (const id of (await readWorkflowSliceAcceptance(this, proof)).operation.sliceIds) accepted.add(id)
			}
			if (!slice.blockedBy.every((id) => accepted.has(id)))
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice blocked without current accepted proof.',
				)
			const selectedOperations = operations.some((row) => row.id === operation.id)
				? operations
				: [...operations, operation]
			const holds = selectCurrentOperationHolds({
				changeId: change.id,
				activeRevisionId: revision.id,
				operations: selectedOperations,
				proposals,
				resources,
				authorizationEvidence: { receipts: history, decisions, revisions, proposals },
				revisionContext: { change, currentRevision: revision, currentSlices: slices, revisions },
				sliceScope: { changeId: change.id, revisionId: revision.id, graph: slices },
			}).filter((hold) =>
				selectedOperations.some(
					(row) =>
						row.id === hold.operationId &&
						(row.id === operation.id || row.sliceIds.length === 0 || row.sliceIds.includes(slice.id)),
				),
			)
			if (holds.length)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Lazy Slice has relevant holds: ${holds.map((hold) => hold.reason).join(', ')}.`,
				)
		})
	}

	async bindLazySliceBranch(args: {
		expected: SliceRecord
		branch: string
		planId: string
		operation: OperationRecord
		receipt: ReceiptRecord
	}): Promise<SliceRecord> {
		const expected = this.#admit(sliceSchema, args.expected)
		const operation = this.#admit(operationSchema, args.operation)
		const binding = this.#admit(receiptSchema, args.receipt)
		return withGitReadController(() => this.#bindLazySliceBranch(expected, operation, binding, args))
	}

	async #bindLazySliceBranch(
		expected: SliceRecord,
		operation: OperationRecord,
		binding: ReceiptRecord,
		args: { branch: string; planId: string },
	): Promise<SliceRecord> {
		return this.#withSession(async () => {
			const change = await this.assertChangeDispatchable(expected.changeId)
			const current = await this.read(sliceSchema, expected.id)
			const revision = change.activeRevisionId ? await this.read(revisionSchema, change.activeRevisionId) : null
			const history = await this.readReceiptPublicationHistory()
			const plans = history.filter(
				(row) =>
					row.kind === 'workflow-slice-branch-planned' &&
					row.changeId === expected.changeId &&
					row.payload.sliceId === expected.id,
			)
			const operationRows = await this.list(operationSchema)
			const storedOperation = await this.read(operationSchema, operation.id)
			const operationAdmissions = history.filter(
				(row) =>
					row.kind === 'operation-admitted' && row.changeId === change.id && row.operationId === operation.id,
			)
			if (
				!current ||
				!isDeepStrictEqual({ ...current, sliceBranch: null }, { ...expected, sliceBranch: null }) ||
				(current.sliceBranch !== null && current.sliceBranch !== args.branch) ||
				current.closedAt !== null ||
				!current.readyForAgent ||
				!change ||
				change.activeRevisionId !== operation.revisionId ||
				change.materialization.state !== 'complete' ||
				!revision ||
				revision.changeId !== change.id ||
				operation.changeId !== change.id ||
				operation.sliceIds.length !== 1 ||
				operation.sliceIds[0] !== current.id ||
				operation.kind !== 'sliceImplement' ||
				operation.sourceRef !== `refs/heads/${args.branch}` ||
				operation.destinationRef !== `refs/heads/${change.changeBranch}` ||
				operation.expectedSource !== operation.expectedBase ||
				operation.desiredControl !== 'running' ||
				operation.status !== 'pending' ||
				!isDeepStrictEqual(storedOperation, operation) ||
				operationAdmissions.length !== 1 ||
				operationAdmissions[0]!.sourceId !== operation.expectedSource ||
				operationAdmissions[0]!.baseId !== operation.expectedBase ||
				operationAdmissions[0]!.payload.lazyBranchPlanId !== args.planId ||
				binding.kind !== 'workflow-slice-branch-bound' ||
				binding.changeId !== change.id ||
				binding.operationId !== operation.id ||
				binding.sourceId !== operation.expectedSource ||
				binding.baseId !== operation.expectedBase ||
				!isDeepStrictEqual(binding.payload, {
					planId: args.planId,
					sliceId: current.id,
					branch: args.branch,
					operation,
				}) ||
				plans.length !== 1 ||
				plans[0]!.id !== args.planId ||
				plans[0]!.operationId !== operation.id ||
				plans[0]!.sourceId !== operation.expectedSource ||
				plans[0]!.baseId !== operation.expectedBase ||
				!isDeepStrictEqual(plans[0]!.payload.operation, operation) ||
				plans[0]!.payload.revisionId !== revision.id ||
				plans[0]!.payload.branch !== args.branch ||
				!isDeepStrictEqual(plans[0]!.payload.change, change) ||
				!isDeepStrictEqual(plans[0]!.payload.revision, revision) ||
				!isDeepStrictEqual(plans[0]!.payload.slice, { ...current, sliceBranch: null }) ||
				operationRows.some(
					(row) => row.id !== operation.id && row.changeId === change.id && row.sliceIds.includes(current.id),
				)
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice branch binding lacks exact current Slice, plan, Revision, and admitted Operation authority.',
				)
			const requests = await this.list(shippingRequestSchema)
			const activeRequests = requests.filter(
				(row) => row.changeId === change.id && (row.state === 'active' || row.state === 'waiting'),
			)
			const plannedRequest = plans[0]!.payload.shippingRequest
			if (plannedRequest === null) {
				if (activeRequests.length)
					throw new WorkflowRepositoryError(
						'stale-transition',
						'Active Ship intent changed before branch binding.',
					)
			} else {
				if (typeof plannedRequest !== 'object' || plannedRequest === null || Array.isArray(plannedRequest))
					throw new WorkflowRepositoryError('invalid-record', 'Lazy Slice Ship intent plan is malformed.')
				const requestId = (plannedRequest as Record<string, unknown>).id
				const saved = typeof requestId === 'string' ? await this.read(shippingRequestSchema, requestId) : null
				const snapshot = createRevisionSnapshot(
					change,
					(await this.list(sliceSchema)).filter((row) => row.changeId === change.id),
					revision,
				)
				if (
					!saved ||
					!isDeepStrictEqual(saved, plannedRequest) ||
					(saved.state !== 'active' && saved.state !== 'waiting') ||
					saved.changeId !== change.id ||
					saved.revisionId !== revision.id ||
					!isDeepStrictEqual(saved.scope, snapshot) ||
					activeRequests.length !== 1 ||
					activeRequests[0]!.id !== saved.id
				)
					throw new WorkflowRepositoryError(
						'stale-transition',
						'Exact Ship intent changed before branch binding.',
					)
			}
			const slices = (await this.list(sliceSchema)).filter((row) => row.changeId === change.id)
			await this.assertLazySliceBranchReady({
				change,
				slice: expected,
				revision,
				operation,
				shippingRequest:
					plannedRequest === null ? null : validateStoredRecord(shippingRequestSchema, plannedRequest),
			})
			const snapshot = createRevisionSnapshot(change, slices, revision)
			if (
				!isDeepStrictEqual(snapshot.contract, revision.contract) ||
				!isDeepStrictEqual(snapshot.blockerGraph, revision.blockerGraph)
			)
				throw new WorkflowRepositoryError('stale-transition', 'Lazy Slice branch Revision scope changed.')
			const accepted = new Set<string>()
			const decisions = await this.readHistory(decisionSchema)
			const { selectAcceptedSliceIds } = await import('../work/operations.ts')
			for (const id of selectAcceptedSliceIds({
				changeId: change.id,
				revisionId: revision.id,
				operations: operationRows,
				receipts: history,
				decisions,
			}))
				accepted.add(id)
			for (const proof of history.filter(
				(row) =>
					row.kind === 'workflow-slices-accepted' &&
					row.changeId === change.id &&
					row.payload.revisionId === revision.id,
			)) {
				const { readWorkflowSliceAcceptance } = await import('../work/workflow-acceptance.ts')
				for (const id of (await readWorkflowSliceAcceptance(this, proof)).operation.sliceIds) accepted.add(id)
			}
			if (!current.blockedBy.every((id) => accepted.has(id)))
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice branch is blocked by a Slice without current accepted proof.',
				)
			const effectAdmissions = history.filter(
				(row) => row.kind === 'local-effect-admitted' && row.payload.planId === args.planId,
			)
			if (effectAdmissions.length !== 1)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice branch effect admission is missing or competing.',
				)
			const admission = effectAdmissions[0]!
			const effect = {
				kind: 'branch-create',
				branch: args.branch,
				expected: operation.expectedSource,
				path: null,
			}
			const completions = history.filter(
				(row) => row.kind === 'local-effect-completed' && row.payload.admissionId === admission.id,
			)
			const uncertainties = history.filter(
				(row) => row.kind === 'local-effect-uncertain' && row.payload.admissionId === admission.id,
			)
			if (
				admission.changeId !== change.id ||
				admission.operationId !== operation.id ||
				admission.sourceId !== operation.expectedSource ||
				admission.baseId !== operation.expectedBase ||
				!isDeepStrictEqual(admission.payload.operation, operation) ||
				!isDeepStrictEqual(admission.payload.effect, effect) ||
				completions.length !== 1 ||
				uncertainties.length !== 0 ||
				completions[0]!.changeId !== change.id ||
				completions[0]!.operationId !== operation.id ||
				completions[0]!.sourceId !== operation.expectedSource ||
				completions[0]!.baseId !== operation.expectedBase ||
				completions[0]!.payload.planId !== args.planId ||
				!isDeepStrictEqual(completions[0]!.payload.effect, effect) ||
				completions[0]!.payload.admissionId !== admission.id
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice branch binding requires exact completed local-effect proof without uncertainty.',
				)
			const index = (receipt: ReceiptRecord) => history.findIndex((row) => row.id === receipt.id)
			if (
				index(plans[0]!) < 0 ||
				index(operationAdmissions[0]!) <= index(plans[0]!) ||
				index(admission) <= index(operationAdmissions[0]!) ||
				index(completions[0]!) <= index(admission)
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice branch authority publication order differs.',
				)
			const existingBindings = history.filter(
				(row) =>
					row.kind === 'workflow-slice-branch-bound' &&
					row.changeId === change.id &&
					row.payload.sliceId === current.id,
			)
			if (existingBindings.length || current.sliceBranch !== null) {
				if (
					current.sliceBranch !== args.branch ||
					existingBindings.length !== 1 ||
					!isDeepStrictEqual(existingBindings[0], binding) ||
					index(binding) <= index(completions[0]!)
				)
					throw new WorkflowRepositoryError(
						'record-conflict',
						'Slice branch binding replay authority differs.',
					)
				await this.#assertLazySliceBranchRefs(change, operation, args.branch)
				return current
			}
			await this.#assertLazySliceBranchRefs(change, operation, args.branch)
			await this.#appendReceipt(binding)
			const nextSlice = this.#admit(sliceSchema, { ...current, sliceBranch: args.branch })
			const updated = (await this.#repo
				.on(sliceSchema)
				.one()
				.id(current.id)
				.update(nextSlice)) as unknown as SliceRecord | null
			if (!updated || !isDeepStrictEqual(updated, nextSlice))
				throw new WorkflowRepositoryError('stale-transition', 'Lazy Slice branch projection readback differs.')
			if (
				index(binding) !== -1 ||
				!isDeepStrictEqual(await this.read(sliceSchema, current.id), nextSlice) ||
				!isDeepStrictEqual(await this.read(receiptSchema, binding.id), binding)
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Lazy Slice branch binding transaction readback differs.',
				)
			return nextSlice
		})
	}

	async #assertLazySliceBranchRefs(change: ChangeRecord, operation: OperationRecord, branch: string): Promise<void> {
		const git = createRepoGit(this.identity.projectRoot)
		const [localSlice, remoteSlice, remoteChangebase] = await Promise.all([
			git.resolveRef(`refs/heads/${branch}`),
			git.readRemoteBranch(branch),
			change.changeBranch === null ? null : git.readRemoteBranch(change.changeBranch),
		])
		if (
			operation.expectedSource === null ||
			localSlice !== operation.expectedSource ||
			remoteSlice !== operation.expectedSource ||
			remoteChangebase !== operation.expectedBase
		)
			throw new WorkflowRepositoryError(
				'stale-transition',
				'Lazy Slice binding Git refs differ from exact completed owner evidence; preserve without adoption.',
			)
	}

	/** Complete a reserved creation exactly once. No generic transition can
	 * activate a Revision; initial admission requires the full reserved graph. */
	async completeInitialCreation(args: {
		change: ChangeRecord
		slices: SliceRecord[]
		revision: RevisionRecord
		receipt: ReceiptRecord
	}): Promise<ChangeRecord> {
		const change = this.#admit(changeSchema, args.change)
		const slices = args.slices.map((slice) => this.#admit(sliceSchema, slice))
		const revision = this.#admit(revisionSchema, args.revision)
		const completion = this.#admit(receiptSchema, args.receipt)
		this.#assertBinding(change.id, null, completion)
		return this.#withSession(async () => {
			await this.assertChangeDispatchable(change.id)
			const current = await this.read(changeSchema, change.id)
			const existingSlices = (await this.list(sliceSchema)).filter((s) => s.changeId === change.id)
			const planned = (await this.readHistory(receiptSchema)).filter(
				(r) => r.changeId === change.id && r.kind === 'creation-reserved',
			)
			if (
				!current ||
				current.activeRevisionId !== null ||
				current.closedAt !== null ||
				current.materialization.state !== 'pending' ||
				!isDeepStrictEqual(current, change) ||
				!isDeepStrictEqual(existingSlices, slices) ||
				planned.length !== 1 ||
				planned[0]!.payload.revisionId !== revision.id ||
				!isDeepStrictEqual(planned[0]!.payload.change, change) ||
				!isDeepStrictEqual(planned[0]!.payload.slices, slices) ||
				completion.kind !== 'creation-completed' ||
				completion.payload.reservationId !== planned[0]!.id ||
				completion.payload.revisionId !== revision.id
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Initial creation must match its exact complete reserved snapshot.',
				)
			if (
				!change.changeBranch ||
				slices.some((s) => s.sliceBranch !== null) ||
				revision.changeId !== change.id ||
				revision.parentRevisionId !== null ||
				revision.revision !== '1'
			)
				throw new WorkflowRepositoryError(
					'identity-change',
					'Initial creation branch/revision ownership is incomplete.',
				)
			const snapshot = createRevisionSnapshot(change, slices)
			const confirmations = (await this.readHistory(receiptSchema)).filter(
				(r) => r.changeId === change.id && r.kind === 'creation-branch-confirmed',
			)
			for (const branch of [change.changeBranch]) {
				if (
					confirmations.filter(
						(r) => r.payload.branch === branch && r.payload.commit === change.materialization.base,
					).length !== 1
				)
					throw new WorkflowRepositoryError(
						'stale-transition',
						'Initial creation lacks exact confirmed branch materialization.',
					)
			}
			if (
				!isDeepStrictEqual(snapshot.contract, revision.contract) ||
				!isDeepStrictEqual(snapshot.blockerGraph, revision.blockerGraph) ||
				(await this.list(operationSchema)).some((op) => op.changeId === change.id)
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Initial Revision differs from the reserved contract or already has Operations.',
				)
			await this.insertImmutable(revisionSchema, revision)
			await this.insertImmutable(receiptSchema, completion)
			const next = {
				...change,
				activeRevisionId: revision.id,
				materialization: { ...change.materialization, state: 'complete', completedAt: completion.createdAt },
			}
			await this.#repo.on(changeSchema).one().id(change.id).update(next)
			if (!isDeepStrictEqual(await this.read(changeSchema, change.id), next))
				throw new WorkflowRepositoryError('stale-transition', 'Initial creation readback differs.')
			return next
		})
	}

	/** Revision replacement requires approved proposal; generic bindings stay immutable. */
	async activateApprovedRevision(args: {
		changeId: string
		expectedRevisionId: string
		proposalId: string
		digest: string
		decisionId: string
		activationRequestId: string
		newRevisionId: string
	}): Promise<{
		revision: RevisionRecord
		change: ChangeRecord
		slices: SliceRecord[]
		receipt: ReceiptRecord
		replayed: boolean
	}> {
		this.#assertOpen()
		const entry = v.compile(
			v.merge(
				v.record(
					v.in([
						'changeId',
						'expectedRevisionId',
						'proposalId',
						'digest',
						'decisionId',
						'activationRequestId',
						'newRevisionId',
					] as const),
					v.any(),
				),
				v.object({
					changeId: changeSchema.pkField.pipe,
					expectedRevisionId: revisionSchema.pkField.pipe,
					proposalId: proposalSchema.pkField.pipe,
					digest: proposalSchema.fields.digest.pipe,
					decisionId: decisionSchema.pkField.pipe,
					activationRequestId: receiptSchema.pkField.pipe,
					newRevisionId: revisionSchema.pkField.pipe,
				}),
			),
			{ allErrors: true },
		)(args)
		if (entry instanceof PipeError)
			throw new WorkflowRepositoryError(
				'invalid-record',
				`Invalid named revision activation request: ${entry.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')}`,
			)
		return this.#withSession(async () => {
			await this.readMarker()
			const currentChange = await this.read(changeSchema, args.changeId)
			const priorActivation = await this.read(receiptSchema, args.activationRequestId)
			if (priorActivation) {
				const priorRevision =
					typeof priorActivation.payload.revisionId === 'string'
						? await this.read(revisionSchema, priorActivation.payload.revisionId)
						: null
				const currentRevision = currentChange?.activeRevisionId
					? await this.read(revisionSchema, currentChange.activeRevisionId)
					: null
				const revisions = await this.list(revisionSchema)
				const history = await this.readHistory(receiptSchema)
				const decisions = await this.readHistory(decisionSchema)
				const proposal = await this.read(proposalSchema, args.proposalId)
				const authority =
					proposal && currentChange && currentRevision && currentChange.closedAt === null
						? authenticateRevisionProposal({
								proposal,
								currentRevision,
								revisions,
								proposals: await this.list(proposalSchema),
								currentRevisionId: currentChange.activeRevisionId,
								currentSnapshot: createRevisionSnapshot(
									currentChange,
									(await this.list(sliceSchema)).filter((row) => row.changeId === args.changeId),
									currentRevision,
								),
								receipts: history,
								decisions,
							})
						: null
				if (
					!currentChange ||
					currentChange.closedAt !== null ||
					!proposal ||
					!priorRevision ||
					!currentRevision ||
					priorActivation.kind !== 'revision-activated' ||
					priorActivation.changeId !== args.changeId ||
					priorActivation.operationId !== null ||
					priorActivation.sourceId !== null ||
					priorActivation.baseId !== null ||
					priorActivation.payload.proposalId !== args.proposalId ||
					priorActivation.payload.expectedRevisionId !== args.expectedRevisionId ||
					priorActivation.payload.digest !== args.digest ||
					priorActivation.payload.decisionId !== args.decisionId ||
					priorActivation.payload.revisionId !== args.newRevisionId ||
					priorActivation.payload.requestId !== args.activationRequestId ||
					priorRevision.parentRevisionId !== args.expectedRevisionId ||
					authority?.state !== 'activated' ||
					authority.activation?.receiptId !== priorActivation.id ||
					authority.activation.revisionId !== priorRevision.id
				)
					throw new WorkflowRepositoryError(
						'record-conflict',
						'Revision activation request ID is already bound to conflicting or unauthenticated history.',
					)
				const currentSlices = (await this.list(sliceSchema)).filter((row) => row.changeId === args.changeId)
				if (
					!isDeepStrictEqual(currentChange.activeRevisionId, currentRevision.id) ||
					!isDeepStrictEqual(createRevisionSnapshot(currentChange, currentSlices, currentRevision), {
						contract: currentRevision.contract,
						blockerGraph: currentRevision.blockerGraph,
					})
				)
					throw new WorkflowRepositoryError(
						'stale-transition',
						'Current Revision projection is not coherent for activation replay.',
					)
				return {
					revision: priorRevision,
					change: currentChange,
					slices: currentSlices,
					receipt: priorActivation,
					replayed: true,
				}
			}
			if (
				!currentChange ||
				currentChange.closedAt !== null ||
				currentChange.activeRevisionId !== args.expectedRevisionId
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Revision activation Change is missing, closed, or no longer on the expected active Revision.',
				)
			const proposal = await this.read(proposalSchema, args.proposalId)
			const [revisions, slices, receipts, decisions] = await Promise.all([
				this.list(revisionSchema),
				this.list(sliceSchema),
				this.readHistory(receiptSchema),
				this.readHistory(decisionSchema),
			])
			const oldRevision = await this.read(revisionSchema, args.expectedRevisionId)
			const currentSlices = slices.filter((row) => row.changeId === args.changeId)
			const proposalAuthority =
				proposal &&
				authenticateRevisionProposal({
					proposal,
					currentRevision: oldRevision,
					revisions,
					currentRevisionId: currentChange.activeRevisionId,
					currentSnapshot: createRevisionSnapshot(currentChange, currentSlices, oldRevision ?? undefined),
					receipts,
					decisions,
				})
			if (
				!proposal ||
				proposal.changeId !== args.changeId ||
				proposal.expectedRevisionId !== args.expectedRevisionId ||
				proposal.digest !== args.digest ||
				!oldRevision ||
				oldRevision.changeId !== args.changeId ||
				proposalAuthority?.state !== 'approved-pending-activation' ||
				!proposalAuthority.pendingActivation ||
				proposalAuthority.pendingActivation.decisionId !== args.decisionId
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Revision activation lacks the exact authenticated approved pending binding.',
				)
			const pending = proposalAuthority.pendingActivation
			const decision = decisions.find((row) => row.id === pending.decisionId)
			const approval = receipts.find(
				(row) =>
					row.kind === 'revision-proposal-approved' &&
					row.payload.proposalId === proposal.id &&
					row.payload.decisionId === pending.decisionId,
			)
			const admission = receipts.find((row) => row.id === pending.admissionId)
			if (!decision || !approval || !admission)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Revision activation approval chain disappeared during admission.',
				)
			const after = pending.after
			const changeRevisions = revisions.filter((row) => row.changeId === args.changeId)
			const nextOrdinal = (
				changeRevisions.reduce((max, row) => (BigInt(row.revision) > max ? BigInt(row.revision) : max), 0n) + 1n
			).toString()
			if (changeRevisions.some((row) => row.id === args.newRevisionId))
				throw new WorkflowRepositoryError(
					'record-conflict',
					'New Revision ID or monotonic ordinal conflicts with stored Revision history.',
				)
			const afterContract = after.contract as Record<string, unknown>
			const oldContract = oldRevision.contract as Record<string, unknown>
			if ((afterContract.change as Record<string, unknown>).targetBranch !== currentChange.targetBranch)
				throw new WorkflowRepositoryError(
					'identity-change',
					'Revision activation cannot change immutable Change Target branch identity.',
				)
			const oldSliceContracts = oldContract.slices as Record<string, Record<string, unknown>>
			const newSliceContracts = afterContract.slices as Record<string, Record<string, unknown>>
			const addedIds = Object.keys(newSliceContracts).filter((id) => !Object.hasOwn(oldSliceContracts, id))
			if (addedIds.some((id) => slices.some((row) => row.id === id)))
				throw new WorkflowRepositoryError(
					'record-conflict',
					'Added Slice ID is already used; preserved historical Slice IDs cannot be recycled.',
				)
			const nextChange = this.#admit(changeSchema, {
				...currentChange,
				title: (afterContract.change as Record<string, unknown>).title as string,
				body: (afterContract.change as Record<string, unknown>).body as string,
				activeRevisionId: args.newRevisionId,
			})
			const updatedSlices = currentSlices.map((prior) => {
				const contract = newSliceContracts[prior.id]
				if (!contract) return prior
				return this.#admit(sliceSchema, {
					...prior,
					title: contract.title,
					body: contract.body,
					blockedBy: contract.blockedBy,
					readyForAgent: contract.readyForAgent,
				})
			})
			for (const prior of currentSlices) {
				const next = updatedSlices.find((row) => row.id === prior.id)
				const contract = newSliceContracts[prior.id]
				if (!contract) {
					if (!isDeepStrictEqual(next, prior))
						throw new WorkflowRepositoryError('identity-change', 'Retired Slice history changed.')
					continue
				}
				if (
					!next ||
					next.title !== contract.title ||
					next.body !== contract.body ||
					!isDeepStrictEqual(next.blockedBy, contract.blockedBy) ||
					next.readyForAgent !== contract.readyForAgent ||
					next.id !== prior.id ||
					next.changeId !== prior.changeId ||
					next.createdAt !== prior.createdAt ||
					next.sliceBranch !== prior.sliceBranch ||
					next.closedAt !== prior.closedAt ||
					next.implementedAt !== prior.implementedAt ||
					next.auditedAt !== prior.auditedAt ||
					!isDeepStrictEqual(next.materialization, prior.materialization)
				)
					throw new WorkflowRepositoryError(
						'identity-change',
						'Activated Slice projection changes history or differs from the approved contract.',
					)
			}

			for (const id of addedIds) {
				const contract = newSliceContracts[id]!
				updatedSlices.push(
					this.#admit(sliceSchema, {
						id,
						changeId: args.changeId,
						title: contract.title,
						body: contract.body,
						blockedBy: contract.blockedBy,
						readyForAgent: contract.readyForAgent,
						sliceBranch: null,
						createdAt: new Date().toISOString(),
						closedAt: null,
						implementedAt: null,
						auditedAt: null,
						materialization: {},
					}),
				)
			}
			const requests = (await this.list(shippingRequestSchema)).filter((row) => row.changeId === args.changeId)
			const scopeChanged = !isDeepStrictEqual(oldRevision.contract, after.contract)
			const updatedRequests = requests.map((row) =>
				scopeChanged && (row.state === 'active' || row.state === 'waiting')
					? this.#admit(shippingRequestSchema, {
							...row,
							state: 'suspended' as const,
							updatedAt: new Date().toISOString(),
						})
					: row,
			)
			const requestsById = new Map(updatedRequests.map((row) => [row.id, row]))
			for (const prior of requests) {
				const next = requestsById.get(prior.id)
				const suspend = scopeChanged && (prior.state === 'active' || prior.state === 'waiting')
				if (
					!next ||
					next.id !== prior.id ||
					next.changeId !== prior.changeId ||
					next.revisionId !== prior.revisionId ||
					!isDeepStrictEqual(next.scope, prior.scope) ||
					next.createdAt !== prior.createdAt ||
					next.state !== (suspend ? 'suspended' : prior.state)
				)
					throw new WorkflowRepositoryError(
						'identity-change',
						'Revision activation must preserve request intent and suspend only active/waiting scope-bound requests.',
					)
			}

			// Affected history requires exact cessation; unrelated writers require
			// authenticated mapping through every intervening approved revision.
			const operations = (await this.list(operationSchema)).filter((row) => row.changeId === args.changeId)
			const [resources, executions, attempts] = await Promise.all([
				this.list(resourceSchema),
				this.list(executionSchema),
				this.list(attemptSchema),
			])
			const receiptHistory = await this.readHistory(receiptSchema)
			const affectedSlices = new Set(pending.impact.sliceIds)
			const affectedOperations = operations.filter(
				(row) =>
					affectedSlices.size === 0 ||
					row.sliceIds.length === 0 ||
					row.sliceIds.some((id) => affectedSlices.has(id)),
			)
			const affectedOperationIds = new Set(affectedOperations.map((row) => row.id))
			const affectedHistory =
				resources.some((row) => row.changeId === args.changeId && affectedOperationIds.has(row.operationId)) ||
				executions.some((row) => row.changeId === args.changeId && affectedOperationIds.has(row.operationId)) ||
				attempts.some((row) => row.changeId === args.changeId && affectedOperationIds.has(row.operationId)) ||
				receiptHistory.some(
					(row) =>
						row.changeId === args.changeId &&
						row.operationId !== null &&
						affectedOperationIds.has(row.operationId) &&
						(row.kind.startsWith('execution-') ||
							row.kind === 'attempt-consumed' ||
							row.kind === 'failure-attempt-planned'),
				)
			const { isCurrentOperationRevision } = await import('../work/revisions.ts')
			const unchangedCandidates = operations.filter(
				(row) =>
					!affectedOperationIds.has(row.id) &&
					row.sliceIds.length > 0 &&
					isDeepStrictEqual(pending.before.contract.change, pending.after.contract.change) &&
					row.sliceIds.every((id) =>
						isDeepStrictEqual(pending.before.contract.slices[id], pending.after.contract.slices[id]),
					),
			)
			const unchangedOperations: StoredRecord<typeof operationSchema>[] = []
			for (const row of unchangedCandidates)
				if (await isCurrentOperationRevision(this, row, oldRevision.id)) unchangedOperations.push(row)
			const mappedOperationIds = new Set(unchangedOperations.map((row) => row.id))
			const activeUnmappedResource = resources.some(
				(row) =>
					row.changeId === args.changeId &&
					!affectedOperationIds.has(row.operationId) &&
					!mappedOperationIds.has(row.operationId) &&
					row.state !== 'released',
			)
			const activeUnmappedExecution = executions.some(
				(row) =>
					row.changeId === args.changeId &&
					!affectedOperationIds.has(row.operationId) &&
					!mappedOperationIds.has(row.operationId),
			)
			const { isExactHumanConfirmationReceipt, isExactUnknownWriterCheckpoint, readWriterClaim } =
				await import('../work/ownership.ts')
			const unknownUnmappedWriter = receiptHistory.some((row) => {
				if (row.changeId !== args.changeId || row.kind !== 'execution-writer-unknown') return false
				const resource = resources.find(
					(resource) =>
						resource.id === row.payload.resourceId &&
						resource.changeId === args.changeId &&
						resource.operationId === row.operationId,
				)
				const claim = resource ? readWriterClaim(resource) : null
				const operation = operations.find((operation) => operation.id === row.operationId)
				if (
					!resource ||
					!claim ||
					!operation ||
					claim.phase !== 'stopped' ||
					claim.humanStoppedConfirmed !== true ||
					claim.executionId !== row.payload.executionId ||
					claim.checkpointId !== row.id ||
					!claim.humanConfirmationReceiptId
				)
					return true
				const expected = {
					resourceId: resource.id,
					executionId: claim.executionId!,
					checkpointId: row.id,
					changeId: args.changeId,
					operationId: operation.id,
					sourceId: operation.expectedSource,
					baseId: operation.expectedBase,
					revisionId: claim.revisionId,
					invocationId: claim.invocationId,
					attemptId: claim.attemptId,
					workspacePath: resource.path,
					destinationKey: claim.destinationKey,
				}
				return (
					!isExactUnknownWriterCheckpoint(row, expected) ||
					!isExactHumanConfirmationReceipt(
						receiptHistory.find((receipt) => receipt.id === claim.humanConfirmationReceiptId) ?? null,
						expected,
					)
				)
			})
			if (activeUnmappedResource || activeUnmappedExecution || unknownUnmappedWriter)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Unmapped or unknown writers require exact unchanged-contract mapping; activation remains pending.',
				)
			let cessation: RevisionCessation | null = null
			if (affectedHistory) {
				const { readRevisionCessation } = await import('../work/revisions.ts')
				cessation = await readRevisionCessation({
					store: this,
					changeId: args.changeId,
					proposalId: args.proposalId,
					expectedRevisionId: args.expectedRevisionId,
					digest: args.digest,
					decisionId: args.decisionId,
				})
			}

			const newRevision = this.#admit(revisionSchema, {
				id: args.newRevisionId,
				changeId: args.changeId,
				revision: nextOrdinal,
				parentRevisionId: oldRevision.id,
				contract: after.contract,
				blockerGraph: after.blockerGraph,
				approvedAt: decision.createdAt,
				approvedBy: decision.decidedBy,
			})
			const activationReceipt = this.#admit(receiptSchema, {
				id: args.activationRequestId,
				changeId: args.changeId,
				operationId: null,
				kind: 'revision-activated',
				sourceId: null,
				baseId: null,
				payload: {
					proposalId: proposal.id,
					admissionId: admission.id,
					decisionId: decision.id,
					approvalReceiptId: approval.id,
					expectedRevisionId: oldRevision.id,
					revisionId: newRevision.id,
					digest: proposal.digest,
					requestId: args.activationRequestId,
					...(cessation ? { cessation } : {}),
				},
				createdAt: new Date().toISOString(),
			})

			await this.insertImmutable(revisionSchema, newRevision)
			for (const id of addedIds)
				await this.#createProjection(
					sliceSchema,
					updatedSlices.find((row) => row.id === id)!,
				)
			for (const prior of currentSlices) {
				const next = updatedSlices.find((row) => row.id === prior.id)!
				if (!isDeepStrictEqual(prior, next)) {
					const updated = (await this.#repo
						.on(sliceSchema)
						.one()
						.id(prior.id)
						.update(this.#admit(sliceSchema, next))) as unknown as SliceRecord | null
					if (!updated || !isDeepStrictEqual(updated, next))
						throw new WorkflowRepositoryError(
							'stale-transition',
							`Activated Slice '${prior.id}' readback differs.`,
						)
				}
			}
			for (const prior of requests) {
				const next = requestsById.get(prior.id)!
				if (!isDeepStrictEqual(prior, next)) {
					const updated = (await this.#repo
						.on(shippingRequestSchema)
						.one()
						.id(prior.id)
						.update(this.#admit(shippingRequestSchema, next))) as unknown as ShippingRequestRecord | null
					if (!updated || !isDeepStrictEqual(updated, next))
						throw new WorkflowRepositoryError(
							'stale-transition',
							`Shipping request '${prior.id}' readback differs.`,
						)
				}
			}
			const changed = (await this.#repo
				.on(changeSchema)
				.one()
				.id(args.changeId)
				.update(this.#admit(changeSchema, nextChange))) as unknown as ChangeRecord | null
			if (!changed || !isDeepStrictEqual(changed, nextChange))
				throw new WorkflowRepositoryError('stale-transition', 'Active Change Revision readback differs.')
			await this.insertImmutable(receiptSchema, activationReceipt)
			for (const operation of unchangedOperations)
				await this.insertImmutable(
					receiptSchema,
					this.#admit(receiptSchema, {
						id: randomUUID(),
						changeId: args.changeId,
						operationId: operation.id,
						kind: 'revision-operation-unchanged',
						sourceId: operation.expectedSource,
						baseId: operation.expectedBase,
						createdAt: activationReceipt.createdAt,
						payload: {
							activationId: activationReceipt.id,
							revisionProposalId: proposal.id,
							fromRevisionId: oldRevision.id,
							toRevisionId: newRevision.id,
							operation,
						},
					}),
				)
			if (
				!isDeepStrictEqual(await this.read(changeSchema, args.changeId), nextChange) ||
				!isDeepStrictEqual(await this.read(revisionSchema, newRevision.id), newRevision) ||
				!isDeepStrictEqual(
					(await this.list(sliceSchema)).filter((row) => row.changeId === args.changeId),
					updatedSlices,
				) ||
				!isDeepStrictEqual(
					(await this.list(shippingRequestSchema)).filter((row) => row.changeId === args.changeId),
					updatedRequests,
				) ||
				!isDeepStrictEqual(await this.read(receiptSchema, activationReceipt.id), activationReceipt)
			)
				throw new WorkflowRepositoryError(
					'stale-transition',
					'Revision activation transaction readback is incoherent.',
				)
			return {
				revision: newRevision,
				change: nextChange,
				slices: updatedSlices,
				receipt: activationReceipt,
				replayed: false,
			}
		})
	}

	async #transition<S extends ProjectionSchema>(
		schema: S,
		id: string,
		expected: Partial<StoredRecord<S>>,
		admit: (current: StoredRecord<S>) => StoredRecord<S>,
		failureEpisodeMutation?: 'grant' | 'consume' | 'close',
	): Promise<StoredRecord<S>> {
		this.#assertOpen()
		if (!projectionSchemaNames.has(schema.name))
			throw new WorkflowRepositoryError(
				'immutable-record',
				`Schema '${schema.name}' is immutable history and cannot be transitioned.`,
			)
		if (Object.keys(expected).length === 0)
			throw new WorkflowRepositoryError(
				'stale-transition',
				`Refused '${schema.name}' transition without expected observations.`,
			)
		if (schema === failureEpisodeSchema && !failureEpisodeMutation)
			throw new WorkflowRepositoryError(
				'immutable-record',
				'FailureEpisode transitions require a named grant, consumption, or closure path.',
			)
		return this.#withSession(async () => {
			await this.readMarker()
			const current = await this.read(schema, id)
			if (!current)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Cannot transition missing '${schema.name}' record '${id}'.`,
				)
			const immutableBindings = [
				'id',
				...(schema === changeSchema
					? ['targetBranch', 'activeRevisionId']
					: schema === sliceSchema
						? ['changeId']
						: schema === operationSchema
							? [
									'changeId',
									'revisionId',
									'kind',
									'sliceIds',
									'expectedVersion',
									'sourceRef',
									'destinationRef',
									'expectedSource',
									'expectedBase',
								]
							: schema === resourceSchema
								? ['changeId', 'operationId']
								: schema === failureEpisodeSchema
									? ['changeId', 'operationId', 'kind']
									: []),
			] as Array<keyof StoredRecord<S>>
			for (const field of Object.keys(expected) as Array<keyof StoredRecord<S>>) {
				if (!isDeepStrictEqual(current[field], expected[field]))
					throw new WorkflowRepositoryError(
						'stale-transition',
						`Refused stale '${schema.name}' transition for '${id}': ${String(field)} changed.`,
					)
			}
			const raw = (await admit(current)) as StoredRecord<S> & { id: string }
			if (!isDeepStrictEqual(raw.id, (current as StoredRecord<StorageSchema>).id))
				throw new WorkflowRepositoryError(
					'identity-change',
					`Refused primary-key change during '${schema.name}' transition for '${id}'.`,
				)
			for (const field of immutableBindings)
				if (!isDeepStrictEqual(raw[field], current[field]))
					throw new WorkflowRepositoryError(
						'identity-change',
						`Refused immutable '${schema.name}' binding change for '${String(field)}'.`,
					)
			const next = this.#admit(schema, raw)
			const updated = (await this.#repo
				.on(schema)
				.one()
				.id(id as never)
				.update(next as never)) as unknown as StoredRecord<S> | null
			if (!updated)
				throw new WorkflowRepositoryError(
					'record-not-found',
					`Record '${schema.name}/${id}' disappeared during transition.`,
				)
			return this.#admit(schema, updated)
		})
	}

	async appendOutputChunk(record: OutputChunkRecord): Promise<OutputChunkRecord> {
		return this.#withSession(async () => {
			await this.readMarker()
			const admitted = this.#admit(outputChunkSchema, record)
			const rows = await this.#repo.on(outputChunkSchema).all()
			const existing = await rows
				.where((query) => query.eq('executionId', admitted.executionId).eq('stream', admitted.stream))
				.find()
			const prior = existing
				.map((row) => this.#admit(outputChunkSchema, row))
				.sort((left, right) => (BigInt(left.sequence) < BigInt(right.sequence) ? -1 : 1))
			const currentRaw = await this.#repo.on(outputChunkSchema).one().id(admitted.id).find()
			if (currentRaw)
				throw new WorkflowRepositoryError(
					'record-conflict',
					`Cannot insert 'trowelOutputChunk' record '${admitted.id}': the identifier is already in use.`,
				)
			const expectedSequence = (BigInt(prior.at(-1)?.sequence ?? '0') + 1n).toString()
			if (admitted.sequence !== expectedSequence)
				throw new WorkflowRepositoryError(
					'stale-transition',
					`Output sequence for '${admitted.executionId}/${admitted.stream}' must be '${expectedSequence}', received '${admitted.sequence}'.`,
				)
			return this.#repo.on(outputChunkSchema).one().create(admitted)
		})
	}

	async readOutputChunks(executionId: string): Promise<OutputChunkRecord[]> {
		this.#assertOpen()
		validateLookupId(executionSchema, executionId, 'execution')
		await this.readMarker()
		const rows = this.#sessionReads.getStore()?.open
			? [...(this.#adapter.stores.get(outputChunkSchema.name)?.values() ?? [])].filter(
					(row) => this.#admit(outputChunkSchema, row).executionId === executionId,
				)
			: await this.#repo
					.on(outputChunkSchema)
					.all()
					.where((query) => query.eq('executionId', executionId))
					.find()
		const chunks = rows.map((row) => this.#admit(outputChunkSchema, row))
		chunks.sort((left, right) =>
			left.stream === right.stream
				? BigInt(left.sequence) < BigInt(right.sequence)
					? -1
					: BigInt(left.sequence) > BigInt(right.sequence)
						? 1
						: 0
				: left.stream.localeCompare(right.stream),
		)
		const nextSequences = new Map<string, bigint>()
		for (const chunk of chunks) {
			const expected = nextSequences.get(chunk.stream) ?? 1n
			if (BigInt(chunk.sequence) !== expected)
				throw new WorkflowRepositoryError(
					'invalid-record',
					`Output sequence for '${executionId}/${chunk.stream}' has a gap or duplicate at '${chunk.sequence}'.`,
				)
			nextSequences.set(chunk.stream, expected + 1n)
		}
		return chunks
	}

	async readProjectView(): Promise<ProjectView> {
		return this.#withSession(async () => {
			await this.readMarker()
			return { changes: await this.list(changeSchema), lanes: await this.list(laneSchema) }
		})
	}

	async readChangeView(changeId: string): Promise<ChangeView | null> {
		validateLookupId(changeSchema, changeId, 'Change')
		return this.#withSession(async () => {
			const change = await this.read(changeSchema, changeId)
			if (!change) return null
			const [slices, operations] = await Promise.all([this.list(sliceSchema), this.list(operationSchema)])
			const activeRevision =
				change.activeRevisionId === null ? null : await this.read(revisionSchema, change.activeRevisionId)
			return {
				change,
				slices: slices.filter((slice) => slice.changeId === changeId),
				activeRevision,
				operations: operations.filter((operation) => operation.changeId === changeId),
			}
		})
	}

	async readOperationView(operationId: string): Promise<OperationView | null> {
		validateLookupId(operationSchema, operationId, 'Operation')
		return this.#withSession(async () => {
			const operation = await this.read(operationSchema, operationId)
			if (!operation) return null
			const [
				resources,
				executions,
				attempts,
				failureEpisodes,
				grants,
				candidates,
				gates,
				assessments,
				receipts,
				output,
			] = await Promise.all([
				this.#listOperationChildren(resourceSchema, operationId),
				this.#listOperationChildren(executionSchema, operationId),
				this.#listOperationChildren(attemptSchema, operationId),
				this.#listOperationChildren(failureEpisodeSchema, operationId),
				this.#listOperationChildren(grantSchema, operationId),
				this.#listOperationChildren(candidateSchema, operationId),
				this.list(gateSchema),
				this.#listOperationChildren(assessmentSchema, operationId),
				this.#listOperationChildren(receiptSchema, operationId),
				this.#readOutputChunksForOperation(operationId),
			])
			const candidatesForOperation = candidates.filter((candidate) => candidate.operationId === operationId)
			return {
				operation,
				resources: resources.filter((resource) => resource.operationId === operationId),
				executions: executions.filter((execution) => execution.operationId === operationId),
				attempts: attempts.filter((attempt) => attempt.operationId === operationId),
				failureEpisodes: failureEpisodes.filter((episode) => episode.operationId === operationId),
				grants: grants.filter((grant) => grant.operationId === operationId),
				candidates: candidatesForOperation,
				gates: gates.filter((gate) =>
					candidatesForOperation.some((candidate) => candidate.id === gate.candidateId),
				),
				assessments: assessments.filter((assessment) => assessment.operationId === operationId),
				receipts: receipts.filter((receipt) => receipt.operationId === operationId),
				output,
			}
		})
	}

	/** Canonical UUID-keyed receipt insertion order, preserved by JsonAdapter across reload.
	 * Read under the same transaction session as admission; never sort caller timestamps.
	 */
	async readReceiptPublicationHistory(): Promise<ReceiptRecord[]> {
		return this.#withSession(async () => {
			await this.readMarker()
			const rows = this.#adapter.stores.get(receiptSchema.name)
			return rows ? [...rows.values()].map((row) => this.#admit(receiptSchema, row)) : []
		})
	}

	async readHistory<S extends StorageSchema>(schema: S): Promise<StoredRecord<S>[]> {
		return this.list(schema)
	}

	async readReceiptKinds(kinds: string[]): Promise<ReceiptRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const rows = await this.#repo
			.on(receiptSchema)
			.all()
			.where((query) => query.in('kind', kinds))
			.find()
		return rows.map((row) => this.#admit(receiptSchema, row))
	}

	async readRecordsById<S extends StorageSchema>(schema: S, id: string): Promise<StoredRecord<S>[]> {
		this.#assertOpen()
		validateLookupId(schema, id, `${schema.name} row`)
		await this.readMarker()
		const rows = await this.#repo
			.on(schema)
			.all()
			.where((query) => query.eq(schema.pkField.name, id))
			.find()
		return rows.map((row) => this.#admit(schema, row))
	}

	async readGateExecutions(gateId: string | string[]): Promise<ExecutionRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const rows = await this.#repo
			.on(executionSchema)
			.all()
			.where((query) =>
				query.in(
					new Field<{ gateId: string }, 'metadata'>('metadata').nested('gateId', 'string'),
					Array.isArray(gateId) ? gateId : [gateId],
				),
			)
			.find()
		return rows.map((row) => this.#admit(executionSchema, row))
	}

	async readOperationRecords<S extends OperationChildSchema>(
		schema: S,
		operationId: string,
	): Promise<StoredRecord<S>[]> {
		this.#assertOpen()
		validateLookupId(operationSchema, operationId, 'Operation')
		await this.readMarker()
		const rows = await this.#repo
			.on(schema)
			.all()
			.where((query) => query.eq('operationId', operationId))
			.find()
		return rows.map((row) => this.#admit(schema, row))
	}

	async readCandidateExecutions(candidateId: string): Promise<ExecutionRecord[]> {
		this.#assertOpen()
		validateLookupId(candidateSchema, candidateId, 'Candidate')
		await this.readMarker()
		const rows = await this.#repo
			.on(executionSchema)
			.all()
			.where((query) =>
				query.eq(
					new Field<{ candidateId: string }, 'metadata'>('metadata').nested('candidateId', 'string'),
					candidateId,
				),
			)
			.find()
		return rows.map((row) => this.#admit(executionSchema, row))
	}

	async readCandidateGates(candidateId: string, requestedGateId?: string): Promise<GateRecord[]> {
		this.#assertOpen()
		validateLookupId(candidateSchema, candidateId, 'Candidate')
		await this.readMarker()
		const rows = await this.#repo
			.on(gateSchema)
			.all()
			.where((query) =>
				query.or([
					(q) => q.eq('candidateId', candidateId),
					...(requestedGateId === undefined ? [] : [(q: typeof query) => q.eq('id', requestedGateId)]),
				]),
			)
			.find()
		return rows.map((row) => this.#admit(gateSchema, row))
	}

	async readResourceKinds(kinds: string[]): Promise<ResourceRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const rows = await this.#repo
			.on(resourceSchema)
			.all()
			.where((query) => query.in('kind', kinds))
			.find()
		return rows.map((row) => this.#admit(resourceSchema, row))
	}

	async readGateResources(gateId: string, executionId?: string): Promise<ResourceRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const metadata = new Field<{ gateId: string; executionId: string }, 'metadata'>('metadata')
		const rows = await this.#repo
			.on(resourceSchema)
			.all()
			.where((query) =>
				query
					.eq('kind', 'verification-gate')
					.or([
						(q) => q.eq(metadata.nested('gateId', 'string'), gateId),
						...(executionId === undefined
							? []
							: [(q: typeof query) => q.eq(metadata.nested('executionId', 'string'), executionId)]),
					]),
			)
			.find()
		return rows.map((row) => this.#admit(resourceSchema, row))
	}

	async readResourceStates(states: ResourceRecord['state'][]): Promise<ResourceRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const rows = await this.#repo
			.on(resourceSchema)
			.all()
			.where((query) => query.in('state', states))
			.find()
		return rows.map((row) => this.#admit(resourceSchema, row))
	}

	async readGateCommandReceipts(resource: ResourceRecord, executionId: string): Promise<ReceiptRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const payload = new Field<{ resourceId: string; executionId: string; gateId: string }, 'payload'>('payload')
		const rows = await this.#repo
			.on(receiptSchema)
			.all()
			.where((query) =>
				query
					.in('kind', [
						'verification-gate-resource-reserved',
						'verification-gate-launch-claimed',
						'verification-gate-command-acknowledged',
						'verification-gate-launch-refused',
						'verification-gate-terminal',
					])
					.or([
						(q) => q.eq(payload.nested('resourceId', 'string'), resource.id),
						(q) => q.eq(payload.nested('executionId', 'string'), executionId),
						(q) => q.eq(payload.nested('gateId', 'string'), resource.metadata.gateId),
					]),
			)
			.find()
		return rows.map((row) => this.#admit(receiptSchema, row))
	}

	async readUnreleasedResources(): Promise<ResourceRecord[]> {
		this.#assertOpen()
		await this.readMarker()
		const rows = await this.#repo
			.on(resourceSchema)
			.all()
			.where((query) => query.ne('state', 'released'))
			.find()
		return rows.map((row) => this.#admit(resourceSchema, row))
	}

	async withSession<T>(fn: (session: WorkflowStoreSession) => Promise<T>): Promise<T> {
		this.#assertOpen()
		return this.#withSession(() => fn(new WorkflowStoreSession(this)))
	}

	async #withSession<T>(fn: () => Promise<T>): Promise<T> {
		this.#assertOpen()
		return this.#repo.session(async () => {
			// The adapter has loaded and locked its current JSON store. Read live
			// rows, never a record/result cache; admission validates and detaches
			// each returned value. The scope expires before releasing the session.
			const scope = { open: true }
			try {
				return await this.#sessionReads.run(scope, fn)
			} finally {
				scope.open = false
			}
		})
	}

	async withRunnerLock<T>(fn: () => Promise<T>, initialize = false): Promise<T> {
		this.#assertOpen()
		if (!initialize) await this.readMarker()
		return this.#repo.lock('trowelRunner', 'exclusive', async () => {
			if (initialize && !(await this.readMarkerOrNull())) await this.initialize()
			return fn()
		})
	}

	async close(): Promise<void> {
		if (this.#closed) return
		this.#closed = true
		if (this.#connected) {
			this.#connected = false
			await this.#adapter.disconnect?.()
		}
	}

	async #allocate(field: 'nextEntityId' | 'nextLaneId'): Promise<string> {
		this.#assertOpen()
		return this.#repo.session(async () => {
			const marker = await this.readMarker()
			const id = marker[field]
			const next = (BigInt(id) + 1n).toString()
			const updated = (await this.#repo
				.on(storeSchema)
				.one()
				.id('singleton')
				.update({ [field]: next })) as unknown as StoreRecord | null
			if (!updated)
				throw new WorkflowRepositoryError(
					'record-not-found',
					'Workflow store marker disappeared during identifier allocation.',
				)
			return id
		})
	}

	async #createProjection<S extends ProjectionSchema>(schema: S, record: StoredRecord<S>): Promise<StoredRecord<S>> {
		const recordId = (record as StoredRecord<StorageSchema>).id
		const currentRaw = await this.#repo
			.on(schema)
			.one()
			.id(recordId as never)
			.find()
		if (currentRaw)
			throw new WorkflowRepositoryError(
				'record-conflict',
				`Cannot insert '${schema.name}' record '${recordId}': the identifier is already in use.`,
			)
		const admitted = this.#admit(schema, record)
		return this.#repo
			.on(schema)
			.one()
			.create(admitted as never) as unknown as StoredRecord<S>
	}

	async #appendReceipt(receipt: ReceiptRecord): Promise<ReceiptRecord> {
		const admitted = this.#admit(receiptSchema, receipt)
		const current = await this.#repo.on(receiptSchema).one().id(admitted.id).find()
		if (current)
			throw new WorkflowRepositoryError('record-conflict', `Receipt '${admitted.id}' is already recorded.`)
		return this.#repo.on(receiptSchema).one().create(admitted)
	}

	#assertBinding(changeId: string | undefined, operationId: string | null | undefined, receipt: ReceiptRecord): void {
		if (changeId !== undefined && receipt.changeId !== changeId)
			throw new WorkflowRepositoryError(
				'identity-change',
				'Receipt and projection must belong to the same Change.',
			)
		if (operationId !== undefined && receipt.operationId !== operationId)
			throw new WorkflowRepositoryError(
				'identity-change',
				'Receipt and projection must belong to the same Operation.',
			)
	}

	#assertOperationReceipt(operation: OperationRecord, receipt: ReceiptRecord): void {
		if (receipt.sourceId !== operation.expectedSource || receipt.baseId !== operation.expectedBase)
			throw new WorkflowRepositoryError(
				'identity-change',
				`Receipt must match Operation '${operation.id}' expected source and base.`,
			)
	}

	async #listOperationChildren<S extends OperationChildSchema>(
		schema: S,
		operationId: string,
	): Promise<OperationChildRecord<S>[]> {
		const records = (await this.list(schema)) as OperationChildRecord<S>[]
		return records.filter((record) => record.operationId === operationId)
	}

	async #readOutputChunksForOperation(operationId: string): Promise<OutputChunkRecord[]> {
		const executions = await this.#listOperationChildren(executionSchema, operationId)
		const chunks = (await Promise.all(executions.map((execution) => this.readOutputChunks(execution.id)))).flat()
		return chunks.sort(
			(left, right) =>
				left.executionId.localeCompare(right.executionId) ||
				left.stream.localeCompare(right.stream) ||
				(BigInt(left.sequence) < BigInt(right.sequence)
					? -1
					: BigInt(left.sequence) > BigInt(right.sequence)
						? 1
						: 0),
		)
	}

	async #validateAllRecords(): Promise<void> {
		const knownTables = new Set<string>(storageSchemas.map((schema) => schema.name))
		for (const table of await this.#adapter.introspect()) {
			if (!knownTables.has(table.name))
				throw new WorkflowRepositoryError(
					'foreign-store',
					`Cannot open workflow store: JSON schema metadata contains unrelated table '${table.name}'.`,
				)
		}
		for (const tableName of this.#adapter.stores.keys()) {
			if (!knownTables.has(tableName))
				throw new WorkflowRepositoryError(
					'foreign-store',
					`Cannot open workflow store: JSON data contains unrelated table '${tableName}'.`,
				)
		}
		for (const schema of storageSchemas) {
			const rows = this.#adapter.stores.get(schema.name)
			if (!rows) continue
			for (const [key, row] of rows) {
				assertKnownFields(schema, row)
				const admitted = this.#admit(schema, row)
				if ((admitted as StoredRecord<StorageSchema>).id !== key)
					throw new WorkflowRepositoryError(
						'invalid-record',
						`Invalid persisted '${schema.name}' record: primary key '${key}' does not match record id.`,
					)
			}
		}
		const markerRows = this.#adapter.stores.get(storeSchema.name)
		if (markerRows && markerRows.size > 0 && !markerRows.has('singleton'))
			throw new WorkflowRepositoryError(
				'invalid-record',
				"Invalid persisted 'trowelStore' marker: expected primary key 'singleton'.",
			)
		if (markerRows?.has('singleton')) {
			const marker = this.#admit(storeSchema, markerRows.get('singleton'))
			if (marker.formatVersion !== 1)
				throw new WorkflowRepositoryError(
					'unsupported-format',
					`Workflow store '${this.identity.filePath}' uses unsupported format version ${marker.formatVersion}.`,
				)
		}
	}

	#admit<S extends StorageSchema>(schema: S, value: unknown): StoredRecord<S> {
		try {
			assertKnownFields(schema, value)
			return validateStoredRecord(schema, value)
		} catch (error) {
			throw new WorkflowRepositoryError('invalid-record', error instanceof Error ? error.message : String(error))
		}
	}

	#assertIdentity(marker: StoreRecord): void {
		if (marker.formatVersion !== 1)
			throw new WorkflowRepositoryError(
				'unsupported-format',
				`Workflow store '${this.identity.filePath}' uses unsupported format version ${marker.formatVersion}.`,
			)
		if (marker.projectRoot !== this.identity.projectRoot || marker.projectId !== this.identity.projectId)
			throw new WorkflowRepositoryError(
				'foreign-store',
				`Workflow store '${this.identity.filePath}' belongs to a different project identity; no automatic import or reset is allowed.`,
			)
	}

	#assertOpen(): void {
		if (this.#closed) throw new WorkflowRepositoryError('closed', 'Workflow store is closed.')
		// Equipped 5.3.8 retains inherited transaction context after callback exit.
		// Refuse escaped work rather than let it bypass disk reload/locking there.
		if (this.#sessionReads.getStore()?.open === false)
			throw new WorkflowRepositoryError(
				'stale-transition',
				'Workflow session has ended; escaped work cannot reuse its transaction authority.',
			)
	}

	async #insertProjection<S extends ProjectionSchema>(schema: S, record: StoredRecord<S>): Promise<StoredRecord<S>> {
		this.#assertOpen()
		return this.#repo.session(async () => {
			await this.readMarker()
			return this.#createProjection(schema, record)
		})
	}
}

const immutableSchemaNames = new Set([
	'trowelRevision',
	'trowelProposal',
	'trowelExecution',
	'trowelAttempt',
	'trowelGrant',
	'trowelCandidate',
	'trowelGate',
	'trowelAssessment',
	'trowelFeedback',
	'trowelReply',
	'trowelReceipt',
	'trowelDecision',
	'trowelOutputChunk',
])

const projectionSchemaNames = new Set([
	'trowelChange',
	'trowelSlice',
	'trowelLane',
	'trowelGrill',
	'trowelPullRequest',
	'trowelOperation',
	'trowelResource',
	'trowelFailureEpisode',
	'trowelFinding',
	'trowelShippingRequest',
])

export class WorkflowStoreSession {
	private readonly store: WorkflowStore
	constructor(store: WorkflowStore) {
		this.store = store
	}

	appendReceiptAndTransition<S extends ProjectionSchema>(
		schema: S,
		id: string,
		expected: Partial<StoredRecord<S>>,
		receipt: ReceiptRecord,
		admit: (current: StoredRecord<S>) => StoredRecord<S>,
	): Promise<StoredRecord<S>> {
		return this.store.appendReceiptAndTransition(schema, id, expected, receipt, admit)
	}
	activateApprovedRevision(
		args: Parameters<WorkflowStore['activateApprovedRevision']>[0],
	): ReturnType<WorkflowStore['activateApprovedRevision']> {
		return this.store.activateApprovedRevision(args)
	}
}
