import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { lstat, link, open, realpath, unlink } from 'node:fs/promises'
import type { FileHandle } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import { PipeError, v, type PipeOutput } from 'valleyed'

import { jobsError } from './errors.ts'
import {
	jobOperationSchema,
	jobSchema,
	jobsDefinitionVersion,
	jobsStoreSchema,
	maximumWorkingDirectoryLength,
	jobUnitPathPipe,
	jobUnitRuntimePipe,
	namespacePipe,
	type CreateEffectClaim,
	type CreateArtifactIntent,
	type CreateArtifactEntry,
	validateCreatePublicationInput,
	type JobDefinition,
	type JobOperationRecord,
	type JobRecord,
	readCreateEffectClaim,
	validateJobDefinition,
} from './models.ts'
import type { JobsRepository } from './repository.ts'
import { jobSystemdUnitName, type SystemdUnitName } from './systemd.ts'

const specKeys = [
	'version',
	'storeId',
	'stateFile',
	'jobId',
	'namespace',
	'requestId',
	'claim',
	'initialDefinitionVersion',
	'initialGeneration',
	'definition',
] as const

const definitionPipe = v.object({
	name: jobSchema.fields.name.pipe,
	command: jobSchema.fields.command.pipe,
	cwd: jobSchema.fields.cwd.pipe,
	env: jobSchema.fields.env.pipe,
	secretFiles: jobSchema.fields.secretFiles.pipe,
})

const createDefinitionSpecPipe = v.merge(
	v.record(v.in(specKeys), v.any()),
	v.object({
		version: v.is(jobsDefinitionVersion),
		storeId: jobSchema.fields.storeId.pipe,
		stateFile: jobsStoreSchema.fields.stateFile.pipe,
		jobId: jobSchema.pkField.pipe,
		namespace: namespacePipe,
		requestId: jobOperationSchema.pkField.pipe,
		claim: v.any(),
		initialDefinitionVersion: jobSchema.fields.definitionVersion.pipe.pipe(v.is(1)),
		initialGeneration: jobSchema.fields.generation.pipe.pipe(v.is(0)),
		definition: definitionPipe,
	}),
)
const compiledCreateDefinitionSpecPipe = v.compile(createDefinitionSpecPipe, { allErrors: true })
type CreateDefinitionSpec = Omit<PipeOutput<typeof createDefinitionSpecPipe>, 'claim'> & { claim: CreateEffectClaim }
type CreateClaimSnapshot = {
	spec: CreateDefinitionSpec
	claim: CreateEffectClaim
	operation: JobOperationRecord
	replayed?: boolean
}

type DirectoryIdentity = { path: string; device: number; inode: number; uid: number; mode: number }
type PhysicalFileIdentity = { device: number; inode: number }
type VerifiedArtifact = { identity: PhysicalFileIdentity; digest: string }
type PartialDefinitionPublication = {
	result: 'definition-spec-publication-partial'
	specFile: string
	requestId: string
	claimId: string
	sha256: string
	stageFile: string | null
	stageMayExist: boolean
	finalMayExist: true
}

function shouldRemoveStageAfterPublicationFailure(linkedFinal: boolean, stagePresent: boolean): boolean {
	return stagePresent && !linkedFinal
}

function partialDefinitionPublicationError(
	primaryError: unknown,
	partial: PartialDefinitionPublication,
	cleanupErrors: readonly unknown[] = [],
) {
	const cause =
		cleanupErrors.length === 0
			? primaryError
			: new AggregateError([primaryError, ...cleanupErrors], 'Definition artifact cleanup also failed.', { cause: primaryError })
	return jobsError(
		'operation-conflict',
		`Definition artifact publication may have left an artifact at '${partial.specFile}'; final readback was incomplete. ${JSON.stringify(partial)}`,
		cause,
	)
}

export type CreateDefinitionSpecReceipt = {
	result: 'definition-spec-published'
	stateFile: string
	specFile: string
	storeId: string
	jobId: string
	requestId: string
	claimId: string
	payloadDigest: string
	sha256: string
	device: number
	inode: number
	replayed: boolean
}

export type CreateServiceUnitReceipt = {
	result: 'service-unit-published'
	unitName: SystemdUnitName
	unitFile: string
	stateFile: string
	storeId: string
	jobId: string
	requestId: string
	claimId: string
	payloadDigest: string
	specFile: string
	specDigest: string
	runtime: JobServiceUnitInput['runtime']
	sha256: string
	device: number
	inode: number
	replayed: boolean
}

const serviceUnitSpecReceiptKeys = [
	'result',
	'stateFile',
	'specFile',
	'storeId',
	'jobId',
	'requestId',
	'claimId',
	'payloadDigest',
	'sha256',
	'device',
	'inode',
	'replayed',
] as const
const compiledServiceUnitSpecReceiptPipe = v.compile(
	v.merge(
		v.record(v.in(serviceUnitSpecReceiptKeys), v.any()),
		v.object({
			result: v.is('definition-spec-published' as const),
			stateFile: jobsStoreSchema.fields.stateFile.pipe,
			specFile: jobsStoreSchema.fields.stateFile.pipe,
			storeId: jobsStoreSchema.fields.storeId.pipe,
			jobId: jobSchema.pkField.pipe,
			requestId: jobOperationSchema.pkField.pipe,
			claimId: jobOperationSchema.pkField.pipe,
			payloadDigest: v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest')),
			sha256: v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest')),
			device: v.number().pipe(v.int()).pipe(v.gte(0)),
			inode: v.number().pipe(v.int()).pipe(v.gte(0)),
			replayed: v.boolean(),
		}),
	),
	{ allErrors: true },
)

function fail(code: 'operation-conflict' | 'permission-denied' | 'store-corrupt', message: string, cause?: unknown): never {
	throw jobsError(code, message, cause)
}

async function refuseCompetingArtifact(path: string): Promise<never> {
	let current
	try {
		current = await lstat(path)
	} catch (error) {
		fail('permission-denied', 'Cannot safely inspect the competing definition artifact path.', error)
	}
	if (!current.isFile() || current.isSymbolicLink() || current.uid !== currentUid() || current.nlink !== 1)
		fail('permission-denied', 'Competing definition artifact is not a private current-user-owned regular single-link file.')
	throw jobsError('operation-conflict', 'Another publisher owns the definition artifact path; no competing file was adopted.')
}

function currentUid(): number {
	const uid = process.getuid?.()
	if (uid === undefined) fail('permission-denied', 'A current OS-user identity is required for private definition publication.')
	return uid
}

function systemErrorCode(error: unknown): string | undefined {
	return error instanceof Error && 'code' in error && typeof error.code === 'string' ? error.code : undefined
}

function parseSpec(value: unknown): CreateDefinitionSpec {
	const result = compiledCreateDefinitionSpecPipe(value)
	if (result instanceof PipeError)
		fail(
			'store-corrupt',
			`Invalid persisted definition specification: ${result.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	const claim = readCreateEffectClaim(result.claim)
	if (!claim || claim.phase !== 'claimed' || Object.keys(result.claim as object).length !== 5)
		fail('store-corrupt', 'Definition specification claim is malformed or not in its initial phase.')
	return { ...result, claim } as CreateDefinitionSpec
}

function definitionFromJob(job: JobRecord | Awaited<ReturnType<JobsRepository['claimCreateEffect']>>['job']): JobDefinition {
	return validateJobDefinition({
		name: job.name,
		command: job.command,
		cwd: job.cwd,
		env: job.env,
		secretFiles: job.secretFiles,
	})
}

async function definitionFromClaim(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	operation: JobOperationRecord,
	job: JobRecord,
	claim: CreateEffectClaim,
): Promise<CreateDefinitionSpec> {
	const store = await repository.getStore()
	const identity = repository.identity
	if (store.storeId !== identity.storeId || job.storeId !== identity.storeId || store.stateFile !== identity.stateFile)
		fail('operation-conflict', 'Create claim is not bound to the open repository store identity and literal state-file path.')
	if (
		operation.requestId !== requestId ||
		operation.storeId !== identity.storeId ||
		operation.state !== 'pending' ||
		operation.payload.kind !== 'create' ||
		operation.jobId !== job.id ||
		operation.generation !== null ||
		claim.requestId !== requestId ||
		claim.claimId !== claimId ||
		job.definitionVersion !== 1 ||
		job.generation !== 0 ||
		job.eligible ||
		job.currentInvocationId !== null ||
		job.currentBootId !== null ||
		job.namespace !== operation.payload.namespace ||
		!isDeepStrictEqual(definitionFromJob(job), operation.payload.definition)
	)
		fail('operation-conflict', 'Create claim no longer describes the unchanged stopped initial job and exact definition.')
	const initialClaim: CreateEffectClaim = {
		requestId: claim.requestId,
		claimId: claim.claimId,
		result: claim.result,
		payloadDigest: claim.payloadDigest,
		phase: 'claimed',
	}
	return parseSpec({
		version: jobsDefinitionVersion,
		storeId: identity.storeId,
		stateFile: identity.stateFile,
		jobId: job.id,
		namespace: job.namespace,
		requestId,
		claim: initialClaim,
		initialDefinitionVersion: job.definitionVersion,
		initialGeneration: job.generation,
		definition: definitionFromJob(job),
	})
}

function assertSameClaimSnapshot(actual: CreateClaimSnapshot, expected: CreateClaimSnapshot): void {
	if (
		!isDeepStrictEqual(actual.spec, expected.spec) ||
		!isDeepStrictEqual(actual.claim, expected.claim) ||
		!isDeepStrictEqual(actual.operation, expected.operation)
	)
		fail(
			'operation-conflict',
			'Durable Create operation phase, claim, job, or immutable identity changed during publication or readback.',
		)
}

function assertPublicationPhase(snapshot: CreateClaimSnapshot): void {
	if (snapshot.claim.phase !== 'claimed' && snapshot.claim.phase !== 'publishing')
		fail('operation-conflict', `Create artifacts cannot be published or replayed in phase '${snapshot.claim.phase}'.`)
}

async function readExistingClaimSnapshot(repository: JobsRepository, requestId: string, claimId: string): Promise<CreateClaimSnapshot> {
	const first = await repository.readExistingCreateEffectClaim(requestId, claimId)
	const identity = repository.identity
	if (
		first.store.storeId !== identity.storeId ||
		first.store.stateFile !== identity.stateFile ||
		first.operation.payload.kind !== 'create' ||
		first.job.id !== first.operation.jobId ||
		first.job.storeId !== identity.storeId ||
		first.job.namespace !== first.operation.payload.namespace
	)
		fail('operation-conflict', 'Create claim is not bound to the current open repository identity.')
	const firstSpec = await definitionFromClaim(repository, requestId, claimId, first.operation, first.job, first.claim)
	const second = await repository.readExistingCreateEffectClaim(requestId, claimId)
	const secondSpec = await definitionFromClaim(repository, requestId, claimId, second.operation, second.job, second.claim)
	const snapshot = { spec: secondSpec, claim: second.claim, operation: second.operation }
	assertSameClaimSnapshot(snapshot, { spec: firstSpec, claim: first.claim, operation: first.operation })
	return snapshot
}

async function assertCurrentClaimSnapshot(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	expected: CreateClaimSnapshot,
): Promise<void> {
	assertSameClaimSnapshot(await readExistingClaimSnapshot(repository, requestId, claimId), expected)
}

async function assertCurrentPublicationSnapshot(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	expected: CreateClaimSnapshot,
): Promise<void> {
	const actual = await readExistingClaimSnapshot(repository, requestId, claimId)
	assertPublicationPhase(actual)
	assertSameClaimSnapshot(actual, expected)
}

async function buildSpec(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
): Promise<CreateClaimSnapshot & { replayed: boolean }> {
	const admitted = await repository.claimCreateEffect(requestId, claimId)
	const spec = await definitionFromClaim(repository, requestId, claimId, admitted.operation, admitted.job, admitted.claim)
	const confirmed = await repository.readExistingCreateEffectClaim(requestId, claimId)
	const confirmedSpec = await definitionFromClaim(repository, requestId, claimId, confirmed.operation, confirmed.job, confirmed.claim)
	const snapshot = { spec: confirmedSpec, claim: confirmed.claim, operation: confirmed.operation }
	assertSameClaimSnapshot(snapshot, { spec, claim: admitted.claim, operation: admitted.operation })
	return { ...snapshot, replayed: admitted.replayed }
}

function assertSpecBinding(actual: CreateDefinitionSpec, expected: CreateDefinitionSpec, bytes: Buffer): void {
	if (!isDeepStrictEqual(actual, expected))
		fail('operation-conflict', 'Existing definition artifact belongs to a different store, job, request, claim, or definition.')
	if (!Buffer.from(JSON.stringify(actual), 'utf8').equals(bytes))
		fail('operation-conflict', 'Existing definition artifact bytes do not exactly match the admitted Create claim.')
}

async function checkDirectories(privateRoot: string): Promise<DirectoryIdentity[]> {
	const uid = currentUid()
	if (!privateRoot.startsWith('/') || privateRoot === '/')
		fail('permission-denied', 'Definition artifact root must be a prepared absolute private directory.')
	const components = privateRoot.split('/').filter(Boolean)
	const identities: DirectoryIdentity[] = []
	const checkedPaths = new Map<string, { device: number; inode: number; uid: number; mode: number }>()
	let current = ''
	for (const [index, component] of components.entries()) {
		current += `/${component}`
		let info
		try {
			info = await lstat(current)
		} catch (error) {
			fail('permission-denied', `Cannot inspect definition artifact ancestor '${current}'.`, error)
		}
		if (info.isSymbolicLink() || !info.isDirectory() || (await realpath(current)) !== current)
			fail('permission-denied', `Definition artifact ancestor '${current}' must be a literal physical directory.`)
		checkedPaths.set(current, { device: info.dev, inode: info.ino, uid: info.uid, mode: info.mode & 0o7777 })
		const isRoot = index === components.length - 1
		if (isRoot) {
			if (info.uid !== uid || (info.mode & 0o077) !== 0 || (info.mode & 0o700) !== 0o700)
				fail('permission-denied', 'Definition artifact root must be current-user-owned, private, and accessible.')
		}
		const sharedWritable = (info.mode & 0o022) !== 0
		const stickySharedOwner = info.uid === 0 || info.uid === uid
		if (!isRoot && sharedWritable && ((info.mode & 0o1000) === 0 || !stickySharedOwner))
			fail('permission-denied', `Definition artifact ancestor '${current}' has unsafe shared write permissions.`)
		identities.push({ path: current, device: info.dev, inode: info.ino, uid: info.uid, mode: info.mode & 0o7777 })
	}
	if ((await realpath(privateRoot)) !== privateRoot)
		fail('permission-denied', 'Definition artifact root must retain its exact literal physical path.')
	for (const [path, prior] of checkedPaths) {
		const info = await lstat(path)
		if (
			info.isSymbolicLink() ||
			!info.isDirectory() ||
			info.dev !== prior.device ||
			info.ino !== prior.inode ||
			info.uid !== prior.uid ||
			(info.mode & 0o7777) !== prior.mode ||
			(await realpath(path)) !== path
		)
			fail('permission-denied', `Definition artifact ancestor '${path}' changed during initial admission.`)
	}
	return identities
}

async function recheckDirectories(identities: readonly DirectoryIdentity[]): Promise<void> {
	const uid = currentUid()
	for (const identity of identities) {
		let info
		try {
			info = await lstat(identity.path)
		} catch (error) {
			fail('permission-denied', `Definition artifact ancestor '${identity.path}' changed during publication.`, error)
		}
		const isRoot = identity.path === identities.at(-1)?.path
		const sharedWritable = (info.mode & 0o022) !== 0
		const stickySharedOwner = info.uid === 0 || info.uid === uid
		if (
			info.isSymbolicLink() ||
			!info.isDirectory() ||
			info.uid !== identity.uid ||
			(info.mode & 0o7777) !== identity.mode ||
			(!isRoot && sharedWritable && ((info.mode & 0o1000) === 0 || !stickySharedOwner)) ||
			(isRoot && info.uid !== uid) ||
			info.dev !== identity.device ||
			info.ino !== identity.inode ||
			(await realpath(identity.path)) !== identity.path
		)
			fail(
				'permission-denied',
				`Definition artifact ancestor '${identity.path}' changed physical identity or permissions during publication.`,
			)
		if (isRoot && ((info.mode & 0o077) !== 0 || (info.mode & 0o700) !== 0o700))
			fail('permission-denied', 'Definition artifact root lost its private permissions during publication.')
	}
}

function assertPrivateFileInfo(info: Awaited<ReturnType<typeof lstat>>, identity?: PhysicalFileIdentity, exactMode = true): void {
	const mode = Number(info.mode)
	if (
		info.isSymbolicLink() ||
		!info.isFile() ||
		info.uid !== currentUid() ||
		(exactMode ? (mode & 0o7777) !== 0o600 : (mode & 0o077) !== 0) ||
		(identity !== undefined && (info.dev !== identity.device || info.ino !== identity.inode))
	)
		fail(
			'permission-denied',
			exactMode
				? 'Definition artifact must be a current-user-owned regular file with exact mode 0600 and unchanged identity.'
				: 'Private staging artifact must be a current-user-owned regular file with no group/other permissions and unchanged identity.',
		)
}

async function readExactDescriptor(
	handle: FileHandle,
	expectedBytes: Buffer,
	identity: PhysicalFileIdentity,
	expectedLinks: number,
	exactMode = true,
): Promise<Buffer> {
	const before = await handle.stat()
	assertPrivateFileInfo(before, identity, exactMode)
	if (before.size !== expectedBytes.length)
		fail('operation-conflict', 'Definition artifact size does not match the admitted Create claim.')
	if (before.nlink !== expectedLinks) fail('permission-denied', 'Definition artifact link count changed during bounded readback.')
	const contents = Buffer.alloc(expectedBytes.length)
	let offset = 0
	while (offset < contents.length) {
		const { bytesRead } = await handle.read(contents, offset, contents.length - offset, offset)
		if (bytesRead === 0) fail('operation-conflict', 'Definition artifact shrank during bounded readback.')
		offset += bytesRead
	}
	const extra = Buffer.alloc(1)
	const { bytesRead: extraBytes } = await handle.read(extra, 0, 1, expectedBytes.length)
	const after = await handle.stat()
	assertPrivateFileInfo(after, identity, exactMode)
	if (after.nlink !== expectedLinks) fail('permission-denied', 'Definition artifact link count changed during bounded readback.')
	if (extraBytes !== 0 || after.size !== expectedBytes.length)
		fail('operation-conflict', 'Definition artifact grew or changed size during bounded readback.')
	if (!contents.equals(expectedBytes)) fail('operation-conflict', 'Definition artifact bytes do not match the admitted Create claim.')
	return contents
}

async function openForRead(
	path: string,
	roots: readonly DirectoryIdentity[],
	expectedBytes: Buffer,
	validateContents: (contents: Buffer) => void,
	expectedLinks = 1,
	exactMode = true,
): Promise<VerifiedArtifact> {
	await recheckDirectories(roots)
	let initial
	try {
		initial = await lstat(path)
	} catch (error) {
		fail('operation-conflict', 'Definition artifact disappeared before ownership readback.', error)
	}
	assertPrivateFileInfo(initial, undefined, exactMode)
	if (initial.nlink !== expectedLinks)
		fail('permission-denied', 'Definition artifact has an unexpected physical link count at ownership readback.')
	if ((await realpath(path)) !== path) fail('permission-denied', 'Definition artifact must retain its exact literal physical path.')
	let handle: FileHandle
	try {
		handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
	} catch (error) {
		fail('permission-denied', 'Definition artifact cannot be opened without following links.', error)
	}
	let contents: Buffer
	try {
		const opened = await handle.stat()
		assertPrivateFileInfo(opened, { device: initial.dev, inode: initial.ino }, exactMode)
		if (opened.nlink !== expectedLinks) fail('permission-denied', 'Definition artifact link count changed during ownership readback.')
		contents = await readExactDescriptor(handle, expectedBytes, { device: opened.dev, inode: opened.ino }, expectedLinks, exactMode)
		const repeated = await handle.stat()
		assertPrivateFileInfo(repeated, { device: opened.dev, inode: opened.ino }, exactMode)
		if (repeated.nlink !== expectedLinks || !contents.equals(expectedBytes))
			fail('operation-conflict', 'Definition artifact bytes or physical link count do not match the admitted Create claim.')
	} finally {
		await handle.close()
	}
	let final
	try {
		final = await lstat(path)
	} catch (error) {
		fail('operation-conflict', 'Definition artifact changed during ownership readback.', error)
	}
	assertPrivateFileInfo(final, { device: initial.dev, inode: initial.ino }, exactMode)
	if (final.size !== expectedBytes.length || final.nlink !== expectedLinks || (await realpath(path)) !== path)
		fail('permission-denied', 'Definition artifact size or physical ownership changed during readback.')
	await recheckDirectories(roots)
	validateContents(contents)
	return { identity: { device: final.dev, inode: final.ino }, digest: createHash('sha256').update(contents).digest('hex') }
}

function validateSpecArtifact(contents: Buffer, expected: CreateDefinitionSpec, expectedBytes: Buffer): void {
	let value: unknown
	try {
		value = JSON.parse(contents.toString('utf8')) as unknown
	} catch (error) {
		fail('store-corrupt', 'Definition artifact does not contain complete JSON.', error)
	}
	assertSpecBinding(parseSpec(value), expected, expectedBytes)
}

async function removeOwnedStage(
	path: string,
	identity: PhysicalFileIdentity,
	roots: readonly DirectoryIdentity[],
	expectedBytes: Buffer,
	expectedLinks: number,
	exactMode = true,
): Promise<void> {
	await recheckDirectories(roots)
	let info
	try {
		info = await lstat(path)
	} catch (error) {
		if (systemErrorCode(error) === 'ENOENT') return
		fail('permission-denied', 'Cannot inspect the owned definition staging file for safe removal.', error)
	}
	assertPrivateFileInfo(info, identity, exactMode)
	if (info.nlink !== expectedLinks || (await realpath(path)) !== path)
		fail('permission-denied', 'Definition staging file identity or link count changed before safe removal.')
	let handle: FileHandle
	try {
		handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
	} catch (error) {
		fail('permission-denied', 'Cannot reopen the owned definition staging file before safe removal.', error)
	}
	try {
		await readExactDescriptor(handle, expectedBytes, identity, expectedLinks, exactMode)
	} finally {
		await handle.close()
	}
	await recheckDirectories(roots)
	const repeated = await lstat(path)
	assertPrivateFileInfo(repeated, identity, exactMode)
	if (repeated.nlink !== expectedLinks || repeated.size !== expectedBytes.length || (await realpath(path)) !== path)
		fail('permission-denied', 'Definition staging file changed before safe removal.')
	try {
		await unlink(path)
	} catch (error) {
		fail('permission-denied', 'Cannot remove the owned definition staging file.', error)
	}
	await recheckDirectories(roots)
}

async function removeJustCreatedStage(
	path: string,
	identity: PhysicalFileIdentity,
	roots: readonly DirectoryIdentity[],
	expectedBytes: Buffer,
): Promise<void> {
	await recheckDirectories(roots)
	const info = await lstat(path)
	if (
		info.isSymbolicLink() ||
		!info.isFile() ||
		info.uid !== currentUid() ||
		(info.mode & 0o077) !== 0 ||
		info.nlink !== 1 ||
		info.dev !== identity.device ||
		info.ino !== identity.inode ||
		(await realpath(path)) !== path
	)
		fail('permission-denied', 'Cannot safely remove the just-created definition staging file after publication setup failed.')
	let handle: FileHandle
	try {
		handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
	} catch (error) {
		fail('permission-denied', 'Cannot reopen the new definition staging file before cleanup.', error)
	}
	try {
		await readExactDescriptor(handle, expectedBytes, identity, 1, false)
	} finally {
		await handle.close()
	}
	const repeated = await lstat(path)
	if (
		repeated.isSymbolicLink() ||
		!repeated.isFile() ||
		repeated.uid !== currentUid() ||
		(repeated.mode & 0o077) !== 0 ||
		repeated.nlink !== 1 ||
		repeated.dev !== identity.device ||
		repeated.ino !== identity.inode ||
		repeated.size !== expectedBytes.length ||
		(await realpath(path)) !== path
	)
		fail('permission-denied', 'New definition staging file changed before safe cleanup.')
	await recheckDirectories(roots)
	await unlink(path)
	await recheckDirectories(roots)
}

async function removeOwnedPublishedFile(
	path: string,
	identity: PhysicalFileIdentity,
	roots: readonly DirectoryIdentity[],
	expectedBytes: Buffer,
): Promise<void> {
	await recheckDirectories(roots)
	const info = await lstat(path)
	assertPrivateFileInfo(info, identity)
	if (info.nlink !== 1 || info.size !== expectedBytes.length || (await realpath(path)) !== path) return
	let handle: FileHandle
	try {
		handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
	} catch {
		return
	}
	let contents: Buffer
	try {
		contents = await readExactDescriptor(handle, expectedBytes, identity, 1)
	} catch {
		return
	} finally {
		await handle.close()
	}
	if (!contents.equals(expectedBytes)) return
	const repeated = await lstat(path)
	assertPrivateFileInfo(repeated, identity)
	if (repeated.nlink !== 1 || repeated.size !== expectedBytes.length || (await realpath(path)) !== path) return
	await recheckDirectories(roots)
	await unlink(path)
	await recheckDirectories(roots)
}

async function readExisting(
	path: string,
	roots: readonly DirectoryIdentity[],
	bytes: Buffer,
	expected: CreateDefinitionSpec,
): Promise<VerifiedArtifact | null> {
	try {
		await lstat(path)
	} catch (error) {
		if (systemErrorCode(error) === 'ENOENT') return null
		fail('permission-denied', 'Cannot inspect the existing definition artifact without changing it.', error)
	}
	return openForRead(path, roots, bytes, (contents) => validateSpecArtifact(contents, expected, bytes))
}

async function ownedStage(
	path: string,
	bytes: Buffer,
	roots: readonly DirectoryIdentity[],
): Promise<{ identity: PhysicalFileIdentity; handle: FileHandle }> {
	await recheckDirectories(roots)
	let handle: FileHandle
	try {
		handle = await open(path, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
	} catch (error) {
		fail('permission-denied', 'Cannot exclusively create the private definition staging file.', error)
	}
	let identity: PhysicalFileIdentity | undefined
	try {
		const info = await handle.stat()
		assertPrivateFileInfo(info)
		if (info.nlink !== 1) fail('permission-denied', 'New definition staging file has an unexpected link count.')
		identity = { device: info.dev, inode: info.ino }
		await handle.writeFile(bytes)
		return { identity, handle }
	} catch (error) {
		await handle.close().catch(() => undefined)
		if (identity) {
			try {
				await removeJustCreatedStage(path, identity, roots, bytes)
			} catch (cleanupError) {
				fail(
					'permission-denied',
					`Definition staging setup failed and its owned path '${path}' could not be safely removed.`,
					new AggregateError([error, cleanupError]),
				)
			}
		}
		fail('permission-denied', 'Cannot write the complete private definition staging file.', error)
	}
}

async function syncArtifactDirectory(roots: readonly DirectoryIdentity[]): Promise<void> {
	await recheckDirectories(roots)
	const root = roots.at(-1)!
	const handle = await open(root.path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW)
	try {
		const info = await handle.stat()
		if (
			!info.isDirectory() ||
			info.dev !== root.device ||
			info.ino !== root.inode ||
			info.uid !== root.uid ||
			(info.mode & 0o7777) !== root.mode
		)
			fail('permission-denied', 'Create artifact directory changed before durable publication sync.')
		await handle.sync()
	} finally {
		await handle.close()
	}
	await recheckDirectories(roots)
}

async function inspectJournalPath(path: string): Promise<Awaited<ReturnType<typeof lstat>> | null> {
	try {
		return await lstat(path)
	} catch (error) {
		if (systemErrorCode(error) === 'ENOENT') return null
		fail('permission-denied', 'Cannot inspect the recorded Create artifact path.', error)
	}
}

async function verifyJournalArtifact(
	entry: CreateArtifactEntry,
	roots: readonly DirectoryIdentity[],
	bytes: Buffer,
	validateContents: (contents: Buffer) => void,
): Promise<{ stagePresent: boolean; finalPresent: boolean; verified: VerifiedArtifact }> {
	const { intent } = entry
	const stage = await inspectJournalPath(intent.stageFile)
	const final = await inspectJournalPath(intent.finalFile)
	if ((!stage && !final) || (entry.receipt && !final) || (!entry.receipt && !stage))
		fail('operation-conflict', 'Recorded Create artifacts are missing; recovery will not recreate them.')
	for (const info of [stage, final]) {
		if (!info) continue
		assertPrivateFileInfo(info)
		if (info.dev !== intent.device || info.ino !== intent.inode)
			fail('operation-conflict', 'Recorded Create artifact physical identity differs; no file was adopted.')
	}
	const links = stage && final ? 2 : 1
	let verified: VerifiedArtifact | undefined
	for (const path of [stage ? intent.stageFile : null, final ? intent.finalFile : null]) {
		if (!path) continue
		verified = await openForRead(path, roots, bytes, validateContents, links)
		if (
			verified.identity.device !== intent.device ||
			verified.identity.inode !== intent.inode ||
			verified.digest !== intent.sha256 ||
			bytes.length !== intent.size
		)
			fail('operation-conflict', 'Recorded Create artifact no longer matches its exact intent identity, digest, and size.')
	}
	return { stagePresent: stage !== null, finalPresent: final !== null, verified: verified! }
}

async function publishJournalArtifact(
	repository: JobsRepository,
	snapshot: CreateClaimSnapshot,
	artifact: 'spec' | 'unit',
	privateRoot: string,
	roots: readonly DirectoryIdentity[],
	finalFile: string,
	bytes: Buffer,
	runtime: JobServiceUnitInput['runtime'],
	validateContents: (contents: Buffer) => void,
): Promise<VerifiedArtifact> {
	const { requestId, claimId } = snapshot.claim
	let entry = snapshot.claim.journal?.[artifact]
	let linkedFinal = false
	let stagePresent = false
	if (!entry) {
		if (snapshot.claim.phase !== 'publishing') fail('operation-conflict', 'No recorded publication intent exists for this artifact.')
		if (await inspectJournalPath(finalFile)) await refuseCompetingArtifact(finalFile)
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		const stageId = randomUUID()
		const stageFile = join(privateRoot, `.${finalFile.slice(privateRoot.length + 1)}.stage.${stageId}`)
		const stage = await ownedStage(stageFile, bytes, roots)
		try {
			await stage.handle.sync()
		} finally {
			await stage.handle.close()
		}
		await syncArtifactDirectory(roots)
		const staged = await openForRead(stageFile, roots, bytes, validateContents)
		if (!isDeepStrictEqual(staged.identity, stage.identity))
			fail('permission-denied', 'Create stage changed physical identity before recording intent.')
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		const intent: CreateArtifactIntent = {
			artifact,
			stateFile: snapshot.spec.stateFile,
			storeId: snapshot.spec.storeId,
			jobId: snapshot.spec.jobId,
			requestId,
			claimId,
			payloadDigest: snapshot.claim.payloadDigest,
			root: privateRoot,
			finalFile,
			stageFile,
			stageId,
			sha256: staged.digest,
			size: bytes.length,
			...stage.identity,
			runtime,
		}
		await repository.recordCreatePublicationArtifact({ requestId, claimId, expectedClaim: snapshot.claim, intent })
		snapshot = await readExistingClaimSnapshot(repository, requestId, claimId)
		entry = snapshot.claim.journal?.[artifact]
		if (!entry || !isDeepStrictEqual(entry.intent, intent))
			fail('operation-conflict', 'Create staging intent readback differs from the recorded identity.')
	}
	const { intent } = entry
	if (
		intent.root !== privateRoot ||
		intent.finalFile !== finalFile ||
		!isDeepStrictEqual(intent.runtime, runtime) ||
		intent.sha256 !== createHash('sha256').update(bytes).digest('hex') ||
		intent.size !== bytes.length
	)
		fail('operation-conflict', 'Recorded Create intent differs from the exact prepared roots, bytes, or runtime.')
	try {
		let physical = await verifyJournalArtifact(entry, roots, bytes, validateContents)
		stagePresent = physical.stagePresent
		linkedFinal = physical.finalPresent
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		if (!physical.finalPresent) {
			if (snapshot.claim.phase !== 'publishing')
				fail('operation-conflict', 'Later Create phases permit only read-only artifact verification.')
			await recheckDirectories(roots)
			try {
				await link(intent.stageFile, finalFile)
				linkedFinal = true
			} catch (error) {
				if (systemErrorCode(error) !== 'EEXIST')
					fail('permission-denied', 'Cannot link the recorded Create stage without replacing a path.', error)
			}
			physical = await verifyJournalArtifact(entry, roots, bytes, validateContents)
			linkedFinal = physical.finalPresent
			if (!linkedFinal) fail('operation-conflict', 'Create final path is absent after linking the recorded stage.')
		}
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		if (!entry.receipt) {
			if (snapshot.claim.phase !== 'publishing')
				fail('operation-conflict', 'Later Create phases require an already-recorded final receipt.')
			await syncArtifactDirectory(roots)
			const finalReceipt = { finalFile, sha256: physical.verified.digest, size: bytes.length, ...physical.verified.identity }
			await repository.recordCreatePublicationArtifact({
				requestId,
				claimId,
				expectedClaim: snapshot.claim,
				intent,
				receipt: finalReceipt,
			})
			snapshot = await readExistingClaimSnapshot(repository, requestId, claimId)
			entry = snapshot.claim.journal?.[artifact]
			if (!entry?.receipt || !isDeepStrictEqual(entry.receipt, finalReceipt))
				fail('operation-conflict', 'Create final receipt readback differs from the physical artifact.')
		}
		physical = await verifyJournalArtifact(entry, roots, bytes, validateContents)
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		if (physical.stagePresent && snapshot.claim.phase === 'publishing') {
			await removeOwnedStage(intent.stageFile, intent, roots, bytes, 2)
			stagePresent = false
			await syncArtifactDirectory(roots)
			physical = await verifyJournalArtifact(entry, roots, bytes, validateContents)
		}
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		return physical.verified
	} catch (cause) {
		if (linkedFinal)
			throw jobsError(
				'operation-conflict',
				`Journaled Create publication is partial. ${JSON.stringify({ result: 'create-publication-partial', artifact, finalFile, stageFile: intent.stageFile, stageMayExist: stagePresent, finalMayExist: true, intent })}`,
				cause,
			)
		throw cause
	}
}

export async function publishJournaledCreateArtifacts(
	repository: JobsRepository,
	input: unknown,
): Promise<{ specReceipt: CreateDefinitionSpecReceipt; unitReceipt: CreateServiceUnitReceipt }> {
	const supplied = validateCreatePublicationInput(input)
	const runtime = validateJobUnitRuntime(supplied.runtime)
	const { requestId, claimId, privateSpecRoot, privateUnitRoot } = supplied
	const specRoots = await checkDirectories(privateSpecRoot)
	const unitRoots = await checkDirectories(privateUnitRoot)
	let snapshot = await buildSpec(repository, requestId, claimId)
	if (snapshot.claim.phase === 'claimed') {
		await repository.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' })
		snapshot = { ...(await readExistingClaimSnapshot(repository, requestId, claimId)), replayed: snapshot.replayed ?? false }
	}
	const specFile = join(privateSpecRoot, `create-${snapshot.spec.jobId}-${requestId}.json`)
	const specBytes = Buffer.from(JSON.stringify(snapshot.spec), 'utf8')
	const specDigest = createHash('sha256').update(specBytes).digest('hex')
	const unitInput: JobServiceUnitInput = {
		storeId: snapshot.spec.storeId,
		stateFile: snapshot.spec.stateFile,
		jobId: snapshot.spec.jobId,
		privateSpecPath: specFile,
		specDigest,
		runtime,
	}
	const rendered = renderAdmittedJobServiceUnit(unitInput, jobSystemdUnitName(snapshot.spec.jobId))
	const bytes = unitBytes(rendered.contents)
	const unitFile = join(privateUnitRoot, rendered.unitName)
	if (snapshot.claim.phase !== 'publishing') {
		const specEntry = snapshot.claim.journal?.spec
		const unitEntry = snapshot.claim.journal?.unit
		if (
			!specEntry?.receipt ||
			!unitEntry?.receipt ||
			specEntry.intent.root !== privateSpecRoot ||
			unitEntry.intent.root !== privateUnitRoot ||
			specEntry.intent.sha256 !== specDigest ||
			unitEntry.intent.sha256 !== createHash('sha256').update(bytes).digest('hex') ||
			specEntry.intent.size !== specBytes.length ||
			unitEntry.intent.size !== bytes.length ||
			!isDeepStrictEqual(specEntry.intent.runtime, runtime) ||
			!isDeepStrictEqual(unitEntry.intent.runtime, runtime)
		)
			fail('operation-conflict', 'Later Create phases require both recorded receipts bound to these exact roots, bytes, and runtime.')
		const spec = { identity: { device: specEntry.receipt.device, inode: specEntry.receipt.inode }, digest: specEntry.receipt.sha256 }
		const unit = { identity: { device: unitEntry.receipt.device, inode: unitEntry.receipt.inode }, digest: unitEntry.receipt.sha256 }
		const specReceipt = receipt(repository, specFile, snapshot.spec, spec, specDigest, true)
		const unitReceipt = serviceUnitReceipt(repository, unitFile, rendered.unitName, snapshot.spec, specFile, runtime, unit, true)
		await verifyPublishedCreateServiceUnit(repository, requestId, claimId, specReceipt, unitReceipt, runtime)
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		return { specReceipt, unitReceipt }
	}
	for (const artifact of ['spec', 'unit'] as const) {
		const entry = snapshot.claim.journal?.[artifact]
		if (!entry) {
			const path = artifact === 'spec' ? specFile : unitFile
			if (await inspectJournalPath(path)) await refuseCompetingArtifact(path)
			continue
		}
		if (
			entry.intent.root !== (artifact === 'spec' ? privateSpecRoot : privateUnitRoot) ||
			!isDeepStrictEqual(entry.intent.runtime, runtime)
		)
			fail('operation-conflict', 'Recorded publication root or runtime differs from this invocation.')
		await verifyJournalArtifact(
			entry,
			artifact === 'spec' ? specRoots : unitRoots,
			artifact === 'spec' ? specBytes : bytes,
			artifact === 'spec'
				? (contents) => validateSpecArtifact(contents, snapshot.spec, specBytes)
				: (contents) => validateUnitArtifact(contents, bytes, unitInput, rendered.unitName),
		)
	}
	const spec = await publishJournalArtifact(
		repository,
		snapshot,
		'spec',
		privateSpecRoot,
		specRoots,
		specFile,
		specBytes,
		runtime,
		(contents) => validateSpecArtifact(contents, snapshot.spec, specBytes),
	)
	snapshot = { ...(await readExistingClaimSnapshot(repository, requestId, claimId)), replayed: snapshot.replayed ?? false }
	const specReceipt = receipt(repository, specFile, snapshot.spec, spec, specDigest, snapshot.replayed)
	const unit = await publishJournalArtifact(
		repository,
		snapshot,
		'unit',
		privateUnitRoot,
		unitRoots,
		unitFile,
		bytes,
		runtime,
		(contents) => validateUnitArtifact(contents, bytes, unitInput, rendered.unitName),
	)
	snapshot = { ...(await readExistingClaimSnapshot(repository, requestId, claimId)), replayed: snapshot.replayed ?? false }
	const unitReceipt = serviceUnitReceipt(
		repository,
		unitFile,
		rendered.unitName,
		snapshot.spec,
		specFile,
		runtime,
		unit,
		snapshot.replayed,
	)
	if (snapshot.claim.phase === 'publishing') {
		await verifyPublishedCreateServiceUnit(repository, requestId, claimId, specReceipt, unitReceipt, runtime)
		await assertCurrentClaimSnapshot(repository, requestId, claimId, snapshot)
		await repository.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'publishing', nextPhase: 'published' })
	}
	await verifyPublishedCreateServiceUnit(repository, requestId, claimId, specReceipt, unitReceipt, runtime)
	return { specReceipt, unitReceipt }
}

export async function publishCreateDefinitionSpec(
	repository: JobsRepository,
	privateRoot: string,
	requestId: string,
	claimId: string,
): Promise<CreateDefinitionSpecReceipt> {
	const admitted = await buildSpec(repository, requestId, claimId)
	assertPublicationPhase(admitted)
	const roots = await checkDirectories(privateRoot)
	const specFile = join(privateRoot, `create-${admitted.spec.jobId}-${requestId}.json`)
	const bytes = Buffer.from(JSON.stringify(admitted.spec), 'utf8')
	const expectedDigest = createHash('sha256').update(bytes).digest('hex')
	const existing = await readExisting(specFile, roots, bytes, admitted.spec)
	await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
	if (existing) {
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		return receipt(repository, specFile, admitted.spec, existing, expectedDigest, true)
	}
	const stageFile = join(privateRoot, `.${specFile.slice(privateRoot.length + 1)}.stage.${randomUUID()}`)
	await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
	const stage = await ownedStage(stageFile, bytes, roots)
	let handleOpen = true
	let stagePresent = true
	let linkedFinal = false
	try {
		await stage.handle.close()
		handleOpen = false
		const staged = await openForRead(stageFile, roots, bytes, (contents) => validateSpecArtifact(contents, admitted.spec, bytes))
		if (staged.identity.device !== stage.identity.device || staged.identity.inode !== stage.identity.inode)
			fail('permission-denied', 'Definition staging file changed identity before publication.')
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		await recheckDirectories(roots)
		try {
			await link(stageFile, specFile)
			linkedFinal = true
		} catch (error) {
			if (systemErrorCode(error) === 'EEXIST') await refuseCompetingArtifact(specFile)
			fail('permission-denied', 'Cannot publish the definition artifact without replacing an existing path.', error)
		}
		await removeOwnedStage(stageFile, stage.identity, roots, bytes, 2)
		stagePresent = false
		const verified = await readExisting(specFile, roots, bytes, admitted.spec)
		if (!verified) fail('operation-conflict', 'Definition artifact was not present after non-overwriting publication.')
		if (linkedFinal && (verified.identity.device !== stage.identity.device || verified.identity.inode !== stage.identity.inode))
			fail('operation-conflict', 'Published definition artifact physical identity changed before readback.')
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		return receipt(repository, specFile, admitted.spec, verified, expectedDigest, admitted.replayed && !linkedFinal)
	} catch (error) {
		if (linkedFinal) {
			throw partialDefinitionPublicationError(error, {
				result: 'definition-spec-publication-partial',
				specFile,
				requestId,
				claimId,
				sha256: expectedDigest,
				stageFile: stagePresent ? stageFile : null,
				stageMayExist: stagePresent,
				finalMayExist: true,
			})
		}
		throw error
	} finally {
		if (handleOpen) await stage.handle.close()
		if (shouldRemoveStageAfterPublicationFailure(linkedFinal, stagePresent))
			await removeOwnedStage(stageFile, stage.identity, roots, bytes, 1)
	}
}

function receipt(
	repository: JobsRepository,
	specFile: string,
	spec: CreateDefinitionSpec,
	verified: VerifiedArtifact,
	digest: string,
	replayed: boolean,
): CreateDefinitionSpecReceipt {
	if (verified.digest !== digest)
		fail('operation-conflict', 'Definition artifact readback digest does not match its exact serialized bytes.')
	return {
		result: 'definition-spec-published',
		stateFile: repository.identity.stateFile,
		specFile,
		storeId: spec.storeId,
		jobId: spec.jobId,
		requestId: spec.requestId,
		claimId: spec.claim.claimId,
		payloadDigest: spec.claim.payloadDigest,
		sha256: verified.digest,
		device: verified.identity.device,
		inode: verified.identity.inode,
		replayed,
	}
}

export function validateUnitSpecReceipt(value: unknown): CreateDefinitionSpecReceipt {
	const parsed = compiledServiceUnitSpecReceiptPipe(value)
	if (parsed instanceof PipeError)
		fail('operation-conflict', 'Definition specification receipt is malformed and cannot authorize unit publication.')
	return structuredClone(parsed) as CreateDefinitionSpecReceipt
}

export function validateServiceUnitReceipt(value: unknown): CreateServiceUnitReceipt {
	const parsed = compiledServiceUnitReceiptPipe(value)
	if (parsed instanceof PipeError) fail('operation-conflict', 'Service unit receipt is malformed.')
	return structuredClone(parsed) as CreateServiceUnitReceipt
}

export function validateJobUnitRuntime(value: unknown): JobServiceUnitInput['runtime'] {
	const parsed = compiledJobUnitRuntimePipe(value)
	if (parsed instanceof PipeError) fail('operation-conflict', 'Create unit verification requires a valid explicit runtime tuple.')
	return Object.freeze({
		nodeExecutable: parsed.nodeExecutable,
		tsxLoader: parsed.tsxLoader,
		internalMain: parsed.internalMain,
	})
}

async function readBoundSpecReceipt(
	repository: JobsRepository,
	receipt: CreateDefinitionSpecReceipt,
	expected: CreateDefinitionSpec,
): Promise<VerifiedArtifact> {
	const specFile = join(dirname(receipt.specFile), `create-${expected.jobId}-${expected.requestId}.json`)
	if (
		receipt.stateFile !== expected.stateFile ||
		receipt.storeId !== expected.storeId ||
		receipt.jobId !== expected.jobId ||
		receipt.requestId !== expected.requestId ||
		receipt.claimId !== expected.claim.claimId ||
		receipt.payloadDigest !== expected.claim.payloadDigest ||
		receipt.specFile !== specFile ||
		receipt.stateFile !== repository.identity.stateFile
	)
		fail(
			'operation-conflict',
			'Definition specification receipt is not bound to the current Create request, claim, store, and canonical spec path.',
		)
	const roots = await checkDirectories(dirname(specFile))
	const bytes = Buffer.from(JSON.stringify(expected), 'utf8')
	const specDigest = createHash('sha256').update(JSON.stringify(expected)).digest('hex')
	const verified = await openForRead(specFile, roots, bytes, (contents) => validateSpecArtifact(contents, expected, bytes))
	if (
		verified.digest !== receipt.sha256 ||
		verified.digest !== specDigest ||
		verified.identity.device !== receipt.device ||
		verified.identity.inode !== receipt.inode
	)
		fail('operation-conflict', 'Definition spec receipt does not match the current canonical physical artifact identity and bytes.')
	return verified
}

function unitBytes(contents: string): Buffer {
	const bytes = Buffer.from(contents, 'utf8')
	if (!Buffer.from(bytes.toString('utf8'), 'utf8').equals(bytes))
		fail('operation-conflict', 'Rendered service unit is not canonical UTF-8.')
	return bytes
}

function validateUnitArtifact(contents: Buffer, expectedBytes: Buffer, expected: JobServiceUnitInput, unitName: SystemdUnitName): void {
	if (!contents.equals(expectedBytes)) fail('operation-conflict', 'Service unit bytes do not match the exact rendered Create binding.')
	const binding = readJobServiceUnitBinding(contents.toString('utf8'))
	if (!isDeepStrictEqual(binding, { ...expected, unitName }))
		fail('operation-conflict', 'Service unit readback does not bind the exact Create spec and runtime tuple.')
}

async function readExistingUnit(
	path: string,
	roots: readonly DirectoryIdentity[],
	bytes: Buffer,
	expected: JobServiceUnitInput,
	unitName: SystemdUnitName,
): Promise<VerifiedArtifact | null> {
	try {
		await lstat(path)
	} catch (error) {
		if (systemErrorCode(error) === 'ENOENT') return null
		fail('permission-denied', 'Cannot inspect the existing service unit without changing it.', error)
	}
	return openForRead(path, roots, bytes, (contents) => validateUnitArtifact(contents, bytes, expected, unitName))
}

async function readFinalUnitObservation(
	path: string,
	roots: readonly DirectoryIdentity[],
	bytes: Buffer,
	expected: JobServiceUnitInput,
	unitName: SystemdUnitName,
	receipt: CreateServiceUnitReceipt,
	initial: PhysicalFileIdentity,
): Promise<VerifiedArtifact> {
	const final = await readExistingUnit(path, roots, bytes, expected, unitName)
	if (
		!final ||
		final.digest !== receipt.sha256 ||
		final.identity.device !== receipt.device ||
		final.identity.inode !== receipt.inode ||
		final.identity.device !== initial.device ||
		final.identity.inode !== initial.inode
	)
		fail('operation-conflict', 'Service unit physical identity or bytes changed during final ownership readback.')
	return final
}

export type CreateServiceUnitPhysicalBinding = {
	readonly result: 'verified-create-service-unit'
	readonly unitName: SystemdUnitName
	readonly unitFile: string
	readonly stateFile: string
	readonly storeId: string
	readonly jobId: string
	readonly requestId: string
	readonly claimId: string
	readonly payloadDigest: string
	readonly specFile: string
	readonly specDigest: string
	readonly runtime: Readonly<JobServiceUnitInput['runtime']>
	readonly sha256: string
	readonly device: number
	readonly inode: number
	readonly specDevice: number
	readonly specInode: number
}

function serviceUnitReceipt(
	repository: JobsRepository,
	unitFile: string,
	unitName: SystemdUnitName,
	spec: CreateDefinitionSpec,
	specFile: string,
	runtime: JobServiceUnitInput['runtime'],
	verified: VerifiedArtifact,
	replayed: boolean,
): CreateServiceUnitReceipt {
	return {
		result: 'service-unit-published',
		unitName,
		unitFile,
		stateFile: repository.identity.stateFile,
		storeId: spec.storeId,
		jobId: spec.jobId,
		requestId: spec.requestId,
		claimId: spec.claim.claimId,
		payloadDigest: spec.claim.payloadDigest,
		specFile,
		specDigest: createHash('sha256').update(JSON.stringify(spec)).digest('hex'),
		runtime,
		sha256: verified.digest,
		device: verified.identity.device,
		inode: verified.identity.inode,
		replayed,
	}
}

export function createPublishedCreateServiceUnitVerifier(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	specReceipt: CreateDefinitionSpecReceipt,
	unitReceipt: CreateServiceUnitReceipt,
	runtime: JobServiceUnitInput['runtime'],
): () => Promise<CreateServiceUnitPhysicalBinding> {
	const specSnapshot = Object.freeze(validateUnitSpecReceipt(specReceipt))
	const admittedUnit = validateServiceUnitReceipt(unitReceipt)
	const unitSnapshot = Object.freeze({
		...admittedUnit,
		runtime: Object.freeze({ ...admittedUnit.runtime }),
	})
	const runtimeSnapshot = validateJobUnitRuntime(runtime)
	let observedPhase: CreateEffectClaim['phase'] | undefined
	return async () => {
		const { physical, phase } = await readCreateServiceUnitReadback(
			repository,
			requestId,
			claimId,
			specSnapshot,
			unitSnapshot,
			runtimeSnapshot,
		)
		if (observedPhase === undefined) observedPhase = phase
		else if (phase !== observedPhase)
			fail('operation-conflict', 'Durable Create claim phase changed during physical or USER systemd readback.')
		return physical
	}
}

export async function verifyPublishedCreateServiceUnit(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	specReceipt: CreateDefinitionSpecReceipt,
	unitReceipt: CreateServiceUnitReceipt,
	runtime: JobServiceUnitInput['runtime'],
): Promise<CreateServiceUnitPhysicalBinding> {
	return createPublishedCreateServiceUnitVerifier(repository, requestId, claimId, specReceipt, unitReceipt, runtime)()
}

async function readCreateServiceUnitReadback(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	suppliedSpec: CreateDefinitionSpecReceipt,
	suppliedUnit: CreateServiceUnitReceipt,
	runtimeSnapshot: Readonly<JobServiceUnitInput['runtime']>,
): Promise<{ physical: CreateServiceUnitPhysicalBinding; phase: CreateEffectClaim['phase'] }> {
	return readCreateServiceUnitBinding(repository, requestId, claimId, suppliedSpec, suppliedUnit, runtimeSnapshot)
}

async function readCreateServiceUnitBinding(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	suppliedSpec: CreateDefinitionSpecReceipt,
	suppliedUnit: CreateServiceUnitReceipt,
	runtimeSnapshot: Readonly<JobServiceUnitInput['runtime']>,
): Promise<{ physical: CreateServiceUnitPhysicalBinding; phase: CreateEffectClaim['phase'] }> {
	const admitted = await readExistingClaimSnapshot(repository, requestId, claimId)
	const initialPhase = admitted.claim.phase
	if (
		suppliedSpec.requestId !== requestId ||
		suppliedSpec.claimId !== claimId ||
		suppliedUnit.requestId !== requestId ||
		suppliedUnit.claimId !== claimId
	)
		fail('operation-conflict', 'Create receipts do not identify the requested durable claim.')
	const specArtifact = await readBoundSpecReceipt(repository, suppliedSpec, admitted.spec)
	const expectedInput: JobServiceUnitInput = {
		storeId: admitted.spec.storeId,
		stateFile: admitted.spec.stateFile,
		jobId: admitted.spec.jobId,
		privateSpecPath: suppliedSpec.specFile,
		specDigest: specArtifact.digest,
		runtime: runtimeSnapshot,
	}
	const rendered = renderAdmittedJobServiceUnit(expectedInput, jobSystemdUnitName(admitted.spec.jobId))
	const expectedUnitFile = join(dirname(suppliedUnit.unitFile), rendered.unitName)
	if (
		suppliedUnit.unitName !== rendered.unitName ||
		suppliedUnit.unitFile !== expectedUnitFile ||
		suppliedUnit.stateFile !== admitted.spec.stateFile ||
		suppliedUnit.storeId !== admitted.spec.storeId ||
		suppliedUnit.jobId !== admitted.spec.jobId ||
		suppliedUnit.payloadDigest !== admitted.claim.payloadDigest ||
		suppliedUnit.specFile !== suppliedSpec.specFile ||
		suppliedUnit.specDigest !== suppliedSpec.sha256 ||
		!isDeepStrictEqual(suppliedUnit.runtime, runtimeSnapshot)
	)
		fail(
			'operation-conflict',
			'Service unit receipt does not bind the current claim, physical spec receipt, runtime, or canonical unit path.',
		)
	const unitRoot = dirname(expectedUnitFile)
	const roots = await checkDirectories(unitRoot)
	const expectedBytes = unitBytes(rendered.contents)
	const initialUnit = await openForRead(expectedUnitFile, roots, expectedBytes, (contents) =>
		validateUnitArtifact(contents, expectedBytes, expectedInput, rendered.unitName),
	)
	if (
		initialUnit.digest !== suppliedUnit.sha256 ||
		initialUnit.identity.device !== suppliedUnit.device ||
		initialUnit.identity.inode !== suppliedUnit.inode
	)
		fail('operation-conflict', 'Service unit receipt does not match current physical unit identity and bytes.')
	const initialUnitInfo = await lstat(expectedUnitFile)
	assertPrivateFileInfo(initialUnitInfo, initialUnit.identity)
	if (initialUnitInfo.nlink !== 1 || initialUnitInfo.size !== expectedBytes.length)
		fail('operation-conflict', 'Service unit physical identity or link count is not stable at admission.')
	const admittedAfterUnit = await readExistingClaimSnapshot(repository, requestId, claimId)
	const confirmedSpecArtifact = await readBoundSpecReceipt(repository, suppliedSpec, admitted.spec)
	assertSameClaimSnapshot(admittedAfterUnit, admitted)
	if (confirmedSpecArtifact.digest !== specArtifact.digest)
		fail('operation-conflict', 'Create claim or spec changed during service-unit physical readback.')
	const finalUnit = await readFinalUnitObservation(
		expectedUnitFile,
		roots,
		expectedBytes,
		expectedInput,
		rendered.unitName,
		suppliedUnit,
		initialUnit.identity,
	)
	await assertCurrentClaimSnapshot(repository, requestId, claimId, admitted)
	const physicalBinding = Object.freeze({
		result: 'verified-create-service-unit' as const,
		unitName: rendered.unitName,
		unitFile: expectedUnitFile,
		stateFile: admitted.spec.stateFile,
		storeId: admitted.spec.storeId,
		jobId: admitted.spec.jobId,
		requestId,
		claimId,
		payloadDigest: admitted.claim.payloadDigest,
		specFile: suppliedSpec.specFile,
		specDigest: specArtifact.digest,
		runtime: runtimeSnapshot,
		sha256: finalUnit.digest,
		device: finalUnit.identity.device,
		inode: finalUnit.identity.inode,
		specDevice: specArtifact.identity.device,
		specInode: specArtifact.identity.inode,
	})
	return { physical: physicalBinding, phase: initialPhase }
}

export async function publishCreateServiceUnit(
	repository: JobsRepository,
	privateUnitRoot: string,
	requestId: string,
	claimId: string,
	specReceiptInput: CreateDefinitionSpecReceipt,
	runtime: JobServiceUnitInput['runtime'],
): Promise<CreateServiceUnitReceipt> {
	const suppliedRuntime = compiledJobUnitRuntimePipe(runtime)
	if (suppliedRuntime instanceof PipeError)
		throw jobsError(
			'invalid-definition',
			`Invalid job service unit runtime: ${suppliedRuntime.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	const runtimeSnapshot = Object.freeze({
		nodeExecutable: suppliedRuntime.nodeExecutable,
		tsxLoader: suppliedRuntime.tsxLoader,
		internalMain: suppliedRuntime.internalMain,
	})
	const suppliedReceipt = validateUnitSpecReceipt(specReceiptInput)
	const admitted = await buildSpec(repository, requestId, claimId)
	assertPublicationPhase(admitted)
	if (suppliedReceipt.requestId !== requestId || suppliedReceipt.claimId !== claimId)
		fail('operation-conflict', 'Definition spec receipt request or claim differs from the publication request.')
	const specArtifact = await readBoundSpecReceipt(repository, suppliedReceipt, admitted.spec)
	const input: JobServiceUnitInput = {
		storeId: admitted.spec.storeId,
		stateFile: admitted.spec.stateFile,
		jobId: admitted.spec.jobId,
		privateSpecPath: suppliedReceipt.specFile,
		specDigest: specArtifact.digest,
		runtime: runtimeSnapshot,
	}
	const rendered = renderAdmittedJobServiceUnit(input, jobSystemdUnitName(input.jobId))
	const bytes = unitBytes(rendered.contents)
	validateUnitArtifact(bytes, bytes, input, rendered.unitName)
	const roots = await checkDirectories(privateUnitRoot)
	const unitFile = join(privateUnitRoot, rendered.unitName)
	const existing = await readExistingUnit(unitFile, roots, bytes, input, rendered.unitName)
	await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
	if (existing) {
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		await readBoundSpecReceipt(repository, suppliedReceipt, admitted.spec)
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		return serviceUnitReceipt(
			repository,
			unitFile,
			rendered.unitName,
			admitted.spec,
			suppliedReceipt.specFile,
			input.runtime,
			existing,
			true,
		)
	}
	const stageFile = join(privateUnitRoot, `.${rendered.unitName}.stage.${randomUUID()}`)
	await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
	const stage = await ownedStage(stageFile, bytes, roots)
	let handleOpen = true
	let stagePresent = true
	let finalLinked = false
	try {
		await stage.handle.close()
		handleOpen = false
		const staged = await openForRead(stageFile, roots, bytes, (contents) =>
			validateUnitArtifact(contents, bytes, input, rendered.unitName),
		)
		if (staged.identity.device !== stage.identity.device || staged.identity.inode !== stage.identity.inode)
			fail('permission-denied', 'Service unit staging file changed identity before publication.')
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		await readBoundSpecReceipt(repository, suppliedReceipt, admitted.spec)
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		await recheckDirectories(roots)
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		try {
			await link(stageFile, unitFile)
			finalLinked = true
		} catch (error) {
			if (systemErrorCode(error) !== 'EEXIST')
				fail('permission-denied', 'Cannot publish the service unit without replacing an existing path.', error)
			const winner = await readExistingUnit(unitFile, roots, bytes, input, rendered.unitName)
			if (!winner) fail('operation-conflict', 'Service unit path was occupied during publication and could not be safely adopted.')
			await removeOwnedStage(stageFile, stage.identity, roots, bytes, 1)
			stagePresent = false
			await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
			await readBoundSpecReceipt(repository, suppliedReceipt, admitted.spec)
			await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
			return serviceUnitReceipt(
				repository,
				unitFile,
				rendered.unitName,
				admitted.spec,
				suppliedReceipt.specFile,
				input.runtime,
				winner,
				true,
			)
		}
		await removeOwnedStage(stageFile, stage.identity, roots, bytes, 2)
		stagePresent = false
		const verified = await readExistingUnit(unitFile, roots, bytes, input, rendered.unitName)
		if (!verified) fail('operation-conflict', 'Published service unit is absent after non-overwriting publication.')
		if (verified.identity.device !== stage.identity.device || verified.identity.inode !== stage.identity.inode)
			fail('operation-conflict', 'Published service unit physical identity changed before readback.')
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		await readBoundSpecReceipt(repository, suppliedReceipt, admitted.spec)
		await assertCurrentPublicationSnapshot(repository, requestId, claimId, admitted)
		return serviceUnitReceipt(
			repository,
			unitFile,
			rendered.unitName,
			admitted.spec,
			suppliedReceipt.specFile,
			input.runtime,
			verified,
			false,
		)
	} catch (error) {
		if (finalLinked) {
			const partial = {
				result: 'service-unit-publication-partial' as const,
				unitFile,
				unitName: rendered.unitName,
				storeId: admitted.spec.storeId,
				jobId: admitted.spec.jobId,
				requestId,
				claimId,
				sha256: createHash('sha256').update(bytes).digest('hex'),
				stageFile: stagePresent ? stageFile : null,
				finalMayExist: true,
			}
			throw jobsError(
				'operation-conflict',
				`Service unit publication may have left an owned artifact at '${unitFile}'; readback was incomplete. ${JSON.stringify(partial)}`,
				error,
			)
		}
		throw error
	} finally {
		if (handleOpen) await stage.handle.close()
		if (stagePresent && !finalLinked) await removeOwnedStage(stageFile, stage.identity, roots, bytes, 1)
	}
}

const maximumRenderedJobUnitBytes = 128 * 1024
const jobUnitInputKeys = ['storeId', 'stateFile', 'jobId', 'privateSpecPath', 'specDigest', 'runtime'] as const
const compiledJobUnitRuntimePipe = v.compile(jobUnitRuntimePipe, { allErrors: true })
const jobServiceUnitInputPipe = v.merge(
	v.record(v.in(jobUnitInputKeys), v.any()),
	v.object({
		storeId: jobSchema.fields.storeId.pipe,
		stateFile: jobUnitPathPipe,
		jobId: jobSchema.pkField.pipe,
		privateSpecPath: jobUnitPathPipe,
		specDigest: v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a lowercase SHA-256 digest')),
		runtime: jobUnitRuntimePipe,
	}),
)
const serviceUnitReceiptKeys = [
	'result',
	'unitName',
	'unitFile',
	'stateFile',
	'storeId',
	'jobId',
	'requestId',
	'claimId',
	'payloadDigest',
	'specFile',
	'specDigest',
	'runtime',
	'sha256',
	'device',
	'inode',
	'replayed',
] as const
const digestPipe = v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest'))
const compiledServiceUnitReceiptPipe = v.compile(
	v.merge(
		v.record(v.in(serviceUnitReceiptKeys), v.any()),
		v.object({
			result: v.is('service-unit-published' as const),
			unitName: v.string(),
			unitFile: jobsStoreSchema.fields.stateFile.pipe,
			stateFile: jobsStoreSchema.fields.stateFile.pipe,
			storeId: jobsStoreSchema.fields.storeId.pipe,
			jobId: jobSchema.pkField.pipe,
			requestId: jobOperationSchema.pkField.pipe,
			claimId: jobOperationSchema.pkField.pipe,
			payloadDigest: digestPipe,
			specFile: jobsStoreSchema.fields.stateFile.pipe,
			specDigest: digestPipe,
			runtime: jobUnitRuntimePipe,
			sha256: digestPipe,
			device: v.number().pipe(v.int()).pipe(v.gte(0)),
			inode: v.number().pipe(v.int()).pipe(v.gte(0)),
			replayed: v.boolean(),
		}),
	),
	{ allErrors: true },
)
const compiledJobServiceUnitInputPipe = v.compile(jobServiceUnitInputPipe, { allErrors: true })

export type JobServiceUnitInput = PipeOutput<typeof jobServiceUnitInputPipe>

export type RenderedJobServiceUnit = {
	unitName: SystemdUnitName
	contents: string
}

export type JobServiceUnitBinding = JobServiceUnitInput & { unitName: SystemdUnitName }

function quoteSystemdString(value: string, escapeVariables: boolean, escapeSpecifiers = escapeVariables): string {
	let escaped = ''
	for (const character of value) {
		if (character === '\\') escaped += '\\\\'
		else if (character === '"') escaped += '\\"'
		else if (character === '	') escaped += String.raw`	`
		else if (character === '\n') escaped += '\\n'
		else if (character === '\r') escaped += '\\r'
		else if (character === '$') escaped += escapeVariables ? '$$' : '$'
		else if (character === '%' && escapeSpecifiers) escaped += '%%'
		else escaped += character
	}
	return `"${escaped}"`
}

function quoteExecArgument(value: string): string {
	return value === ';' ? '\\;' : quoteSystemdString(value, false, true)
}

function quoteExecExecutable(value: string): string {
	return `:${quoteSystemdString(value, false, true)}`
}

function quoteUnitMetadataValue(value: string): string {
	return quoteSystemdString(value, false)
}

function jobUnitArgv(input: JobServiceUnitInput, action: 'run' | 'admit' | 'qualify-shutdown' | 'finish'): string[] {
	const { nodeExecutable, tsxLoader, internalMain } = input.runtime
	return [
		nodeExecutable,
		'--import',
		tsxLoader,
		internalMain,
		'job',
		action,
		'--store-id',
		input.storeId,
		'--state-file',
		input.stateFile,
		'--job-id',
		input.jobId,
		'--spec-file',
		input.privateSpecPath,
		'--spec-sha256',
		input.specDigest,
	]
}

function jobUnitCommand(input: JobServiceUnitInput, action: 'run' | 'admit' | 'qualify-shutdown' | 'finish'): string {
	return jobUnitArgv(input, action)
		.map((argument, index) => (index === 0 ? quoteExecExecutable(argument) : quoteExecArgument(argument)))
		.join(' ')
}

export function jobServiceUnitLoadedCommands(value: unknown): Record<string, string[]> {
	const parsed = compiledJobServiceUnitInputPipe(value)
	if (parsed instanceof PipeError) throw jobsError('operation-conflict', 'Invalid loaded service command binding.')
	return {
		ExecCondition: jobUnitArgv(parsed, 'admit'),
		ExecStart: jobUnitArgv(parsed, 'run'),
		ExecStop: jobUnitArgv(parsed, 'qualify-shutdown'),
		ExecStopPost: jobUnitArgv(parsed, 'finish'),
	}
}

function jobUnitMetadata(unitName: SystemdUnitName, input: JobServiceUnitInput): string[] {
	return [
		`Version=${quoteUnitMetadataValue('1')}`,
		`UnitName=${quoteUnitMetadataValue(unitName)}`,
		`StoreId=${quoteUnitMetadataValue(input.storeId)}`,
		`StateFile=${quoteUnitMetadataValue(input.stateFile)}`,
		`JobId=${quoteUnitMetadataValue(input.jobId)}`,
		`PrivateSpecPath=${quoteUnitMetadataValue(input.privateSpecPath)}`,
		`SpecDigest=${quoteUnitMetadataValue(input.specDigest)}`,
		`NodeExecutable=${quoteUnitMetadataValue(input.runtime.nodeExecutable)}`,
		`TsxLoader=${quoteUnitMetadataValue(input.runtime.tsxLoader)}`,
		`InternalMain=${quoteUnitMetadataValue(input.runtime.internalMain)}`,
	]
}

function parseQuotedUnitMetadataValue(value: string): string {
	if (value.length < 2 || value[0] !== '"' || value.at(-1) !== '"')
		throw jobsError('operation-conflict', 'Job service unit binding value is not one quoted literal.')
	let decoded = ''
	for (let index = 1; index < value.length - 1; index += 1) {
		const character = value[index]
		if (character === '"') throw jobsError('operation-conflict', 'Job service unit binding contains an unescaped quote.')
		if (character !== '\\') {
			decoded += character
			continue
		}
		index += 1
		const escaped = value[index]
		if (escaped === '\\') decoded += '\\'
		else if (escaped === '"') decoded += '"'
		else if (escaped === 't') decoded += '	'
		else if (escaped === 'n') decoded += '\n'
		else if (escaped === 'r') decoded += '\r'
		else throw jobsError('operation-conflict', 'Job service unit binding contains an unsupported escape.')
	}
	return decoded
}

const jobUnitMetadataKeys = [
	'Version',
	'UnitName',
	'StoreId',
	'StateFile',
	'JobId',
	'PrivateSpecPath',
	'SpecDigest',
	'NodeExecutable',
	'TsxLoader',
	'InternalMain',
] as const

export function readJobServiceUnitBinding(contents: string): JobServiceUnitBinding {
	if (typeof contents !== 'string' || Buffer.byteLength(contents, 'utf8') > maximumRenderedJobUnitBytes)
		throw jobsError('operation-conflict', 'Job service unit binding input is malformed or exceeds its bounded size.')
	const lines = contents.split('\n')
	const sectionIndexes = lines.flatMap((line, index) => (line === '[X-Trowel]' ? [index] : []))
	if (sectionIndexes.length !== 1)
		throw jobsError('operation-conflict', 'Job service unit must contain exactly one owned metadata section.')
	const values = new Map<string, string>()
	for (const line of lines.slice(sectionIndexes[0] + 1)) {
		if (line.startsWith('[')) break
		if (line.length === 0) continue
		const separator = line.indexOf('=')
		if (separator <= 0) throw jobsError('operation-conflict', 'Job service unit metadata contains a malformed row.')
		const key = line.slice(0, separator)
		if (!(jobUnitMetadataKeys as readonly string[]).includes(key) || values.has(key))
			throw jobsError('operation-conflict', 'Job service unit metadata contains an unknown or duplicate binding key.')
		values.set(key, parseQuotedUnitMetadataValue(line.slice(separator + 1)))
	}
	if (values.size !== jobUnitMetadataKeys.length) throw jobsError('operation-conflict', 'Job service unit metadata is incomplete.')
	if (values.get('Version') !== '1') throw jobsError('operation-conflict', 'Job service unit metadata version is unsupported.')
	const candidate = {
		storeId: values.get('StoreId'),
		stateFile: values.get('StateFile'),
		jobId: values.get('JobId'),
		privateSpecPath: values.get('PrivateSpecPath'),
		specDigest: values.get('SpecDigest'),
		runtime: {
			nodeExecutable: values.get('NodeExecutable'),
			tsxLoader: values.get('TsxLoader'),
			internalMain: values.get('InternalMain'),
		},
	}
	const parsed = compiledJobServiceUnitInputPipe(candidate)
	if (parsed instanceof PipeError)
		throw jobsError('operation-conflict', 'Job service unit metadata does not satisfy the renderer input schema.')
	const expectedUnitName = jobSystemdUnitName(parsed.jobId)
	if (values.get('UnitName') !== expectedUnitName)
		throw jobsError('operation-conflict', 'Job service unit metadata name does not match its schema-owned job identity.')
	const rendered = renderAdmittedJobServiceUnit(parsed, expectedUnitName)
	if (rendered.contents !== contents)
		throw jobsError('operation-conflict', 'Job service unit bytes do not match the exact fixed renderer grammar.')
	return { ...parsed, unitName: expectedUnitName }
}

function renderAdmittedJobServiceUnit(parsed: JobServiceUnitInput, unitName: SystemdUnitName): RenderedJobServiceUnit {
	const contents = [
		'[Unit]',
		`Description=Trowel job ${parsed.jobId}`,
		'',
		'[X-Trowel]',
		...jobUnitMetadata(unitName, parsed),
		'',
		'[Service]',
		'Type=exec',
		'Restart=no',
		'KillMode=control-group',
		'TimeoutStopSec=3s',
		'StandardInput=null',
		'StandardOutput=journal',
		'StandardError=journal',
		'UMask=0077',
		`ExecCondition=${jobUnitCommand(parsed, 'admit')}`,
		`ExecStart=${jobUnitCommand(parsed, 'run')}`,
		`ExecStop=${jobUnitCommand(parsed, 'qualify-shutdown')}`,
		`ExecStopPost=${jobUnitCommand(parsed, 'finish')}`,
		'',
	].join('\n')
	if (Buffer.byteLength(contents, 'utf8') > maximumRenderedJobUnitBytes)
		throw jobsError('invalid-definition', 'Rendered job service unit exceeds the bounded output size.')
	return { unitName, contents }
}

export function renderJobServiceUnit(value: unknown): RenderedJobServiceUnit {
	const parsed = compiledJobServiceUnitInputPipe(value)
	if (parsed instanceof PipeError)
		throw jobsError(
			'invalid-definition',
			`Invalid job service unit input: ${parsed.messages.map((entry) => `${entry.path}: ${entry.message ?? JSON.stringify(entry)}`).join('; ')}`,
		)
	return renderAdmittedJobServiceUnit(parsed, jobSystemdUnitName(parsed.jobId))
}

if (import.meta.vitest) {
	const { describe, expect, test } = import.meta.vitest
	const { createHash } = await import('node:crypto')
	const { chmod, link, lstat, mkdir, mkdtemp, open, readFile, rm, rename, writeFile } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')
	const { join } = await import('node:path')

	describe('partial definition publication errors', () => {
		test('retains the post-link cause and synthetic cleanup error without losing owned artifact details', async () => {
			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-partial-spec-'))
			const stageFile = join(root, '.stage.json')
			const specFile = join(root, 'spec.json')
			const bytes = Buffer.from('{"claim":"owned"}')
			const primaryError = new Error('post-link readback failure')
			const cleanupError = new Error('synthetic cleanup failure')
			const sha256 = createHash('sha256').update(bytes).digest('hex')
			try {
				await chmod(root, 0o700)
				await writeFile(stageFile, bytes, { mode: 0o600 })
				await chmod(stageFile, 0o600)
				await link(stageFile, specFile)
				const stageBefore = await lstat(stageFile)
				const finalBefore = await lstat(specFile)
				const partial: PartialDefinitionPublication = {
					result: 'definition-spec-publication-partial',
					specFile,
					requestId: '57000000-0000-4000-8000-000000000001',
					claimId: '57000000-0000-4000-8000-000000000002',
					sha256,
					stageFile,
					stageMayExist: true,
					finalMayExist: true,
				}
				const error = partialDefinitionPublicationError(primaryError, partial, [cleanupError])
				const serialized = JSON.parse(error.message.slice(error.message.indexOf('{'))) as PartialDefinitionPublication
				const cause = error.cause

				expect(error.code).toBe('operation-conflict')
				expect(serialized).toEqual(partial)
				expect(cause).toBeInstanceOf(AggregateError)
				expect((cause as AggregateError).cause).toBe(primaryError)
				expect((cause as AggregateError).errors).toEqual([primaryError, cleanupError])
				expect(shouldRemoveStageAfterPublicationFailure(true, true)).toBe(false)
				expect(shouldRemoveStageAfterPublicationFailure(false, true)).toBe(true)
				expect(await readFile(stageFile)).toEqual(bytes)
				expect(await readFile(specFile)).toEqual(bytes)
				const [stageAfter, finalAfter] = await Promise.all([lstat(stageFile), lstat(specFile)])
				expect({ device: stageAfter.dev, inode: stageAfter.ino, mode: stageAfter.mode & 0o7777, links: stageAfter.nlink }).toEqual({
					device: stageBefore.dev,
					inode: stageBefore.ino,
					mode: 0o600,
					links: 2,
				})
				expect({ device: finalAfter.dev, inode: finalAfter.ino, mode: finalAfter.mode & 0o7777, links: finalAfter.nlink }).toEqual({
					device: finalBefore.dev,
					inode: finalBefore.ino,
					mode: 0o600,
					links: 2,
				})
				expect(
					createHash('sha256')
						.update(await readFile(specFile))
						.digest('hex'),
				).toBe(sha256)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})
	})

	describe('final service unit physical observation', () => {
		test('refuses a same-byte inode replacement after the prior unit observation without changing it', async () => {
			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-final-unit-read-'))
			const privateRoot = join(root, 'units')
			const unitFile = join(privateRoot, 'worker.service')
			const expected: JobServiceUnitInput = {
				storeId: '10000000-0000-4000-8000-000000000001',
				stateFile: '/state/jobs.json',
				jobId: '10000000-0000-4000-8000-000000000002',
				privateSpecPath: '/state/spec.json',
				specDigest: 'a'.repeat(64),
				runtime: { nodeExecutable: '/runtime/node', tsxLoader: '/runtime/loader.mjs', internalMain: '/src/main.ts' },
			}
			const unitName = 'trowel-job-10000000-0000-4000-8000-000000000002.service' as SystemdUnitName
			const rendered = renderAdmittedJobServiceUnit(expected, unitName)
			const bytes = unitBytes(rendered.contents)
			try {
				await chmod(root, 0o700)
				await mkdir(privateRoot, { mode: 0o700 })
				await writeFile(unitFile, bytes, { mode: 0o600 })
				await chmod(unitFile, 0o600)
				const roots = await checkDirectories(privateRoot)
				const initial = await readExistingUnit(unitFile, roots, bytes, expected, unitName)
				expect(initial).not.toBeNull()
				const replacement = join(privateRoot, '.replacement')
				await writeFile(replacement, bytes, { mode: 0o600 })
				await chmod(replacement, 0o600)
				await rename(replacement, unitFile)
				const finalInfo = await lstat(unitFile)
				const receipt: CreateServiceUnitReceipt = {
					result: 'service-unit-published',
					unitName,
					unitFile,
					stateFile: expected.stateFile,
					storeId: expected.storeId,
					jobId: expected.jobId,
					requestId: '10000000-0000-4000-8000-000000000003',
					claimId: '10000000-0000-4000-8000-000000000004',
					payloadDigest: 'b'.repeat(64),
					specFile: expected.privateSpecPath,
					specDigest: expected.specDigest,
					runtime: expected.runtime,
					sha256: createHash('sha256').update(bytes).digest('hex'),
					device: initial!.identity.device,
					inode: initial!.identity.inode,
					replayed: false,
				}
				await expect(
					readFinalUnitObservation(unitFile, roots, bytes, expected, unitName, receipt, initial!.identity),
				).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(finalInfo.ino).not.toBe(initial!.identity.inode)
				expect(await readFile(unitFile)).toEqual(bytes)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})
	})

	describe('definition publication filesystem checks', () => {
		test('uses bounded descriptor reads and refuses changed-size artifacts', async () => {
			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-bounded-read-'))
			const file = join(root, 'artifact.json')
			const expected = Buffer.from('{"exact":true}')
			let handle: FileHandle | undefined
			let info
			try {
				await chmod(root, 0o700)
				await writeFile(file, expected, { mode: 0o600 })
				await chmod(file, 0o600)
				handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW)
				info = await handle.stat()
				expect(await readExactDescriptor(handle, expected, { device: info.dev, inode: info.ino }, 1)).toEqual(expected)
				await handle.close()
				handle = undefined

				await writeFile(file, Buffer.concat([expected, Buffer.from('x')]))
				handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW)
				info = await handle.stat()
				await expect(readExactDescriptor(handle, expected, { device: info.dev, inode: info.ino }, 1)).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				await handle.close()
				handle = undefined

				await writeFile(file, expected.subarray(0, expected.length - 1))
				handle = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW)
				info = await handle.stat()
				await expect(readExactDescriptor(handle, expected, { device: info.dev, inode: info.ino }, 1)).rejects.toMatchObject({
					code: 'operation-conflict',
				})
			} finally {
				await handle?.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('preserves a large sparse mismatched artifact during safe cleanup', async () => {
			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-bounded-cleanup-'))
			const privateRoot = join(root, 'private')
			const file = join(privateRoot, 'artifact.json')
			const expected = Buffer.from('{"exact":true}')
			let handle: FileHandle | undefined
			let reader: FileHandle | undefined
			try {
				await chmod(root, 0o700)
				await mkdir(privateRoot, { mode: 0o700 })
				handle = await open(file, 'wx', 0o600)
				await handle.truncate(1024 * 1024 * 1024)
				await handle.close()
				handle = undefined
				const info = await lstat(file)
				reader = await open(file, constants.O_RDONLY | constants.O_NOFOLLOW)
				await expect(readExactDescriptor(reader, expected, { device: info.dev, inode: info.ino }, 1)).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				await reader.close()
				reader = undefined
				const roots = await checkDirectories(privateRoot)
				await removeOwnedPublishedFile(file, { device: info.dev, inode: info.ino }, roots, expected)
				expect(await lstat(file).then((current) => current.size)).toBe(1024 * 1024 * 1024)
			} finally {
				await reader?.close()
				await handle?.close()
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects group/world-writable nonsticky ancestors and rechecks admitted modes', async () => {
			for (const mode of [0o770, 0o777]) {
				const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-unsafe-ancestor-'))
				const parent = join(root, 'parent')
				const privateRoot = join(parent, 'private')
				try {
					await chmod(root, 0o700)
					await mkdir(parent, { mode: 0o700 })
					await mkdir(privateRoot, { mode: 0o700 })
					await chmod(parent, mode)
					await expect(checkDirectories(privateRoot)).rejects.toMatchObject({ code: 'permission-denied' })
				} finally {
					await rm(root, { recursive: true, force: true })
				}
			}

			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-rechecked-ancestor-'))
			const parent = join(root, 'parent')
			const privateRoot = join(parent, 'private')
			try {
				await chmod(root, 0o700)
				await mkdir(parent, { mode: 0o700 })
				await mkdir(privateRoot, { mode: 0o700 })
				const identities = await checkDirectories(privateRoot)
				await chmod(parent, 0o770)
				await expect(recheckDirectories(identities)).rejects.toMatchObject({ code: 'permission-denied' })
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('admits a sticky shared ancestor owned by the current user', async () => {
			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-sticky-ancestor-'))
			const shared = join(root, 'shared')
			const privateRoot = join(shared, 'private')
			try {
				await chmod(root, 0o700)
				await mkdir(shared, { mode: 0o1700 })
				await chmod(shared, 0o1770)
				await mkdir(privateRoot, { mode: 0o700 })
				const identities = await checkDirectories(privateRoot)
				const ancestors = privateRoot
					.split('/')
					.filter(Boolean)
					.map((_, index, parts) => `/${parts.slice(0, index + 1).join('/')}`)
				expect(identities.map((identity) => identity.path)).toEqual(ancestors)
				expect(identities.find((identity) => identity.path === shared)).toMatchObject({
					uid: currentUid(),
					mode: 0o1770,
				})
				expect(identities.at(-1)).toMatchObject({ path: privateRoot, uid: currentUid(), mode: 0o700 })
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('classifies a deterministic existing-path collision without adopting or changing it', async () => {
			const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-collision-'))
			const file = join(root, 'artifact.json')
			const bytes = Buffer.from('{"foreign":true}')
			try {
				await chmod(root, 0o700)
				await writeFile(file, bytes, { mode: 0o600 })
				await chmod(file, 0o600)
				await expect(refuseCompetingArtifact(file)).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await readFile(file)).toEqual(bytes)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})
	})

	describe('definition specification admission', () => {
		test('validates JSON shape, exact versions, and existing job schema fields', () => {
			const spec = {
				version: jobsDefinitionVersion,
				storeId: '10000000-0000-4000-8000-000000000001',
				stateFile: '/state/jobs.json',
				jobId: '10000000-0000-4000-8000-000000000002',
				namespace: 'default',
				requestId: '10000000-0000-4000-8000-000000000003',
				claim: {
					result: 'create-effect-claim',
					requestId: '10000000-0000-4000-8000-000000000003',
					claimId: '10000000-0000-4000-8000-000000000004',
					payloadDigest: 'a'.repeat(64),
					phase: 'claimed',
				},
				initialDefinitionVersion: 1,
				initialGeneration: 0,
				definition: {
					name: 'worker',
					command: 'true',
					cwd: '/literal/../work',
					env: { A: 'value' },
					secretFiles: ['/private/secret.env'],
				},
			}
			expect(parseSpec(spec)).toEqual(spec)
			for (const invalid of [
				{ ...spec, extra: true },
				{ ...spec, version: 2 },
				{ ...spec, jobId: 'bad' },
				{ ...spec, initialDefinitionVersion: 2 },
				{ ...spec, initialGeneration: 1 },
				{ ...spec, claim: { ...spec.claim, phase: 'published' } },
				{ ...spec, definition: { ...spec.definition, command: '  ' } },
			])
				expect(() => parseSpec(invalid)).toThrowError()
		})
	})

	describe('deterministic job service unit rendering', () => {
		const jobId = '10000000-0000-4000-8000-000000000002'
		const input: JobServiceUnitInput = {
			storeId: '10000000-0000-4000-8000-000000000001',
			stateFile: '/state/literal/../jobs state$%\\	.json',
			jobId,
			privateSpecPath: '/state/private/job"spec\\file%$;@λ	.json',
			specDigest: 'a'.repeat(64),
			runtime: {
				nodeExecutable: '/runtime dir/node$% λ',
				tsxLoader: '/runtime/tsx loader.mjs',
				internalMain: '/src/trowel/jobs/main.ts',
			},
		}

		test('renders deterministic exact service identity, policy, runner grammar, and literal binding readback', () => {
			const rendered = renderJobServiceUnit(input)
			expect(rendered.unitName).toBe(`trowel-job-${jobId}.service`)
			expect(rendered.contents).toContain(
				'Type=exec\nRestart=no\nKillMode=control-group\nTimeoutStopSec=3s\nStandardInput=null\nStandardOutput=journal\nStandardError=journal\nUMask=0077\n',
			)
			expect(rendered.contents).toContain(
				String.raw`ExecStart=:"/runtime dir/node$%% λ" "--import" "/runtime/tsx loader.mjs" "/src/trowel/jobs/main.ts" "job" "run" "--store-id" "10000000-0000-4000-8000-000000000001" "--state-file"`,
			)
			expect(rendered.contents).toContain(String.raw`"--spec-file" "/state/private/job\"spec\\file%%$;@λ	.json" "--spec-sha256"`)
			expect(rendered.contents).toContain('ExecCondition=')
			expect(rendered.contents).toContain('"job" "admit"')
			expect(rendered.contents).toContain('"job" "qualify-shutdown"')
			expect(rendered.contents).toContain('"job" "finish"')
			expect(rendered.contents).not.toContain('command=')
			expect(rendered.contents).not.toContain('StandardOutput=file:')
			expect(renderJobServiceUnit(input)).toEqual(rendered)
			expect(readJobServiceUnitBinding(rendered.contents)).toEqual({ ...input, unitName: rendered.unitName })
		})

		test('uses the no-environment-expansion prefix to preserve literal dollars in every argv', () => {
			const literalHome = '${HOME}'
			const literalInput: JobServiceUnitInput = {
				...input,
				stateFile: '/state/${HOME}/$STATE/$$state%.json',
				privateSpecPath: '/private/${HOME}/$SPEC/$$spec% file.json',
				runtime: {
					nodeExecutable: '/runtime/${HOME}/node$$-$ENV% λ',
					tsxLoader: '/runtime/${HOME}/loader$$-$ENV% .mjs',
					internalMain: '/src/${HOME}/main$$-$ENV%.ts',
				},
			}
			const rendered = renderJobServiceUnit(literalInput)
			const sharedCommand = String.raw`:"/runtime/${literalHome}/node$$-$ENV%% λ" "--import" "/runtime/${literalHome}/loader$$-$ENV%% .mjs" "/src/${literalHome}/main$$-$ENV%%.ts" "job"`
			const storeArguments = String.raw`"--store-id" "10000000-0000-4000-8000-000000000001" "--state-file" "/state/${literalHome}/$STATE/$$state%%.json" "--job-id" "${jobId}" "--spec-file" "/private/${literalHome}/$SPEC/$$spec%% file.json" "--spec-sha256" "${'a'.repeat(64)}"`
			for (const [setting, action] of [
				['ExecCondition', 'admit'],
				['ExecStart', 'run'],
				['ExecStop', 'qualify-shutdown'],
				['ExecStopPost', 'finish'],
			] as const) {
				const row = rendered.contents.split('\n').find((line) => line.startsWith(`${setting}=`))
				expect(row).toBe(`${setting}=${sharedCommand} "${action}" ${storeArguments}`)
			}
			expect(rendered.contents).not.toContain('node$$$$-$ENV')
			expect(readJobServiceUnitBinding(rendered.contents)).toEqual({ ...literalInput, unitName: rendered.unitName })
			const missingPrefix = rendered.contents.replaceAll(/^(Exec(?:Condition|Start|Stop|StopPost)=):/gm, '$1')
			expect(() => readJobServiceUnitBinding(missingPrefix)).toThrowError(expect.objectContaining({ code: 'operation-conflict' }))
			const doubleEscapedDollars = rendered.contents
				.split('\n')
				.map((line) => (line.startsWith('ExecCondition=') ? line.replace('node$$-', () => 'node$$$$-') : line))
				.join('\n')
			expect(doubleEscapedDollars).not.toBe(rendered.contents)
			expect(() => readJobServiceUnitBinding(doubleEscapedDollars)).toThrowError(
				expect.objectContaining({ code: 'operation-conflict' }),
			)
		})

		test('rejects first executable characters rejected by systemd and binds literal command dollars', () => {
			for (const nodeExecutable of [
				'/runtime/node	bad',
				"/runtime/node'bad",
				'/runtime/node"bad',
				'/runtime/node\\bad',
				`/runtime/node${String.fromCharCode(0x7f)}bad`,
			])
				expect(
					() => renderJobServiceUnit({ ...input, runtime: { ...input.runtime, nodeExecutable } }),
					nodeExecutable,
				).toThrowError()

			const rendered = renderJobServiceUnit(input)
			for (const action of ['admit', 'run', 'qualify-shutdown', 'finish']) {
				const row = rendered.contents.split('\n').find((line) => line.includes(`"job" "${action}"`))
				expect(row).toContain(String.raw`=:"/runtime dir/node$%% λ"`)
				expect(row).toContain(String.raw`"/state/literal/../jobs state$%%\\	.json"`)
			}
			const forged = rendered.contents.replace('NodeExecutable="/runtime dir/node$% λ"', 'NodeExecutable="/runtime/node\\bad"')
			expect(() => readJobServiceUnitBinding(forged)).toThrowError(expect.objectContaining({ code: 'operation-conflict' }))
		})

		test('rejects malformed input, unknown fields, control-line injection, invalid identities, and oversize literal paths', () => {
			for (const [index, candidate] of [
				{ ...input, extra: 'ignored?' },
				{ ...input, storeId: 'bad' },
				{ ...input, jobId: '10000000-0000-1000-8000-000000000002' },
				{ ...input, stateFile: '/state/line\ninjection' },
				{ ...input, privateSpecPath: '/state/carriage\rreturn' },
				{ ...input, stateFile: `/state/${'x'.repeat(maximumWorkingDirectoryLength + 1)}` },
				{ ...input, specDigest: 'A'.repeat(64) },
				{ ...input, runtime: { ...input.runtime, unexpected: true } },
				{ ...input, runtime: { ...input.runtime, internalMain: '/main\u2028injected' } },
			].entries())
				expect(() => renderJobServiceUnit(candidate), `candidate ${index}`).toThrowError()
		})

		test('keeps maximum-size absolute input paths admissible within the independent output bound', () => {
			const maximumPath = `/${'x'.repeat(maximumWorkingDirectoryLength - 1)}`
			const maximumPaths: JobServiceUnitInput = {
				...input,
				stateFile: maximumPath,
				privateSpecPath: maximumPath,
				runtime: { nodeExecutable: maximumPath, tsxLoader: maximumPath, internalMain: maximumPath },
			}
			const rendered = renderJobServiceUnit(maximumPaths)
			expect(rendered.contents.length).toBeGreaterThan(maximumWorkingDirectoryLength)
			expect(Buffer.byteLength(rendered.contents, 'utf8')).toBeLessThanOrEqual(128 * 1024)
			expect(readJobServiceUnitBinding(rendered.contents)).toEqual({ ...maximumPaths, unitName: rendered.unitName })
		})

		test('rejects binding changes, duplicate or unknown binding rows, extra argv, and added service policy', () => {
			const contents = renderJobServiceUnit(input).contents
			for (const altered of [
				contents.replace('StoreId="10000000-0000-4000-8000-000000000001"', 'StoreId="10000000-0000-4000-8000-000000000009"'),
				contents.replace('[Service]', 'Extra=true\n[Service]'),
				contents.replace('SpecDigest=', 'StoreId="10000000-0000-4000-8000-000000000001"\nSpecDigest='),
				contents.replace('"run" "--store-id"', '"run" "--extra" "1" "--store-id"'),
				contents.replace('UMask=0077', 'UMask=0022'),
			])
				expect(() => readJobServiceUnitBinding(altered)).toThrowError(expect.objectContaining({ code: 'operation-conflict' }))
		})
	})
}
