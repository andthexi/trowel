import { createHash, randomUUID } from 'node:crypto'
import { constants, type Stats } from 'node:fs'
import { lstat, open, realpath } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'

import { admitPublishedCreateUnit, type LoadedCreateUnitObservation } from './coordination.ts'
import { jobsError } from './errors.ts'
import {
	validateCreatePublicationInput,
	validateCreateReloadResponse,
	validateCreateDispatchReservation,
	validateCreateDispatchBinding,
	type CreateEffectClaim,
	type CreateReload,
	validateStopCommandInput,
	validateOwnedStopSpec,
	validateStopCommandResponse,
	readStopCommandControl,
	type StopCommandControl,
	type StopPhysicalBinding,
	type JobOperationRecord,
} from './models.ts'
import { openJobsRepository, type JobsRepository } from './repository.ts'
import {
	createOperationArgv,
	observeDispatchManagers,
	readOperationSystemdUnit,
	type CreateOperationExecutor,
	type SystemdManagerExecutor,
	type SystemdUnitReadback,
	type SystemdShowExecutor,
	readJobSystemdUnit,
	stopCommandArgv,
	type StopCommandExecutor,
} from './systemd.ts'
import { publishJournaledCreateArtifacts, verifyPublishedCreateServiceUnit, readJobServiceUnitBinding } from './units.ts'

function stopFileIdentity(info: Stats) {
	return {
		device: info.dev,
		inode: info.ino,
		mode: info.mode,
		uid: info.uid,
		size: info.size,
		links: info.nlink,
		mtime: info.mtimeMs,
		ctime: info.ctimeMs,
	}
}

async function readStopPhysicalFile(path: string, maximum: number) {
	const uid = process.getuid?.()
	if (uid === undefined) throw jobsError('permission-denied', 'Stop requires an actual OS-user identity.')
	const parents: { path: string; identity: { device: number; inode: number; mode: number; uid: number } }[] = []
	let current = ''
	for (const component of dirname(path).split('/').filter(Boolean)) {
		current += `/${component}`
		const info = await lstat(current)
		const root = current === dirname(path)
		if (
			!info.isDirectory() ||
			info.isSymbolicLink() ||
			(await realpath(current)) !== current ||
			(root && (info.uid !== uid || (info.mode & 0o077) !== 0 || (info.mode & 0o700) !== 0o700)) ||
			(!root && (info.mode & 0o022) !== 0 && ((info.mode & 0o1000) === 0 || (info.uid !== 0 && info.uid !== uid)))
		)
			throw jobsError('permission-denied', 'Stop artifact ancestors must be literal safe physical directories.')
		parents.push({ path: current, identity: { device: info.dev, inode: info.ino, mode: info.mode, uid: info.uid } })
	}
	const initial = await lstat(path)
	if (
		!initial.isFile() ||
		initial.isSymbolicLink() ||
		initial.uid !== uid ||
		initial.nlink !== 1 ||
		(initial.mode & 0o7777) !== 0o600 ||
		initial.size < 1 ||
		initial.size > maximum ||
		(await realpath(path)) !== path
	)
		throw jobsError('permission-denied', 'Stop artifact must be a bounded private owned regular single-link file.')
	const identity = stopFileIdentity(initial)
	const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
	let bytes: Buffer
	try {
		if (!isDeepStrictEqual(stopFileIdentity(await handle.stat()), identity))
			throw jobsError('operation-conflict', 'Stop artifact changed while opening its physical descriptor.')
		bytes = Buffer.alloc(initial.size)
		let offset = 0
		while (offset < bytes.length) {
			const read = await handle.read(bytes, offset, bytes.length - offset, offset)
			if (read.bytesRead === 0) throw jobsError('operation-conflict', 'Stop artifact shrank during bounded descriptor read.')
			offset += read.bytesRead
		}
		if (
			(await handle.read(Buffer.alloc(1), 0, 1, bytes.length)).bytesRead !== 0 ||
			!isDeepStrictEqual(stopFileIdentity(await handle.stat()), identity)
		)
			throw jobsError('operation-conflict', 'Stop artifact bytes or identity changed during descriptor read.')
	} finally {
		await handle.close()
	}
	if (!isDeepStrictEqual(stopFileIdentity(await lstat(path)), identity) || (await realpath(path)) !== path)
		throw jobsError('operation-conflict', 'Stop artifact path changed during physical readback.')
	for (const parent of parents) {
		const info = await lstat(parent.path)
		if (
			!isDeepStrictEqual({ device: info.dev, inode: info.ino, mode: info.mode, uid: info.uid }, parent.identity) ||
			!info.isDirectory() ||
			info.isSymbolicLink() ||
			(await realpath(parent.path)) !== parent.path
		)
			throw jobsError('operation-conflict', 'Stop artifact ancestor changed during physical readback.')
	}
	return { bytes, digest: createHash('sha256').update(bytes).digest('hex'), device: identity.device, inode: identity.inode }
}

async function readOwnedStopBinding(
	repository: JobsRepository,
	input: ReturnType<typeof validateStopCommandInput>,
): Promise<StopPhysicalBinding> {
	const current = await repository.readPendingStop(input.operation)
	const unit = await readStopPhysicalFile(input.unitFile, 128 * 1024)
	if (!Buffer.from(unit.bytes.toString('utf8'), 'utf8').equals(unit.bytes))
		throw jobsError('operation-conflict', 'Stop unit must contain exact UTF-8 renderer bytes.')
	const binding = readJobServiceUnitBinding(unit.bytes.toString('utf8'))
	if (
		binding.jobId !== current.job.id ||
		binding.storeId !== repository.identity.storeId ||
		binding.stateFile !== repository.identity.stateFile ||
		input.unitFile !== join(dirname(input.unitFile), binding.unitName) ||
		!isDeepStrictEqual(binding.runtime, input.runtime)
	)
		throw jobsError('operation-conflict', 'Stop unit must bind the exact current store, job, mapped unit and pinned runtime.')
	const spec = await readStopPhysicalFile(binding.privateSpecPath, 16 * 1024 * 1024)
	const value = JSON.parse(spec.bytes.toString('utf8')) as unknown
	if (!Buffer.from(JSON.stringify(value), 'utf8').equals(spec.bytes))
		throw jobsError('operation-conflict', 'Stop specification must retain exact immutable JSON bytes.')
	const definition = validateOwnedStopSpec(value)
	if (
		spec.digest !== binding.specDigest ||
		binding.privateSpecPath !== join(dirname(binding.privateSpecPath), `create-${current.job.id}-${definition.requestId}.json`)
	)
		throw jobsError('operation-conflict', 'Stop physical specification must retain its exact digest and mapped Create path.')
	const physical = {
		unitFile: input.unitFile,
		specFile: binding.privateSpecPath,
		unitDigest: unit.digest,
		specDigest: spec.digest,
		unitDevice: unit.device,
		unitInode: unit.inode,
		specDevice: spec.device,
		specInode: spec.inode,
	}
	await repository.readOwnedStopDefinition(input.operation, definition, physical, input.runtime)
	return physical
}

export type StopCommandExecutors = Readonly<{ stop: StopCommandExecutor; show: SystemdShowExecutor; managers: SystemdManagerExecutor }>
export type StopCommandResult = Readonly<{ status: 'held'; operation: JobOperationRecord }>
export async function dispatchReservedStop(
	repository: JobsRepository,
	input: unknown,
	executors: StopCommandExecutors,
): Promise<StopCommandResult> {
	const supplied = validateStopCommandInput(input)
	if (
		!executors ||
		typeof executors.stop !== 'function' ||
		typeof executors.show !== 'function' ||
		typeof executors.managers !== 'function'
	)
		throw jobsError('operation-conflict', 'Stop requires explicitly injected fixed command, manager and USER readback executors.')
	const { stop, show, managers } = executors
	const current = await repository.readPendingStop(supplied.operation)
	if (readStopCommandControl(current.operation.outcome)) return { status: 'held', operation: current.operation }
	const physical = await readOwnedStopBinding(repository, supplied)
	if (!(await observeDispatchManagers(managers))) return { status: 'held', operation: current.operation }
	const observed = await readJobSystemdUnit(current.job.id, show)
	if (observed.kind !== 'observed' || observed.loadState !== 'loaded' || observed.fragmentPath !== supplied.unitFile)
		throw jobsError('operation-conflict', 'Stop USER readback must identify the exact mapped loaded physical fragment.')
	if (!isDeepStrictEqual(await readOwnedStopBinding(repository, supplied), physical))
		throw jobsError('operation-conflict', 'Stop physical ownership changed during USER readback.')
	const intent = await repository.beginStopCommand(supplied.operation, physical)
	if (!intent.dispatched) return { status: 'held', operation: await repository.getOperation(supplied.operation.requestId) }
	if (!isDeepStrictEqual(await readOwnedStopBinding(repository, supplied), physical))
		throw jobsError('operation-conflict', 'Stop physical ownership changed after one-use command intent.')
	await repository.readPendingStop(supplied.operation)
	let outcome: StopCommandControl
	try {
		outcome = {
			...intent.control,
			status: 'responded',
			response: validateStopCommandResponse(await stop(stopCommandArgv(current.job.id))),
		}
	} catch {
		outcome = { ...intent.control, status: 'unknown' }
	}
	await repository.recordStopCommand(supplied.operation, intent.control, outcome)
	return { status: 'held', operation: await repository.getOperation(supplied.operation.requestId) }
}

export type CreateReloadExecutor = (argv: readonly ['systemctl', '--user', 'daemon-reload']) => Promise<unknown>
export type CreateReloadExecutors = Readonly<{ reload: CreateReloadExecutor; show: SystemdShowExecutor }>
export type CreateReloadResult = Readonly<{
	status: 'held' | 'reloaded'
	claim: CreateEffectClaim
	observation?: LoadedCreateUnitObservation
}>

export type CreateDispatchExecutors = Readonly<{
	launch: CreateOperationExecutor
	managers: SystemdManagerExecutor
	show: SystemdShowExecutor
}>
export type CreateDispatchResult = Readonly<{ status: 'held'; claim: CreateEffectClaim; unit?: SystemdUnitReadback }>
export async function dispatchPreparedCreate(
	repository: JobsRepository,
	input: unknown,
	executors: CreateDispatchExecutors,
): Promise<CreateDispatchResult> {
	process.umask(0o077)
	const supplied = validateCreateDispatchReservation(input)
	if (
		!executors ||
		typeof executors.launch !== 'function' ||
		typeof executors.managers !== 'function' ||
		typeof executors.show !== 'function'
	)
		throw jobsError('operation-conflict', 'Create dispatch requires explicit launch, manager and show executors.')
	const { launch, managers, show } = executors
	const argv = createOperationArgv(supplied.binding)
	const current = { claim: await repository.readPreparedCreateDispatch(supplied) }
	const { binding } = supplied
	if (current.claim.workerDispatch) {
		const replay = await repository.reserveCreateDispatch(supplied)
		let unit: SystemdUnitReadback | undefined
		try {
			unit = await readOperationSystemdUnit(binding.requestId, show)
		} catch {
			return { status: 'held', claim: replay.claim }
		}
		return { status: 'held', claim: replay.claim, ...(unit ? { unit } : {}) }
	}
	if (!(await observeDispatchManagers(managers))) return { status: 'held', claim: current.claim }
	let unit: SystemdUnitReadback
	try {
		unit = await readOperationSystemdUnit(binding.requestId, show)
	} catch {
		return { status: 'held', claim: current.claim }
	}
	if (
		unit.kind !== 'not-found' ||
		unit.activeState !== 'inactive' ||
		unit.subState !== 'dead' ||
		unit.fragmentPath !== '' ||
		unit.controlGroup !== '' ||
		unit.invocationId !== ''
	)
		return { status: 'held', claim: current.claim, unit }
	const spec = current.claim.journal?.spec.receipt
	const service = current.claim.journal?.unit?.receipt
	if (!spec || !service) throw jobsError('operation-conflict', 'Create dispatch requires prepared publication receipts.')
	try {
		await publishJournaledCreateArtifacts(repository, {
			requestId: binding.requestId,
			claimId: binding.claimId,
			privateSpecRoot: binding.privateSpecRoot,
			privateUnitRoot: binding.privateUnitRoot,
			runtime: binding.runtime,
		})
	} catch (error) {
		const latest = await repository.readPreparedCreateDispatch(supplied)
		if (latest.workerDispatch) return { status: 'held', claim: latest, unit }
		throw error
	}
	const reserved = await repository.reserveCreateDispatch(supplied)
	if (!reserved.dispatched) return { status: 'held', claim: reserved.claim, unit }
	let status: 'enqueued' | 'failed' | 'unknown'
	try {
		const response = validateCreateReloadResponse(await launch(argv))
		status = response.exitCode === 0 ? 'enqueued' : 'failed'
	} catch {
		status = 'unknown'
	}
	await repository.recordCreateDispatchLaunch(binding, status)
	const terminal = await repository.readFinalizedCreateAuthority(binding)
	return {
		status: 'held',
		claim: terminal
			? terminal.receipt.claim
			: (await repository.readExistingCreateEffectClaim(binding.requestId, binding.claimId)).claim,
	}
}

export async function runCreateOperationWorker(
	input: unknown,
	executors: CreateReloadExecutors & Readonly<{ managers: SystemdManagerExecutor }>,
): Promise<CreateReloadResult> {
	process.umask(0o077)
	const binding = validateCreateDispatchBinding(input)
	if (
		!executors ||
		typeof executors.reload !== 'function' ||
		typeof executors.show !== 'function' ||
		typeof executors.managers !== 'function'
	)
		throw jobsError('operation-conflict', 'Create worker requires explicit reload, manager and show executors.')
	const { reload, show, managers } = executors
	const repository = await openJobsRepository({ stateFile: binding.stateFile })
	try {
		const current = await repository.readExistingCreateEffectClaim(binding.requestId, binding.claimId)
		if (!isDeepStrictEqual(current.claim.workerDispatch?.binding, binding))
			throw jobsError('operation-conflict', 'Worker lacks its bound durable launch.')
		if (current.claim.workerDispatch!.worker !== 'unclaimed' || !(await observeDispatchManagers(managers)))
			return { status: 'held', claim: current.claim }
		const admitted = await repository.claimCreateWorker(binding)
		if (!admitted.claimed) return { status: 'held', claim: admitted.claim }
		const prepared = admitted.claim.workerDispatch!.binding
		let result: CreateReloadResult
		try {
			result = await reloadJournaledCreate(
				repository,
				{
					requestId: prepared.requestId,
					claimId: prepared.claimId,
					privateSpecRoot: prepared.privateSpecRoot,
					privateUnitRoot: prepared.privateUnitRoot,
					runtime: prepared.runtime,
				},
				{ reload, show },
			)
		} catch {
			return { status: 'held', claim: await repository.recordCreateWorkerStage(binding, 'held') }
		}
		return { ...result, claim: await repository.recordCreateWorkerStage(binding, result.status) }
	} finally {
		await repository.close()
	}
}

export type CreateFinalizationExecutors = CreateReloadExecutors &
	Readonly<{ managers: SystemdManagerExecutor; configuration: import('./systemd.ts').SystemdConfigurationExecutor }>
export type CreateFinalizationResult = Readonly<
	| { status: 'held'; operation: JobOperationRecord }
	| { status: 'finalized'; operation: JobOperationRecord; receipt: import('./models.ts').FinalizedCreateReceipt; replayed: boolean }
>
export async function runFinalizingCreateOperationWorker(
	input: unknown,
	executors: CreateFinalizationExecutors,
): Promise<CreateFinalizationResult> {
	process.umask(0o077)
	const binding = validateCreateDispatchBinding(input)
	const repository = await openJobsRepository({ stateFile: binding.stateFile })
	try {
		return await repository.finalizeCreateEffect(binding, executors)
	} finally {
		await repository.close()
	}
}

function sameReloadClaim(left: CreateEffectClaim, right: CreateEffectClaim): boolean {
	if (!left.workerDispatch || !right.workerDispatch) return isDeepStrictEqual(left, right)
	return isDeepStrictEqual({ ...left, workerDispatch: { ...left.workerDispatch, launch: right.workerDispatch.launch } }, right)
}

export async function reloadJournaledCreate(
	repository: JobsRepository,
	input: unknown,
	executors: CreateReloadExecutors,
): Promise<CreateReloadResult> {
	const supplied = validateCreatePublicationInput(input)
	if (!executors || typeof executors.reload !== 'function' || typeof executors.show !== 'function')
		throw jobsError('operation-conflict', 'Create reload and USER show executors must be explicitly injected.')
	const reload = executors.reload
	const show = executors.show
	const { requestId, claimId, runtime } = supplied
	const receipts = await publishJournaledCreateArtifacts(repository, supplied)
	let { claim } = await repository.readExistingCreateEffectClaim(requestId, claimId)
	if (claim.phase === 'published') {
		const begun = await repository.beginCreateReload({ requestId, claimId, expectedClaim: claim, attemptId: randomUUID() })
		claim = begun.claim
		if (begun.dispatched) {
			await verifyPublishedCreateServiceUnit(repository, requestId, claimId, receipts.specReceipt, receipts.unitReceipt, runtime)
			const current = await repository.readExistingCreateEffectClaim(requestId, claimId)
			if (!sameReloadClaim(current.claim, claim))
				throw jobsError('stale-operation', 'Create reload claim changed before external dispatch.')
			let metadata: CreateReload
			try {
				const response = validateCreateReloadResponse(
					await reload(Object.freeze(['systemctl', '--user', 'daemon-reload'] as const)),
				)
				metadata = { attemptId: claim.reload!.attemptId, status: response.exitCode === 0 ? 'succeeded' : 'failed', response }
			} catch {
				metadata = { attemptId: claim.reload!.attemptId, status: 'unknown' }
			}
			claim = (
				await repository.recordCreateReload({ requestId, claimId, expectedClaim: claim, nextClaim: { ...claim, reload: metadata } })
			).claim
		}
	}
	if (!claim.reload || (claim.phase !== 'reloading' && claim.phase !== 'reloaded'))
		throw jobsError('operation-conflict', 'Create reload phase lacks single-attempt protocol metadata.')
	let observation: LoadedCreateUnitObservation | undefined
	try {
		observation = await admitPublishedCreateUnit(
			repository,
			requestId,
			claimId,
			receipts.specReceipt,
			receipts.unitReceipt,
			runtime,
			show,
		)
	} catch {
		const current = await repository.readExistingCreateEffectClaim(requestId, claimId)
		if (!sameReloadClaim(current.claim, claim))
			throw jobsError('stale-operation', 'Create reload claim changed during ownership readback.')
		return { status: 'held', claim }
	}
	const confirmed = await repository.readExistingCreateEffectClaim(requestId, claimId)
	if (!sameReloadClaim(confirmed.claim, claim))
		throw jobsError('stale-operation', 'Create reload claim changed during ownership readback.')
	if (claim.reload.status !== 'succeeded') return { status: 'held', claim, observation }
	if (claim.phase === 'reloaded') {
		if (!isDeepStrictEqual(claim.reload.observation, observation))
			throw jobsError('operation-conflict', 'Reload replay no longer matches its exact durable ownership observation.')
		return { status: 'reloaded', claim, observation }
	}
	claim = (
		await repository.recordCreateReload({
			requestId,
			claimId,
			expectedClaim: claim,
			nextClaim: { ...claim, phase: 'reloaded', reload: { ...claim.reload, observation } },
		})
	).claim
	return { status: 'reloaded', claim, observation }
}
