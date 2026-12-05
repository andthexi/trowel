import { isDeepStrictEqual } from 'node:util'

import { jobsError } from './errors.ts'
import { validateCreateDispatchBinding } from './models.ts'
import type { JobsRepository } from './repository.ts'
import {
	readLoadedCreateConfiguration,
	observeDispatchManagers,
	validateCreateConfigurationResponse,
	jobSystemdObjectPath,
	readJobSystemdUnit,
	type SystemdShowExecutor,
	type SystemdUnitReadback,
} from './systemd.ts'
import { publishJournaledCreateArtifacts, jobServiceUnitLoadedCommands } from './units.ts'
import {
	createPublishedCreateServiceUnitVerifier,
	type CreateDefinitionSpecReceipt,
	type CreateServiceUnitPhysicalBinding,
	type CreateServiceUnitReceipt,
	type JobServiceUnitInput,
} from './units.ts'

export type CreateOwnershipProof = Readonly<{
	kind: 'stopped-first-create-ownership'
	observation: LoadedCreateUnitObservation
	configuration: import('./systemd.ts').LoadedCreateConfiguration
}>
export async function provePublishedCreateOwnership(
	repository: JobsRepository,
	binding: import('./models.ts').CreateDispatchBinding,
	executors: Readonly<{
		show: SystemdShowExecutor
		configuration: import('./systemd.ts').SystemdConfigurationExecutor
		managers: import('./systemd.ts').SystemdManagerExecutor
	}>,
): Promise<CreateOwnershipProof> {
	binding = validateCreateDispatchBinding(binding)
	executors = { show: executors.show, configuration: executors.configuration, managers: executors.managers }
	const receipts = await publishJournaledCreateArtifacts(repository, {
		requestId: binding.requestId,
		claimId: binding.claimId,
		privateSpecRoot: binding.privateSpecRoot,
		privateUnitRoot: binding.privateUnitRoot,
		runtime: binding.runtime,
	})
	const verifyPhysical = createPublishedCreateServiceUnitVerifier(
		repository,
		binding.requestId,
		binding.claimId,
		receipts.specReceipt,
		receipts.unitReceipt,
		binding.runtime,
	)
	const physical = await verifyPhysical()
	const assertPhysical = async () => {
		if (!isDeepStrictEqual(await verifyPhysical(), physical))
			throw jobsError('operation-conflict', 'Physical Create identity changed across loaded configuration observations.')
	}
	if (!(await observeDispatchManagers(executors.managers)))
		throw jobsError('operation-conflict', 'Managers cannot admit Create finalization.')
	await assertPhysical()
	const before = await readJobSystemdUnit(binding.jobId, executors.show)
	await assertPhysical()
	assertLoadedOwnedUnit(before, physical)
	if (before.activeState !== 'inactive' || before.subState !== 'dead' || before.invocationId !== '' || before.controlGroup !== '')
		throw jobsError('operation-conflict', 'Stopped-first Create requires inactive/dead with no invocation or owned cgroup.')
	const readConfiguration: import('./systemd.ts').SystemdConfigurationExecutor = async (argv) => {
		await assertPhysical()
		const response = validateCreateConfigurationResponse(await executors.configuration(argv))
		await assertPhysical()
		return response
	}
	const configuration = await readLoadedCreateConfiguration(binding.jobId, readConfiguration)
	await assertPhysical()
	assertCreateLoadedCommands({
		kind: 'stopped-first-create-ownership',
		observation: {
			kind: 'loaded-owned-create-unit',
			physical,
			loadState: before.loadState,
			activeState: before.activeState,
			subState: before.subState,
			fragmentPath: before.fragmentPath,
			invocationId: before.invocationId,
			controlGroup: before.controlGroup,
		},
		configuration,
	})
	const confirmed = await readLoadedCreateConfiguration(binding.jobId, readConfiguration)
	await assertPhysical()
	if (!isDeepStrictEqual(confirmed, configuration))
		throw jobsError('operation-conflict', 'Loaded configuration changed across readback awaits.')
	const after = await readJobSystemdUnit(binding.jobId, executors.show)
	await assertPhysical()
	if (!isDeepStrictEqual(before, after)) throw jobsError('operation-conflict', 'Unit state changed across loaded configuration awaits.')
	if (!(await observeDispatchManagers(executors.managers)))
		throw jobsError('operation-conflict', 'Managers stopped before Create finalization.')
	await assertPhysical()
	return {
		kind: 'stopped-first-create-ownership',
		observation: {
			kind: 'loaded-owned-create-unit',
			physical,
			loadState: before.loadState,
			activeState: before.activeState,
			subState: before.subState,
			fragmentPath: before.fragmentPath,
			invocationId: before.invocationId,
			controlGroup: before.controlGroup,
		},
		configuration,
	}
}

export function assertCreateLoadedCommands(proof: CreateOwnershipProof): void {
	const { configuration } = proof
	const { physical } = proof.observation
	const expectedPath = jobSystemdObjectPath(physical.jobId)
	if (configuration.objectPath !== expectedPath)
		throw jobsError('operation-conflict', 'Loaded configuration object path is foreign to the exact unit mapping.')
	if (
		configuration.unit.Id.data !== physical.unitName ||
		configuration.unit.FragmentPath.data !== physical.unitFile ||
		configuration.unit.Description.data !== `Trowel job ${physical.jobId}`
	)
		throw jobsError('operation-conflict', 'Loaded Unit configuration does not bind the exact renderer fragment.')
	const commands = jobServiceUnitLoadedCommands({
		storeId: physical.storeId,
		stateFile: physical.stateFile,
		jobId: physical.jobId,
		privateSpecPath: physical.specFile,
		specDigest: physical.specDigest,
		runtime: physical.runtime,
	})
	for (const [name, argv] of Object.entries(commands)) {
		const plain = Reflect.get(configuration.service, name).data
		const extended = Reflect.get(configuration.service, `${name}Ex`).data
		const zeros = [0, 0, 0, 0, 0, 0, 0]
		if (
			!isDeepStrictEqual(plain, [[argv[0], argv, false, ...zeros]]) ||
			!isDeepStrictEqual(extended, [[argv[0], argv, ['no-env-expand'], ...zeros]])
		)
			throw jobsError(
				'operation-conflict',
				'Manager loaded execution vector, flags or execution history differs from the physical renderer.',
			)
	}
}

export type LoadedCreateUnitObservation = Readonly<{
	kind: 'loaded-owned-create-unit'
	physical: CreateServiceUnitPhysicalBinding
	loadState: string
	activeState: string
	subState: string
	fragmentPath: string
	invocationId: string
	controlGroup: string
}>

function assertLoadedOwnedUnit(readback: SystemdUnitReadback, physical: CreateServiceUnitPhysicalBinding): void {
	if (
		readback.kind !== 'observed' ||
		readback.id !== physical.unitName ||
		readback.loadState !== 'loaded' ||
		readback.fragmentPath !== physical.unitFile
	)
		throw jobsError(
			'operation-conflict',
			'USER systemd did not report the exact published Create unit as loaded from its bound physical fragment.',
		)
}

export async function admitPublishedCreateUnit(
	repository: JobsRepository,
	requestId: string,
	claimId: string,
	specReceipt: CreateDefinitionSpecReceipt,
	unitReceipt: CreateServiceUnitReceipt,
	runtime: JobServiceUnitInput['runtime'],
	executor: SystemdShowExecutor,
): Promise<LoadedCreateUnitObservation> {
	const verifyPhysical = createPublishedCreateServiceUnitVerifier(repository, requestId, claimId, specReceipt, unitReceipt, runtime)
	const physical = await verifyPhysical()
	const before = await readJobSystemdUnit(physical.jobId, executor)
	const confirmed = await verifyPhysical()
	if (!isDeepStrictEqual(confirmed, physical))
		throw jobsError('operation-conflict', 'Create unit physical ownership changed during USER systemd readback.')
	assertLoadedOwnedUnit(before, confirmed)
	return Object.freeze({
		kind: 'loaded-owned-create-unit' as const,
		physical: Object.freeze({ ...confirmed, runtime: Object.freeze({ ...confirmed.runtime }) }),
		loadState: before.loadState,
		activeState: before.activeState,
		subState: before.subState,
		fragmentPath: before.fragmentPath,
		invocationId: before.invocationId,
		controlGroup: before.controlGroup,
	})
}
