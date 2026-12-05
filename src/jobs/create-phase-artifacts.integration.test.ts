import { createHash } from 'node:crypto'
import { chmod, lstat, mkdir, mkdtemp, readFile, readdir, rename, rm, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { admitPublishedCreateUnit } from './coordination.ts'
import { openJobsRepository } from './repository.ts'
import type { SystemdShowExecutor } from './systemd.ts'
import {
	publishCreateDefinitionSpec,
	publishCreateServiceUnit,
	verifyPublishedCreateServiceUnit,
	type CreateDefinitionSpecReceipt,
	type CreateServiceUnitReceipt,
	type JobServiceUnitInput,
} from './units.ts'

const requestId = '57000000-0000-4000-8000-000000000001'
const claimId = '57000000-0000-4000-8000-000000000002'
const definition = { name: 'phase-artifact-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }
const runtime: JobServiceUnitInput['runtime'] = {
	nodeExecutable: '/runtime/node',
	tsxLoader: '/runtime/tsx-loader.mjs',
	internalMain: '/source/jobs/main.ts',
}
const phases = ['claimed', 'publishing', 'published', 'reloading', 'reloaded'] as const

type Repository = Awaited<ReturnType<typeof openJobsRepository>>
type Fixture = {
	root: string
	stateFile: string
	specRoot: string
	unitRoot: string
	repo: Repository
}

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-phase-artifacts-'))
	let repo: Repository | undefined
	try {
		await chmod(root, 0o700)
		const repositoryRoot = join(root, 'repository')
		const specRoot = join(root, 'private-specs')
		const unitRoot = join(root, 'private-units')
		await mkdir(repositoryRoot, { mode: 0o700 })
		await mkdir(specRoot, { mode: 0o700 })
		await mkdir(unitRoot, { mode: 0o700 })
		const stateFile = join(repositoryRoot, 'state.json')
		repo = await openJobsRepository({ stateFile, initialize: true })
		await repo.create('default', definition, requestId)
		await repo.claimCreateEffect(requestId, claimId)
		return { root, stateFile, specRoot, unitRoot, repo }
	} catch (error) {
		await repo?.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

async function cleanup(state: Fixture): Promise<void> {
	await state.repo.close()
	await rm(state.root, { recursive: true, force: true })
}

async function publishArtifacts(state: Fixture): Promise<{
	spec: CreateDefinitionSpecReceipt
	unit: CreateServiceUnitReceipt
}> {
	const spec = await publishCreateDefinitionSpec(state.repo, state.specRoot, requestId, claimId)
	const unit = await publishCreateServiceUnit(state.repo, state.unitRoot, requestId, claimId, spec, runtime)
	return { spec, unit }
}

async function artifactSnapshot(spec: CreateDefinitionSpecReceipt, unit: CreateServiceUnitReceipt) {
	const [specBytes, unitBytes, specInfo, unitInfo] = await Promise.all([
		readFile(spec.specFile),
		readFile(unit.unitFile),
		lstat(spec.specFile),
		lstat(unit.unitFile),
	])
	return {
		specBytes,
		unitBytes,
		specDigest: createHash('sha256').update(specBytes).digest('hex'),
		unitDigest: createHash('sha256').update(unitBytes).digest('hex'),
		specIdentity: { device: specInfo.dev, inode: specInfo.ino },
		unitIdentity: { device: unitInfo.dev, inode: unitInfo.ino },
	}
}

async function expectPhysicalReadback(state: Fixture, spec: CreateDefinitionSpecReceipt, unit: CreateServiceUnitReceipt) {
	const physical = await verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, runtime)
	expect(physical).toMatchObject({
		result: 'verified-create-service-unit',
		stateFile: state.stateFile,
		storeId: state.repo.identity.storeId,
		jobId: unit.jobId,
		requestId,
		claimId,
		payloadDigest: spec.payloadDigest,
		specFile: spec.specFile,
		specDigest: spec.sha256,
		unitFile: unit.unitFile,
		sha256: unit.sha256,
		device: unit.device,
		inode: unit.inode,
		specDevice: spec.device,
		specInode: spec.inode,
	})
	return physical
}

function showOutput(unit: CreateServiceUnitReceipt): string {
	return [
		`Id=${unit.unitName}`,
		'LoadState=loaded',
		'ActiveState=inactive',
		'SubState=dead',
		`FragmentPath=${unit.unitFile}`,
		'InvocationID=0123456789abcdef0123456789abcdef',
		'ControlGroup=/user.slice/user-1000.slice/trowel-job.service',
		'',
	].join('\n')
}

describe('Create artifact compatibility across durable phases', () => {
	test('keeps the claimed spec and physical artifacts unchanged through phase progression and reopen', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const original = await artifactSnapshot(spec, unit)
			const persistedSpec = JSON.parse(original.specBytes.toString('utf8')) as Record<string, unknown>
			expect(persistedSpec.claim).toMatchObject({ requestId, claimId, phase: 'claimed' })
			expect(persistedSpec.initialDefinitionVersion).toBe(1)
			expect(persistedSpec.initialGeneration).toBe(0)
			expect(persistedSpec.definition).toEqual(definition)
			const initialPhysical = await expectPhysicalReadback(state, spec, unit)

			for (let index = 0; index < phases.length - 1; index += 1) {
				const expectedPhase = phases[index]!
				const nextPhase = phases[index + 1]!
				const advanced = await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase, nextPhase })
				expect(advanced).toMatchObject({ replayed: false, claim: { requestId, claimId, phase: nextPhase } })
				expect(advanced.operation).toMatchObject({ state: 'pending', outcome: advanced.claim })
				expect(advanced.job).toMatchObject({ definitionVersion: 1, generation: 0, eligible: false })

				if (nextPhase === 'publishing') {
					const specReplay = await publishCreateDefinitionSpec(state.repo, state.specRoot, requestId, claimId)
					const unitReplay = await publishCreateServiceUnit(state.repo, state.unitRoot, requestId, claimId, specReplay, runtime)
					expect(specReplay).toMatchObject({ ...spec, replayed: true })
					expect(unitReplay).toMatchObject({ ...unit, replayed: true })
				} else {
					await expect(publishCreateDefinitionSpec(state.repo, state.specRoot, requestId, claimId)).rejects.toMatchObject({
						code: 'operation-conflict',
					})
					await expect(
						publishCreateServiceUnit(state.repo, state.unitRoot, requestId, claimId, spec, runtime),
					).rejects.toMatchObject({ code: 'operation-conflict' })
				}
				const readback = await expectPhysicalReadback(state, spec, unit)
				expect(readback).toEqual(initialPhysical)
				expect(await artifactSnapshot(spec, unit)).toEqual(original)
				expect(await state.repo.getOperation(requestId)).toMatchObject({ state: 'pending', outcome: advanced.claim })

				await state.repo.close()
				state.repo = await openJobsRepository({ stateFile: state.stateFile })
			}

			const beforeCompletionAttempt = await readFile(state.stateFile)
			await expect(state.repo.markCompleted(requestId, 'pending', { result: 'complete' })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await state.repo.getOperation(requestId)).toMatchObject({
				state: 'pending',
				outcome: { result: 'create-effect-claim', requestId, claimId, phase: 'reloaded' },
			})
			expect(await readFile(state.stateFile)).toEqual(beforeCompletionAttempt)
			expect(await artifactSnapshot(spec, unit)).toEqual(original)
		} finally {
			await cleanup(state)
		}
	})

	test('allows first publication from publishing but refuses later replays and missing-artifact recreation', async () => {
		const state = await fixture()
		try {
			const advanced = await state.repo.advanceCreateEffectPhase({
				requestId,
				claimId,
				expectedPhase: 'claimed',
				nextPhase: 'publishing',
			})
			expect(advanced.claim.phase).toBe('publishing')
			const { spec, unit } = await publishArtifacts(state)
			expect(spec.replayed).toBe(false)
			expect(unit.replayed).toBe(false)
			expect(await state.repo.getOperation(requestId)).toMatchObject({ state: 'pending', outcome: advanced.claim })
			const original = await artifactSnapshot(spec, unit)
			await expectPhysicalReadback(state, spec, unit)

			await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'publishing', nextPhase: 'published' })
			const beforeRefusals = await readFile(state.stateFile)
			await expect(publishCreateDefinitionSpec(state.repo, state.specRoot, requestId, claimId)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			await expect(publishCreateServiceUnit(state.repo, state.unitRoot, requestId, claimId, spec, runtime)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await artifactSnapshot(spec, unit)).toEqual(original)
			expect(await readFile(state.stateFile)).toEqual(beforeRefusals)

			await unlink(spec.specFile)
			await unlink(unit.unitFile)
			await expect(publishCreateDefinitionSpec(state.repo, state.specRoot, requestId, claimId)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			await expect(publishCreateServiceUnit(state.repo, state.unitRoot, requestId, claimId, spec, runtime)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readdir(state.specRoot)).toEqual([])
			expect(await readdir(state.unitRoot)).toEqual([])
			expect(await state.repo.getOperation(requestId)).toMatchObject({
				state: 'pending',
				outcome: { result: 'create-effect-claim', requestId, claimId, phase: 'published' },
			})
			await expect(verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, runtime)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
		} finally {
			await cleanup(state)
		}
	})

	test('rejects phase drift across the injected USER systemd readback boundary', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const before = await artifactSnapshot(spec, unit)
			const executor: SystemdShowExecutor = async (argv) => {
				expect(argv).toEqual(['systemctl', '--user', 'show', '--all', unit.unitName])
				await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' })
				return { exitCode: 0, stdout: showOutput(unit) }
			}

			await expect(admitPublishedCreateUnit(state.repo, requestId, claimId, spec, unit, runtime, executor)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await state.repo.getOperation(requestId)).toMatchObject({
				state: 'pending',
				outcome: { result: 'create-effect-claim', requestId, claimId, phase: 'publishing' },
			})
			expect(await artifactSnapshot(spec, unit)).toEqual(before)
		} finally {
			await cleanup(state)
		}
	})

	test('read-only verification accepts the published artifact and rejects forged receipt identity and digest', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			await expectPhysicalReadback(state, spec, unit)
			const before = await artifactSnapshot(spec, unit)
			await expect(
				verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, { ...unit, inode: unit.inode + 1_000_000 }, runtime),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			await expect(
				verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, { ...unit, sha256: '0'.repeat(64) }, runtime),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await artifactSnapshot(spec, unit)).toEqual(before)
		} finally {
			await cleanup(state)
		}
	})

	test('read-only verification rejects same-byte physical replacement without changing it', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const originalBytes = await readFile(unit.unitFile)
			const replacement = join(state.unitRoot, '.replacement')
			await writeFile(replacement, originalBytes, { mode: 0o600 })
			await chmod(replacement, 0o600)
			await rename(replacement, unit.unitFile)
			expect((await lstat(unit.unitFile)).ino).not.toBe(unit.inode)
			await expect(verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, runtime)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(unit.unitFile)).toEqual(originalBytes)
		} finally {
			await cleanup(state)
		}
	})

	test('rejects a forged runtime tuple without changing physical artifacts', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const before = await artifactSnapshot(spec, unit)
			await expect(
				verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, {
					...runtime,
					nodeExecutable: '/runtime/other-node',
				}),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await artifactSnapshot(spec, unit)).toEqual(before)
		} finally {
			await cleanup(state)
		}
	})

	test('rejects tampered unit bytes while preserving the modified artifact', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const originalUnit = await readFile(unit.unitFile)
			const tampered = Buffer.from(`${originalUnit.toString('utf8')}# unexpected\n`)
			await writeFile(unit.unitFile, tampered, { mode: 0o600 })
			await chmod(unit.unitFile, 0o600)
			await expect(verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, runtime)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(unit.unitFile)).toEqual(tampered)
			await expect(state.repo.getOperation(requestId)).resolves.toMatchObject({ state: 'pending', outcome: { claimId } })
		} finally {
			await cleanup(state)
		}
	})

	test('rejects a tampered persisted job definition claim without changing state', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const rows = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
			const operation = rows.trowelJobOperation![requestId]!
			const storedJobId = operation.jobId as string
			rows.trowelJob![storedJobId]!.command = 'false'
			await writeFile(state.stateFile, JSON.stringify(rows), { mode: 0o600 })
			await chmod(state.stateFile, 0o600)
			await state.repo.close()
			state.repo = await openJobsRepository({ stateFile: state.stateFile })
			const tamperedState = await readFile(state.stateFile)

			await expect(verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, runtime)).rejects.toMatchObject({
				code: 'store-corrupt',
			})
			expect(await readFile(state.stateFile)).toEqual(tamperedState)
			expect(await readFile(spec.specFile)).toBeTruthy()
			expect(await readFile(unit.unitFile)).toBeTruthy()
		} finally {
			await cleanup(state)
		}
	})

	test('rejects tampered spec bytes while preserving the replaced artifact', async () => {
		const state = await fixture()
		try {
			const { spec, unit } = await publishArtifacts(state)
			const originalSpec = await readFile(spec.specFile)
			const tampered = Buffer.from(JSON.stringify({ ...JSON.parse(originalSpec.toString('utf8')), namespace: 'foreign' }))
			await writeFile(spec.specFile, tampered, { mode: 0o600 })
			await chmod(spec.specFile, 0o600)
			await expect(verifyPublishedCreateServiceUnit(state.repo, requestId, claimId, spec, unit, runtime)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(spec.specFile)).toEqual(tampered)
			await expect(state.repo.getOperation(requestId)).resolves.toMatchObject({ state: 'pending', outcome: { claimId } })
		} finally {
			await cleanup(state)
		}
	})
})
