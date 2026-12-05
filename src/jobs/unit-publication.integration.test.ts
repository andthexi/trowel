import { chmod, link, lstat, mkdir, mkdtemp, readFile, readdir, rename, rm, symlink, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { openJobsRepository } from './repository.ts'
import {
	publishCreateDefinitionSpec,
	publishCreateServiceUnit,
	renderJobServiceUnit,
	readJobServiceUnitBinding,
	type CreateDefinitionSpecReceipt,
	type JobServiceUnitInput,
} from './units.ts'

const requestId = '55000000-0000-4000-8000-000000000001'
const claimId = '55000000-0000-4000-8000-000000000002'
const otherRequestId = '55000000-0000-4000-8000-000000000003'
const otherClaimId = '55000000-0000-4000-8000-000000000004'
const runtime: JobServiceUnitInput['runtime'] = {
	nodeExecutable: '/runtime/node ${LITERAL}$NODE',
	tsxLoader: '/runtime/tsx loader.mjs',
	internalMain: '/source/jobs/main.ts',
}
const definition = {
	name: 'unit-publication-worker',
	command: 'printf "literal command"  ',
	cwd: '/',
	env: { TOKEN_PATH: '/private/secret.fixture' },
	secretFiles: ['/private/secret.fixture'],
}

type Fixture = {
	root: string
	stateFile: string
	specRoot: string
	unitRoot: string
	controlRoot: string
	repository: Awaited<ReturnType<typeof openJobsRepository>>
}

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-unit-publication-'))
	let repository: Awaited<ReturnType<typeof openJobsRepository>> | undefined
	try {
		await chmod(root, 0o700)
		const repositoryRoot = join(root, 'repository')
		const specRoot = join(root, 'private-specs')
		const unitRoot = join(root, 'private-units')
		const controlRoot = join(root, 'private-control')
		await mkdir(repositoryRoot, { mode: 0o700 })
		await mkdir(specRoot, { mode: 0o700 })
		await mkdir(unitRoot, { mode: 0o700 })
		await mkdir(controlRoot, { mode: 0o700 })
		const stateFile = join(repositoryRoot, 'state.json')
		repository = await openJobsRepository({ stateFile, initialize: true })
		const secretFixture = join(root, 'secret.fixture')
		await writeFile(secretFixture, 'TEST-ONLY-SECRET-REFERENCE=\n', { mode: 0o600 })
		await chmod(secretFixture, 0o600)
		await repository.create(
			'default',
			{ ...definition, cwd: root, env: { TOKEN_PATH: secretFixture }, secretFiles: [secretFixture] },
			requestId,
		)
		await repository.claimCreateEffect(requestId, claimId)
		await unlink(secretFixture)
		return { root, stateFile, specRoot, unitRoot, controlRoot, repository }
	} catch (error) {
		await repository?.close()
		await rm(root, { recursive: true, force: true })
		throw error
	}
}

async function closeFixture(state: Fixture): Promise<void> {
	await state.repository.close()
	await rm(state.root, { recursive: true, force: true })
}

async function publishSpec(state: Fixture): Promise<CreateDefinitionSpecReceipt> {
	return await publishCreateDefinitionSpec(state.repository, state.specRoot, requestId, claimId)
}

async function expectedBinding(state: Fixture, spec: CreateDefinitionSpecReceipt): Promise<JobServiceUnitInput> {
	return {
		storeId: state.repository.identity.storeId,
		stateFile: state.stateFile,
		jobId: spec.jobId,
		privateSpecPath: spec.specFile,
		specDigest: spec.sha256,
		runtime,
	}
}

async function mappedUnitFile(root: string, spec: CreateDefinitionSpecReceipt): Promise<string> {
	return join(root, `trowel-job-${spec.jobId}.service`)
}

async function assertNoStages(root: string): Promise<void> {
	expect((await readdir(root)).every((name) => !name.includes('.stage.'))).toBe(true)
}

async function assertPositiveControl(
	state: Fixture,
	spec = undefined as CreateDefinitionSpecReceipt | undefined,
): Promise<CreateDefinitionSpecReceipt> {
	const admittedSpec = spec ?? (await publishSpec(state))
	const before = await readFile(state.stateFile)
	const result = await publishCreateServiceUnit(state.repository, state.controlRoot, requestId, claimId, admittedSpec, runtime)
	const target = await lstat(result.unitFile)
	const bytes = await readFile(result.unitFile)
	const expected = renderJobServiceUnit(await expectedBinding(state, admittedSpec))
	expect(result).toMatchObject({
		result: 'service-unit-published',
		unitName: `trowel-job-${admittedSpec.jobId}.service`,
		unitFile: join(state.controlRoot, expected.unitName),
		stateFile: state.stateFile,
		storeId: state.repository.identity.storeId,
		jobId: admittedSpec.jobId,
		requestId,
		claimId,
		payloadDigest: admittedSpec.payloadDigest,
		specFile: admittedSpec.specFile,
		specDigest: admittedSpec.sha256,
		sha256: expect.any(String),
		replayed: false,
	})
	expect(bytes).toEqual(Buffer.from(expected.contents, 'utf8'))
	expect(readJobServiceUnitBinding(bytes.toString('utf8'))).toEqual({
		...(await expectedBinding(state, admittedSpec)),
		unitName: expected.unitName,
	})
	expect(result.sha256).toBe((await import('node:crypto')).createHash('sha256').update(bytes).digest('hex'))
	expect(result).toMatchObject({ device: target.dev, inode: target.ino })
	expect(target.uid).toBe(process.getuid?.())
	expect(target.mode & 0o7777).toBe(0o600)
	expect(target.nlink).toBe(1)
	expect(await readFile(state.stateFile)).toEqual(before)
	await assertNoStages(state.controlRoot)
	return admittedSpec
}

describe('claim-bound Create service unit publication', () => {
	test('publishes renderer bytes, reopens Equipped JSON, and replays exact physical ownership without JSON changes', async () => {
		const state = await fixture()
		let reopened: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			const spec = await publishSpec(state)
			const before = await readFile(state.stateFile)
			const first = await publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime)
			const firstInfo = await lstat(first.unitFile)
			const firstBytes = await readFile(first.unitFile)
			const binding = await expectedBinding(state, spec)
			const expected = renderJobServiceUnit(binding)
			expect(first.unitName).toBe(`trowel-job-${spec.jobId}.service`)
			expect(first.unitFile).toBe(join(state.unitRoot, expected.unitName))
			expect(firstBytes).toEqual(Buffer.from(expected.contents, 'utf8'))
			expect(readJobServiceUnitBinding(firstBytes.toString('utf8'))).toEqual({ ...binding, unitName: expected.unitName })
			expect(first).toMatchObject({
				result: 'service-unit-published',
				stateFile: state.stateFile,
				storeId: state.repository.identity.storeId,
				jobId: spec.jobId,
				requestId,
				claimId,
				payloadDigest: spec.payloadDigest,
				specFile: spec.specFile,
				specDigest: spec.sha256,
				runtime,
				device: firstInfo.dev,
				inode: firstInfo.ino,
				replayed: false,
			})
			expect(first.sha256).toBe((await import('node:crypto')).createHash('sha256').update(firstBytes).digest('hex'))
			expect(firstInfo.uid).toBe(process.getuid?.())
			expect(firstInfo.mode & 0o7777).toBe(0o600)
			expect(firstInfo.nlink).toBe(1)
			expect(await readFile(state.stateFile)).toEqual(before)
			await state.repository.close()
			reopened = await openJobsRepository({ stateFile: state.stateFile })
			const replay = await publishCreateServiceUnit(reopened, state.unitRoot, requestId, claimId, spec, runtime)
			const replayInfo = await lstat(replay.unitFile)
			expect(replay).toMatchObject({ ...first, replayed: true })
			expect(replayInfo).toMatchObject({ dev: firstInfo.dev, ino: firstInfo.ino, nlink: 1, mode: firstInfo.mode })
			expect(await readFile(replay.unitFile)).toEqual(firstBytes)
			expect(await readFile(state.stateFile)).toEqual(before)
			expect(await readFile(spec.specFile)).toEqual(
				Buffer.from(
					JSON.stringify({
						version: 1,
						storeId: first.storeId,
						stateFile: state.stateFile,
						jobId: first.jobId,
						namespace: 'default',
						requestId,
						claim: { requestId, claimId, result: 'create-effect-claim', payloadDigest: spec.payloadDigest, phase: 'claimed' },
						initialDefinitionVersion: 1,
						initialGeneration: 0,
						definition: {
							...definition,
							cwd: state.root,
							env: { TOKEN_PATH: join(state.root, 'secret.fixture') },
							secretFiles: [join(state.root, 'secret.fixture')],
						},
					}),
					'utf8',
				),
			)
			await assertNoStages(state.unitRoot)
		} finally {
			await reopened?.close()
			await closeFixture(state)
		}
	})

	test('binds publication and replay to a detached runtime snapshot across caller mutations', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			const suppliedRuntime = { ...runtime }
			const publication = publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, suppliedRuntime)
			suppliedRuntime.nodeExecutable = '/runtime/mutated-before-first-await'
			const first = await publication
			const expectedInput: JobServiceUnitInput = {
				...(await expectedBinding(state, spec)),
				runtime: { ...runtime },
			}
			const expected = Buffer.from(renderJobServiceUnit(expectedInput).contents, 'utf8')
			expect(await readFile(first.unitFile)).toEqual(expected)
			expect(readJobServiceUnitBinding(expected.toString('utf8'))).toEqual({
				...expectedInput,
				unitName: first.unitName,
			})
			expect(first.runtime).toEqual(runtime)
			expect(first.runtime).not.toBe(suppliedRuntime)

			suppliedRuntime.tsxLoader = '/runtime/mutated-after-return.mjs'
			expect(first.runtime).toEqual(runtime)
			const replay = await publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, { ...runtime })
			expect(replay).toMatchObject({ ...first, replayed: true })
			expect(await readFile(replay.unitFile)).toEqual(expected)
		} finally {
			await closeFixture(state)
		}
	})

	test('refuses malformed runtime tuples before unit artifact effects', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			const claimBytes = await readFile(state.stateFile)
			const invalidRuntimes = [
				{ ...runtime, unexpected: true },
				{ ...runtime, nodeExecutable: '/runtime/node"bad' },
			] as unknown as JobServiceUnitInput['runtime'][]
			for (const invalidRuntime of invalidRuntimes) {
				await expect(
					publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, invalidRuntime),
				).rejects.toMatchObject({ code: 'invalid-definition' })
				expect(await readdir(state.unitRoot)).toEqual([])
				expect(await readFile(state.stateFile)).toEqual(claimBytes)
			}
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects special permission bits on existing spec and unit files without changing them', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			const specBytes = await readFile(spec.specFile)
			const claimBytes = await readFile(state.stateFile)
			const unitFile = await mappedUnitFile(state.unitRoot, spec)
			const expectedUnit = Buffer.from(renderJobServiceUnit(await expectedBinding(state, spec)).contents, 'utf8')

			for (const mode of [0o4600, 0o2600, 0o1600]) {
				await chmod(spec.specFile, mode)
				const beforeSpec = await lstat(spec.specFile)
				expect(beforeSpec.mode & 0o7777).toBe(mode)
				await expect(
					publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
				).rejects.toMatchObject({ code: 'permission-denied' })
				const afterSpec = await lstat(spec.specFile)
				expect(await readFile(spec.specFile)).toEqual(specBytes)
				expect(afterSpec).toMatchObject({ dev: beforeSpec.dev, ino: beforeSpec.ino, mode: beforeSpec.mode })
				expect(await readFile(state.stateFile)).toEqual(claimBytes)
				expect(await readdir(state.specRoot)).toEqual([`create-${spec.jobId}-${requestId}.json`])
				await chmod(spec.specFile, 0o600)

				await writeFile(unitFile, expectedUnit, { mode: 0o600 })
				await chmod(unitFile, mode)
				const beforeUnit = await lstat(unitFile)
				expect(beforeUnit.mode & 0o7777).toBe(mode)
				await expect(
					publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
				).rejects.toMatchObject({ code: 'permission-denied' })
				const afterUnit = await lstat(unitFile)
				expect(await readFile(unitFile)).toEqual(expectedUnit)
				expect(afterUnit).toMatchObject({ dev: beforeUnit.dev, ino: beforeUnit.ino, mode: beforeUnit.mode })
				expect(await readFile(state.stateFile)).toEqual(claimBytes)
				expect(await readdir(state.unitRoot)).toEqual([`trowel-job-${spec.jobId}.service`])
				await chmod(unitFile, 0o600)
			}
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects forged receipt bindings after a valid publication control and leaves the owned unit unchanged', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			const target = await mappedUnitFile(state.controlRoot, spec)
			const forged = [
				{ ...spec, stateFile: `${spec.stateFile}.other` },
				{ ...spec, storeId: '55000000-0000-4000-8000-000000000099' },
				{ ...spec, jobId: '55000000-0000-4000-8000-000000000099' },
				{ ...spec, requestId: otherRequestId },
				{ ...spec, claimId: otherClaimId },
				{ ...spec, payloadDigest: 'a'.repeat(64) },
				{ ...spec, specFile: join(state.specRoot, 'forged.json') },
				{ ...spec, sha256: 'b'.repeat(64) },
				{ ...spec, device: spec.device + 1 },
				{ ...spec, inode: spec.inode + 1 },
			]
			for (const receipt of forged) {
				const bytes = await readFile(target)
				await expect(
					publishCreateServiceUnit(state.repository, state.controlRoot, requestId, claimId, receipt, runtime),
				).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				expect(await readFile(target)).toEqual(bytes)
				expect(await readdir(state.controlRoot)).toEqual([`trowel-job-${spec.jobId}.service`])
			}
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects request and claim mismatches after a valid publication control without creating another path', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			const target = await mappedUnitFile(state.controlRoot, spec)
			const targetBytes = await readFile(target)
			const targetInfo = await lstat(target)
			await expect(
				publishCreateServiceUnit(state.repository, state.controlRoot, otherRequestId, claimId, spec, runtime),
			).rejects.toMatchObject({
				code: 'operation-not-found',
			})
			await expect(
				publishCreateServiceUnit(state.repository, state.controlRoot, requestId, otherClaimId, spec, runtime),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readdir(state.controlRoot)).toEqual([`trowel-job-${spec.jobId}.service`])
			expect(await readFile(target)).toEqual(targetBytes)
			expect(await lstat(target)).toMatchObject({ dev: targetInfo.dev, ino: targetInfo.ino, nlink: 1 })
			expect(await readdir(state.unitRoot)).toEqual([])
			expect(await readFile(state.stateFile)).toBeTruthy()
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects a same-byte replacement spec inode after a valid publication control', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			const unit = await mappedUnitFile(state.controlRoot, spec)
			const unitBytes = await readFile(unit)
			const unitInfo = await lstat(unit)
			const specBytes = await readFile(spec.specFile)
			const replacement = join(state.specRoot, '.spec-replacement')
			await writeFile(replacement, specBytes, { mode: 0o600 })
			await chmod(replacement, 0o600)
			await rename(replacement, spec.specFile)
			const replaced = await lstat(spec.specFile)
			expect(replaced.ino).not.toBe(spec.inode)
			await expect(
				publishCreateServiceUnit(state.repository, state.controlRoot, requestId, claimId, spec, runtime),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(unit)).toEqual(unitBytes)
			const afterInfo = await lstat(unit)
			expect(afterInfo).toMatchObject({ dev: unitInfo.dev, ino: unitInfo.ino, uid: unitInfo.uid, mode: unitInfo.mode, nlink: 1 })
			expect((await readdir(state.controlRoot)).sort()).toEqual([`trowel-job-${spec.jobId}.service`])
			expect(await readdir(state.unitRoot)).toEqual([])
		} finally {
			await closeFixture(state)
		}
	})

	test('refuses an existing mapped unit with a different runtime binding and preserves its bytes', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			const target = await mappedUnitFile(state.unitRoot, spec)
			const foreignRuntime: JobServiceUnitInput['runtime'] = {
				nodeExecutable: '/runtime/other-node',
				tsxLoader: runtime.tsxLoader,
				internalMain: runtime.internalMain,
			}
			const foreign = Buffer.from(
				renderJobServiceUnit({ ...(await expectedBinding(state, spec)), runtime: foreignRuntime }).contents,
				'utf8',
			)
			await writeFile(target, foreign, { mode: 0o600 })
			await chmod(target, 0o600)
			await expect(
				publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
			).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(target)).toEqual(foreign)
			expect((await lstat(target)).mode & 0o7777).toBe(0o600)
		} finally {
			await closeFixture(state)
		}
	})

	test('refuses foreign symlink, hard link, permissive mode, and differing bytes without changing them', async () => {
		for (const kind of ['symlink', 'hardlink', 'mode', 'bytes'] as const) {
			const state = await fixture()
			try {
				const spec = await publishSpec(state)
				await assertPositiveControl(state, spec)
				const target = await mappedUnitFile(state.unitRoot, spec)
				const foreign = join(state.unitRoot, 'foreign.unit')
				const foreignBytes = Buffer.from('[Service]\nExecStart=/bin/false\n')
				await writeFile(foreign, foreignBytes, { mode: 0o600 })
				await chmod(foreign, 0o600)
				if (kind === 'symlink') await symlink(foreign, target)
				else if (kind === 'hardlink') await link(foreign, target)
				else if (kind === 'mode') {
					await writeFile(target, foreignBytes, { mode: 0o600 })
					await chmod(target, 0o640)
				} else {
					await writeFile(target, foreignBytes, { mode: 0o600 })
					await chmod(target, 0o600)
				}
				const before = await lstat(target)
				const bytesBefore = await readFile(target)
				const expectedCode = kind === 'bytes' ? 'operation-conflict' : 'permission-denied'
				await expect(
					publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
				).rejects.toMatchObject({
					code: expectedCode,
				})
				const after = await lstat(target)
				expect(await readFile(target)).toEqual(bytesBefore)
				expect(after.ino).toBe(before.ino)
				expect(after.nlink).toBe(before.nlink)
				expect(after.mode).toBe(before.mode)
				expect(await readFile(foreign)).toEqual(foreignBytes)
				await assertNoStages(state.unitRoot)
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('requires prepared private unit roots and does not create missing directories', async () => {
		const state = await fixture()
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			const missing = join(state.root, 'not-created')
			await expect(publishCreateServiceUnit(state.repository, missing, requestId, claimId, spec, runtime)).rejects.toMatchObject({
				code: 'permission-denied',
			})
			const alias = join(state.root, 'unit-alias')
			await symlink(state.unitRoot, alias)
			await expect(publishCreateServiceUnit(state.repository, alias, requestId, claimId, spec, runtime)).rejects.toMatchObject({
				code: 'permission-denied',
			})
			await chmod(state.unitRoot, 0o750)
			await expect(
				publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
			).rejects.toMatchObject({
				code: 'permission-denied',
			})
			expect(await readdir(state.unitRoot)).toEqual([])
			expect(await readdir(state.root)).not.toContain('not-created')
		} finally {
			await chmod(state.unitRoot, 0o700).catch(() => undefined)
			await closeFixture(state)
		}
	})

	test('refuses stale initial-job version, generation, or eligibility with a real foreign target retained', async () => {
		for (const mutation of ['definitionVersion', 'generation', 'eligible'] as const) {
			const state = await fixture()
			try {
				const spec = await publishSpec(state)
				await assertPositiveControl(state, spec)
				const operation = await state.repository.getOperation(requestId)
				if (!operation.jobId) throw new Error('Create operation lacks job identity.')
				await state.repository.close()
				const rows = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
				if (mutation === 'definitionVersion') rows.trowelJob![operation.jobId]!.definitionVersion = 2
				else if (mutation === 'generation') rows.trowelJob![operation.jobId]!.generation = 1
				else rows.trowelJob![operation.jobId]!.eligible = true
				await writeFile(state.stateFile, JSON.stringify(rows), { mode: 0o600 })
				await chmod(state.stateFile, 0o600)
				state.repository = await openJobsRepository({ stateFile: state.stateFile })
				const target = await mappedUnitFile(state.unitRoot, spec)
				const foreign = Buffer.from('foreign final must remain\n')
				await writeFile(target, foreign, { mode: 0o600 })
				await chmod(target, 0o600)
				const beforeState = await readFile(state.stateFile)
				await expect(
					publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
				).rejects.toMatchObject({
					code: 'stale-operation',
				})
				expect(await readFile(target)).toEqual(foreign)
				expect(await readFile(state.stateFile)).toEqual(beforeState)
				expect(await readdir(state.unitRoot)).toEqual([`trowel-job-${spec.jobId}.service`])
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('overlapping exact publishers converge on schedule-independent physical receipts without stage leaks', async () => {
		const state = await fixture()
		let competitor: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			const spec = await publishSpec(state)
			await assertPositiveControl(state, spec)
			competitor = await openJobsRepository({ stateFile: state.stateFile })
			const stateBefore = await readFile(state.stateFile)
			const outcomes = await Promise.allSettled([
				publishCreateServiceUnit(state.repository, state.unitRoot, requestId, claimId, spec, runtime),
				publishCreateServiceUnit(competitor, state.unitRoot, requestId, claimId, spec, runtime),
			])
			const successes = outcomes.filter((outcome) => outcome.status === 'fulfilled')
			const refusals = outcomes.filter((outcome) => outcome.status === 'rejected')
			expect(successes.length).toBeGreaterThanOrEqual(1)
			for (const refusal of refusals)
				expect(refusal.reason).toMatchObject({ code: expect.stringMatching(/^(operation-conflict|permission-denied)$/) })
			const final = await publishCreateServiceUnit(competitor, state.unitRoot, requestId, claimId, spec, runtime)
			const info = await lstat(final.unitFile)
			const bytes = await readFile(final.unitFile)
			for (const success of successes) {
				if (success.status !== 'fulfilled') continue
				expect(success.value).toMatchObject({
					unitFile: final.unitFile,
					sha256: final.sha256,
					device: final.device,
					inode: final.inode,
				})
			}
			expect(final.unitName).toBe(`trowel-job-${spec.jobId}.service`)
			expect(info).toMatchObject({ dev: final.device, ino: final.inode, uid: process.getuid?.(), nlink: 1 })
			expect(info.mode & 0o7777).toBe(0o600)
			expect((await readdir(state.unitRoot)).sort()).toEqual([`trowel-job-${spec.jobId}.service`])
			expect(final.sha256).toBe((await import('node:crypto')).createHash('sha256').update(bytes).digest('hex'))
			expect(await readFile(state.stateFile)).toEqual(stateBefore)
		} finally {
			await competitor?.close()
			await closeFixture(state)
		}
	})
})
