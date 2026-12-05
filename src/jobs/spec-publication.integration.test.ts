import { createHash } from 'node:crypto'
import { chmod, link, lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { openJobsRepository } from './repository.ts'
import { publishCreateDefinitionSpec } from './units.ts'

const requestId = '50000000-0000-4000-8000-000000000001'
const claimId = '50000000-0000-4000-8000-000000000002'
const secretReference = '/private/secret.env'
const definition = {
	name: 'published-worker',
	command: 'printf "literal command"  ',
	cwd: '/',
	env: { KEEP: 'literal value', TOKEN_PATH: secretReference },
	secretFiles: [secretReference],
}

type Fixture = {
	root: string
	stateFile: string
	artifactRoot: string
	definition: typeof definition
	repository: Awaited<ReturnType<typeof openJobsRepository>>
}

async function fixture(): Promise<Fixture> {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-definition-publication-'))
	let repository: Awaited<ReturnType<typeof openJobsRepository>> | undefined
	try {
		await chmod(root, 0o700)
		const repoParent = join(root, 'repository')
		const artifactRoot = join(root, 'private-artifacts')
		await mkdir(repoParent, { mode: 0o700 })
		await mkdir(artifactRoot, { mode: 0o700 })
		const stateFile = join(repoParent, 'state.json')
		repository = await openJobsRepository({ stateFile, initialize: true })
		const secretFixture = join(root, 'secret.fixture')
		await writeFile(secretFixture, 'NON-SENSITIVE-FIXTURE=only\n', { mode: 0o600 })
		await chmod(secretFixture, 0o600)
		const fixtureDefinition = {
			...definition,
			cwd: root,
			env: { ...definition.env, TOKEN_PATH: secretFixture },
			secretFiles: [secretFixture],
		}
		await repository.create('default', fixtureDefinition, requestId)
		await repository.claimCreateEffect(requestId, claimId)
		await unlink(secretFixture)
		return { root, stateFile, artifactRoot, definition: fixtureDefinition, repository }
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

async function artifactPath(state: Fixture): Promise<string> {
	const operation = await state.repository.getOperation(requestId)
	if (!operation.jobId) throw new Error('Create operation is missing its persisted job UUID.')
	return join(state.artifactRoot, `create-${operation.jobId}-${requestId}.json`)
}

async function artifactSnapshot(state: Fixture): Promise<string[]> {
	return (await readdir(state.artifactRoot)).sort()
}

describe('Create definition artifact publication', () => {
	test('publishes exact JSON bound to the accepted claim and reads physical ownership back', async () => {
		const state = await fixture()
		try {
			const before = await readFile(state.stateFile, 'utf8')
			const first = await publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)
			const firstFile = await lstat(first.specFile)
			const contents = await readFile(first.specFile)
			const spec = JSON.parse(contents.toString('utf8')) as Record<string, unknown>
			const payloadDigest = createHash('sha256')
				.update(
					`{"definition":{"command":${JSON.stringify(state.definition.command)},"cwd":${JSON.stringify(state.definition.cwd)},"env":{"KEEP":"literal value","TOKEN_PATH":${JSON.stringify(state.definition.env.TOKEN_PATH)}},"name":"published-worker","secretFiles":[${JSON.stringify(state.definition.secretFiles[0])}]},"kind":"create","namespace":"default","version":1}`,
				)
				.digest('hex')
			const expectedBytes = Buffer.from(
				JSON.stringify({
					version: 1,
					storeId: state.repository.identity.storeId,
					stateFile: state.stateFile,
					jobId: first.jobId,
					namespace: 'default',
					requestId,
					claim: { requestId, claimId, result: 'create-effect-claim', payloadDigest, phase: 'claimed' },
					initialDefinitionVersion: 1,
					initialGeneration: 0,
					definition: state.definition,
				}),
				'utf8',
			)
			expect(first).toMatchObject({
				result: 'definition-spec-published',
				stateFile: state.stateFile,
				requestId,
				claimId,
				replayed: false,
			})
			expect(spec).toMatchObject({
				version: 1,
				storeId: state.repository.identity.storeId,
				stateFile: state.stateFile,
				namespace: 'default',
				requestId,
				initialDefinitionVersion: 1,
				initialGeneration: 0,
				definition: state.definition,
			})
			expect(spec.jobId).toBe(first.jobId)
			expect(spec.claim).toMatchObject({ result: 'create-effect-claim', requestId, claimId, phase: 'claimed' })
			expect((spec.definition as typeof state.definition).secretFiles).toEqual([state.definition.secretFiles[0]])
			await expect(lstat(state.definition.secretFiles[0])).rejects.toMatchObject({ code: 'ENOENT' })
			expect(first.sha256).toBe(createHash('sha256').update(contents).digest('hex'))
			expect(contents).toEqual(expectedBytes)
			expect(first).toMatchObject({ device: firstFile.dev, inode: firstFile.ino })
			expect(firstFile.uid).toBe(process.getuid?.())
			expect(firstFile.mode & 0o777).toBe(0o600)
			expect(firstFile.nlink).toBe(1)
			expect(await readFile(state.stateFile, 'utf8')).toBe(before)
		} finally {
			await closeFixture(state)
		}
	})

	test('reopens the real Equipped JSON Repo and accepts only exact immutable artifact readback', async () => {
		const state = await fixture()
		let reopened: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			const first = await publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)
			const artifactBytes = await readFile(first.specFile)
			const persistedRepoBytes = await readFile(state.stateFile)
			await state.repository.close()
			reopened = await openJobsRepository({ stateFile: state.stateFile })
			const second = await publishCreateDefinitionSpec(reopened, state.artifactRoot, requestId, claimId)
			expect(second).toMatchObject({ ...first, replayed: true })
			expect(await readFile(first.specFile)).toEqual(artifactBytes)
			expect(await readFile(state.stateFile)).toEqual(persistedRepoBytes)
		} finally {
			await reopened?.close()
			await state.repository.close()
			await rm(state.root, { recursive: true, force: true })
		}
	})

	test('two competing exact claim publishers converge on one no-clobber artifact', async () => {
		const state = await fixture()
		let competitor: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			competitor = await openJobsRepository({ stateFile: state.stateFile })
			const before = await readFile(state.stateFile)
			const outcomes = await Promise.allSettled([
				publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId),
				publishCreateDefinitionSpec(competitor, state.artifactRoot, requestId, claimId),
			])
			const fulfilled = outcomes.filter((outcome) => outcome.status === 'fulfilled')
			const rejected = outcomes.filter((outcome) => outcome.status === 'rejected')
			expect(fulfilled.length).toBeGreaterThanOrEqual(1)
			for (const outcome of rejected)
				expect(outcome.reason).toMatchObject({ code: expect.stringMatching(/^(operation-conflict|permission-denied)$/) })
			const winner = fulfilled[0]
			if (!winner || winner.status !== 'fulfilled') throw new Error('No concurrent publisher completed the artifact.')
			const final = await publishCreateDefinitionSpec(competitor, state.artifactRoot, requestId, claimId)
			const finalFile = await lstat(final.specFile)
			expect(final.specFile).toBe(winner.value.specFile)
			expect(final.sha256).toBe(winner.value.sha256)
			expect(final.inode).toBe(winner.value.inode)
			expect(final.inode).toBe(finalFile.ino)
			expect(final.device).toBe(finalFile.dev)
			expect(finalFile.nlink).toBe(1)
			const expectedBytes = Buffer.from(
				JSON.stringify({
					version: 1,
					storeId: state.repository.identity.storeId,
					stateFile: state.stateFile,
					jobId: final.jobId,
					namespace: 'default',
					requestId,
					claim: { requestId, claimId, result: 'create-effect-claim', payloadDigest: final.payloadDigest, phase: 'claimed' },
					initialDefinitionVersion: 1,
					initialGeneration: 0,
					definition: state.definition,
				}),
				'utf8',
			)
			const finalBytes = await readFile(final.specFile)
			expect(finalBytes).toEqual(expectedBytes)
			expect(createHash('sha256').update(finalBytes).digest('hex')).toBe(final.sha256)
			for (const outcome of fulfilled) {
				if (outcome.status !== 'fulfilled') continue
				expect(outcome.value).toMatchObject({
					specFile: final.specFile,
					sha256: final.sha256,
					device: final.device,
					inode: final.inode,
				})
			}
			expect(await artifactSnapshot(state)).toEqual([`create-${final.jobId}-${requestId}.json`])
			expect(await readFile(state.stateFile)).toEqual(before)
		} finally {
			await competitor?.close()
			await closeFixture(state)
		}
	})

	test('holds a foreign final path without overwriting or removing it', async () => {
		const state = await fixture()
		try {
			const target = await artifactPath(state)
			const foreign = Buffer.from('{"foreign":true}\n')
			await writeFile(target, foreign, { mode: 0o600 })
			await chmod(target, 0o600)
			await expect(publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(target)).toEqual(foreign)
			expect(await artifactSnapshot(state)).toEqual([
				`create-${(await state.repository.getOperation(requestId)).jobId}-${requestId}.json`,
			])
		} finally {
			await closeFixture(state)
		}
	})

	test('holds a well-formed artifact whose definition differs from the accepted claim', async () => {
		const state = await fixture()
		try {
			const published = await publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)
			const spec = JSON.parse(await readFile(published.specFile, 'utf8')) as Record<string, unknown>
			const mismatched = {
				...spec,
				definition: { ...(spec.definition as Record<string, unknown>), command: 'different command' },
			}
			const foreign = Buffer.from(JSON.stringify(mismatched))
			await writeFile(published.specFile, foreign, { mode: 0o600 })
			await chmod(published.specFile, 0o600)
			await expect(publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await readFile(published.specFile)).toEqual(foreign)
		} finally {
			await closeFixture(state)
		}
	})

	test('publishes a new artifact without adopting or deleting an interrupted prior staging file', async () => {
		const state = await fixture()
		try {
			const target = await artifactPath(state)
			const stage = join(state.artifactRoot, `.${target.slice(state.artifactRoot.length + 1)}.stage.interrupted`)
			const partial = Buffer.from('{"interrupted":')
			await writeFile(stage, partial, { mode: 0o600 })
			await chmod(stage, 0o600)
			const published = await publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)
			expect(published.replayed).toBe(false)
			expect(await readFile(stage)).toEqual(partial)
			expect(await artifactSnapshot(state)).toEqual([
				`.${target.slice(state.artifactRoot.length + 1)}.stage.interrupted`,
				target.slice(state.artifactRoot.length + 1),
			])
			expect(await lstat(target).then((info) => ({ mode: info.mode & 0o777, nlink: info.nlink }))).toEqual({ mode: 0o600, nlink: 1 })
		} finally {
			await closeFixture(state)
		}
	})

	test('rejects symlinked artifact roots and non-private artifact directories before creating files', async () => {
		for (const violation of ['symlink', 'mode'] as const) {
			const state = await fixture()
			try {
				const alias = join(state.root, 'private-artifacts-alias')
				if (violation === 'symlink') await symlink(state.artifactRoot, alias)
				else await chmod(state.artifactRoot, 0o750)
				const before = await artifactSnapshot(state)
				await expect(
					publishCreateDefinitionSpec(state.repository, violation === 'symlink' ? alias : state.artifactRoot, requestId, claimId),
				).rejects.toMatchObject({ code: 'permission-denied' })
				expect(await artifactSnapshot(state)).toEqual(before)
			} finally {
				if (violation === 'mode') await chmod(state.artifactRoot, 0o700)
				await closeFixture(state)
			}
		}
	})

	test('refuses existing artifacts with foreign modes, symlinks, and extra hard links', async () => {
		for (const kind of ['mode', 'symlink', 'hardlink'] as const) {
			const state = await fixture()
			try {
				const target = await artifactPath(state)
				const foreign = join(state.artifactRoot, 'foreign.json')
				await writeFile(foreign, '{"foreign":true}\n', { mode: 0o600 })
				await chmod(foreign, kind === 'mode' ? 0o640 : 0o600)
				if (kind === 'symlink') await symlink(foreign, target)
				else if (kind === 'hardlink') await link(foreign, target)
				else {
					await writeFile(target, '{"foreign":true}\n', { mode: 0o600 })
					await chmod(target, 0o640)
				}
				const before = await artifactSnapshot(state)
				const targetBytes = await readFile(target)
				await expect(publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)).rejects.toMatchObject({
					code: 'permission-denied',
				})
				expect(await artifactSnapshot(state)).toEqual(before)
				expect(await readFile(target)).toEqual(targetBytes)
				expect(await readFile(foreign)).toEqual(Buffer.from('{"foreign":true}\n'))
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('refuses changed durable Create state before any artifact effect', async () => {
		const state = await fixture()
		try {
			const records = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
			const operation = records.trowelJobOperation![requestId]!
			const jobId = operation.jobId as string
			records.trowelJob![jobId]!.generation = 1
			await writeFile(state.stateFile, JSON.stringify(records), { mode: 0o600 })
			await chmod(state.stateFile, 0o600)
			const before = await readFile(state.stateFile, 'utf8')
			const artifactsBefore = await artifactSnapshot(state)
			await expect(publishCreateDefinitionSpec(state.repository, state.artifactRoot, requestId, claimId)).rejects.toMatchObject({
				code: 'stale-operation',
			})
			expect(await readFile(state.stateFile, 'utf8')).toBe(before)
			expect(await artifactSnapshot(state)).toEqual(artifactsBefore)
		} finally {
			await closeFixture(state)
		}
	})
})
