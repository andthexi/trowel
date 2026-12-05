import { createHash, randomUUID } from 'node:crypto'
import { mkdir, mkdtemp, readFile, readdir, rm, lstat, writeFile, link, unlink, rename, chmod } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { type CreateArtifactIntent, readCreateEffectClaim } from './models.ts'
import { openJobsRepository } from './repository.ts'
import { publishJournaledCreateArtifacts, renderJobServiceUnit } from './units.ts'

const requestId = '68000000-0000-4000-8000-000000000001'
const claimId = '68000000-0000-4000-8000-000000000002'
const runtime = { nodeExecutable: '/runtime/node', tsxLoader: '/runtime/loader.mjs', internalMain: '/src/main.ts' }

async function fixture() {
	const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-recovery-'))
	const stateFile = join(root, 'state.json')
	const privateSpecRoot = join(root, 'specs')
	const privateUnitRoot = join(root, 'units')
	await mkdir(privateSpecRoot, { mode: 0o700 })
	await mkdir(privateUnitRoot, { mode: 0o700 })
	const repo = await openJobsRepository({ stateFile, initialize: true })
	await repo.create('default', { name: 'recover-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }, requestId)
	return { root, stateFile, repo, input: { requestId, claimId, privateSpecRoot, privateUnitRoot, runtime: { ...runtime } } }
}

type Fixture = Awaited<ReturnType<typeof fixture>>

async function closeFixture(state: Fixture) {
	await state.repo.close()
	await rm(state.root, { recursive: true, force: true })
}

async function reopen(state: Fixture) {
	await state.repo.close()
	state.repo = await openJobsRepository({ stateFile: state.stateFile })
}

async function artifactBytes(state: Fixture, artifact: 'spec' | 'unit') {
	const { store, job, claim } = await state.repo.readExistingCreateEffectClaim(requestId, claimId)
	const specFile = join(state.input.privateSpecRoot, `create-${job.id}-${requestId}.json`)
	const bytes = Buffer.from(
		JSON.stringify({
			version: 1,
			storeId: store.storeId,
			stateFile: store.stateFile,
			jobId: job.id,
			namespace: job.namespace,
			requestId,
			claim: { requestId, claimId, result: 'create-effect-claim', payloadDigest: claim.payloadDigest, phase: 'claimed' },
			initialDefinitionVersion: 1,
			initialGeneration: 0,
			definition: { name: job.name, command: job.command, cwd: job.cwd, env: job.env, secretFiles: job.secretFiles },
		}),
	)
	if (artifact === 'spec') return { bytes, finalFile: specFile }
	const rendered = renderJobServiceUnit({
		storeId: store.storeId,
		stateFile: store.stateFile,
		jobId: job.id,
		privateSpecPath: specFile,
		specDigest: createHash('sha256').update(bytes).digest('hex'),
		runtime,
	})
	return { bytes: Buffer.from(rendered.contents), finalFile: join(state.input.privateUnitRoot, rendered.unitName) }
}

async function recordPhysicalIntent(state: Fixture, artifact: 'spec' | 'unit') {
	const admitted = await state.repo.readExistingCreateEffectClaim(requestId, claimId)
	const { bytes, finalFile } = await artifactBytes(state, artifact)
	const stageId = randomUUID()
	const root = artifact === 'spec' ? state.input.privateSpecRoot : state.input.privateUnitRoot
	const stageFile = join(root, `.${finalFile.split('/').at(-1)}.stage.${stageId}`)
	await writeFile(stageFile, bytes, { flag: 'wx', mode: 0o600 })
	const physical = await lstat(stageFile)
	const intent: CreateArtifactIntent = {
		artifact,
		stateFile: state.stateFile,
		storeId: admitted.store.storeId,
		jobId: admitted.job.id,
		requestId,
		claimId,
		payloadDigest: admitted.claim.payloadDigest,
		root,
		finalFile,
		stageFile,
		stageId,
		sha256: createHash('sha256').update(bytes).digest('hex'),
		size: bytes.length,
		device: physical.dev,
		inode: physical.ino,
		runtime: { ...runtime },
	}
	const transition = { requestId, claimId, expectedClaim: admitted.claim, intent }
	await state.repo.recordCreatePublicationArtifact(transition)
	return { intent, bytes, transition }
}

async function recordPhysicalReceipt(state: Fixture, intent: CreateArtifactIntent) {
	const admitted = await state.repo.readExistingCreateEffectClaim(requestId, claimId)
	const physical = await lstat(intent.finalFile)
	expect(physical.ino).toBe(intent.inode)
	expect(physical.dev).toBe(intent.device)
	const transition = {
		requestId,
		claimId,
		expectedClaim: admitted.claim,
		intent,
		receipt: {
			finalFile: intent.finalFile,
			sha256: createHash('sha256')
				.update(await readFile(intent.finalFile))
				.digest('hex'),
			size: physical.size,
			device: physical.dev,
			inode: physical.ino,
		},
	}
	await state.repo.recordCreatePublicationArtifact(transition)
	return transition
}

async function publishing(state: Fixture) {
	await state.repo.claimCreateEffect(requestId, claimId)
	await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'claimed', nextPhase: 'publishing' })
}

async function preservedState(state: Fixture) {
	const artifacts: Record<string, unknown> = {}
	for (const root of [state.input.privateSpecRoot, state.input.privateUnitRoot]) {
		for (const name of (await readdir(root)).sort()) {
			const path = join(root, name)
			const info = await lstat(path)
			artifacts[path] = {
				bytes: await readFile(path),
				inode: info.ino,
				device: info.dev,
				links: info.nlink,
				mode: info.mode & 0o7777,
			}
		}
	}
	return { state: await readFile(state.stateFile), artifacts }
}

describe('journaled Create publication recovery', () => {
	for (const artifact of ['spec', 'unit'] as const) {
		for (const window of ['prelink-intent', 'postlink-before-receipt', 'receipt-before-unlink'] as const) {
			test(`recovers manually reconstructed real ${artifact} ${window} state after reopen`, async () => {
				const state = await fixture()
				try {
					await publishing(state)
					if (artifact === 'unit') {
						const spec = await recordPhysicalIntent(state, 'spec')
						await link(spec.intent.stageFile, spec.intent.finalFile)
						await recordPhysicalReceipt(state, spec.intent)
						await unlink(spec.intent.stageFile)
					}
					const staged = await recordPhysicalIntent(state, artifact)
					if (window !== 'prelink-intent') await link(staged.intent.stageFile, staged.intent.finalFile)
					if (window === 'receipt-before-unlink') await recordPhysicalReceipt(state, staged.intent)
					await reopen(state)
					const result = await publishJournaledCreateArtifacts(state.repo, state.input)
					const receipt = artifact === 'spec' ? result.specReceipt : result.unitReceipt
					expect(receipt).toMatchObject({
						inode: staged.intent.inode,
						device: staged.intent.device,
						sha256: staged.intent.sha256,
					})
					expect(await readFile(staged.intent.finalFile)).toEqual(staged.bytes)
					await expect(lstat(staged.intent.stageFile)).rejects.toMatchObject({ code: 'ENOENT' })
					expect((await state.repo.readExistingCreateEffectClaim(requestId, claimId)).claim.phase).toBe('published')
				} finally {
					await closeFixture(state)
				}
			})
		}
	}

	test('refuses same-byte foreign final and replaced stage inodes without writes or overwrite', async () => {
		for (const target of ['final', 'stage'] as const) {
			const state = await fixture()
			try {
				await publishing(state)
				const staged = await recordPhysicalIntent(state, 'spec')
				const replacement = join(state.input.privateSpecRoot, 'foreign')
				await writeFile(replacement, staged.bytes, { flag: 'wx', mode: 0o600 })
				const replacementInfo = await lstat(replacement)
				expect(replacementInfo.ino).not.toBe(staged.intent.inode)
				await rename(replacement, target === 'final' ? staged.intent.finalFile : staged.intent.stageFile)
				await reopen(state)
				const before = await preservedState(state)
				await expect(publishJournaledCreateArtifacts(state.repo, state.input)).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await preservedState(state)).toEqual(before)
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('unit recovery refuses same-byte foreign final and missing recorded artifacts unchanged', async () => {
		for (const change of ['foreign', 'missing'] as const) {
			const state = await fixture()
			try {
				await publishing(state)
				const spec = await recordPhysicalIntent(state, 'spec')
				await link(spec.intent.stageFile, spec.intent.finalFile)
				await recordPhysicalReceipt(state, spec.intent)
				await unlink(spec.intent.stageFile)
				const unit = await recordPhysicalIntent(state, 'unit')
				if (change === 'foreign') {
					await writeFile(unit.intent.finalFile, unit.bytes, { flag: 'wx', mode: 0o600 })
					expect((await lstat(unit.intent.finalFile)).ino).not.toBe(unit.intent.inode)
				} else await unlink(unit.intent.stageFile)
				await reopen(state)
				const before = await preservedState(state)
				await expect(publishJournaledCreateArtifacts(state.repo, state.input)).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await preservedState(state)).toEqual(before)
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('holds missing recorded stage or final artifacts without recreating either', async () => {
		for (const missing of ['both', 'intent-stage', 'receipt-final'] as const) {
			const state = await fixture()
			try {
				await publishing(state)
				const staged = await recordPhysicalIntent(state, 'spec')
				if (missing !== 'both') await link(staged.intent.stageFile, staged.intent.finalFile)
				if (missing === 'receipt-final') {
					await recordPhysicalReceipt(state, staged.intent)
					await unlink(staged.intent.finalFile)
				} else await unlink(staged.intent.stageFile)
				await reopen(state)
				const before = await preservedState(state)
				await expect(publishJournaledCreateArtifacts(state.repo, state.input)).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await preservedState(state)).toEqual(before)
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('admits and detaches runtime and all inputs before the first await or effect', async () => {
		const state = await fixture()
		try {
			const before = await preservedState(state)
			for (const invalid of [null, { ...runtime, extra: true }, { ...runtime, nodeExecutable: '/bad\nnode' }]) {
				await expect(publishJournaledCreateArtifacts(state.repo, { ...state.input, runtime: invalid })).rejects.toMatchObject({
					code: 'operation-conflict',
				})
				expect(await preservedState(state)).toEqual(before)
			}
			const promise = publishJournaledCreateArtifacts(state.repo, state.input)
			state.input.runtime.nodeExecutable = '/changed/node'
			state.input.privateUnitRoot = '/changed/units'
			state.input.claimId = randomUUID()
			const result = await promise
			expect(result.unitReceipt.runtime).toEqual(runtime)
			expect(result.unitReceipt.unitFile).toContain(`${state.root}/units/`)
			expect(result.unitReceipt.claimId).toBe(claimId)
			state.input.privateUnitRoot = join(state.root, 'units')
		} finally {
			await closeFixture(state)
		}
	})

	test('journal CAS replays exact lost responses and refuses changed intent, receipt, other artifact, or phase', async () => {
		const state = await fixture()
		try {
			await publishing(state)
			const staged = await recordPhysicalIntent(state, 'spec')
			await reopen(state)
			let before = await preservedState(state)
			expect((await state.repo.recordCreatePublicationArtifact(staged.transition)).replayed).toBe(true)
			expect(await preservedState(state)).toEqual(before)
			const current = (await state.repo.readExistingCreateEffectClaim(requestId, claimId)).claim
			for (const invalid of [
				{ ...staged.transition, intent: { ...staged.intent, extra: true } },
				{ ...staged.transition, intent: { ...staged.intent, stageId: 'bad' } },
				{ ...staged.transition, intent: { ...staged.intent, stageFile: join(staged.intent.root, '.foreign') } },
				{ ...staged.transition, intent: { ...staged.intent, root: `${staged.intent.root}/../specs` } },
				{ ...staged.transition, intent: { ...staged.intent, claimId: randomUUID() } },
				{ ...staged.transition, intent: { ...staged.intent, device: -1 } },
				{ ...staged.transition, intent: { ...staged.intent, sha256: 'A'.repeat(64) } },
				{ ...staged.transition, expectedClaim: current, intent: { ...staged.intent, inode: staged.intent.inode + 1 } },
				{ ...staged.transition, expectedClaim: { ...current, phase: 'claimed' } },
				{
					...staged.transition,
					receipt: {
						finalFile: staged.intent.finalFile,
						sha256: staged.intent.sha256,
						size: staged.intent.size,
						device: staged.intent.device,
						inode: staged.intent.inode,
					},
				},
			]) {
				await expect(state.repo.recordCreatePublicationArtifact(invalid)).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await preservedState(state)).toEqual(before)
			}
			await link(staged.intent.stageFile, staged.intent.finalFile)
			const receiptTransition = await recordPhysicalReceipt(state, staged.intent)
			await reopen(state)
			before = await preservedState(state)
			expect((await state.repo.recordCreatePublicationArtifact(receiptTransition)).replayed).toBe(true)
			expect(await preservedState(state)).toEqual(before)
			await expect(state.repo.recordCreatePublicationArtifact(staged.transition)).rejects.toMatchObject({ code: 'stale-operation' })
			expect(await preservedState(state)).toEqual(before)
			const beforeUnit = (await state.repo.readExistingCreateEffectClaim(requestId, claimId)).claim
			await unlink(staged.intent.stageFile)
			const unitStage = await recordPhysicalIntent(state, 'unit')
			before = await preservedState(state)
			await expect(
				state.repo.recordCreatePublicationArtifact({ ...receiptTransition, expectedClaim: beforeUnit }),
			).rejects.toMatchObject({ code: 'stale-operation' })
			await expect(
				state.repo.recordCreatePublicationArtifact({
					...receiptTransition,
					expectedClaim: (await state.repo.readExistingCreateEffectClaim(requestId, claimId)).claim,
					receipt: { ...receiptTransition.receipt, inode: receiptTransition.receipt.inode + 1 },
				}),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await preservedState(state)).toEqual(before)
			expect((await state.repo.recordCreatePublicationArtifact(unitStage.transition)).replayed).toBe(true)
			await publishJournaledCreateArtifacts(state.repo, state.input)
			before = await preservedState(state)
			await expect(state.repo.recordCreatePublicationArtifact(receiptTransition)).rejects.toMatchObject({ code: 'stale-operation' })
			await expect(state.repo.markCompleted(requestId, 'pending', { result: 'declared' })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			expect(await preservedState(state)).toEqual(before)
		} finally {
			await closeFixture(state)
		}
	})

	test('unjournaled stages never authorize recovery or scanning and incomplete journal cannot advance to published', async () => {
		const state = await fixture()
		try {
			await publishing(state)
			const { bytes, finalFile } = await artifactBytes(state, 'spec')
			const unknownStage = join(state.input.privateSpecRoot, `.${finalFile.split('/').at(-1)}.stage.${randomUUID()}`)
			await writeFile(unknownStage, bytes, { flag: 'wx', mode: 0o600 })
			const unknown = await lstat(unknownStage)
			const staged = await recordPhysicalIntent(state, 'spec')
			const before = await preservedState(state)
			await expect(
				state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'publishing', nextPhase: 'published' }),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await preservedState(state)).toEqual(before)
			await publishJournaledCreateArtifacts(state.repo, state.input)
			expect((await lstat(unknownStage)).ino).toBe(unknown.ino)
			expect(await readFile(unknownStage)).toEqual(bytes)
			expect((await lstat(finalFile)).ino).toBe(staged.intent.inode)
			expect((await lstat(finalFile)).ino).not.toBe(unknown.ino)
		} finally {
			await closeFixture(state)
		}
	})

	test('recorded stage digest mismatch and unsafe permissions are held without cleanup', async () => {
		for (const change of ['bytes', 'mode'] as const) {
			const state = await fixture()
			try {
				await publishing(state)
				const staged = await recordPhysicalIntent(state, 'spec')
				if (change === 'bytes') await writeFile(staged.intent.stageFile, Buffer.alloc(staged.bytes.length, 0x20))
				else await chmod(staged.intent.stageFile, 0o640)
				await reopen(state)
				const before = await preservedState(state)
				await expect(publishJournaledCreateArtifacts(state.repo, state.input)).rejects.toMatchObject({
					code: change === 'mode' ? 'permission-denied' : 'operation-conflict',
				})
				expect(await preservedState(state)).toEqual(before)
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('schema admits bounded optional journals without own undefined or altering legacy claims', async () => {
		const state = await fixture()
		try {
			const claimed = await state.repo.claimCreateEffect(requestId, claimId)
			expect(Object.keys(claimed.claim)).toEqual(['requestId', 'claimId', 'result', 'payloadDigest', 'phase'])
			expect(Object.hasOwn(readCreateEffectClaim(claimed.claim)!, 'journal')).toBe(false)
			expect(readCreateEffectClaim({ ...claimed.claim, journal: undefined })).toBeNull()
			await publishing(state)
			const staged = await recordPhysicalIntent(state, 'spec')
			const admitted = (await state.repo.readExistingCreateEffectClaim(requestId, claimId)).claim
			expect(Object.keys(admitted.journal!.spec)).toEqual(['intent'])
			expect(Object.hasOwn(admitted.journal!.spec, 'receipt')).toBe(false)
			for (const journal of [
				{},
				{ spec: undefined },
				{ unit: { intent: staged.intent } },
				{ spec: { intent: staged.intent, receipt: undefined } },
				{ spec: { intent: { ...staged.intent, injected: true } } },
				{ spec: { intent: staged.intent }, extra: true },
			])
				expect(readCreateEffectClaim({ ...admitted, journal })).toBeNull()
		} finally {
			await closeFixture(state)
		}
	})

	test('refuses stale current generation and malformed persisted journals after reopen without effects', async () => {
		for (const changed of ['generation', 'journal'] as const) {
			const state = await fixture()
			try {
				await publishing(state)
				await recordPhysicalIntent(state, 'spec')
				await state.repo.close()
				const rows = JSON.parse(await readFile(state.stateFile, 'utf8')) as Record<string, Record<string, Record<string, unknown>>>
				const operation = rows.trowelJobOperation![requestId]!
				if (changed === 'generation') rows.trowelJob![operation.jobId as string]!.generation = 1
				else (operation.outcome as { journal: unknown }).journal = { spec: { intent: { unexpected: true } } }
				await writeFile(state.stateFile, JSON.stringify(rows), { mode: 0o600 })
				await reopen(state)
				const before = await preservedState(state)
				await expect(publishJournaledCreateArtifacts(state.repo, state.input)).rejects.toMatchObject({
					code: changed === 'generation' ? 'stale-operation' : 'store-corrupt',
				})
				expect(await preservedState(state)).toEqual(before)
			} finally {
				await closeFixture(state)
			}
		}
	})

	test('refuses foreign roots, changed runtime, and unjournaled final adoption without changing recorded state', async () => {
		const state = await fixture()
		try {
			await publishing(state)
			const staged = await recordPhysicalIntent(state, 'spec')
			const otherRoot = join(state.root, 'other-specs')
			await mkdir(otherRoot, { mode: 0o700 })
			const before = await preservedState(state)
			for (const input of [
				{ ...state.input, privateSpecRoot: otherRoot },
				{ ...state.input, runtime: { ...runtime, tsxLoader: '/changed/loader' } },
				{ ...state.input, claimId: randomUUID() },
			]) {
				await expect(publishJournaledCreateArtifacts(state.repo, input)).rejects.toMatchObject({ code: 'operation-conflict' })
				expect(await preservedState(state)).toEqual(before)
			}
			await link(staged.intent.stageFile, staged.intent.finalFile)
			await recordPhysicalReceipt(state, staged.intent)
			await unlink(staged.intent.stageFile)
			const unit = await artifactBytes(state, 'unit')
			await writeFile(unit.finalFile, unit.bytes, { mode: 0o600, flag: 'wx' })
			const noAdoption = await preservedState(state)
			await expect(publishJournaledCreateArtifacts(state.repo, state.input)).rejects.toMatchObject({ code: 'operation-conflict' })
			expect(await preservedState(state)).toEqual(noAdoption)
		} finally {
			await closeFixture(state)
		}
	})

	for (const [expectedPhase, nextPhase] of [
		['published', 'reloading'],
		['reloading', 'reloaded'],
	] as const) {
		describe(`later phase ${nextPhase}`, () => {
			let state: Fixture
			let published: Awaited<ReturnType<typeof publishJournaledCreateArtifacts>>
			let journal: Awaited<ReturnType<Fixture['repo']['readExistingCreateEffectClaim']>>['claim']['journal']
			let lifecycle: { run: (work: () => Promise<void>) => Promise<void>; cleanup: () => Promise<void> }

			beforeEach(({ onTestFinished }) => {
				const root = join(process.env.TMPDIR ?? tmpdir(), `trowel-create-recovery-${randomUUID()}`)
				const stateFile = join(root, 'state.json')
				const privateSpecRoot = join(root, 'specs')
				const privateUnitRoot = join(root, 'units')
				let ownsRoot = false
				let repo: Fixture['repo'] | undefined
				let body: Promise<void> | undefined
				let cleanup: Promise<void> | undefined
				const drainAndCleanup = () =>
					(cleanup ??= (async () => {
						const started = performance.now()
						await Promise.allSettled([preparation, body])
						if (performance.now() - started >= 10000)
							throw new Error(`Owned work did not drain within the cleanup hook deadline; preserved fixture '${root}'.`)
						await (state?.repo ?? repo)?.close()
						if (performance.now() - started >= 10000)
							throw new Error(`Repository close exceeded the cleanup hook deadline; preserved fixture '${root}'.`)
						if (ownsRoot) await rm(root, { recursive: true, force: true })
					})())
				onTestFinished(drainAndCleanup, 10000)
				lifecycle = { run: (work) => (body = work()), cleanup: drainAndCleanup }
				const preparation = (async () => {
					await mkdir(root, { mode: 0o700 })
					ownsRoot = true
					await mkdir(privateSpecRoot, { mode: 0o700 })
					await mkdir(privateUnitRoot, { mode: 0o700 })
					repo = await openJobsRepository({ stateFile, initialize: true })
					state = {
						root,
						stateFile,
						repo,
						input: { requestId, claimId, privateSpecRoot, privateUnitRoot, runtime: { ...runtime } },
					}
					await repo.create('default', { name: 'recover-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }, requestId)
					published = await publishJournaledCreateArtifacts(repo, state.input)
					journal = (await repo.readExistingCreateEffectClaim(requestId, claimId)).claim.journal
					if (expectedPhase === 'reloading')
						await repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase: 'published', nextPhase: 'reloading' })
				})()
				return preparation
			}, 10000)

			afterEach(() => lifecycle.cleanup(), 10000)

			test(
				`preserves journal metadata across accepted ${nextPhase} phase and replays read-only`,
				({ expect }) =>
					lifecycle.run(async () => {
						await state.repo.advanceCreateEffectPhase({ requestId, claimId, expectedPhase, nextPhase })
						await reopen(state)
						const claim = (await state.repo.readExistingCreateEffectClaim(requestId, claimId)).claim
						expect(claim.phase).toBe(nextPhase)
						expect(claim.journal).toEqual(journal)
						const before = await preservedState(state)
						expect(await publishJournaledCreateArtifacts(state.repo, state.input)).toEqual({
							specReceipt: { ...published.specReceipt, replayed: true },
							unitReceipt: { ...published.unitReceipt, replayed: true },
						})
						expect(await preservedState(state)).toEqual(before)
					}),
				5000,
			)
		})
	}

	test('publishes both physical artifacts and durable receipts without replay work', async () => {
		const state = await fixture()
		try {
			const first = await publishJournaledCreateArtifacts(state.repo, state.input)
			const admitted = await state.repo.readExistingCreateEffectClaim(requestId, claimId)
			expect(admitted.claim.phase).toBe('published')
			expect(admitted.claim.journal?.spec.receipt).toMatchObject({
				device: first.specReceipt.device,
				inode: first.specReceipt.inode,
				sha256: first.specReceipt.sha256,
			})
			expect(admitted.claim.journal?.unit?.receipt).toMatchObject({
				device: first.unitReceipt.device,
				inode: first.unitReceipt.inode,
				sha256: first.unitReceipt.sha256,
			})
			const spec = JSON.parse(await readFile(first.specReceipt.specFile, 'utf8')) as { claim: Record<string, unknown> }
			expect(Object.keys(spec.claim)).toEqual(['requestId', 'claimId', 'result', 'payloadDigest', 'phase'])
			expect(spec.claim.phase).toBe('claimed')
			expect(await readdir(state.input.privateSpecRoot)).toEqual([first.specReceipt.specFile.split('/').at(-1)])
			expect(await readdir(state.input.privateUnitRoot)).toEqual([first.unitReceipt.unitName])
		} finally {
			await closeFixture(state)
		}
	})

	describe('reopened publication replay', () => {
		let state: Fixture
		let first: Awaited<ReturnType<typeof publishJournaledCreateArtifacts>>
		let before: Buffer
		let root: string
		let stateFile: string
		let repo: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		let repoClosed: boolean
		let preparation: Promise<void> | undefined
		let body: Promise<void> | undefined
		let cleanup: Promise<void> | undefined

		beforeEach(async ({ onTestFinished }) => {
			root = ''
			stateFile = ''
			repo = undefined
			repoClosed = true
			preparation = undefined
			body = undefined
			cleanup = undefined
			const drainAndCleanup = () =>
				(cleanup ??= (async () => {
					await Promise.allSettled([preparation, body].filter((work): work is Promise<void> => work !== undefined))
					if (repo && !repoClosed) {
						await repo.close()
						repo = undefined
						repoClosed = true
					}
					if (root && repoClosed) await rm(root, { recursive: true, force: true })
				})())
			onTestFinished(drainAndCleanup, 10_000)
			preparation = (async () => {
				root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-create-replay-'))
				stateFile = join(root, 'state.json')
				const privateSpecRoot = join(root, 'specs')
				const privateUnitRoot = join(root, 'units')
				await mkdir(privateSpecRoot, { mode: 0o700 })
				await mkdir(privateUnitRoot, { mode: 0o700 })
				repo = await openJobsRepository({ stateFile, initialize: true })
				repoClosed = false
				state = {
					root,
					stateFile,
					repo,
					input: { requestId, claimId, privateSpecRoot, privateUnitRoot, runtime: { ...runtime } },
				}
				await repo.create('default', { name: 'recover-worker', command: 'true', cwd: '/', env: {}, secretFiles: [] }, requestId)
				first = await publishJournaledCreateArtifacts(repo, state.input)
				await repo.close()
				repo = undefined
				repoClosed = true
				state.repo = await openJobsRepository({ stateFile })
				repo = state.repo
				repoClosed = false
				before = await readFile(stateFile)
			})()
			await preparation
		}, 10_000)

		test('reopens and read-only replays publication receipts with identical inodes and state bytes', async () => {
			body = (async () => {
				const admitted = await state.repo.readExistingCreateEffectClaim(requestId, claimId)
				expect(admitted.claim.phase).toBe('published')
				expect(admitted.claim.journal?.spec.receipt).toMatchObject({
					inode: first.specReceipt.inode,
					device: first.specReceipt.device,
					sha256: first.specReceipt.sha256,
				})
				expect(admitted.claim.journal?.unit?.receipt).toMatchObject({
					inode: first.unitReceipt.inode,
					device: first.unitReceipt.device,
					sha256: first.unitReceipt.sha256,
				})
				expect(await readdir(state.input.privateSpecRoot)).toEqual([first.specReceipt.specFile.split('/').at(-1)])
				expect(await readdir(state.input.privateUnitRoot)).toEqual([first.unitReceipt.unitName])
				const replay = await publishJournaledCreateArtifacts(state.repo, state.input)
				expect(replay).toEqual({
					specReceipt: { ...first.specReceipt, replayed: true },
					unitReceipt: { ...first.unitReceipt, replayed: true },
				})
				expect(await readFile(state.stateFile)).toEqual(before)
				expect((await lstat(first.specReceipt.specFile)).ino).toBe(first.specReceipt.inode)
			})()
			await body
		})
	})
})
