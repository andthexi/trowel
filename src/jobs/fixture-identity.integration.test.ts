import { createHash } from 'node:crypto'
import { chmod, link, lstat, mkdir, mkdtemp, readFile, readdir, rename, rm, symlink, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'

import { describe, expect, onTestFinished, test } from 'vitest'

import { admitDisposableJobsFixture, type FixtureAdmissionObservations } from './fixture-identity.ts'

const expectationPath = '/etc/trowel-fixture/expectation.json'
const markerPath = '/run/trowel-fixture/identity.json'
const manifestName = 'je-source-manifest.json'
const systemBusPath = '/run/dbus/system_bus_socket'
const runId = 'a1000000-0000-4000-8000-000000000001'
const bootId = 'a1000000-0000-4000-8000-000000000002'
const hostMachineId = '0'.repeat(31) + '1'
const guestMachineId = '0'.repeat(31) + '2'
const nonce = 'c'.repeat(64)

type FixtureResources = {
	layout: string
	servers: Array<{ close: () => Promise<void>; path: string }>
	pending: Promise<unknown>[]
}

function retain<T>(resources: FixtureResources, promise: Promise<T>): Promise<T> {
	resources.pending.push(promise)
	void promise.catch(() => undefined)
	return promise
}

async function closeServer(server: { close: () => Promise<void>; path: string }): Promise<void> {
	await server.close()
	await rm(server.path, { force: true })
}

async function closeFixture(resources: FixtureResources): Promise<void> {
	await Promise.allSettled(resources.pending)
	for (const server of resources.servers) await closeServer(server)
	if (resources.layout) await rm(resources.layout, { recursive: true, force: true })
}

async function makeSocket(path: string, resources: FixtureResources): Promise<void> {
	await mkdir(dirname(path), { recursive: true, mode: 0o755 })
	const server = createServer()
	const listening = new Promise<void>((resolve, reject) => {
		server.once('error', reject)
		server.listen(path, resolve)
	})
	const owned = {
		path,
		close: async () => await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve()))),
	}
	resources.servers.push(owned)
	await listening
}

function withFixture(body: (resources: FixtureResources) => Promise<void>): Promise<void> {
	const resources: FixtureResources = { layout: '', servers: [], pending: [] }
	onTestFinished(async () => await closeFixture(resources))
	return retain(
		resources,
		(async () => {
			resources.layout = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-fixture-identity-'))
			await body(resources)
		})(),
	)
}

async function putJson(path: string, value: unknown, mode: number): Promise<void> {
	await mkdir(dirname(path), { recursive: true })
	await writeFile(path, JSON.stringify(value), { mode })
	await chmod(path, mode)
}

async function preparedFixture(resources: FixtureResources): Promise<{
	layout: string
	source: string
	store: string
	output: string
	expectation: Record<string, unknown>
	marker: Record<string, unknown>
	observations: FixtureAdmissionObservations
}> {
	const layout = resources.layout
	const physical = (logical: string) => join(layout, logical.slice(1))
	const source = physical('/mnt/accepted')
	const store = physical('/var/lib/trowel-store')
	const output = physical('/var/lib/trowel-output')
	const uid = process.getuid?.() ?? 0
	for (const [path, mode] of [
		['/etc', 0o755],
		['/etc/trowel-fixture', 0o755],
		['/run', 0o755],
		['/run/trowel-fixture', 0o755],
		['/run/user', 0o755],
		[`/run/user/${uid}`, 0o700],
		['/run/dbus', 0o755],
	] as const) {
		await mkdir(physical(path), { recursive: true, mode })
		await chmod(physical(path), mode)
	}
	await mkdir(source, { recursive: true, mode: 0o755 })
	await mkdir(store, { recursive: true, mode: 0o700 })
	await mkdir(output, { recursive: true, mode: 0o700 })
	await chmod(source, 0o755)
	await chmod(store, 0o700)
	await chmod(output, 0o700)
	const sourceFile = join(source, 'jobs.ts')
	const sourceBytes = Buffer.from('export const fixedFixture = true;\n')
	const fileDigest = createHash('sha256').update(sourceBytes).digest('hex')
	await writeFile(sourceFile, sourceBytes, { mode: 0o644 })
	await chmod(sourceFile, 0o644)
	await putJson(join(source, manifestName), { 'jobs.ts': fileDigest }, 0o644)

	const userBusPath = `/run/user/${uid}/bus`
	const expectation = {
		run: runId,
		nonce,
		hostMachineId,
		guestMachineId,
		allowedBootIds: [bootId],
		fixtureUid: uid,
		sourcePath: '/mnt/accepted',
		sourceDigest: createHash('sha256')
			.update(Buffer.from([0, 0, 0, 7]))
			.update(Buffer.from('jobs.ts'))
			.update(Buffer.from(fileDigest, 'hex'))
			.digest('hex'),
		storePath: '/var/lib/trowel-store',
		outputPath: '/var/lib/trowel-output',
		userBusPath,
		systemBusPath,
	}
	const marker = {
		format: 'trowel-je-fixture-identity-v1',
		run: runId,
		nonce,
		machineId: guestMachineId,
		bootId,
		fixtureUid: uid,
		sourcePath: expectation.sourcePath,
		sourceDigest: expectation.sourceDigest,
		storePath: expectation.storePath,
		outputPath: expectation.outputPath,
		userBusPath,
		systemBusPath,
	}
	await putJson(physical(expectationPath), expectation, 0o644)
	await putJson(physical(markerPath), marker, 0o644)
	await makeSocket(physical(userBusPath), resources)
	await makeSocket(physical(systemBusPath), resources)

	const rootOwnedPaths = [
		physical('/etc'),
		physical('/etc/trowel-fixture'),
		physical(expectationPath),
		physical('/run'),
		physical('/run/trowel-fixture'),
		physical(markerPath),
		physical('/run/user'),
		physical('/run/dbus'),
		physical(systemBusPath),
		source,
		sourceFile,
		join(source, manifestName),
	]
	const observations: FixtureAdmissionObservations = {
		readonlyMount: async (observedPath) => observedPath === source,
		permissionUid: (observedPath, info) => {
			if (rootOwnedPaths.includes(observedPath)) return 0
			if (observedPath === physical(`/run/user/${uid}`) || observedPath === physical(userBusPath)) return uid
			return info.uid
		},
	}
	return { layout, source, store, output, expectation, marker, observations }
}

type PreparedFixture = Awaited<ReturnType<typeof preparedFixture>>

function admitFixture(resources: FixtureResources, fixture: PreparedFixture) {
	return retain(
		resources,
		admitDisposableJobsFixture({
			machineId: guestMachineId,
			bootId,
			uid: process.getuid?.() ?? -1,
			layoutRoot: fixture.layout,
			observations: fixture.observations,
		}),
	)
}

async function bindSourceEntries(fixture: PreparedFixture, entries: Record<string, Buffer>): Promise<void> {
	const manifest: Record<string, string> = {
		'jobs.ts': createHash('sha256')
			.update(await readFile(join(fixture.source, 'jobs.ts')))
			.digest('hex'),
	}
	for (const [name, bytes] of Object.entries(entries)) {
		const path = join(fixture.source, name)
		await mkdir(dirname(path), { recursive: true, mode: 0o755 })
		await writeFile(path, bytes, { mode: 0o644 })
		await chmod(path, 0o644)
		manifest[name] = createHash('sha256').update(bytes).digest('hex')
	}
	const digest = createHash('sha256')
	for (const [name, hash] of Object.entries(manifest).sort(([left], [right]) => Buffer.compare(Buffer.from(left), Buffer.from(right)))) {
		const encoded = Buffer.from(name)
		const length = Buffer.alloc(4)
		length.writeUInt32BE(encoded.length)
		digest.update(length).update(encoded).update(Buffer.from(hash, 'hex'))
	}
	fixture.expectation.sourceDigest = digest.digest('hex')
	fixture.marker.sourceDigest = fixture.expectation.sourceDigest
	await putJson(join(fixture.source, manifestName), manifest, 0o644)
	await putJson(join(fixture.layout, expectationPath.slice(1)), fixture.expectation, 0o644)
	await putJson(join(fixture.layout, markerPath.slice(1)), fixture.marker, 0o644)
	const previousUid = fixture.observations.permissionUid!
	const entryPaths = Object.keys(entries).map((name) => join(fixture.source, name))
	fixture.observations = {
		...fixture.observations,
		permissionUid: (path, info) => (entryPaths.includes(path) ? 0 : previousUid(path, info)),
	}
}

function rawSiblingPath(directory: string): Buffer {
	return Buffer.concat([Buffer.from(directory), Buffer.from('/'), Buffer.from([0xff]), Buffer.from('.ts')])
}

function corruptReplacementBytes(bytes: Buffer): Buffer {
	const replacement = Buffer.from('\ufffd')
	const index = bytes.indexOf(replacement)
	expect(index).toBeGreaterThanOrEqual(0)
	return Buffer.concat([bytes.subarray(0, index), Buffer.from([0xff]), bytes.subarray(index + replacement.length)])
}

describe('parent-bound disposable fixture admission', () => {
	test('admits a real isolated marker, source manifest, directories, and local Unix sockets', async () => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			const admitted = await retain(
				resources,
				admitDisposableJobsFixture({
					machineId: guestMachineId,
					bootId,
					uid: process.getuid?.() ?? -1,
					layoutRoot: fixture.layout,
					observations: fixture.observations,
				}),
			)
			expect(admitted).toEqual({
				run: runId,
				fixtureUid: process.getuid?.(),
				sourcePath: '/mnt/accepted',
				storePath: '/var/lib/trowel-store',
				outputPath: '/var/lib/trowel-output',
				userBusPath: `/run/user/${process.getuid?.()}/bus`,
			})
			expect((await lstat(join(fixture.layout, markerPath.slice(1)))).isFile()).toBe(true)
			expect((await lstat(join(fixture.layout, systemBusPath.slice(1)))).isSocket()).toBe(true)
		})
	})

	test('refuses marker, physical source, read-only observation, and path-set drift', async () => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			const admit = (observations = fixture.observations) =>
				retain(
					resources,
					admitDisposableJobsFixture({
						machineId: guestMachineId,
						bootId,
						uid: process.getuid?.() ?? -1,
						layoutRoot: fixture.layout,
						observations,
					}),
				)
			await expect(admit()).resolves.toMatchObject({ run: runId })
			await putJson(
				join(fixture.layout, markerPath.slice(1)),
				{ ...fixture.marker, run: 'b1000000-0000-4000-8000-000000000001' },
				0o644,
			)
			await expect(admit()).rejects.toMatchObject({ code: 'operation-conflict' })
			await putJson(join(fixture.layout, markerPath.slice(1)), fixture.marker, 0o644)
			await writeFile(join(fixture.source, 'unlisted.ts'), 'not in manifest', { mode: 0o644 })
			await expect(
				admit({
					...fixture.observations,
					permissionUid: (path, info) =>
						path === join(fixture.source, 'unlisted.ts') ? 0 : fixture.observations.permissionUid!(path, info),
				}),
			).rejects.toMatchObject({
				code: 'operation-conflict',
				message: 'Accepted source snapshot differs from its exact manifest file set.',
			})
			await rm(join(fixture.source, 'unlisted.ts'))
			await writeFile(join(fixture.source, 'jobs.ts'), 'changed source', { mode: 0o644 })
			await expect(admit()).rejects.toMatchObject({
				code: 'operation-conflict',
				message: 'Accepted source file digest mismatch: jobs.ts',
			})
			await writeFile(join(fixture.source, 'jobs.ts'), 'export const fixedFixture = true;\n', { mode: 0o644 })
			await expect(admit({ ...fixture.observations, readonlyMount: () => false })).rejects.toMatchObject({
				code: 'operation-conflict',
			})
			const changedExpectation = { ...fixture.expectation, sourcePath: '/mnt/changed' }
			await putJson(join(fixture.layout, expectationPath.slice(1)), changedExpectation, 0o644)
			await putJson(join(fixture.layout, markerPath.slice(1)), { ...fixture.marker, sourcePath: '/mnt/changed' }, 0o644)
			await expect(admit()).rejects.toThrow('Required fixture path is missing or unreadable.')
		})
	})

	test('preserves valid Unicode source names, Python codepoint ordering, and arbitrary binary file contents', async () => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			await bindSourceEntries(fixture, {
				'\ufffd.ts': Buffer.from([0xff, 0, 0xfe]),
				'\ue000.ts': Buffer.from('bmp'),
				'\u{10000}.ts': Buffer.from('supplementary'),
				'e\u0301.ts': Buffer.from('decomposed'),
				'\u00e9.ts': Buffer.from('composed'),
				'\ufeff.ts': Buffer.from('leading bom name'),
				'nested/\ufffd.ts': Buffer.from('nested replacement'),
				'nested/\u{1f600}.ts': Buffer.from('nested supplementary'),
			})
			expect(fixture.expectation.sourceDigest).toBe('00a8284c502824f6db6dab95ba67c920a36b7d4330d8a08f2d9630aca3c61893')
			await expect(admitFixture(resources, fixture)).resolves.toMatchObject({ run: runId })
			expect(await readFile(join(fixture.source, '\ufffd.ts'))).toEqual(Buffer.from([0xff, 0, 0xfe]))
		})
	})

	test.each([
		{ parent: '', validDirectory: false, rawDirectory: false },
		{ parent: 'nested', validDirectory: false, rawDirectory: false },
		{ parent: '', validDirectory: true, rawDirectory: true },
		{ parent: 'nested', validDirectory: true, rawDirectory: true },
		{ parent: '', validDirectory: false, rawDirectory: true },
		{ parent: '', validDirectory: true, rawDirectory: false },
	])(
		'refuses distinct raw-byte sibling collision $parent validDirectory=$validDirectory rawDirectory=$rawDirectory',
		async ({ parent, validDirectory, rawDirectory }) => {
			await withFixture(async (resources) => {
				expect(process.platform).toBe('linux')
				const fixture = await preparedFixture(resources)
				const name = [parent, '\ufffd.ts', ...(validDirectory ? ['entry.ts'] : [])].filter(Boolean).join('/')
				await bindSourceEntries(fixture, { [name]: Buffer.from('manifested Unicode source') })
				const directory = join(fixture.source, parent)
				const validPath = join(directory, '\ufffd.ts')
				if (validDirectory) await chmod(validPath, 0o755)
				await expect(admitFixture(resources, fixture)).resolves.toMatchObject({ run: runId })
				const rawPath = rawSiblingPath(directory)
				if (rawDirectory) {
					await mkdir(rawPath, { mode: 0o755 })
					await chmod(rawPath, 0o755)
				} else {
					await writeFile(rawPath, 'unmanifested raw-byte source', { mode: 0o644 })
					await chmod(rawPath, 0o644)
				}
				const validInfo = await lstat(validPath)
				const rawInfo = await lstat(rawPath)
				expect(rawInfo.ino).not.toBe(validInfo.ino)
				expect(rawInfo.uid).toBe(validInfo.uid)
				if (rawDirectory === validDirectory) expect(rawInfo.mode).toBe(validInfo.mode)
				const entries = await readdir(directory, { encoding: 'buffer', withFileTypes: true })
				expect(entries.filter((entry) => entry.name.equals(Buffer.from('\ufffd.ts')))).toHaveLength(1)
				expect(entries.filter((entry) => entry.name.equals(Buffer.concat([Buffer.from([0xff]), Buffer.from('.ts')])))).toHaveLength(
					1,
				)
				expect(entries.filter((entry) => entry.name.toString('utf8') === '\ufffd.ts')).toHaveLength(2)
				const previousUid = fixture.observations.permissionUid!
				fixture.observations = {
					...fixture.observations,
					permissionUid: (path, info) => (path === validPath ? 0 : previousUid(path, info)),
				}
				expect(fixture.observations.permissionUid!(rawPath.toString('utf8'), rawInfo)).toBe(0)
				await expect(admitFixture(resources, fixture)).rejects.toMatchObject({
					code: 'operation-conflict',
					message: 'Accepted source entry name is not valid UTF-8.',
				})
			})
		},
	)

	test.each([expectationPath, markerPath])('refuses invalid UTF-8 bytes in a bound identity path in %s', async (documentPath) => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			const storePath = '/var/lib/trowel-store-\ufffd'
			await rename(fixture.store, join(fixture.layout, storePath.slice(1)))
			fixture.expectation.storePath = storePath
			fixture.marker.storePath = storePath
			await putJson(join(fixture.layout, expectationPath.slice(1)), fixture.expectation, 0o644)
			await putJson(join(fixture.layout, markerPath.slice(1)), fixture.marker, 0o644)
			await expect(admitFixture(resources, fixture)).resolves.toMatchObject({ storePath })
			const document = join(fixture.layout, documentPath.slice(1))
			const malformed = corruptReplacementBytes(await readFile(document))
			await writeFile(document, malformed)
			expect(await readFile(document)).toEqual(malformed)
			await expect(admitFixture(resources, fixture)).rejects.toMatchObject({
				code: 'operation-conflict',
				message: 'Fixture identity document is malformed.',
			})
		})
	})

	test('refuses invalid UTF-8 bytes in a manifest key matching a valid replacement-character filename', async () => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			await bindSourceEntries(fixture, { '\ufffd.ts': Buffer.from('manifested replacement name') })
			await expect(admitFixture(resources, fixture)).resolves.toMatchObject({ run: runId })
			const document = join(fixture.source, manifestName)
			const malformed = corruptReplacementBytes(await readFile(document))
			await writeFile(document, malformed)
			expect(await readFile(document)).toEqual(malformed)
			await expect(admitFixture(resources, fixture)).rejects.toMatchObject({
				code: 'operation-conflict',
				message: 'Accepted source manifest is malformed.',
			})
		})
	})

	test.each(['\ud800', '\udfff'])('refuses a non-round-tripping escaped manifest path %j', async (surrogate) => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			await bindSourceEntries(fixture, { '\ufffd.ts': Buffer.from('manifested replacement name') })
			await expect(admitFixture(resources, fixture)).resolves.toMatchObject({ run: runId })
			const document = join(fixture.source, manifestName)
			const manifest = JSON.parse((await readFile(document)).toString('utf8')) as Record<string, string>
			manifest[`${surrogate}.ts`] = manifest['\ufffd.ts']!
			delete manifest['\ufffd.ts']
			await putJson(document, manifest, 0o644)
			await expect(admitFixture(resources, fixture)).rejects.toMatchObject({
				code: 'operation-conflict',
				message: 'Accepted source manifest does not match its fixed schema.',
			})
		})
	})

	test.each([expectationPath, markerPath, '/mnt/accepted/je-source-manifest.json'])(
		'preserves JSON BOM refusal in %s',
		async (documentPath) => {
			await withFixture(async (resources) => {
				const fixture = await preparedFixture(resources)
				await expect(admitFixture(resources, fixture)).resolves.toMatchObject({ run: runId })
				const document = join(fixture.layout, documentPath.slice(1))
				await writeFile(document, Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), await readFile(document)]))
				await expect(admitFixture(resources, fixture)).rejects.toMatchObject({
					code: 'operation-conflict',
					message: documentPath.startsWith('/mnt/')
						? 'Accepted source manifest is malformed.'
						: 'Fixture identity document is malformed.',
				})
			})
		},
	)

	test('rejects root-owned identity files with unsafe hard links and symlink leaves', async () => {
		await withFixture(async (resources) => {
			const fixture = await preparedFixture(resources)
			const marker = join(fixture.layout, markerPath.slice(1))
			const linkedMarker = join(dirname(marker), 'linked-identity.json')
			await link(marker, linkedMarker)
			await expect(
				retain(
					resources,
					admitDisposableJobsFixture({
						machineId: guestMachineId,
						bootId,
						uid: process.getuid?.() ?? -1,
						layoutRoot: fixture.layout,
						observations: fixture.observations,
					}),
				),
			).rejects.toMatchObject({ code: 'operation-conflict' })
			await rm(linkedMarker)
			await rm(marker)
			await symlink('missing-target', marker)
			await expect(
				retain(
					resources,
					admitDisposableJobsFixture({
						machineId: guestMachineId,
						bootId,
						uid: process.getuid?.() ?? -1,
						layoutRoot: fixture.layout,
						observations: fixture.observations,
					}),
				),
			).rejects.toMatchObject({ code: 'operation-conflict' })
		})
	})
})
