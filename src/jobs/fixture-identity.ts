import { createHash } from 'node:crypto'
import { constants } from 'node:fs'
import type { Stats } from 'node:fs'
import { lstat, open, readFile, readdir, realpath } from 'node:fs/promises'
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path'

import { PipeError, v } from 'valleyed'

import { jobsError } from './errors.ts'

const expectationPath = '/etc/trowel-fixture/expectation.json'
const markerPath = '/run/trowel-fixture/identity.json'
const manifestName = 'je-source-manifest.json'
const systemBusPath = '/run/dbus/system_bus_socket'
const maximumIdentityBytes = 64 * 1024
const maximumManifestBytes = 1024 * 1024
const maximumManifestEntries = 4096
const maximumSourceFiles = 8192
const maximumSourceDirectories = 4096
const maximumSourceFileBytes = 32 * 1024 * 1024
const maximumSourceBytes = 512 * 1024 * 1024
const maximumRelativePathBytes = 4096
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })

const canonicalPathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) =>
				value.length > 0 &&
				Buffer.byteLength(value, 'utf8') <= maximumRelativePathBytes &&
				value !== '/' &&
				isAbsolute(value) &&
				resolve(value) === value &&
				!value.includes('\0'),
			'must be a bounded canonical non-root absolute path',
		),
	)
const uuidPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value),
			'must be a canonical lowercase UUID',
		),
	)
const digestPipe = v.string().pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a lowercase SHA-256 digest'))
const machineIdPipe = v.string().pipe(v.custom((value) => /^[0-9a-f]{32}$/.test(value), 'must be 32 lowercase hexadecimal characters'))
const fixtureUidPipe = v
	.number()
	.pipe(v.int())
	.pipe(v.gte(1))
	.pipe(v.custom((value) => Number.isSafeInteger(value)))
const expectationKeys = [
	'run',
	'nonce',
	'hostMachineId',
	'guestMachineId',
	'allowedBootIds',
	'fixtureUid',
	'sourcePath',
	'sourceDigest',
	'storePath',
	'outputPath',
	'userBusPath',
	'systemBusPath',
] as const
const expectationPipe = v
	.merge(
		v.record(v.in(expectationKeys), v.any()),
		v.object({
			run: uuidPipe,
			nonce: digestPipe,
			hostMachineId: machineIdPipe,
			guestMachineId: machineIdPipe,
			allowedBootIds: v.array(uuidPipe).pipe(v.custom((ids) => ids.length > 0 && new Set(ids).size === ids.length)),
			fixtureUid: fixtureUidPipe,
			sourcePath: canonicalPathPipe,
			sourceDigest: digestPipe,
			storePath: canonicalPathPipe,
			outputPath: canonicalPathPipe,
			userBusPath: canonicalPathPipe,
			systemBusPath: canonicalPathPipe,
		}),
	)
	.pipe(
		v.custom((value) => {
			const protectedPaths = [value.sourcePath, value.storePath, value.outputPath]
			const overlaps = protectedPaths.some((first, index) =>
				protectedPaths
					.slice(index + 1)
					.some((second) => first === second || first.startsWith(`${second}/`) || second.startsWith(`${first}/`)),
			)
			return (
				value.hostMachineId !== value.guestMachineId &&
				!overlaps &&
				value.userBusPath === `/run/user/${value.fixtureUid}/bus` &&
				value.systemBusPath === systemBusPath
			)
		}, 'must bind distinct host/guest identities, non-overlapping paths, and fixed local bus sockets'),
	)
const markerKeys = [
	'format',
	'run',
	'nonce',
	'machineId',
	'bootId',
	'fixtureUid',
	'sourcePath',
	'sourceDigest',
	'storePath',
	'outputPath',
	'userBusPath',
	'systemBusPath',
] as const
const markerPipe = v.merge(
	v.record(v.in(markerKeys), v.any()),
	v.object({
		format: v.is('trowel-je-fixture-identity-v1' as const),
		run: uuidPipe,
		nonce: digestPipe,
		machineId: machineIdPipe,
		bootId: uuidPipe,
		fixtureUid: fixtureUidPipe,
		sourcePath: canonicalPathPipe,
		sourceDigest: digestPipe,
		storePath: canonicalPathPipe,
		outputPath: canonicalPathPipe,
		userBusPath: canonicalPathPipe,
		systemBusPath: canonicalPathPipe,
	}),
)
const currentObservationsPipe = v.merge(
	v.record(v.in(['machineId', 'bootId', 'uid'] as const), v.any()),
	v.object({ machineId: machineIdPipe, bootId: uuidPipe, uid: fixtureUidPipe }),
)
const relativeSourcePathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) =>
				value.length > 0 &&
				Buffer.byteLength(value, 'utf8') <= maximumRelativePathBytes &&
				Buffer.from(value, 'utf8').toString('utf8') === value &&
				!isAbsolute(value) &&
				!value.includes('\0') &&
				!value.split('/').some((part) => part === '' || part === '.' || part === '..'),
			'must be a bounded canonical relative source path',
		),
	)
const sourceManifestPipe = v
	.record(relativeSourcePathPipe, digestPipe)
	.pipe(v.custom((entries) => Object.keys(entries).length > 0 && Object.keys(entries).length <= maximumManifestEntries))
const compiledExpectationPipe = v.compile(expectationPipe, { allErrors: true })
const compiledMarkerPipe = v.compile(markerPipe, { allErrors: true })
const compiledCurrentObservationsPipe = v.compile(currentObservationsPipe, { allErrors: true })
const compiledSourceManifestPipe = v.compile(sourceManifestPipe, { allErrors: true })

type FixtureExpectation = import('valleyed').PipeOutput<typeof expectationPipe>
type FixtureMarker = import('valleyed').PipeOutput<typeof markerPipe>
type CurrentObservations = import('valleyed').PipeOutput<typeof currentObservationsPipe>

export type AdmittedJobsFixture = Readonly<{
	run: string
	fixtureUid: number
	sourcePath: string
	storePath: string
	outputPath: string
	userBusPath: string
}>

export type FixtureAdmissionObservations = Readonly<{
	readonlyMount?: (path: string) => boolean | Promise<boolean>
	permissionUid?: (path: string, info: Stats) => number
}>

export type FixtureAdmissionInput = Readonly<{
	machineId: string
	bootId: string
	uid: number
	layoutRoot?: string
	observations?: FixtureAdmissionObservations
}>

type AdmissionContext = Readonly<{
	layoutRoot?: string
	permissionUid: (path: string, info: Stats) => number
}>

function fail(message: string, cause?: unknown): never {
	throw jobsError('operation-conflict', message, cause)
}

function parseWith<T>(compiled: ReturnType<typeof v.compile>, value: unknown, label: string): T {
	const result = compiled(value)
	if (result instanceof PipeError) fail(`${label} does not match its fixed schema.`)
	return result as T
}

function physicalPath(path: string, context: AdmissionContext): string {
	return context.layoutRoot ? join(context.layoutRoot, path.slice(1)) : path
}

async function checkPath(path: string, context: AdmissionContext, includeLeaf: boolean): Promise<Stats> {
	if (!isAbsolute(path)) fail('Fixture path is not absolute.')
	const physical = physicalPath(path, context)
	const root = context.layoutRoot ?? '/'
	const rootInfo = await lstat(root).catch((error: unknown) => fail('Fixture layout root is missing or unreadable.', error))
	if (!rootInfo.isDirectory() || rootInfo.isSymbolicLink() || (await realpath(root)) !== root)
		fail('Fixture layout root is not a stable physical directory.')
	const parts = path.split(sep).filter(Boolean)
	let current = root
	let result = rootInfo
	const limit = includeLeaf ? parts.length : parts.length - 1
	for (let index = 0; index < limit; index += 1) {
		current = current === '/' ? `/${parts[index]}` : `${current}/${parts[index]}`
		result = await lstat(current).catch((error: unknown) => fail('Required fixture path is missing or unreadable.', error))
		if (result.isSymbolicLink()) fail('Fixture path contains a symbolic link.')
		if (index < limit - 1 && !result.isDirectory()) fail('Fixture path ancestor is not a directory.')
	}
	if (includeLeaf && physical === root) return rootInfo
	return result
}

async function pathLeaf(path: string, context: AdmissionContext): Promise<{ physical: string; info: Stats }> {
	await checkPath(path, context, false)
	const physical = physicalPath(path, context)
	const info = await lstat(physical).catch((error: unknown) => fail('Required fixture path is missing or unreadable.', error))
	if (info.isSymbolicLink()) fail('Fixture path contains a symbolic link.')
	return { physical, info }
}

function sameFileIdentity(left: Stats, right: Stats): boolean {
	return (
		left.dev === right.dev &&
		left.ino === right.ino &&
		left.mode === right.mode &&
		left.nlink === right.nlink &&
		left.size === right.size &&
		left.mtimeMs === right.mtimeMs &&
		left.ctimeMs === right.ctimeMs
	)
}

async function readBoundRegular(
	path: string,
	context: AdmissionContext,
	options: Readonly<{ owner: number; maximumBytes: number; exactMode?: number; singleLink?: boolean; label: string }>,
): Promise<Buffer> {
	if (!constants.O_NOFOLLOW) fail('No-follow file descriptor reads are unavailable on this platform.')
	const { physical, info: pathInfo } = await pathLeaf(path, context)
	if (!pathInfo.isFile() || context.permissionUid(physical, pathInfo) !== options.owner)
		fail(`${options.label} must be a regular file owned by its bound role.`)
	if (options.exactMode !== undefined && (pathInfo.mode & 0o7777) !== options.exactMode)
		fail(`${options.label} permissions differ from the fixed contract.`)
	if (options.singleLink && pathInfo.nlink !== 1) fail(`${options.label} must have exactly one hard link.`)
	if (pathInfo.size > options.maximumBytes) fail(`${options.label} exceeds its bounded input size.`)
	const flags = constants.O_RDONLY | constants.O_NOFOLLOW
	const handle = await open(physical, flags).catch((error: unknown) =>
		fail(`${options.label} could not be opened without following links.`, error),
	)
	try {
		const opened = await handle.stat()
		if (!opened.isFile() || !sameFileIdentity(pathInfo, opened) || context.permissionUid(physical, opened) !== options.owner)
			fail(`${options.label} descriptor differs from its observed physical file identity.`)
		const chunks: Buffer[] = []
		let total = 0
		while (true) {
			const chunk = Buffer.allocUnsafe(Math.min(64 * 1024, options.maximumBytes - total + 1))
			const { bytesRead } = await handle.read(chunk, 0, chunk.length, null)
			if (bytesRead === 0) break
			total += bytesRead
			if (total > options.maximumBytes) fail(`${options.label} exceeds its bounded input size.`)
			chunks.push(chunk.subarray(0, bytesRead))
		}
		const closedOver = await handle.stat()
		const repeatedPath = await lstat(physical).catch((error: unknown) => fail(`${options.label} path changed while reading.`, error))
		if (!sameFileIdentity(opened, closedOver) || !sameFileIdentity(opened, repeatedPath) || (await realpath(physical)) !== physical)
			fail(`${options.label} physical identity changed while reading.`)
		return Buffer.concat(chunks, total)
	} finally {
		await handle.close()
	}
}

async function assertDirectory(
	path: string,
	context: AdmissionContext,
	options: Readonly<{ owner: number; exactMode?: number; privateDirectory?: boolean; noGroupOtherWrite?: boolean }>,
): Promise<void> {
	const { physical, info } = await pathLeaf(path, context)
	if (!info.isDirectory() || context.permissionUid(physical, info) !== options.owner)
		fail('Fixture directory type or owner differs from its bound role.')
	const mode = info.mode & 0o7777
	if ((options.exactMode !== undefined && mode !== options.exactMode) || (options.privateDirectory && (mode & 0o077) !== 0))
		fail('Fixture directory permissions differ from the fixed contract.')
	if (options.noGroupOtherWrite && (mode & 0o022) !== 0) fail('Fixture directory is writable by group or other users.')
	if ((await realpath(physical)) !== physical) fail('Fixture directory resolves outside its literal path.')
}

async function assertPathAncestry(
	directories: readonly Readonly<{ path: string; owner: number; mode: number }>[],
	context: AdmissionContext,
): Promise<void> {
	for (const directory of directories)
		await assertDirectory(directory.path, context, { owner: directory.owner, exactMode: directory.mode, noGroupOtherWrite: true })
}

async function trustedJson(path: string, parentMode: number, context: AdmissionContext): Promise<unknown> {
	await assertPathAncestry([{ path: dirname(path) === '/etc/trowel-fixture' ? '/etc' : '/run', owner: 0, mode: 0o755 }], context)
	await assertDirectory(dirname(path), context, { owner: 0, exactMode: parentMode, noGroupOtherWrite: true })
	const bytes = await readBoundRegular(path, context, {
		owner: 0,
		maximumBytes: maximumIdentityBytes,
		exactMode: 0o644,
		singleLink: true,
		label: 'Fixture identity document',
	})
	try {
		return JSON.parse(utf8Decoder.decode(bytes)) as unknown
	} catch (error) {
		fail('Fixture identity document is malformed.', error)
	}
}

function assertMarker(marker: FixtureMarker, expected: FixtureExpectation, machine: string, boot: string): void {
	if (
		marker.run !== expected.run ||
		marker.nonce !== expected.nonce ||
		marker.machineId !== machine ||
		marker.bootId !== boot ||
		marker.fixtureUid !== expected.fixtureUid ||
		marker.sourcePath !== expected.sourcePath ||
		marker.sourceDigest !== expected.sourceDigest ||
		marker.storePath !== expected.storePath ||
		marker.outputPath !== expected.outputPath ||
		marker.userBusPath !== expected.userBusPath ||
		marker.systemBusPath !== expected.systemBusPath
	)
		fail('Fixture identity marker differs from the current guest and parent-bound expectation.')
}

function decodeMountPath(value: string): string {
	return value.replace(/\\([0-7]{3})/g, (_match, octal: string) => String.fromCharCode(Number.parseInt(octal, 8)))
}

function isReadOnlyMount(sourcePath: string, mountInfo: string): boolean {
	const candidates = mountInfo.split('\n').flatMap((row) => {
		const fields = row.split(' ')
		const separator = fields.indexOf('-')
		const mountId = Number(fields[0])
		const mountPoint = fields[4] ? decodeMountPath(fields[4]) : undefined
		if (
			separator < 6 ||
			!Number.isSafeInteger(mountId) ||
			!mountPoint ||
			!(sourcePath === mountPoint || sourcePath.startsWith(mountPoint === '/' ? '/' : `${mountPoint}/`))
		)
			return []
		const mountOptions = fields[5]?.split(',') ?? []
		const superOptions = fields[separator + 3]?.split(',') ?? []
		return [{ mountId, mountPoint, readonly: mountOptions.includes('ro') || superOptions.includes('ro') }]
	})
	candidates.sort((left, right) => right.mountPoint.length - left.mountPoint.length || right.mountId - left.mountId)
	return candidates[0]?.readonly ?? false
}

function compareCodePoints(left: string, right: string): number {
	const leftPoints = Array.from(left, (character) => character.codePointAt(0)!)
	const rightPoints = Array.from(right, (character) => character.codePointAt(0)!)
	for (let index = 0; index < Math.min(leftPoints.length, rightPoints.length); index += 1) {
		const difference = leftPoints[index]! - rightPoints[index]!
		if (difference !== 0) return difference
	}
	return leftPoints.length - rightPoints.length
}

async function sourceDigest(sourcePath: string, context: AdmissionContext): Promise<string> {
	await assertDirectory(sourcePath, context, { owner: 0, noGroupOtherWrite: true })
	const manifestBytes = await readBoundRegular(`${sourcePath}/${manifestName}`, context, {
		owner: 0,
		maximumBytes: maximumManifestBytes,
		label: 'Accepted source manifest',
	})
	let decoded: unknown
	try {
		decoded = JSON.parse(utf8Decoder.decode(manifestBytes)) as unknown
	} catch (error) {
		fail('Accepted source manifest is malformed.', error)
	}
	const manifest = parseWith<Record<string, string>>(compiledSourceManifestPipe, decoded, 'Accepted source manifest')
	const entries = Object.entries(manifest).sort(([left], [right]) => compareCodePoints(left, right))
	const listed = new Set<string>()
	const hasher = createHash('sha256')
	let totalBytes = 0
	for (const [name, expected] of entries) {
		const bytes = await readBoundRegular(`${sourcePath}/${name}`, context, {
			owner: 0,
			maximumBytes: maximumSourceFileBytes,
			label: `Accepted source entry '${name}'`,
		})
		totalBytes += bytes.byteLength
		if (totalBytes > maximumSourceBytes) fail('Accepted source exceeds the total bounded file size.')
		const actual = createHash('sha256').update(bytes).digest('hex')
		if (actual !== expected) fail(`Accepted source file digest mismatch: ${name}`)
		listed.add(name)
		const encoded = Buffer.from(name, 'utf8')
		const length = Buffer.alloc(4)
		length.writeUInt32BE(encoded.length)
		hasher.update(length).update(encoded).update(Buffer.from(actual, 'hex'))
	}
	const actual = new Set<string>()
	let fileCount = 0
	let directoryCount = 0
	const visit = async (directory: string, prefix: string): Promise<void> => {
		const physical = physicalPath(directory, context)
		const entries = await readdir(physical, { encoding: 'buffer', withFileTypes: true }).catch((error: unknown) =>
			fail('Accepted source directory could not be read.', error),
		)
		for (const entry of entries) {
			let name: string
			try {
				name = utf8Decoder.decode(entry.name)
			} catch (error) {
				fail('Accepted source entry name is not valid UTF-8.', error)
			}
			if (name === '.git' && entry.isDirectory()) continue
			const logicalName = prefix ? `${prefix}/${name}` : name
			const path = `${directory}/${name}`
			const { physical: itemPath, info } = await pathLeaf(path, context)
			if (info.isDirectory()) {
				directoryCount += 1
				if (directoryCount > maximumSourceDirectories) fail('Accepted source contains too many directories.')
				await visit(path, logicalName)
			} else if (info.isFile()) {
				if (context.permissionUid(itemPath, info) !== 0) fail('Accepted source contains non-root-owned data.')
				fileCount += 1
				if (fileCount > maximumSourceFiles) fail('Accepted source contains too many files.')
				if (logicalName !== manifestName) actual.add(logicalName)
			} else {
				fail('Accepted source contains a symbolic link or non-regular entry.')
			}
		}
	}
	await visit(sourcePath, '')
	if (actual.size !== listed.size || [...actual].some((name) => !listed.has(name)))
		fail('Accepted source snapshot differs from its exact manifest file set.')
	return hasher.digest('hex')
}

async function assertSocket(
	path: string,
	owner: number,
	parent: string,
	parentOwner: number,
	parentMode: number,
	context: AdmissionContext,
): Promise<void> {
	if (path === `/run/user/${owner}/bus`) {
		await assertPathAncestry(
			[
				{ path: '/run', owner: 0, mode: 0o755 },
				{ path: '/run/user', owner: 0, mode: 0o755 },
			],
			context,
		)
	} else {
		await assertPathAncestry([{ path: '/run', owner: 0, mode: 0o755 }], context)
	}
	await assertDirectory(parent, context, { owner: parentOwner, exactMode: parentMode, noGroupOtherWrite: true })
	const { physical, info } = await pathLeaf(path, context)
	if (!info.isSocket() || context.permissionUid(physical, info) !== owner)
		fail('Fixture bus is not the fixed local socket owned by its bound user.')
}

export async function admitDisposableJobsFixture(input: FixtureAdmissionInput): Promise<AdmittedJobsFixture> {
	const context: AdmissionContext = {
		...(input.layoutRoot ? { layoutRoot: input.layoutRoot } : {}),
		permissionUid: input.observations?.permissionUid ?? ((_path, info) => info.uid),
	}
	const observed = parseWith<CurrentObservations>(
		compiledCurrentObservationsPipe,
		{
			machineId: input.machineId,
			bootId: input.bootId,
			uid: input.uid,
		},
		'Current fixture observations',
	)
	if (context.layoutRoot) {
		if (!isAbsolute(context.layoutRoot) || resolve(context.layoutRoot) !== context.layoutRoot)
			fail('Offline fixture layout root must be a canonical absolute path.')
		await checkPath('/', context, true)
	}
	const expectation = parseWith<FixtureExpectation>(
		compiledExpectationPipe,
		await trustedJson(expectationPath, 0o755, context),
		'Fixture expectation',
	)
	const marker = parseWith<FixtureMarker>(compiledMarkerPipe, await trustedJson(markerPath, 0o755, context), 'Fixture identity marker')
	const machine = observed.machineId
	const boot = observed.bootId
	if (machine === expectation.hostMachineId || machine !== expectation.guestMachineId)
		fail('Current machine is not the parent-bound disposable guest.')
	if (observed.uid !== expectation.fixtureUid || !expectation.allowedBootIds.includes(boot))
		fail('Current UID or boot identity is not admitted by the fixture ledger.')
	assertMarker(marker, expectation, machine, boot)
	await assertDirectory(expectation.storePath, context, { owner: observed.uid, privateDirectory: true })
	await assertDirectory(expectation.outputPath, context, { owner: observed.uid, privateDirectory: true })
	await assertDirectory(expectation.sourcePath, context, { owner: 0 })
	const sourcePhysical = physicalPath(expectation.sourcePath, context)
	const readOnly = input.observations?.readonlyMount
	const sourceIsReadOnly = readOnly
		? await readOnly(sourcePhysical)
		: isReadOnlyMount(sourcePhysical, await readFile('/proc/self/mountinfo', 'utf8'))
	if (!sourceIsReadOnly) fail('Accepted source snapshot is not mounted read-only.')
	if ((await sourceDigest(expectation.sourcePath, context)) !== expectation.sourceDigest)
		fail('Accepted source snapshot digest differs from the parent-bound expectation.')
	await assertPathAncestry(
		[
			{ path: '/run', owner: 0, mode: 0o755 },
			{ path: '/run/user', owner: 0, mode: 0o755 },
		],
		context,
	)
	await assertDirectory(`/run/user/${observed.uid}`, context, { owner: observed.uid, exactMode: 0o700 })
	await assertSocket(expectation.userBusPath, observed.uid, `/run/user/${observed.uid}`, observed.uid, 0o700, context)
	await assertSocket(expectation.systemBusPath, 0, '/run/dbus', 0, 0o755, context)
	return Object.freeze({
		run: expectation.run,
		fixtureUid: observed.uid,
		sourcePath: expectation.sourcePath,
		storePath: expectation.storePath,
		outputPath: expectation.outputPath,
		userBusPath: expectation.userBusPath,
	})
}

export function assertStateFileInsideFixture(fixture: AdmittedJobsFixture, stateFile: string): void {
	const fromStore = relative(fixture.storePath, stateFile)
	if (!fromStore || fromStore === '..' || fromStore.startsWith(`..${sep}`) || isAbsolute(fromStore))
		throw jobsError('operation-conflict', 'Bound jobs state file is outside the admitted fixture store.')
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('fixture source mount observation', () => {
		test('uses the most specific visible mount and the upper visible duplicate', () => {
			const mountInfo = [
				'10 1 0:1 / / rw,relatime - ext4 /dev/root rw',
				'20 10 0:2 / /source rw,relatime - ext4 /dev/source rw',
				'21 10 0:2 / /source ro,relatime - ext4 /dev/source rw',
				'22 10 0:3 / /source/nested rw,relatime - ext4 /dev/nested rw',
			].join('\n')
			expect(isReadOnlyMount('/source/file.ts', mountInfo)).toBe(true)
			expect(isReadOnlyMount('/source/nested/file.ts', mountInfo)).toBe(false)
			expect(isReadOnlyMount('/elsewhere/file.ts', mountInfo)).toBe(false)
		})
	})
}
