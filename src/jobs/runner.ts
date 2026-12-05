import { spawn } from 'node:child_process'
import type { ChildProcess } from 'node:child_process'
import { constants } from 'node:fs'
import type { BigIntStats } from 'node:fs'
import { lstat, open, realpath, stat } from 'node:fs/promises'
import type { FileHandle } from 'node:fs/promises'
import { userInfo } from 'node:os'
import { parseEnv, TextDecoder } from 'node:util'

import { PipeError, v } from 'valleyed'

import { jobsError } from './errors.ts'
import { jobSchema, type JobDefinition, validateJobDefinition } from './models.ts'

const maximumSecretFileBytes = 64 * 1024
const maximumTotalSecretFileBytes = 256 * 1024
const fixedJobPath = '/usr/local/bin:/usr/bin:/bin'
const bashExecutable = '/bin/bash'
const compiledEnvironmentPipe = v.compile(jobSchema.fields.env.pipe, { allErrors: true })
const utf8Decoder = new TextDecoder('utf-8', { fatal: true })

type DirectoryIdentity = {
	path: string
	device: bigint
	inode: bigint
	owner: bigint
	mode: bigint
}

type FileIdentity = {
	device: bigint
	inode: bigint
	owner: bigint
	mode: bigint
	links: bigint
	size: bigint
	modified: bigint
	changed: bigint
}

export type PreparedJobEnvironment = {
	cwd: string
	env: Readonly<Record<string, string>>
}

export type ForegroundJobCommandResult = {
	exitCode: number | null
	signal: ChildProcess['signalCode']
}

function invalidSecretFile(reason: string): never {
	throw jobsError('invalid-definition', `Secret-file input refused: ${reason}.`)
}

function directoryIdentity(path: string, info: BigIntStats): DirectoryIdentity {
	return { path, device: info.dev, inode: info.ino, owner: info.uid, mode: info.mode & 0o7777n }
}

function sameDirectory(info: BigIntStats, expected: DirectoryIdentity): boolean {
	return (
		info.isDirectory() &&
		!info.isSymbolicLink() &&
		info.dev === expected.device &&
		info.ino === expected.inode &&
		info.uid === expected.owner &&
		(info.mode & 0o7777n) === expected.mode
	)
}

function fileIdentity(info: BigIntStats): FileIdentity {
	return {
		device: info.dev,
		inode: info.ino,
		owner: info.uid,
		mode: info.mode & 0o7777n,
		links: info.nlink,
		size: info.size,
		modified: info.mtimeNs,
		changed: info.ctimeNs,
	}
}

function sameFile(info: BigIntStats, expected: FileIdentity, uid: bigint): boolean {
	return (
		info.isFile() &&
		!info.isSymbolicLink() &&
		info.dev === expected.device &&
		info.ino === expected.inode &&
		info.uid === expected.owner &&
		info.uid === uid &&
		(info.mode & 0o7777n) === expected.mode &&
		info.nlink === expected.links &&
		info.size === expected.size &&
		info.mtimeNs === expected.modified &&
		info.ctimeNs === expected.changed &&
		(info.mode & 0o077n) === 0n &&
		(info.mode & 0o400n) !== 0n &&
		(info.mode & 0o7000n) === 0n &&
		info.nlink === 1n
	)
}

async function inspectSecretPath(path: string): Promise<{ directories: DirectoryIdentity[]; file: BigIntStats }> {
	const uid = process.getuid?.()
	if (uid === undefined) invalidSecretFile('the current OS-user identity is unavailable')
	const parts = path.split('/').filter(Boolean)
	if (parts.length === 0) invalidSecretFile('the literal path does not name a regular file')

	const directories: DirectoryIdentity[] = []
	let current = ''
	try {
		const root = await lstat('/', { bigint: true })
		if (!root.isDirectory() || root.isSymbolicLink()) invalidSecretFile('path ancestry contains a non-directory component')
		directories.push(directoryIdentity('/', root))
		for (const [index, part] of parts.entries()) {
			current += `/${part}`
			const info = await lstat(current, { bigint: true })
			if (info.isSymbolicLink()) invalidSecretFile('path ancestry contains a symbolic link')
			if (index < parts.length - 1) {
				if (!info.isDirectory()) invalidSecretFile('path ancestry contains a non-directory component')
				directories.push(directoryIdentity(current, info))
			} else {
				if (!info.isFile() || info.uid !== BigInt(uid)) invalidSecretFile('the target is not a current-user-owned regular file')
				if ((info.mode & 0o077n) !== 0n || (info.mode & 0o400n) === 0n || (info.mode & 0o7000n) !== 0n || info.nlink !== 1n)
					invalidSecretFile('the target is not a private, owner-readable single-link file')
				if (info.size > BigInt(maximumSecretFileBytes)) invalidSecretFile('the target exceeds the per-file byte limit')
				return { directories, file: info }
			}
		}
	} catch (error) {
		if (error instanceof Error && error.name === 'JobsError') throw error
		invalidSecretFile('the literal path cannot be safely inspected')
	}
	invalidSecretFile('the literal path does not name a regular file')
}

async function recheckDirectories(expected: readonly DirectoryIdentity[]): Promise<void> {
	try {
		for (const directory of expected) {
			const current = await lstat(directory.path, { bigint: true })
			if (!sameDirectory(current, directory)) invalidSecretFile('path ancestry changed during bounded readback')
		}
	} catch (error) {
		if (error instanceof Error && error.name === 'JobsError') throw error
		invalidSecretFile('path ancestry changed during bounded readback')
	}
}

async function readSecretFile(path: string, remainingBytes: number): Promise<Buffer> {
	const uid = process.getuid?.()
	if (uid === undefined) invalidSecretFile('the current OS-user identity is unavailable')
	const { directories, file: initial } = await inspectSecretPath(path)
	if (initial.size > BigInt(remainingBytes)) invalidSecretFile('the aggregate byte limit would be exceeded')
	const initialIdentity = fileIdentity(initial)
	await recheckDirectories(directories)

	try {
		if ((await realpath(path)) !== path) invalidSecretFile('the path is not its exact physical literal path')
	} catch (error) {
		if (error instanceof Error && error.name === 'JobsError') throw error
		invalidSecretFile('the literal path cannot be resolved without normalization')
	}

	let handle: FileHandle
	try {
		handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW)
	} catch {
		invalidSecretFile('the target cannot be opened without following links')
	}

	let contents: Buffer
	try {
		const opened = await handle.stat({ bigint: true })
		if (!sameFile(opened, initialIdentity, BigInt(uid))) invalidSecretFile('the opened target differs from the admitted private file')
		const expectedSize = Number(initialIdentity.size)
		const bounded = Buffer.alloc(expectedSize + 1)
		let offset = 0
		while (offset < bounded.length) {
			const { bytesRead } = await handle.read(bounded, offset, bounded.length - offset, offset)
			if (bytesRead === 0) break
			offset += bytesRead
		}
		if (offset !== expectedSize) invalidSecretFile('the target changed size during bounded readback')
		contents = bounded.subarray(0, offset)
		const after = await handle.stat({ bigint: true })
		if (!sameFile(after, initialIdentity, BigInt(uid))) invalidSecretFile('the target changed during bounded readback')
	} catch (error) {
		if (error instanceof Error && error.name === 'JobsError') throw error
		invalidSecretFile('the target could not be read as a stable private file')
	} finally {
		await handle.close()
	}

	try {
		const final = await lstat(path, { bigint: true })
		if (!sameFile(final, initialIdentity, BigInt(uid)) || (await realpath(path)) !== path)
			invalidSecretFile('the literal target changed during bounded readback')
	} catch (error) {
		if (error instanceof Error && error.name === 'JobsError') throw error
		invalidSecretFile('the literal target changed during bounded readback')
	}
	await recheckDirectories(directories)
	return contents
}

function parseSecretFile(contents: Buffer): Record<string, string> {
	let text: string
	try {
		text = utf8Decoder.decode(contents)
	} catch {
		invalidSecretFile('the target is not valid UTF-8')
	}
	try {
		const sentinel = 'TROWEL_RESERVED_ENV_NAME_PROBE'
		let probeName = sentinel
		for (let suffix = 1; text.includes(probeName); suffix += 1) probeName = `${sentinel}_${suffix}`
		const parsed = parseEnv(text)
		const probeKeys = Object.keys(parseEnv(text.replaceAll('__proto__', probeName)))
		const probeEnvironment = Object.fromEntries(probeKeys.map((name) => [name.replaceAll(probeName, '__proto__'), '']))
		const validated = compiledEnvironmentPipe(probeEnvironment)
		if (validated instanceof PipeError) {
			if (validated.messages.some((entry) => entry.message?.includes('reserved environment name __proto__')))
				invalidSecretFile('the reserved environment name __proto__ is not allowed')
			invalidSecretFile('the parsed environment contains a name refused by the existing schema')
		}
		return Object.fromEntries(Object.entries(parsed) as [string, string][])
	} catch (error) {
		if (error instanceof Error && error.name === 'JobsError') throw error
		invalidSecretFile('the Node dotenv parser refused the target')
	}
}

function mergeEnvironment(target: Record<string, string>, additions: Readonly<Record<string, string>>): void {
	for (const [key, value] of Object.entries(additions)) {
		Object.defineProperty(target, key, { value, enumerable: true, configurable: true, writable: true })
	}
}

function detachJobDefinition(input: JobDefinition): JobDefinition {
	let admitted: JobDefinition
	try {
		admitted = validateJobDefinition(input)
	} catch {
		throw jobsError('invalid-definition', 'Job definition was refused by the existing schema.')
	}
	return {
		name: admitted.name,
		command: admitted.command,
		cwd: admitted.cwd,
		env: { ...admitted.env },
		secretFiles: [...admitted.secretFiles],
	}
}

async function prepareAdmittedJobEnvironment(definition: JobDefinition): Promise<PreparedJobEnvironment> {
	const account = userInfo()
	const environment: Record<string, string> = {
		HOME: account.homedir,
		USER: account.username,
		LOGNAME: account.username,
		PATH: fixedJobPath,
	}

	let totalSecretBytes = 0
	for (const path of definition.secretFiles) {
		const contents = await readSecretFile(path, maximumTotalSecretFileBytes - totalSecretBytes)
		totalSecretBytes += contents.length
		mergeEnvironment(environment, parseSecretFile(contents))
	}
	mergeEnvironment(environment, definition.env)

	const validated = compiledEnvironmentPipe(Object.fromEntries(Object.entries(environment) as [string, string][]))
	if (validated instanceof PipeError) invalidSecretFile('the merged environment does not satisfy the existing job environment schema')
	return Object.freeze({ cwd: definition.cwd, env: Object.freeze({ ...validated }) })
}

export async function prepareJobEnvironment(input: JobDefinition): Promise<PreparedJobEnvironment> {
	return prepareAdmittedJobEnvironment(detachJobDefinition(input))
}

function waitForChildClose(child: ChildProcess): Promise<ForegroundJobCommandResult> {
	return new Promise((resolve, reject) => {
		let spawnError: Error | undefined
		const onError = (error: Error) => {
			spawnError = error
		}
		const onClose = (exitCode: number | null, signal: ChildProcess['signalCode']) => {
			child.removeListener('error', onError)
			if (spawnError) reject(spawnError)
			else resolve({ exitCode, signal })
		}
		child.on('error', onError)
		child.once('close', onClose)
	})
}

export async function runForegroundJobCommand(input: JobDefinition): Promise<ForegroundJobCommandResult> {
	const definition = detachJobDefinition(input)
	const prepared = await prepareAdmittedJobEnvironment(definition)
	try {
		const cwdInfo = await stat(prepared.cwd)
		if (!cwdInfo.isDirectory()) throw new Error('not a directory')
	} catch {
		throw jobsError('invalid-definition', 'Job working directory is not an accessible directory.')
	}

	const child = spawn(bashExecutable, ['--noprofile', '--norc', '-c', definition.command], {
		cwd: prepared.cwd,
		env: { ...prepared.env },
		stdio: ['ignore', 'inherit', 'inherit'],
	})
	return waitForChildClose(child)
}

if (import.meta.vitest) {
	const { describe, expect, test } = import.meta.vitest
	const { chmod, link, lstat, mkdtemp, readFile, rm, symlink, writeFile } = await import('node:fs/promises')
	const { tmpdir, userInfo: readUserInfo } = await import('node:os')
	const { join } = await import('node:path')

	async function privateRoot(): Promise<string> {
		const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-runner-env-'))
		await chmod(root, 0o700)
		return root
	}

	function definition(root: string, secretFiles: string[] = [], env: Record<string, string> = {}): JobDefinition {
		return { name: 'runner-env', command: 'true', cwd: root, env, secretFiles }
	}

	async function writePrivateFile(path: string, contents: string | Buffer, mode = 0o400): Promise<void> {
		await writeFile(path, contents, { mode: 0o600 })
		await chmod(path, mode)
	}

	describe('foreground job environment preparation', () => {
		test('parses ordered literal files, applies explicit overrides last, and detaches caller input', async () => {
			const root = await privateRoot()
			const first = join(root, 'first.env')
			const second = join(root, 'second.env')
			try {
				await writePrivateFile(
					first,
					'ORDER=first\nDUP=old\nLITERAL="literal $HOME #data"\nMULTILINE="line one\nline two"\nEMPTY=\n',
				)
				await writePrivateFile(second, 'ORDER=second\nDUP=middle\nDUP=last\n')
				const input = definition(root, [first, second], { ORDER: 'explicit', EXPLICIT: 'last' })
				const pending = prepareJobEnvironment(input)
				input.env.ORDER = 'mutated-after-call'
				input.secretFiles[0] = join(root, 'missing-after-call.env')
				input.secretFiles.push(join(root, 'also-missing.env'))
				const prepared = await pending
				expect(prepared).toMatchObject({ cwd: root })
				expect(prepared.env).toMatchObject({
					ORDER: 'explicit',
					DUP: 'last',
					LITERAL: 'literal $HOME #data',
					MULTILINE: 'line one\nline two',
					EMPTY: '',
					EXPLICIT: 'last',
				})
				expect(prepared.env).not.toHaveProperty('mutated-after-call')
				expect(Object.isFrozen(prepared)).toBe(true)
				expect(Object.isFrozen(prepared.env)).toBe(true)
				expect(Reflect.set(prepared.env, 'ORDER', 'changed')).toBe(false)
				expect(prepared.env.ORDER).toBe('explicit')
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('validates secret-file values only after later and explicit overrides', async () => {
			const root = await privateRoot()
			const first = join(root, 'first.env')
			const later = join(root, 'later.env')
			const duplicate = join(root, 'duplicate.env')
			const invalid = join(root, 'invalid.env')
			const oversized = 'x'.repeat(33_000)
			try {
				await writePrivateFile(first, `TOKEN=${oversized}\n`)
				await writePrivateFile(later, 'TOKEN=ok\n')
				await writePrivateFile(duplicate, `TOKEN=${oversized}\nTOKEN=ok\n`)
				await writePrivateFile(invalid, `TOKEN=${oversized}\n`)

				expect((await prepareJobEnvironment(definition(root, [first, later]))).env.TOKEN).toBe('ok')
				expect((await prepareJobEnvironment(definition(root, [first], { TOKEN: 'explicit-ok' }))).env.TOKEN).toBe('explicit-ok')
				expect((await prepareJobEnvironment(definition(root, [duplicate]))).env.TOKEN).toBe('ok')
				const error = await prepareJobEnvironment(definition(root, [invalid])).then(
					() => undefined,
					(caught: unknown) => caught,
				)
				expect(error).toMatchObject({ code: 'invalid-definition' })
				expect(String(error)).not.toContain(oversized)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('refuses reserved dotenv names without echoing values, including before explicit overrides', async () => {
			const root = await privateRoot()
			const assignments = [
				['__proto__=fixture-only\n', true],
				['  __proto__ = fixture-only\n', true],
				['export __proto__=fixture-only\n', true],
				['__proto__="fixture-only"\n', true],
				['__proto__=first-fixture\n__proto__=second-fixture\n', true],
				['__proto__=file-fixture\nSAFE=from-file\n', true],
				['"__proto__"=quoted-key-fixture\n', false],
			] as const
			try {
				for (const [index, [contents, exactName]] of assignments.entries()) {
					const path = join(root, `reserved-${index}.env`)
					const laterFile = join(root, `later-${index}.env`)
					await writePrivateFile(path, contents)
					await writePrivateFile(laterFile, 'SAFE=second-file-fixture\n')
					const error = await prepareJobEnvironment(definition(root, [path, laterFile], { SAFE: 'explicit-fixture' })).then(
						() => undefined,
						(caught: unknown) => caught,
					)
					expect(error).toMatchObject({ code: 'invalid-definition' })
					if (exactName) expect(error).toMatchObject({ message: expect.stringContaining('reserved environment name __proto__') })
					expect(String(error)).not.toContain('fixture-only')
					expect(String(error)).not.toContain('first-fixture')
					expect(String(error)).not.toContain('second-fixture')
					expect(String(error)).not.toContain('quoted-key-fixture')
					expect(await readFile(path, 'utf8')).toBe(contents)
					expect(await readFile(laterFile, 'utf8')).toBe('SAFE=second-file-fixture\n')
				}
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('preserves exact parser values containing reserved-name text and other underscore names', async () => {
			const root = await privateRoot()
			const secret = join(root, 'literal.env')
			const contents =
				'# __proto__=comment-fixture\nVALUE=prefix\nMULTILINE="before\n__proto__=not-an-assignment\nafter"\nMY__proto__=substring-fixture\nMY__proto__=second-substring\nFOO__proto__BAR=other-substring\nconstructor=constructor-fixture\ntoString=toString-fixture\nFOO__BAR=double-underscore-fixture\n_=single-underscore-fixture\n__FOO=double-underscore-prefix-fixture\n'
			try {
				await writePrivateFile(secret, contents)
				const prepared = await prepareJobEnvironment(definition(root, [secret]))
				expect(prepared.env).toMatchObject({
					VALUE: 'prefix',
					MULTILINE: 'before\n__proto__=not-an-assignment\nafter',
					MY__proto__: 'second-substring',
					FOO__proto__BAR: 'other-substring',
					constructor: 'constructor-fixture',
					toString: 'toString-fixture',
					FOO__BAR: 'double-underscore-fixture',
					_: 'single-underscore-fixture',
					__FOO: 'double-underscore-prefix-fixture',
				})
				expect(await readFile(secret, 'utf8')).toBe(contents)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('starts only from OS-account identity and a fixed minimal PATH', async () => {
			const root = await privateRoot()
			try {
				const prepared = await prepareJobEnvironment(definition(root))
				const account = readUserInfo()
				expect(prepared.env).toEqual({
					HOME: account.homedir,
					USER: account.username,
					LOGNAME: account.username,
					PATH: fixedJobPath,
				})
				for (const ambient of ['HERMES_HOME', 'HERMES_PROFILE', 'CHAT_ID', 'BASH_ENV', 'ENV'])
					expect(prepared.env).not.toHaveProperty(ambient)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('reads owner-readable 0400 files and refuses missing, permissive, symlink, and hardlink targets without mutation', async () => {
			const root = await privateRoot()
			const privateFile = join(root, 'private.env')
			const permissiveFile = join(root, 'permissive.env')
			const symlinkFile = join(root, 'symlink.env')
			const hardlinkFile = join(root, 'hardlink.env')
			const missingFile = join(root, 'missing.env')
			const fixture = 'SAFE_FIXTURE_VALUE=generated-only\n'
			try {
				await writePrivateFile(privateFile, fixture)
				const before = await lstat(privateFile)
				expect((await prepareJobEnvironment(definition(root, [privateFile]))).env.SAFE_FIXTURE_VALUE).toBe('generated-only')
				expect(await readFile(privateFile, 'utf8')).toBe(fixture)
				expect(await lstat(privateFile)).toMatchObject({ ino: before.ino, mode: before.mode, nlink: 1 })

				await writePrivateFile(permissiveFile, fixture, 0o644)
				await symlink(privateFile, symlinkFile)
				await link(privateFile, hardlinkFile)
				for (const candidate of [missingFile, permissiveFile, symlinkFile, hardlinkFile]) {
					await expect(prepareJobEnvironment(definition(root, [candidate]))).rejects.toMatchObject({ code: 'invalid-definition' })
				}
				expect(await readFile(privateFile, 'utf8')).toBe(fixture)
				expect(await lstat(privateFile)).toMatchObject({ ino: before.ino, mode: before.mode, nlink: 2 })
				expect(await readFile(permissiveFile, 'utf8')).toBe(fixture)
				expect(await lstat(permissiveFile)).toMatchObject({ mode: 0o100644 })
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('bounds individual and aggregate payloads and rejects malformed or schema-invalid input without echoing values', async () => {
			const root = await privateRoot()
			const tooLarge = join(root, 'too-large.env')
			const oversizedSecret = 'fixture-only-payload'
			const badName = join(root, 'bad-name.env')
			const badUtf8 = join(root, 'bad-utf8.env')
			const invalidValue = join(root, 'invalid-value.env')
			const aggregate: string[] = []
			try {
				await writePrivateFile(tooLarge, Buffer.alloc(maximumSecretFileBytes + 1, 0x78))
				await expect(prepareJobEnvironment(definition(root, [tooLarge]))).rejects.toMatchObject({ code: 'invalid-definition' })

				await writePrivateFile(badName, `BAD-KEY=${oversizedSecret}\n`)
				const badNameError = await prepareJobEnvironment(definition(root, [badName])).then(
					() => undefined,
					(caught: unknown) => caught,
				)
				expect(badNameError).toMatchObject({ code: 'invalid-definition' })
				expect(String(badNameError)).not.toContain(oversizedSecret)
				await writePrivateFile(badUtf8, Buffer.from([0x54, 0x4f, 0x4b, 0x45, 0x4e, 0x3d, 0xff]))
				await expect(prepareJobEnvironment(definition(root, [badUtf8]))).rejects.toMatchObject({ code: 'invalid-definition' })
				await writePrivateFile(invalidValue, `BAD_VALUE=${'x'.repeat(33_000)}\n`)
				const invalidValueError = await prepareJobEnvironment(definition(root, [invalidValue])).then(
					() => undefined,
					(caught: unknown) => caught,
				)
				expect(invalidValueError).toMatchObject({ code: 'invalid-definition' })
				expect(String(invalidValueError)).not.toContain('x'.repeat(100))
				const reservedName = join(root, 'reserved-name.env')
				await writePrivateFile(reservedName, '__proto__=redaction-fixture\n')
				await expect(prepareJobEnvironment(definition(root, [reservedName]))).rejects.toMatchObject({
					code: 'invalid-definition',
					message: expect.stringContaining('reserved environment name __proto__'),
				})
				await expect(prepareJobEnvironment(definition(root, [reservedName]))).rejects.toSatisfy(
					(error: Error) => !error.message.includes('redaction-fixture'),
				)

				for (let index = 0; index < 7; index += 1) {
					const file = join(root, `aggregate-${index}.env`)
					const value = 'x'.repeat(20_000)
					await writePrivateFile(file, `LEFT_${index}=${value}\nRIGHT_${index}=${value}\n`)
					aggregate.push(file)
				}
				await expect(prepareJobEnvironment(definition(root, aggregate))).rejects.toMatchObject({ code: 'invalid-definition' })
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})
	})
}
