import { constants } from 'node:fs'
import { access, lstat, realpath, stat } from 'node:fs/promises'

import { jobsError } from './errors.ts'
import { validateJobDefinition, type JobDefinition } from './models.ts'

export async function validateJobPaths(input: JobDefinition): Promise<JobDefinition> {
	const definition = validateJobDefinition(input)
	try {
		if (!(await stat(definition.cwd)).isDirectory())
			throw jobsError('invalid-definition', 'Working directory must be an existing directory.')
	} catch (error) {
		if (error instanceof Error && 'code' in error && error.code === 'invalid-definition') throw error
		throw jobsError('invalid-definition', 'Working directory must be an existing directory.', error)
	}
	for (const secretPath of definition.secretFiles) await validateSecretReference(secretPath)
	return definition
}

async function validateSecretReference(secretPath: string): Promise<void> {
	const components = secretPath.split('/').filter(Boolean)
	let current = '/'
	for (const [index, component] of components.entries()) {
		current = `${current === '/' ? '' : current}/${component}`
		let info
		try {
			info = await lstat(current)
		} catch (error) {
			throw jobsError('invalid-definition', 'Secret-file reference must exist.', error)
		}
		if (info.isSymbolicLink() || (index < components.length - 1 && !info.isDirectory()))
			throw jobsError('invalid-definition', 'Secret-file path must not contain symlink components.')
	}
	const file = await lstat(secretPath)
	if (!file.isFile() || file.uid !== process.getuid?.() || (file.mode & 0o077) !== 0 || (file.mode & 0o400) === 0 || file.nlink !== 1) {
		throw jobsError('invalid-definition', 'Secret-file reference must be a private, current-user-owned regular file with one link.')
	}
	if ((await realpath(secretPath)) !== secretPath)
		throw jobsError('invalid-definition', 'Secret-file reference must retain its exact physical literal path.')
	try {
		await access(secretPath, constants.R_OK)
	} catch (error) {
		throw jobsError('invalid-definition', 'Secret-file reference is not readable by this OS user.', error)
	}
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const { chmod, link, mkdtemp, rm, symlink, writeFile } = await import('node:fs/promises')
	const os = await import('node:os')
	const path = await import('node:path')

	describe('job definition filesystem admission', () => {
		test('checks cwd existence while preserving literal command/path values', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-definition-'))
			try {
				const input = {
					name: 'exact',
					command: ' printf "literal" ',
					cwd: `${root}/../${path.basename(root)}`,
					env: { A: 'one', B: 'two' },
					secretFiles: [],
				}
				expect(await validateJobPaths(input)).toEqual(input)
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('refuses symlink, permissive and hardlinked private-file refs', async () => {
			const root = await mkdtemp(path.join(process.env.TMPDIR ?? os.tmpdir(), 'trowel-secret-'))
			try {
				const secret = path.join(root, 'fixture.env')
				await writeFile(secret, 'TOKEN=fixture-only\n', { mode: 0o600 })
				await chmod(secret, 0o600)
				const input = { name: 'secret-job', command: 'true', cwd: root, env: {}, secretFiles: [secret] }
				expect(await validateJobPaths(input)).toEqual(input)
				const linked = path.join(root, 'linked.env')
				await symlink(secret, linked)
				await expect(validateJobPaths({ ...input, secretFiles: [linked] })).rejects.toMatchObject({ code: 'invalid-definition' })
				await chmod(secret, 0o644)
				await expect(validateJobPaths(input)).rejects.toMatchObject({ code: 'invalid-definition' })
				await chmod(secret, 0o600)
				const hardlinked = path.join(root, 'hardlink.env')
				await link(secret, hardlinked)
				await expect(validateJobPaths(input)).rejects.toMatchObject({ code: 'invalid-definition' })
			} finally {
				await rm(root, { recursive: true, force: true })
			}
		})

		test('rejects missing cwd', async () => {
			await expect(
				validateJobPaths({ name: 'missing', command: 'true', cwd: '/does-not-exist/trowel-j1', env: {}, secretFiles: [] }),
			).rejects.toMatchObject({ code: 'invalid-definition' })
		})
	})
}
