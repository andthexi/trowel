import { chmod, mkdir, mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { describe, expect, test } from 'vitest'

import { openJobsRepository } from './repository.ts'

const rejectedRequestId = '65000000-0000-4000-8000-000000000001'
const acceptedRequestId = '65000000-0000-4000-8000-000000000002'

function definition(cwd: string, env: Record<string, string>) {
	return { name: 'environment-admission', command: 'true', cwd, env, secretFiles: [] }
}

describe('machine jobs environment repository admission', () => {
	test('rejects exact __proto__ before writes and persists allowed names across reopen', async () => {
		const root = await mkdtemp(join(process.env.TMPDIR ?? tmpdir(), 'trowel-jobs-env-admission-'))
		await chmod(root, 0o700)
		const repositoryDirectory = join(root, 'repository')
		await mkdir(repositoryDirectory, { mode: 0o700 })
		const stateFile = join(repositoryDirectory, 'state.json')
		let repository: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		let reopened: Awaited<ReturnType<typeof openJobsRepository>> | undefined
		try {
			repository = await openJobsRepository({ stateFile, initialize: true })
			const beforeRejectedCreate = await readFile(stateFile)
			const reserved = JSON.parse('{"__proto__":"generated-fixture"}') as Record<string, string>
			const error = await repository.create('default', definition(root, reserved), rejectedRequestId).then(
				() => undefined,
				(caught: unknown) => caught,
			)
			expect(error).toMatchObject({ code: 'invalid-definition' })
			expect(String(error)).not.toContain('generated-fixture')
			expect(await readFile(stateFile)).toEqual(beforeRejectedCreate)
			expect(await repository.list('default')).toEqual([])

			const expectedEnv = Object.fromEntries([
				['constructor', 'constructor-value'],
				['toString', 'toString-value'],
				['_', 'single-underscore'],
				['__FOO', 'double-underscore-prefix'],
				['FOO__BAR', 'double-underscore-middle'],
				['MY__proto__', 'reserved-text-suffix'],
				['FOO__proto__BAR', 'reserved-text-middle'],
			])
			const created = await repository.create('default', definition(root, expectedEnv), acceptedRequestId)
			expect(created.job.env).toEqual(expectedEnv)
			for (const name of Object.keys(expectedEnv)) expect(Object.hasOwn(created.job.env, name)).toBe(true)

			const persisted = JSON.parse(await readFile(stateFile, 'utf8')) as Record<
				string,
				Record<string, { env: Record<string, string> }>
			>
			expect(persisted.trowelJob[created.job.id]?.env).toEqual(expectedEnv)
			await repository.close()
			repository = undefined
			reopened = await openJobsRepository({ stateFile })
			const readback = await reopened.show('default', created.job.id)
			expect(readback.env).toEqual(expectedEnv)
			for (const name of Object.keys(expectedEnv)) expect(Object.hasOwn(readback.env, name)).toBe(true)
		} finally {
			await reopened?.close()
			await repository?.close()
			await rm(root, { recursive: true, force: true })
		}
	})
})
