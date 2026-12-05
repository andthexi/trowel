import { userInfo } from 'node:os'
import { isAbsolute, join } from 'node:path'

import { v, type PipeOutput } from 'valleyed'

import { jobsError } from './errors.ts'

const absolutePathPipe = v
	.string()
	.pipe(
		v.custom(
			(value) => value.length > 0 && !value.includes('\0') && isAbsolute(value),
			'must be a non-empty absolute path without NUL',
		),
	)
const bootstrapPipe = v.object({
	stateFile: absolutePathPipe,
})

export type JobsBootstrap = PipeOutput<typeof bootstrapPipe>
export type BootstrapEnvironment = {
	XDG_STATE_HOME?: string
	TROWEL_JOBS_STATE_FILE?: string
}
export type OsAccount = { homedir: string }

export function osAccountHome(account: Pick<OsAccount, 'homedir'> = userInfo()): string {
	return account.homedir
}

export function parseJobsBootstrap(value: unknown): JobsBootstrap {
	const result = v.validate(bootstrapPipe, value)
	if (!result.valid)
		throw jobsError('invalid-bootstrap', result.error.messages.map((entry) => entry.message ?? JSON.stringify(entry)).join('; '))
	return result.value
}

export function resolveJobsBootstrap(environment: BootstrapEnvironment, account: OsAccount = userInfo()): JobsBootstrap {
	const explicit = environment.TROWEL_JOBS_STATE_FILE
	const stateBase = environment.XDG_STATE_HOME ?? join(osAccountHome(account), '.local', 'state')
	const selected = explicit ?? join(stateBase, 'trowel', 'jobs', 'state.json')
	return parseJobsBootstrap({ stateFile: selected })
}

export function defaultJobsBootstrap(): JobsBootstrap {
	return resolveJobsBootstrap(process.env, userInfo())
}

export function homeFromOperatingSystem(account: OsAccount = userInfo()): string {
	return osAccountHome(account)
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('jobs bootstrap', () => {
		test('uses injected OS-account home instead of ambient HOME or project state', () => {
			expect(resolveJobsBootstrap({ HOME: '/ambient/ignored' } as BootstrapEnvironment, { homedir: '/os-user' }).stateFile).toBe(
				'/os-user/.local/state/trowel/jobs/state.json',
			)
		})

		test('accepts absolute XDG base and explicit absolute store path literally', () => {
			expect(resolveJobsBootstrap({ XDG_STATE_HOME: '/state root' }, { homedir: '/os-user' }).stateFile).toBe(
				'/state root/trowel/jobs/state.json',
			)
			expect(
				resolveJobsBootstrap({ TROWEL_JOBS_STATE_FILE: '/fixture/../literal/state.json' }, { homedir: '/os-user' }).stateFile,
			).toBe('/fixture/../literal/state.json')
		})

		test('rejects relative, empty and NUL-containing store bases and overrides', () => {
			for (const environment of [
				{ XDG_STATE_HOME: 'relative' },
				{ XDG_STATE_HOME: '' },
				{ XDG_STATE_HOME: '/state\0bad' },
				{ TROWEL_JOBS_STATE_FILE: 'relative.json' },
				{ TROWEL_JOBS_STATE_FILE: '' },
				{ TROWEL_JOBS_STATE_FILE: '/state\0bad' },
			])
				expect(() => resolveJobsBootstrap(environment, { homedir: '/os-user' })).toThrowError(
					expect.objectContaining({ code: 'invalid-bootstrap' }),
				)
		})

		test('requires an absolute OS-account home when no XDG state base is set', () => {
			expect(() => resolveJobsBootstrap({}, { homedir: 'relative-home' })).toThrowError(
				expect.objectContaining({ code: 'invalid-bootstrap' }),
			)
		})
	})
}
