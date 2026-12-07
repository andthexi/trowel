import { describe, test, expect } from 'vitest'

import { tryExec } from './shell.ts'

describe('tryExec', () => {
	test('returns ok:true with stdout when the command succeeds', async () => {
		const result = await tryExec('sh', ['-c', 'printf hello'])
		expect(result.ok).toBe(true)
		if (result.ok) expect(result.stdout).toBe('hello')
	})

	test('returns ok:false with an Error when the command fails (no throw)', async () => {
		const result = await tryExec('sh', ['-c', 'exit 1'])
		expect(result.ok).toBe(false)
		if (!result.ok) expect(result.error).toBeInstanceOf(Error)
	})

	test('returns ok:false when the binary does not exist', async () => {
		const result = await tryExec('this-binary-does-not-exist-anywhere-9999', [])
		expect(result.ok).toBe(false)
	})
})
