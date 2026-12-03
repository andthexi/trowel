import { v } from 'valleyed'
import { expect, test, vi } from 'vitest'

import { validateJson } from './parse-json.ts'

function original<T>(pipe: Parameters<typeof validateJson<T>>[0], json: string, label: string): T {
	const result = v.validate(v.fromJson(pipe), json)
	if (!result.valid) {
		const messages = result.error.messages.map((m) => `  · ${m.message ?? JSON.stringify(m)}`).join('\n')
		throw new Error(`${label}:\n${messages}`)
	}
	return result.value
}

function outcome(run: () => unknown) {
	try {
		return { value: run() }
	} catch (error) {
		return { error: error instanceof Error ? error.message : String(error) }
	}
}

test('JSON parsing revalidates every current value and retains exact transformations and error labels', () => {
	const pipe = v.object({
		count: v.number().pipe(v.int()).pipe(v.gte(0)),
		optional: v.optional(v.string()),
		items: v.array(v.object({ name: v.string(), enabled: v.defaults(v.boolean(), true) })),
	})
	for (const [index, raw] of [
		'{"count":1,"items":[{"name":"a"}]}',
		'{bad',
		'{"count":-1,"items":[]}',
		'{"count":2,"items":[{"name":1}]}',
		'{"count":3,"items":[]}',
		'null',
	].entries()) {
		const label = `Parse ${index}`
		expect(outcome(() => validateJson(pipe, raw, label))).toEqual(outcome(() => original(pipe, raw, label)))
	}
})

test('parser wrapper compilation is reused without caching values or validation results', () => {
	let validated = 0
	const pipe = v.object({
		name: v.string().pipe(
			v.define((value: string) => {
				validated++
				return value
			}),
		),
	})
	const compilation = vi.spyOn(pipe, 'compile')
	expect(validateJson(pipe, '{"name":"first"}', 'first')).toEqual({ name: 'first' })
	const firstCompilationCount = compilation.mock.calls.length
	expect(validateJson(pipe, '{"name":"second"}', 'second')).toEqual({ name: 'second' })
	expect(compilation).toHaveBeenCalledTimes(firstCompilationCount)
	expect(validated).toBe(2)
	compilation.mockRestore()
})
