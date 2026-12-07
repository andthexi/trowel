import { performance } from 'node:perf_hooks'
import { inspect } from 'node:util'

import { PipeError, v, type Pipe } from 'valleyed'
import { describe, expect, test } from 'vitest'

import { executionSchema, receiptSchema, validateExpectedObservations, validateStoredRecord } from './models.ts'

// Independent oracle: the original fresh-branch lazy validator, not the candidate graph.
const originalJsonValuePipe: Pipe<unknown, unknown> = v.lazy(() =>
	v.or([
		v.string(),
		v.number(),
		v.boolean(),
		v.null(),
		v.array(originalJsonValuePipe),
		v.record(v.string(), originalJsonValuePipe),
	]),
)
const originalJsonObjectPipe = v.record(v.string(), originalJsonValuePipe)
const actualJsonObjectPipe = receiptSchema.fields.payload.pipe
const originalReceiptPipe = v.compile(
	v.merge(
		v.record(v.in(Object.keys(receiptSchema.fields)), v.any()),
		v.object(
			Object.fromEntries(
				Object.entries(receiptSchema.fields).map(([name, field]) => [
					name,
					name === 'payload' ? originalJsonObjectPipe : field.pipe,
				]),
			),
		),
	),
	{ allErrors: true },
)

function compare(actual: unknown, original: unknown) {
	expect(actual instanceof PipeError).toBe(original instanceof PipeError)
	if (actual instanceof PipeError && original instanceof PipeError) {
		// Compare error values without invoking input accessors during assertion traversal.
		expect(actual.messages.map(({ message, path }) => ({ message, path }))).toEqual(
			original.messages.map(({ message, path }) => ({ message, path })),
		)
		expect(inspect(actual.messages, { depth: null, getters: false })).toBe(
			inspect(original.messages, { depth: null, getters: false }),
		)
		expect(actual.toString()).toBe(original.toString())
	} else expect(actual).toStrictEqual(original)
}

const symbol = Symbol('invalid JSON value')
const fn = () => null
const shapes: { name: string; make: () => unknown }[] = [
	{ name: 'empty object', make: () => ({}) },
	{
		name: 'mixed nested JSON',
		make: () => ({
			text: '',
			number: 1.5,
			negativeZero: -0,
			bool: false,
			nil: null,
			a: [[], {}, [true, null, { nested: ['x', 0] }]],
		}),
	},
	{
		name: 'finite number extremes',
		make: () => ({ a: [Number.MAX_VALUE, Number.MIN_VALUE, Number.MAX_SAFE_INTEGER, -Number.MAX_VALUE] }),
	},
	...Object.entries({
		undefined: undefined,
		function: fn,
		symbol,
		bigint: 1n,
		nan: NaN,
		infinity: Infinity,
		negativeInfinity: -Infinity,
	}).map(([name, value]) => ({ name, make: () => ({ value }) })),
	{
		name: 'multiple nested invalid paths and order',
		make: () => ({ first: [{ bad: undefined, later: symbol }], second: { bad: fn }, third: NaN }),
	},
	{ name: 'invalid first array item', make: () => ({ value: [undefined, 1, symbol] }) },
	{ name: 'invalid last array item', make: () => ({ value: [1, {}, fn] }) },
	{ name: 'sparse array', make: () => ({ value: new Array(3) }) },
	{ name: 'partly sparse array', make: () => ({ value: Object.assign(new Array(3), { 0: null, 2: true }) }) },
	{ name: 'array non-index property', make: () => ({ value: Object.assign([1], { extra: undefined }) }) },
	{ name: 'null prototype', make: () => ({ value: Object.assign(Object.create(null), { a: [1, null] }) }) },
	{
		name: 'inherited invalid property',
		make: () => ({ value: Object.assign(Object.create({ inherited: undefined }), { own: 'x' }) }),
	},
	{
		name: 'own prototype-named keys',
		make: () => ({ value: JSON.parse('{"__proto__":{"a":1},"constructor":2,"toString":3}') }),
	},
	{ name: 'symbol key', make: () => ({ value: { a: 1, [symbol]: undefined } }) },
	{
		name: 'non-enumerable invalid property',
		make: () => ({ value: Object.defineProperty({ a: 1 }, 'hidden', { value: undefined }) }),
	},
	{
		name: 'enumerable accessor',
		make: () => ({ value: Object.defineProperty({}, 'read', { enumerable: true, get: () => [1, { a: null }] }) }),
	},
	{
		name: 'throwing accessor',
		make: () => ({
			value: Object.defineProperty({}, 'read', {
				enumerable: true,
				get: () => {
					throw new Error('actual accessor failure')
				},
			}),
		}),
	},
	{
		name: 'date and boxed primitives',
		make: () => ({ value: [new Date('2026-11-24T00:00:00.000Z'), Object('abc'), Object(1), Object(true)] }),
	},
	{ name: 'root array', make: () => [] },
	{ name: 'root null', make: () => null },
	{ name: 'root undefined', make: () => undefined },
	{
		name: 'shared child object',
		make: () => {
			const child = { a: [1, null] }
			return { left: child, right: child }
		},
	},
	// Real self-reference with an input-owned throwing accessor bounds both original traversals.
	// An unguarded cycle is intentionally not run: neither validator supplies a cycle limit.
	{
		name: 'bounded circular accessor',
		make: () => {
			let reads = 0
			const value = Object.defineProperty({}, 'self', {
				enumerable: true,
				get: () => {
					if (++reads > 3) throw new Error('bounded circular accessor')
					return value
				},
			})
			return { value }
		},
	},
]

describe('stable recursive JSON graph differential validation', () => {
	test.each(shapes)('$name preserves values, messages, paths and ordering cold/warm', ({ make }) => {
		for (const options of [{}, { allErrors: true }, { allErrors: false }, { allErrors: true }]) {
			const actual = v.compile(actualJsonObjectPipe, options),
				original = v.compile(originalJsonObjectPipe, options)
			for (let repeat = 0; repeat < 2; repeat++) compare(actual(make()), original(make()))
		}
	})

	test('shared graph preserves independent Execution JSON fields and options', () => {
		for (const options of [{ allErrors: true }, {}, { allErrors: false }, { allErrors: true }]) {
			for (const field of [
				executionSchema.fields.contextSnapshot.pipe,
				executionSchema.fields.metadata.pipe,
				actualJsonObjectPipe,
			]) {
				const actual = v.compile(field, options),
					original = v.compile(originalJsonObjectPipe, options)
				for (const value of [
					{ a: [1, { b: null }] },
					{ a: [1, { b: undefined }], c: symbol },
					{ z: fn },
					{ a: [true] },
				])
					compare(actual(value), original(value))
			}
		}
	})

	test('warm graph still validates changed values and stored/observation errors exactly', () => {
		const original = v.compile(originalJsonObjectPipe, { allErrors: true })
		const receipt = {
			id: '10000000-0000-4000-8000-000000000041',
			changeId: '1',
			operationId: null,
			kind: 'json-regression',
			sourceId: null,
			baseId: null,
			payload: { value: [1, null] },
			createdAt: '2026-11-24T00:00:00.000Z',
		}
		const value: Record<string, unknown> = receipt.payload
		expect(validateStoredRecord(receiptSchema, receipt)).toStrictEqual(receipt)
		for (const invalid of [undefined, fn, symbol, NaN]) {
			value.value = [1, { invalid }]
			const nested = original(value)
			compare(v.compile(actualJsonObjectPipe, { allErrors: true })(value), nested)
			// Compare the full original merge too; stored admission need not return the field transform.
			if (!(nested instanceof PipeError))
				expect(validateStoredRecord(receiptSchema, receipt)).toStrictEqual(originalReceiptPipe(receipt))
			value.value = invalid
			const error = original(value)
			expect(error).toBeInstanceOf(PipeError)
			if (!(error instanceof PipeError))
				throw new Error('Original graph unexpectedly admitted this invalid JSON position')
			const messages = error.messages.map((message) => message.message ?? JSON.stringify(message)).join('; ')
			expect(() => validateStoredRecord(receiptSchema, receipt)).toThrow(
				`Invalid persisted 'trowelReceipt' record: ${messages}`,
			)
			expect(() => validateExpectedObservations(receiptSchema, { payload: value }, receipt.id)).toThrow(
				`Invalid expected 'trowelReceipt' observations: ${messages}`,
			)
			value.value = [1, null]
			expect(validateStoredRecord(receiptSchema, receipt)).toStrictEqual(receipt)
		}
	})

	test('measures real cold/warm compiled validation without replacing the validator', () => {
		let constructions = 0
		const countedOriginal: Pipe<unknown, unknown> = v.lazy(() => {
			constructions++
			return v.or([
				v.string(),
				v.number(),
				v.boolean(),
				v.null(),
				v.array(countedOriginal),
				v.record(v.string(), countedOriginal),
			])
		})
		const value = { a: Array.from({ length: 24 }, (_, i) => ({ i, nested: [true, null, 'x'] })) }
		const original = v.compile(v.record(v.string(), countedOriginal), { allErrors: true })
		const actual = v.compile(actualJsonObjectPipe, { allErrors: true })
		const timings: Record<string, number> = {}
		for (const [name, validate] of [
			['originalCold', original],
			['actualCold', actual],
			['originalWarm', original],
			['actualWarm', actual],
		] as const) {
			const started = performance.now(),
				result = validate(value)
			timings[name] = performance.now() - started
			expect(result).toStrictEqual(value)
		}
		expect(constructions).toBeGreaterThan(24)
		// eslint-disable-next-line no-console -- Supplemental timing, not an integrated deadline assertion.
		console.info(
			JSON.stringify({ realCompiledValidationMs: timings, freshOriginalBranchConstructions: constructions }),
		)
	})
})
