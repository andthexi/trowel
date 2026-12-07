import { describe, expect, test } from 'vitest'

import { parseCreateChangeInput } from '../work/start-change-out'

function createSpec(slices: unknown[]) {
	return JSON.stringify({ outcome: 'create-change', change: { title: 'T', body: 'B' }, slices })
}

const invalidInputs = [
	{ name: 'malformed JSON', raw: '{invalid input', error: /change create JSON/i },
	{
		name: 'missing Change field',
		raw: JSON.stringify({ outcome: 'create-change', slices: [] }),
		error: /change create JSON/i,
	},
	{
		name: 'missing Slices field',
		raw: JSON.stringify({ outcome: 'create-change', change: { title: 'T', body: 'B' } }),
		error: /change create JSON/i,
	},
	{ name: 'empty input', raw: '', error: /change create JSON/i },
	{ name: 'null JSON', raw: 'null', error: /change create JSON/i },
	{
		name: 'existing-Change outcome',
		raw: JSON.stringify({ outcome: 'existing-change', changeId: '1', reason: 'exists' }),
		error: /change create JSON/i,
	},
	{
		name: 'wrong outcome',
		raw: JSON.stringify({ outcome: 'no-change', reason: 'none' }),
		error: /change create JSON/i,
	},
	{
		name: 'invalid Change title type',
		raw: JSON.stringify({ outcome: 'create-change', change: { title: 3, body: 'B' }, slices: [] }),
		error: /change create JSON/i,
	},
	{
		name: 'invalid Slice readiness type',
		raw: createSpec([{ title: 'A', body: 'a', blockedBy: [], readyForAgent: 'true' }]),
		error: /change create JSON/i,
	},
	{
		name: 'negative blocker index',
		raw: createSpec([{ title: 'A', body: 'a', blockedBy: [-1], readyForAgent: true }]),
		error: /-1/i,
	},
	{
		name: 'fractional blocker index',
		raw: createSpec([{ title: 'A', body: 'a', blockedBy: [0.5], readyForAgent: true }]),
		error: /0[.]5/i,
	},
	{
		name: 'out-of-range blocker',
		raw: createSpec([{ title: 'A', body: 'a', blockedBy: [1], readyForAgent: true }]),
		error: /out-of-range index 1/i,
	},
	{
		name: 'self-cycle',
		raw: createSpec([{ title: 'A', body: 'a', blockedBy: [0], readyForAgent: true }]),
		error: /self-reference/i,
	},
	{
		name: 'two-Slice cycle',
		raw: createSpec([
			{ title: 'A', body: 'a', blockedBy: [1], readyForAgent: true },
			{ title: 'B', body: 'b', blockedBy: [0], readyForAgent: true },
		]),
		error: /cycle/i,
	},
]

describe('change create input (unit)', () => {
	test.each(invalidInputs)('rejects $name', ({ raw, error }) => {
		expect(() => parseCreateChangeInput(raw)).toThrow(error)
	})

	test('keeps valid forward references', () => {
		const forward = parseCreateChangeInput(
			createSpec([
				{ title: 'First', body: 'first', blockedBy: [1], readyForAgent: true },
				{ title: 'Second', body: 'second', blockedBy: [], readyForAgent: false },
			]),
		)
		expect(forward.slices[0].blockedBy).toEqual([1])
		expect(forward.slices).toHaveLength(2)
	})

	test('accepts empty slices', () => {
		expect(parseCreateChangeInput(createSpec([])).slices).toEqual([])
	})

	test('preserves empty and literal Change strings', () => {
		const change = { title: '', body: "  body\nwith 'quotes' and [brackets]  " }
		expect(parseCreateChangeInput(JSON.stringify({ outcome: 'create-change', change, slices: [] })).change).toEqual(
			change,
		)
	})
})
