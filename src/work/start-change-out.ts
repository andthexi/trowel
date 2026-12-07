import { PipeError, v, type Pipe, type PipeOutput } from 'valleyed'

import { validateBlockerGraphDomain } from './revisions.ts'

const slicePipe = v.object({
	title: v.string(),
	body: v.string(),
	blockedBy: v.array(v.number().pipe(v.int(), v.gte(0))),
	readyForAgent: v.boolean(),
})

const createChangePipe = v.object({
	outcome: v.is('create-change' as const),
	change: v.object({
		title: v.string(),
		body: v.string(),
	}),
	slices: v.array(slicePipe).pipe((slices) => {
		const issue = validateBlockerGraphDomain(slices.map((slice, id) => ({ id, blockedBy: slice.blockedBy })))
		if (!issue) return slices
		const message =
			issue.kind === 'unknown-reference'
				? `slice ${issue.id} blockedBy references out-of-range index ${issue.reference} (valid range: 0..${slices.length - 1})`
				: issue.kind === 'self-reference'
					? `slice ${issue.id} blockedBy contains a self-reference`
					: issue.kind === 'cycle'
						? `blockedBy cycle detected: ${issue.path.join(' → ')}`
						: `duplicate blocker graph node id ${issue.id}`
		return PipeError.root(message, slices)
	}),
})

const existingChangePipe = v.object({
	outcome: v.is('existing-change' as const),
	changeId: v.string(),
	reason: v.string(),
})

const noChangePipe = v.object({
	outcome: v.is('no-change' as const),
	reason: v.string(),
})

const startChangeOutPipe = v.discriminate((x) => x?.outcome, {
	['create-change']: createChangePipe,
	['existing-change']: existingChangePipe,
	['no-change']: noChangePipe,
})

export type CreateChangeStartOut = PipeOutput<typeof createChangePipe>
export type ExistingChangeStartOut = PipeOutput<typeof existingChangePipe>
export type NoChangeStartOut = PipeOutput<typeof noChangePipe>
export type StartChangeOut = CreateChangeStartOut | ExistingChangeStartOut | NoChangeStartOut

export function parseCreateChangeInput(raw: string): CreateChangeStartOut {
	return validateBlockerJson(createChangePipe, raw, 'Invalid change create JSON')
}

export function parseStartChangeOut(raw: string): StartChangeOut {
	return validateBlockerJson(startChangeOutPipe, raw, 'Invalid start-change-out.json')
}

function validateBlockerJson<T>(pipe: Pipe<any, T>, raw: string, label: string): T {
	const result = v.validate(v.fromJson(pipe), raw)
	if (!result.valid) {
		const messages = result.error.messages
			.map((error) => {
				const path = error.path?.match(/^slices\.(\d+)\.blockedBy\.\d+$/)
				if (path && typeof error.value === 'number') {
					return `  · slice ${path[1]} blockedBy index ${error.value} ${error.message}`
				}
				return `  · ${error.message ?? JSON.stringify(error)}`
			})
			.join('\n')
		throw new Error(`${label}:\n${messages}`)
	}
	return result.value
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const { parseCreateChangeInput, parseStartChangeOut } = await import('./start-change-out.ts')

	describe('parseStartChangeOut', () => {
		test('rejects a payload missing the change field', () => {
			const raw = JSON.stringify({ slices: [] })
			expect(() => parseStartChangeOut(raw)).toThrow(/Invalid start-change-out\.json/)
		})

		test('rejects a payload missing the slices field', () => {
			const raw = JSON.stringify({ outcome: 'create-change', change: { title: 'x', body: 'y' } })
			expect(() => parseStartChangeOut(raw)).toThrow(/Invalid start-change-out\.json/)
		})

		test('rejects a blockedBy index ≥ slices.length, naming the offending slice index', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [
					{ title: 'a', body: 'b', blockedBy: [], readyForAgent: true },
					{ title: 'a', body: 'b', blockedBy: [5], readyForAgent: true },
				],
			})
			expect(() => parseStartChangeOut(raw)).toThrow(/slice 1.*blockedBy.*5/i)
		})

		test('rejects a negative blockedBy index', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [{ title: 'a', body: 'b', blockedBy: [-1], readyForAgent: true }],
			})
			expect(() => parseStartChangeOut(raw)).toThrow(/slice 0.*blockedBy.*-1/i)
		})

		test('rejects a fractional blockedBy index with the literal reference', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [{ title: 'a', body: 'b', blockedBy: [0.5], readyForAgent: true }],
			})
			expect(() => parseStartChangeOut(raw)).toThrow(/slice 0.*blockedBy.*0\.5/i)
		})

		test('rejects a slice that blocks on itself', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [{ title: 'a', body: 'b', blockedBy: [0], readyForAgent: true }],
			})
			expect(() => parseStartChangeOut(raw)).toThrow(/slice 0.*self/i)
		})

		test('rejects a 2-cycle (A blocks B, B blocks A)', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [
					{ title: 'A', body: 'b', blockedBy: [1], readyForAgent: true },
					{ title: 'B', body: 'b', blockedBy: [0], readyForAgent: true },
				],
			})
			expect(() => parseStartChangeOut(raw)).toThrow(/cycle/i)
		})

		test('rejects a 3-cycle (A→B→C→A)', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [
					{ title: 'A', body: 'b', blockedBy: [2], readyForAgent: true },
					{ title: 'B', body: 'b', blockedBy: [0], readyForAgent: true },
					{ title: 'C', body: 'b', blockedBy: [1], readyForAgent: true },
				],
			})
			expect(() => parseStartChangeOut(raw)).toThrow(/cycle/i)
		})

		test('accepts an empty slices array (single-slice Change or "add slices later" cases)', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Spec-only Change', body: 'body' },
				slices: [],
			})
			const out = parseStartChangeOut(raw)
			expect(out.outcome).toBe('create-change')
			if (out.outcome !== 'create-change') throw new Error('expected create-change')
			expect(out.slices).toEqual([])
		})

		test('rejects non-JSON input with a clear error', () => {
			expect(() => parseStartChangeOut('this is not json {{{')).toThrow(/start-change-out\.json/i)
		})

		test('parses a valid 2-slice spec where the second slice blocks on the first', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 'Rename Foo to Bar', body: '## Problem Statement\n…' },
				slices: [
					{ title: 'Rename Foo type', body: '## What to build\n…', blockedBy: [], readyForAgent: true },
					{ title: 'Update callsites', body: '## What to build\n…', blockedBy: [0], readyForAgent: true },
				],
			})

			const out = parseStartChangeOut(raw)

			expect(out.outcome).toBe('create-change')
			if (out.outcome !== 'create-change') throw new Error('expected create-change')
			expect(out.change.title).toBe('Rename Foo to Bar')
			expect(out.slices).toHaveLength(2)
			expect(out.slices[1].blockedBy).toEqual([0])
			expect(out.slices[0].readyForAgent).toBe(true)
		})

		test('accepts a valid forward blockedBy reference using numeric slice indexes', () => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 'forward ref', body: 'b' },
				slices: [
					{ title: 'first', body: 'b', blockedBy: [1], readyForAgent: true },
					{ title: 'second', body: 'b', blockedBy: [], readyForAgent: true },
				],
			})
			expect(parseStartChangeOut(raw).outcome).toBe('create-change')
		})

		test.each([
			{ reference: 1, message: /slice 0.*blockedBy.*1/i },
			{ reference: -1, message: /slice 0.*blockedBy.*-1/i },
			{ reference: 0.5, message: /slice 0.*blockedBy.*0\.5/i },
		])('validates creation admission for numeric reference $reference', ({ reference, message }) => {
			const raw = JSON.stringify({
				outcome: 'create-change',
				change: { title: 't', body: 'b' },
				slices: [{ title: 'a', body: 'b', blockedBy: [reference], readyForAgent: true }],
			})
			expect(() => parseCreateChangeInput(raw)).toThrow(message)
		})
	})
}
