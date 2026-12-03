import { beforeEach, afterEach, describe, expect, test } from 'vitest'

import { FixtureLifetime } from './fixture-lifetime.ts'
import { prepareOperationControlFixture, type OperationControlFixture } from './operation-control-fixtures.ts'

export function operationControlTest(
	name: string,
	options: Parameters<typeof prepareOperationControlFixture>[0],
	body: (fixture: OperationControlFixture) => Promise<void>,
	preparations: Array<(fixture: OperationControlFixture) => Promise<void>> = [],
): void {
	describe(name, () => {
		const fixture = operationControlFixture(name, options, preparations)
		test(name, () => fixture.run(body))
	})
}

export function operationControlFixture(
	name: string,
	options: Parameters<typeof prepareOperationControlFixture>[0],
	preparations: Array<(fixture: OperationControlFixture) => Promise<void>> = [],
): { get(): OperationControlFixture; run<T>(body: (fixture: OperationControlFixture) => Promise<T>): Promise<T> } {
	const lifetime = new FixtureLifetime()
	let preparation: ReturnType<typeof prepareOperationControlFixture>
	let fixture: OperationControlFixture
	beforeEach(async (context) => {
		await lifetime.begin(context.signal)
		preparation = prepareOperationControlFixture(options, (cleanup) => lifetime.cleanup(cleanup), lifetime.signal)
	})
	for (let phase = 0; phase < 5; phase++)
		beforeEach(async () => {
			const started = performance.now()
			const next = await lifetime.run(() => preparation.next())
			expect(
				performance.now() - started,
				`${name}: ${next.done ? 'fixture readback' : next.value} exceeded original 5000ms`,
			).toBeLessThanOrEqual(5000)
			if (next.done) fixture = next.value
		})
	for (const prepare of preparations)
		beforeEach(async () => {
			const started = performance.now()
			await lifetime.run(() => prepare(fixture))
			expect(performance.now() - started, `${name}: behavior prerequisite exceeded original 5000ms`).toBeLessThanOrEqual(5000)
		})
	afterEach(() => lifetime.drain())
	return { get: () => fixture, run: (body) => lifetime.run(() => body(fixture)) }
}
