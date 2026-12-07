import { beforeEach, afterEach, describe, expect, test } from 'vitest'

import { FixtureLifetime } from './fixture-lifetime.ts'
import { prepareOperationControlFixture, type OperationControlFixture } from './operation-control-fixtures.ts'

export type OperationControlTestOwner = { lifetime: FixtureLifetime; signal: AbortSignal }

export function operationControlTest(
	name: string,
	options: Parameters<typeof prepareOperationControlFixture>[0],
	body: (fixture: OperationControlFixture, owner: OperationControlTestOwner) => Promise<void>,
	preparations: Array<(fixture: OperationControlFixture, owner: OperationControlTestOwner) => Promise<void>> = [],
): void {
	describe(name, () => {
		const fixture = operationControlFixture(name, options, preparations)
		test(name, ({ signal }) => fixture.run(body, signal))
	})
}

export function operationControlFixture(
	name: string,
	options: Parameters<typeof prepareOperationControlFixture>[0],
	preparations: Array<(fixture: OperationControlFixture, owner: OperationControlTestOwner) => Promise<void>> = [],
): {
	get(): OperationControlFixture
	run<T>(
		body: (fixture: OperationControlFixture, owner: OperationControlTestOwner) => Promise<T>,
		signal?: AbortSignal,
	): Promise<T>
} {
	const lifetime = new FixtureLifetime()
	let preparation: ReturnType<typeof prepareOperationControlFixture>
	let fixture: OperationControlFixture
	let setupAbort = () => {}
	let abortBody = (_reason: unknown) => {}
	let removeSetupAbort = () => {}
	let setupLifetimeSignal: AbortSignal
	beforeEach(async (context) => {
		const setupController = new AbortController()
		setupAbort = () => setupController.abort(context.signal.reason)
		abortBody = (reason: unknown) => setupController.abort(reason)
		context.signal.addEventListener('abort', setupAbort, { once: true })
		removeSetupAbort = () => context.signal.removeEventListener('abort', setupAbort)
		if (context.signal.aborted) setupAbort()
		await lifetime.begin(setupController.signal)
		setupLifetimeSignal = lifetime.signal
		preparation = prepareOperationControlFixture(
			options,
			(cleanup) => lifetime.cleanup(cleanup),
			setupLifetimeSignal,
		)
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
			await lifetime.run(() => prepare(fixture, { lifetime, signal: setupLifetimeSignal }))
			expect(
				performance.now() - started,
				`${name}: behavior prerequisite exceeded original 5000ms`,
			).toBeLessThanOrEqual(5000)
		})
	afterEach(async () => {
		try {
			await lifetime.drain()
		} finally {
			removeSetupAbort()
		}
	})
	return {
		get: () => fixture,
		run: (body, signal) => {
			const abort = () => (signal ? abortBody(signal.reason) : undefined)
			if (signal) {
				signal.addEventListener('abort', abort, { once: true })
				if (signal.aborted) abort()
			}
			return lifetime.run(async () => {
				try {
					return await body(fixture, { lifetime, signal: signal ?? lifetime.signal })
				} finally {
					signal?.removeEventListener('abort', abort)
				}
			})
		},
	}
}
