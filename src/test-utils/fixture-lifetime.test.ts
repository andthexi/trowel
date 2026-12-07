import { expect, test } from 'vitest'

import { FixtureLifetime } from './fixture-lifetime.ts'

function deferred() {
	let resolve!: () => void
	const promise = new Promise<void>((done) => {
		resolve = done
	})
	return { promise, resolve }
}

test('expired callback drains before cleanup or a next fixture owner can begin', async () => {
	const lifetime = new FixtureLifetime(),
		controller = new AbortController(),
		work = deferred(),
		cleanup = deferred()
	await lifetime.begin(controller.signal)
	const events: string[] = []
	lifetime.cleanup(async () => {
		events.push('cleanup')
		await cleanup.promise
	})
	const pending = lifetime.run(async () => {
		await work.promise
		events.push('settled')
	})
	controller.abort()
	expect(() => lifetime.run(async () => undefined)).toThrow('Expired')
	const draining = lifetime.drain()
	expect(lifetime.drain()).toBe(draining)
	const next = lifetime.begin(new AbortController().signal).then(() => events.push('next'))
	await Promise.resolve()
	expect(events).toEqual([])
	work.resolve()
	await pending
	await Promise.resolve()
	expect(events).toEqual(['settled', 'cleanup'])
	cleanup.resolve()
	await draining
	await next
	expect(events).toEqual(['settled', 'cleanup', 'next'])
	await lifetime.drain()
})

test('failed cleanup fences all subsequent fixture owners instead of losing the failure', async () => {
	const lifetime = new FixtureLifetime()
	await lifetime.begin(new AbortController().signal)
	lifetime.cleanup(async () => {
		throw new Error('actual cleanup failure')
	})
	await expect(lifetime.drain()).rejects.toThrow('Fixture drain failed')
	await expect(lifetime.begin(new AbortController().signal)).rejects.toThrow('Fixture drain failed')
})

test('retained physical work outlives its callback before cleanup and owner replacement', async () => {
	const lifetime = new FixtureLifetime(),
		physical = deferred(),
		controller = new AbortController()
	await lifetime.begin(controller.signal)
	lifetime.retain(physical.promise)
	const events: string[] = []
	lifetime.cleanup(async () => {
		events.push('cleanup')
	})
	await lifetime.run(async () => {
		events.push('callback')
	})
	controller.abort()
	const drain = lifetime.drain()
	const next = lifetime.begin(new AbortController().signal).then(() => {
		events.push('next')
	})
	await Promise.resolve()
	expect(events).toEqual(['callback'])
	physical.resolve()
	await drain
	await next
	expect(events).toEqual(['callback', 'cleanup', 'next'])
	await lifetime.drain()
})

test('settled physical acknowledgement rejection remains visible through registered cleanup', async () => {
	const lifetime = new FixtureLifetime()
	await lifetime.begin(new AbortController().signal)
	const closed = lifetime.retain(Promise.reject(new Error('Output pipes did not drain')))
	lifetime.cleanup(() => closed)
	await expect(closed).rejects.toThrow('Output pipes did not drain')
	await expect(lifetime.drain()).rejects.toThrow('Fixture drain failed')
	await expect(lifetime.begin(new AbortController().signal)).rejects.toThrow('Fixture drain failed')
})
