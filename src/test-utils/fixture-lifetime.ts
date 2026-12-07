type Owner = {
	signal: AbortSignal
	pending: Set<Promise<unknown>>
	cleanups: Array<() => Promise<void>>
	draining?: Promise<void>
}

/** A timed-out callback retains its owner until actual work and cleanup settle. */
export class FixtureLifetime {
	#owner: Owner | null = null
	#drain: Promise<void> = Promise.resolve()

	async begin(signal: AbortSignal): Promise<void> {
		await this.#drain
		if (signal.aborted) throw new Error('Expired fixture cannot allocate a new owner.')
		if (this.#owner) throw new Error('Previous fixture owner has not drained.')
		this.#owner = { signal, pending: new Set(), cleanups: [] }
	}

	run<T>(work: () => Promise<T>): Promise<T> {
		this.assertActive()
		const pending = Promise.resolve().then(work)
		return this.retain(pending)
	}

	assertActive(): void {
		if (!this.#owner || this.#owner.signal.aborted) throw new Error('Expired fixture cannot start new work.')
	}

	get signal(): AbortSignal {
		if (!this.#owner) throw new Error('Fixture signal requires a lifetime owner.')
		return this.#owner.signal
	}

	retain<T>(pending: Promise<T>): Promise<T> {
		const owner = this.#owner
		if (!owner) throw new Error('Physical work requires a fixture owner.')
		owner.pending.add(pending)
		void pending.then(
			() => owner.pending.delete(pending),
			() => owner.pending.delete(pending),
		)
		return pending
	}

	cleanup(work: () => Promise<void>): void {
		if (!this.#owner) throw new Error('Fixture cleanup requires a lifetime owner.')
		this.#owner.cleanups.push(work)
	}

	drain(): Promise<void> {
		const owner = this.#owner
		if (!owner) return this.#drain
		if (owner.draining) return owner.draining
		owner.draining = this.#drain = (async () => {
			while (owner.pending.size) await Promise.allSettled([...owner.pending])
			const errors: unknown[] = []
			for (const cleanup of owner.cleanups.splice(0).reverse()) {
				try {
					await cleanup()
				} catch (error) {
					errors.push(error)
				}
			}
			if (errors.length) throw new AggregateError(errors, 'Fixture drain failed; resources preserved.')
			if (this.#owner !== owner) throw new Error('Fixture owner changed before drain completed.')
			this.#owner = null
		})()
		return this.#drain
	}
}
