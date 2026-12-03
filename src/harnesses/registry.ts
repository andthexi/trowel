import { claudeHarness } from './claude.ts'
import { codexHarness } from './codex.ts'
import { hermesHarness } from './hermes.ts'
import { piHarness } from './pi.ts'
import type { ConfiguredHarness, HarnessAdapter, HarnessConfig, HarnessKind } from './types.ts'
import type { HarnessRuntimeInteractiveArgs, HarnessRuntimePrintArgs } from './types.ts'

export const harnessFactories = {
	claude: claudeHarness,
	codex: codexHarness,
	pi: piHarness,
	hermes: hermesHarness,
} satisfies Record<string, HarnessAdapter>

export type { HarnessKind } from './types.ts'

export function getHarness(kind: string): HarnessAdapter {
	const adapter = harnessFactories[kind as HarnessKind]
	if (!adapter) throw new Error(`No agent harness registered for kind '${kind}'`)
	return adapter
}

export function getConfiguredHarness(config: { harness: HarnessConfig }): ConfiguredHarness {
	const binding = config.harness
	const adapter = getHarness(binding.type)
	return {
		name: adapter.name,
		spawnPrint: (args: HarnessRuntimePrintArgs) => adapter.spawnPrint({ ...args, model: binding.model, ...profileOption(binding) }),
		spawnInteractive: (args: HarnessRuntimeInteractiveArgs) =>
			adapter.spawnInteractive({ ...args, model: binding.model, ...profileOption(binding) }),
		detectVersion: () => adapter.detectVersion(),
	}
}

function profileOption(binding: HarnessConfig): { profile?: string | null } {
	return binding.type === 'hermes' ? { profile: binding.profile } : {}
}

if (import.meta.vitest) {
	const { describe, test, expect, vi } = import.meta.vitest

	describe('getHarness', () => {
		test('returns the registered adapter', () => {
			expect(getHarness('claude').name).toBe('claude')
			expect(getHarness('codex').name).toBe('codex')
			expect(getHarness('pi').name).toBe('pi')
			expect(getHarness('hermes').name).toBe('hermes')
		})

		test('throws when no harness is registered for the kind', () => {
			expect(() => getHarness('cursor')).toThrow(/No agent harness registered/)
		})

		test.each([
			[{ type: 'claude', model: null }, 'claude'],
			[{ type: 'codex', model: 'codex-only' }, 'codex'],
			[{ type: 'pi', model: 'pi-only' }, 'pi'],
			[{ type: 'hermes', model: 'hermes-only', profile: 'named profile' }, 'hermes'],
		] as const)('binds the selected flat %s harness', async (harness, kind) => {
			const adapter = harnessFactories[kind]
			const spawn = vi.spyOn(adapter, 'spawnPrint').mockResolvedValue({ child: null as never, waitForExit: Promise.resolve(0) })
			try {
				const bound = getConfiguredHarness({ harness })
				await bound.spawnPrint({ prompt: 'prompt', cwd: '/tmp', logStream: process.stdout })
				const args = spawn.mock.calls[0]![0]
				expect(args.model).toBe(harness.model)
				expect(args.profile).toBe(kind === 'hermes' ? 'named profile' : undefined)
			} finally {
				spawn.mockRestore()
			}
		})
	})
}
