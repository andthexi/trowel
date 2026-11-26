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
	const kind = config.harness.type as HarnessKind
	const adapter = getHarness(kind)
	const options = config.harness[kind]
	return {
		name: adapter.name,
		spawnPrint: (args: HarnessRuntimePrintArgs) =>
			adapter.spawnPrint({ ...args, model: options.model, ...profileOption(kind, options) }),
		spawnInteractive: (args: HarnessRuntimeInteractiveArgs) =>
			adapter.spawnInteractive({ ...args, model: options.model, ...profileOption(kind, options) }),
		detectVersion: () => adapter.detectVersion(),
	}
}

function profileOption(kind: HarnessKind, options: HarnessConfig[HarnessKind]): { profile?: string | null } {
	return kind === 'hermes' ? { profile: (options as HarnessConfig['hermes']).profile } : {}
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

		test.each(['claude', 'codex', 'pi', 'hermes'] as const)(
			'binds only the selected %s model for runtime callers',
			async (kind) => {
				const options = {
					claude: { model: 'claude-only' },
					codex: { model: 'codex-only' },
					pi: { model: 'pi-only' },
					hermes: { model: 'hermes-only', profile: 'named profile' },
				}
				const config = { harness: { type: kind, ...options } }
				const adapter = harnessFactories[kind]
				const spawn = vi
					.spyOn(adapter, 'spawnPrint')
					.mockResolvedValue({ child: null as never, waitForExit: Promise.resolve(0) })
				try {
					const bound = getConfiguredHarness(config)
					await bound.spawnPrint({ prompt: 'prompt', cwd: '/tmp', logStream: process.stdout })
					const args = spawn.mock.calls[0]![0]
					expect(args.model).toBe(options[kind].model)
					expect(args.profile).toBe(kind === 'hermes' ? 'named profile' : undefined)
				} finally {
					spawn.mockRestore()
				}
			},
		)
	})
}
