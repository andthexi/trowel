import { detectCliVersion, spawnPrintCommand } from './process.ts'
import type {
	HarnessAdapter,
	HarnessSpawnHandle,
	HarnessSpawnInteractiveArgs,
	HarnessSpawnPrintArgs,
	HarnessVersionInfo,
	HarnessInstructionTransport,
} from './types.ts'

export const codexInstructionTransport: HarnessInstructionTransport = {
	kind: 'unsupported',
	reason: 'Codex CLI is unavailable, so supported interactive instruction transport cannot be qualified.',
}

function codexInteractiveArgs(args: HarnessSpawnInteractiveArgs): string[] {
	const model = args.model === null ? [] : ['--model', args.model]
	const out = [...model, '--cd', args.cwd]
	if (args.initialPrompt) out.push(args.initialPrompt)
	return out
}

export const codexHarness: HarnessAdapter = {
	name: 'codex',
	defaultModel: 'gpt-5.1-codex',

	async spawnPrint(args: HarnessSpawnPrintArgs): Promise<HarnessSpawnHandle> {
		const model = args.model === null ? [] : ['--model', args.model]
		return spawnPrintCommand(
			'codex',
			['exec', '--json', ...model, '--dangerously-bypass-approvals-and-sandbox', '--cd', args.cwd, '-'],
			{
				cwd: args.cwd,
				prompt: args.prompt,
				logStream: args.logStream,
			},
		)
	},

	async spawnInteractive(): Promise<HarnessSpawnHandle> {
		throw new Error(`Codex interactive launch held: ${codexInstructionTransport.reason}`)
	},

	async detectVersion(): Promise<HarnessVersionInfo> {
		return detectCliVersion('codex', ['--version', '-V'])
	},
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('codexHarness', () => {
		test('holds interactive launch when no selected CLI instruction transport was qualified', async () => {
			await expect(
				codexHarness.spawnInteractive({ model: null, systemPrompt: 'system', cwd: '/tmp/x' }),
			).rejects.toThrow(/interactive launch held/)
		})

		test.each([
			[{ model: '', systemPrompt: 's', cwd: '/tmp/x' }, ['--model', '', '--cd', '/tmp/x']],
			[
				{ model: 'm', systemPrompt: 's', cwd: '/tmp/x', initialPrompt: 'do thing' },
				['--model', 'm', '--cd', '/tmp/x', 'do thing'],
			],
		] as const)('preserves literal argv values for %j', (args, expected) =>
			expect(codexInteractiveArgs(args)).toEqual(expected),
		)
	})
}
