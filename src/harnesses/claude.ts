import { detectCliVersion, spawnHarness, spawnPrintCommand, waitForChildExit } from './process.ts'
import type {
	HarnessAdapter,
	HarnessSpawnHandle,
	HarnessSpawnInteractiveArgs,
	HarnessSpawnPrintArgs,
	HarnessVersionInfo,
} from './types.ts'

function claudeInteractiveArgs(args: HarnessSpawnInteractiveArgs): string[] {
	const out = ['--append-system-prompt', args.systemPrompt, ...modelArgs(args.model)]
	if (args.initialPrompt) out.push(args.initialPrompt)
	return out
}

function modelArgs(model: string | null): string[] {
	return model === null ? [] : ['--model', model]
}

export const claudeHarness: HarnessAdapter = {
	name: 'claude',
	defaultModel: 'claude-opus-4-6',

	async spawnPrint(args: HarnessSpawnPrintArgs): Promise<HarnessSpawnHandle> {
		return spawnPrintCommand(
			'claude',
			[
				'--print',
				...modelArgs(args.model),
				'--dangerously-skip-permissions',
				'--output-format',
				'stream-json',
				'--verbose',
			],
			{
				cwd: args.cwd,
				prompt: args.prompt,
				logStream: args.logStream,
			},
		)
	},

	async spawnInteractive(args: HarnessSpawnInteractiveArgs): Promise<HarnessSpawnHandle> {
		const child = spawnHarness('claude', claudeInteractiveArgs(args), { cwd: args.cwd, stdio: 'inherit' })
		return { child, waitForExit: waitForChildExit(child) }
	},

	async detectVersion(): Promise<HarnessVersionInfo> {
		return detectCliVersion('claude', ['--version'])
	},
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('claudeHarness', () => {
		test('kind is claude', () => expect(claudeHarness.name).toBe('claude'))
		test('defaultModel is claude-opus-4-6', () => expect(claudeHarness.defaultModel).toBe('claude-opus-4-6'))
		test('passes literal empty model as an argv value', () => {
			expect(claudeInteractiveArgs({ model: '', systemPrompt: 's', cwd: '/tmp/x' })).toEqual([
				'--append-system-prompt',
				's',
				'--model',
				'',
			])
		})
	})
}
