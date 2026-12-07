import { detectCliVersion, spawnHarness, spawnPrintCommand, waitForChildExit } from './process.ts'
import type {
	HarnessAdapter,
	HarnessSpawnHandle,
	HarnessSpawnInteractiveArgs,
	HarnessSpawnPrintArgs,
	HarnessVersionInfo,
} from './types.ts'

function piInteractiveArgs(args: HarnessSpawnInteractiveArgs): string[] {
	const out = ['--append-system-prompt', args.systemPrompt, ...modelArgs(args.model)]
	if (args.initialPrompt) out.push(args.initialPrompt)
	return out
}

function modelArgs(model: string | null): string[] {
	return model === null ? [] : ['--model', model]
}

export const piHarness: HarnessAdapter = {
	name: 'pi',
	defaultModel: 'anthropic/claude-sonnet-4-5',

	async spawnPrint(args: HarnessSpawnPrintArgs): Promise<HarnessSpawnHandle> {
		return spawnPrintCommand(
			'pi',
			['-p', '--mode', 'json', ...modelArgs(args.model), '--no-session', args.prompt],
			{
				cwd: args.cwd,
				logStream: args.logStream,
			},
		)
	},

	async spawnInteractive(args: HarnessSpawnInteractiveArgs): Promise<HarnessSpawnHandle> {
		const child = spawnHarness('pi', piInteractiveArgs(args), { cwd: args.cwd, stdio: 'inherit' })
		return { child, waitForExit: waitForChildExit(child) }
	},

	async detectVersion(): Promise<HarnessVersionInfo> {
		return detectCliVersion('pi', ['--version'])
	},
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	describe('piHarness', () => {
		test('kind is pi', () => expect(piHarness.name).toBe('pi'))
		test('defaultModel uses a provider prefix', () =>
			expect(piHarness.defaultModel.startsWith('anthropic/')).toBe(true))
		test('preserves an explicit empty model in interactive argv', () => {
			expect(piInteractiveArgs({ model: '', systemPrompt: 's', cwd: '/tmp/x' })).toEqual([
				'--append-system-prompt',
				's',
				'--model',
				'',
			])
		})
	})
}
