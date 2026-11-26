import { detectCliVersion, spawnHarness, spawnPrintCommand, waitForChildExit } from './process.ts'
import type {
	HarnessAdapter,
	HarnessSpawnHandle,
	HarnessSpawnInteractiveArgs,
	HarnessSpawnPrintArgs,
	HarnessVersionInfo,
} from './types.ts'

function modelArgs(model: string | null): string[] {
	return model ? ['--model', model] : []
}

function profileArgs(profile: string | null | undefined): string[] {
	return profile === null || profile === undefined ? [] : ['--profile', profile]
}

function hermesPrintArgs(args: HarnessSpawnPrintArgs): string[] {
	return [
		...profileArgs(args.profile),
		'chat',
		'--query-file',
		'-',
		'--oneshot',
		'--format',
		'stream-json',
		'--source',
		'tool',
		'--yolo',
		...modelArgs(args.model),
	]
}

function hermesInteractiveArgs(args: HarnessSpawnInteractiveArgs): string[] {
	const out = [...profileArgs(args.profile), 'chat', '--cli', ...modelArgs(args.model)]
	if (args.initialPrompt) out.push('-q', args.initialPrompt)
	return out
}

function hermesInteractiveEnv(
	env: Record<string, string | undefined>,
	systemPrompt: string,
): Record<string, string | undefined> {
	return { ...env, HERMES_EPHEMERAL_SYSTEM_PROMPT: systemPrompt }
}

export const hermesHarness: HarnessAdapter = {
	name: 'hermes',
	// Hermes is provider-agnostic; a null model lets its active profile choose.
	defaultModel: '',

	async spawnPrint(args: HarnessSpawnPrintArgs): Promise<HarnessSpawnHandle> {
		return spawnPrintCommand('hermes', hermesPrintArgs(args), {
			cwd: args.cwd,
			prompt: args.prompt,
			logStream: args.logStream,
		})
	},

	async spawnInteractive(args: HarnessSpawnInteractiveArgs): Promise<HarnessSpawnHandle> {
		const child = spawnHarness('hermes', hermesInteractiveArgs(args), {
			cwd: args.cwd,
			stdio: 'inherit',
			env: hermesInteractiveEnv(process.env, args.systemPrompt),
		})
		return { child, waitForExit: waitForChildExit(child) }
	},

	async detectVersion(): Promise<HarnessVersionInfo> {
		return detectCliVersion('hermes', ['--version', '-V'])
	},
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('hermesHarness', () => {
		test('print args use one-shot stream-json mode and omit a null model', () => {
			const args = {
				model: null,
				prompt: 'do thing',
				cwd: '/tmp/x',
				logStream: process.stdout,
			} satisfies HarnessSpawnPrintArgs
			expect(hermesPrintArgs(args)).toEqual([
				'chat',
				'--query-file',
				'-',
				'--oneshot',
				'--format',
				'stream-json',
				'--source',
				'tool',
				'--yolo',
			])
		})

		test('print args pass an explicit model override', () => {
			const args = {
				model: 'provider/model',
				prompt: 'do thing',
				cwd: '/tmp/x',
				logStream: process.stdout,
			} satisfies HarnessSpawnPrintArgs
			expect(hermesPrintArgs(args)).toContainEqual('--model')
			expect(hermesPrintArgs(args)).toContainEqual('provider/model')
		})

		test('interactive args seed an initial prompt and omit a null model/profile', () => {
			const args = {
				model: null,
				profile: null,
				systemPrompt: 'system',
				cwd: '/tmp/x',
				initialPrompt: 'do thing',
			} satisfies HarnessSpawnInteractiveArgs
			expect(hermesInteractiveArgs(args)).toEqual(['chat', '--cli', '-q', 'do thing'])
		})

		test.each([
			[
				'interactive',
				hermesInteractiveArgs({ model: null, profile: 'named profile', systemPrompt: 'system', cwd: '/tmp/x' }),
			],
			[
				'print',
				hermesPrintArgs({
					model: null,
					profile: 'named profile',
					prompt: 'do thing',
					cwd: '/tmp/x',
					logStream: process.stdout,
				}),
			],
		])('places a named profile before chat in %s argv as a literal value', (_mode, argv) => {
			expect(argv.slice(0, 3)).toEqual(['--profile', 'named profile', 'chat'])
		})

		test('keeps a Hermes model separate from other harness settings', () => {
			const argv = hermesInteractiveArgs({
				model: 'a model with spaces',
				profile: null,
				systemPrompt: 'system',
				cwd: '/tmp/x',
			})
			expect(argv).toEqual(['chat', '--cli', '--model', 'a model with spaces'])
		})

		test('interactive environment adds only the ephemeral system prompt', () => {
			const env = hermesInteractiveEnv({ BASE: 'kept' }, 'system')
			expect(env).toEqual({ BASE: 'kept', HERMES_EPHEMERAL_SYSTEM_PROMPT: 'system' })
		})
	})
}
