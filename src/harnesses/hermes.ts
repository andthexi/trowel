import { detectCliVersion, spawnHarness, spawnPrintCommand, waitForChildExit } from './process.ts'
import type {
	HarnessAdapter,
	HarnessSpawnHandle,
	HarnessSpawnInteractiveArgs,
	HarnessSpawnPrintArgs,
	HarnessVersionInfo,
} from './types.ts'

function modelArgs(model: string | null): string[] {
	return model === null ? [] : ['--model', model]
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
		test('omits only nullish model/profile argv values', () => {
			expect(hermesPrintArgs({ model: null, prompt: 'query', cwd: '/tmp/x', logStream: process.stdout })).toEqual(
				['chat', '--query-file', '-', '--oneshot', '--format', 'stream-json', '--source', 'tool', '--yolo'],
			)
			expect(hermesInteractiveArgs({ model: null, profile: null, systemPrompt: 'sys', cwd: '/tmp/x' })).toEqual([
				'chat',
				'--cli',
			])
		})
		test('preserves literal empty model/profile values', () => {
			expect(hermesInteractiveArgs({ model: '', profile: '', systemPrompt: 'sys', cwd: '/tmp/x' })).toEqual([
				'--profile',
				'',
				'chat',
				'--cli',
				'--model',
				'',
			])
		})
		test('passes named profiles to both interactive and print', () => {
			expect(
				hermesInteractiveArgs({
					model: null,
					profile: 'named profile',
					systemPrompt: 'sys',
					cwd: '/tmp/x',
				}).slice(0, 3),
			).toEqual(['--profile', 'named profile', 'chat'])
			expect(
				hermesPrintArgs({
					model: null,
					profile: 'named profile',
					prompt: 'query',
					cwd: '/tmp/x',
					logStream: process.stdout,
				}).slice(0, 3),
			).toEqual(['--profile', 'named profile', 'chat'])
		})
		test('sets only the ephemeral system-prompt variable', () =>
			expect(hermesInteractiveEnv({ BASE: 'kept' }, 'sys')).toEqual({
				BASE: 'kept',
				HERMES_EPHEMERAL_SYSTEM_PROMPT: 'sys',
			}))
	})
}
