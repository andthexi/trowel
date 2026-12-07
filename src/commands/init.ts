import { mkdir, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { confirm, input, select } from '@inquirer/prompts'

import { loadPartialConfig, parseConfigJson, pathForProject } from '../config'
import { emitConfigJsonSchema, type HarnessKind, type PartialConfig } from '../config/schema.ts'
import { resolveProjectRoot } from '../utils/project.ts'

const harnessNames = ['claude', 'codex', 'pi', 'hermes'] as const

type InitPrompts = {
	harnessType: (current: HarnessKind | null) => Promise<HarnessKind>
	storagePath: (current: string | null) => Promise<string>
	harnessModel: (current: string | null) => Promise<string | null>
	hermesProfile: (current: string | null) => Promise<string | null>
	confirm: (message: string) => Promise<boolean>
}

type RunInitOptions = {
	cwd?: string
	prompts: InitPrompts
	stdout?: (text: string) => void
	resolveRoot?: (cwd: string) => Promise<string | null>
}

type RunInitResult = { wrote: boolean; path: string }
type CandidateHarness = { type: HarnessKind; model?: string | null; profile?: string | null }

async function runInit(options: RunInitOptions): Promise<RunInitResult> {
	const cwd = options.cwd ?? process.cwd()
	const root = await (options.resolveRoot ?? resolveProjectRoot)(cwd)
	if (!root) throw new Error(`No project root found from ${cwd}; initialize or enter a project repository first.`)
	const configPath = pathForProject(root)
	let existing: PartialConfig | null
	try {
		existing = await loadPartialConfig(configPath)
	} catch (error) {
		throw new Error(
			`Existing project config is invalid at ${configPath}. Edit it manually; Trowel will not migrate it. ${(error as Error).message}`,
			{ cause: error },
		)
	}

	const previous = existing?.harness as CandidateHarness | undefined
	const type = await options.prompts.harnessType(previous?.type ?? null)
	const storagePath = await options.prompts.storagePath(existing?.storage?.path ?? null)
	const sameHarness = previous?.type === type
	const model = await options.prompts.harnessModel(sameHarness ? (previous?.model ?? null) : null)
	const harness =
		type === 'hermes'
			? {
					type,
					model,
					profile: await options.prompts.hermesProfile(sameHarness ? (previous?.profile ?? null) : null),
				}
			: { type, model }
	const proposed = parseConfigJson(
		JSON.stringify({
			...(existing ?? {}),
			$schema: './schema.json',
			storage: { type: 'json', path: storagePath },
			harness,
		}),
		`Invalid proposed project config at ${configPath}`,
	)
	const schemaPath = path.join(path.dirname(configPath), 'schema.json')
	const configText = `${JSON.stringify(proposed, null, 2)}\n`
	const schemaText = `${JSON.stringify(emitConfigJsonSchema(), null, 2)}\n`
	const message = `About to write project config and schema:\n${configPath}\n${schemaPath}\n\n${configText}\nWrite both files?`
	if (!(await options.prompts.confirm(message))) {
		;(options.stdout ?? ((text) => process.stdout.write(text)))('Aborted; no config or schema files changed.\n')
		return { wrote: false, path: configPath }
	}
	await mkdir(path.dirname(configPath), { recursive: true })
	await writeFile(configPath, configText, 'utf8')
	await writeFile(schemaPath, schemaText, 'utf8')
	return { wrote: true, path: configPath }
}

function optionalText(value: string): string | null {
	return value === '' ? null : value
}
type InitPromptBoundary = {
	confirm: (options: { message: string; default?: boolean }) => Promise<boolean>
	input: (options: { message: string; default?: string }) => Promise<string>
	select: (options: {
		message: string
		choices: Array<{ name: string; value: HarnessKind }>
		default?: HarnessKind
	}) => Promise<HarnessKind>
	cwd?: string
	resolveRoot?: (cwd: string) => Promise<string | null>
}

export async function init(boundary: InitPromptBoundary = { confirm, input, select }): Promise<void> {
	const prompts: InitPrompts = {
		harnessType: async (current) =>
			boundary.select({
				message: 'Root harness type',
				choices: harnessNames.map((name) => ({ name, value: name })),
				default: current ?? undefined,
			}),
		storagePath: async (current) =>
			boundary.input({
				message: 'Equipped JSON storage path (required; relative to project root)',
				default: current ?? undefined,
			}),
		harnessModel: async (current) =>
			optionalText(
				await boundary.input({
					message: 'Harness model override (blank uses harness defaults)',
					default: current ?? '',
				}),
			),
		hermesProfile: async (current) =>
			optionalText(
				await boundary.input({
					message: 'Hermes profile (blank uses active profile)',
					default: current ?? '',
				}),
			),
		confirm: (message) => boundary.confirm({ message, default: true }),
	}
	try {
		await runInit({ prompts, cwd: boundary.cwd, resolveRoot: boundary.resolveRoot })
	} catch (error) {
		process.stderr.write(`trowel init: ${(error as Error).message}\n`)
		process.exit(1)
	}
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterEach } = import.meta.vitest
	const { mkdtemp, rm, readFile: read, writeFile: write, mkdir: makeDir } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')

	async function fixture() {
		const root = await mkdtemp(path.join(tmpdir(), 'trowel-init-'))
		const project = path.join(root, 'project')
		await makeDir(path.join(project, '.git'), { recursive: true })
		return { root, project }
	}

	function prompts(overrides: Partial<InitPrompts> = {}): InitPrompts {
		return {
			harnessType: async () => 'claude',
			storagePath: async () => '.trowel/workflow.json',
			harnessModel: async () => null,
			hermesProfile: async () => null,
			confirm: async () => true,
			...overrides,
		}
	}

	describe('project init', () => {
		let root: string
		let project: string
		let prompt: InitPrompts
		beforeEach(async () => {
			;({ root, project } = await fixture())
			prompt = prompts()
		})
		afterEach(async () => rm(root, { recursive: true, force: true }))

		test('validates and writes project config plus schema after exact confirmation', async () => {
			let message = ''
			prompt.confirm = async (value) => {
				message = value
				return true
			}
			const result = await runInit({ cwd: project, prompts: prompt })
			expect(result.wrote).toBe(true)
			expect(message).toContain(path.join(project, '.trowel', 'config.json'))
			expect(message).toContain(path.join(project, '.trowel', 'schema.json'))
			const raw = JSON.parse(await read(result.path, 'utf8'))
			expect(parseConfigJson(JSON.stringify(raw), 'config').harness.type).toBe('claude')
			expect(raw).toMatchObject({
				$schema: './schema.json',
				storage: { type: 'json', path: '.trowel/workflow.json' },
				harness: { type: 'claude', model: null },
			})
			const schema = JSON.parse(await read(path.join(project, '.trowel', 'schema.json'), 'utf8'))
			expect(schema.properties.harnessOverrides.propertyNames.enum).toEqual(
				(await import('../config/schema.ts')).harnessOperationNames,
			)
		})

		test('decline leaves existing config and schema bytes unchanged', async () => {
			const configPath = path.join(project, '.trowel', 'config.json')
			const schemaPath = path.join(project, '.trowel', 'schema.json')
			await makeDir(path.dirname(configPath), { recursive: true })
			await write(configPath, '{"old":true}', 'utf8')
			await write(schemaPath, '{"oldSchema":true}', 'utf8')
			prompt.confirm = async () => false
			await runInit({ cwd: project, prompts: prompt })
			expect(await read(configPath, 'utf8')).toBe('{"old":true}')
			expect(await read(schemaPath, 'utf8')).toBe('{"oldSchema":true}')
		})

		test('uses explicit production prompt defaults only for saved values', async () => {
			const selectCalls: Array<{ default?: HarnessKind }> = []
			const inputCalls: Array<{ message: string; default?: string }> = []
			const boundary: InitPromptBoundary = {
				cwd: project,
				resolveRoot: async () => project,
				select: async (options) => {
					selectCalls.push(options)
					return 'pi'
				},
				input: async (options) => {
					inputCalls.push(options)
					return options.message.toLowerCase().includes('storage path') ? 'store.json' : ''
				},
				confirm: async () => false,
			}
			await init(boundary)
			expect(selectCalls[0]?.default).toBeUndefined()
			expect(inputCalls.find((call) => /storage path/i.test(call.message))?.default).toBeUndefined()
		})

		test('does not inherit prior harness model or profile when selection switches type', async () => {
			const configPath = path.join(project, '.trowel', 'config.json')
			await makeDir(path.dirname(configPath), { recursive: true })
			await write(
				configPath,
				JSON.stringify({
					storage: { type: 'json', path: 'old.json' },
					harness: { type: 'hermes', model: 'old-model', profile: 'old-profile' },
				}),
				'utf8',
			)
			let modelDefault: string | null | undefined
			let profileDefault: string | null | undefined
			prompt.harnessType = async () => 'codex'
			prompt.storagePath = async () => 'new.json'
			prompt.harnessModel = async (current) => {
				modelDefault = current
				return null
			}
			prompt.hermesProfile = async (current) => {
				profileDefault = current
				return null
			}
			await runInit({ cwd: project, prompts: prompt })
			expect(modelDefault).toBeNull()
			expect(profileDefault).toBeUndefined()
		})

		test('rejects invalid proposed config before writing', async () => {
			const configPath = path.join(project, '.trowel', 'config.json')
			let confirmationCalled = false
			prompt.storagePath = async () => 42 as unknown as string
			prompt.harnessType = async () => 'claude'
			prompt.harnessModel = async () => null
			prompt.confirm = async () => {
				confirmationCalled = true
				return true
			}
			await expect(runInit({ cwd: project, prompts: prompt })).rejects.toThrow(/Invalid proposed project config/)
			expect(confirmationCalled).toBe(false)
			expect(await read(configPath, 'utf8').catch(() => null)).toBeNull()
		})

		test('invalid existing configuration is not rewritten or migrated', async () => {
			const configPath = path.join(project, '.trowel', 'config.json')
			await makeDir(path.dirname(configPath), { recursive: true })
			await write(configPath, '{"storage":"file"}', 'utf8')
			await expect(runInit({ cwd: project, prompts: prompt })).rejects.toThrow(/Edit it manually/)
			expect(await read(configPath, 'utf8')).toBe('{"storage":"file"}')
		})
	})
}
