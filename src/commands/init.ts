import { mkdir, writeFile } from 'node:fs/promises'
import { homedir } from 'node:os'
import path from 'node:path'

import { confirm, input, select } from '@inquirer/prompts'

import {
	defaultConfig,
	emitConfigJsonSchema,
	loadPartialConfig,
	pathForLayer,
	type InitableLayer,
	type PartialConfig,
} from '../config'
import { harnessFactories } from '../harnesses/registry.ts'
import { storageFactories } from '../storages/registry.ts'
import { resolveProjectRoot } from '../utils/project.ts'

type InitPrompts = {
	storage: (current: string) => Promise<string>
	changesDir: (current: string) => Promise<string>
	harnessType: (current: string) => Promise<string>
	harnessModel: (current: string) => Promise<string>
	hermesProfile: (current: string) => Promise<string>
	shipPr: (current: boolean) => Promise<boolean>
	audit: (current: boolean) => Promise<boolean>
	confirm: (msg: string) => Promise<boolean>
}

type RunInitOptions = {
	layer: InitableLayer
	cwd?: string
	home?: string
	prompts: InitPrompts
	stdout?: (s: string) => void
	// Injectable for tests so flaky-ancestor-.git environments don't poison the project-root resolution.
	resolveRoot?: (cwd: string) => Promise<string | null>
}

type RunInitResult = { wrote: boolean; path: string }
type InitRuntimeContext = {
	cwd: string
	home: string
	stdout: (s: string) => void
	resolveRoot: (cwd: string) => Promise<string | null>
}
type InitTarget = { projectRoot: string | null; filePath: string }

async function runInit(opts: RunInitOptions): Promise<RunInitResult> {
	const ctx = initRuntimeContext(opts)
	const target = await resolveInitTarget(opts, ctx)
	const existing = await loadPartialConfig(target.filePath)
	await emitSchemaFile(target.filePath, ctx.stdout)
	const merged = await buildInitConfig(opts, existing)
	const json = JSON.stringify(merged, null, 2) + '\n'
	return confirmAndWriteInitConfig(opts, target.filePath, json, ctx.stdout)
}

function initRuntimeContext(opts: RunInitOptions): InitRuntimeContext {
	return {
		cwd: valueOrDefault(opts.cwd, process.cwd()),
		home: valueOrDefault(opts.home, homedir()),
		stdout: valueOrDefault(opts.stdout, (s) => process.stdout.write(s)),
		resolveRoot: valueOrDefault(opts.resolveRoot, resolveProjectRoot),
	}
}

function valueOrDefault<T>(value: T | undefined, fallback: T): T {
	return value === undefined ? fallback : value
}

async function resolveInitTarget(opts: RunInitOptions, ctx: InitRuntimeContext): Promise<InitTarget> {
	const projectRoot = await ctx.resolveRoot(ctx.cwd)
	if (requiresProjectRoot(opts.layer) && projectRoot === null) {
		throw new Error(
			`no project root found (no .git/ or .trowel/ walking up from ${ctx.cwd}). Run 'git init' first, or cd into a git repo.`,
		)
	}
	const filePath = pathForLayer(opts.layer, projectRoot, ctx.home)
	if (filePath === null) throw new Error(`cannot resolve config path for layer '${opts.layer}'`)
	return { projectRoot, filePath }
}

function requiresProjectRoot(layer: InitableLayer): boolean {
	return layer === 'project'
}

async function emitSchemaFile(filePath: string, stdout: (s: string) => void): Promise<void> {
	const schemaPath = path.join(path.dirname(filePath), 'schema.json')
	await mkdir(path.dirname(schemaPath), { recursive: true })
	await writeFile(schemaPath, JSON.stringify(emitConfigJsonSchema(), null, 2) + '\n', 'utf8')
	stdout(`Wrote ${schemaPath}\n`)
}

async function buildInitConfig(opts: RunInitOptions, existing: PartialConfig | null): Promise<Record<string, unknown>> {
	const storageAnswer = await opts.prompts.storage(currentStorage(existing))
	const merged = baseInitConfig(existing, storageAnswer)
	if (storageAnswer === 'file') await addFileStorageConfig(opts, existing, merged)
	await addHarnessConfig(opts, existing, merged)
	await addShipConfig(opts, existing, merged)
	await addWorkConfig(opts, existing, merged)
	return merged
}

function baseInitConfig(existing: PartialConfig | null, storage: string): Record<string, unknown> {
	const { $schema: _existingSchema, ...rest } = existing ?? {}
	return { $schema: './schema.json', ...rest, storage }
}

function currentStorage(existing: PartialConfig | null): string {
	return valueOrDefault(existing?.storage, 'file')
}

async function addFileStorageConfig(
	opts: RunInitOptions,
	existing: PartialConfig | null,
	merged: Record<string, unknown>,
): Promise<void> {
	const changesDirAnswer = await opts.prompts.changesDir(currentChangesDir(existing))
	merged.docs = { ...docsConfig(existing), changesDir: changesDirAnswer }
}

function docsConfig(existing: PartialConfig | null): Partial<NonNullable<PartialConfig['docs']>> {
	return existing?.docs ?? {}
}

function currentChangesDir(existing: PartialConfig | null): string {
	return valueOrDefault(docsConfig(existing).changesDir, defaultConfig.docs.changesDir)
}

async function addHarnessConfig(
	opts: RunInitOptions,
	existing: PartialConfig | null,
	merged: Record<string, unknown>,
): Promise<void> {
	const harnessAnswer = await opts.prompts.harnessType(currentHarness(existing))
	if (!harnessFactories[harnessAnswer as keyof typeof harnessFactories])
		throw new Error(`unknown harness '${harnessAnswer}'`)
	const harnessKey = harnessAnswer as keyof typeof harnessFactories
	const selectedBlock = harnessOptions(existing, harnessKey)
	const modelAnswer = await opts.prompts.harnessModel(modelDefaultForHarness(existing, harnessKey))
	const updatedBlock: Record<string, unknown> = { ...selectedBlock, model: modelAnswer.trim() || null }
	if (harnessKey === 'hermes') {
		const profileAnswer = await opts.prompts.hermesProfile(selectedBlock.profile ?? '')
		updatedBlock.profile = profileAnswer.trim() || null
	}
	merged.harness = { ...harnessConfig(existing), type: harnessKey, [harnessKey]: updatedBlock }
}

function harnessConfig(existing: PartialConfig | null): Partial<NonNullable<PartialConfig['harness']>> {
	return existing?.harness ?? {}
}

function currentHarness(existing: PartialConfig | null): string {
	return valueOrDefault(harnessConfig(existing).type, defaultConfig.harness.type)
}

function harnessOptions(
	existing: PartialConfig | null,
	kind: keyof typeof harnessFactories,
): Record<string, string | null | undefined> {
	return (harnessConfig(existing)[kind] ?? {}) as Record<string, string | null | undefined>
}

function modelDefaultForHarness(existing: PartialConfig | null, harnessAnswer: keyof typeof harnessFactories): string {
	return harnessOptions(existing, harnessAnswer).model ?? ''
}

async function addShipConfig(
	opts: RunInitOptions,
	existing: PartialConfig | null,
	merged: Record<string, unknown>,
): Promise<void> {
	const prAnswer = await opts.prompts.shipPr(currentShipPr(existing))
	merged.ship = { ...shipConfig(existing), pr: prAnswer }
}

function shipConfig(existing: PartialConfig | null): Partial<NonNullable<PartialConfig['ship']>> {
	return existing?.ship ?? {}
}

function currentShipPr(existing: PartialConfig | null): boolean {
	return valueOrDefault(shipConfig(existing).pr, defaultConfig.ship.pr)
}

async function addWorkConfig(
	opts: RunInitOptions,
	existing: PartialConfig | null,
	merged: Record<string, unknown>,
): Promise<void> {
	const auditAnswer = await opts.prompts.audit(currentAudit(existing))
	merged.work = { ...workConfig(existing), audit: auditAnswer }
}

function workConfig(existing: PartialConfig | null): Partial<NonNullable<PartialConfig['work']>> {
	return existing?.work ?? {}
}

function currentAudit(existing: PartialConfig | null): boolean {
	return valueOrDefault(workConfig(existing).audit, defaultConfig.work.audit)
}

async function confirmAndWriteInitConfig(
	opts: RunInitOptions,
	filePath: string,
	json: string,
	stdout: (s: string) => void,
): Promise<RunInitResult> {
	const ok = await opts.prompts.confirm(`About to write to ${filePath}:\n\n${json}\nWrite?`)
	if (!ok) {
		stdout(`Aborted; nothing written.\n`)
		return { wrote: false, path: filePath }
	}
	await mkdir(path.dirname(filePath), { recursive: true })
	await writeFile(filePath, json, 'utf8')
	stdout(`Wrote ${filePath}\n`)
	return { wrote: true, path: filePath }
}

export async function init(layerArg: string): Promise<void> {
	const allowed: InitableLayer[] = ['global', 'project']
	if (!allowed.includes(layerArg as InitableLayer)) {
		process.stderr.write(`trowel init: layer must be one of ${allowed.join(' | ')} (got: ${layerArg})\n`)
		process.exit(1)
	}

	const storageChoices = Object.keys(storageFactories).map((name) => ({ name, value: name }))
	const harnessChoices = Object.keys(harnessFactories).map((name) => ({ name, value: name }))
	const prompts: InitPrompts = {
		storage: (current) =>
			select({
				message: 'Storage',
				choices: storageChoices,
				default: current,
			}),
		changesDir: (current) =>
			input({
				message: 'Change docs directory (project-relative)',
				default: current,
				validate: validateChangesDir,
			}),
		harnessType: (current) =>
			select({
				message: 'Harness type',
				choices: harnessChoices,
				default: current,
			}),
		harnessModel: (current) =>
			input({
				message: 'Harness model override (leave blank to use the harness-configured model)',
				default: current,
			}),
		hermesProfile: (current) =>
			input({
				message: 'Hermes profile (leave blank to use the active profile)',
				default: current,
			}),
		shipPr: (current) =>
			confirm({
				message: 'Use PRs for Change shipping and distinct Slice branches (ship.pr)?',
				default: current,
			}),
		audit: (current) =>
			confirm({
				message: 'Run Auditing after implementation (work.audit)?',
				default: current,
			}),
		confirm: (message) => confirm({ message, default: true }),
	}

	try {
		await runInit({ layer: layerArg as InitableLayer, prompts })
	} catch (error) {
		process.stderr.write(`trowel init: ${(error as Error).message}\n`)
		process.exit(1)
	}
}

function validateChangesDir(s: string): true | string {
	if (s.trim() === '') return 'cannot be empty'
	if (path.isAbsolute(s)) return 'must be project-relative (no leading /)'
	return true
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterEach } = import.meta.vitest
	const { mkdtemp, rm, readFile: read, writeFile: write, mkdir: mk } = await import('node:fs/promises')
	const { tmpdir } = await import('node:os')

	type Fixture = { home: string; project: string }

	async function setup(): Promise<Fixture> {
		const tmpRoot = await mkdtemp(path.join(tmpdir(), 'trowel-init-'))
		const home = path.join(tmpRoot, 'home')
		const project = path.join(tmpRoot, 'project')
		await mk(home, { recursive: true })
		await mk(project, { recursive: true })
		await mk(path.join(project, '.git'), { recursive: true })
		return { home, project }
	}

	async function teardown(f: Fixture | undefined) {
		if (!f) return
		await rm(path.dirname(f.home), { recursive: true, force: true })
	}

	function fixedPrompts(storage: string, confirm: boolean, overrides: Partial<InitPrompts> = {}): InitPrompts {
		return {
			storage: async () => storage,
			changesDir: async (current) => current,
			harnessType: async (current) => current,
			harnessModel: async (current) => current,
			hermesProfile: async (current) => current,
			shipPr: async (current) => current,
			audit: async (current) => current,
			confirm: async () => confirm,
			...overrides,
		}
	}

	function runProjectInit(f: Fixture, prompts: InitPrompts, stdout: (s: string) => void = () => {}) {
		return runInit({ layer: 'project', cwd: f.project, home: f.home, prompts, stdout })
	}

	function promptsForFile(overrides: Partial<InitPrompts> = {}): InitPrompts {
		return fixedPrompts('file', true, { shipPr: async () => true, audit: async () => false, ...overrides })
	}

	function promptsForIssue(overrides: Partial<InitPrompts> = {}): InitPrompts {
		return fixedPrompts('issue', true, { shipPr: async () => true, audit: async () => false, ...overrides })
	}

	async function modelDefaultForExistingHarness(
		f: Fixture,
		harness: Record<string, unknown>,
		selected: 'claude' | 'codex' | 'pi' | 'hermes' = 'claude',
	): Promise<string | undefined> {
		const configPath = path.join(f.project, '.trowel', 'config.json')
		await mk(path.dirname(configPath), { recursive: true })
		await write(configPath, JSON.stringify({ harness }), 'utf8')
		let seenModelDefault: string | undefined
		await runProjectInit(
			f,
			promptsForFile({
				harnessType: async () => selected,
				harnessModel: async (current) => {
					seenModelDefault = current
					return current
				},
			}),
		)
		return seenModelDefault
	}

	describe('validateChangesDir', () => {
		test('accepts a normal project-relative path', () => {
			expect(validateChangesDir('docs/changes')).toBe(true)
			expect(validateChangesDir('some/nested/dir')).toBe(true)
		})

		test('rejects empty string', () => {
			expect(validateChangesDir('')).toMatch(/empty/i)
		})

		test('rejects whitespace-only string', () => {
			expect(validateChangesDir('   ')).toMatch(/empty/i)
		})

		test('rejects an absolute path (leading slash)', () => {
			expect(validateChangesDir('/etc/changes')).toMatch(/project-relative/i)
		})
	})

	describe('init: tracer (sparse write for fresh project)', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('writes a sparse file at <projectRoot>/.trowel/config.json with the keys the wizard asked about', async () => {
			const result = await runProjectInit(f, fixedPrompts('file', true))
			expect(result.wrote).toBe(true)
			expect(result.path).toBe(path.join(f.project, '.trowel', 'config.json'))
			const raw = await read(result.path, 'utf8')
			expect(JSON.parse(raw)).toEqual({
				$schema: './schema.json',
				storage: 'file',
				docs: { changesDir: 'docs/changes' },
				harness: { type: 'claude', claude: { model: null } },
				ship: { pr: true },
				work: { audit: false },
			})
		})

		test('emits schema.json alongside the config file', async () => {
			await runProjectInit(f, fixedPrompts('file', true))
			const schemaPath = path.join(f.project, '.trowel', 'schema.json')
			const schema = JSON.parse(await read(schemaPath, 'utf8'))
			expect(schema.title).toBe('Trowel config')
			expect(schema.properties).toMatchObject({ storage: expect.any(Object) })
			expect(schema.properties.ship.properties.mergeabilityPollSeconds).toMatchObject({
				type: 'integer',
				minimum: 0,
				maximum: 600,
			})
		})

		test('written config opens with $schema as the first key', async () => {
			await runProjectInit(f, fixedPrompts('file', true))
			const raw = await read(path.join(f.project, '.trowel', 'config.json'), 'utf8')
			expect(Object.keys(JSON.parse(raw))[0]).toBe('$schema')
		})

		test('global layer emits schema alongside the global config (not project)', async () => {
			await runInit({
				layer: 'global',
				cwd: f.project,
				home: f.home,
				prompts: promptsForFile(),
				stdout: () => {},
			})
			const schemaPath = path.join(f.home, '.trowel', 'schema.json')
			expect(JSON.parse(await read(schemaPath, 'utf8')).title).toBe('Trowel config')
		})
	})

	describe('init: docs.changesDir prompt (file storage)', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('on file storage, prompts for changesDir and writes the answer to docs.changesDir', async () => {
			await runProjectInit(f, promptsForFile({ changesDir: async () => 'custom/changes-here' }))
			const written = JSON.parse(await read(path.join(f.project, '.trowel', 'config.json'), 'utf8'))
			expect(written.docs).toEqual({ changesDir: 'custom/changes-here' })
		})
	})

	describe('init: docs.changesDir on issue storage', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('on issue storage, changesDir prompt is NOT called', async () => {
			let changesDirCalls = 0
			await runProjectInit(
				f,
				promptsForIssue({
					changesDir: async (current) => {
						changesDirCalls++
						return current
					},
				}),
			)
			expect(changesDirCalls).toBe(0)
		})

		test('on issue storage, existing docs.changesDir is preserved as-is in the merged output', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(configPath, JSON.stringify({ storage: 'file', docs: { changesDir: 'keep/me' } }), 'utf8')

			await runProjectInit(f, fixedPrompts('issue', true))
			const merged = JSON.parse(await read(configPath, 'utf8'))
			expect(merged.storage).toBe('issue')
			expect(merged.docs).toEqual({ changesDir: 'keep/me' })
		})
	})

	describe('init: docs.changesDir default resolution', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('fresh project (no existing config) → default is the hard-coded fallback "docs/changes"', async () => {
			let seenDefault: string | undefined
			await runProjectInit(
				f,
				promptsForFile({
					changesDir: async (current) => {
						seenDefault = current
						return current
					},
				}),
			)
			expect(seenDefault).toBe('docs/changes')
		})

		test('existing config with custom docs.changesDir → that value is the prompt default', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(configPath, JSON.stringify({ storage: 'file', docs: { changesDir: 'a/b/c' } }), 'utf8')

			let seenDefault: string | undefined
			await runProjectInit(
				f,
				promptsForFile({
					changesDir: async (current) => {
						seenDefault = current
						return current
					},
				}),
			)
			expect(seenDefault).toBe('a/b/c')
		})
	})

	describe('init: harness model prompt', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('prompts for the selected harness model and writes it into that block', async () => {
			let modelDefault = ''
			await runProjectInit(
				f,
				promptsForFile({
					harnessModel: async (current) => {
						modelDefault = current
						return 'claude-sonnet-4-6'
					},
				}),
			)
			expect(modelDefault).toBe('')
			const written = JSON.parse(await read(path.join(f.project, '.trowel', 'config.json'), 'utf8'))
			expect(written).toMatchObject({ harness: { claude: { model: 'claude-sonnet-4-6' } } })
		})

		test('writes a blank harness model answer as null', async () => {
			await runProjectInit(f, promptsForFile({ harnessModel: async () => '' }))
			const written = JSON.parse(await read(path.join(f.project, '.trowel', 'config.json'), 'utf8'))
			expect(written.harness.claude.model).toBeNull()
		})
	})

	describe('init: harness selection and inactive option preservation', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('fresh project defaults to Claude and does not prompt for a Hermes profile', async () => {
			let seenHarnessDefault: string | undefined
			let profileCalls = 0
			await runProjectInit(
				f,
				promptsForFile({
					harnessType: async (current) => {
						seenHarnessDefault = current
						return current
					},
					hermesProfile: async () => {
						profileCalls++
						return 'unused'
					},
				}),
			)
			expect(seenHarnessDefault).toBe('claude')
			expect(profileCalls).toBe(0)
			const written = JSON.parse(await read(path.join(f.project, '.trowel', 'config.json'), 'utf8'))
			expect(written.harness.type).toBe('claude')
		})

		test('switching harness uses its saved model and preserves inactive blocks', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(
				configPath,
				JSON.stringify({
					harness: { type: 'claude', claude: { model: 'claude-opus-4-6' }, pi: { model: 'pi-model' } },
				}),
				'utf8',
			)

			let seenModelDefault: string | undefined
			await runProjectInit(
				f,
				promptsForFile({
					harnessType: async () => 'pi',
					harnessModel: async (current) => {
						seenModelDefault = current
						return current
					},
				}),
			)
			expect(seenModelDefault).toBe('pi-model')
			const written = JSON.parse(await read(configPath, 'utf8'))
			expect(written.harness).toMatchObject({
				type: 'pi',
				claude: { model: 'claude-opus-4-6' },
				pi: { model: 'pi-model' },
			})
		})

		test('uses the selected block default even when it differs from current type', async () => {
			const seenModelDefault = await modelDefaultForExistingHarness(
				f,
				{
					type: 'claude',
					claude: { model: 'claude-model' },
					codex: { model: 'codex-model' },
				},
				'codex',
			)
			expect(seenModelDefault).toBe('codex-model')
		})

		test('prompts for Hermes profile only when selected and writes blank as null', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(
				configPath,
				JSON.stringify({
					harness: {
						type: 'pi',
						pi: { model: 'pi-model' },
						hermes: { model: 'hermes-model', profile: 'work' },
					},
				}),
				'utf8',
			)
			let profileDefault = ''
			let profileCalls = 0
			await runProjectInit(
				f,
				promptsForFile({
					harnessType: async () => 'hermes',
					hermesProfile: async (current) => {
						profileCalls++
						profileDefault = current
						return '   '
					},
				}),
			)
			expect(profileCalls).toBe(1)
			expect(profileDefault).toBe('work')
			const written = JSON.parse(await read(configPath, 'utf8'))
			expect(written.harness).toMatchObject({
				type: 'hermes',
				pi: { model: 'pi-model' },
				hermes: { model: 'hermes-model', profile: null },
			})
		})
	})

	describe('init: ship.pr and work.audit prompts', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('prompts for ship.pr unconditionally; writes the answer', async () => {
			await runProjectInit(f, promptsForFile({ shipPr: async () => false }))
			const written = JSON.parse(await read(path.join(f.project, '.trowel', 'config.json'), 'utf8'))
			expect(written.ship.pr).toBe(false)
		})

		test('prompts for work.audit unconditionally; writes the answer', async () => {
			let auditCalls = 0
			await runProjectInit(
				f,
				promptsForFile({
					audit: async () => {
						auditCalls++
						return true
					},
				}),
			)
			expect(auditCalls).toBe(1)
			const written = JSON.parse(await read(path.join(f.project, '.trowel', 'config.json'), 'utf8'))
			expect(written.work.audit).toBe(true)
		})

		test('preserves existing ship and work keys not covered by the wizard', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(
				configPath,
				JSON.stringify({
					ship: { mergeMethod: 'squash', mergeabilityPollSeconds: 45 },
					work: { perSliceBranches: false },
				}),
				'utf8',
			)

			await runProjectInit(f, promptsForFile({ shipPr: async () => true, audit: async () => false }))
			const written = JSON.parse(await read(configPath, 'utf8'))
			expect(written.ship).toMatchObject({ pr: true, mergeMethod: 'squash', mergeabilityPollSeconds: 45 })
			expect(written.work).toMatchObject({ audit: false, perSliceBranches: false })
		})
	})

	describe('init: merge with existing file', () => {
		let f: Fixture
		beforeEach(async () => {
			f = await setup()
		})
		afterEach(async () => {
			await teardown(f)
		})

		test('preserves hand-edited keys not covered by the wizard', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(configPath, JSON.stringify({ harness: { claude: { model: 'sonnet' } } }), 'utf8')

			await runProjectInit(f, fixedPrompts('issue', true))

			const merged = JSON.parse(await read(configPath, 'utf8'))
			expect(merged).toMatchObject({
				storage: 'issue',
				harness: { claude: { model: 'sonnet' } },
			})
		})

		test('passes existing storage value to the storage prompt as default', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(configPath, JSON.stringify({ storage: 'issue' }), 'utf8')

			let promptDefault: string | undefined
			await runProjectInit(
				f,
				fixedPrompts('issue', true, {
					storage: async (current) => {
						promptDefault = current
						return 'issue'
					},
				}),
			)
			expect(promptDefault).toBe('issue')
		})

		test("refuses 'project' layer when no project root", async () => {
			await expect(
				runInit({
					layer: 'project',
					cwd: '/tmp/elsewhere',
					home: f.home,
					prompts: promptsForFile(),
					stdout: () => {},
					resolveRoot: async () => null,
				}),
			).rejects.toThrow(/no project root found/i)
		})

		test("'global' layer works without a project root", async () => {
			const result = await runInit({
				layer: 'global',
				cwd: '/tmp/elsewhere',
				home: f.home,
				prompts: promptsForFile(),
				stdout: () => {},
				resolveRoot: async () => null,
			})
			expect(result.wrote).toBe(true)
			expect(result.path).toBe(path.join(f.home, '.trowel', 'config.json'))
			const raw = await read(result.path, 'utf8')
			expect(JSON.parse(raw)).toMatchObject({ storage: 'file' })
		})

		test('user declines confirm → file is not written, returns wrote=false', async () => {
			const result = await runInit({
				layer: 'project',
				cwd: f.project,
				home: f.home,
				prompts: fixedPrompts('issue', false),
				stdout: () => {},
			})
			expect(result.wrote).toBe(false)
			expect(result.path).toBe(path.join(f.project, '.trowel', 'config.json'))
			await expect(read(result.path, 'utf8')).rejects.toThrow(/ENOENT/)
		})

		test('confirm prompt receives the rendered JSON in its message', async () => {
			let confirmMsg = ''
			await runProjectInit(
				f,
				fixedPrompts('issue', true, {
					confirm: async (m) => {
						confirmMsg = m
						return false
					},
				}),
			)
			expect(confirmMsg).toContain('"storage": "issue"')
			expect(confirmMsg).toContain(path.join(f.project, '.trowel', 'config.json'))
		})

		test('rejects an existing file with an invalid config', async () => {
			const configPath = path.join(f.project, '.trowel', 'config.json')
			await mk(path.dirname(configPath), { recursive: true })
			await write(configPath, JSON.stringify({ storage: 'mongo' }), 'utf8')

			await expect(
				runInit({
					layer: 'project',
					cwd: f.project,
					home: f.home,
					prompts: promptsForFile(),
					stdout: () => {},
				}),
			).rejects.toThrow(/Invalid config/)
		})
	})
}
