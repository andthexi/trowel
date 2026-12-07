import { v, type Pipe, type PipeOutput } from 'valleyed'

export const harnessOperationNames = [
	'changeStart',
	'lane',
	'sliceImplement',
	'sliceAudit',
	'sliceReview',
	'changeImplement',
	'changeAudit',
	'changeReview',
	'revisionPlan',
	'failureClassify',
	'conflictResolve',
	'environmentRepair',
] as const

const modelPipe = v.defaults(v.nullable(v.string()), null)
const harnessPipe = v.discriminate((value) => value?.type, {
	claude: v.object({
		type: v.meta(v.is('claude' as const), {
			description: 'Required discriminator selecting the configured agent harness adapter.',
			examples: ['claude'],
		}),
		model: v.meta(v.defaults(v.nullable(v.string()), null), {
			description: 'Claude model override; null uses Claude’s configured model.',
			examples: ['claude-opus-4-6'],
		}),
	}),
	codex: v.object({
		type: v.meta(v.is('codex' as const), {
			description: 'Required discriminator selecting the configured agent harness adapter.',
			examples: ['codex'],
		}),
		model: v.meta(v.defaults(v.nullable(v.string()), null), {
			description: 'Codex model override; null uses Codex’s configured model.',
			examples: ['gpt-5.1-codex'],
		}),
	}),
	pi: v.object({
		type: v.meta(v.is('pi' as const), {
			description: 'Required discriminator selecting the configured agent harness adapter.',
			examples: ['pi'],
		}),
		model: v.meta(v.defaults(v.nullable(v.string()), null), {
			description: 'Pi model override; null uses Pi’s configured model.',
			examples: ['anthropic/claude-sonnet-4-5'],
		}),
	}),
	hermes: v.object({
		type: v.meta(v.is('hermes' as const), {
			description: 'Required discriminator selecting the configured agent harness adapter.',
			examples: ['hermes'],
		}),
		model: v.meta(modelPipe, {
			description: 'Hermes model override; null uses its active profile’s configured model.',
			examples: ['provider/model'],
		}),
		profile: v.meta(v.defaults(v.nullable(v.string()), null), {
			description: 'Named Hermes profile; null uses the active profile.',
			examples: ['work', null],
		}),
	}),
})
const storagePipe = v.discriminate((value) => value?.type, {
	json: v.object({
		type: v.is('json' as const),
		path: v.meta(v.string(), {
			description:
				'Path to the project Equipped JSON workflow store; relative paths resolve from the owning project root.',
			examples: ['.trowel/workflow.json'],
		}),
	}),
})
const defaults = {
	abort: { comment: 'Closed via trowel', deleteBranch: 'prompt' },
	ship: {
		pr: { change: true, slice: true },
		review: { change: true, slice: true },
		mergeMethod: 'merge',
		deleteBranch: 'prompt',
		mergeabilityPollSeconds: 30,
	},
	turn: { copyToWorktree: [] as string[], maxConcurrent: 3 },
	work: {
		audit: { change: true, slice: true },
		gate: [] as string[],
		recovery: { maxAttempts: 1 },
		rework: { maxAttempts: 1 },
		loopPollSeconds: 30,
	},
} as const
const labelDefaults = { readyForAgent: 'ready-for-agent', needsRevision: 'needs-revision', change: 'change' }
const labelsPipe = v.defaults(
	v.object({
		readyForAgent: v.defaults(v.string(), labelDefaults.readyForAgent),
		needsRevision: v.defaults(v.string(), labelDefaults.needsRevision),
		change: v.defaults(v.string(), labelDefaults.change),
	}),
	labelDefaults,
)
const abortPipe = v.defaults(
	v.object({
		comment: v.defaults(v.nullable(v.string()), defaults.abort.comment),
		deleteBranch: v.defaults(v.in(['always', 'never', 'prompt'] as const), defaults.abort.deleteBranch),
	}),
	defaults.abort,
)
const shipPipe = v.defaults(
	v.object({
		pr: v.defaults(
			v.object({ change: v.defaults(v.boolean(), true), slice: v.defaults(v.boolean(), true) }),
			defaults.ship.pr,
		),
		review: v.defaults(
			v.object({ change: v.defaults(v.boolean(), true), slice: v.defaults(v.boolean(), true) }),
			defaults.ship.review,
		),
		mergeMethod: v.defaults(v.in(['merge', 'squash', 'rebase'] as const), defaults.ship.mergeMethod),
		deleteBranch: v.defaults(v.in(['always', 'never', 'prompt'] as const), defaults.ship.deleteBranch),
		mergeabilityPollSeconds: v.defaults(
			v.number().pipe(v.int()).pipe(v.gte(0)).pipe(v.lte(600)),
			defaults.ship.mergeabilityPollSeconds,
		),
	}),
	defaults.ship,
)
const turnPipe = v.defaults(
	v.object({
		copyToWorktree: v.defaults(v.array(v.string()), defaults.turn.copyToWorktree),
		maxConcurrent: v.defaults(v.nullable(v.number()), defaults.turn.maxConcurrent),
	}),
	defaults.turn,
)
const workPipe = v.defaults(
	v.object({
		audit: v.defaults(
			v.object({ change: v.defaults(v.boolean(), true), slice: v.defaults(v.boolean(), true) }),
			defaults.work.audit,
		),
		gate: v.defaults(v.array(v.string()), defaults.work.gate),
		recovery: v.defaults(
			v.object({ maxAttempts: v.defaults(v.number().pipe(v.int()).pipe(v.gte(0)), 1) }),
			defaults.work.recovery,
		),
		rework: v.defaults(
			v.object({ maxAttempts: v.defaults(v.number().pipe(v.int()).pipe(v.gte(0)), 1) }),
			defaults.work.rework,
		),
		loopPollSeconds: v.defaults(
			v.number().pipe(v.int()).pipe(v.gte(1)).pipe(v.lte(3600)),
			defaults.work.loopPollSeconds,
		),
	}),
	defaults.work,
)
const schemaAnnotationPipe = v.optional(
	v.meta(v.string(), {
		description: 'Path to the generated JSON Schema file used by editors for Trowel config completion.',
		examples: ['./schema.json'],
	}),
)
const overridesPipe = v.optional(
	v.meta(v.record(v.in([...harnessOperationNames]), v.nullish(harnessPipe)), {
		description: `Independent harness overrides by workflow operation (${harnessOperationNames.join(', ')}); null or omitted entries use the root harness.`,
	}),
)

export const configPipe = v.object({
	$schema: schemaAnnotationPipe,
	storage: v.meta(storagePipe, { description: 'Required Equipped JSON workflow store configuration.' }),
	harness: v.meta(harnessPipe, {
		description: 'Required root agent harness. Operation overrides are independently configured.',
	}),
	harnessOverrides: overridesPipe,
	abort: v.meta(abortPipe, { description: 'Abort behavior for abandoning a Change and running Cleanup.' }),
	ship: v.meta(shipPipe, { description: 'Ship and Close-out behavior for completing a Change.' }),
	turn: v.meta(turnPipe, { description: 'Execution settings for agent work.' }),
	work: v.meta(workPipe, { description: 'Verification and loop behavior for scoped Change work and Project work.' }),
	labels: v.meta(labelsPipe, {
		description: 'Repository hold labels retained until all PR caller paths are migrated.',
	}),
})
export const initConfigPipe = v.object({
	$schema: schemaAnnotationPipe,
	storage: v.optional(storagePipe),
	harness: v.optional(harnessPipe),
	harnessOverrides: overridesPipe,
	abort: v.optional(abortPipe),
	ship: v.optional(shipPipe),
	turn: v.optional(turnPipe),
	work: v.optional(workPipe),
	labels: v.optional(labelsPipe),
})

const configJsonPipe = v.fromJson(configPipe)
const initConfigJsonPipe = v.fromJson(initConfigPipe)
const compiledValidationPipes = [configPipe, initConfigPipe, configJsonPipe, initConfigJsonPipe]
for (const pipe of compiledValidationPipes) v.compile(pipe, { allErrors: true })

export function parseConfigJson(json: string, label: string): Config {
	return parseValidatedJson(configJsonPipe, json, label)
}

export function parsePartialConfigJson(json: string, label: string): PartialConfig {
	return parseValidatedJson(initConfigJsonPipe, json, label)
}

function parseValidatedJson<T>(pipe: Pipe<any, T>, json: string, label: string): T {
	const result = v.validate(pipe, json)
	if (!result.valid) {
		const messages = result.error.messages
			.map((message) => `  · ${message.message ?? JSON.stringify(message)}`)
			.join('\n')
		throw new Error(`${label}:\n${messages}`)
	}
	return result.value
}

export type Config = PipeOutput<typeof configPipe>
export type PartialConfig = PipeOutput<typeof initConfigPipe>
export type HarnessKind = 'claude' | 'codex' | 'pi' | 'hermes'
export type HarnessOperation = (typeof harnessOperationNames)[number]
export type HarnessConfig = PipeOutput<typeof harnessPipe>

export function resolveHarnessForOperation(config: Config, operation: HarnessOperation): HarnessConfig {
	return config.harnessOverrides?.[operation] ?? config.harness
}

export function emitConfigJsonSchema(): Record<string, unknown> {
	return { $schema: 'http://json-schema.org/draft-07/schema#', ...v.schema(configPipe, { title: 'Trowel config' }) }
}

export type ConfigReferenceEntry = { path: string; description: string; default?: unknown; examples?: unknown[] }
type SchemaNode = {
	description?: string
	default?: unknown
	examples?: unknown[]
	properties?: Record<string, SchemaNode>
	oneOf?: SchemaNode[]
	additionalProperties?: SchemaNode | boolean
	const?: string
}

export function configReferenceEntries(
	schema: Record<string, unknown> = emitConfigJsonSchema(),
): ConfigReferenceEntry[] {
	return collectConfigReferenceEntries(schema as SchemaNode)
}

function collectConfigReferenceEntries(node: SchemaNode, prefix = ''): ConfigReferenceEntry[] {
	const entries: ConfigReferenceEntry[] = []
	const properties = node.properties ?? {}
	for (const [key, child] of Object.entries(properties)) {
		const fieldPath = prefix ? `${prefix}.${key}` : key
		const entry = configReferenceEntry(fieldPath, child)
		if (entry) entries.push(entry)
		entries.push(...collectConfigReferenceEntries(child, fieldPath))
	}
	for (const branch of node.oneOf ?? []) {
		const branchPath = prefix === 'harness' ? `${prefix}.${branch.properties?.type?.const ?? '*'}` : prefix
		entries.push(...collectConfigReferenceEntries(branch, branchPath))
	}
	if (node.additionalProperties && typeof node.additionalProperties === 'object')
		entries.push(...collectConfigReferenceEntries(node.additionalProperties, `${prefix}.*`))
	return entries
}

function configReferenceEntry(path: string, node: SchemaNode): ConfigReferenceEntry | null {
	if (node.description === undefined) return null
	const entry: ConfigReferenceEntry = { path, description: node.description }
	if ('default' in node) entry.default = node.default
	if (node.examples !== undefined) entry.examples = node.examples
	return entry
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	describe('configPipe', () => {
		test('requires root harness and explicit JSON store; ordinary unknown keys strip', () => {
			expect(v.validate(configPipe, {}).valid).toBe(false)
			expect(v.validate(configPipe, { storage: 'file', harness: { type: 'claude' } }).valid).toBe(false)
			const parsed = v.validate(configPipe, {
				storage: { type: 'json', path: '' },
				harness: { type: 'hermes' },
				extra: true,
			})
			expect(parsed.valid).toBe(true)
			if (!parsed.valid) return
			expect(parsed.value.storage).toEqual({ type: 'json', path: '' })
			expect(parsed.value.harness).toEqual({ type: 'hermes', model: null, profile: null })
			expect('extra' in parsed.value).toBe(false)
		})
		test('validates operation harnesses and rejects unsupported keys', () => {
			const record = Object.fromEntries(harnessOperationNames.map((name) => [name, null]))
			const parsed = v.validate(configPipe, {
				storage: { type: 'json', path: 'x' },
				harness: { type: 'claude', model: 'root' },
				harnessOverrides: { ...record, sliceAudit: { type: 'hermes', profile: '' } },
			})
			expect(parsed.valid).toBe(true)
			if (!parsed.valid) return
			expect(parsed.value.harnessOverrides?.sliceAudit).toEqual({ type: 'hermes', model: null, profile: '' })
			expect(resolveHarnessForOperation(parsed.value, 'changeAudit')).toEqual(parsed.value.harness)
			expect(
				v.validate(configPipe, {
					storage: { type: 'json', path: 'x' },
					harness: { type: 'claude' },
					harnessOverrides: { unsupported: null },
				}).valid,
			).toBe(false)
		})
		test('applies independent defaults and preserves empty model', () => {
			const parsed = v.validate(configPipe, {
				storage: { type: 'json', path: 'x' },
				harness: { type: 'codex', model: '' },
			})
			expect(parsed.valid).toBe(true)
			if (!parsed.valid) return
			expect(parsed.value.harness).toEqual({ type: 'codex', model: '' })
			expect(parsed.value.ship).toMatchObject({
				pr: { change: true, slice: true },
				review: { change: true, slice: true },
			})
			expect(parsed.value.work).toMatchObject({
				audit: { change: true, slice: true },
				gate: [],
				recovery: { maxAttempts: 1 },
				rework: { maxAttempts: 1 },
			})
		})
		test('allows an omitted or empty override group and nullish operation entries', () => {
			const root = { storage: { type: 'json', path: '' }, harness: { type: 'claude', model: 'root-model' } }
			for (const value of [
				root,
				{ ...root, harnessOverrides: {} },
				{ ...root, harnessOverrides: { sliceAudit: null } },
			]) {
				expect(v.validate(configPipe, value).valid).toBe(true)
			}
		})
		test('rejects an invalid nested operation harness through the public config pipe', () => {
			const root = { storage: { type: 'json', path: 'x' }, harness: { type: 'claude' } }
			for (const override of [{}, { model: 'x' }, { type: 'unknown' }, { type: 'codex', model: 1 }]) {
				expect(v.validate(configPipe, { ...root, harnessOverrides: { sliceImplement: override } }).valid).toBe(
					false,
				)
			}
		})
		test('rejects absent or null override groups and unknown operation names', () => {
			const root = { storage: { type: 'json', path: 'x' }, harness: { type: 'claude' } }
			for (const overrides of [null, { unsupported: null }]) {
				expect(v.validate(configPipe, { ...root, harnessOverrides: overrides }).valid).toBe(false)
			}
		})
		test('does not inherit root options into a supplied operation harness', () => {
			const parsed = v.validate(configPipe, {
				storage: { type: 'json', path: 'x' },
				harness: { type: 'codex', model: 'root-model' },
				harnessOverrides: { sliceImplement: { type: 'pi' } },
			})
			expect(parsed.valid).toBe(true)
			if (parsed.valid) expect(parsed.value.harnessOverrides?.sliceImplement).toEqual({ type: 'pi', model: null })
		})
		test('binds every exact operation key and resolves empty and nullish options literally', () => {
			const overrides = Object.fromEntries(
				harnessOperationNames.map((name) => [name, { type: 'codex', model: '' }]),
			)
			const parsed = v.validate(configPipe, {
				storage: { type: 'json', path: '' },
				harness: { type: 'claude' },
				harnessOverrides: overrides,
			})
			expect(parsed.valid).toBe(true)
			if (!parsed.valid) return
			for (const operation of harnessOperationNames)
				expect(parsed.value.harnessOverrides?.[operation]).toEqual({ type: 'codex', model: '' })
			expect(resolveHarnessForOperation(parsed.value, 'sliceImplement')).toEqual({ type: 'codex', model: '' })
			const nullish = v.validate(configPipe, {
				storage: { type: 'json', path: 'x' },
				harness: { type: 'claude' },
				harnessOverrides: { lane: null },
			})
			if (nullish.valid)
				expect(resolveHarnessForOperation(nullish.value, 'lane')).toEqual({ type: 'claude', model: null })
		})
	})
	describe('config reference', () => {
		test('reports every override record entry and each harness discriminator', () => {
			const entries = configReferenceEntries()
			expect(entries.some((entry) => entry.path === 'harnessOverrides'))
			expect(entries.filter((entry) => entry.path === 'harnessOverrides.*.type')).toHaveLength(4)
			expect(entries).toContainEqual(
				expect.objectContaining({
					path: 'harnessOverrides.*.type',
					description: expect.stringContaining('configured agent harness'),
				}),
			)
			for (const kind of ['claude', 'codex', 'pi', 'hermes'])
				expect(entries).toContainEqual(expect.objectContaining({ path: `harness.${kind}.type` }))
		})
	})
}
