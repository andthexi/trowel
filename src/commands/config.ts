import { configReferenceEntries, loadConfig, type ConfigReferenceEntry } from '../config'
import { resolveProjectRoot } from '../utils/project.ts'

export async function showConfig(): Promise<void> {
	const root = await resolveProjectRoot(process.cwd())
	if (!root) throw new Error('No project root found; config help remains available without project config.')
	const resolved = await loadConfig(root)
	process.stdout.write(`# Project config\n\n${resolved.loaded[0]!.path}\n\n`)
	process.stdout.write(`# Effective config\n\n${JSON.stringify(resolved.config, null, 2)}\n\n`)
	process.stdout.write('# Config reference\n\n')
	for (const entry of configReferenceEntries()) process.stdout.write(formatConfigReferenceEntry(entry))
}

function formatConfigReferenceEntry(entry: ConfigReferenceEntry): string {
	const defaultText = 'default' in entry ? `  default=${JSON.stringify(entry.default)}` : ''
	const lines = [`${entry.path}${defaultText}`, `  ${entry.description}`]
	if (entry.examples !== undefined)
		lines.push(`  examples: ${entry.examples.map((example) => JSON.stringify(example)).join(', ')}`)
	return `${lines.join('\n')}\n`
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	describe('formatConfigReferenceEntry', () => {
		test('renders project config path, defaults, descriptions and examples', () => {
			expect(
				formatConfigReferenceEntry({
					path: 'work.recovery.maxAttempts',
					default: 1,
					description: 'Attempts.',
					examples: [0, 1],
				}),
			).toBe('work.recovery.maxAttempts  default=1\n  Attempts.\n  examples: 0, 1\n')
		})
	})
}
