import { loadConfig, type ConfigResolution } from '../config'
import { harnessFactories } from '../harnesses/registry.ts'
import { createGh } from '../utils/gh-ops.ts'
import { createRepoGit } from '../utils/git-ops.ts'

export type DoctorCheck = { tag: 'ok' | 'X' | 'i'; label: string; detail: string; failsDoctor: boolean }
type DoctorConfigState = { resolved: ConfigResolution | null; error: Error | null }
type HarnessDetection = { detectVersion: () => Promise<{ installed: boolean; version?: string }> }
type DoctorExternalBoundary = {
	loadConfig: () => Promise<ConfigResolution>
	harnesses: Record<string, HarnessDetection>
	git: {
		detectVersion: () => Promise<{ installed: boolean; version?: string }>
		supportsMergeConflictPreflight: () => Promise<boolean>
	}
	github: { detectVersion: () => Promise<{ installed: boolean }>; isAuthenticated: () => Promise<boolean> }
	write: (text: string) => void
	setExitCode: (code: number) => void
}

export async function doctor(external: Partial<DoctorExternalBoundary> = {}): Promise<void> {
	const checks: DoctorCheck[] = []
	const git = external.git ?? createRepoGit(process.cwd())
	const gh = external.github ?? createGh()
	await addGitCheck(checks, git)
	const state = await loadDoctorConfig(external.loadConfig ?? loadConfig)
	await addHarnessChecks(checks, state.resolved?.config ?? null, external.harnesses ?? harnessFactories)
	await addGhCheck(checks, gh)
	addConfigChecks(checks, state)
	addNodeCheck(checks)
	exitWithDoctorChecks(
		checks,
		external.write ?? ((text) => process.stdout.write(text)),
		external.setExitCode ?? ((code) => process.exit(code)),
	)
}

async function addGitCheck(checks: DoctorCheck[], git: DoctorExternalBoundary['git']): Promise<void> {
	const version = await git.detectVersion()
	if (!version.installed) {
		checks.push({ tag: 'X', label: 'git', detail: 'install git (Trowel work uses Git)', failsDoctor: true })
		return
	}
	const supported = await git.supportsMergeConflictPreflight()
	checks.push({
		tag: supported ? 'ok' : 'X',
		label: 'git',
		detail: supported
			? `v${version.version ?? 'found'}  merge conflict preflight supported`
			: 'upgrade Git for merge-tree conflict preflight',
		failsDoctor: !supported,
	})
}

async function loadDoctorConfig(load: DoctorExternalBoundary['loadConfig']): Promise<DoctorConfigState> {
	try {
		return { resolved: await load(), error: null }
	} catch (error) {
		return { resolved: null, error: error as Error }
	}
}

async function addHarnessChecks(
	checks: DoctorCheck[],
	config: ConfigResolution['config'] | null,
	harnesses: DoctorExternalBoundary['harnesses'],
): Promise<void> {
	const required = new Set<string>()
	if (config) {
		required.add(config.harness.type)
		for (const override of Object.values(config.harnessOverrides ?? {})) if (override) required.add(override.type)
	}
	for (const [kind, adapter] of Object.entries(harnesses)) {
		const result = await adapter.detectVersion()
		const selected = required.has(kind)
		checks.push(
			result.installed
				? {
						tag: 'i',
						label: `${kind} harness`,
						detail: `${result.version ? `v${result.version}` : 'found'}${selected ? '  ← selected' : ''}`,
						failsDoctor: false,
					}
				: {
						tag: selected ? 'X' : 'i',
						label: `${kind} harness`,
						detail: `not installed${selected ? '  ← selected by project config' : ''}`,
						failsDoctor: selected,
					},
		)
	}
}

async function addGhCheck(checks: DoctorCheck[], gh: DoctorExternalBoundary['github']): Promise<void> {
	const version = await gh.detectVersion()
	if (!version.installed) {
		checks.push({
			tag: 'X',
			label: 'gh',
			detail: 'not installed (install from https://cli.github.com/)',
			failsDoctor: true,
		})
		return
	}
	const authenticated = await gh.isAuthenticated()
	checks.push({
		tag: authenticated ? 'ok' : 'X',
		label: 'gh',
		detail: authenticated ? 'authenticated' : 'not authenticated (run `gh auth login`)',
		failsDoctor: !authenticated,
	})
}

function addConfigChecks(checks: DoctorCheck[], state: DoctorConfigState): void {
	if (state.error) {
		checks.push({ tag: 'X', label: 'config', detail: state.error.message, failsDoctor: true })
		return
	}
	checks.push({ tag: 'ok', label: 'project root', detail: state.resolved!.projectRoot, failsDoctor: false })
	checks.push({ tag: 'ok', label: 'project config', detail: state.resolved!.loaded[0]!.path, failsDoctor: false })
}

function addNodeCheck(checks: DoctorCheck[]): void {
	const [major = 0, minor = 0, patch = 0] = process.versions.node.split('.').map(Number)
	const supported = major > 24 || (major === 24 && (minor > 11 || (minor === 11 && patch >= 0)))
	checks.push({
		tag: supported ? 'ok' : 'X',
		label: 'Node.js',
		detail: `${process.versions.node}${supported ? '' : '  requires >=24.11.0'}`,
		failsDoctor: !supported,
	})
}

function exitWithDoctorChecks(
	checks: DoctorCheck[],
	write: DoctorExternalBoundary['write'],
	setExitCode: DoctorExternalBoundary['setExitCode'],
): void {
	for (const check of checks) write(`${check.tag.padEnd(3)} ${check.label.padEnd(24)}  ${check.detail}\n`)
	setExitCode(checks.every((check) => !check.failsDoctor) ? 0 : 1)
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	describe('doctor checks', () => {
		test('fails Doctor when the configured root and an operation override are missing', async () => {
			const calls: string[] = []
			const harnesses = {
				claude: { detectVersion: async () => ({ installed: false }) },
				codex: { detectVersion: async () => ({ installed: false }) },
				pi: { detectVersion: async () => ({ installed: false }) },
				hermes: { detectVersion: async () => ({ installed: false }) },
			}
			const config = {
				storage: { type: 'json', path: '' },
				harness: { type: 'claude', model: null },
				harnessOverrides: {
					changeStart: null,
					lane: null,
					sliceImplement: null,
					sliceAudit: { type: 'codex', model: null },
					sliceReview: null,
					changeImplement: null,
					changeAudit: null,
					changeReview: null,
					revisionPlan: null,
					failureClassify: null,
					conflictResolve: null,
					environmentRepair: null,
				},
				$schema: undefined,
				abort: { comment: 'Closed via trowel', deleteBranch: 'prompt' },
				ship: {
					pr: { change: true, slice: true },
					review: { change: true, slice: true },
					mergeMethod: 'merge',
					deleteBranch: 'prompt',
					mergeabilityPollSeconds: 30,
				},
				turn: { copyToWorktree: [], maxConcurrent: 3 },
				work: {
					audit: { change: true, slice: true },
					gate: [],
					recovery: { maxAttempts: 1 },
					rework: { maxAttempts: 1 },
					loopPollSeconds: 30,
				},
				labels: { readyForAgent: 'ready-for-agent', needsRevision: 'needs-revision', change: 'change' },
			} satisfies ConfigResolution['config']
			const resolved = {
				config,
				projectRoot: '/project',
				loaded: [{ layer: 'project' as const, path: '/project/.trowel/config.json', content: config }],
			}
			await doctor({
				loadConfig: async () => resolved,
				harnesses,
				git: {
					detectVersion: async () => ({ installed: true }),
					supportsMergeConflictPreflight: async () => true,
				},
				github: { detectVersion: async () => ({ installed: true }), isAuthenticated: async () => true },
				write: (text) => calls.push(text),
				setExitCode: (code) => calls.push(`exit:${code}`),
			})
			expect(calls.find((call) => call.includes('claude harness'))).toContain('selected by project config')
			expect(calls.find((call) => call.includes('codex harness'))).toContain('selected by project config')
			expect(calls.find((call) => call.includes('pi harness'))).toContain('not installed')
			expect(calls.at(-1)).toBe('exit:1')
		})
		test('reports the supported Node floor', () => {
			const checks: DoctorCheck[] = []
			addNodeCheck(checks)
			expect(checks[0]?.detail).toContain(process.versions.node)
		})
	})
}
