import { afterEach, describe, test, expect } from 'vitest'

const { runChangeStart } = await import('./legacy-creation.test-utils.ts')
const { default: path } = await import('node:path')
type ChangeStartRuntime = import('./legacy-creation.test-utils.ts').ChangeStartRuntime
const { makeFakes: makeCreationFixture } = await import('./change-start.test-utils.ts')
const { changeSchema, sliceSchema } = await import('../storages/models.ts')
const { mkdtemp, mkdir, writeFile, readFile, rm, stat } = await import('node:fs/promises')
const { tmpdir } = await import('node:os')

const fixtures: Awaited<ReturnType<typeof makeCreationFixture>>[] = []
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})
async function makeFakes(opts: Parameters<typeof makeCreationFixture>[0]) {
	const fixture = await makeCreationFixture(opts)
	fixtures.push(fixture)
	return fixture
}

async function setupTmp(): Promise<{ projectRoot: string; startChangeOutPath: string; cleanup: () => Promise<void> }> {
	const projectRoot = await mkdtemp(path.join(tmpdir(), 'trowel-change-start-cleanup-'))
	await mkdir(path.join(projectRoot, '.trowel'), { recursive: true })
	const startChangeOutPath = path.join(projectRoot, '.trowel', 'start-change-out.json')
	return { projectRoot, startChangeOutPath, cleanup: () => rm(projectRoot, { recursive: true, force: true }) }
}

async function fileExists(p: string): Promise<boolean> {
	try {
		await stat(p)
		return true
	} catch {
		return false
	}
}

async function readStartChangeOutFile(startChangeOutPath: string): Promise<string | null> {
	try {
		return await readFile(startChangeOutPath, 'utf8')
	} catch {
		return null
	}
}

function attachStartChangeOutFile(rt: ChangeStartRuntime, tmp: { projectRoot: string; startChangeOutPath: string }): void {
	rt.projectRoot = tmp.projectRoot
	rt.readStartChangeOut = () => readStartChangeOutFile(tmp.startChangeOutPath)
}

function resumeSpec() {
	return {
		outcome: 'create-change' as const,
		change: { title: 'Resume Me', body: 'body from prior run' },
		slices: [{ title: 'A', body: 'a', blockedBy: [], readyForAgent: true }],
	}
}

function minimalStartChangeOutJson(): string {
	return JSON.stringify({
		outcome: 'create-change',
		change: { title: 't', body: 'b' },
		slices: [{ title: 'A', body: 'b', blockedBy: [], readyForAgent: true }],
	})
}

async function writeStartChangeOut(tmp: { startChangeOutPath: string }, spec = resumeSpec()): Promise<void> {
	await writeFile(tmp.startChangeOutPath, JSON.stringify(spec))
}

async function makeAttachedFakes(tmp: { projectRoot: string; startChangeOutPath: string }, opts: Parameters<typeof makeFakes>[0]) {
	const fakes = await makeFakes(opts)
	attachStartChangeOutFile(fakes.rt, tmp)
	return fakes
}

async function expectRunChangeStartRejectsWithoutCreate(startChangeOut: string, error: RegExp): Promise<void> {
	const { rt, calls, gitState } = await makeFakes({ startChangeOut, currentBranch: 'main' })
	await expect(runChangeStart(rt)).rejects.toThrow(error)
	expect(calls.createChange).toEqual([])
	expect(gitState.current).toBe('main')
}

async function expectAttachedStartChangeOutAbort(
	tmp: { projectRoot: string; startChangeOutPath: string },
	opts: Parameters<typeof makeFakes>[0],
	error: RegExp,
): Promise<void> {
	const { rt, calls } = await makeAttachedFakes(tmp, opts)
	let interactiveCalled = false
	rt.runInteractive = async () => {
		interactiveCalled = true
	}
	rt.confirm = async () => false
	await expect(runChangeStart(rt)).rejects.toThrow(error)
	expect(interactiveCalled).toBe(false)
	expect(calls.createChange).toEqual([])
	expect(await fileExists(tmp.startChangeOutPath)).toBe(true)
}

describe('runChangeStart: existing start-change-out.json offers resume', () => {
	test('valid existing spec + user picks skip → stale file wiped, claude runs fresh grill, new spec materialised', async () => {
		const tmp = await setupTmp()
		try {
			const staleSpec = {
				outcome: 'create-change' as const,
				change: { title: 'STALE', body: 'old' },
				slices: [{ title: 'old-slice', body: 'x', blockedBy: [], readyForAgent: true }],
			}
			await writeFile(tmp.startChangeOutPath, JSON.stringify(staleSpec))

			const freshSpec = {
				outcome: 'create-change' as const,
				change: { title: 'FRESH', body: 'new' },
				slices: [{ title: 'new-slice', body: 'y', blockedBy: [], readyForAgent: true }],
			}

			const { rt, calls } = await makeFakes({
				startChangeOut: null,
				currentBranch: 'main',
			})
			attachStartChangeOutFile(rt, tmp)
			let stalePresentAtRunInteractive: boolean | null = null
			rt.runInteractive = async () => {
				stalePresentAtRunInteractive = await fileExists(tmp.startChangeOutPath)
				await writeFile(tmp.startChangeOutPath, JSON.stringify(freshSpec))
			}
			rt.confirm = async () => false // skip

			await runChangeStart(rt)

			expect(stalePresentAtRunInteractive).toBe(false)
			expect(calls.createChange).toEqual([{ title: 'FRESH', body: 'new' }])
		} finally {
			await tmp.cleanup()
		}
	})

	test('legacy start-out.json is ignored; only start-change-out.json controls resume', async () => {
		const tmp = await setupTmp()
		try {
			await writeFile(
				path.join(tmp.projectRoot, '.trowel', 'start-out.json'),
				JSON.stringify({
					outcome: 'create-change',
					change: { title: 'LEGACY', body: 'old' },
					slices: [{ title: 'legacy-slice', body: 'x', blockedBy: [], readyForAgent: true }],
				}),
			)
			const freshSpec = {
				outcome: 'create-change' as const,
				change: { title: 'FRESH', body: 'new' },
				slices: [{ title: 'new-slice', body: 'y', blockedBy: [], readyForAgent: true }],
			}

			const { rt, calls } = await makeFakes({
				startChangeOut: null,
				currentBranch: 'main',
			})
			attachStartChangeOutFile(rt, tmp)
			rt.runInteractive = async () => {
				await writeFile(tmp.startChangeOutPath, JSON.stringify(freshSpec))
			}

			await runChangeStart(rt)

			expect(calls.createChange).toEqual([{ title: 'FRESH', body: 'new' }])
		} finally {
			await tmp.cleanup()
		}
	})

	test('invalid existing spec + user confirms wipe → file wiped, claude runs fresh grill', async () => {
		const tmp = await setupTmp()
		try {
			await writeFile(tmp.startChangeOutPath, JSON.stringify({ slices: [] })) // missing change

			const freshSpec = {
				outcome: 'create-change' as const,
				change: { title: 'FRESH', body: 'new' },
				slices: [{ title: 'x', body: 'y', blockedBy: [], readyForAgent: true }],
			}

			const { rt, calls } = await makeFakes({
				startChangeOut: null,
				currentBranch: 'main',
			})
			attachStartChangeOutFile(rt, tmp)
			let interactiveCalled = false
			rt.runInteractive = async () => {
				interactiveCalled = true
				await writeFile(tmp.startChangeOutPath, JSON.stringify(freshSpec))
			}
			rt.confirm = async () => true // wipe and start fresh

			await runChangeStart(rt)

			expect(interactiveCalled).toBe(true)
			expect(calls.createChange).toEqual([{ title: 'FRESH', body: 'new' }])
			expect(calls.stdout.join('')).toMatch(/invalid/i)
		} finally {
			await tmp.cleanup()
		}
	})

	test('invalid existing spec + user declines wipe → runChangeStart throws with validation error, file persists', async () => {
		const tmp = await setupTmp()
		try {
			await writeFile(tmp.startChangeOutPath, JSON.stringify({ slices: [] })) // missing change

			await expectAttachedStartChangeOutAbort(tmp, { startChangeOut: null, currentBranch: 'main' }, /Invalid start-change-out\.json/)
		} finally {
			await tmp.cleanup()
		}
	})

	test('preview prints Change title, Change body, and a slice row per slice before the confirm prompt', async () => {
		const tmp = await setupTmp()
		try {
			const spec = {
				outcome: 'create-change' as const,
				change: { title: 'Resume Me', body: 'long body content goes here' },
				slices: [
					{ title: 'first slice', body: 'a', blockedBy: [], readyForAgent: true },
					{ title: 'second slice', body: 'b', blockedBy: [0], readyForAgent: false },
				],
			}
			await writeFile(tmp.startChangeOutPath, JSON.stringify(spec))

			const { rt, calls } = await makeFakes({
				startChangeOut: null,
				currentBranch: 'main',
			})
			attachStartChangeOutFile(rt, tmp)
			let stdoutAtConfirm = ''
			rt.confirm = async () => {
				stdoutAtConfirm = calls.stdout.join('')
				return false // skip — short-circuits the rest of the flow
			}
			// Don't actually run claude on the skip path
			rt.runInteractive = async () => {}

			await expect(runChangeStart(rt)).rejects.toThrow() // claude wrote nothing → missing start-change-out

			expect(stdoutAtConfirm).toContain('Resume Me')
			expect(stdoutAtConfirm).toContain('long body content goes here')
			expect(stdoutAtConfirm).toContain('first slice')
			expect(stdoutAtConfirm).toContain('second slice')
			expect(stdoutAtConfirm).toMatch(/AFK/)
			expect(stdoutAtConfirm).toMatch(/HITL/)
		} finally {
			await tmp.cleanup()
		}
	})

	test('valid existing spec + user confirms continue → claude is skipped, materialisation runs from in-memory spec, file is gone after', async () => {
		const tmp = await setupTmp()
		try {
			await writeStartChangeOut(tmp)

			const { rt, calls } = await makeAttachedFakes(tmp, {
				startChangeOut: null, // not used — readStartChangeOut overridden below
				currentBranch: 'main',
			})
			let interactiveCalls = 0
			rt.runInteractive = async () => {
				interactiveCalls++
			}
			rt.confirm = async () => true // continue

			await runChangeStart(rt)

			expect(interactiveCalls).toBe(0)
			expect(calls.createChange).toEqual([{ title: 'Resume Me', body: 'body from prior run' }])
			expect(calls.createSlice).toHaveLength(1)
			expect(await fileExists(tmp.startChangeOutPath)).toBe(false)
		} finally {
			await tmp.cleanup()
		}
	})

	test('valid existing spec + user confirms continue + preflight would fail → skips preflight and materialises', async () => {
		const tmp = await setupTmp()
		try {
			await writeStartChangeOut(tmp)

			const { rt, calls } = await makeAttachedFakes(tmp, {
				startChangeOut: null,
				currentBranch: 'main',
				preflightFailures: ['working tree dirty'],
			})
			let interactiveCalled = false
			rt.runInteractive = async () => {
				interactiveCalled = true
			}
			rt.confirm = async () => true // continue

			await runChangeStart(rt)

			expect(interactiveCalled).toBe(false)
			expect(calls.createChange).toEqual([{ title: 'Resume Me', body: 'body from prior run' }])
			expect(await fileExists(tmp.startChangeOutPath)).toBe(false)
		} finally {
			await tmp.cleanup()
		}
	})

	test('valid existing spec + user starts fresh + preflight fails → stale start-change-out.json is not cleaned up yet', async () => {
		const tmp = await setupTmp()
		try {
			const spec = {
				outcome: 'create-change' as const,
				change: { title: 'STALE', body: 'old' },
				slices: [{ title: 'old-slice', body: 'x', blockedBy: [], readyForAgent: true }],
			}
			await writeFile(tmp.startChangeOutPath, JSON.stringify(spec))

			await expectAttachedStartChangeOutAbort(
				tmp,
				{ startChangeOut: null, currentBranch: 'main', preflightFailures: ['working tree dirty'] },
				/preflight failed/i,
			)
		} finally {
			await tmp.cleanup()
		}
	})
})

describe('runChangeStart: start-change-out.json lifecycle (real filesystem)', () => {
	test('pre-grill wipe — stale file from a prior run is gone before claude runs and is not re-read', async () => {
		const tmp = await setupTmp()
		try {
			// Stale file left behind by a prior aborted run
			await writeFile(
				tmp.startChangeOutPath,
				JSON.stringify({
					outcome: 'create-change' as const,
					change: { title: 'STALE', body: 'should-not-be-read' },
					slices: [],
				}),
			)

			const { rt, calls } = await makeFakes({
				startChangeOut: null,
				currentBranch: 'main',
			})
			attachStartChangeOutFile(rt, tmp)
			let stalePresentAtRunInteractive: boolean | null = null
			rt.runInteractive = async () => {
				stalePresentAtRunInteractive = await fileExists(tmp.startChangeOutPath)
				// Claude aborts: doesn't write a new file
			}

			await expect(runChangeStart(rt)).rejects.toThrow(/start-change-out.json missing/i)
			expect(stalePresentAtRunInteractive).toBe(false)
			expect(calls.createChange).toEqual([])
			expect(await fileExists(tmp.startChangeOutPath)).toBe(false)
		} finally {
			await tmp.cleanup()
		}
	})

	test('failure path (invalid spec) leaves start-change-out.json on disk for inspection', async () => {
		const tmp = await setupTmp()
		try {
			const invalid = JSON.stringify({ slices: [] }) // missing change
			const { rt } = await makeFakes({ startChangeOut: invalid, currentBranch: 'main' })
			attachStartChangeOutFile(rt, tmp)
			rt.runInteractive = async () => {
				await writeFile(tmp.startChangeOutPath, invalid)
			}
			await expect(runChangeStart(rt)).rejects.toThrow(/Invalid start-change-out\.json/)
			expect(await fileExists(tmp.startChangeOutPath)).toBe(true)
		} finally {
			await tmp.cleanup()
		}
	})

	test('success path deletes start-change-out.json after the summary print', async () => {
		const tmp = await setupTmp()
		try {
			const spec = {
				outcome: 'create-change' as const,
				change: { title: 'T', body: 'B' },
				slices: [{ title: 'S', body: 'B', blockedBy: [], readyForAgent: true }],
			}
			const { rt } = await makeFakes({
				startChangeOut: JSON.stringify(spec),
				currentBranch: 'main',
			})
			attachStartChangeOutFile(rt, tmp)
			rt.runInteractive = async () => {
				await writeFile(tmp.startChangeOutPath, JSON.stringify(spec))
			}
			await runChangeStart(rt)
			expect(await fileExists(tmp.startChangeOutPath)).toBe(false)
		} finally {
			await tmp.cleanup()
		}
	})
})

describe('runChangeStart: missing start-change-out.json (claude aborted)', () => {
	test('prints recovery message, restores BACK_TO, throws', async () => {
		const { rt, calls, gitState } = await makeFakes({
			startChangeOut: null,
			currentBranch: 'main',
		})
		await expect(runChangeStart(rt)).rejects.toThrow(/start-change-out.json missing/i)
		expect(calls.stdout.join('')).toMatch(/git status/i)
		expect(calls.createChange).toEqual([])
		expect(gitState.current).toBe('main')
	})

	test('restores BACK_TO even if claude left the user on a different branch', async () => {
		const { rt, gitState } = await makeFakes({ startChangeOut: null, currentBranch: 'main' })
		rt.runInteractive = async () => {
			gitState.current = 'somewhere-else'
		}
		await expect(runChangeStart(rt)).rejects.toThrow()
		expect(gitState.current).toBe('main')
	})
})

describe('runChangeStart: invalid start-change-out.json', () => {
	test('schema violation (missing change) → re-raises validation error, BACK_TO restored, no createChange', async () => {
		await expectRunChangeStartRejectsWithoutCreate(JSON.stringify({ slices: [] }), /Invalid start-change-out\.json/)
	})

	test('blockedBy cycle → re-raises, no createChange, BACK_TO restored', async () => {
		const cyclic = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 't', body: 'b' },
			slices: [
				{ title: 'A', body: 'b', blockedBy: [1], readyForAgent: true },
				{ title: 'B', body: 'b', blockedBy: [0], readyForAgent: true },
			],
		})
		await expectRunChangeStartRejectsWithoutCreate(cyclic, /cycle/i)
	})
})

describe('runChangeStart: stash dance', () => {
	test('dirty tree → stashPush before createChange, then checkout Change branch, then stashPop (in that order)', async () => {
		const startChangeOut = minimalStartChangeOutJson()
		const { rt, calls } = await makeFakes({
			startChangeOut,
			currentBranch: 'main',
			cleanTree: false,
		})
		await runChangeStart(rt)
		expect(calls.git).toEqual([
			'stashPush',
			'createRemoteBranch(change-1-t,main)',
			'fetch(change-1-t)',
			'checkout(change-1-t)',
			'stashPop',
		])
	})

	test('clean tree → no stashPush/stashPop, just checkout', async () => {
		const startChangeOut = minimalStartChangeOutJson()
		const { rt, calls } = await makeFakes({
			startChangeOut,
			currentBranch: 'main',
			cleanTree: true,
		})
		await runChangeStart(rt)
		expect(calls.git).toEqual(['createRemoteBranch(change-1-t,main)', 'fetch(change-1-t)', 'checkout(change-1-t)'])
	})
})

describe('runChangeStart: stash-pop conflict', () => {
	test('stashPop throws → user stays on Change branch (no restore), error surfaces', async () => {
		const startChangeOut = minimalStartChangeOutJson()
		const { rt, gitState } = await makeFakes({
			startChangeOut,
			currentBranch: 'main',
			cleanTree: false,
			stashPopThrows: new Error('CONFLICT (content): Merge conflict in CONTEXT.md'),
		})
		await expect(runChangeStart(rt)).rejects.toThrow(/conflict/i)
		expect(gitState.current).toBe('change-1-t')
	})
})

describe('runChangeStart: createChange fails after stash', () => {
	test('storage.createChange throws while stashed → stash popped on BACK_TO, BACK_TO restored, error re-raised', async () => {
		const startChangeOut = minimalStartChangeOutJson()
		const { rt, calls, gitState } = await makeFakes({
			startChangeOut,
			currentBranch: 'main',
			cleanTree: false,
			createChangeThrows: new Error('GitHub API down'),
		})
		await expect(runChangeStart(rt)).rejects.toThrow(/GitHub API down/)
		// stash was pushed; createChange failed; stash must be popped back on the original branch
		expect(calls.git).toEqual(['stashPush', 'stashPop'])
		expect(gitState.current).toBe('main')
		expect(gitState.stashStack).toBe(0)
	})
})

describe('runChangeStart: preflight short-circuit', () => {
	test('preflight failures → throws before claude is launched; no createChange', async () => {
		const { rt, calls } = await makeFakes({
			startChangeOut: null,
			preflightFailures: ['working tree dirty', 'gh not authenticated'],
		})
		let claudeRan = false
		rt.runInteractive = async () => {
			claudeRan = true
		}
		await expect(runChangeStart(rt)).rejects.toThrow(/working tree dirty[\s\S]*gh not authenticated/i)
		expect(claudeRan).toBe(false)
		expect(calls.createChange).toEqual([])
	})
})

describe('runChangeStart: summary', () => {
	test('prints Change id, Change branch, slice ids, and a commit-reminder hint after success', async () => {
		const startChangeOut = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Rename Foo', body: 'b' },
			slices: [
				{ title: 'A', body: 'b', blockedBy: [], readyForAgent: true },
				{ title: 'B', body: 'b', blockedBy: [0], readyForAgent: true },
			],
		})
		const { rt, calls } = await makeFakes({
			startChangeOut,
			currentBranch: 'main',
		})
		await runChangeStart(rt)
		const out = calls.stdout.join('')
		expect(out).toMatch(/1/)
		expect(out).toMatch(/change-1-rename-foo/)
		expect(out).toMatch(/2/)
		expect(out).toMatch(/3/)
		expect(out).toMatch(/trowel change work 1/)
		expect(out).toMatch(/commit/i)
	})
})

describe('runChangeStart: happy path', () => {
	test('passes the invocation branch as the Change target branch', async () => {
		const startChangeOutJson = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Target Develop', body: 'spec body' },
			slices: [],
		})
		const { rt, calls } = await makeFakes({
			startChangeOut: startChangeOutJson,
			currentBranch: 'develop',
		})

		await runChangeStart(rt)

		expect(calls.createChange).toEqual([{ title: 'Target Develop', body: 'spec body' }])
	})

	test('creates Change branch metadata before creating Slices without eager Slice branch metadata', async () => {
		const startChangeOutJson = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Rename Foo', body: 'spec body' },
			slices: [
				{ title: 'Rename type', body: 'a', blockedBy: [], readyForAgent: true },
				{ title: 'Update callsites', body: 'b', blockedBy: [0], readyForAgent: false },
			],
		})
		const { rt, calls } = await makeFakes({
			startChangeOut: startChangeOutJson,
			currentBranch: 'main',
		})

		await runChangeStart(rt)

		expect(calls.order).toEqual([
			'createChange(Rename Foo)',
			'createRemoteBranch(change-1-rename-foo,main)',
			'updateChangeMetadata(1,main,change-1-rename-foo)',
			'fetch(change-1-rename-foo)',
			'checkout(change-1-rename-foo)',
			'createSlice(1,Rename type)',
			'createSlice(1,Update callsites)',
			'setSliceBlockers(1,2)',
			'setSliceReadyForAgent(1,2)',
			'setSliceBlockers(1,3)',
			'setSliceReadyForAgent(1,3)',
		])
	})

	test('perSliceBranches:false also leaves Slice branch metadata unassigned until preparation', async () => {
		const startChangeOutJson = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Shared Branch', body: 'spec body' },
			slices: [{ title: 'One Slice', body: 'a', blockedBy: [], readyForAgent: true }],
		})
		const { rt, calls } = await makeFakes({
			startChangeOut: startChangeOutJson,
			currentBranch: 'main',
		})

		await runChangeStart(rt)

		expect(calls.git).toEqual([
			'createRemoteBranch(change-1-shared-branch,main)',
			'fetch(change-1-shared-branch)',
			'checkout(change-1-shared-branch)',
		])
		expect(calls.updateSliceMetadata).toEqual([])
	})

	test('Change metadata update failure is loud after the Change record and branch have been created', async () => {
		const startChangeOutJson = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Metadata Failure', body: 'spec body' },
			slices: [],
		})
		const { rt, calls } = await makeFakes({
			startChangeOut: startChangeOutJson,
			currentBranch: 'main',
			updateChangeMetadataThrows: new Error('storage API down'),
		})

		await expect(runChangeStart(rt)).rejects.toThrow(/failed to update Change metadata for 1: storage API down/)
		expect(calls.order).toEqual([
			'createChange(Metadata Failure)',
			'createRemoteBranch(change-1-metadata-failure,main)',
			'updateChangeMetadata(1,main,change-1-metadata-failure)',
		])
	})

	test('Slice metadata is not updated during start; prepareImplement assigns it later', async () => {
		const startChangeOutJson = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Lazy Slice Metadata', body: 'spec body' },
			slices: [{ title: 'One Slice', body: 'a', blockedBy: [], readyForAgent: true }],
		})
		const { rt, calls } = await makeFakes({
			startChangeOut: startChangeOutJson,
			currentBranch: 'main',
		})

		await runChangeStart(rt)
		expect(calls.order).toContain('createSlice(1,One Slice)')
		expect(calls.order).not.toContain('createRemoteBranch(change-1/slice-2-one-slice,change-1-lazy-slice-metadata)')
		expect(calls.updateSliceMetadata).toEqual([])
	})

	test('claude writes valid 2-slice spec → createChange + 2× createSlice + 2× updateSlice with resolved blockedBy and readyForAgent', async () => {
		const startChangeOutJson = JSON.stringify({
			outcome: 'create-change' as const,
			change: { title: 'Rename Foo', body: 'spec body' },
			slices: [
				{ title: 'Rename type', body: 'a', blockedBy: [], readyForAgent: true },
				{ title: 'Update callsites', body: 'b', blockedBy: [0], readyForAgent: false },
			],
		})
		const { rt, calls, gitState, fixture } = await makeFakes({
			startChangeOut: startChangeOutJson,
			currentBranch: 'main',
		})

		await runChangeStart(rt)

		expect(calls.createChange).toEqual([{ title: 'Rename Foo', body: 'spec body' }])
		expect(calls.createSlice).toEqual([
			{ changeId: '1', spec: { title: 'Rename type', body: 'a' } },
			{ changeId: '1', spec: { title: 'Update callsites', body: 'b' } },
		])
		expect(calls.setSliceBlockers).toEqual([
			{ changeId: '1', sliceId: '2', blockedBy: [] },
			{ changeId: '1', sliceId: '3', blockedBy: ['2'] },
		])
		expect(calls.setSliceReadyForAgent).toEqual([
			{ changeId: '1', sliceId: '2', ready: true },
			{ changeId: '1', sliceId: '3', ready: false },
		])
		expect(gitState.current).toBe('change-1-rename-foo')
		expect(await fixture.store.read(changeSchema, '1')).toMatchObject({
			title: 'Rename Foo',
			targetBranch: 'main',
			changeBranch: 'change-1-rename-foo',
		})
		expect(await fixture.store.list(sliceSchema)).toMatchObject([
			{ id: '2', changeId: '1', blockedBy: [], readyForAgent: true, sliceBranch: null },
			{ id: '3', changeId: '1', blockedBy: ['2'], readyForAgent: false, sliceBranch: null },
		])
	})
})
