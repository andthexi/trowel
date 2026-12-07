import { randomUUID } from 'node:crypto'

import { confirm as inqConfirm, input as inqInput } from '@inquirer/prompts'

import { changeSchema, receiptSchema } from '../../storages/models.ts'
import { getStorage } from '../../storages/registry.ts'
import type { Change, DeleteBranchPolicy, Storage } from '../../storages/types.ts'
import { classifyChange } from '../../utils/change-state.ts'
import { createGhDelivery, type GhOps } from '../../utils/gh-ops.ts'
import type { GitOps } from '../../utils/git-ops.ts'
import { validateJson } from '../../utils/parse-json.ts'
import { exec } from '../../utils/shell.ts'
import type { ChangeState } from '../../work/change-types.ts'
import { cleanupChange, refuseCurrentCleanupBranch } from '../../work/cleanup.ts'
import { readChangeTerminalEvidence } from '../../work/lifecycle.ts'
import { classifySlicesForChange } from '../../work/slice-states.ts'
import type { ClassifiedSlice } from '../../work/slice-types.ts'
import { finishWorkflowAbort } from '../../work/workflow-abort.ts'
import { exitOnCommandError, loadCommandBase } from '../runtime.ts'
import { restoreStartingBranch, type OpenPr } from './branch.ts'

type AbortRuntime = {
	projectRoot?: string
	storage: Storage
	git: GitOps
	gh: GhOps
	pr: boolean
	deleteBranchPolicy: DeleteBranchPolicy
	abortComment: string | null
	needsRevisionLabel?: string
	interactive?: boolean
	confirm: (msg: string) => Promise<boolean>
	confirmExact: (msg: string, expected: string) => Promise<boolean>
	stdout: (s: string) => void
	listOpenPrs: (branch: string) => Promise<OpenPr[]>
}

type ClassifiedChange = {
	change: Change
	slices: ClassifiedSlice[]
	state: ChangeState
}

async function runAbortChange(changeId: string, rt: AbortRuntime): Promise<void> {
	const back = await rt.git.currentBranch()
	const { change, slices, state } = await classifiedChangeOrThrow(changeId, rt)
	const targetBranch = await changeTargetBranch(change, rt)
	if (abortMayRunCleanup(state)) await refuseCurrentCleanupBranch({ change, slices, targetBranch, rt })
	try {
		await abortChangeByState({ change, slices, state }, targetBranch, rt)
	} finally {
		await restoreStartingBranch(back, targetBranch, rt)
	}
}

function abortMayRunCleanup(state: ChangeState): boolean {
	return (
		state === 'open' ||
		state === 'ready' ||
		state === 'awaiting-review' ||
		state === 'needs-revision' ||
		state === 'aborted'
	)
}

async function classifiedChangeOrThrow(changeId: string, rt: AbortRuntime): Promise<ClassifiedChange> {
	const change = await rt.storage.findChange(changeId)
	if (!change) throw new Error(`Change '${changeId}' not found`)
	const slices = await classifySlicesForChange({ storage: rt.storage, gh: rt.gh, changeId, pr: rt.pr })
	return {
		change,
		slices,
		state: await classifyChange(change, slices, {
			gh: rt.gh,
			git: rt.git,
			needsRevisionLabel: rt.needsRevisionLabel,
		}),
	}
}

async function changeTargetBranch(change: Change, _rt: AbortRuntime): Promise<string> {
	return change.targetBranch
}

async function abortChangeByState(target: ClassifiedChange, targetBranch: string, rt: AbortRuntime): Promise<void> {
	switch (target.state) {
		case 'open':
		case 'ready':
			await abortOpenOrReadyChange(target.change, target.slices, targetBranch, rt)
			return
		case 'awaiting-review':
		case 'needs-revision':
			await abortCloseOutPrChange(target.change, target.slices, targetBranch, target.state, rt)
			return
		case 'aborted':
			rt.stdout(`Change ${target.change.id} is already aborted; running cleanup.\n`)
			await cleanupAfterAbort(target.change, target.slices, targetBranch, rt)
			return
		case 'landed':
		case 'done':
			throw new Error(
				`Change ${target.change.id} is ${target.state}; abort would discard shipped work. Run: trowel change ship ${target.change.id}`,
			)
	}
}

async function abortOpenOrReadyChange(
	change: Change,
	slices: ClassifiedSlice[],
	targetBranch: string,
	rt: AbortRuntime,
): Promise<void> {
	await closeOpenSlicePrs(slices, rt)
	await closeOpenSliceRecords(change.id, slices, rt)
	await rt.storage.abortChange(change.id, abortStorageOptions(rt))
	await cleanupAfterAbort(change, slices, targetBranch, rt)
}

async function abortCloseOutPrChange(
	change: Change,
	slices: ClassifiedSlice[],
	targetBranch: string,
	state: ChangeState,
	rt: AbortRuntime,
): Promise<void> {
	if (!(await confirmAbortCloseOutPrChange(change.id, state, rt))) return
	await closeOpenCloseOutPr(change, rt)
	await closeOpenSlicePrs(slices, rt)
	await closeOpenSliceRecords(change.id, slices, rt)
	await rt.storage.abortChange(change.id, abortStorageOptions(rt))
	await cleanupAfterAbort(change, slices, targetBranch, rt)
}

async function confirmAbortCloseOutPrChange(changeId: string, state: ChangeState, rt: AbortRuntime): Promise<boolean> {
	if (rt.interactive === false)
		throw new Error(
			`Change ${changeId} is ${state}; abort requires an interactive terminal and exact-id confirmation.`,
		)
	const ok = await rt.confirmExact(
		`Change ${changeId} is ${state} with an open Close-out PR. Type '${changeId}' to close it without merging and abort:`,
		changeId,
	)
	if (ok) return true
	rt.stdout('Aborted; nothing changed.\n')
	return false
}

async function closeOpenSlicePrs(slices: ClassifiedSlice[], rt: AbortRuntime): Promise<void> {
	if (!rt.pr) return
	const storedSliceHeads = new Set(
		slices.map((slice) => slice.sliceBranch).filter((branch): branch is string => branch !== null),
	)
	for (const pr of await rt.gh.listOpenPrs()) {
		if (storedSliceHeads.has(pr.headRefName)) await closePrWithoutMerging(pr.number, rt)
	}
}

async function closeOpenCloseOutPr(change: Change, rt: AbortRuntime): Promise<void> {
	const pr = await rt.gh.findAnyPrByHead(change.changeBranch)
	if (pr?.state === 'OPEN') await closePrWithoutMerging(pr.number, rt)
}

async function closePrWithoutMerging(prNumber: number, rt: AbortRuntime): Promise<void> {
	if (rt.abortComment === null) await rt.gh.closePr(prNumber)
	else await rt.gh.closePr(prNumber, { comment: rt.abortComment })
}

async function closeOpenSliceRecords(changeId: string, slices: ClassifiedSlice[], rt: AbortRuntime): Promise<void> {
	for (const slice of slices) {
		if (slice.closedAt === null) await rt.storage.abortSlice(changeId, slice.id, abortStorageOptions(rt))
	}
}

function abortStorageOptions(rt: AbortRuntime): { comment?: string } | undefined {
	return rt.abortComment === null ? undefined : { comment: rt.abortComment }
}

async function cleanupAfterAbort(
	change: Change,
	slices: ClassifiedSlice[],
	targetBranch: string,
	rt: AbortRuntime,
): Promise<void> {
	await cleanupChange({
		change,
		slices,
		targetBranch,
		rt: {
			projectRoot: rt.projectRoot ?? process.cwd(),
			git: rt.git,
			deleteBranchPolicy: rt.deleteBranchPolicy,
			interactive: rt.interactive ?? true,
			confirm: rt.confirm,
			stdout: rt.stdout,
		},
	})
}

export async function abortChange(changeId: string): Promise<void> {
	await exitOnCommandError('change abort', async () => {
		const base = await loadCommandBase('change abort'),
			store = await getStorage(base.config.storage, base.projectRoot, base.projectRoot)
		const provider = createGhDelivery(async (args) => {
			try {
				const result = await exec('gh', args, { cwd: base.projectRoot })
				return { ok: true, stdout: result.stdout, stderr: result.stderr }
			} catch (error) {
				return { ok: false, error: error as Error }
			}
		})
		try {
			const requestId = await store.withSession(async () => {
				const change = await store.read(changeSchema, changeId)
				const terminal = change
					? readChangeTerminalEvidence(change, await store.readHistory(receiptSchema))
					: null
				return terminal?.kind === 'change-abandoned'
					? validateJson(
							receiptSchema.pkField.pipe,
							JSON.stringify(terminal.payload.requestId),
							'Stored terminal Abort request',
						)
					: randomUUID()
			})
			await finishWorkflowAbort(
				{
					store,
					provider,
					mode: 'abort',
					interactive: Boolean(process.stdin.isTTY && process.stdout.isTTY),
					stdout: (s) => {
						process.stdout.write(s)
					},
					confirm: (message) => inqConfirm({ message, default: false }),
					confirmExact: async (message, expected) => (await inqInput({ message })) === expected,
					closePr: async (record) => {
						await exec(
							'gh',
							[
								'api',
								'-X',
								'PATCH',
								`repos/${record.providerRepo}/pulls/${record.number}`,
								'-f',
								'state=closed',
							],
							{ cwd: base.projectRoot },
						)
						return provider.readPr(record.providerRepo, Number(record.number))
					},
				},
				changeId,
				requestId,
			)
		} finally {
			await store.close()
		}
	})
}

if (import.meta.vitest) {
	const { afterEach, describe, test, expect } = import.meta.vitest
	const { recordingGhOps } = await import('../../test-utils/gh-ops-recorder.ts')
	const { noopGitOps } = await import('../../test-utils/git-ops-fixtures.ts')
	const { admitWorkflowCallerChange, setupWorkflowStore } = await import('../../test-utils/workflow-store-fixture.ts')
	const { sliceSchema } = await import('../../storages/models.ts')
	const fixtures: Awaited<ReturnType<typeof setupWorkflowStore>>[] = []
	afterEach(async () => {
		await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
	})

	type FakeStorageState = {
		change: Change | null
		slices: ClassifiedSlice[]
	}

	type GitState = {
		current: string
		branches: Set<string>
		remoteBranches: Set<string>
		ahead: Map<string, number>
		mergedIntoTarget: boolean
	}

	function fakeChange(overrides: Partial<Change> = {}): Change {
		return {
			id: '42',
			title: 'Feature',
			body: '',
			createdAt: '2026-01-01T00:00:00.000Z',
			closedAt: null,
			targetBranch: 'main',
			changeBranch: 'change-42-feature',
			...overrides,
		}
	}

	function fakeSlice(overrides: Partial<ClassifiedSlice> = {}): ClassifiedSlice {
		return {
			id: '43',
			title: 'First Slice',
			body: '',
			state: 'open',
			closedAt: null,
			implementedAt: null,
			auditedAt: null,
			readyForAgent: true,
			needsRevision: false,
			blockedBy: [],
			sliceBranch: `change-42/slice-${overrides.id ?? '43'}-first-slice`,
			prState: null,
			...overrides,
		}
	}

	async function storageFixture(state: FakeStorageState) {
		const fixture = await setupWorkflowStore()
		fixtures.push(fixture)
		if (state.change) await admitWorkflowCallerChange(fixture.store, state.change, state.slices)
		const storage = fixture.storage,
			calls: string[] = []
		const find = storage.findChange.bind(storage),
			slices = storage.findSlices.bind(storage),
			abort = storage.abortChange.bind(storage),
			abortSlice = storage.abortSlice.bind(storage)
		storage.findChange = async (id) => {
			calls.push(`findChange(${id})`)
			return find(id)
		}
		storage.findSlices = async (id) => {
			calls.push('findSlices')
			return slices(id)
		}
		storage.abortChange = async (id, opts) => {
			calls.push(`abortChange(${id})`)
			await abort(id, opts)
		}
		storage.abortSlice = async (changeId, sliceId, opts) => {
			calls.push(`abortSlice(${sliceId})`)
			await abortSlice(changeId, sliceId, opts)
		}
		return { storage, calls, fixture }
	}

	function fakeGit(state: Partial<GitState> = {}): { git: GitOps; calls: string[]; state: GitState } {
		const full: GitState = {
			current: 'main',
			branches: new Set(['main', 'change-42-feature']),
			remoteBranches: new Set(),
			ahead: new Map(),
			mergedIntoTarget: false,
			...state,
		}
		const calls: string[] = []
		const git = noopGitOps({
			currentBranch: async () => full.current,
			baseBranch: async () => 'main',
			branchExists: async (branch) => full.branches.has(branch),
			listLocalBranches: async () => [...full.branches],
			remoteBranchExists: async (branch) => full.remoteBranches.has(branch),
			fetch: async (branch) => {
				calls.push(`fetch(${branch})`)
			},
			commitsAhead: async (branch, base) => {
				calls.push(`commitsAhead(${branch},${base})`)
				return full.ahead.get(`${branch}:${base}`) ?? full.ahead.get(branch) ?? 0
			},
			isMerged: async (branch, base) => {
				calls.push(`isMerged(${branch},${base})`)
				return full.mergedIntoTarget
			},
			checkout: async (branch) => {
				calls.push(`checkout(${branch})`)
				full.current = branch
			},
			deleteBranch: async (branch) => {
				calls.push(`deleteBranch(${branch})`)
				full.branches.delete(branch)
			},
			worktreeList: async () => [],
		})
		return { git, calls, state: full }
	}

	async function runAbortChangeWith(
		args: {
			storageState?: FakeStorageState
			gitState?: Partial<GitState>
			gh?: Partial<GhOps>
			runtime?: Partial<Omit<AbortRuntime, 'storage' | 'git' | 'gh'>>
		} = {},
	): Promise<{
		storageState: FakeStorageState
		storageCalls: string[]
		gitCalls: string[]
		ghCalls: unknown[][]
		stdout: string
		gitState: GitState
	}> {
		const storageState = args.storageState ?? { change: fakeChange(), slices: [] }
		const { storage, calls: storageCalls, fixture } = await storageFixture(storageState)
		const { git, calls: gitCalls, state: gitState } = fakeGit(args.gitState)
		const { gh, calls: ghCalls } = recordingGhOps({ findAnyPrByHead: async () => null, ...args.gh })
		let stdout = ''
		try {
			await runAbortChange('42', {
				projectRoot: fixture.root,
				storage,
				git,
				gh,
				pr: false,
				deleteBranchPolicy: 'never',
				abortComment: 'Closed via trowel',
				interactive: true,
				confirm: async () => false,
				confirmExact: async () => false,
				stdout: (s) => {
					stdout += s
				},
				listOpenPrs: async () => [],
				...args.runtime,
			})
		} finally {
			if (storageState.change) {
				const persisted = await fixture.store.read(changeSchema, storageState.change.id)
				storageState.change.closedAt = persisted!.closedAt
			}
			for (const slice of storageState.slices)
				slice.closedAt = (await fixture.store.read(sliceSchema, slice.id))!.closedAt
		}
		return { storageState, storageCalls, gitCalls, ghCalls, stdout, gitState }
	}

	describe('runAbortChange', () => {
		test('throws when the Change is missing', async () => {
			await expect(runAbortChangeWith({ storageState: { change: null, slices: [] } })).rejects.toThrow(
				/Change '42' not found/,
			)
		})

		test('refuses before exact-id prompting when the current branch is a Cleanup candidate under abort prompt policy', async () => {
			let confirmExactCalls = 0
			const storageState = {
				change: fakeChange(),
				slices: [fakeSlice({ state: 'done', closedAt: '2026-06-04T00:00:00.000Z', readyForAgent: false })],
			}

			await expect(
				runAbortChangeWith({
					storageState,
					gitState: { current: 'change-42-feature', branches: new Set(['main', 'change-42-feature']) },
					gh: { findAnyPrByHead: async () => ({ number: 20, state: 'OPEN' }) },
					runtime: {
						deleteBranchPolicy: 'prompt',
						confirm: async () => {
							throw new Error('should not prompt')
						},
						confirmExact: async () => {
							confirmExactCalls += 1
							throw new Error('should not prompt')
						},
					},
				}),
			).rejects.toThrow(/Switch branches first/)
			expect(confirmExactCalls).toBe(0)
			expect(storageState.change.closedAt).toBeNull()
		})

		test('refuses before closing records when the current branch is a Cleanup candidate under abort always policy', async () => {
			const storageState = { change: fakeChange(), slices: [fakeSlice()] }

			await expect(
				runAbortChangeWith({
					storageState,
					gitState: { current: 'change-42-feature', branches: new Set(['main', 'change-42-feature']) },
					runtime: { deleteBranchPolicy: 'always' },
				}),
			).rejects.toThrow(/Switch branches first/)
			expect(storageState.change.closedAt).toBeNull()
			expect(storageState.slices[0]!.closedAt).toBeNull()
		})

		test('does not refuse the current Cleanup candidate when abort deletion policy is never', async () => {
			const { storageCalls, gitCalls, gitState } = await runAbortChangeWith({
				storageState: { change: fakeChange(), slices: [] },
				gitState: { current: 'change-42-feature', branches: new Set(['main', 'change-42-feature']) },
				runtime: { deleteBranchPolicy: 'never' },
			})

			expect(storageCalls).toContain('abortChange(42)')
			expect(gitCalls.find((call) => call.startsWith('deleteBranch'))).toBeUndefined()
			expect(gitState.current).toBe('change-42-feature')
		})

		test('open Change: closes open Slice PRs without merging, closes records, and cleans local branches under abort policy', async () => {
			const slice = fakeSlice({ id: '43', title: 'First Slice' })
			const sliceBranch = 'change-42/slice-43-first-slice'
			const { storageState, storageCalls, gitCalls, ghCalls } = await runAbortChangeWith({
				storageState: { change: fakeChange(), slices: [slice] },
				gitState: { branches: new Set(['main', 'change-42-feature', sliceBranch]) },
				gh: { listOpenPrs: async () => [{ number: 10, headRefName: sliceBranch, isDraft: true }] },
				runtime: { pr: true, deleteBranchPolicy: 'always' },
			})

			expect(ghCalls).toContainEqual(['closePr', 10, { comment: 'Closed via trowel' }])
			expect(ghCalls.map((call) => call[0])).not.toContain('mergePr')
			expect(storageCalls).toContain('abortSlice(43)')
			expect(storageCalls).toContain('abortChange(42)')
			expect(storageState.change!.closedAt).not.toBeNull()
			expect(gitCalls).toContain('deleteBranch(change-42-feature)')
			expect(gitCalls).toContain(`deleteBranch(${sliceBranch})`)
		})

		test('open Change: closes Slice PRs only when their heads match stored Slice branches exactly', async () => {
			const storedSliceBranch = '42/s1-first-slice'
			const legacyPrefixBranch = 'change-42/slice-stale-old-title'
			const newPrefixBranch = '42/stale-new-prefix'
			const { ghCalls } = await runAbortChangeWith({
				storageState: {
					change: fakeChange(),
					slices: [fakeSlice({ id: '43', sliceBranch: storedSliceBranch })],
				},
				gh: {
					listOpenPrs: async () => [
						{ number: 10, headRefName: storedSliceBranch, isDraft: true },
						{ number: 11, headRefName: legacyPrefixBranch, isDraft: true },
						{ number: 12, headRefName: newPrefixBranch, isDraft: true },
					],
				},
				runtime: { pr: true },
			})

			expect(ghCalls).toContainEqual(['closePr', 10, { comment: 'Closed via trowel' }])
			expect(ghCalls).not.toContainEqual(['closePr', 11, { comment: 'Closed via trowel' }])
			expect(ghCalls).not.toContainEqual(['closePr', 12, { comment: 'Closed via trowel' }])
		})

		test('ready Change: closes any open Slice PRs, closes the Change, and does not touch already-done slice records', async () => {
			const doneSlice = fakeSlice({
				id: '43',
				state: 'done',
				closedAt: '2026-06-04T00:00:00.000Z',
				readyForAgent: false,
			})
			const { storageCalls, ghCalls } = await runAbortChangeWith({
				storageState: { change: fakeChange(), slices: [doneSlice] },
				gh: {
					listOpenPrs: async () => [
						{ number: 11, headRefName: 'change-42/slice-43-first-slice', isDraft: false },
					],
				},
				runtime: { pr: true },
			})

			expect(ghCalls).toContainEqual(['closePr', 11, { comment: 'Closed via trowel' }])
			expect(storageCalls).toContain('abortChange(42)')
			expect(storageCalls.find((call) => call.startsWith('updateSlice'))).toBeUndefined()
		})

		test('awaiting-review Change: declining exact-id confirmation leaves PRs and records untouched', async () => {
			const { storageCalls, ghCalls, stdout } = await runAbortChangeWith({
				storageState: {
					change: fakeChange(),
					slices: [fakeSlice({ state: 'done', closedAt: '2026-06-04T00:00:00.000Z', readyForAgent: false })],
				},
				gh: { findAnyPrByHead: async () => ({ number: 20, state: 'OPEN' }) },
				runtime: { confirmExact: async () => false },
			})

			expect(stdout).toMatch(/Aborted; nothing changed/)
			expect(storageCalls).not.toContain('abortChange(42)')
			expect(ghCalls.find((call) => call[0] === 'closePr')).toBeUndefined()
		})

		test('awaiting-review Change: exact-id confirmation closes Close-out and Slice PRs without merging before cleanup', async () => {
			const slice = fakeSlice({ id: '43', title: 'First Slice' })
			const sliceBranch = 'change-42/slice-43-first-slice'
			const { storageCalls, ghCalls } = await runAbortChangeWith({
				storageState: { change: fakeChange(), slices: [slice] },
				gh: {
					findAnyPrByHead: async (head) =>
						head === 'change-42-feature' ? { number: 20, state: 'OPEN' } : null,
					listOpenPrs: async () => [{ number: 21, headRefName: sliceBranch, isDraft: false }],
				},
				runtime: { pr: true, confirmExact: async (_msg, expected) => expected === '42' },
			})

			expect(ghCalls).toContainEqual(['closePr', 20, { comment: 'Closed via trowel' }])
			expect(ghCalls).toContainEqual(['closePr', 21, { comment: 'Closed via trowel' }])
			expect(ghCalls.map((call) => call[0])).not.toContain('mergePr')
			expect(storageCalls).toContain('abortChange(42)')
		})

		test('already aborted Change: runs cleanup only', async () => {
			const { storageCalls, gitCalls, stdout } = await runAbortChangeWith({
				storageState: { change: fakeChange({ closedAt: '2026-06-04T00:00:00.000Z' }), slices: [] },
				runtime: { deleteBranchPolicy: 'always' },
			})

			expect(stdout).toMatch(/already aborted; running cleanup/)
			expect(storageCalls).not.toContain('abortChange(42)')
			expect(gitCalls).toContain('deleteBranch(change-42-feature)')
		})

		test('landed Change is refused with ship guidance', async () => {
			await expect(
				runAbortChangeWith({
					storageState: {
						change: fakeChange(),
						slices: [
							fakeSlice({ state: 'done', closedAt: '2026-06-04T00:00:00.000Z', readyForAgent: false }),
						],
					},
					gitState: { mergedIntoTarget: true },
				}),
			).rejects.toThrow(/Run: trowel change ship 42/)
		})

		test('done Change is refused with ship guidance', async () => {
			await expect(
				runAbortChangeWith({
					storageState: {
						change: fakeChange({ closedAt: '2026-06-04T00:00:00.000Z' }),
						slices: [
							fakeSlice({ state: 'done', closedAt: '2026-06-04T00:00:00.000Z', readyForAgent: false }),
						],
					},
					gitState: { mergedIntoTarget: true },
				}),
			).rejects.toThrow(/Run: trowel change ship 42/)
		})

		test('null abort comment closes PRs silently', async () => {
			const sliceBranch = 'change-42/slice-43-first-slice'
			const { ghCalls } = await runAbortChangeWith({
				storageState: { change: fakeChange(), slices: [fakeSlice()] },
				gh: { listOpenPrs: async () => [{ number: 10, headRefName: sliceBranch, isDraft: true }] },
				runtime: { pr: true, abortComment: null },
			})

			expect(ghCalls).toContainEqual(['closePr', 10])
		})
	})
}
