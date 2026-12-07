import { afterEach, describe, test, expect } from 'vitest'

import type { SliceRecord } from '../storages/models.ts'
import { sliceSchema } from '../storages/models.ts'
import type { Change, Slice } from '../storages/types.ts'
import { admitWorkflowCallerChange, setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'
import type { GhOps } from '../utils/gh-ops.ts'
import type { GitOps } from '../utils/git-ops.ts'
import {
	type PhaseDeps,
	integrateSlice,
	landAudit,
	landImplement,
	landReview,
	prepareAudit,
	prepareImplement,
	prepareReview,
} from './phases.ts'
import type { ClassifiedSlice } from './slice-types.ts'
import type { PhaseCtx } from './types.ts'

type GitCall = { method: string; args: unknown[] }

const fixtures: Awaited<ReturnType<typeof setupWorkflowStore>>[] = []
afterEach(async () => {
	await Promise.all(fixtures.splice(0).map((fixture) => fixture.cleanup()))
})

async function makePhaseDeps(
	overrides: {
		mergeNoFfThrows?: Error
		mergeNoVerify?: boolean
		remoteBranchExists?: (b: string) => boolean
		branchExists?: (b: string) => boolean
		commitsAhead?: number
		mergeConflictPreflight?: GitOps['mergeConflictPreflight']
		sliceBranch?: string | null
	} = {},
): Promise<{
	deps: PhaseDeps
	calls: GitCall[]
	readSlice: () => Promise<SliceRecord | null>
	logs: string[]
}> {
	const calls: GitCall[] = []
	const logs: string[] = []
	const changeId = '1'
	const sliceId = '42'
	const changeBranch = 'change-branch'
	const fixture = await setupWorkflowStore()
	fixtures.push(fixture)
	const createdAt = '2026-06-04T00:00:00.000Z'
	const change: Change = {
		id: changeId,
		title: 'A change',
		body: 'change body',
		createdAt,
		closedAt: null,
		targetBranch: 'main',
		changeBranch,
	}
	const storedSlice: Slice = {
		id: sliceId,
		title: 'A slice',
		body: 'b',
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		readyForAgent: true,
		blockedBy: [],
		sliceBranch: overrides.sliceBranch === undefined ? 'change-1/slice-42-a-slice' : overrides.sliceBranch,
	}
	await admitWorkflowCallerChange(fixture.store, change, [storedSlice])
	const storage = fixture.storage
	const readSlice = () => fixture.store.read(sliceSchema, sliceId)
	const setSliceReadyForAgent = storage.setSliceReadyForAgent.bind(storage)
	const markSliceImplemented = storage.markSliceImplemented.bind(storage)
	const markSliceAudited = storage.markSliceAudited.bind(storage)
	const finalizeSlice = storage.finalizeSlice.bind(storage)
	const abortSlice = storage.abortSlice.bind(storage)
	const updateSliceMetadata = storage.updateSliceMetadata.bind(storage)
	storage.setSliceReadyForAgent = async (parent, id, ready) => {
		calls.push({ method: 'setSliceReadyForAgent', args: [parent, id, ready] })
		await setSliceReadyForAgent(parent, id, ready)
	}
	storage.markSliceImplemented = async (parent, id, at) => {
		calls.push({ method: 'markSliceImplemented', args: [parent, id, at] })
		await markSliceImplemented(parent, id, at)
	}
	storage.markSliceAudited = async (parent, id, at) => {
		calls.push({ method: 'markSliceAudited', args: [parent, id, at] })
		await markSliceAudited(parent, id, at)
	}
	storage.finalizeSlice = async (parent, id) => {
		calls.push({ method: 'finalizeSlice', args: [parent, id] })
		await finalizeSlice(parent, id)
	}
	storage.abortSlice = async (parent, id, options) => {
		calls.push({ method: 'abortSlice', args: [parent, id, options] })
		await abortSlice(parent, id, options)
	}
	storage.updateSliceMetadata = async (parent, id, patch) => {
		calls.push({ method: 'updateSliceMetadata', args: [parent, id, patch] })
		await updateSliceMetadata(parent, id, patch)
	}
	const recorded =
		(method: string) =>
		(...args: unknown[]) => {
			calls.push({ method, args })
			return Promise.resolve()
		}
	const git: GitOps = {
		fetch: recorded('fetch'),
		push: recorded('push'),
		checkout: recorded('checkout'),
		mergeNoFf: async (b, opts) => {
			calls.push({ method: 'mergeNoFf', args: [b, opts] })
			if (overrides.mergeNoFfThrows) throw overrides.mergeNoFfThrows
		},
		mergeAbort: recorded('mergeAbort'),
		mergeNoFfIn: recorded('mergeNoFfIn'),
		mergeSquashIn: recorded('mergeSquashIn'),
		commitWithTemplateIn: recorded('commitWithTemplateIn'),
		mergeAbortIn: recorded('mergeAbortIn'),
		deleteRemoteBranch: recorded('deleteRemoteBranch'),
		remoteBranchExists: async (b) => {
			calls.push({ method: 'remoteBranchExists', args: [b] })
			return overrides.remoteBranchExists ? overrides.remoteBranchExists(b) : true
		},
		createRemoteBranch: recorded('createRemoteBranch'),
		createLocalBranch: recorded('createLocalBranch'),
		pushSetUpstream: recorded('pushSetUpstream'),
		fastForward: recorded('fastForward'),
		currentBranch: async () => 'change-branch',
		baseBranch: async () => 'main',
		branchExists: async (b) => (overrides.branchExists ? overrides.branchExists(b) : true),
		localBranchExists: async (b) => (overrides.branchExists ? overrides.branchExists(b) : true),
		isMerged: async () => false,
		commitsAhead: async (branch, base) => {
			calls.push({ method: 'commitsAhead', args: [branch, base] })
			return overrides.commitsAhead ?? 0
		},
		commitDate: async (ref, worktreePath) => {
			calls.push({ method: 'commitDate', args: [ref, worktreePath] })
			return '2026-06-04T00:00:00.000Z'
		},
		nonMergeCommitSubjects: async (fromExclusive, toInclusive, worktreePath) => {
			calls.push({ method: 'nonMergeCommitSubjects', args: [fromExclusive, toInclusive, worktreePath] })
			return []
		},
		listLocalBranches: async () => [],
		deleteBranch: recorded('deleteBranch'),
		resolveRef: async (ref, worktreePath) => {
			calls.push({ method: 'resolveRef', args: [ref, worktreePath] })
			return ref === 'HEAD' ? 'pushed-head' : ref
		},
		checkoutDetached: recorded('checkoutDetached'),
		resetHard: recorded('resetHard'),
		pushHeadTo: recorded('pushHeadTo'),
		updateLocalBranchRef: recorded('updateLocalBranchRef'),
		worktreeAdd: recorded('worktreeAdd'),
		worktreeAddNewBranch: recorded('worktreeAddNewBranch'),
		worktreeRemove: recorded('worktreeRemove'),
		worktreeList: async () => [],
		restoreAll: recorded('restoreAll'),
		cleanUntracked: recorded('cleanUntracked'),
		cleanAll: recorded('cleanAll'),
		isWorkingTreeCleanIn: async () => true,
		statusShortIn: async () => '',
		isAncestor: async () => false,
		isWorkingTreeClean: async () => true,
		statusShort: async () => '',
		stashPush: recorded('stashPush'),
		stashPop: recorded('stashPop'),
		detectVersion: async () => ({ installed: true, version: '0.0.0' }),
		supportsMergeConflictPreflight: async () => true,
		mergeConflictPreflight: async (destinationRef, sourceRef, cwd) => {
			calls.push({ method: 'mergeConflictPreflight', args: [destinationRef, sourceRef, cwd] })
			return overrides.mergeConflictPreflight
				? overrides.mergeConflictPreflight(destinationRef, sourceRef, cwd)
				: { ok: true }
		},
	}
	const gh: GhOps = {
		createPr: async (opts) => {
			calls.push({ method: 'createPr', args: [opts] })
			return { number: 132, headRefName: opts.head, isDraft: false, url: '#132' }
		},
		findPrNumberByHead: async (head) => {
			calls.push({ method: 'findPrNumberByHead', args: [head] })
			return 132
		},
		editIssueLabels: async (id, patch) => {
			calls.push({ method: 'editIssueLabels', args: [id, patch] })
		},
	} as GhOps
	const deps: PhaseDeps = {
		storage,
		git,
		gh,
		log: (m) => {
			logs.push(m)
		},
		mergeNoVerify: overrides.mergeNoVerify ?? false,
	}
	return { deps, calls, readSlice, logs }
}

const slice: ClassifiedSlice = {
	id: '42',
	title: 'A slice',
	body: 'b',
	state: 'open',
	closedAt: null,
	implementedAt: null,
	auditedAt: null,
	readyForAgent: true,
	needsRevision: false,
	blockedBy: [],
	sliceBranch: 'change-1/slice-42-a-slice',
	prState: null,
}
const ctx: PhaseCtx = {
	changeId: '1',
	changeBranch: 'change-branch',
	config: { pr: false, audit: false, perSliceBranches: true },
}

describe('prepareImplement: stored Slice branch', () => {
	test('stored Slice branch exists remotely → verifies, fetches, and returns it without creation', async () => {
		const { deps, calls } = await makePhaseDeps()
		const prep = await prepareImplement(deps, slice, ctx)
		const methods = calls.map((c) => c.method)
		expect(methods).toContain('remoteBranchExists')
		expect(methods).toContain('fetch')
		expect(methods).not.toContain('createRemoteBranch')
		expect(prep.branch).toBe('change-1/slice-42-a-slice')
	})

	test('stored Slice branch missing remotely → fails instead of creating it', async () => {
		const { deps, calls } = await makePhaseDeps({ remoteBranchExists: () => false })
		await expect(prepareImplement(deps, slice, ctx)).rejects.toThrow(
			/stored Slice branch 'change-1\/slice-42-a-slice'.*missing on origin/,
		)
		const methods = calls.map((c) => c.method)
		expect(methods).toContain('remoteBranchExists')
		expect(methods).not.toContain('createRemoteBranch')
		expect(methods).not.toContain('fetch')
	})

	test('direct shared-branch Slice execution uses the stored Slice branch even when it equals the Change branch', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps({ sliceBranch: 'change-branch' })
		const shared = { ...slice, sliceBranch: 'change-branch' }
		const prep = await prepareImplement(deps, shared, {
			...ctx,
			config: { ...ctx.config, perSliceBranches: false },
		})
		const methods = calls.map((c) => c.method)
		expect(methods).not.toContain('createRemoteBranch')
		expect(methods).toContain('fetch')
		expect(prep.branch).toBe('change-branch')
		expect((await readSlice())?.sliceBranch).toBe('change-branch')
	})

	test('pr:true allows a stored Slice branch equal to the Change branch; later Auditing/PR integration is skipped', async () => {
		const { deps, readSlice } = await makePhaseDeps({ sliceBranch: 'change-branch' })
		const shared = { ...slice, sliceBranch: 'change-branch' }
		const prep = await prepareImplement(deps, shared, {
			...ctx,
			config: { pr: true, audit: false, perSliceBranches: true },
		})
		expect(prep.branch).toBe('change-branch')
		expect((await readSlice())?.sliceBranch).toBe('change-branch')
	})

	test('null Slice branch + perSliceBranches:true creates and stores a fresh per-Slice branch at preparation time', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps({ sliceBranch: null })
		const unassigned = { ...slice, sliceBranch: null }
		const prep = await prepareImplement(deps, unassigned, ctx)
		expect(prep.branch).toBe('change-1/slice-42-a-slice')
		expect((await readSlice())?.sliceBranch).toBe('change-1/slice-42-a-slice')
		expect(unassigned.sliceBranch).toBe('change-1/slice-42-a-slice')
		expect(calls).toContainEqual({
			method: 'createRemoteBranch',
			args: ['change-1/slice-42-a-slice', 'change-branch'],
		})
		expect(calls).toContainEqual({
			method: 'updateSliceMetadata',
			args: ['1', '42', { sliceBranch: 'change-1/slice-42-a-slice' }],
		})
		expect(calls).toContainEqual({ method: 'fetch', args: ['change-1/slice-42-a-slice'] })
	})

	test('null Slice branch + perSliceBranches:false stores the Change branch at preparation time', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps({ sliceBranch: null })
		const unassigned = { ...slice, sliceBranch: null }
		const prep = await prepareImplement(deps, unassigned, {
			...ctx,
			config: { pr: false, audit: false, perSliceBranches: false },
		})
		expect(prep.branch).toBe('change-branch')
		expect((await readSlice())?.sliceBranch).toBe('change-branch')
		expect(calls.map((c) => c.method)).not.toContain('createRemoteBranch')
		expect(calls).toContainEqual({
			method: 'updateSliceMetadata',
			args: ['1', '42', { sliceBranch: 'change-branch' }],
		})
	})
})

describe('landImplement: no-work-needed handling with leftover commits on slice branch', () => {
	test('no-work-needed + slice branch even with Change branch (commitsAhead: 0) → just clear readyForAgent (today behavior)', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps({ commitsAhead: 0 })
		const outcome = await landImplement(
			deps,
			slice,
			{ verdict: 'no-work-needed', notes: 'already done', commits: 0 },
			ctx,
		)
		expect(outcome).toBe('no-work')
		expect((await readSlice())?.closedAt).toBeNull()
		const methods = calls.map((c) => c.method)
		expect(methods).not.toContain('mergeNoFf')
		expect(methods).not.toContain('deleteRemoteBranch')
		expect((await readSlice())?.readyForAgent).toBe(false)
	})

	test('no-work-needed + slice branch ahead of Change branch (commitsAhead > 0) → run merge sequence + close, log the recovery', async () => {
		const { deps, calls, readSlice, logs } = await makePhaseDeps({ commitsAhead: 2 })
		const outcome = await landImplement(
			deps,
			slice,
			{ verdict: 'no-work-needed', notes: 'already done', commits: 0 },
			ctx,
		)
		expect(outcome).toBe('done')
		const methods = calls.map((c) => c.method)
		expect(methods).toContain('mergeNoFf')
		expect((await readSlice())?.closedAt).not.toBeNull()
		expect(methods).not.toContain('deleteRemoteBranch')
		expect((await readSlice())?.closedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
		expect(logs.some((l) => /no-work-needed but slice branch has 2 unmerged commit/.test(l))).toBe(true)
	})

	test('no-work-needed + stored Slice branch equals Change branch → just clear readyForAgent regardless of commitsAhead', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps({ sliceBranch: 'change-branch' })
		deps.git.commitsAhead = async (branch, base) => {
			calls.push({ method: 'commitsAhead', args: [branch, base] })
			return 5
		}
		const shared = { ...slice, sliceBranch: 'change-branch' }
		const outcome = await landImplement(
			deps,
			shared,
			{ verdict: 'no-work-needed', notes: 'done', commits: 0 },
			{ ...ctx, config: { ...ctx.config, perSliceBranches: false } },
		)
		expect(outcome).toBe('no-work')
		expect(calls.map((c) => c.method)).not.toContain('mergeNoFf')
		expect((await readSlice())?.readyForAgent).toBe(false)
	})
})

describe('landImplement: stored branch landing', () => {
	test('ready records implementedAt without finalizing', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps({ sliceBranch: 'change-branch' })
		const shared = { ...slice, sliceBranch: 'change-branch' }
		const outcome = await landImplement(
			deps,
			shared,
			{ verdict: 'ready', commits: 1 },
			{ ...ctx, config: { ...ctx.config, perSliceBranches: false } },
		)
		expect(outcome).toBe('progress')
		expect(calls).toContainEqual({ method: 'push', args: ['change-branch'] })
		expect((await readSlice())?.implementedAt).not.toBeNull()
		expect(calls.map((c) => c.method)).not.toContain('mergeNoFf')
		expect((await readSlice())?.closedAt).toBeNull()
		expect((await readSlice())?.implementedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
	})

	test('pr:true with stored Slice branch equal to Change branch records implementedAt without same-head PR failure', async () => {
		const { deps, readSlice } = await makePhaseDeps({ sliceBranch: 'change-branch' })
		const shared = { ...slice, sliceBranch: 'change-branch' }
		const outcome = await landImplement(
			deps,
			shared,
			{ verdict: 'ready', commits: 1 },
			{ ...ctx, config: { pr: true, audit: false, perSliceBranches: true } },
		)
		expect(outcome).toBe('progress')
		expect((await readSlice())?.implementedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
	})
})

describe('integrateSlice: host-merge failure recovery', () => {
	test('happy path: mergeNoFf succeeds → no mergeAbort call', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps()
		const outcome = await integrateSlice(deps, slice, ctx)
		expect(outcome).toBe('done')
		expect(calls.find((c) => c.method === 'mergeAbort')).toBeUndefined()
		expect((await readSlice())?.closedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
	})

	test('mergeNoFf throws → mergeAbort runs, error re-thrown, push and deleteRemoteBranch NOT reached', async () => {
		const boom = new Error('commit-msg hook rejected the merge')
		const { deps, calls, readSlice } = await makePhaseDeps({ mergeNoFfThrows: boom })
		await expect(integrateSlice(deps, slice, ctx)).rejects.toThrow(boom)
		const methods = calls.map((c) => c.method)
		expect(methods).toContain('mergeAbort')
		expect(methods.indexOf('mergeAbort')).toBeGreaterThan(methods.indexOf('mergeNoFf'))
		expect(methods).not.toContain('deleteRemoteBranch')
		expect(methods.filter((m) => m === 'push')).toHaveLength(0)
		expect((await readSlice())?.closedAt).toBeNull()
	})

	test('merge conflict preflight stops legacy host merge before checkout', async () => {
		const { deps, calls } = await makePhaseDeps({
			mergeConflictPreflight: async () => ({
				ok: false,
				files: ['README.md'],
				messages: 'CONFLICT (content): README.md',
			}),
		})

		await expect(integrateSlice(deps, slice, ctx)).rejects.toThrow(/README\.md/)

		const methods = calls.map((c) => c.method)
		expect(methods).toContain('mergeConflictPreflight')
		expect(methods).not.toContain('checkout')
		expect(methods).not.toContain('mergeNoFf')
	})
})

describe('integrateSlice: Slice PR readiness', () => {
	test('ship.pr true opens a non-draft Slice PR for a distinct Slice branch', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps()
		const outcome = await integrateSlice(deps, slice, {
			...ctx,
			config: { pr: true, audit: false, perSliceBranches: true },
		})
		expect(outcome).toBe('progress')
		expect(calls).toContainEqual({
			method: 'createPr',
			args: [{ title: 'A slice', head: 'change-1/slice-42-a-slice', base: 'change-branch', body: 'Closes #42' }],
		})
		expect(calls.filter((c) => c.method === 'createPr')).toHaveLength(1)
		expect((await readSlice())?.closedAt).toBeNull()
	})
	test('ship.pr true defers an existing draft Slice PR instead of creating a duplicate', async () => {
		const { deps, calls } = await makePhaseDeps()
		const outcome = await integrateSlice(
			deps,
			{ ...slice, prState: 'draft' },
			{ ...ctx, config: { pr: true, audit: true, perSliceBranches: true } },
		)
		expect(outcome).toBe('deferred')
		expect(calls.map((c) => c.method)).not.toContain('createPr')
	})
})

describe('integrateSlice: slice host merges through the reserved merge worktree', () => {
	test('projectRoot merges the slice branch into the Change branch from __merge-slice without checking it out', async () => {
		const { mkdtemp, rm } = await import('node:fs/promises')
		const { tmpdir } = await import('node:os')
		const path = await import('node:path')
		const projectRoot = await mkdtemp(path.join(tmpdir(), 'trowel-phase-merge-'))
		try {
			const { deps, calls, readSlice, logs } = await makePhaseDeps()
			deps.projectRoot = projectRoot

			const outcome = await integrateSlice(deps, slice, ctx)

			const mergeWorktreePath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '1', '__merge-slice')
			expect(outcome).toBe('done')
			expect(calls.map((c) => c.method)).not.toContain('checkout')
			expect(calls).toContainEqual({ method: 'worktreeAdd', args: [mergeWorktreePath, 'origin/change-branch'] })
			expect(calls).toContainEqual({
				method: 'mergeNoFfIn',
				args: [mergeWorktreePath, 'change-1/slice-42-a-slice', { noVerify: false }],
			})
			expect(calls).toContainEqual({ method: 'pushHeadTo', args: [mergeWorktreePath, 'change-branch'] })
			expect(calls).toContainEqual({ method: 'updateLocalBranchRef', args: ['change-branch', 'pushed-head'] })
			expect((await readSlice())?.closedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
			expect(
				logs.some((l) =>
					l.includes(
						'merged change-1/slice-42-a-slice into change-branch; slice branch retained for Cleanup',
					),
				),
			).toBe(true)
		} finally {
			await rm(projectRoot, { recursive: true, force: true })
		}
	})

	test('failed worktree merge reports the preserved __merge-slice path and does not finalize the slice', async () => {
		const { mkdtemp, rm } = await import('node:fs/promises')
		const { tmpdir } = await import('node:os')
		const path = await import('node:path')
		const projectRoot = await mkdtemp(path.join(tmpdir(), 'trowel-phase-merge-fail-'))
		try {
			const boom = new Error('merge conflict')
			const { deps, calls, readSlice } = await makePhaseDeps()
			deps.projectRoot = projectRoot
			deps.git.mergeNoFfIn = async (worktreePath, branch, opts) => {
				calls.push({ method: 'mergeNoFfIn', args: [worktreePath, branch, opts] })
				throw boom
			}

			const mergeWorktreePath = path.join(projectRoot, '.trowel', 'worktrees', 'changes', '1', '__merge-slice')
			await expect(integrateSlice(deps, slice, ctx)).rejects.toThrow(
				`Merge worktree preserved at ${mergeWorktreePath}`,
			)
			expect((await readSlice())?.closedAt).toBeNull()
			expect(calls.map((c) => c.method)).not.toContain('updateLocalBranchRef')
		} finally {
			await rm(projectRoot, { recursive: true, force: true })
		}
	})
})

describe('landAudit', () => {
	test('ready pushes auditor commits and records auditedAt', async () => {
		const { deps, calls, readSlice } = await makePhaseDeps()
		const prep = await prepareAudit(deps, slice, ctx)
		expect(prep).toMatchObject({ branch: 'change-1/slice-42-a-slice', turnIn: { changeBranch: 'change-branch' } })
		const outcome = await landAudit(deps, slice, { verdict: 'ready', commits: 2 }, ctx)
		expect(outcome).toBe('progress')
		expect(calls).toContainEqual({ method: 'push', args: ['change-1/slice-42-a-slice'] })
		expect((await readSlice())?.auditedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
	})
})

describe('prepareReview: PR feedback response', () => {
	test('fetches PR feedback for the Reviewer Turn', async () => {
		const { deps, calls } = await makePhaseDeps()
		deps.gh.fetchPrLineComments = async (prNumber) => {
			calls.push({ method: 'fetchPrLineComments', args: [prNumber] })
			return []
		}
		deps.gh.fetchPrReviews = async (prNumber) => {
			calls.push({ method: 'fetchPrReviews', args: [prNumber] })
			return []
		}
		deps.gh.fetchPrThread = async (prNumber) => {
			calls.push({ method: 'fetchPrThread', args: [prNumber] })
			return []
		}
		const prep = await prepareReview(deps, { ...slice, needsRevision: true }, ctx)
		expect(prep.turnIn).toMatchObject({ pr: { number: 132, branch: 'change-1/slice-42-a-slice' }, feedback: [] })
		expect(calls).toContainEqual({ method: 'fetchPrReviews', args: [132] })
	})
})

describe('landReview: clears needs-revision PR signal', () => {
	test('ready clears matching PR label so enrichment does not requeue review', async () => {
		const { deps, calls } = await makePhaseDeps()
		await landReview(
			deps,
			{ ...slice, needsRevision: true },
			{ verdict: 'ready', commits: 5 },
			{ ...ctx, config: { pr: true, audit: true, perSliceBranches: true } },
		)
		expect(calls).toContainEqual({ method: 'editIssueLabels', args: [132, { remove: ['needs-revision'] }] })
	})

	test('no-work-needed clears matching PR label so enrichment does not requeue review', async () => {
		const { deps, calls } = await makePhaseDeps()
		await landReview(
			deps,
			{ ...slice, needsRevision: true },
			{ verdict: 'no-work-needed', commits: 0 },
			{ ...ctx, config: { pr: true, audit: true, perSliceBranches: true } },
		)
		expect(calls).toContainEqual({ method: 'editIssueLabels', args: [132, { remove: ['needs-revision'] }] })
	})
})

describe('integrateSlice: passes mergeNoVerify through to mergeNoFf opts', () => {
	test('mergeNoVerify: false → mergeNoFf called with { noVerify: false }', async () => {
		const { deps, calls } = await makePhaseDeps({ mergeNoVerify: false })
		await integrateSlice(deps, slice, ctx)
		const merge = calls.find((c) => c.method === 'mergeNoFf')!
		expect(merge.args[1]).toEqual({ noVerify: false })
	})

	test('mergeNoVerify: true → mergeNoFf called with { noVerify: true }', async () => {
		const { deps, calls } = await makePhaseDeps({ mergeNoVerify: true })
		await integrateSlice(deps, slice, ctx)
		const merge = calls.find((c) => c.method === 'mergeNoFf')!
		expect(merge.args[1]).toEqual({ noVerify: true })
	})
})
