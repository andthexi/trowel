import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import { changeSchema, sliceSchema } from '../storages/models.ts'
import type { Change, Slice, Storage } from '../storages/types.ts'
import { createRepoGit, type GitOps } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { setupTestRepoWithBare } from './git-repo.ts'
import { admitWorkflowCallerChange, setupWorkflowStore } from './workflow-store-fixture.ts'

export type LocalSliceMergeFixture = {
	projectRoot: string
	git: GitOps
	storage: Storage
	state: { change: Change; slice: Slice }
	commitOnBranch: (branch: string, file: string, content: string) => Promise<void>
	currentBranch: () => Promise<string>
	cleanup: () => Promise<void>
}

export async function setupLocalSliceMergeFixture(
	opts: {
		changeId?: string
		changeBranch?: string
		currentBranch?: string
		slice?: Partial<Slice>
	} = {},
): Promise<LocalSliceMergeFixture> {
	const fixture = await setupTestRepoWithBare({ prefix: 'trowel-local-slice-merge-' })
	const git = createRepoGit(fixture.work)
	const changeId = opts.changeId ?? '1'
	const changeBranch = opts.changeBranch ?? `change-${changeId}-feature`
	const currentBranch = opts.currentBranch ?? 'main'
	await createRemoteChangeBranch(fixture.work, changeBranch)
	if (currentBranch !== 'main')
		await exec('git', ['-C', fixture.work, 'checkout', '-q', '-b', currentBranch, 'origin/main'])

	const state = {
		change: {
			id: changeId,
			title: 'Feature',
			body: '',
			createdAt: '2026-01-01T00:00:00.000Z',
			closedAt: null,
			targetBranch: 'main',
			changeBranch,
		},
		slice: testSlice(changeId, opts.slice),
	}
	if (state.slice.sliceBranch !== null && state.slice.sliceBranch !== changeBranch)
		await createRemoteSliceBranch(fixture.work, state.slice.sliceBranch, changeBranch)

	const repository = await setupWorkflowStore()
	try {
		await admitWorkflowCallerChange(repository.store, state.change, [state.slice])
	} catch (error) {
		await repository.cleanup()
		await fixture.cleanup()
		throw error
	}
	const storage = repository.storage
	const synchronize = async () => {
		Object.assign(state.change, await repository.store.read(changeSchema, state.change.id))
		Object.assign(state.slice, await repository.store.read(sliceSchema, state.slice.id))
	}
	const finalize = storage.finalizeSlice.bind(storage),
		implement = storage.markSliceImplemented.bind(storage),
		audit = storage.markSliceAudited.bind(storage),
		metadata = storage.updateSliceMetadata.bind(storage)
	storage.finalizeSlice = async (...args) => {
		await finalize(...args)
		await synchronize()
	}
	storage.markSliceImplemented = async (...args) => {
		await implement(...args)
		await synchronize()
	}
	storage.markSliceAudited = async (...args) => {
		await audit(...args)
		await synchronize()
	}
	storage.updateSliceMetadata = async (...args) => {
		await metadata(...args)
		await synchronize()
	}
	return {
		projectRoot: fixture.work,
		git,
		storage,
		state,
		commitOnBranch: (branch, file, content) => commitOnBranch(fixture.work, branch, file, content),
		currentBranch: () => currentBranchName(fixture.work),
		cleanup: async () => {
			await repository.cleanup()
			await fixture.cleanup()
		},
	}
}

async function createRemoteChangeBranch(repo: string, branch: string): Promise<void> {
	await exec('git', ['-C', repo, 'branch', branch, 'origin/main'])
	await exec('git', ['-C', repo, 'push', '-q', 'origin', `${branch}:${branch}`])
}

async function createRemoteSliceBranch(repo: string, branch: string, changeBranch: string): Promise<void> {
	await exec('git', ['-C', repo, 'branch', branch, changeBranch])
	await exec('git', ['-C', repo, 'push', '-q', 'origin', `${branch}:${branch}`])
}

function testSlice(changeId: string, overrides: Partial<Slice> = {}): Slice {
	const id = overrides.id ?? '2'
	return {
		id,
		title: 'Implement A',
		body: 'spec',
		closedAt: null,
		implementedAt: null,
		auditedAt: null,
		readyForAgent: true,
		blockedBy: [],
		sliceBranch: `change-${changeId}/slice-${id}-implement-a`,
		...overrides,
	}
}

async function commitOnBranch(repo: string, branch: string, file: string, content: string): Promise<void> {
	const tempRoot = await mkdtemp(path.join(tmpdir(), 'trowel-turn-wt-'))
	const worktreePath = path.join(tempRoot, 'wt')
	try {
		await exec('git', ['-C', repo, 'worktree', 'add', '-q', worktreePath, branch])
		await writeFile(path.join(worktreePath, file), content)
		await exec('git', ['-C', worktreePath, 'add', file])
		await exec('git', ['-C', worktreePath, 'commit', '-q', '-m', `commit ${file}`])
		await exec('git', ['-C', repo, 'worktree', 'remove', '-f', worktreePath])
	} finally {
		await rm(tempRoot, { recursive: true, force: true })
	}
}

async function currentBranchName(repo: string): Promise<string> {
	return (await exec('git', ['-C', repo, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
}
