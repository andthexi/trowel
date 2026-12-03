import type { ChangeStartRuntime } from './legacy-creation.test-utils.ts'
import type { ChangeMetadataPatch, CreateChange, CreateSlice, SliceMetadataPatch } from '../storages/types.ts'
import { noopGitOps } from '../test-utils/git-ops-fixtures.ts'
import { setupWorkflowStore } from '../test-utils/workflow-store-fixture.ts'

export type FakeCalls = {
	createChange: CreateChange[]
	createSlice: Array<{ changeId: string; spec: CreateSlice }>
	updateChangeMetadata: Array<{ changeId: string; patch: ChangeMetadataPatch }>
	setSliceBlockers: Array<{ changeId: string; sliceId: string; blockedBy: string[] }>
	setSliceReadyForAgent: Array<{ changeId: string; sliceId: string; ready: boolean }>
	updateSliceMetadata: Array<{ changeId: string; sliceId: string; patch: SliceMetadataPatch }>
	stdout: string[]
	git: string[]
	order: string[]
}

export type FakeGitState = {
	current: string
	clean: boolean
	stashStack: number
}

export type MakeFakesOpts = {
	startChangeOut: string | null
	currentBranch?: string
	cleanTree?: boolean
	preflightFailures?: string[]
	createChangeThrows?: Error
	stashPopThrows?: Error
	updateChangeMetadataThrows?: Error
	updateSliceMetadataThrows?: Error
}

export async function makeFakes(opts: MakeFakesOpts) {
	const calls: FakeCalls = {
		createChange: [],
		createSlice: [],
		updateChangeMetadata: [],
		setSliceBlockers: [],
		setSliceReadyForAgent: [],
		updateSliceMetadata: [],
		stdout: [],
		git: [],
		order: [],
	}
	const gitState: FakeGitState = {
		current: opts.currentBranch ?? 'main',
		clean: opts.cleanTree ?? true,
		stashStack: 0,
	}
	const fixture = await setupWorkflowStore()
	const storage = fixture.storage
	const createChange = storage.createChange.bind(storage)
	const createSlice = storage.createSlice.bind(storage)
	const updateChangeMetadata = storage.updateChangeMetadata.bind(storage)
	const updateSliceMetadata = storage.updateSliceMetadata.bind(storage)
	const setSliceBlockers = storage.setSliceBlockers.bind(storage)
	const setSliceReadyForAgent = storage.setSliceReadyForAgent.bind(storage)
	Object.assign(storage, {
		createChange: async (spec: Parameters<typeof storage.createChange>[0]) => {
			calls.createChange.push(spec)
			calls.order.push(`createChange(${spec.title})`)
			if (opts.createChangeThrows) throw opts.createChangeThrows
			return createChange({ ...spec, targetBranch: spec.targetBranch ?? gitState.current })
		},
		updateChangeMetadata: async (changeId: string, patch: ChangeMetadataPatch) => {
			calls.updateChangeMetadata.push({ changeId, patch })
			calls.order.push(`updateChangeMetadata(${changeId},${patch.targetBranch ?? ''},${patch.changeBranch ?? ''})`)
			if (opts.updateChangeMetadataThrows) throw opts.updateChangeMetadataThrows
			await updateChangeMetadata(changeId, patch)
		},
		createSlice: async (changeId: string, spec: CreateSlice) => {
			calls.createSlice.push({ changeId, spec })
			calls.order.push(`createSlice(${changeId},${spec.title})`)
			return createSlice(changeId, spec)
		},
		setSliceBlockers: async (changeId: string, sliceId: string, blockedBy: string[]) => {
			calls.setSliceBlockers.push({ changeId, sliceId, blockedBy })
			calls.order.push(`setSliceBlockers(${changeId},${sliceId})`)
			await setSliceBlockers(changeId, sliceId, blockedBy)
		},
		setSliceReadyForAgent: async (changeId: string, sliceId: string, ready: boolean) => {
			calls.setSliceReadyForAgent.push({ changeId, sliceId, ready })
			calls.order.push(`setSliceReadyForAgent(${changeId},${sliceId})`)
			await setSliceReadyForAgent(changeId, sliceId, ready)
		},
		updateSliceMetadata: async (changeId: string, sliceId: string, patch: SliceMetadataPatch) => {
			calls.updateSliceMetadata.push({ changeId, sliceId, patch })
			calls.order.push(`updateSliceMetadata(${changeId},${sliceId},${patch.sliceBranch ?? ''})`)
			if (opts.updateSliceMetadataThrows) throw opts.updateSliceMetadataThrows
			await updateSliceMetadata(changeId, sliceId, patch)
		},
	})

	const git = noopGitOps({
		currentBranch: async () => gitState.current,
		fetch: async (b) => {
			calls.git.push(`fetch(${b})`)
			calls.order.push(`fetch(${b})`)
		},
		checkout: async (b) => {
			calls.git.push(`checkout(${b})`)
			calls.order.push(`checkout(${b})`)
			gitState.current = b
		},
		createRemoteBranch: async (b, base) => {
			calls.git.push(`createRemoteBranch(${b},${base})`)
			calls.order.push(`createRemoteBranch(${b},${base})`)
		},
		isWorkingTreeClean: async () => gitState.clean,
		stashPush: async () => {
			calls.git.push('stashPush')
			calls.order.push('stashPush')
			gitState.stashStack += 1
			gitState.clean = true
		},
		stashPop: async () => {
			calls.git.push('stashPop')
			calls.order.push('stashPop')
			if (opts.stashPopThrows) throw opts.stashPopThrows
			gitState.stashStack -= 1
		},
	})

	const rt: ChangeStartRuntime = {
		projectRoot: fixture.root,
		storage,
		git,
		changeStartPromptText: '<prompt>',
		runInteractive: async () => {},
		readStartChangeOut: async () => opts.startChangeOut,
		preflight: async () => {
			if ((opts.preflightFailures ?? []).length > 0)
				throw new Error(`preflight failed:\n${opts.preflightFailures!.map((f) => `  · ${f}`).join('\n')}`)
		},
		stdout: (s) => calls.stdout.push(s),
		confirm: async () => false,
	}

	return { rt, calls, gitState, fixture, cleanup: fixture.cleanup }
}
