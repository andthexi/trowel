import { createHash } from 'node:crypto'
import type { BigIntStats } from 'node:fs'
import { lstat, mkdir, readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { loadConfig } from '../config/config.ts'
import { resolveHarnessForOperation, type Config, type HarnessConfig, type HarnessOperation } from '../config/schema.ts'
import type { Role } from '../prompts/load.ts'
import type { AttemptRecord, OperationRecord } from '../storages/models.ts'
import type { Change, Slice } from '../storages/types.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import type { GitOps } from '../utils/git-ops.ts'
import {
	runOwnedExecution,
	type ExecutionContinuation,
	type ExecutionLaunchSelection,
	type OwnedExecutionArgs,
	type OwnedExecutionResult,
	executionWorkspaceBindingsEqual,
	resolveExecutionWorkspaceBinding,
} from './execution.ts'
import { parseVerdict, type TurnIn, type TurnOut } from './verdict.ts'
import { ensureWorktree, type TurnWorktree } from './worktrees.ts'

export type SpawnTurnArgs = {
	role: Role
	slice?: Slice
	change?: Pick<Change, 'id' | 'title' | 'body'>
	branch: string
	turnIn: TurnIn
}

export type SpawnTurnDeps = {
	changeId: string
	projectRoot: string
	copyToWorktree: string[]
	git: GitOps
	runAgent: (args: {
		worktree: TurnWorktree
		logPath: string
		role: Role
		branch: string
	}) => Promise<{ commits: number }>
	log?: (m: string) => void
}

function turnTargetId(args: SpawnTurnArgs): string {
	if (args.slice) return args.slice.id
	if (args.change) return `change-${args.change.id}`
	throw new Error('Turn target missing: expected slice or change')
}

type TurnOutSnapshot = { contents: Buffer; observation: string }

function turnOutObservation(s: BigIntStats): string {
	return [
		s.dev,
		s.ino,
		s.mode,
		s.nlink,
		s.uid,
		s.gid,
		s.rdev,
		s.blksize,
		s.size,
		s.blocks,
		s.mtimeNs,
		s.ctimeNs,
		s.birthtimeNs,
	]
		.map(String)
		.join(':')
}

function isNotFound(error: unknown): boolean {
	return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT'
}

async function snapshotTurnOut(filePath: string): Promise<TurnOutSnapshot | null> {
	let before
	try {
		before = await lstat(filePath, { bigint: true })
	} catch (error) {
		if (isNotFound(error)) return null
		throw error
	}

	let contents: Buffer
	let after
	try {
		contents = await readFile(filePath)
		after = await lstat(filePath, { bigint: true })
	} catch (error) {
		if (isNotFound(error)) return null
		throw error
	}

	const observation = turnOutObservation(after)
	if (turnOutObservation(before) !== observation) {
		throw new Error('turn-out.json changed while being inspected; refusing verdict freshness check')
	}
	return { contents, observation }
}

function freezeSnapshot<T>(value: T): T {
	if (typeof value !== 'object' || value === null || Object.isFrozen(value)) return value
	for (const child of Object.values(value)) freezeSnapshot(child)
	return Object.freeze(value)
}

function stableJson(value: unknown): string {
	if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`
	if (typeof value === 'object' && value !== null) {
		const record = value as Record<string, unknown>
		return `{${Object.keys(record)
			.sort()
			.map((key) => `${JSON.stringify(key)}:${stableJson(record[key])}`)
			.join(',')}}`
	}
	return JSON.stringify(value)
}

export type BuildExecutionLaunch = (args: {
	harness: HarnessConfig
	instructions: string
}) => ExecutionLaunchSelection['launch']

export async function resolveExecutionLaunchSelection(args: {
	owningProjectRoot: string
	operation: HarnessOperation
	instructions: string
	contextSnapshot: Record<string, unknown>
	buildLaunch: BuildExecutionLaunch
}): Promise<ExecutionLaunchSelection> {
	const owningProjectRoot = path.resolve(args.owningProjectRoot)
	const resolution = await loadConfig(owningProjectRoot)
	if (resolution.projectRoot !== owningProjectRoot) {
		throw new Error(
			`Loaded project root '${resolution.projectRoot}' does not match owning project root '${owningProjectRoot}'.`,
		)
	}
	const configPath = resolution.loaded[0]?.path
	if (!configPath) throw new Error(`Project config path missing for owning project root '${owningProjectRoot}'.`)

	const effectiveConfig: Config = structuredClone(resolution.config)
	const selectedHarness = resolveHarnessForOperation(effectiveConfig, args.operation)
	const inputInventory = Object.freeze([...effectiveConfig.turn.copyToWorktree])
	const harness = freezeSnapshot(structuredClone(selectedHarness))
	const configIdentity = createHash('sha256').update(stableJson({ owningProjectRoot, effectiveConfig })).digest('hex')
	const snapshot = freezeSnapshot({
		owningProjectRoot,
		configPath,
		operation: args.operation,
		effectiveConfig: structuredClone(effectiveConfig),
		configuredInputSelection: [...inputInventory],
		input: structuredClone(args.contextSnapshot),
		harness,
	}) satisfies Record<string, unknown>
	const launch = args.buildLaunch({ harness, instructions: args.instructions })

	return {
		harness: {
			name: harness.type,
			model: harness.model,
			...('profile' in harness ? { profile: harness.profile } : {}),
		},
		instructions: args.instructions,
		contextSnapshot: snapshot,
		configIdentity,
		configuredInputSelection: [...inputInventory],
		launch,
	}
}

export type ImplementationHarnessOperation = Extract<HarnessOperation, 'sliceImplement' | 'changeImplement'>

export type RunImplementationTurnArgs = Omit<OwnedExecutionArgs, 'resolveSelection'> & {
	store: WorkflowStore
	operation: OperationRecord
	attempt: AttemptRecord
	continuation?: ExecutionContinuation
	git: GitOps
	workspacePath: string
	inputApplicationReceiptId?: string
	destinationKey: string
	commitCount: (worktreePath: string) => Promise<number>
	maxConcurrent: number
	ownStopIntent?: OwnedExecutionArgs['onStopIntent']
	checkControl?: OwnedExecutionArgs['checkControl']
	beforeDispatch?: OwnedExecutionArgs['beforeDispatch']
	harnessOperation: ImplementationHarnessOperation
	owningProjectRoot: string
	instructions: string
	contextSnapshot: Record<string, unknown>
	buildLaunch: BuildExecutionLaunch
}

function isImplementationHarnessOperation(operation: string): operation is ImplementationHarnessOperation {
	return operation === 'sliceImplement' || operation === 'changeImplement'
}

/**
 * Dispatch one admitted implementation operation through the owned execution runner.
 * Selection is deliberately resolved only when the runner reaches its dispatch boundary,
 * after its normal reservation and attempt-consumption steps. A config error there
 * propagates without refunding intent or manufacturing a terminal execution receipt; the
 * runner's reserved resource remains available for its normal reconciliation workflow.
 *
 * This is not wired to spawnTurn callers or the legacy .trowel turn-in/out/log transport.
 */
export async function runImplementationTurn(args: RunImplementationTurnArgs): Promise<OwnedExecutionResult> {
	const operation = args.harnessOperation
	if (!isImplementationHarnessOperation(operation))
		throw new Error(`Implementation turn does not support operation '${operation}'.`)
	if (operation !== args.operation.kind)
		throw new Error(
			`Implementation harness operation '${operation}' does not match admitted operation kind '${args.operation.kind}'.`,
		)
	const workspacePath = args.workspacePath
	const continuing = args.continuation?.kind === 'continue'
	if (continuing && args.inputApplicationReceiptId)
		throw new Error('Continuation cannot supply or replace applied-input creation evidence.')
	const sourceRef = args.operation.sourceRef
	const projectRoot = args.owningProjectRoot
	const workspaceBinding = await resolveExecutionWorkspaceBinding({
		store: args.store,
		workspacePath,
		sourceRef,
		owningProjectRoot: projectRoot,
	})
	const owningProjectRoot = projectRoot
	const { buildLaunch, harnessOperation: _harnessOperation, ...executionArgs } = args
	return runOwnedExecution({
		...executionArgs,
		inputApplicationReceiptId: continuing ? undefined : args.inputApplicationReceiptId,
		workspaceBinding,
		resolveSelection: () =>
			resolveExecutionLaunchSelection({
				owningProjectRoot,
				operation,
				instructions: args.instructions,
				contextSnapshot: args.contextSnapshot,
				buildLaunch,
			}).then(async (selection) => {
				const beforeLaunch = async (): Promise<void> => {
					const current = await resolveExecutionWorkspaceBinding({
						store: args.store,
						workspacePath,
						sourceRef,
						owningProjectRoot,
					})
					if (!executionWorkspaceBindingsEqual(current, workspaceBinding))
						throw new Error(
							'Implementation workspace/project/branch binding changed after reservation; refusing child launch.',
						)
				}
				return { ...selection, beforeLaunch }
			}),
	})
}

export async function spawnTurn(args: SpawnTurnArgs, deps: SpawnTurnDeps): Promise<TurnOut> {
	// One log file per (change, target, role); each Turn appends a section header at start.
	// See ADR `2026-05-12-sandcastle-integration.md` — pre-pivot the path included a runId
	// suffix because worktrees were also per-Turn; post-pivot worktrees are per-branch and
	// logs follow the same one-per-(target,role) shape.
	const logPath = path.join(
		deps.projectRoot,
		'.trowel',
		'logs',
		deps.changeId,
		`${turnTargetId(args)}-${args.role}.log`,
	)

	const worktree = await ensureWorktree({
		changeId: deps.changeId,
		branch: args.branch,
		projectRoot: deps.projectRoot,
		copyToWorktree: deps.copyToWorktree,
		git: deps.git,
		log: deps.log,
	})

	const trowelDir = path.join(worktree.worktreePath, '.trowel')
	await mkdir(trowelDir, { recursive: true })
	const turnOutPath = path.join(trowelDir, 'turn-out.json')
	const priorTurnOut = await snapshotTurnOut(turnOutPath)
	// Turn transport files are still the legacy shared-path protocol; the next migration
	// will give each invocation an owned transport identity before changing cleanup semantics.
	await writeFile(path.join(trowelDir, 'turn-in.json'), JSON.stringify(args.turnIn))

	const agentResult = await deps.runAgent({ worktree, logPath, role: args.role, branch: args.branch })

	const currentTurnOut = await snapshotTurnOut(turnOutPath)
	if (
		priorTurnOut &&
		currentTurnOut &&
		priorTurnOut.contents.equals(currentTurnOut.contents) &&
		priorTurnOut.observation === currentTurnOut.observation
	) {
		throw new Error('turn-out.json is unchanged from before this Turn; refusing to accept a stale verdict')
	}
	const rawOut = currentTurnOut?.contents.toString('utf8') ?? null
	return parseVerdict(rawOut, args.role, agentResult.commits)
}
