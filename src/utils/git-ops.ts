import { spawn } from 'node:child_process'
import { createHash } from 'node:crypto'
import { lstat, readFile, readlink, realpath, stat, writeFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import { PipeError, v } from 'valleyed'

import { readControlledGit } from './git-read-controller.ts'
import { readGitSourceMetadata } from './git-source-metadata.ts'
import { validateJson } from './parse-json.ts'
import { exec, parseSemver, tryExec } from './shell.ts'

type VersionInfo = { installed: boolean; version?: string }

export type MergeConflictPreflight =
	| { ok: true }
	| { ok: false; files: string[]; messages: string }

/**
 * Single canonical surface for every git operation trowel performs against
 * a project's repo. See ADR `2026-05-13-unified-gitops-via-module-factory`.
 */
export type SourceFileObservation = { path: string; sha256: string }
export type SourceTransportExemption = { path: string; executionId: string; identity: { dev: number; ino: number } }
export type SourceStateObservation = {
	head: string
	headRef: string
	/** Fresh HEAD tree from the same metadata call; excluded from the source key. */
	treeSha?: string
	refsSha256: string
	indexSha256: string
	dirtyPaths: string[]
	tracked: SourceFileObservation[]
	untracked: SourceFileObservation[]
	ignored: string[]
	transportExemptions: SourceTransportExemption[]
}

export type GitCommitObservation = { sha: string; tree: string; parents: string[] }
export type ExactGitPublication = { commit: string; expectedBase: string; destinationBranch: string; worktreePath: string }
export type GitAssemblyRequest = { source: string; base: string; method: 'merge' | 'squash' | 'rebase'; worktreePath: string; operationBranch?: string; transportPaths?: SourceTransportExemption[] }
export type GitAssembly = {
	source: GitCommitObservation; base: GitCommitObservation; method: GitAssemblyRequest['method'];
	recipe: { kind: 'merge' | 'squash' | 'cherry-pick'; commits: string[] }; tree: string;
	outcome: 'assembled' | 'no-diff'; commit: GitCommitObservation;
}
export type GitPublicationOps = {
	/** Immutable object observation; does not infer provider provenance. */
	readCommit(ref: string, worktreePath?: string): Promise<GitCommitObservation>
	fetchCommit(sha: string): Promise<GitCommitObservation>
	/** Exact remote readback. Command failure is unknown, never an absent branch. */
	readRemoteBranch(branch: string): Promise<string | null>
	/** Low-level publication primitive; caller separately admits Gate/approval/ownership. */
	pushExactWithLease(request: ExactGitPublication): Promise<GitCommitObservation>
	/** Caller owns a clean detached workspace at B; never publishes or authorizes. */
	assembleIntegration(request: GitAssemblyRequest): Promise<GitAssembly>
	createBranchRef(branch: string, commit: string): Promise<void>
	readLinearReplay(head: string, count: number): Promise<GitCommitObservation[]>
	readRefInventory(): Promise<Array<{ ref: string; sha: string }>>
	readPathInventory(): Promise<{ tracked: string[]; dirty: string[] }>
	publishNewBranch(branch: string, commit: string): Promise<void>
	updateBranchExact(branch: string, commit: string, expected: string): Promise<void>
	readMergeTree(base: string, source: string): Promise<string>
	assertWorkspaceOwnership(workspace: string): Promise<void>
	stashScoped(paths: string[]): Promise<string | null>
	applyScopedStash(stash: string): Promise<void>
}

const gitObjectIdPipe = v.string().pipe(v.custom((value) => /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(value), 'must be a complete Git object ID'))
const readExactPublication = v.compile(v.object({
	commit: gitObjectIdPipe, expectedBase: gitObjectIdPipe,
	destinationBranch: v.string().pipe(v.custom((value) => value.length > 0, 'must name a destination branch')),
	worktreePath: v.string().pipe(v.custom((value) => path.isAbsolute(value), 'must be an absolute workspace path')),
}))
const readGitCommit = v.compile(v.object({ sha: gitObjectIdPipe, tree: gitObjectIdPipe, parents: v.array(gitObjectIdPipe) }))
const readAssemblyRequest = v.compile(v.object({ source: gitObjectIdPipe, base: gitObjectIdPipe,
	method: v.in(['merge', 'squash', 'rebase'] as const),
	operationBranch: v.optional(v.string()),
	transportPaths: v.optional(v.array(v.object({ path: v.string(), executionId: v.string(), identity: v.object({ dev: v.number(), ino: v.number() }) }))),
	worktreePath: v.string().pipe(v.custom((value) => path.isAbsolute(value), 'must be an absolute workspace path')),
}))

export type GitOps = {
	// Environment
	detectVersion(): Promise<VersionInfo>
	supportsMergeConflictPreflight(): Promise<boolean>
	// phase-method ops (consumed by Storage implementations)
	fetch(branch: string): Promise<void>
	push(branch: string): Promise<void>
	checkout(branch: string): Promise<void>
	mergeNoFf(branch: string, opts?: { noVerify?: boolean }): Promise<void>
	mergeAbort(): Promise<void>
	mergeNoFfIn(worktreePath: string, branch: string, opts?: { noVerify?: boolean }): Promise<void>
	mergeSquashIn(worktreePath: string, branch: string): Promise<void>
	commitWithTemplateIn(worktreePath: string, templatePath: string, opts?: { noVerify?: boolean }): Promise<void>
	mergeAbortIn(worktreePath: string): Promise<void>
	mergeConflictPreflight(destinationRef: string, sourceRef: string, cwd?: string): Promise<MergeConflictPreflight>
	deleteRemoteBranch(branch: string): Promise<void>
	remoteBranchExists(branch: string): Promise<boolean>
	createRemoteBranch(newBranch: string, baseBranch: string): Promise<void>
	// file storage's createChange uses these for Change branch creation
	createLocalBranch(name: string, baseBranch: string): Promise<void>
	pushSetUpstream(branch: string): Promise<void>
	fastForward(ref: string): Promise<void>
	// host-side close cleanup (consumed by `src/commands/abort/index.ts`)
	currentBranch(): Promise<string>
	baseBranch(): Promise<string>
	branchExists(branch: string): Promise<boolean>
	localBranchExists(branch: string): Promise<boolean>
	isMerged(branch: string, baseBranch: string): Promise<boolean>
	commitsAhead(branch: string, baseBranch: string): Promise<number>
	commitDate(ref: string, worktreePath?: string): Promise<string>
	nonMergeCommitSubjects(fromExclusive: string, toInclusive: string, worktreePath?: string): Promise<string[]>
	listLocalBranches(): Promise<string[]>
	deleteBranch(branch: string): Promise<void>
	resolveRef(ref: string, worktreePath?: string): Promise<string>
	checkoutDetached(worktreePath: string, ref: string): Promise<void>
	resetHard(worktreePath: string, ref: string): Promise<void>
	pushHeadTo(worktreePath: string, branch: string): Promise<void>
	updateLocalBranchRef(branch: string, ref: string): Promise<void>
	// worktree primitives (consumed by src/work/worktrees.ts for per-Turn worktrees)
	worktreeAdd(worktreePath: string, branch: string): Promise<void>
	worktreeAddNewBranch(worktreePath: string, branch: string, startPoint: string): Promise<void>
	worktreeRemove(worktreePath: string, opts?: { force?: boolean }): Promise<void>
	worktreeList(): Promise<Array<{ path: string; branch: string | null; head: string }>>
	observeSourceState?(worktreePath: string, transportPaths?: SourceTransportExemption[]): Promise<SourceStateObservation>
	restoreAll(worktreePath: string): Promise<void>
	cleanUntracked(worktreePath: string): Promise<void>
	cleanAll(worktreePath: string): Promise<void>
	isWorkingTreeCleanIn(worktreePath: string): Promise<boolean>
	statusShortIn(worktreePath: string): Promise<string>
	isAncestor(ancestorRef: string, descendantRef: string): Promise<boolean>
	// host-side workflow ops (consumed by `runChangeStart` in `src/commands/change-start.ts`)
	isWorkingTreeClean(): Promise<boolean>
	statusShort(): Promise<string>
	stashPush(opts: { includeUntracked: boolean }): Promise<void>
	stashPop(): Promise<void>
}

// Branch-stable inspection surface for entity read commands. These methods may fetch
// remote refs, but they cannot checkout, create, or delete local branches.
export type ReadOnlyGitFacts = Pick<GitOps, 'baseBranch' | 'branchExists' | 'commitsAhead' | 'fetch' | 'isMerged' | 'remoteBranchExists'>

export function branchStableGitFacts(git: GitOps): ReadOnlyGitFacts {
	return {
		baseBranch: git.baseBranch,
		branchExists: git.branchExists,
		commitsAhead: git.commitsAhead,
		fetch: git.fetch,
		isMerged: git.isMerged,
		remoteBranchExists: git.remoteBranchExists,
	}
}

export function branchStableGitOps(git: GitOps): GitOps {
	return {
		detectVersion: git.detectVersion,
		supportsMergeConflictPreflight: git.supportsMergeConflictPreflight,
		fetch: git.fetch,
		push: forbiddenGitMutation('push'),
		checkout: forbiddenGitMutation('checkout'),
		mergeNoFf: forbiddenGitMutation('mergeNoFf'),
		mergeAbort: forbiddenGitMutation('mergeAbort'),
		mergeNoFfIn: forbiddenGitMutation('mergeNoFfIn'),
		mergeSquashIn: forbiddenGitMutation('mergeSquashIn'),
		commitWithTemplateIn: forbiddenGitMutation('commitWithTemplateIn'),
		mergeAbortIn: forbiddenGitMutation('mergeAbortIn'),
		mergeConflictPreflight: git.mergeConflictPreflight,
		deleteRemoteBranch: forbiddenGitMutation('deleteRemoteBranch'),
		remoteBranchExists: git.remoteBranchExists,
		createRemoteBranch: forbiddenGitMutation('createRemoteBranch'),
		createLocalBranch: forbiddenGitMutation('createLocalBranch'),
		pushSetUpstream: forbiddenGitMutation('pushSetUpstream'),
		fastForward: forbiddenGitMutation('fastForward'),
		currentBranch: git.currentBranch,
		baseBranch: git.baseBranch,
		branchExists: git.branchExists,
		localBranchExists: git.localBranchExists,
		isMerged: git.isMerged,
		commitsAhead: git.commitsAhead,
		commitDate: git.commitDate,
		nonMergeCommitSubjects: git.nonMergeCommitSubjects,
		listLocalBranches: git.listLocalBranches,
		deleteBranch: forbiddenGitMutation('deleteBranch'),
		resolveRef: git.resolveRef,
		checkoutDetached: forbiddenGitMutation('checkoutDetached'),
		resetHard: forbiddenGitMutation('resetHard'),
		pushHeadTo: forbiddenGitMutation('pushHeadTo'),
		updateLocalBranchRef: forbiddenGitMutation('updateLocalBranchRef'),
		worktreeAdd: forbiddenGitMutation('worktreeAdd'),
		worktreeAddNewBranch: forbiddenGitMutation('worktreeAddNewBranch'),
		worktreeRemove: forbiddenGitMutation('worktreeRemove'),
		worktreeList: git.worktreeList,
		observeSourceState: git.observeSourceState,
		restoreAll: forbiddenGitMutation('restoreAll'),
		cleanUntracked: forbiddenGitMutation('cleanUntracked'),
		cleanAll: forbiddenGitMutation('cleanAll'),
		isWorkingTreeCleanIn: git.isWorkingTreeCleanIn,
		statusShortIn: git.statusShortIn,
		isAncestor: git.isAncestor,
		isWorkingTreeClean: git.isWorkingTreeClean,
		statusShort: git.statusShort,
		stashPush: forbiddenGitMutation('stashPush'),
		stashPop: forbiddenGitMutation('stashPop'),
	}
}

function forbiddenGitMutation(name: string): (...args: unknown[]) => Promise<never> {
	return async () => {
		throw new Error(`git.${name} is not allowed during entity read commands`)
	}
}

function mergeTreeErrorOutput(error: Error): { code: number | null; output: string } {
	const details = error as { code?: unknown; stdout?: unknown; stderr?: unknown }
	const code = typeof details.code === 'number' ? details.code : null
	const stdout = typeof details.stdout === 'string' ? details.stdout : ''
	const stderr = typeof details.stderr === 'string' ? details.stderr : ''
	return { code, output: `${stdout}\n${stderr}`.trim() }
}

function parseMergeConflictFiles(output: string): string[] {
	const lines = output.split('\n')
	const files: string[] = []
	for (const line of lines.slice(isObjectIdLine(lines[0]) ? 1 : 0)) {
		const trimmed = line.trim()
		if (!trimmed) break
		files.push(trimmed)
	}
	return [...new Set(files)]
}

function isObjectIdLine(line: string | undefined): boolean {
	return /^[0-9a-f]{40,64}$/.test(line?.trim() ?? '')
}

function preflightUnavailableError(destinationRef: string, sourceRef: string, cause: Error): Error {
	const { output } = mergeTreeErrorOutput(cause)
	const suffix = output ? `\n${output}` : ''
	return new Error(`merge conflict preflight is unavailable for '${sourceRef}' into '${destinationRef}'; upgrade Git to a version that supports 'git merge-tree --write-tree'.${suffix}`)
}

export function createRepoGit(projectRoot: string): GitOps & GitPublicationOps {
	const gitOrThrow = async (args: string[], cwd = projectRoot): Promise<string> => {
		const r = await tryExec('git', ['-C', cwd, ...args])
		if (!r.ok) throw r.error
		return r.stdout
	}
	const gitInteractiveOrThrow = async (args: string[], cwd = projectRoot): Promise<void> => {
		await new Promise<void>((resolve, reject) => {
			const child = spawn('git', ['-C', cwd, ...args], { stdio: 'inherit' })
			child.on('error', reject)
			child.on('close', (code, signal) => {
				if (code === 0) resolve()
				else reject(new Error(signal ? `git ${args.join(' ')} terminated by ${signal}` : `git ${args.join(' ')} exited with code ${String(code)}`))
			})
		})
	}

	const observeCommit = async (ref: string, cwd = projectRoot): Promise<GitCommitObservation> => {
		// Resolve and read the immutable commit in one Git invocation. Peeling
		// and end-of-options retain commit-only and literal-ref semantics.
		const [sha, tree, parents] = (await gitOrThrow(['show', '-s', '--format=%H%n%T%n%P', '--end-of-options', `${ref}^{commit}`], cwd)).trimEnd().split('\n')
		const result = readGitCommit({ sha, tree, parents: parents ? parents.split(' ') : [] })
		if (result instanceof PipeError) throw new Error(`Git commit observation is malformed: ${JSON.stringify(result.messages)}`)
		return result
	}
	const observeRemoteBranch = async (branch: string): Promise<string | null> => {
		const ref = `refs/heads/${branch}`
		await gitOrThrow(['check-ref-format', ref])
		const lines = (await gitOrThrow(['ls-remote', '--heads', 'origin', ref])).trimEnd().split('\n').filter(Boolean)
		if (lines.length === 0) return null
		const entries = lines.map((line) => line.split('	'))
		if (entries.length !== 1 || entries[0]![1] !== ref) throw new Error(`Remote destination '${ref}' readback is ambiguous.`)
		const result = v.validate(gitObjectIdPipe, entries[0]![0])
		if (!result.valid) throw new Error(`Remote destination '${ref}' has malformed object identity.`)
		return result.value
	}
	const assertOwningRepository = async (workspace: string): Promise<void> => {
		const common = async (cwd: string) => realpath((await gitOrThrow(['rev-parse', '--path-format=absolute', '--git-common-dir'], cwd)).trim())
		const [owner, candidate] = await Promise.all([common(projectRoot), common(workspace)])
		if (owner !== candidate) throw new Error('Integration workspace belongs to a different Git repository; refuse before assembly or publication.')
	}

	return {
		detectVersion: async () => {
			const r = await tryExec('git', ['--version'])
			if (!r.ok) return { installed: false }
			return { installed: true, version: parseSemver(`${r.stdout}\n${r.stderr}`) }
		},
		supportsMergeConflictPreflight: async () => {
			const r = await tryExec('git', ['merge-tree', '-h'])
			const output = r.ok ? `${r.stdout}\n${r.stderr}` : mergeTreeErrorOutput(r.error).output
			return /--write-tree/.test(output)
		},
		fetch: async (b) => {
			await gitOrThrow(['fetch', '-q', 'origin', b])
		},
		push: async (b) => {
			await gitOrThrow(['push', '-q', 'origin', b])
		},
		checkout: async (b) => {
			await gitOrThrow(['checkout', '-q', b])
		},
		mergeNoFf: async (b, opts) => {
			const args = ['merge', '--no-ff', '-q']
			if (opts?.noVerify) args.push('--no-verify')
			args.push(b)
			await gitOrThrow(args)
		},
		mergeAbort: async () => {
			await gitOrThrow(['merge', '--abort'])
		},
		mergeNoFfIn: async (worktreePath, b, opts) => {
			const args = ['merge', '--no-ff', '-q']
			if (opts?.noVerify) args.push('--no-verify')
			args.push(b)
			await gitOrThrow(args, worktreePath)
		},
		mergeSquashIn: async (worktreePath, b) => {
			await gitOrThrow(['merge', '--squash', '-q', b], worktreePath)
		},
		commitWithTemplateIn: async (worktreePath, templatePath, opts) => {
			const args = ['commit', '--file', templatePath, '--edit']
			if (opts?.noVerify) args.push('--no-verify')
			await gitInteractiveOrThrow(args, worktreePath)
		},
		mergeAbortIn: async (worktreePath) => {
			await gitOrThrow(['merge', '--abort'], worktreePath)
		},
		mergeConflictPreflight: async (destinationRef, sourceRef, cwd = projectRoot) => {
			const r = await tryExec('git', ['-C', cwd, 'merge-tree', '--write-tree', '--messages', '--name-only', destinationRef, sourceRef])
			if (r.ok) return { ok: true }
			const { code, output } = mergeTreeErrorOutput(r.error)
			if (code !== 1) throw preflightUnavailableError(destinationRef, sourceRef, r.error)
			return { ok: false, files: parseMergeConflictFiles(output), messages: output }
		},
		deleteRemoteBranch: async (b) => {
			await gitOrThrow(['push', '-q', 'origin', `:${b}`])
		},
		remoteBranchExists: async (b) => {
			const remote = await tryExec('git', ['-C', projectRoot, 'ls-remote', '--heads', 'origin', b])
			return remote.ok && remote.stdout.trim() !== ''
		},
		createRemoteBranch: async (newBranch, baseBranch) => {
			await gitOrThrow(['fetch', '-q', 'origin', baseBranch])
			await gitOrThrow(['push', '-q', 'origin', `refs/remotes/origin/${baseBranch}:refs/heads/${newBranch}`])
		},
		createLocalBranch: async (name, baseBranch) => {
			await gitOrThrow(['checkout', '-q', '-b', name, baseBranch])
		},
		pushSetUpstream: async (b) => {
			await gitOrThrow(['push', '-q', '-u', 'origin', b])
		},
		fastForward: async (ref) => {
			await gitOrThrow(['merge', '--ff-only', '-q', ref])
		},
		currentBranch: async () => {
			const r = await tryExec('git', ['-C', projectRoot, 'rev-parse', '--abbrev-ref', 'HEAD'])
			return r.ok ? r.stdout.trim() : ''
		},
		baseBranch: async () => {
			const result = await tryExec('git', ['-C', projectRoot, 'symbolic-ref', '--short', 'refs/remotes/origin/HEAD'])
			if (!result.ok) return 'main'
			const trimmed = result.stdout.trim()
			if (!trimmed) return 'main'
			return trimmed.startsWith('origin/') ? trimmed.slice('origin/'.length) : trimmed
		},
		branchExists: async (b) => {
			const local = await tryExec('git', ['-C', projectRoot, 'branch', '--list', b])
			if (local.ok && local.stdout.trim() !== '') return true
			const remote = await tryExec('git', ['-C', projectRoot, 'ls-remote', '--heads', 'origin', b])
			return remote.ok && remote.stdout.trim() !== ''
		},
		localBranchExists: async (b) => {
			const local = await tryExec('git', ['-C', projectRoot, 'branch', '--list', b])
			return local.ok && local.stdout.trim() !== ''
		},
		isMerged: async (b, base) => {
			const r = await tryExec('git', ['-C', projectRoot, 'merge-base', '--is-ancestor', b, `origin/${base}`])
			return r.ok
		},
		commitsAhead: async (b, base) => {
			const r = await tryExec('git', ['-C', projectRoot, 'rev-list', '--count', `${base}..${b}`])
			if (!r.ok) return 0
			const n = parseInt(r.stdout.trim(), 10)
			return Number.isFinite(n) ? n : 0
		},
		commitDate: async (ref, worktreePath) => (await gitOrThrow(['log', '-1', '--format=%cI', ref], worktreePath)).trim(),
		nonMergeCommitSubjects: async (fromExclusive, toInclusive, worktreePath) => {
			const stdout = await gitOrThrow(['log', '--no-merges', '--format=%s', `${fromExclusive}..${toInclusive}`], worktreePath)
			return stdout.split('\n').map((line) => line.trim()).filter(Boolean)
		},
		listLocalBranches: async () => {
			const r = await tryExec('git', ['-C', projectRoot, 'branch', '--format=%(refname:short)'])
			if (!r.ok) return []
			return r.stdout.split('\n').map((line) => line.trim()).filter(Boolean)
		},
		deleteBranch: async (b) => {
			await tryExec('git', ['-C', projectRoot, 'branch', '-q', '-D', b])
		},
		resolveRef: async (ref, worktreePath) => {
			const controlled = readControlledGit({ kind: 'ref', cwd: worktreePath ?? projectRoot, ref })
			return controlled ? (await controlled)[0]!.toString('utf8').trim() : (await gitOrThrow(['rev-parse', '--verify', ref], worktreePath)).trim()
		},
		checkoutDetached: async (worktreePath, ref) => {
			await gitOrThrow(['checkout', '-q', '--detach', ref], worktreePath)
		},
		resetHard: async (worktreePath, ref) => {
			await gitOrThrow(['reset', '--hard', '-q', ref], worktreePath)
		},
		pushHeadTo: async (worktreePath, branch) => {
			await gitOrThrow(['push', '-q', 'origin', `HEAD:refs/heads/${branch}`], worktreePath)
		},
		readCommit: observeCommit,
		fetchCommit: async (sha) => {
			const object = validateJson(gitObjectIdPipe, JSON.stringify(sha), 'Exact provider object')
			try { return await observeCommit(object) } catch {
				// Retrieve only immutable objects: no branch/ref reset, FETCH_HEAD,
				// tags, checkout or inferred successful remote action.
				await gitOrThrow(['fetch', '--no-write-fetch-head', '--no-tags', 'origin', object])
				return observeCommit(object)
			}
		},
		readRefInventory: async () => (await gitOrThrow(['for-each-ref', '--format=%(refname) %(objectname)'])).trim().split('\n').filter(Boolean).map((line) => {
			const [ref, sha] = line.split(' ')
			return validateJson(v.object({ ref: v.string(), sha: gitObjectIdPipe }), JSON.stringify({ ref, sha }), 'Ref inventory')
		}),
		readPathInventory: async () => {
			const [tracked, status] = await Promise.all([gitOrThrow(['ls-files', '-z']), gitOrThrow(['status', '--porcelain=v1', '-z', '--untracked-files=all'])])
			return { tracked: [...new Set(tracked.split('\0').filter(Boolean))], dirty: [...new Set(parsePorcelainStatusPaths(Buffer.from(status)))] }
		},
		assertWorkspaceOwnership: assertOwningRepository,
		updateBranchExact: async (branch, commit, expected) => {
			const ref = `refs/heads/${branch}`
			await gitOrThrow(['check-ref-format', ref])
			const [next, before] = await Promise.all([observeCommit(commit), observeCommit(expected)])
			await gitOrThrow(['update-ref', ref, next.sha, before.sha])
			if ((await observeCommit(ref)).sha !== next.sha) throw new Error('Local branch readback changed; hold without another ref write.')
		},
		readMergeTree: async (base, source) => {
			const [b, h] = await Promise.all([observeCommit(base), observeCommit(source)])
			return validateJson(gitObjectIdPipe, JSON.stringify((await gitOrThrow(['merge-tree', '--write-tree', b.sha, h.sha])).trim().split('\n')[0]), 'Exact local assembly tree')
		},
		publishNewBranch: async (branch, commit) => {
			const ref = `refs/heads/${branch}`
			await gitOrThrow(['check-ref-format', ref])
			const object = await observeCommit(commit)
			if (await observeRemoteBranch(branch) !== null) throw new Error('Creation branch already exists remotely; preserve unknown ownership.')
			await gitOrThrow(['push', '-q', `--force-with-lease=${ref}:`, 'origin', `${object.sha}:${ref}`])
			if (await observeRemoteBranch(branch) !== object.sha) throw new Error('Creation branch readback is unknown; no overwrite/retry authorized.')
		},
		readLinearReplay: async (head, count) => {
			const size = validateJson(v.number().pipe(v.int()).pipe(v.gte(1)), JSON.stringify(count), 'Replay count')
			const rows: GitCommitObservation[] = []
			let current = await observeCommit(head)
			for (let i = 0; i < size; i++) {
				if (current.parents.length !== 1) throw new Error('Landed replay topology is nonlinear or missing; preserve method and hold.')
				rows.unshift(current)
				current = await observeCommit(current.parents[0]!)
			}
			return rows
		},
		readRemoteBranch: observeRemoteBranch,
		createBranchRef: async (branch, commit) => {
			const ref = `refs/heads/${branch}`
			await gitOrThrow(['check-ref-format', ref])
			const object = await observeCommit(commit)
			await gitOrThrow(['update-ref', ref, object.sha, ''])
		},
		stashScoped: async (paths) => {
			const selected = validateJson(v.array(v.string().pipe(v.custom((p) => p.length > 0 && !path.isAbsolute(p) && !p.split('/').includes('..'), 'must be a literal project-relative path'))), JSON.stringify(paths), 'Scoped stash paths')
			if (!selected.length) return null
			const previous = await tryExec('git', ['-C', projectRoot, 'rev-parse', '--verify', 'refs/stash'])
			await gitOrThrow(['--literal-pathspecs', 'stash', 'push', '--include-untracked', '--', ...selected])
			const current = await tryExec('git', ['-C', projectRoot, 'rev-parse', '--verify', 'refs/stash'])
			if (!current.ok || previous.ok && current.stdout.trim() === previous.stdout.trim()) return null
			return (await observeCommit(current.stdout.trim())).sha
		},
		applyScopedStash: async (stash) => {
			const id = validateJson(gitObjectIdPipe, JSON.stringify(stash), 'Scoped stash identity')
			await observeCommit(id)
			// apply preserves the original immutable stash on success or failure;
			// no identity-free pop/drop or fallback cleanup.
			await gitOrThrow(['stash', 'apply', '--index', id])
		},
		assembleIntegration: async (request) => {
			const assembly = readAssemblyRequest(request)
			if (assembly instanceof PipeError) throw new Error(`Invalid Git assembly: ${JSON.stringify(assembly.messages)}`)
			const { source, base, method, worktreePath } = assembly
			await assertOwningRepository(worktreePath)
			const [sourceObject, baseObject, head] = await Promise.all([
				observeCommit(source, worktreePath), observeCommit(base, worktreePath), observeCommit('HEAD', worktreePath),
			])
			if (head.sha !== baseObject.sha || (await observeGitSourceState(worktreePath, assembly.transportPaths)).dirtyPaths.length)
				throw new Error('Assembly workspace must be clean at the exact base; preserve its existing candidate and unfinished work.')
			if ((await gitOrThrow(['rev-parse', '--abbrev-ref', 'HEAD'], worktreePath)).trim() !== (assembly.operationBranch ?? 'HEAD'))
				throw new Error('Assembly requires an operation-owned detached workspace; do not switch an attached user branch.')
			// merge-tree writes objects, not a checkout. Its exact B/H tree also
			// catches replay losing source merge-resolution-only changes.
			const testTree = (await gitOrThrow(['merge-tree', '--write-tree', baseObject.sha, sourceObject.sha], worktreePath)).trim().split('\n')[0]
			const validatedTree = v.validate(gitObjectIdPipe, testTree)
			if (!validatedTree.valid) throw new Error('Git assembly has no exact test tree; preserve the workspace.')
			const tree = validatedTree.value
			let commits = [sourceObject.sha]
			if (method === 'rebase') {
				const sharedBase = (await gitOrThrow(['merge-base', baseObject.sha, sourceObject.sha], worktreePath)).trim()
				const replay = (await gitOrThrow(['rev-list', '--reverse', '--topo-order', '--parents', `${sharedBase}..${sourceObject.sha}`], worktreePath))
					.trim().split('\n').filter(Boolean).map((line) => line.split(' '))
				if (replay.some((entry, index) => entry.length !== 2 || entry[1] !== (index === 0 ? sharedBase : replay[index - 1]![0])))
					throw new Error('Rebase assembly has unsupported nonlinear replay topology; preserve source history without a method fallback.')
				commits = replay.map((entry) => entry[0]!)
			}
			const recipe: GitAssembly['recipe'] = { kind: method === 'rebase' ? 'cherry-pick' : method, commits }
			const binding = { source: sourceObject, base: baseObject, method, recipe, tree }
			if (tree === baseObject.tree) return { ...binding, outcome: 'no-diff', commit: baseObject }
			if (method === 'merge') await gitOrThrow(['merge', '--no-ff', '-q', '-m', 'Integrate verified candidate', sourceObject.sha], worktreePath)
			else if (method === 'squash') {
				await gitOrThrow(['merge', '--squash', '-q', sourceObject.sha], worktreePath)
				await gitOrThrow(['commit', '-q', '-m', 'Integrate verified candidate'], worktreePath)
			} else for (const commit of commits) {
				await gitOrThrow(['cherry-pick', '--no-commit', commit], worktreePath)
				// Native cherry-pick skips pre-commit; explicit commit preserves
				// the original author/message while running normal commit hooks.
				await gitOrThrow(['commit', '-q', '-C', commit], worktreePath)
			}
			const result = await observeCommit('HEAD', worktreePath)
			if (result.tree !== tree || (await observeGitSourceState(worktreePath, assembly.transportPaths)).dirtyPaths.length)
				throw new Error('Assembled tree changed or differs from the exact B/H test tree; preserve the candidate for correction and renewed verification.')
			return { ...binding, outcome: 'assembled', commit: result }
		},
		pushExactWithLease: async (request) => {
			const publication = readExactPublication(request)
			if (publication instanceof PipeError) throw new Error(`Invalid exact Git publication: ${JSON.stringify(publication.messages)}`)
			const { commit, expectedBase, destinationBranch, worktreePath } = publication
			await assertOwningRepository(worktreePath)
			const ref = `refs/heads/${destinationBranch}`
			await gitOrThrow(['check-ref-format', ref], worktreePath)
			const candidate = await observeCommit(commit, worktreePath)
			await observeCommit(expectedBase, worktreePath)
			// A lease alone could authorize a history rewrite. Require ancestry too.
			await gitOrThrow(['merge-base', '--is-ancestor', expectedBase, candidate.sha], worktreePath)
			await gitOrThrow(['push', '-q', `--force-with-lease=${ref}:${expectedBase}`, 'origin', `${candidate.sha}:${ref}`], worktreePath)
			const actual = await observeRemoteBranch(destinationBranch)
			if (actual !== candidate.sha) throw new Error(`Git publication readback is unknown: '${ref}' is not the exact published commit '${candidate.sha}'. Preserve the candidate and reconcile; do not repeat publication.`)
			return candidate
		},
		updateLocalBranchRef: async (branch, ref) => {
			await gitOrThrow(['update-ref', `refs/heads/${branch}`, ref])
		},
		worktreeAdd: async (worktreePath, branch) => {
			await gitOrThrow(['worktree', 'add', worktreePath, branch])
		},
		worktreeAddNewBranch: async (worktreePath, branch, startPoint) => {
			await gitOrThrow(['worktree', 'add', '-b', branch, worktreePath, startPoint])
		},
		worktreeRemove: async (worktreePath, opts) => {
			const args = ['worktree', 'remove']
			if (opts?.force) args.push('--force')
			args.push(worktreePath)
			await gitOrThrow(args)
		},
		worktreeList: async () => {
			const controlled = readControlledGit({ kind: 'worktrees', cwd: projectRoot })
			const stdout = controlled ? (await controlled)[0]!.toString('utf8') : await gitOrThrow(['worktree', 'list', '--porcelain'])
			return parseWorktreePorcelain(stdout)
		},
	observeSourceState: async (worktreePath, transportPaths = []) => observeGitSourceState(worktreePath, transportPaths),
		restoreAll: async (worktreePath) => {
			await gitOrThrow(['restore', '--staged', '--worktree', '.'], worktreePath)
		},
		cleanUntracked: async (worktreePath) => {
			await gitOrThrow(['clean', '-fd'], worktreePath)
		},
		cleanAll: async (worktreePath) => {
			await gitOrThrow(['clean', '-fdx'], worktreePath)
		},
		isWorkingTreeCleanIn: async (worktreePath) => {
			const stdout = await gitOrThrow(['status', '--porcelain'], worktreePath)
			return stdout.trim() === ''
		},
		statusShortIn: async (worktreePath) => gitOrThrow(['status', '--short'], worktreePath),
		isAncestor: async (ancestorRef, descendantRef) => {
			const r = await tryExec('git', ['-C', projectRoot, 'merge-base', '--is-ancestor', ancestorRef, descendantRef])
			return r.ok
		},
		isWorkingTreeClean: async () => {
			const stdout = await gitOrThrow(['status', '--porcelain'])
			return stdout.trim() === ''
		},
		statusShort: async () => gitOrThrow(['status', '--short']),
		stashPush: async ({ includeUntracked }) => {
			const args = ['stash', 'push']
			if (includeUntracked) args.push('--include-untracked')
			await gitOrThrow(args)
		},
		stashPop: async () => {
			await gitOrThrow(['stash', 'pop'])
		},
	}
}

export async function observeGitSourceState(worktreePath: string, transportPaths: SourceTransportExemption[] = []): Promise<SourceStateObservation> {
	const [headBytes, refs, statusBytes, stagedEntries, indexFlags, untrackedBytes, ignoredBytes] = await readGitSourceMetadata(worktreePath)
	// rev-parse returns the verified object and its full ref together; a detached
	// HEAD has no symbolic second line. No value or source observation is cached.
	const [head, treeSha, symbolicHead] = headBytes!.toString('utf8').trimEnd().split('\n')
	if (!head) throw new Error('Git source observation has no verified HEAD.')
	const headRef = symbolicHead || 'HEAD'
	const refsSha256 = createHash('sha256').update(refs!).digest('hex')
	const dirtyPaths = parsePorcelainStatusPaths(statusBytes!)
	const indexSha256 = createHash('sha256').update(stagedEntries!).update(indexFlags!).digest('hex')
	// Every stage record names its path after the first tab. Keep paths byte-for-
	// byte (including tabs/newlines) and deduplicate unmerged index stages.
	const trackedPaths = [...new Set(stagedEntries!.toString('utf8').split('\0').filter(Boolean).map((entry) => entry.slice(entry.indexOf('	') + 1)))]
	const untrackedPaths = untrackedBytes!.toString('utf8').split('\0').filter(Boolean)
	const ignoredPaths = ignoredBytes!.toString('utf8').split('\0').filter(Boolean)
		.filter((entry) => !entry.split('/').some((segment) => /^node_modules$/.test(segment) || /^\.env(?:\.|$)/.test(segment)))
	const exemptionResults = await Promise.all(transportPaths.map(async (item) => {
		const relativePath = path.relative(worktreePath, item.path)
		if (relativePath.startsWith('..') || path.isAbsolute(relativePath)) throw new Error(`Transport exemption must be inside the observed worktree: ${item.path}`)
		const info = await lstat(item.path).catch((error) => {
			if ((error as { code?: string }).code === 'ENOENT') return null
			throw error
		})
		if (!info || !info.isFile() || info.isSymbolicLink() || info.dev !== item.identity.dev || info.ino !== item.identity.ino) return null
		return { ...item, path: relativePath }
	}))
	const exemptions: SourceTransportExemption[] = exemptionResults.filter((item): item is SourceTransportExemption => item !== null)
	const exempt = new Set(exemptions.map((item) => item.path))
	for (const exemption of exemptions) {
		if (trackedPaths.includes(exemption.path)) throw new Error(`Tracked source cannot be exempted as an execution transport: ${exemption.path}`)
	}
	const tracked = await observePaths(worktreePath, trackedPaths)
	const untracked = await observePaths(worktreePath, untrackedPaths.filter((entry) => !exempt.has(entry)))
	const ignored = ignoredPaths.filter((entry) => !exempt.has(entry))
	const ownedByPath = new Map(exemptions.map((item) => [item.path, item]))
	const dirtySourcePaths = dirtyPaths.filter((filePath) => !ownedByPath.has(filePath))
	return { head, headRef, treeSha, refsSha256, indexSha256, dirtyPaths: dirtySourcePaths, tracked, untracked, ignored, transportExemptions: exemptions }
}

function parsePorcelainStatusPaths(statusBytes: Buffer): string[] {
	const entries = statusBytes.toString('utf8').split('\0')
	const paths: string[] = []
	for (let index = 0; index < entries.length; index += 1) {
		const entry = entries[index]
		if (!entry) continue
		const status = entry.slice(0, 2)
		const filePath = entry.slice(3)
		if (filePath) paths.push(filePath)
		if (status.includes('R') || status.includes('C')) {
			const originalPath = entries[++index]
			if (originalPath) paths.push(originalPath)
		}
	}
	return paths
}

async function observePaths(root: string, paths: string[]): Promise<SourceFileObservation[]> {
	const observations: SourceFileObservation[] = []
	for (const filePath of [...new Set(paths)].sort()) {
		const digest = await hashPath(path.resolve(root, filePath))
		if (digest !== null) observations.push({ path: filePath, sha256: digest })
	}
	return observations
}

async function hashPath(filePath: string): Promise<string | null> {
	try {
		const info = await lstat(filePath)
		let content: Buffer
		if (info.isSymbolicLink()) content = Buffer.from(`symlink\\0${await readlink(filePath)}`)
		else if (info.isFile()) content = await readFile(filePath)
		else return null
		return createHash('sha256').update(content).digest('hex')
	} catch (error) {
		if ((error as { code?: string }).code === 'ENOENT') return null
		throw error
	}
}

type WorktreeEntry = { path: string; branch: string | null; head: string }
type PartialWorktreeEntry = { path?: string; branch: string | null; head?: string }

function parseWorktreePorcelain(stdout: string): WorktreeEntry[] {
	const result: WorktreeEntry[] = []
	let current = emptyWorktreeEntry()
	for (const line of stdout.split('\n')) current = applyWorktreeLine(result, current, line)
	pushCompleteWorktree(result, current)
	return result
}

function emptyWorktreeEntry(): PartialWorktreeEntry {
	return { branch: null }
}

type WorktreeLineHandler = {
	prefix: string
	apply: (result: WorktreeEntry[], current: PartialWorktreeEntry, line: string) => PartialWorktreeEntry
}

const WORKTREE_LINE_HANDLERS: WorktreeLineHandler[] = [
	{ prefix: 'worktree ', apply: startWorktreeEntry },
	{ prefix: 'HEAD ', apply: setWorktreeHead },
	{ prefix: 'branch ', apply: setWorktreeBranch },
	{ prefix: 'detached', apply: detachWorktreeBranch },
]

function applyWorktreeLine(result: WorktreeEntry[], current: PartialWorktreeEntry, line: string): PartialWorktreeEntry {
	const handler = WORKTREE_LINE_HANDLERS.find((h) => line.startsWith(h.prefix))
	return handler ? handler.apply(result, current, line) : current
}

function setWorktreeHead(_result: WorktreeEntry[], current: PartialWorktreeEntry, line: string): PartialWorktreeEntry {
	return { ...current, head: line.slice('HEAD '.length).trim() }
}

function setWorktreeBranch(_result: WorktreeEntry[], current: PartialWorktreeEntry, line: string): PartialWorktreeEntry {
	return { ...current, branch: normalizeBranchRef(line.slice('branch '.length).trim()) }
}

function detachWorktreeBranch(_result: WorktreeEntry[], current: PartialWorktreeEntry): PartialWorktreeEntry {
	return { ...current, branch: null }
}

function startWorktreeEntry(result: WorktreeEntry[], current: PartialWorktreeEntry, line: string): PartialWorktreeEntry {
	pushCompleteWorktree(result, current)
	return { path: line.slice('worktree '.length).trim(), branch: null }
}

function pushCompleteWorktree(result: WorktreeEntry[], current: PartialWorktreeEntry): void {
	if (current.path && current.head) result.push({ path: current.path, branch: current.branch, head: current.head })
}

function normalizeBranchRef(ref: string): string {
	return ref.startsWith('refs/heads/') ? ref.slice('refs/heads/'.length) : ref
}

// The assembly child needs only Git/source observation, not the full workflow,
// store, assessment and provider module graph loaded by its owning parent.
if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url) && process.argv[2] === '--internal-host-assembly') {
	const outputPath = process.argv[3]!
	const request = readAssemblyRequest(JSON.parse(process.argv[4]!))
	if (request instanceof PipeError) throw new Error(`Invalid internal assembly request: ${JSON.stringify(request.messages)}`)
	const output = JSON.parse(await readFile(outputPath, 'utf8')) as Record<string, unknown>
	const identity = await stat(outputPath)
	const assembly = await createRepoGit(request.worktreePath).assembleIntegration({ ...request, transportPaths: [{ path: outputPath, executionId: String(output.executionId), identity: { dev: identity.dev, ino: identity.ino } }] })
	await writeFile(outputPath, JSON.stringify({ ...output, verdict: 'ready', explanation: 'Host assembled immutable integration candidate.', notes: assembly.outcome === 'no-diff' ? 'Verified no net tree change.' : '', assembly }))
}

if (import.meta.vitest) {
	const { describe, test, expect, beforeEach, afterEach } = import.meta.vitest
	const path = await import('node:path')
	const { writeFile, readFile, stat, mkdir, chmod } = await import('node:fs/promises')
	const { setupTestRepo, setupTestRepoWithBare } = await import('../test-utils/git-repo.ts')
	const { noopGitOps } = await import('../test-utils/git-ops-fixtures.ts')

	describe('branchStableGitOps', () => {
		test('allows branch-stable fact reads but rejects checkout/create/delete operations', async () => {
			const calls: string[] = []
			const git = branchStableGitOps(noopGitOps({
				fetch: async (branch) => { calls.push(`fetch(${branch})`) },
				remoteBranchExists: async (branch) => {
					calls.push(`remoteBranchExists(${branch})`)
					return true
				},
				nonMergeCommitSubjects: async (from, to) => {
					calls.push(`nonMergeCommitSubjects(${from},${to})`)
					return ['chunk one']
				},
			}))

			await git.fetch('change-1')
			expect(await git.remoteBranchExists('change-1')).toBe(true)
			expect(await git.nonMergeCommitSubjects('main', 'lane-1')).toEqual(['chunk one'])
			await expect(git.checkout('change-1')).rejects.toThrow(/git\.checkout is not allowed/)
			await expect(git.createLocalBranch('change-1', 'main')).rejects.toThrow(/git\.createLocalBranch is not allowed/)
			await expect(git.deleteBranch('change-1')).rejects.toThrow(/git\.deleteBranch is not allowed/)
			await expect(git.mergeSquashIn('/tmp/wt', 'lane-1')).rejects.toThrow(/git\.mergeSquashIn is not allowed/)
			await expect(git.commitWithTemplateIn('/tmp/wt', '/tmp/template')).rejects.toThrow(/git\.commitWithTemplateIn is not allowed/)
			expect(calls).toEqual(['fetch(change-1)', 'remoteBranchExists(change-1)', 'nonMergeCommitSubjects(main,lane-1)'])
		})
	})

	describe('GitOps environment probe', () => {
		test('detectVersion reports installed:true and parses the semver from real `git --version`', async () => {
			const git = createRepoGit(process.cwd())
			const v = await git.detectVersion()
			expect(v.installed).toBe(true)
			expect(v.version).toMatch(/^\d+\.\d+\.\d+$/)
		})
	})

	describe('GitOps exact publication (real Git and private bare origin)', () => {
		async function publicationFixture() {
			const fixture = await setupTestRepoWithBare({ prefix: 'trowel-exact-publication-' })
			const git = createRepoGit(fixture.work)
			const base = await git.readCommit('HEAD')
			await exec('git', ['-C', fixture.work, 'checkout', '-q', '-b', 'candidate'])
			await writeFile(path.join(fixture.work, 'first.txt'), 'first\n')
			await exec('git', ['-C', fixture.work, 'add', 'first.txt'])
			await exec('git', ['-C', fixture.work, 'commit', '-q', '-m', 'first candidate'])
			const first = await git.readCommit('HEAD')
			await writeFile(path.join(fixture.work, 'second.txt'), 'second\n')
			await exec('git', ['-C', fixture.work, 'add', 'second.txt'])
			await exec('git', ['-C', fixture.work, 'commit', '-q', '-m', 'second candidate'])
			const candidate = await git.readCommit('HEAD')
			return { ...fixture, git, base, first, candidate,
				request: { commit: first.sha, expectedBase: base.sha, destinationBranch: 'main', worktreePath: fixture.work } }
		}

		test('publishes exact immutable C rather than current HEAD and verifies remote readback with normal pre-push hooks', async () => {
			const f = await publicationFixture()
			try {
				const marker = path.join(f.work, '.git', 'pre-push-observed')
				const hook = path.join(f.work, '.git', 'hooks', 'pre-push')
				await writeFile(hook, '#!/bin/sh\ncat > "$(git rev-parse --git-path pre-push-observed)"\n')
				await chmod(hook, 0o755)
				expect(await f.git.pushExactWithLease(f.request)).toEqual(f.first)
				expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
				expect(await readFile(marker, 'utf8')).toContain(f.first.sha)
				expect(await f.git.resolveRef('HEAD')).toBe(f.candidate.sha)
				expect(f.first.parents).toEqual([f.base.sha])
			} finally { await f.cleanup() }
		})

		test('refuses old-base drift even when ordinary fast-forward push would succeed', async () => {
			const f = await publicationFixture()
			try {
				await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.first.sha}:refs/heads/main`])
				await expect(f.git.pushExactWithLease({ ...f.request, commit: f.candidate.sha })).rejects.toThrow()
				expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
				// Both B and the advanced destination are ancestors of C. Ancestry
				// or ordinary push success alone cannot prove approved-base identity.
				expect(await f.git.isAncestor(f.base.sha, f.candidate.sha)).toBe(true)
				expect(await f.git.isAncestor(f.first.sha, f.candidate.sha)).toBe(true)
				await f.git.push('candidate:main')
				expect(await f.git.readRemoteBranch('main')).toBe(f.candidate.sha)
			} finally { await f.cleanup() }
		})

		test('refuses a history rewrite even with a matching explicit remote lease', async () => {
			const f = await publicationFixture()
			try {
				await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.candidate.sha}:refs/heads/main`])
				await expect(f.git.pushExactWithLease({ ...f.request, expectedBase: f.candidate.sha, commit: f.base.sha })).rejects.toThrow()
				expect(await f.git.readRemoteBranch('main')).toBe(f.candidate.sha)
				expect(await f.git.readCommit('HEAD')).toEqual(f.candidate)
			} finally { await f.cleanup() }
		})

		test('fences destination advancement inside the normal pre-push hook after initial observation', async () => {
			const f = await publicationFixture()
			try {
				await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.first.sha}:refs/heads/preserved`])
				const hook = path.join(f.work, '.git', 'hooks', 'pre-push')
				await writeFile(hook, `#!/bin/sh\ngit --git-dir="$2" update-ref refs/heads/main ${f.first.sha} ${f.base.sha}\n`)
				await chmod(hook, 0o755)
				await expect(f.git.pushExactWithLease({ ...f.request, commit: f.candidate.sha })).rejects.toThrow()
				expect(await f.git.readRemoteBranch('main')).toBe(f.first.sha)
				expect(await f.git.readCommit('HEAD')).toEqual(f.candidate)
			} finally { await f.cleanup() }
		})

		test('successful push with a later destination advance is unknown readback, never exact publication success', async () => {
			const f = await publicationFixture()
			try {
				await exec('git', ['-C', f.work, 'push', '-q', 'origin', `${f.candidate.sha}:refs/heads/preserved`])
				const hook = path.join(f.bare, 'hooks', 'post-receive')
				await writeFile(hook, `#!/bin/sh\nwhile read old new ref; do\n  if [ "$ref" = refs/heads/main ]; then\n    git update-ref refs/heads/main ${f.candidate.sha} "$new"\n  fi\ndone\n`)
				await chmod(hook, 0o755)
				await expect(f.git.pushExactWithLease(f.request)).rejects.toThrow(/publication readback is unknown/)
				expect(await f.git.readRemoteBranch('main')).toBe(f.candidate.sha)
				expect(await f.git.isAncestor(f.first.sha, f.candidate.sha)).toBe(true)
			} finally { await f.cleanup() }
		})

		test('normal pre-push rejection leaves remote and local candidate unchanged', async () => {
			const f = await publicationFixture()
			try {
				const hook = path.join(f.work, '.git', 'hooks', 'pre-push')
				await writeFile(hook, '#!/bin/sh\nprintf "required hook refused\\n" >&2\nexit 1\n')
				await chmod(hook, 0o755)
				await expect(f.git.pushExactWithLease(f.request)).rejects.toThrow()
				expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
				expect(await f.git.readCommit('HEAD')).toEqual(f.candidate)
			} finally { await f.cleanup() }
		})

		test('refuses publication from a foreign repository before affecting either origin', async () => {
			const f = await publicationFixture()
			const foreign = await setupTestRepoWithBare({ prefix: 'trowel-foreign-publication-' })
			try {
				const foreignGit = createRepoGit(foreign.work)
				const foreignBase = await foreignGit.readCommit('HEAD')
				await expect(f.git.pushExactWithLease({ ...f.request, worktreePath: foreign.work })).rejects.toThrow(/different Git repository/)
				expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
				expect(await foreignGit.readRemoteBranch('main')).toBe(foreignBase.sha)
			} finally { await foreign.cleanup(); await f.cleanup() }
		})

		test('rejects nonliteral commit tokens and branch-stable mutation before publishing', async () => {
			const f = await publicationFixture()
			try {
				await expect(f.git.pushExactWithLease({ ...f.request, commit: 'HEAD' })).rejects.toThrow(/Invalid exact Git publication/)
				expect(Object.hasOwn(branchStableGitOps(f.git), 'pushExactWithLease')).toBe(false)
				expect(await f.git.readRemoteBranch('main')).toBe(f.base.sha)
			} finally { await f.cleanup() }
		})

		test('distinguishes exact branch absence from failed remote observation', async () => {
			const f = await publicationFixture()
			try {
				expect(await f.git.readRemoteBranch('absent')).toBeNull()
				await exec('git', ['-C', f.work, 'remote', 'set-url', 'origin', path.join(f.work, 'not-a-remote')])
				await expect(f.git.readRemoteBranch('main')).rejects.toThrow()
			} finally { await f.cleanup() }
		})
	})

	describe('GitOps assembled method contract (real Git, no publication)', () => {
		async function assemblyFixture() {
			const fixture = await setupTestRepo({ prefix: 'trowel-assembly-' })
			const git = createRepoGit(fixture.root)
			const base = await git.readCommit('HEAD')
			await exec('git', ['-C', fixture.root, 'checkout', '-q', '-b', 'source'])
			await writeFile(path.join(fixture.root, 'feature.txt'), 'feature\n')
			await exec('git', ['-C', fixture.root, 'add', 'feature.txt'])
			await exec('git', ['-C', fixture.root, 'commit', '-q', '-m', 'source feature'])
			const source = await git.readCommit('HEAD')
			const workspace = path.join(fixture.root, 'assembled')
			await git.worktreeAdd(workspace, base.sha)
			return { ...fixture, git, base, source, workspace }
		}

		test.each(['merge', 'squash', 'rebase'] as const)('assembles %s with immutable source/base/recipe/tree and normal hooks without changing source refs', async (method) => {
			const f = await assemblyFixture()
			try {
				const hook = path.join(f.root, '.git', 'hooks', method === 'merge' ? 'pre-merge-commit' : 'pre-commit')
				await writeFile(hook, '#!/bin/sh\nprintf "normal assembly hook\\n" >> "$(git rev-parse --git-path assembly-hooks)"\n')
				await chmod(hook, 0o755)
				const result = await f.git.assembleIntegration({ source: f.source.sha, base: f.base.sha, method, worktreePath: f.workspace })
				expect(result.outcome).toBe('assembled')
				expect(result.source).toEqual(f.source)
				expect(result.base).toEqual(f.base)
				expect(result.tree).toBe(f.source.tree)
				expect(result.recipe).toEqual({ kind: method === 'rebase' ? 'cherry-pick' : method, commits: [f.source.sha] })
				expect(result.commit.parents).toEqual(method === 'merge' ? [f.base.sha, f.source.sha] : [f.base.sha])
				expect(await f.git.readCommit('refs/heads/source')).toEqual(f.source)
				expect(await f.git.resolveRef('HEAD')).toBe(f.source.sha)
				expect(await readFile(path.join(f.workspace, 'feature.txt'), 'utf8')).toBe('feature\n')
				const marker = (await exec('git', ['-C', f.workspace, 'rev-parse', '--git-path', 'assembly-hooks'])).stdout.trim()
				expect(await readFile(path.resolve(f.workspace, marker), 'utf8')).toContain('normal assembly hook')
			} finally { await f.cleanup() }
		})

		test('no-diff preserves exact base and source history without a synthetic merge or commit', async () => {
			const f = await assemblyFixture()
			try {
				await f.git.worktreeAdd(path.join(f.root, 'no-diff'), f.source.sha)
				const result = await f.git.assembleIntegration({ source: f.source.sha, base: f.source.sha, method: 'merge', worktreePath: path.join(f.root, 'no-diff') })
				expect(result.outcome).toBe('no-diff')
				expect(result.commit).toEqual(f.source)
				expect(await f.git.readCommit('HEAD', path.join(f.root, 'no-diff'))).toEqual(f.source)
			} finally { await f.cleanup() }
		})

		test('net-zero source commits are a no-diff outcome without inventing an integration commit', async () => {
			const f = await assemblyFixture()
			try {
				await exec('git', ['-C', f.root, 'rm', 'feature.txt'])
				await exec('git', ['-C', f.root, 'commit', '-q', '-m', 'remove source feature'])
				const source = await f.git.readCommit('HEAD')
				expect(source.sha).not.toBe(f.base.sha)
				const result = await f.git.assembleIntegration({ source: source.sha, base: f.base.sha, method: 'squash', worktreePath: f.workspace })
				expect(result.outcome).toBe('no-diff')
				expect(result.source).toEqual(source)
				expect(result.commit).toEqual(f.base)
				expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
			} finally { await f.cleanup() }
		})

		test('attached workspace is refused without switching the user checkout', async () => {
			const f = await assemblyFixture()
			try {
				await exec('git', ['-C', f.workspace, 'checkout', '-q', '-b', 'attached'])
				await expect(f.git.assembleIntegration({ source: f.source.sha, base: f.base.sha, method: 'merge', worktreePath: f.workspace })).rejects.toThrow(/operation-owned detached workspace/)
				expect((await exec('git', ['-C', f.workspace, 'branch', '--show-current'])).stdout.trim()).toBe('attached')
				expect(await f.git.currentBranch()).toBe('source')
				expect(await f.git.readCommit('HEAD')).toEqual(f.source)
			} finally { await f.cleanup() }
		})

		test('successful merge hook changing the assembled index preserves but refuses the changed candidate', async () => {
			const f = await assemblyFixture()
			try {
				const hook = path.join(f.root, '.git', 'hooks', 'pre-merge-commit')
				await writeFile(hook, '#!/bin/sh\nprintf "hook source mutation\\n" > hook-mutation.txt\ngit add hook-mutation.txt\n')
				await chmod(hook, 0o755)
				await expect(f.git.assembleIntegration({ source: f.source.sha, base: f.base.sha, method: 'merge', worktreePath: f.workspace })).rejects.toThrow(/Assembled tree changed/)
				expect(await readFile(path.join(f.workspace, 'hook-mutation.txt'), 'utf8')).toBe('hook source mutation\n')
				expect((await exec('git', ['-C', f.workspace, 'write-tree'])).stdout.trim()).not.toBe(f.source.tree)
				expect(await f.git.statusShortIn(f.workspace)).toContain('hook-mutation.txt')
				expect(await f.git.readCommit('refs/heads/source')).toEqual(f.source)
			} finally { await f.cleanup() }
		})

		test('conflicting B/H assembly refuses before checkout mutation and preserves both refs', async () => {
			const f = await assemblyFixture()
			try {
				await writeFile(path.join(f.root, 'README.md'), 'source\n')
				await exec('git', ['-C', f.root, 'commit', '-q', '-am', 'source readme'])
				const source = await f.git.readCommit('HEAD')
				await writeFile(path.join(f.workspace, 'README.md'), 'destination\n')
				await exec('git', ['-C', f.workspace, 'commit', '-q', '-am', 'destination readme'])
				const base = await f.git.readCommit('HEAD', f.workspace)
				await expect(f.git.assembleIntegration({ source: source.sha, base: base.sha, method: 'merge', worktreePath: f.workspace })).rejects.toThrow()
				expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(base)
				expect(await readFile(path.join(f.workspace, 'README.md'), 'utf8')).toBe('destination\n')
				expect(await f.git.isWorkingTreeCleanIn(f.workspace)).toBe(true)
				expect(await f.git.readCommit('refs/heads/source')).toEqual(source)
			} finally { await f.cleanup() }
		})

		test('dirty workspace is held with bytes/HEAD intact before assembly', async () => {
			const f = await assemblyFixture()
			try {
				await writeFile(path.join(f.workspace, 'README.md'), 'unfinished user work\n')
				await expect(f.git.assembleIntegration({ source: f.source.sha, base: f.base.sha, method: 'merge', worktreePath: f.workspace })).rejects.toThrow(/must be clean/)
				expect(await readFile(path.join(f.workspace, 'README.md'), 'utf8')).toBe('unfinished user work\n')
				expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
			} finally { await f.cleanup() }
		})

		test('normal merge-hook failure preserves staged candidate and MERGE_HEAD instead of abort/reset', async () => {
			const f = await assemblyFixture()
			try {
				const hook = path.join(f.root, '.git', 'hooks', 'pre-merge-commit')
				await writeFile(hook, '#!/bin/sh\nexit 1\n')
				await chmod(hook, 0o755)
				await expect(f.git.assembleIntegration({ source: f.source.sha, base: f.base.sha, method: 'merge', worktreePath: f.workspace })).rejects.toThrow()
				expect(await f.git.resolveRef('MERGE_HEAD', f.workspace)).toBe(f.source.sha)
				expect(await readFile(path.join(f.workspace, 'feature.txt'), 'utf8')).toBe('feature\n')
				expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
				expect(await f.git.isWorkingTreeCleanIn(f.workspace)).toBe(false)
			} finally { await f.cleanup() }
		})

		test('nonlinear replay with merge-only resolution content holds rebase before rewriting any history', async () => {
			const f = await assemblyFixture()
			try {
				await exec('git', ['-C', f.root, 'checkout', '-q', '-b', 'side', f.base.sha])
				await writeFile(path.join(f.root, 'side.txt'), 'side\n')
				await exec('git', ['-C', f.root, 'add', 'side.txt'])
				await exec('git', ['-C', f.root, 'commit', '-q', '-m', 'side'])
				await exec('git', ['-C', f.root, 'checkout', '-q', 'source'])
				await exec('git', ['-C', f.root, 'merge', '--no-ff', '--no-commit', 'side'])
				await writeFile(path.join(f.root, 'merge-only.txt'), 'merge resolution content\n')
				await exec('git', ['-C', f.root, 'add', 'merge-only.txt'])
				await exec('git', ['-C', f.root, 'commit', '-q', '-m', 'merge with resolution'])
				const source = await f.git.readCommit('HEAD')
				await expect(f.git.assembleIntegration({ source: source.sha, base: f.base.sha, method: 'rebase', worktreePath: f.workspace })).rejects.toThrow(/unsupported nonlinear replay topology/)
				expect(await f.git.readCommit('HEAD', f.workspace)).toEqual(f.base)
				expect(await f.git.readCommit('refs/heads/source')).toEqual(source)
				expect(await readFile(path.join(f.root, 'merge-only.txt'), 'utf8')).toBe('merge resolution content\n')
			} finally { await f.cleanup() }
		})
	})

	describe('GitOps worktree primitives (real git on tmp repos)', () => {
		let repo: string
		let git: GitOps
		let cleanupRepo: () => Promise<void>

		beforeEach(async () => {
			const r = await setupTestRepo({ prefix: 'trowel-gitops-', branches: ['feature'] })
			repo = r.root
			cleanupRepo = r.cleanup
			git = createRepoGit(repo)
		})
		afterEach(async () => {
			if (cleanupRepo) await cleanupRepo()
		})

		test('worktreeAdd checks out the branch at a new worktree path', async () => {
			const wtPath = path.join(repo, '.trowel-wt-test')
			await git.worktreeAdd(wtPath, 'feature')
			const s = await stat(path.join(wtPath, 'README.md'))
			expect(s.isFile()).toBe(true)
			const branch = (await exec('git', ['-C', wtPath, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
			expect(branch).toBe('feature')
		})

		test('worktreeAddNewBranch creates a new branch from a base ref', async () => {
			const wtPath = path.join(repo, '.trowel-new-branch-test')
			await git.worktreeAddNewBranch(wtPath, 'lane-1-test', 'HEAD')
			const branch = (await exec('git', ['-C', wtPath, 'rev-parse', '--abbrev-ref', 'HEAD'])).stdout.trim()
			expect(branch).toBe('lane-1-test')
		})

		test('isWorkingTreeCleanIn and statusShortIn inspect arbitrary worktrees', async () => {
			const wtPath = path.join(repo, '.trowel-clean-test')
			await git.worktreeAddNewBranch(wtPath, 'lane-2-test', 'HEAD')
			expect(await git.isWorkingTreeCleanIn(wtPath)).toBe(true)
			await writeFile(path.join(wtPath, 'dirty.txt'), 'dirty\n')
			expect(await git.isWorkingTreeCleanIn(wtPath)).toBe(false)
			expect(await git.statusShortIn(wtPath)).toContain('dirty.txt')
		})

		test('isAncestor reports local ancestry', async () => {
			await exec('git', ['-C', repo, 'checkout', '-q', 'feature'])
			await writeFile(path.join(repo, 'feature.txt'), 'feature\n')
			await exec('git', ['-C', repo, 'add', 'feature.txt'])
			await exec('git', ['-C', repo, 'commit', '-q', '-m', 'advance feature'])
			expect(await git.isAncestor('main', 'feature')).toBe(true)
			expect(await git.isAncestor('feature', 'main')).toBe(false)
		})

		test('nonMergeCommitSubjects lists branch commit subjects without merge commits', async () => {
			await exec('git', ['-C', repo, 'checkout', '-q', '-b', 'lane-1'])
			await writeFile(path.join(repo, 'lane.txt'), 'one\n')
			await exec('git', ['-C', repo, 'add', 'lane.txt'])
			await exec('git', ['-C', repo, 'commit', '-q', '-m', 'lane chunk one'])
			await exec('git', ['-C', repo, 'checkout', '-q', 'main'])
			await writeFile(path.join(repo, 'main.txt'), 'main\n')
			await exec('git', ['-C', repo, 'add', 'main.txt'])
			await exec('git', ['-C', repo, 'commit', '-q', '-m', 'main update'])
			await exec('git', ['-C', repo, 'checkout', '-q', 'lane-1'])
			await exec('git', ['-C', repo, 'merge', '--no-ff', '-q', 'main', '-m', 'merge main into lane'])
			await writeFile(path.join(repo, 'lane.txt'), 'one\ntwo\n')
			await exec('git', ['-C', repo, 'commit', '-q', '-am', 'lane chunk two'])

			expect(await git.nonMergeCommitSubjects('main', 'lane-1')).toEqual(['lane chunk two', 'lane chunk one'])
		})

		test('mergeConflictPreflight reports clean branch merges without mutating the worktree', async () => {
			await exec('git', ['-C', repo, 'checkout', '-q', '-b', 'clean-source'])
			await writeFile(path.join(repo, 'clean.txt'), 'clean\n')
			await exec('git', ['-C', repo, 'add', 'clean.txt'])
			await exec('git', ['-C', repo, 'commit', '-q', '-m', 'clean source'])
			await exec('git', ['-C', repo, 'checkout', '-q', 'main'])

			expect(await git.mergeConflictPreflight('main', 'clean-source')).toEqual({ ok: true })
			expect((await exec('git', ['-C', repo, 'status', '--short'])).stdout).toBe('')
		})

		test('mergeConflictPreflight returns conflicting paths without mutating the worktree', async () => {
			await exec('git', ['-C', repo, 'checkout', '-q', '-b', 'conflict-source'])
			await writeFile(path.join(repo, 'README.md'), 'source\n')
			await exec('git', ['-C', repo, 'commit', '-am', 'source edit', '-q'])
			await exec('git', ['-C', repo, 'checkout', '-q', 'main'])
			await writeFile(path.join(repo, 'README.md'), 'destination\n')
			await exec('git', ['-C', repo, 'commit', '-am', 'destination edit', '-q'])

			const preflight = await git.mergeConflictPreflight('main', 'conflict-source')

			expect(preflight).toMatchObject({ ok: false, files: ['README.md'] })
			if (!preflight.ok) expect(preflight.messages).toContain('CONFLICT')
			expect((await exec('git', ['-C', repo, 'status', '--short'])).stdout).toBe('')
		})

		test('worktreeList includes the primary repo and any added worktrees', async () => {
			const wtPath = path.join(repo, '.trowel-wt-test')
			await git.worktreeAdd(wtPath, 'feature')
			const list = await git.worktreeList()
			const primary = list.find((w) => w.path === repo)
			const added = list.find((w) => w.path === wtPath)
			expect(primary?.branch).toBe('main')
			expect(added?.branch).toBe('feature')
			expect(added?.head).toMatch(/^[0-9a-f]{40}$/)
		})

		test('worktreeRemove removes a clean worktree without --force', async () => {
			const wtPath = path.join(repo, '.trowel-wt-test')
			await git.worktreeAdd(wtPath, 'feature')
			await git.worktreeRemove(wtPath)
			const list = await git.worktreeList()
			expect(list.find((w) => w.path === wtPath)).toBeUndefined()
		})

		test('worktreeRemove with force removes a dirty worktree', async () => {
			const wtPath = path.join(repo, '.trowel-wt-test')
			await git.worktreeAdd(wtPath, 'feature')
			await writeFile(path.join(wtPath, 'README.md'), 'dirty\n')
			await git.worktreeRemove(wtPath, { force: true })
			const list = await git.worktreeList()
			expect(list.find((w) => w.path === wtPath)).toBeUndefined()
		})

		test('restoreAll discards staged and unstaged changes inside a worktree', async () => {
			const wtPath = path.join(repo, '.trowel-wt-test')
			await git.worktreeAdd(wtPath, 'feature')
			await writeFile(path.join(wtPath, 'README.md'), 'unstaged\n')
			await writeFile(path.join(wtPath, 'staged.txt'), 'staged\n')
			await exec('git', ['-C', wtPath, 'add', 'staged.txt'])
			await git.restoreAll(wtPath)
			const readme = await readFile(path.join(wtPath, 'README.md'), 'utf8')
			expect(readme).toBe('x\n')
			// `restore --staged --worktree` unstages and resets tracked files; the new untracked staged.txt
			// remains because it was never tracked. cleanUntracked handles that case (next test).
		})

		test('cleanUntracked removes untracked files and directories but preserves gitignored', async () => {
			const wtPath = path.join(repo, '.trowel-wt-test')
			await git.worktreeAdd(wtPath, 'feature')
			await writeFile(path.join(wtPath, '.gitignore'), 'keep-me/\n')
			await mkdir(path.join(wtPath, 'keep-me'), { recursive: true })
			await writeFile(path.join(wtPath, 'keep-me', 'a.txt'), 'gitignored\n')
			await writeFile(path.join(wtPath, 'untracked.txt'), 'untracked\n')
			await git.cleanUntracked(wtPath)
			const keptStat = await stat(path.join(wtPath, 'keep-me', 'a.txt'))
			expect(keptStat.isFile()).toBe(true)
			await expect(stat(path.join(wtPath, 'untracked.txt'))).rejects.toThrow()
		})
	})
}
