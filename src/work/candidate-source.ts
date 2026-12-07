import { createHash } from 'node:crypto'

import type { SourceFileObservation, SourceStateObservation, SourceTransportExemption } from '../utils/git-ops.ts'

export type SourceActor = 'writer' | 'readonly'
export type SourceComparison = {
	beforeKey: string
	afterKey: string
	changedPaths: string[]
	writerCandidate: boolean
	readOnlyAdmissible: boolean
	ignoredChangedPaths: string[]
	refOrIndexChanged: boolean
}

function canonicalSourceState(state: SourceStateObservation): string {
	return JSON.stringify({
		head: state.head,
		headRef: state.headRef,
		refsSha256: state.refsSha256,
		indexSha256: state.indexSha256,
		dirtyPaths: state.dirtyPaths,
		tracked: state.tracked,
		untracked: state.untracked,
		ignored: state.ignored,
		transportExemptions: state.transportExemptions,
	})
}

export function sourceStateKey(state: SourceStateObservation): string {
	return createHash('sha256').update(canonicalSourceState(state)).digest('hex')
}

function observationMap(files: SourceFileObservation[]): Map<string, string> {
	return new Map(files.map(({ path, sha256 }) => [path, sha256]))
}

function changedFiles(before: SourceFileObservation[], after: SourceFileObservation[]): string[] {
	const left = observationMap(before)
	const right = observationMap(after)
	return [...new Set([...left.keys(), ...right.keys()])].filter((file) => left.get(file) !== right.get(file)).sort()
}

export type CandidateSourceFreshness = { fresh: boolean; sourceKey: string; currentKey: string; reason: string | null }

export function verifyCandidateSourceFreshness(
	observed: SourceStateObservation,
	current: SourceStateObservation,
): CandidateSourceFreshness {
	const sourceKey = sourceStateKey(observed)
	const currentKey = sourceStateKey(current)
	const fresh = sourceKey === currentKey && compareSourceObservations(observed, current, 'writer').writerCandidate
	return {
		fresh,
		sourceKey,
		currentKey,
		reason: fresh
			? null
			: sourceKey !== currentKey
				? 'Observed committed source changed before candidate admission.'
				: 'Current candidate source is not clean and committed.',
	}
}

export async function observeCandidateSourceFreshness(args: {
	git: {
		observeSourceState?: (
			worktreePath: string,
			transportPaths?: SourceTransportExemption[],
		) => Promise<SourceStateObservation>
	}
	workspacePath: string
	observed: SourceStateObservation
	transportPaths?: SourceTransportExemption[]
}): Promise<{ current: SourceStateObservation; freshness: CandidateSourceFreshness }> {
	if (!args.git.observeSourceState)
		throw new Error('GitOps source-observation foundation is unavailable; refusing Candidate admission.')
	const current = await args.git.observeSourceState(args.workspacePath, args.transportPaths)
	return { current, freshness: verifyCandidateSourceFreshness(args.observed, current) }
}

export function compareSourceObservations(
	before: SourceStateObservation,
	after: SourceStateObservation,
	actor: SourceActor,
): SourceComparison {
	const trackedChanges = changedFiles(before.tracked, after.tracked)
	const addedSource = changedFiles(before.untracked, after.untracked)
	const beforeIgnored = new Set(before.ignored)
	const afterIgnored = new Set(after.ignored)
	const ignoredChangedPaths = [...new Set([...beforeIgnored, ...afterIgnored])]
		.filter((file) => beforeIgnored.has(file) !== afterIgnored.has(file))
		.sort()
	const refOrIndexChanged =
		before.head !== after.head ||
		before.headRef !== after.headRef ||
		before.refsSha256 !== after.refsSha256 ||
		before.indexSha256 !== after.indexSha256
	const changedPaths = [...new Set([...trackedChanges, ...addedSource])].sort()
	const anySourceOrRefChange = refOrIndexChanged || changedPaths.length > 0
	const uncommittedSource = after.dirtyPaths.some(
		(file) => !after.transportExemptions.some((entry) => entry.path === file),
	)
	return {
		beforeKey: sourceStateKey(before),
		afterKey: sourceStateKey(after),
		changedPaths,
		writerCandidate: actor === 'writer' && !uncommittedSource,
		readOnlyAdmissible: !anySourceOrRefChange && !ignoredChangedPaths.length,
		ignoredChangedPaths,
		refOrIndexChanged,
	}
}
