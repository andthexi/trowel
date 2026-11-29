import { createHash } from 'node:crypto'

import { PipeError, v } from 'valleyed'

import { changeSchema, proposalSchema, sliceSchema, type ChangeRecord, type OperationRecord, type ProposalRecord, type RevisionRecord, type SliceRecord } from '../storages/models.ts'

/** A graph-shaped projection of real Slice records. */
export type BlockerGraphInput = readonly Pick<SliceRecord, 'id' | 'blockedBy'>[]

/** A detached, immutable and validated blocker graph. */
export type ValidatedBlockerGraph = readonly Readonly<{
	id: string
	blockedBy: readonly string[]
}>[]

export type RevisionImpactInput = {
	before: BlockerGraphInput
	after: BlockerGraphInput
	directlyAffected: readonly string[]
	crossAffected: readonly string[]
}

const blockerGraphPipe = v.array(v.object({
	id: sliceSchema.fields.id.pipe,
	blockedBy: sliceSchema.fields.blockedBy.pipe,
}))
const compiledBlockerGraphPipe = v.compile(blockerGraphPipe, { allErrors: true })
const compiledSliceIdsPipe = v.compile(v.array(sliceSchema.fields.id.pipe), { allErrors: true })
export type BlockerGraphNode<T extends string | number> = {
	id: T
	blockedBy: readonly T[]
}

export type BlockerGraphIssue<T extends string | number> =
	| { kind: 'duplicate-id'; id: T }
	| { kind: 'unknown-reference'; id: T; reference: T }
	| { kind: 'self-reference'; id: T }
	| { kind: 'cycle'; path: T[] }

/** Validate duplicate IDs, references, self-edges and cycles on admitted graph nodes. */
export function validateBlockerGraphDomain<T extends string | number>(
	nodes: readonly BlockerGraphNode<T>[],
): BlockerGraphIssue<T> | null {
	const entries = new Map<T, BlockerGraphNode<T>>()
	for (const node of nodes) {
		if (entries.has(node.id)) return { kind: 'duplicate-id', id: node.id }
		entries.set(node.id, node)
	}

	for (const { id, blockedBy } of nodes) {
		for (const reference of blockedBy) {
			if (!entries.has(reference)) return { kind: 'unknown-reference', id, reference }
			if (reference === id) return { kind: 'self-reference', id }
		}
	}

	const visited = new Map<T, 0 | 1 | 2>()
	const path: T[] = []
	for (const root of entries.keys()) {
		if (visited.get(root)) continue
		const frames: { id: T; nextReference: number }[] = [{ id: root, nextReference: 0 }]
		visited.set(root, 1)
		path.push(root)
		while (frames.length) {
			const frame = frames[frames.length - 1]
			const blockedBy = entries.get(frame.id)!.blockedBy
			if (frame.nextReference === blockedBy.length) {
				frames.pop()
				path.pop()
				visited.set(frame.id, 2)
				continue
			}
			const reference = blockedBy[frame.nextReference++]
			const state = visited.get(reference)
			if (state === 1) return { kind: 'cycle', path: path.slice(path.indexOf(reference)).concat(reference) }
			if (state === 2) continue
			visited.set(reference, 1)
			path.push(reference)
			frames.push({ id: reference, nextReference: 0 })
		}
	}
	return null
}

/**
 * Validate a blocker graph using the stored Slice id and blocker pipes, then
 * return a sorted, detached snapshot. Reference, self-reference, duplicate-id,
 * and cycle checks are graph-domain checks performed after schema admission.
 */
export function validateBlockerGraph(value: unknown): ValidatedBlockerGraph {
	const admitted = compiledBlockerGraphPipe(value)
	if (admitted instanceof PipeError) {
		throw new Error(`Invalid blocker graph: ${formatPipeErrors(admitted)}`)
	}

	const issue = validateBlockerGraphDomain(admitted)
	if (issue) {
		switch (issue.kind) {
			case 'duplicate-id':
				throw new Error(`Invalid blocker graph: duplicate Slice id '${issue.id}'.`)
			case 'unknown-reference':
				throw new Error(`Invalid blocker graph: Slice '${issue.id}' blockedBy references unknown Slice '${issue.reference}'.`)
			case 'self-reference':
				throw new Error(`Invalid blocker graph: Slice '${issue.id}' blockedBy contains a self-reference.`)
			case 'cycle':
				throw new Error(`Invalid blocker graph: blockedBy cycle detected: ${issue.path.join(' → ')}.`)
		}
	}
	const entries = new Map(admitted.map((entry) => [entry.id, entry]))

	return Object.freeze([...entries.values()]
		.sort((left, right) => compareIds(left.id, right.id))
		.map(({ id, blockedBy }) => Object.freeze({
			id,
			blockedBy: Object.freeze([...blockedBy].sort(compareIds)),
		})))
}

/**
 * Return directly and cross-affected Slices plus all dependents reachable in
 * either valid graph. IDs are exact strings and output order is binary
 * lexicographic (not locale-dependent). Removed nodes and edges remain visible
 * through `before`; traversal tolerates cycles that exist only in the graph
 * union because each revision is validated independently.
 */
export function expandRevisionImpact({
	before,
	after,
	directlyAffected,
	crossAffected,
}: RevisionImpactInput): string[] {
	const previous = validateBlockerGraph(before)
	const next = validateBlockerGraph(after)
	const directIds = validateSliceIds(directlyAffected, 'directlyAffected')
	const crossIds = validateSliceIds(crossAffected, 'crossAffected')

	const ids = new Set<string>()
	const dependents = new Map<string, Set<string>>()
	for (const graph of [previous, next]) {
		for (const { id, blockedBy } of graph) {
			ids.add(id)
			if (!dependents.has(id)) dependents.set(id, new Set())
			for (const blockerId of blockedBy) {
				ids.add(blockerId)
				let downstream = dependents.get(blockerId)
				if (!downstream) dependents.set(blockerId, downstream = new Set())
				downstream.add(id)
			}
		}
	}

	const seeds = [...directIds, ...crossIds]
	for (const id of seeds) {
		if (!ids.has(id)) throw new Error(`Invalid revision impact: affected Slice '${id}' is not present in either blocker graph.`)
	}

	const affected = new Set<string>(seeds)
	const queue = [...affected]
	for (let index = 0; index < queue.length; index++) {
		for (const dependentId of dependents.get(queue[index]) ?? []) {
			if (affected.has(dependentId)) continue
			affected.add(dependentId)
			queue.push(dependentId)
		}
	}
	return [...affected].sort(compareIds)
}

function validateSliceIds(value: readonly string[], label: string): string[] {
	const admitted = compiledSliceIdsPipe(value)
	if (admitted instanceof PipeError) {
		throw new Error(`Invalid revision impact ${label}: ${formatPipeErrors(admitted)}`)
	}
	return admitted
}

function formatPipeErrors(error: PipeError): string {
	return error.messages.map(({ message, path }) => path ? `${path}: ${message}` : message).join('; ')
}

function compareIds(left: string, right: string): number {
	return left < right ? -1 : left > right ? 1 : 0
}

export type RevisionSnapshot = Readonly<{
	contract: Readonly<{ change: Readonly<Record<string, unknown>>; slices: Readonly<Record<string, Readonly<Record<string, unknown>>>> }>
	blockerGraph: Readonly<Record<string, readonly string[]>>
}>


export type RevisionProposalBinding = Readonly<{
	expectedRevisionId: string
	existingWorkDisposition: string
	diff: string
	digest: string
	impact: Readonly<{ directlyAffected: readonly string[]; crossAffected: readonly string[]; sliceIds: readonly string[] }>
}>

export type RevisionCurrentBindingInput = Readonly<{
	currentRevisionId: string
	revisionChangeId: string
	expectedDisposition: string
	proposal: Pick<ProposalRecord, 'expectedRevisionId' | 'diff' | 'digest' | 'impact' | 'existingWorkDisposition'>
	currentOperation: Pick<OperationRecord, 'id' | 'changeId' | 'revisionId' | 'expectedVersion' | 'expectedSource' | 'expectedBase'>
	proposalOperation: Pick<OperationRecord, 'id' | 'changeId' | 'revisionId' | 'expectedVersion' | 'expectedSource' | 'expectedBase'>
	before: RevisionSnapshot
	after: RevisionSnapshot
	directlyAffected: readonly string[]
	crossAffected: readonly string[]
}>

/** Build a complete detached, stable-field snapshot from real Change and Slice records. */
export function createRevisionSnapshot(change: ChangeRecord, slices: readonly SliceRecord[]): RevisionSnapshot {
	const selected = slices.filter((slice) => slice.changeId === change.id)
	const graph = validateBlockerGraph(selected)
	const byId = new Map(selected.map((slice) => [slice.id, slice]))
	const sliceContracts = Object.fromEntries(graph.map(({ id }) => {
		const slice = byId.get(id)!
		return [id, Object.freeze({
			id: slice.id, title: slice.title, body: slice.body,
			blockedBy: Object.freeze([...slice.blockedBy].sort(compareIds)),
			readyForAgent: slice.readyForAgent,
		})]
	}))
	const blockerGraph = Object.freeze(Object.fromEntries(graph.map(({ id, blockedBy }) => [id, blockedBy])))
	const contract = Object.freeze({
		change: Object.freeze({ id: change.id, title: change.title, body: change.body, targetBranch: change.targetBranch }),
		slices: Object.freeze(sliceContracts),
	}) as RevisionSnapshot['contract']
	return Object.freeze({ contract, blockerGraph })
}

/** Create deterministic diff and SHA-256 approval binding without changing either snapshot. */
export function createRevisionProposalBinding(
	revision: Pick<RevisionRecord, 'id' | 'changeId'>,
	before: RevisionSnapshot,
	after: RevisionSnapshot,
	directlyAffected: readonly string[],
	crossAffected: readonly string[],
	existingWorkDisposition: string,
): RevisionProposalBinding {
	const disposition = v.compile(proposalSchema.fields.existingWorkDisposition.pipe, { allErrors: true })(existingWorkDisposition)
	if (disposition instanceof PipeError) throw new Error(`Invalid proposal disposition: ${formatPipeErrors(disposition)}`)
	const oldSnapshot = canonicalSnapshot(before)
	const newSnapshot = canonicalSnapshot(after)
	if (oldSnapshot.contract.change.id !== revision.changeId || newSnapshot.contract.change.id !== revision.changeId)
		throw new Error('Revision snapshot Change identity differs from its owning Revision.')
	const changedSliceIds = new Set([...Object.keys(oldSnapshot.contract.slices), ...Object.keys(newSnapshot.contract.slices)])
	const changed = [...changedSliceIds].filter((id) => !deepEqual(oldSnapshot.contract.slices[id], newSnapshot.contract.slices[id])
		|| !deepEqual(oldSnapshot.blockerGraph[id], newSnapshot.blockerGraph[id])
		|| !deepEqual(oldSnapshot.contract.change, newSnapshot.contract.change))
	const impact = canonicalImpact([...directlyAffected, ...changed], crossAffected,
		Object.entries(oldSnapshot.blockerGraph).map(([id, blockedBy]) => ({ id, blockedBy: [...blockedBy] })),
		Object.entries(newSnapshot.blockerGraph).map(([id, blockedBy]) => ({ id, blockedBy: [...blockedBy] })))
	const diff = JSON.stringify(jsonPatch(oldSnapshot, newSnapshot))
	const digest = sha256(JSON.stringify({ expectedRevisionId: revision.id, changeId: revision.changeId, diff, impact, existingWorkDisposition: disposition }))
	return Object.freeze({ expectedRevisionId: revision.id, diff, digest, impact, existingWorkDisposition: disposition })
}

/** Recompute and exactly compare immutable proposal bytes against current revision and requested input. */
export function assertCurrentRevisionProposalBinding(args: RevisionCurrentBindingInput): RevisionProposalBinding {
	if (args.proposal.expectedRevisionId !== args.currentRevisionId) throw new Error('Revision proposal is bound to a stale current revision.')
	if (args.currentOperation.revisionId !== args.currentRevisionId || args.proposalOperation.revisionId !== args.currentRevisionId)
		throw new Error('Revision proposal Operation revision differs from its current Revision.')
	const before = canonicalSnapshot(args.before)
	const after = canonicalSnapshot(args.after)
	if (args.revisionChangeId !== args.currentOperation.changeId
		|| before.contract.change.id !== args.revisionChangeId || after.contract.change.id !== args.revisionChangeId)
		throw new Error('Revision snapshot Change identity differs from its bound Operation and Revision.')
	if (args.currentOperation.changeId !== args.proposalOperation.changeId
		|| args.currentOperation.id !== args.proposalOperation.id
		|| args.currentOperation.expectedVersion !== args.proposalOperation.expectedVersion
		|| args.currentOperation.expectedSource !== args.proposalOperation.expectedSource
		|| args.currentOperation.expectedBase !== args.proposalOperation.expectedBase)
		throw new Error('Revision proposal operation source expectation differs from the current Operation binding.')
	if (args.proposal.existingWorkDisposition !== args.expectedDisposition) throw new Error('Revision proposal existing-work disposition differs from the expected human decision.')
	const expected = createRevisionProposalBinding({ id: args.currentRevisionId, changeId: args.revisionChangeId }, before, after, args.directlyAffected, args.crossAffected, args.expectedDisposition)
	if (args.proposal.diff !== expected.diff) throw new Error('Revision proposal diff differs from the exact current snapshot diff.')
	if (args.proposal.digest !== expected.digest) throw new Error('Revision proposal digest differs from the exact current revision/diff/impact token.')
	if (JSON.stringify(args.proposal.impact) !== JSON.stringify(expected.impact)) throw new Error('Revision proposal impact differs from the recomputed direct/cross/dependent closure.')
	return expected
}

const changeContractPipe = v.merge(
	v.record(v.in(['id', 'title', 'body', 'targetBranch'] as const), v.any()),
	v.object({ id: changeSchema.fields.id.pipe, title: changeSchema.fields.title.pipe, body: changeSchema.fields.body.pipe, targetBranch: changeSchema.fields.targetBranch.pipe }),
)
const sliceContractPipe = v.merge(
	v.record(v.in(['id', 'title', 'body', 'blockedBy', 'readyForAgent'] as const), v.any()),
	v.object({ id: sliceSchema.fields.id.pipe, title: sliceSchema.fields.title.pipe, body: sliceSchema.fields.body.pipe,
		blockedBy: sliceSchema.fields.blockedBy.pipe, readyForAgent: sliceSchema.fields.readyForAgent.pipe }),
)
const revisionSnapshotPipe = v.merge(
	v.record(v.in(['contract', 'blockerGraph'] as const), v.any()),
	v.object({
		contract: v.merge(v.record(v.in(['change', 'slices'] as const), v.any()), v.object({
			change: changeContractPipe, slices: v.record(sliceSchema.fields.id.pipe, sliceContractPipe),
		})),
		blockerGraph: v.record(sliceSchema.fields.id.pipe, sliceSchema.fields.blockedBy.pipe),
	}),
)
const readRevisionSnapshot = v.compile(revisionSnapshotPipe, { allErrors: true })

function canonicalSnapshot(snapshot: RevisionSnapshot): RevisionSnapshot {
	const admitted = readRevisionSnapshot(snapshot)
	if (admitted instanceof PipeError) throw new Error(`Invalid revision snapshot: ${formatPipeErrors(admitted)}`)
	const graphIds = Object.keys(admitted.blockerGraph).sort(compareIds)
	if (!deepEqual(graphIds, Object.keys(admitted.contract.slices).sort(compareIds))) throw new Error('Revision snapshot graph and contract Slice IDs do not correspond.')
	for (const id of graphIds) {
		const slice = admitted.contract.slices[id]
		if (slice.id !== id || !deepEqual([...slice.blockedBy].sort(compareIds), [...admitted.blockerGraph[id]].sort(compareIds))) throw new Error('Revision snapshot Slice identity or blockers do not correspond to its graph.')
	}
	const rawGraph = Object.entries(admitted.blockerGraph).map(([id, blockedBy]) => ({ id, blockedBy }))
	const validated = validateBlockerGraph(rawGraph)
	const blockerGraph = Object.freeze(Object.fromEntries(validated.map(({ id, blockedBy }) => [id, blockedBy])))
	const contract = sortJsonObject(admitted.contract) as RevisionSnapshot['contract']
	return Object.freeze({ contract, blockerGraph })
}

function canonicalImpact(
	directlyAffected: readonly string[], crossAffected: readonly string[], before: BlockerGraphInput, after: BlockerGraphInput,
): RevisionProposalBinding['impact'] {
	const direct = [...new Set(validateSliceIds(directlyAffected, 'directlyAffected'))].sort(compareIds)
	const cross = [...new Set(validateSliceIds(crossAffected, 'crossAffected'))].sort(compareIds)
	const sliceIds = expandRevisionImpact({ before, after, directlyAffected: direct, crossAffected: cross })
	return Object.freeze({ directlyAffected: Object.freeze(direct), crossAffected: Object.freeze(cross), sliceIds: Object.freeze(sliceIds) })
}

function jsonPatch(before: unknown, after: unknown, pointer = ''): Array<{ op: 'add' | 'remove' | 'replace'; path: string; value?: unknown }> {
	if (deepEqual(before, after)) return []
	if (isPlainObject(before) && isPlainObject(after)) {
		const ops: Array<{ op: 'add' | 'remove' | 'replace'; path: string; value?: unknown }> = []
		const keys = [...new Set([...Object.keys(before), ...Object.keys(after)])].sort(compareIds)
		for (const key of keys) {
			const path = `${pointer}/${escapePointer(key)}`
			if (!Object.hasOwn(before, key)) ops.push({ op: 'add', path, value: after[key] })
			else if (!Object.hasOwn(after, key)) ops.push({ op: 'remove', path })
			else ops.push(...jsonPatch(before[key], after[key], path))
		}
		return ops
	}
	return [{ op: before === undefined ? 'add' : after === undefined ? 'remove' : 'replace', path: pointer, ...(after === undefined ? {} : { value: after }) }]
}

function escapePointer(value: string): string { return value.replace(/~/g, '~0').replace(/\//g, '~1') }
function isPlainObject(value: unknown): value is Record<string, unknown> { return typeof value === 'object' && value !== null && !Array.isArray(value) }
function deepEqual(left: unknown, right: unknown): boolean { return JSON.stringify(left) === JSON.stringify(right) }
function sha256(value: string): string { return createHash('sha256').update(value, 'utf8').digest('hex') }

function sortJsonObject(value: unknown): unknown {
	if (Array.isArray(value)) return Object.freeze(value.map(sortJsonObject))
	if (!isPlainObject(value)) return value
	return Object.freeze(Object.fromEntries(Object.keys(value).sort(compareIds).map((key) => [key, sortJsonObject(value[key])])))
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest
	const slice = (id: string, blockedBy: string[] = []) => ({ id, blockedBy })

	describe('validateBlockerGraph', () => {
		test('admits forward references and returns a detached, frozen canonical snapshot', () => {
			const input = [slice('2', ['1']), slice('1')]
			const original = JSON.stringify(input)

			const graph = validateBlockerGraph(input)

			expect(graph).toEqual([slice('1'), slice('2', ['1'])])
			expect(graph).not.toBe(input)
			expect(graph[0]).not.toBe(input[1])
			expect(JSON.stringify(input)).toBe(original)
			expect(Object.isFrozen(graph)).toBe(true)
			expect(Object.isFrozen(graph[0])).toBe(true)
			expect(Object.isFrozen(graph[1].blockedBy)).toBe(true)
		})

		test.each([
			{ name: 'duplicate IDs', graph: [slice('1'), slice('1')], error: /duplicate Slice id/ },
			{ name: 'dangling references', graph: [slice('1', ['2'])], error: /references unknown Slice/ },
			{ name: 'self references', graph: [slice('1', ['1'])], error: /self-reference/ },
			{ name: 'cycles', graph: [slice('1', ['2']), slice('2', ['1'])], error: /cycle/ },
			{ name: 'noncanonical IDs rejected by Slice schema', graph: [slice('01')], error: /positive decimal identifier/ },
			{ name: 'malformed blocker lists rejected by Slice schema', graph: [{ id: '1', blockedBy: [2] }], error: /string/ },
		])('rejects $name', ({ graph, error }) => {
			expect(() => validateBlockerGraph(graph)).toThrow(error)
		})
	})

	describe('validateBlockerGraphDomain', () => {
		test.each([
			{ name: 'duplicate IDs', nodes: [slice('x'), slice('x')], kind: 'duplicate-id' },
			{ name: 'unknown references', nodes: [slice('x', ['missing'])], kind: 'unknown-reference' },
			{ name: 'self references', nodes: [slice('x', ['x'])], kind: 'self-reference' },
			{ name: 'cycles', nodes: [slice('x', ['y']), slice('y', ['x'])], kind: 'cycle' },
			{ name: 'numeric cycles', nodes: [{ id: 0, blockedBy: [1] }, { id: 1, blockedBy: [0] }], kind: 'cycle' },
		])('reports $name with literal IDs', ({ nodes, kind }) => {
			const original = JSON.stringify(nodes)
			const issue = validateBlockerGraphDomain<string | number>(nodes)
			expect(issue?.kind).toBe(kind)
			if (issue?.kind === 'cycle') expect(issue.path).toEqual(nodes[0].id === 0 ? [0, 1, 0] : ['x', 'y', 'x'])
			if (issue?.kind === 'unknown-reference') expect(issue.reference).toBe('missing')
			expect(JSON.stringify(nodes)).toBe(original)
		})
	})

	describe('expandRevisionImpact', () => {
		test.each([
			{
				name: 'both graphs, diamonds, cross-effects, and disconnected slices',
				before: [slice('1'), slice('2', ['1']), slice('3', ['1', '2']), slice('4', ['1']), slice('5', ['4']), slice('6')],
				after: [slice('1'), slice('2', ['1']), slice('3', ['2']), slice('4'), slice('5', ['4']), slice('6')],
				direct: ['1'], cross: ['6'], expected: ['1', '2', '3', '4', '5', '6'],
			},
			{
				name: 'a removed Slice and its old dependents',
				before: [slice('1'), slice('2', ['1']), slice('3', ['2'])],
				after: [], direct: ['1'], cross: [], expected: ['1', '2', '3'],
			},
			{
				name: 'an edge removed by the revision',
				before: [slice('1'), slice('2', ['1']), slice('3', ['2'])],
				after: [slice('1'), slice('2'), slice('3', ['2'])], direct: ['1'], cross: [], expected: ['1', '2', '3'],
			},
			{
				name: 'an affected Slice that is removed from the new graph',
				before: [slice('1'), slice('2', ['1'])],
				after: [slice('1')], direct: ['2'], cross: [], expected: ['2'],
			},
			{
				name: 'a reverse-edge union cycle without rejecting either valid revision',
				before: [slice('1'), slice('2', ['1'])],
				after: [slice('1', ['2']), slice('2')], direct: ['1'], cross: [], expected: ['1', '2'],
			},
		])('returns $name', ({ before, after, direct, cross, expected }) => {
			expect(expandRevisionImpact({ before, after, directlyAffected: direct, crossAffected: cross })).toEqual(expected)
		})

		test('preserves empty graph and seed behavior', () => {
			expect(expandRevisionImpact({ before: [], after: [], directlyAffected: [], crossAffected: [] })).toEqual([])
		})

		test.each([
			{ label: 'direct', directlyAffected: ['2'], crossAffected: [] },
			{ label: 'cross', directlyAffected: [], crossAffected: ['2'] },
		])('rejects unknown $label seed IDs', ({ directlyAffected, crossAffected }) => {
			expect(() => expandRevisionImpact({ before: [slice('1')], after: [], directlyAffected, crossAffected }))
				.toThrow(/not present in either blocker graph/)
		})

		test('does not mutate either input graph or seed arrays', () => {
			const before = [slice('1'), slice('2', ['1'])]
			const after = [slice('1'), slice('2')]
			const direct = ['1']
			const cross = []
			const original = [JSON.stringify(before), JSON.stringify(after), JSON.stringify(direct), JSON.stringify(cross)]

			expect(expandRevisionImpact({ before, after, directlyAffected: direct, crossAffected: cross })).toEqual(['1', '2'])
			expect([JSON.stringify(before), JSON.stringify(after), JSON.stringify(direct), JSON.stringify(cross)]).toEqual(original)
		})
	})

	describe('immutable revision proposal binding', () => {
		const currentRevisionId = '10000000-0000-4000-8000-000000000001'
		const change = { id: '1', title: ' Change\n', body: 'body\u00a0', targetBranch: 'refs/heads/main', changeBranch: null,
			createdAt: '2026-01-01T00:00:00.000Z', closedAt: null, activeRevisionId: currentRevisionId, materialization: {} }
		const sliceRecord = (id: string, title: string, blockedBy: string[] = []) => ({ id, changeId: '1', title, body: `body-${id}`, blockedBy,
			readyForAgent: true, sliceBranch: null, createdAt: '2026-01-01T00:00:00.000Z', closedAt: null, implementedAt: null, auditedAt: null, materialization: {} })
		const before = createRevisionSnapshot(change, [sliceRecord('2', ' literal title	'), sliceRecord('1', 'unchanged')])
		const after = createRevisionSnapshot(change, [sliceRecord('2', ' literal title	 changed', ['1']), sliceRecord('1', 'unchanged')])
		const revision = { id: change.activeRevisionId, changeId: change.id }
		const operationRecord = (id = '10000000-0000-4000-8000-000000000010', overrides: Partial<OperationRecord> = {}): OperationRecord => ({
			id, changeId: '1', revisionId: currentRevisionId,
			kind: 'sliceImplement', sliceIds: ['2'], expectedVersion: '1', sourceRef: null, destinationRef: null,
			expectedSource: 'source-sha', expectedBase: 'base-sha', desiredControl: 'running', status: 'pending',
			attemptCount: '0', metadata: {}, updatedAt: '2026-01-01T00:00:00.000Z', ...overrides,
		})
		const currentOperation = operationRecord()
		const proposal = createRevisionProposalBinding(revision, before, after, ['2'], ['1'], 'preserve')

		test('captures detached canonical snapshots and deterministic literal-preserving diff/token', () => {
			expect(before.contract.slices['2']?.title).toBe(' literal title	')
			const titleChange = JSON.parse(proposal.diff).find((operation: { path: string }) => operation.path === '/contract/slices/2/title')
			expect(titleChange.value).toBe(' literal title	 changed')
			expect(proposal.diff).toContain('/blockerGraph')
			expect(proposal.impact).toEqual({ directlyAffected: ['2'], crossAffected: ['1'], sliceIds: ['1', '2'] })
			expect(proposal.digest).toMatch(/^[0-9a-f]{64}$/)
			expect(createRevisionProposalBinding(revision, before, after, ['2'], ['1'], 'preserve')).toEqual(proposal)
			expect(Object.isFrozen(before)).toBe(true)
			expect(Object.isFrozen(before.contract.slices)).toBe(true)
		})

		test('rejects stale revision, changed diff, changed digest, or changed impact at admission', () => {
			const admit = (currentRevisionId: string, candidate = proposal, current = currentOperation, expected = currentOperation) => assertCurrentRevisionProposalBinding({
				currentRevisionId, revisionChangeId: '1', expectedDisposition: 'preserve', proposal: candidate, currentOperation: current, proposalOperation: expected,
				before, after, directlyAffected: ['2'], crossAffected: ['1'],
			})
			expect(() => admit('10000000-0000-4000-8000-000000000002')).toThrow(/stale.*revision/i)
			expect(() => admit(revision.id, { ...proposal, diff: `${proposal.diff} ` })).toThrow(/diff/i)
			expect(() => admit(revision.id, { ...proposal, digest: '0'.repeat(64) })).toThrow(/digest/i)
			expect(() => admit(revision.id, { ...proposal, existingWorkDisposition: 'replace' })).toThrow(/disposition/i)
			expect(() => admit(revision.id, { ...proposal, impact: { ...proposal.impact, sliceIds: ['2'] } })).toThrow(/impact/i)
			expect(() => admit(revision.id, proposal, { ...currentOperation, expectedSource: 'changed-source' })).toThrow(/operation source expectation/i)
			expect(admit(revision.id)).toEqual(proposal)
		})

		test('derives changed Slice impact even when the proposal omits the seed', () => {
			const derived = createRevisionProposalBinding(revision, before, after, [], [], 'preserve')
			expect(derived.impact).toEqual({ directlyAffected: ['2'], crossAffected: [], sliceIds: ['2'] })
		})

		test('binds existing-work disposition into the approval token', () => {
			const preserve = createRevisionProposalBinding(revision, before, after, ['2'], [], 'preserve')
			const replace = createRevisionProposalBinding(revision, before, after, ['2'], [], 'replace')
			expect(preserve.digest).not.toBe(replace.digest)
		})
		test('rejects graph-only nodes omitted from the contract before deriving impact', () => {
			const inconsistent = { ...before, blockerGraph: { ...before.blockerGraph, '3': [], '4': [] } }
			expect(() => createRevisionProposalBinding(revision, inconsistent, { ...inconsistent, blockerGraph: { ...inconsistent.blockerGraph, '3': ['4'] } }, ['1'], [], 'preserve')).toThrow(/correspond|contract|snapshot/)
		})

		test.each([
			{ name: 'unknown change field', snapshot: { ...before, contract: { ...before.contract, change: { ...before.contract.change, invented: true } } } },
			{ name: 'slice identity mismatch', snapshot: { ...before, contract: { ...before.contract, slices: { ...before.contract.slices, '2': { ...before.contract.slices['2'], id: '1' } } } } },
			{ name: 'blocker mismatch', snapshot: { ...before, blockerGraph: { ...before.blockerGraph, '2': ['1'] } } },
		])('rejects $name at the snapshot boundary', ({ snapshot }) => {
			expect(() => createRevisionProposalBinding(revision, snapshot, after, ['2'], [], 'preserve')).toThrow(/snapshot|correspond/)
		})

		test('rejects snapshots for a different Change than the revision and Operation', () => {
			const foreign = { ...before, contract: { ...before.contract, change: { ...before.contract.change, id: '9' } } }
			expect(() => createRevisionProposalBinding({ id: revision.id, changeId: '1' }, foreign, foreign, [], [], 'preserve')).toThrow(/Change identity/)
			expect(() => assertCurrentRevisionProposalBinding({ currentRevisionId: revision.id, revisionChangeId: '1', expectedDisposition: 'preserve',
				proposal, currentOperation, proposalOperation: currentOperation, before: foreign, after: foreign, directlyAffected: [], crossAffected: [] })).toThrow(/Change identity/)
		})

		test('does not mutate caller-owned Change or Slice snapshots', () => {
			const slices = [sliceRecord('2', 'x', ['1']), sliceRecord('1', 'y')]
			const original = JSON.stringify([change, slices])
			const snapshot = createRevisionSnapshot(change, slices)
			expect(JSON.stringify([change, slices])).toBe(original)
			expect(snapshot).not.toBe(slices)
			expect(() => { (snapshot.contract.slices['1']!.title as string) = 'mutated' }).toThrow()
			expect(slices[1]!.title).toBe('y')
		})
	})
}
