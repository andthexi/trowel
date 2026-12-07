import { expect, test } from 'vitest'

import { operationSchema, validateStoredRecord, type OperationRecord } from '../storages/models.ts'
import { selectActionableOperation, selectCurrentOperationHolds } from './operations.ts'

const timestamp = '2026-01-01T00:00:00.000Z'
const revisionId = '10000000-0000-4000-8000-000000000001'
const operationId = '10000000-0000-4000-8000-000000000002'

function fOperation(): OperationRecord {
	return {
		id: operationId,
		changeId: '1',
		revisionId,
		kind: 'sliceImplement',
		sliceIds: ['2'],
		expectedVersion: '1',
		sourceRef: null,
		destinationRef: null,
		expectedSource: null,
		expectedBase: null,
		desiredControl: 'running',
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: timestamp,
	}
}

test('selector holds malformed present authorization markers while preserving unrelated holds', () => {
	const validId = '10000000-0000-4000-8000-000000000099'
	const validDigest = 'a'.repeat(64)
	const malformedMarkers: unknown[] = [
		null,
		[],
		'pending',
		{},
		{ disposition: 'pending' },
		{
			checkpointId: validId,
			digest: validDigest,
			disposition: 'pending',
			displayedAt: 'invalid',
			priorUpdatedAt: timestamp,
			extra: 'unexpected',
		},
		{ checkpointId: validId, digest: validDigest, disposition: 'unknown' },
		{ checkpointId: validId, digest: validDigest, disposition: 'approved' },
		{
			checkpointId: '10000000-0000-4000-8000-000000000098',
			digest: validDigest,
			disposition: 'pending',
			displayedAt: timestamp,
			priorUpdatedAt: timestamp,
		},
	]
	for (const marker of malformedMarkers) {
		const candidate = { ...fOperation(), metadata: { approvalCheckpoint: marker } }
		expect(() => validateStoredRecord(operationSchema, candidate)).not.toThrow()
		const resourceHold = {
			id: '10000000-0000-4000-8000-000000000004',
			changeId: '1',
			operationId,
			executionId: null,
			kind: 'worktree',
			path: '/held',
			branch: null,
			ownerInvocationId: null,
			state: 'held' as const,
			inventory: [],
			metadata: {},
			updatedAt: timestamp,
		}
		const selection = selectActionableOperation({
			changeId: '1',
			activeRevisionId: revisionId,
			operations: [candidate],
			proposals: [],
			resources: [resourceHold],
			operationId,
			expectedRevisionId: revisionId,
			expectedOperation: candidate,
			sliceScope: { changeId: '1', revisionId, graph: [{ id: '2', blockedBy: [] }] },
		})
		expect(selection.operation).toBeNull()
		expect(selection.holds.map(({ reason }) => reason)).toEqual(['operation-approval', 'active-resource'])
	}
	const pending = {
		...fOperation(),
		metadata: {
			approvalCheckpoint: {
				checkpointId: operationId,
				digest: validDigest,
				disposition: 'pending',
				displayedAt: timestamp,
				priorUpdatedAt: timestamp,
			},
		},
	}
	expect(
		selectCurrentOperationHolds({
			changeId: '1',
			activeRevisionId: revisionId,
			operations: [pending],
			proposals: [],
			resources: [],
		}).map(({ reason }) => reason),
	).toContain('operation-approval')
	const rejected = {
		...fOperation(),
		metadata: {
			approvalCheckpoint: {
				checkpointId: operationId,
				digest: validDigest,
				disposition: 'rejected',
				decisionId: '10000000-0000-4000-8000-000000000097',
			},
		},
	}
	expect(
		selectCurrentOperationHolds({
			changeId: '1',
			activeRevisionId: revisionId,
			operations: [rejected],
			proposals: [],
			resources: [],
		}).map(({ reason }) => reason),
	).toContain('operation-approval')
	const approved = {
		...fOperation(),
		metadata: {
			approvalCheckpoint: {
				checkpointId: validId,
				digest: validDigest,
				disposition: 'approved',
				decisionId: '10000000-0000-4000-8000-000000000097',
			},
		},
	}
	expect(
		selectCurrentOperationHolds({
			changeId: '1',
			activeRevisionId: revisionId,
			operations: [approved],
			proposals: [],
			resources: [],
		}).map(({ reason }) => reason),
	).toContain('operation-approval')
	const selected = selectActionableOperation({
		changeId: '1',
		activeRevisionId: revisionId,
		operations: [approved],
		proposals: [],
		resources: [],
		operationId,
		expectedRevisionId: revisionId,
		expectedOperation: approved,
		sliceScope: { changeId: '1', revisionId, graph: [{ id: '2', blockedBy: [] }] },
	})
	expect(selected.operation).toBeNull()
	expect(selected.holds.map(({ reason }) => reason)).toContain('operation-approval')
})
