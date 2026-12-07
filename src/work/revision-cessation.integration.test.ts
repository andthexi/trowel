import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'

import { expect } from 'vitest'

import {
	candidateSchema,
	changeSchema,
	executionSchema,
	operationSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
} from '../storages/models.ts'
import { operationControlTest } from '../test-utils/operation-control-test.ts'
import { exec } from '../utils/shell.ts'
import { confirmWriterStopped, readWriterClaim } from './ownership.ts'
import {
	activateRevisionProposal,
	admitRevisionProposal,
	approveRevisionProposal,
	createRevisionSnapshot,
	requestRevisionStop,
} from './revisions.ts'

for (const mode of ['completed', 'confirmed'])
	operationControlTest(
		`${mode} producer and Gate cessation permit scope activation without rewriting historical work`,
		{ committedSource: true },
		async (f) => {
			await exec('git', ['-C', f.root, 'merge', '--ff-only', 'audit-operation'])
			const integratedHead = (await exec('git', ['-C', f.root, 'rev-parse', 'refs/heads/main'])).stdout.trim()
			expect(integratedHead).toBe(f.candidate.sourceSha)
			expect(integratedHead).not.toBe(f.operation.expectedSource)
			const integration = {
				id: randomUUID(),
				changeId: '1',
				operationId: f.operation.id,
				kind: 'fixture-git-integration-observed',
				sourceId: f.candidate.sourceSha,
				baseId: f.operation.expectedBase,
				payload: {
					sourceRef: f.operation.sourceRef,
					destinationRef: 'refs/heads/main',
					landedSha: integratedHead,
				},
				createdAt: new Date().toISOString(),
			}
			await f.store.insertImmutable(receiptSchema, integration)
			const change = (await f.store.read(changeSchema, '1'))!
			const slices = await f.store.list(sliceSchema)
			const oldCandidates = await f.store.list(candidateSchema)
			const oldExecutions = await f.store.readHistory(executionSchema)
			let oldResources = await f.store.list(resourceSchema)
			const oldRevision = await f.store.read(revisionSchema, change.activeRevisionId!)
			expect(oldResources.every((resource) => resource.state === 'released')).toBe(true)
			if (mode === 'confirmed') {
				const resource = oldResources.find((row) => row.id === f.resourceId)!
				const claim = readWriterClaim(resource)!
				const id = randomUUID()
				await f.store.appendReceiptAndTransition(
					resourceSchema,
					resource.id,
					resource,
					{
						id,
						changeId: '1',
						operationId: f.operation.id,
						kind: 'execution-writer-unknown',
						sourceId: f.operation.expectedSource,
						baseId: f.operation.expectedBase,
						createdAt: new Date().toISOString(),
						payload: {
							resourceId: resource.id,
							executionId: claim.executionId,
							invocationId: claim.invocationId,
							revisionId: claim.revisionId,
							attemptId: claim.attemptId,
							workspacePath: resource.path,
							destinationKey: claim.destinationKey,
							previousClaim: claim,
							transport: resource.metadata.transport,
						},
					},
					(current) => ({
						...current,
						state: 'held' as const,
						metadata: { ...current.metadata, claim: { ...claim, phase: 'unknown', checkpointId: id } },
					}),
				)
				await confirmWriterStopped({
					store: f.store,
					resourceId: resource.id,
					executionId: claim.executionId!,
					checkpointId: id,
					confirmedBy: 'human',
					evidence: 'The owned fixture child has physically exited and closed its captured streams.',
				})
				oldResources = await f.store.list(resourceSchema)
			}
			const admission = await admitRevisionProposal({
				store: f.store,
				changeId: '1',
				expectedRevisionId: change.activeRevisionId!,
				requestId: randomUUID(),
				after: createRevisionSnapshot(
					change,
					slices.map((slice) => ({ ...slice, body: 'Approved changed contract' })),
				),
				directlyAffected: ['2'],
				crossAffected: [],
				existingWorkDisposition: 'reuse',
			})
			const approval = await approveRevisionProposal({
				store: f.store,
				changeId: '1',
				proposalId: admission.proposal.id,
				expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest,
				existingWorkDisposition: 'reuse',
				decisionId: randomUUID(),
				decidedBy: 'human',
			})
			await requestRevisionStop({
				store: f.store,
				changeId: '1',
				proposalId: admission.proposal.id,
				expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				requestId: randomUUID(),
			})
			const args = {
				store: f.store,
				changeId: '1',
				proposalId: admission.proposal.id,
				expectedRevisionId: change.activeRevisionId!,
				digest: admission.proposal.digest,
				decisionId: approval.decision.id,
				activationRequestId: randomUUID(),
				newRevisionId: randomUUID(),
			}
			const history = f.store.readHistory.bind(f.store)
			const before = await readFile(f.filePath)
			for (const kind of ['execution-resource-stopped', 'verification-gate-terminal']) {
				f.store.readHistory = (async (schema) => {
					const rows = await history(schema)
					return schema === receiptSchema
						? rows.filter((row) => (row as { kind?: string }).kind !== kind)
						: rows
				}) as typeof f.store.readHistory
				try {
					await expect(activateRevisionProposal(args)).rejects.toThrow()
				} finally {
					f.store.readHistory = history
				}
				expect(await readFile(f.filePath)).toEqual(before)
			}
			const activated = await activateRevisionProposal(args)
			expect(activated.revision.parentRevisionId).toBe(change.activeRevisionId)
			expect(await f.store.list(candidateSchema)).toEqual(oldCandidates)
			expect(await f.store.readHistory(executionSchema)).toEqual(oldExecutions)
			expect(await f.store.list(resourceSchema)).toEqual(oldResources)
			expect(await f.store.read(revisionSchema, change.activeRevisionId!)).toEqual(oldRevision)
			expect((await exec('git', ['-C', f.root, 'rev-parse', 'refs/heads/main'])).stdout.trim()).toBe(
				integratedHead,
			)
			expect(await f.store.read(receiptSchema, integration.id)).toEqual(integration)
			expect((await exec('git', ['-C', f.root, 'show', 'refs/heads/main:README.md'])).stdout).toBe(
				'actual committed Slice work\n',
			)
			expect((await f.store.read(operationSchema, f.operation.id))?.attemptCount).toBe('1')
			expect((await f.store.read(operationSchema, f.operation.id))?.desiredControl).toBe('stopping')
			const bytes = await readFile(f.filePath)
			expect((await activateRevisionProposal(args)).replayed).toBe(true)
			expect(await readFile(f.filePath)).toEqual(bytes)
			const read = f.store.read.bind(f.store)
			f.store.readHistory = (async (schema) => {
				const rows = await history(schema)
				return schema === receiptSchema
					? rows.map((row) =>
							(row as { id: string }).id === activated.receipt.id
								? {
										...activated.receipt,
										payload: {
											...activated.receipt.payload,
											cessation: {
												stopRequestId: (
													activated.receipt.payload.cessation as { stopRequestId: string }
												).stopRequestId,
												resources: [],
											},
										},
									}
								: row,
						)
					: rows
			}) as typeof f.store.readHistory
			f.store.read = (async (schema, id) => {
				const row = await read(schema, id)
				return schema === receiptSchema && id === activated.receipt.id
					? {
							...activated.receipt,
							payload: {
								...activated.receipt.payload,
								cessation: {
									stopRequestId: (activated.receipt.payload.cessation as { stopRequestId: string })
										.stopRequestId,
									resources: [],
								},
							},
						}
					: row
			}) as typeof f.store.read
			try {
				await expect(activateRevisionProposal(args)).rejects.toThrow(/cessation|authenticated/)
			} finally {
				f.store.read = read
				f.store.readHistory = history
			}
			expect(await readFile(f.filePath)).toEqual(bytes)
			expect(await f.store.readHistory(receiptSchema)).toContainEqual(
				expect.objectContaining({ kind: 'revision-activated' }),
			)
		},
	)
