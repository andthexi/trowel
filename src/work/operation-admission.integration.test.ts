import { randomUUID } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, describe, expect, test } from 'vitest'

import { decisionSchema, gateSchema, operationSchema, receiptSchema, resourceSchema } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { operationControlFixture, operationControlTest } from '../test-utils/operation-control-test.ts'
import { exec } from '../utils/shell.ts'
import { runCandidateGates } from './gates.ts'
import { approveOperationCheckpoint, createOperationCheckpoint, selectStoredActionableOperation } from './operations.ts'

describe('operation approval admission freshness', () => {
	for (const state of ['invalid-state', 'missing'])
		operationControlTest(
			`Gate admission preserves malformed ${state} claim refusal before command launch`,
			{ gate: false },
			async (fixture) => {
				const marker = path.join(fixture.root, 'forbidden-gate-effect')
				const configPath = path.join(fixture.root, '.trowel', 'config.json')
				const config = JSON.parse(await readFile(configPath, 'utf8'))
				config.work.gate = [`printf forbidden > '${marker}'`]
				await writeFile(configPath, JSON.stringify(config))
				const persisted = JSON.parse(await readFile(fixture.filePath, 'utf8'))
				const resource = {
					...persisted.trowelResource[fixture.resourceId],
					id: randomUUID(),
					kind: 'verification-gate',
				}
				persisted.trowelResource[resource.id] = resource
				resource.state = state
				if (state === 'missing') delete resource.state
				await writeFile(fixture.filePath, JSON.stringify(persisted))
				const before = await readFile(fixture.filePath)
				await expect(runCandidateGates({ ...fixture.gateContext, store: fixture.store })).rejects.toMatchObject(
					{
						code: 'invalid-record',
					},
				)
				expect(await readFile(fixture.filePath)).toEqual(before)
				await expect(readFile(marker)).rejects.toMatchObject({ code: 'ENOENT' })
			},
		)
	operationControlTest(
		'refuses a live owning-policy change after display without writing an approval',
		{ gate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			expect(displayed.checkpoint.approvable).toBe(true)
			const configPath = path.join(fixture.root, '.trowel', 'config.json')
			const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
			config.work.gate = ['exit 9']
			await writeFile(configPath, JSON.stringify(config))
			const storeBytes = await readFile(fixture.filePath)

			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/policy|current gate|verification/i)

			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'refuses tracked workspace source drift after display without writing an approval',
		{ gate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			await writeFile(path.join(fixture.gateContext.workspace, 'README.md'), 'changed source after display\n')
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/source|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(
				(await fixture.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'operation-checkpoint-approved',
				),
			).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'refuses a staged source/index change after display without writing an approval',
		{ gate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			await writeFile(
				path.join(fixture.gateContext.workspace, 'README.md'),
				'staged source change after display\n',
			)
			await exec('git', ['-C', fixture.gateContext.workspace, 'add', 'README.md'])
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/source|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'refuses changed actual copied-input bytes after display without writing an approval',
		{ gate: true, copiedInput: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			await writeFile(
				path.join(fixture.gateContext.workspace, 'verification-input.txt'),
				'changed copied input\n',
			)
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/input|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
		},
	)

	operationControlTest(
		'refuses physical producer transport byte drift after display without writing an approval',
		{ gate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			const resource = await fixture.store.read(resourceSchema, fixture.resourceId)
			const transport = resource?.metadata.transport
			expect(transport).toEqual(expect.objectContaining({ path: expect.any(String) }))
			await writeFile((transport as { path: string }).path, '{"tampered":true}')
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/transport|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(
				(await fixture.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'operation-checkpoint-approved',
				),
			).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'refuses a project config switch to a different JSON store after display',
		{ gate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			const configPath = path.join(fixture.root, '.trowel', 'config.json')
			const config = JSON.parse(await readFile(configPath, 'utf8')) as {
				storage: { path: string }
				work: { gate: string[] }
			}
			config.storage.path = path.join(fixture.storageRoot, 'other-workflow.json')
			await writeFile(configPath, JSON.stringify(config))
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/store|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(
				(await fixture.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'operation-checkpoint-approved',
				),
			).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'refuses policy drift before display rather than presenting a stale approvable checkpoint',
		{ gate: true },
		async (fixture) => {
			const configPath = path.join(fixture.root, '.trowel', 'config.json')
			const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
			config.work.gate = ['exit 9']
			await writeFile(configPath, JSON.stringify(config))
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				createOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					candidateId: fixture.candidate.id,
					gateContext: fixture.gateContext,
				}),
			).rejects.toThrow(/policy|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(receiptSchema)).not.toContainEqual(
				expect.objectContaining({ kind: 'operation-checkpoint' }),
			)
		},
	)

	describe('genuinely empty Gate approval prerequisites', () => {
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		afterEach(async () => {
			await phases?.return()
		})
		const owned = operationControlFixture('empty Gate approval', { gate: true, emptyGate: true })
		async function* exercise() {
			const fixture = owned.get()
			const gate = (await fixture.store.list(gateSchema)).find((row) => row.id === fixture.gateContext.gateId)
			expect(gate).toMatchObject({ status: 'empty', policy: [], commands: [] })
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			expect(displayed.checkpoint.approvable).toBe(true)
			await fixture.store.close()
			const reopened = await WorkflowStore.open({
				filePath: fixture.filePath,
				projectRoot: fixture.root,
				projectId: 'operation-admission-test',
			})
			try {
				yield 'actual empty Gate checkpoint and reopen'
				const approved = await approveOperationCheckpoint({
					store: reopened,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				})
				expect(approved.metadata.approvalCheckpoint).toMatchObject({
					checkpointId: displayed.checkpoint.id,
					disposition: 'approved',
				})
				expect(await reopened.readHistory(decisionSchema)).toEqual([
					expect.objectContaining({
						kind: 'operation-approved',
						checkpointId: displayed.checkpoint.id,
						digest: displayed.checkpoint.digest,
						disposition: 'approved',
					}),
				])
				expect((await reopened.list(gateSchema)).find((row) => row.id === gate?.id)).toMatchObject({
					status: 'empty',
					policy: [],
					commands: [],
				})
				const currentOperation = await reopened.read(operationSchema, fixture.operation.id)
				expect(currentOperation).toEqual(approved)
				yield 'exact empty Gate human approval'
				const selected = await selectStoredActionableOperation({
					store: reopened,
					changeId: '1',
					activeRevisionId: fixture.operation.revisionId,
					operationId: fixture.operation.id,
					expectedRevisionId: fixture.operation.revisionId,
					expectedOperation: currentOperation!,
					sliceScope: {
						changeId: '1',
						revisionId: fixture.operation.revisionId,
						graph: [{ id: '2', blockedBy: [] }],
					},
					gateContext: fixture.gateContext,
				})
				expect(selected.operation).toEqual(approved)
				expect(selected.holds).toEqual([])
			} finally {
				await reopened.close()
			}
		}

		for (let phase = 0; phase < 2; phase++)
			beforeEach(() =>
				owned.run(async () => {
					const started = performance.now(),
						result = await phases.next()
					expect(result.done).toBe(false)
					expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
						5000,
					)
				}),
			)

		test('genuinely empty owner Gate remains empty, approvable, approvable once and backed after reopen', () =>
			owned.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	})

	operationControlTest(
		'empty Gate policy changing to nonempty after display refuses approval',
		{ gate: true, emptyGate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			const configPath = path.join(fixture.root, '.trowel', 'config.json')
			const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
			config.work.gate = [':']
			await writeFile(configPath, JSON.stringify(config))
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/policy|current gate|verification/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(
				(await fixture.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'operation-checkpoint-approved',
				),
			).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'rechecks owner policy after the final approval Gate read and writes no Decision or approval receipt',
		{ gate: true },
		async (fixture) => {
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: fixture.gateContext,
			})
			const originalRead = fixture.store.read.bind(fixture.store)
			let drifted = false
			fixture.store.read = (async (schema, id) => {
				const row = await originalRead(schema, id)
				if (schema === gateSchema && id === fixture.gateContext.gateId && !drifted) {
					drifted = true
					const configPath = path.join(fixture.root, '.trowel', 'config.json')
					const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
					config.work.gate = ['exit 9']
					await writeFile(configPath, JSON.stringify(config))
				}
				return row
			}) as typeof fixture.store.read
			const storeBytes = await readFile(fixture.filePath)
			try {
				await expect(
					approveOperationCheckpoint({
						store: fixture.store,
						changeId: '1',
						operationId: fixture.operation.id,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					}),
				).rejects.toThrow(/policy|current gate|verification/i)
			} finally {
				fixture.store.read = originalRead
			}
			expect(drifted).toBe(true)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
			expect(
				(await fixture.store.readHistory(receiptSchema)).filter(
					(row) => row.kind === 'operation-checkpoint-approved',
				),
			).toEqual([])
			expect(await fixture.store.read(operationSchema, fixture.operation.id)).toMatchObject({
				metadata: { approvalCheckpoint: { checkpointId: displayed.checkpoint.id, disposition: 'pending' } },
			})
		},
	)

	operationControlTest(
		'project, workspace and Candidate are immutable host inputs for display admission',
		{ gate: true },
		async (fixture) => {
			for (const gateContext of [
				{ ...fixture.gateContext, projectRoot: fixture.storageRoot },
				{ ...fixture.gateContext, workspace: fixture.root },
				{ ...fixture.gateContext, candidateId: randomUUID() },
			]) {
				const storeBytes = await readFile(fixture.filePath)
				await expect(
					createOperationCheckpoint({
						store: fixture.store,
						changeId: '1',
						operationId: fixture.operation.id,
						candidateId: fixture.candidate.id,
						gateContext,
					}),
				).rejects.toThrow()
				expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			}
		},
	)

	operationControlTest(
		'displays absent selected-phase Gate as nonapprovable and refuses its approval',
		{ gate: true },
		async (fixture) => {
			const wrongPhase = { ...fixture.gateContext, step: 'repair' as const, gateId: randomUUID() }
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: wrongPhase,
			})
			expect(displayed.checkpoint.approvable).toBe(false)
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow(/verification evidence/i)
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
		},
	)

	operationControlTest(
		'phase and Attempt are immutable host inputs for physical Gate admission',
		{ gate: true },
		async (fixture) => {
			const wrongAttempt = { ...fixture.gateContext, attemptId: randomUUID() }
			await expect(
				createOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					candidateId: fixture.candidate.id,
					gateContext: wrongAttempt,
				}),
			).rejects.toThrow()
			const wrongPhase = { ...fixture.gateContext, step: 'repair' as const }
			const displayed = await createOperationCheckpoint({
				store: fixture.store,
				changeId: '1',
				operationId: fixture.operation.id,
				candidateId: fixture.candidate.id,
				gateContext: wrongPhase,
			})
			expect(displayed.checkpoint.approvable).toBe(false)
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				approveOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					checkpointId: displayed.checkpoint.id,
					decidedBy: 'human',
				}),
			).rejects.toThrow()
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
		},
	)

	operationControlTest(
		'host-selected Gate id must match the exact physical current phase Gate',
		{ gate: true },
		async (fixture) => {
			const selectedGate = { ...fixture.gateContext, gateId: randomUUID() }
			const storeBytes = await readFile(fixture.filePath)
			await expect(
				createOperationCheckpoint({
					store: fixture.store,
					changeId: '1',
					operationId: fixture.operation.id,
					candidateId: fixture.candidate.id,
					gateContext: selectedGate,
				}),
			).rejects.toThrow()
			expect(await readFile(fixture.filePath)).toEqual(storeBytes)
			expect(await fixture.store.readHistory(decisionSchema)).toEqual([])
		},
	)

	for (const stalePolicy of [false, true])
		describe(stalePolicy ? 'stale policy-approved selection' : 'fresh native selection', () => {
			const native = operationControlFixture('native Gate proof', { gate: true })
			let displayed: Awaited<ReturnType<typeof createOperationCheckpoint>>
			let approved: Awaited<ReturnType<typeof approveOperationCheckpoint>>
			beforeEach(async () =>
				native.run(async (fixture) => {
					const started = performance.now()
					displayed = await createOperationCheckpoint({
						store: fixture.store,
						changeId: '1',
						operationId: fixture.operation.id,
						candidateId: fixture.candidate.id,
						gateContext: fixture.gateContext,
					})
					expect(
						performance.now() - started,
						'Native checkpoint display exceeded original 5000ms',
					).toBeLessThanOrEqual(5_000)
				}),
			)
			beforeEach(async () =>
				native.run(async (fixture) => {
					const started = performance.now()
					approved = await approveOperationCheckpoint({
						store: fixture.store,
						changeId: '1',
						operationId: fixture.operation.id,
						checkpointId: displayed.checkpoint.id,
						decidedBy: 'human',
					})
					expect(
						performance.now() - started,
						'Native checkpoint approval exceeded original 5000ms',
					).toBeLessThanOrEqual(5_000)
				}),
			)
			if (!stalePolicy)
				test('freshly approved checkpoint selects only with current native Gate proof', () =>
					native.run(async (fixture) => {
						const operation = await fixture.store.read(operationSchema, fixture.operation.id)
						const before = await readFile(fixture.filePath)
						const selected = await selectStoredActionableOperation({
							store: fixture.store,
							changeId: '1',
							activeRevisionId: fixture.operation.revisionId,
							operationId: fixture.operation.id,
							expectedRevisionId: fixture.operation.revisionId,
							expectedOperation: operation!,
							sliceScope: {
								changeId: '1',
								revisionId: fixture.operation.revisionId,
								graph: [{ id: '2', blockedBy: [] }],
							},
							gateContext: fixture.gateContext,
						})
						expect(selected.operation).toEqual(operation)
						expect(selected.holds).toEqual([])
						expect(await readFile(fixture.filePath)).toEqual(before)
					}))
			else
				test('holds a no-longer-current policy-approved Operation at the fresh selection boundary', () =>
					native.run(async (fixture) => {
						const configPath = path.join(fixture.root, '.trowel', 'config.json')
						const config = JSON.parse(await readFile(configPath, 'utf8')) as { work: { gate: string[] } }
						config.work.gate = ['exit 9']
						await writeFile(configPath, JSON.stringify(config))
						const before = await readFile(fixture.filePath)
						const selected = await selectStoredActionableOperation({
							store: fixture.store,
							changeId: '1',
							activeRevisionId: fixture.operation.revisionId,
							operationId: fixture.operation.id,
							expectedRevisionId: fixture.operation.revisionId,
							expectedOperation: approved,
							sliceScope: {
								changeId: '1',
								revisionId: fixture.operation.revisionId,
								graph: [{ id: '2', blockedBy: [] }],
							},
							gateContext: fixture.gateContext,
						})
						expect(selected.operation).toBeNull()
						expect(selected.holds).toContainEqual(expect.objectContaining({ reason: 'operation-approval' }))
						expect(await readFile(fixture.filePath)).toEqual(before)
					}))
		})
})
