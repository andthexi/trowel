import type { Command } from 'commander'

import {
	attemptSchema,
	changeSchema,
	decisionSchema,
	executionSchema,
	operationSchema,
	proposalSchema,
	receiptSchema,
	resourceSchema,
	revisionSchema,
	sliceSchema,
	validateStoredRecord,
} from '../../storages/models.ts'
import { gatePhases } from '../../work/gate-phase.ts'
import {
	approveOperationCheckpoint,
	createOperationCheckpoint,
	grantOperationAllowance,
	rejectOperationCheckpoint,
	selectCurrentOperationHolds,
} from '../../work/operations.ts'
import { confirmWriterStopped } from '../../work/ownership.ts'
import { withWorkflowRepo } from '../runtime.ts'

export function registerOperationCommands(program: Command): void {
	const operation = program
		.command('operation')
		.description('Inspect durable Operation state and record exact human controls')
	operation
		.command('list')
		.description('List durable Operations from the configured Repo, optionally scoped to one Change')
		.argument('[change-id]', 'Exact positive decimal Change id; omit to list all project Operations')
		.option('--json', 'Emit a machine-readable list')
		.addHelpText(
			'after',
			'\nPrerequisite: initialized project config and existing Repo. Effects: read-only. Example: trowel operation list 12 --json; recover missing config with trowel init. Output contains identity/status metadata, not prompts or captured output.',
		)
		.action(async (changeId: string | undefined, options: { json?: boolean }) =>
			withWorkflowRepo('operation list', async ({ store }) => {
				const changes = (await store.readProjectView()).changes
				const selected = changeId ? changes.filter((row) => row.id === changeId) : changes
				if (changeId && selected.length !== 1) throw new Error(`Change '${changeId}' not found.`)
				const actual = (
					await Promise.all(
						selected.map(async (change) => (await store.readChangeView(change.id))?.operations ?? []),
					)
				).flat()
				const rows = actual.map((row) => ({
					id: row.id,
					changeId: row.changeId,
					revisionId: row.revisionId,
					kind: row.kind,
					sliceIds: row.sliceIds,
					status: row.status,
					desiredControl: row.desiredControl,
					attemptCount: row.attemptCount,
					updatedAt: row.updatedAt,
				}))
				if (options.json) process.stdout.write(`${JSON.stringify(rows, null, 2)}\n`)
				else
					for (const row of rows)
						process.stdout.write(
							`${row.id}  Change ${row.changeId}  ${row.kind}  ${row.status}/${row.desiredControl}\n`,
						)
			}),
		)
	operation
		.command('show')
		.description(
			'Read the current Operation, holds, Resources/workspaces, verification evidence, receipts and output metadata',
		)
		.argument('<operation-id>', 'Exact canonical Operation UUID')
		.option(
			'--json',
			'Emit a clean machine-readable projection without prompt, environment or captured output bodies',
		)
		.option('--include-output', 'Include stored stdout/stderr chunks; may expose command output')
		.addHelpText(
			'after',
			'Prerequisite: initialized project with valid Repo configuration and exact Operation identity. Effects: read-only projection; no lock or lifecycle advance. Captured prompt/context/private environment and output bodies are omitted. Use --include-output only after confirming command output is safe to reveal; no checkout or Repo write occurs.',
		)
		.action(async (operationId: string, options: { json?: boolean; includeOutput?: boolean }) =>
			withWorkflowRepo('operation show', async ({ store }) => {
				const view = await store.readOperationView(operationId)
				if (!view) throw new Error(`Operation '${operationId}' not found.`)
				const [change, proposals, resources, receipts, decisions, revisions, slices] = await Promise.all([
					store.read(changeSchema, view.operation.changeId),
					store.list(proposalSchema),
					store.readResourceStates(['reserved', 'active', 'held', 'released']),
					store.readHistory(receiptSchema),
					store.readHistory(decisionSchema),
					store.list(revisionSchema),
					store.list(sliceSchema),
				])
				const currentRevision = change
					? (revisions.find((row) => row.id === change.activeRevisionId && row.changeId === change.id) ??
						null)
					: null
				const holds = selectCurrentOperationHolds({
					changeId: view.operation.changeId,
					activeRevisionId: change?.activeRevisionId ?? null,
					operations: [view.operation],
					proposals,
					resources: resources.filter((row) => row.changeId === view.operation.changeId),
					authorizationEvidence: { receipts, decisions, revisions, proposals },
					...(change
						? {
								revisionContext: {
									change,
									currentRevision,
									currentSlices: slices.filter((row) => row.changeId === change.id),
									revisions,
								},
							}
						: {}),
					...(change && currentRevision
						? {
								sliceScope: {
									changeId: change.id,
									revisionId: currentRevision.id,
									graph: Object.entries(currentRevision.blockerGraph).map(([id, blockedBy]) => ({
										id,
										blockedBy: blockedBy as string[],
									})),
								},
							}
						: {}),
				})
				const projection = {
					operation: {
						id: view.operation.id,
						changeId: view.operation.changeId,
						revisionId: view.operation.revisionId,
						kind: view.operation.kind,
						sliceIds: view.operation.sliceIds,
						expectedVersion: view.operation.expectedVersion,
						sourceRef: view.operation.sourceRef,
						destinationRef: view.operation.destinationRef,
						expectedSource: view.operation.expectedSource,
						expectedBase: view.operation.expectedBase,
						desiredControl: view.operation.desiredControl,
						status: view.operation.status,
						attemptCount: view.operation.attemptCount,
						updatedAt: view.operation.updatedAt,
					},
					resources: view.resources.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						operationId: row.operationId,
						executionId: row.executionId,
						kind: row.kind,
						path: row.path,
						branch: row.branch,
						ownerInvocationId: row.ownerInvocationId,
						state: row.state,
						updatedAt: row.updatedAt,
						claim: safeClaim(row.metadata.claim),
					})),
					executions: view.executions.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						operationId: row.operationId,
						revisionId: row.revisionId,
						attempt: row.attempt,
						harness: { name: row.harness.name },
						startedAt: row.startedAt,
						stoppedAt: row.stoppedAt,
						outcome: row.outcome,
						gateId: row.metadata.gateId ?? null,
						candidateId: row.metadata.candidateId ?? null,
						resourceId: row.metadata.resourceId ?? null,
						attemptId: row.metadata.attemptId ?? null,
					})),
					attempts: view.attempts.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						operationId: row.operationId,
						ordinal: row.ordinal,
						budget: row.budget,
						consumedAt: row.consumedAt,
						recoveryEpisodeId: row.recoveryEpisodeId,
						reworkEpisodeId: row.reworkEpisodeId,
						grantId: row.grantId,
					})),
					failureEpisodes: view.failureEpisodes.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						operationId: row.operationId,
						kind: row.kind,
						used: row.used,
						limit: row.limit,
						open: row.open,
						createdAt: row.createdAt,
						closedAt: row.closedAt,
					})),
					grants: view.grants.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						operationId: row.operationId,
						episodeId: row.episodeId,
						kind: row.kind,
						count: row.count,
						grantedBy: row.grantedBy,
						createdAt: row.createdAt,
					})),
					candidates: view.candidates.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						operationId: row.operationId,
						revisionId: row.revisionId,
						sourceSha: row.sourceSha,
						baseSha: row.baseSha,
						treeSha: row.treeSha,
						assembledTreeSha: row.assembledTreeSha,
						createdAt: row.createdAt,
						evidenceRefs: row.evidenceRefs,
					})),
					gates: view.gates.map((row) => ({
						id: row.id,
						changeId: row.changeId,
						candidateId: row.candidateId,
						step: row.step,
						policyCount: row.policy.length,
						status: row.status,
						baseSha: row.baseSha,
						inputKey: row.inputKey,
						createdAt: row.createdAt,
					})),
					assessments: view.assessments.map((row) => ({
						id: row.id,
						role: row.role,
						sourceKey: row.sourceKey,
						createdAt: row.createdAt,
					})),
					receipts: view.receipts.map((row) => ({
						id: row.id,
						kind: row.kind,
						changeId: row.changeId,
						operationId: row.operationId,
						sourceId: row.sourceId,
						baseId: row.baseId,
						createdAt: row.createdAt,
						identities: receiptIdentities(row.payload),
					})),
					holds,
					...(options.includeOutput
						? { output: view.output }
						: {
								outputChunks: view.output.length,
								outputNote:
									'Captured output bodies omitted. Use --include-output only when command output is safe to display.',
							}),
				}
				if (options.json) process.stdout.write(`${JSON.stringify(projection, null, 2)}\n`)
				else {
					process.stdout.write(
						`Operation ${view.operation.id} (Change ${view.operation.changeId}): ${view.operation.kind} ${view.operation.status}/${view.operation.desiredControl}\n`,
					)
					for (const resource of projection.resources)
						process.stdout.write(
							`Resource ${resource.id}: ${resource.kind} ${resource.state} workspace=${resource.path}\n`,
						)
					for (const hold of holds)
						process.stdout.write(
							`Held ${hold.operationId}${hold.resourceId ? ` resource ${hold.resourceId}` : ''}: ${hold.detail}\n`,
						)
					for (const gate of projection.gates)
						process.stdout.write(`Gate ${gate.id} (${gate.step}): ${gate.status}\n`)
					for (const receipt of projection.receipts)
						process.stdout.write(
							`Receipt ${receipt.id}: ${receipt.kind}${Object.keys(receipt.identities).length ? ` ${JSON.stringify(receipt.identities)}` : ''}\n`,
						)
					process.stdout.write(
						`Stored output chunks: ${view.output.length}; bodies ${options.includeOutput ? 'included by request' : 'omitted'}\n`,
					)
					if (options.includeOutput)
						for (const chunk of view.output)
							process.stdout.write(`Output ${chunk.stream}[${chunk.sequence}]: ${chunk.payload}\n`)
				}
			}),
		)

	const checkpoint = operation
		.command('checkpoint')
		.description('Display an exact current verification checkpoint for human decision')
	checkpoint.argument('<change-id>').argument('<operation-id>').argument('<candidate-id>')
	checkpoint.requiredOption('--attempt <id>', 'Exact persisted Attempt id selected by the host')
	checkpoint.requiredOption('--step <phase>', 'Exact Gate phase literal')
	checkpoint.requiredOption('--gate <id>', 'Exact current Gate id selected by the host')
	checkpoint.addHelpText(
		'after',
		'\nPrerequisite: existing Operation and latest admitted Candidate with authentic producer Attempt/Gate evidence and unchanged current bindings. Effects: records a durable display checkpoint; does not approve or dispatch. No fabricated Gate context is accepted. Read the exact IDs from operation show --json. Example: trowel operation checkpoint 12 <operation-id> <candidate-id> --attempt <attempt-id> --step implement --gate <gate-id>',
	)
	checkpoint.action(
		async (
			changeId: string,
			operationId: string,
			candidateId: string,
			options: { attempt: string; step: string; gate: string },
		) =>
			withWorkflowRepo('operation checkpoint', async ({ projectRoot, store }) => {
				const change = await store.read(changeSchema, changeId)
				if (!change || change.closedAt !== null) throw new Error('Checkpoint Change is missing or closed.')
				const view = await store.readOperationView(operationId)
				if (!view || view.operation.changeId !== changeId)
					throw new Error(`Operation '${operationId}' is missing or foreign.`)
				const candidate = view.candidates.find((row) => row.id === candidateId)
				if (!candidate)
					throw new Error(
						`Candidate '${candidateId}' is missing or foreign; inspect trowel operation show ${operationId} --json for exact current evidence.`,
					)
				const receipts = await store.readHistory(receiptSchema)
				const admission = receipts.filter(
					(row) =>
						row.kind === 'candidate-admitted' &&
						row.changeId === changeId &&
						row.operationId === operationId &&
						row.payload.candidateId === candidateId,
				)
				if (
					admission.length !== 1 ||
					typeof admission[0]!.payload.resourceId !== 'string' ||
					typeof admission[0]!.payload.executionId !== 'string'
				)
					throw new Error('Candidate admission is missing or ambiguous; inspect exact Repo receipts.')
				const [resources, executions, attempts, gates] = await Promise.all([
					store.readOperationRecords(resourceSchema, operationId),
					store.readOperationRecords(executionSchema, operationId),
					store.readOperationRecords(attemptSchema, operationId),
					store.readCandidateGates(candidateId),
				])
				const execution = executions.find((row) => row.id === admission[0]!.payload.executionId)
				const resource = resources.find((row) => row.id === admission[0]!.payload.resourceId)
				const attempt = attempts.find(
					(row) => row.id === options.attempt && row.changeId === changeId && row.operationId === operationId,
				)
				const matching = gates.filter(
					(row) =>
						row.id === options.gate &&
						row.candidateId === candidateId &&
						row.changeId === changeId &&
						row.step === options.step,
				)
				const gate = matching[0]
				if (
					matching.length !== 1 ||
					!execution ||
					!resource ||
					!attempt ||
					!gate ||
					!gatePhases.includes(gate.step as never) ||
					execution.metadata.candidateId !== candidateId ||
					execution.metadata.attemptId !== attempt.id ||
					execution.metadata.resourceId !== resource.id
				)
					throw new Error(
						'Supplied Gate context is not the exact persisted Candidate/producer/Attempt/Gate binding; inspect operation show --json and use exact current IDs.',
					)
				const latest = view.candidates.reduce(
					(current, row) => (!current || row.createdAt > current.createdAt ? row : current),
					null as typeof candidate | null,
				)
				if (latest?.id !== candidate.id)
					throw new Error(
						'Candidate is not the unique latest Operation Candidate; inspect operation show --json.',
					)
				const displayed = await createOperationCheckpoint({
					store,
					changeId,
					operationId,
					candidateId,
					gateContext: {
						changeId,
						projectRoot,
						workspace: resource.path,
						attemptId: attempt.id,
						step: gate.step as (typeof gatePhases)[number],
						gateId: gate.id,
						candidateId,
					},
				})
				process.stdout.write(
					`Checkpoint ${displayed.checkpoint.id}: ${displayed.checkpoint.approvable ? 'ready for human decision' : 'held; inspect current Gate evidence'}; digest ${displayed.checkpoint.digest}\n`,
				)
				process.stdout.write(
					`Next: trowel operation approve ${changeId} ${operationId} ${displayed.checkpoint.id} --by <operator>\n`,
				)
			}),
	)

	for (const disposition of ['approve', 'reject'] as const) {
		const command = operation
			.command(disposition)
			.description(
				`${disposition === 'approve' ? 'Approve' : 'Reject'} the exact displayed Operation checkpoint; never starts work`,
			)
		command
			.argument('<change-id>')
			.argument('<operation-id>')
			.argument('<checkpoint-id>')
			.requiredOption('--by <operator>', 'Nonblank human operator identity')
		if (disposition === 'reject') command.option('--feedback <text>', 'Optional exact human rejection feedback')
		command.addHelpText(
			'after',
			`\nPrerequisite: current displayed checkpoint ID and unchanged binding. Effects: append a durable human decision; no competing runner or child starts. Read back with trowel operation show <operation-id> --json.`,
		)
		command.action(
			async (
				changeId: string,
				operationId: string,
				checkpointId: string,
				options: { by: string; feedback?: string },
			) =>
				withWorkflowRepo(`operation ${disposition}`, async ({ store }) => {
					const operationRecord =
						disposition === 'approve'
							? await approveOperationCheckpoint({
									store,
									changeId,
									operationId,
									checkpointId,
									decidedBy: options.by,
								})
							: await rejectOperationCheckpoint({
									store,
									changeId,
									operationId,
									checkpointId,
									decidedBy: options.by,
									...(options.feedback === undefined ? {} : { feedback: options.feedback }),
								})
					process.stdout.write(
						`Operation ${operationRecord.id}: checkpoint ${disposition === 'approve' ? 'approved' : 'rejected'}; no work was started.\n`,
					)
					process.stdout.write(`Read back: trowel operation show ${operationRecord.id} --json\n`)
				}),
		)
	}

	const allowance = operation
		.command('allowance')
		.description('Grant exact recovery/rework retry or redo allowance from a persisted failure checkpoint')
	allowance.argument('<change-id>').argument('<operation-id>').argument('<episode-id>').argument('<checkpoint-id>')
	allowance.requiredOption('--mode <retry|redo>', 'Exact recovery mode')
	allowance.requiredOption('--limit <count>', 'Exact persisted episode limit literal')
	allowance.requiredOption('--request <id>', 'New canonical UUID request identity')
	allowance.requiredOption('--by <operator>', 'Nonblank human operator identity')
	allowance.addHelpText(
		'after',
		'\nPrerequisite: open failure Episode, exact checkpoint, current limit and observed Operation. Effects: inactive eligible cases append a durable Grant only; they do not dispatch. If `--mode redo` targets an active Operation, the first request records Stop intent only and returns `stopping`. Replay that exact request ID only to read its Stop intent; wait for owner cessation and inspect fresh exact cessation evidence, then submit the allowance with a distinct request ID. Stop intent implies neither retry nor Grant. Example: trowel operation allowance 12 <operation-id> <episode-id> <checkpoint-id> --mode retry --limit 2 --request <uuid> --by operator',
	)
	allowance.action(
		async (
			changeId: string,
			operationId: string,
			episodeId: string,
			checkpointId: string,
			options: { mode: 'retry' | 'redo'; limit: string; request: string; by: string },
		) =>
			withWorkflowRepo('operation allowance', async ({ store }) => {
				const view = await store.readOperationView(operationId)
				const episode = view?.failureEpisodes.find((row) => row.id === episodeId)
				const operationRecord = view?.operation
				const checkpoint = view?.receipts.find((row) => row.id === checkpointId)
				if (!episode || !operationRecord || operationRecord.changeId !== changeId || !checkpoint)
					throw new Error(
						'Allowance requires the exact current Operation, open failure Episode and checkpoint; inspect operation show --json.',
					)
				const prior = await store.read(receiptSchema, options.request)
				const expectedOperation =
					prior?.kind === 'operation-redo-stop-requested'
						? validateStoredRecord(operationSchema, prior.payload.expectedOperation)
						: operationRecord!
				const result = await grantOperationAllowance({
					store,
					changeId,
					operationId,
					episodeId,
					checkpointId,
					expectedLimit: options.limit,
					expectedOperation,
					requestId: options.request,
					decidedBy: options.by,
					mode: options.mode,
				})
				process.stdout.write(`Operation ${operationId}: allowance ${result.status}; work was not started.\n`)
				if (result.status === 'stopping')
					process.stdout.write(
						'Next: while active, replaying this exact request only reads Stop intent. Wait for owner cessation, inspect the fresh cessation checkpoint, then issue a distinct exact allowance request; no retry or grant is implied.\n',
					)
				else process.stdout.write(`Read back: trowel operation show ${operationId} --json\n`)
			}),
	)

	const confirm = operation
		.command('confirm-stopped')
		.description(
			'Record explicit human confirmation of physical writer exit and closed streams for one authentic held unknown checkpoint',
		)
	confirm
		.argument('<resource-id>')
		.requiredOption('--execution <id>', 'Exact Execution UUID')
		.requiredOption('--checkpoint <id>', 'Exact unknown-writer checkpoint receipt UUID')
		.requiredOption('--by <operator>', 'Human who observed the original writer stop')
	confirm.requiredOption('--evidence <text>', 'Concrete observed physical-exit and stdout/stderr-close evidence')
	confirm.addHelpText(
		'after',
		'\nPrerequisite: independently observe the original child physically exit and both captured streams close. Effects: adds an immutable human confirmation to the exact held Resource; never fabricates an ACK or releases a competing claim. If uncertain, do not run this command.',
	)
	confirm.action(
		async (resourceId: string, options: { execution: string; checkpoint: string; by: string; evidence: string }) =>
			withWorkflowRepo('operation confirm-stopped', async ({ store }) => {
				const resource = await confirmWriterStopped({
					store,
					resourceId,
					executionId: options.execution,
					checkpointId: options.checkpoint,
					confirmedBy: options.by,
					evidence: options.evidence,
				})
				process.stdout.write(
					`Resource ${resource.id}: stopped-writer confirmation recorded; inspect the exact cessation projection before continuing.\n`,
				)
			}),
	)
}

function safeClaim(value: unknown): Record<string, unknown> | null {
	if (typeof value !== 'object' || value === null || Array.isArray(value)) return null
	const claim = value as Record<string, unknown>
	return Object.fromEntries(
		[
			'resourceId',
			'operationId',
			'executionId',
			'invocationId',
			'revisionId',
			'attemptId',
			'phase',
			'checkpointId',
			'stopReceiptId',
			'originalExitObserved',
			'stdoutClosed',
			'stderrClosed',
		]
			.filter((key) => key in claim)
			.map((key) => [key, claim[key]]),
	)
}

function receiptIdentities(payload: Record<string, unknown>): Record<string, unknown> {
	const keys = [
		'requestId',
		'checkpointId',
		'decisionId',
		'proposalId',
		'candidateId',
		'resourceId',
		'executionId',
		'attemptId',
		'gateId',
		'grantId',
		'activationRequestId',
		'shippingRequestId',
	]
	return Object.fromEntries(keys.filter((key) => key in payload).map((key) => [key, payload[key]]))
}
