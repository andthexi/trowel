import type { Command } from 'commander'

import type { WorkflowRepo } from '../runtime.ts'

async function withWorkflowRepo<T>(commandName: string, fn: (repo: WorkflowRepo) => Promise<T>): Promise<T> {
	const runtime = await import('../runtime.ts')
	return runtime.withWorkflowRepo(commandName, fn)
}

export function registerRevisionCommands(program: Command): void {
	const revision = program
		.command('revision')
		.description('Inspect immutable Revision proposals and record exact human decisions')
	revision.addHelpText(
		'after',
		'\nAll commands require an initialized project and exact current Repo identities. Mutation commands append exact immutable decisions/intents or admit/activate an exact Revision; none starts a runner. Use show --json before decisions and after uncertain effects. Missing config: trowel init or manual repair.',
	)

	revision
		.command('show')
		.description('Read and authenticate one immutable proposal, its current approval state and owned hold')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.argument('<proposal-id>', 'Exact canonical Proposal UUID')
		.option('--json', 'Emit authenticated proposal projection')
		.addHelpText(
			'after',
			'\nEffects: read-only Repo projection; no lifecycle advance, record write or checkout. Example: trowel revision show 12 <proposal-id> --json',
		)
		.action(async (changeId: string, proposalId: string, options: { json?: boolean }) =>
			withWorkflowRepo('revision show', async ({ store }) => {
				const [{ readRevisionProposal }] = await Promise.all([import('../../work/revisions.ts')])
				const view = await readRevisionProposal(store, changeId, proposalId)
				if (!view) throw new Error(`Revision proposal '${proposalId}' for Change '${changeId}' not found.`)
				if (options.json) process.stdout.write(`${JSON.stringify(view, null, 2)}\n`)
				else {
					process.stdout.write(
						`Proposal ${proposalId}: ${view.state} (${view.validity})\nRevision ${view.proposal.expectedRevisionId}; digest ${view.proposal.digest}\n`,
					)
					if (view.reason) process.stdout.write(`Held: ${view.reason}\n`)
					if (view.ownedHoldSliceIds)
						process.stdout.write(
							`Held Slice ids: ${view.ownedHoldSliceIds.join(', ') || '(change-wide)'}\n`,
						)
					if (view.state === 'pending')
						process.stdout.write(
							`Next: trowel revision approve ${changeId} ${proposalId} --revision ${view.proposal.expectedRevisionId} --digest ${view.proposal.digest} --existing-work ${view.proposal.existingWorkDisposition} --decision <uuid> --by <operator>\n`,
						)
					else if (view.state === 'approved-pending-activation')
						process.stdout.write(
							'Next: authenticate exact stop/cessation evidence, then explicitly activate; approval alone does not start work.\n',
						)
				}
			}),
		)

	revision
		.command('propose')
		.description('Admit a literal proposed Revision snapshot against current Change/Revision/Slice records')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.argument('<proposal-json>', 'JSON {revision, after, directlyAffected, crossAffected, existingWorkDisposition}')
		.requiredOption('--request <uuid>', 'New canonical UUID immutable request identity')
		.addHelpText(
			'after',
			'\nPrerequisite: exact current Change, approved Revision and literal complete snapshot; use Revision and Slice ids from Repo readback. Effects: durable immutable proposal only, not approval, activation or Work. Invalid JSON/schema fails before writes; a stale request must be re-proposed with exact current evidence rather than normalized. Schematic example only (ellipsis and placeholders are not valid JSON): trowel revision propose 12 \'{"revision":"…","after":{…},"directlyAffected":["13"],"crossAffected":[],"existingWorkDisposition":"reuse"}\' --request <uuid>. Read back the returned proposal ID with revision show.',
		)
		.action(async (changeId: string, raw: string, options: { request: string }) =>
			withWorkflowRepo('revision propose', async ({ store }) => {
				const { PipeError, v } = await import('valleyed')
				const [models, revisions] = await Promise.all([
					import('../../storages/models.ts'),
					import('../../work/revisions.ts'),
				])
				const { changeSchema, proposalSchema, revisionSchema, sliceSchema } = models
				let value: unknown
				try {
					value = JSON.parse(raw)
				} catch (error) {
					throw new Error(`Invalid proposal JSON: ${(error as Error).message}`, { cause: error })
				}
				const snapshot = v.merge(
					v.record(v.in(['contract', 'blockerGraph'] as const), v.any()),
					v.object({
						contract: v.merge(
							v.record(v.in(['change', 'slices'] as const), v.any()),
							v.object({
								change: v.merge(
									v.record(v.in(['id', 'title', 'body', 'targetBranch'] as const), v.any()),
									v.object({
										id: changeSchema.fields.id.pipe,
										title: changeSchema.fields.title.pipe,
										body: changeSchema.fields.body.pipe,
										targetBranch: changeSchema.fields.targetBranch.pipe,
									}),
								),
								slices: v.record(
									sliceSchema.fields.id.pipe,
									v.merge(
										v.record(
											v.in(['id', 'title', 'body', 'blockedBy', 'readyForAgent'] as const),
											v.any(),
										),
										v.object({
											id: sliceSchema.fields.id.pipe,
											title: sliceSchema.fields.title.pipe,
											body: sliceSchema.fields.body.pipe,
											blockedBy: sliceSchema.fields.blockedBy.pipe,
											readyForAgent: sliceSchema.fields.readyForAgent.pipe,
										}),
									),
								),
							}),
						),
						blockerGraph: v.record(sliceSchema.fields.id.pipe, sliceSchema.fields.blockedBy.pipe),
					}),
				)
				const inputPipe = v.compile(
					v.merge(
						v.record(
							v.in([
								'revision',
								'after',
								'directlyAffected',
								'crossAffected',
								'existingWorkDisposition',
							] as const),
							v.any(),
						),
						v.object({
							revision: revisionSchema.pkField.pipe,
							after: snapshot,
							directlyAffected: v.array(sliceSchema.pkField.pipe),
							crossAffected: v.array(sliceSchema.pkField.pipe),
							existingWorkDisposition: proposalSchema.fields.existingWorkDisposition.pipe,
						}),
					),
					{ allErrors: true },
				)
				const input = inputPipe(value)
				if (input instanceof PipeError)
					throw new Error(`Invalid proposal input: ${input.messages.map((item) => item.message).join('; ')}`)
				const change = await store.read(changeSchema, changeId)
				if (!change || change.closedAt !== null || !change.activeRevisionId)
					throw new Error('Proposal requires an open Change with an active Revision.')
				if (input.revision !== change.activeRevisionId)
					throw new Error(
						`Supplied Revision '${input.revision}' is not current; current Revision is '${change.activeRevisionId}'. Read trowel revision show after obtaining a current proposal.`,
					)
				const result = await revisions.admitRevisionProposal({
					store,
					changeId,
					expectedRevisionId: input.revision,
					requestId: options.request,
					after: input.after,
					directlyAffected: input.directlyAffected,
					crossAffected: input.crossAffected,
					existingWorkDisposition: input.existingWorkDisposition,
				})
				process.stdout.write(
					`Proposal ${result.proposal.id}: ${result.replayed ? 'existing admission read back' : 'admitted pending human decision'}; digest ${result.proposal.digest}\n`,
				)
				process.stdout.write(`Next: trowel revision show ${changeId} ${result.proposal.id} --json\n`)
			}),
		)

	for (const disposition of ['approve', 'reject'] as const) {
		const command = revision
			.command(disposition)
			.description(
				disposition === 'approve'
					? 'Approve the exact current immutable proposal; approval waits for explicit activation'
					: 'Reject the exact current immutable proposal; records immutable rejection without approval or activation',
			)
		command
			.argument('<change-id>', 'Exact positive decimal Change id')
			.argument('<proposal-id>', 'Exact canonical Proposal UUID')
		command.requiredOption('--revision <id>', 'Exact currently active Revision UUID')
		command.requiredOption('--digest <sha256>', 'Exact digest from revision show; no normalization')
		command.requiredOption('--decision <uuid>', 'New canonical UUID immutable Decision identity')
		command.requiredOption('--by <operator>', 'Nonblank human decision-maker identity')
		if (disposition === 'approve')
			command.requiredOption(
				'--existing-work <reuse|reassess|replace>',
				'Exact disposition already bound to the proposal',
			)
		command.addHelpText(
			'after',
			`\nPrerequisite: inspect current proposal with trowel revision show <change-id> <proposal-id> --json. Effects: append immutable ${disposition} decision; ${disposition === 'approve' ? 'proposal remains pending activation; no Work/runner starts.' : 'proposal history remains immutable; inspect readback before any replacement request.'}`,
		)
		command.action(
			async (
				changeId: string,
				proposalId: string,
				options: {
					revision: string
					digest: string
					decision: string
					by: string
					existingWork?: 'reuse' | 'reassess' | 'replace'
				},
			) =>
				withWorkflowRepo(`revision ${disposition}`, async ({ store }) => {
					const { approveRevisionProposal, rejectRevisionProposal } = await import('../../work/revisions.ts')
					const result =
						disposition === 'approve'
							? await approveRevisionProposal({
									store,
									changeId,
									proposalId,
									expectedRevisionId: options.revision,
									digest: options.digest,
									existingWorkDisposition: options.existingWork!,
									decisionId: options.decision,
									decidedBy: options.by,
								})
							: await rejectRevisionProposal({
									store,
									changeId,
									proposalId,
									expectedRevisionId: options.revision,
									digest: options.digest,
									decisionId: options.decision,
									decidedBy: options.by,
								})
					process.stdout.write(
						`Proposal ${proposalId}: ${disposition === 'approve' ? 'approved; pending explicit activation' : 'rejected'}; no Work was started.\n`,
					)
					process.stdout.write(
						`Decision ${result.decision.id}. Read back: trowel revision show ${changeId} ${proposalId} --json\n`,
					)
				}),
		)
	}

	const stop = revision
		.command('stop')
		.description('Record a scope-bound Stop request for the exact current approved proposal')
	stop.argument('<change-id>').argument('<proposal-id>')
	stop.requiredOption('--revision <id>', 'Exact active Revision UUID')
		.requiredOption('--digest <sha256>', 'Exact approved proposal digest')
		.requiredOption('--decision <uuid>', 'Exact human approval Decision UUID')
		.requiredOption('--request <uuid>', 'New canonical UUID Stop request identity')
	stop.addHelpText(
		'after',
		'\nEffects: writes durable scoped Stop intent only; owning writers keep Resource claims until their original controllers ACK cessation. This is not a positive Stop and does not stop child processes. Read operation show and revision cessation; never fabricate ACKs.',
	)
	stop.action(
		async (
			changeId: string,
			proposalId: string,
			options: { revision: string; digest: string; decision: string; request: string },
		) =>
			withWorkflowRepo('revision stop', async ({ store }) => {
				const { requestRevisionStop } = await import('../../work/revisions.ts')
				const result = await requestRevisionStop({
					store,
					changeId,
					proposalId,
					expectedRevisionId: options.revision,
					digest: options.digest,
					decisionId: options.decision,
					requestId: options.request,
				})
				process.stdout.write(
					`Stop intent ${result.receipt.id}: ${result.operations.length} Operation(s) requested to stop; owners retain claims pending authenticated cessation.\n`,
				)
				process.stdout.write(
					`Next: trowel revision cessation ${changeId} ${proposalId} --revision ${options.revision} --digest ${options.digest} --decision ${options.decision} --json\n`,
				)
			}),
	)

	const cessation = revision
		.command('cessation')
		.description('Authenticate exact original-controller and terminal evidence for an approved Revision Stop')
	cessation
		.argument('<change-id>')
		.argument('<proposal-id>')
		.requiredOption('--revision <id>', 'Exact active Revision UUID')
		.requiredOption('--digest <sha256>', 'Exact proposal digest')
		.requiredOption('--decision <uuid>', 'Exact approval Decision UUID')
		.option('--json', 'Emit cessation evidence')
	cessation.addHelpText(
		'after',
		'\nPrerequisite: first issue `trowel revision stop` for this exact approved proposal with the exact revision, digest and decision identities; then use the same identities here. Effects: read/authentication only; does not make acknowledgements. Missing, incomplete or competing owner evidence stays held. Example: trowel revision cessation 12 <proposal-id> --revision <uuid> --digest <sha256> --decision <uuid> --json',
	)
	cessation.action(
		async (
			changeId: string,
			proposalId: string,
			options: { revision: string; digest: string; decision: string; json?: boolean },
		) =>
			withWorkflowRepo('revision cessation', async ({ store }) => {
				const { readRevisionCessation } = await import('../../work/revisions.ts')
				const result = await readRevisionCessation({
					store,
					changeId,
					proposalId,
					expectedRevisionId: options.revision,
					digest: options.digest,
					decisionId: options.decision,
				})
				if (options.json) process.stdout.write(`${JSON.stringify(result, null, 2)}\n`)
				else
					process.stdout.write(
						`Stop request ${result.stopRequestId}: authenticated cessation covers ${result.resources.length} Resource(s).\n`,
					)
			}),
	)

	const activate = revision
		.command('activate')
		.description('Explicitly activate the exact approved current proposal after exact owner cessation')
	activate.argument('<change-id>').argument('<proposal-id>')
	activate
		.requiredOption('--revision <id>', 'Exact current Revision UUID')
		.requiredOption('--digest <sha256>', 'Exact proposal digest')
		.requiredOption('--decision <uuid>', 'Exact approved Decision UUID')
		.requiredOption('--request <uuid>', 'New canonical UUID activation request identity')
		.requiredOption('--new-revision <uuid>', 'New canonical UUID Revision identity')
	activate.addHelpText(
		'after',
		'\nPrerequisite: exact current approval and complete authenticated cessation for every affected writer. Effects: activates only the approved immutable snapshot; it does not start a runner. Unknown result: inspect revision show and exact Repo history; do not repeat with a new ID until reconciled.',
	)
	activate.action(
		async (
			changeId: string,
			proposalId: string,
			options: { revision: string; digest: string; decision: string; request: string; newRevision: string },
		) =>
			withWorkflowRepo('revision activate', async ({ store }) => {
				const { activateRevisionProposal } = await import('../../work/revisions.ts')
				const result = await activateRevisionProposal({
					store,
					changeId,
					proposalId,
					expectedRevisionId: options.revision,
					digest: options.digest,
					decisionId: options.decision,
					activationRequestId: options.request,
					newRevisionId: options.newRevision,
				})
				process.stdout.write(
					`Revision ${result.revision.id} activated for Change ${changeId}; no Work was started.\nRead back: trowel revision show ${changeId} ${proposalId} --json\n`,
				)
			}),
	)
}
