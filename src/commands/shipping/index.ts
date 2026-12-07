import type { Command } from 'commander'

import { changeSchema, receiptSchema, shippingRequestSchema, type ChangeRecord } from '../../storages/models.ts'
import { cancelShippingRequest, readShippingRequest, requestShipping } from '../../work/shipping.ts'
import { withWorkflowRepo } from '../runtime.ts'

export function registerShippingCommands(program: Command): void {
	const shipping = program
		.command('shipping')
		.description('Inspect and control explicit Ship intent; these commands do not run Ship')
	shipping.addHelpText(
		'after',
		'\nA durable Ship request is not execution or publication. Use `trowel change ship <change-id>` only when an operator explicitly wants the existing Ship workflow. Cancellation never abandons in-flight provider effects or cleans held resources.',
	)

	shipping
		.command('request')
		.description('Persist explicit Ship intent without starting a runner, publication, close-out or cleanup')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.requiredOption('--request <uuid>', 'New canonical UUID request identity')
		.addHelpText(
			'after',
			'\nPrerequisite: open, fully materialized Change with a current approved Revision and exact Repo readback. Effects: durable request only; no runner, publication, close-out or cleanup. Reuse an exact request ID to read back its original active request; reconcile uncertain writes with shipping show before changing IDs. Example: trowel shipping request 12 --request <uuid>',
		)
		.action(async (changeId: string, options: { request: string }) =>
			withWorkflowRepo('shipping request', async ({ store }) => {
				const result = await requestShipping({ store, changeId, requestId: options.request })
				process.stdout.write(
					`Ship request ${result.id}: ${result.state}; no runner or publication was started.\n`,
				)
				process.stdout.write(`Read back: trowel shipping show ${changeId} ${result.id} --json\n`)
			}),
		)

	shipping
		.command('list')
		.description('List every durable Ship request for one Change without changing state')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.option('--json', 'Emit request records as JSON')
		.addHelpText('after', '\nEffects: read-only. Example: trowel shipping list 12 --json')
		.action(async (changeId: string, options: { json?: boolean }) =>
			withWorkflowRepo('shipping list', async ({ store }) => {
				const change: ChangeRecord | null = await store.read(changeSchema, changeId)
				if (!change) throw new Error(`Change '${changeId}' not found.`)
				const rows = (await store.list(shippingRequestSchema)).filter((row) => row.changeId === changeId)
				if (options.json) process.stdout.write(`${JSON.stringify(rows, null, 2)}\n`)
				else
					for (const row of rows)
						process.stdout.write(
							`${row.id}: ${row.state} revision=${row.revisionId} updated=${row.updatedAt}\n`,
						)
			}),
		)

	shipping
		.command('show')
		.description('Read one exact durable Ship request and its immutable request/cancellation identities')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.argument('<request-id>', 'Exact canonical Ship request UUID')
		.option('--json', 'Emit request and relevant history as JSON')
		.addHelpText(
			'after',
			'\nEffects: read-only. If outcome is unknown, use this readback; do not repeat cancellation or Ship blindly. Example: trowel shipping show 12 <request-id> --json',
		)
		.action(async (changeId: string, requestId: string, options: { json?: boolean }) =>
			withWorkflowRepo('shipping show', async ({ store }) => {
				const result = await readShippingRequest({ store, changeId, requestId })
				if (!result) throw new Error(`Shipping request '${requestId}' for Change '${changeId}' not found.`)
				const history = (await store.readHistory(receiptSchema)).filter(
					(row) => row.changeId === changeId && row.payload.requestId === requestId,
				)
				if (options.json)
					process.stdout.write(
						`${JSON.stringify({ request: result, history: history.map((row) => ({ id: row.id, kind: row.kind, operationId: row.operationId, createdAt: row.createdAt, identities: pickIdentities(row.payload) })) }, null, 2)}\n`,
					)
				else {
					process.stdout.write(`Ship request ${result.id}: ${result.state}; Revision ${result.revisionId}\n`)
					for (const row of history)
						process.stdout.write(
							`Receipt ${row.id}: ${row.kind}${row.operationId ? ` Operation ${row.operationId}` : ''}\n`,
						)
					if (result.state === 'waiting')
						process.stdout.write(
							'State remains waiting for explicit operator action; no automatic retry is running.\n',
						)
					if (result.state === 'cancelling')
						process.stdout.write(
							'Held: reconcile exact pending publication outcome before retry; cancellation is not terminal.\n',
						)
				}
			}),
		)

	shipping
		.command('cancel')
		.description(
			'Record a durable cancellation control for one exact Ship request; unresolved publication remains held',
		)
		.argument('<change-id>', 'Exact positive decimal Change id')
		.argument('<request-id>', 'Exact canonical Ship request UUID')
		.requiredOption('--control <uuid>', 'New canonical UUID immutable cancellation control identity')
		.addHelpText(
			'after',
			'\nEffects: request-scoped stopping/cancellation intent only. Does not kill a child, release an owner claim, undo publication or cleanup. If result is cancelling, reconcile exact publication evidence and read back with shipping show; never blindly retry.',
		)
		.action(async (changeId: string, requestId: string, options: { control: string }) =>
			withWorkflowRepo('shipping cancel', async ({ store }) => {
				const result = await cancelShippingRequest({ store, changeId, requestId, controlId: options.control })
				process.stdout.write(
					`Ship request ${result.id}: ${result.state}${result.state === 'cancelling' ? '; held for exact publication outcome reconciliation' : ''}.\n`,
				)
				process.stdout.write(`Read back: trowel shipping show ${changeId} ${requestId} --json\n`)
			}),
		)
}

function pickIdentities(payload: Record<string, unknown>): Record<string, unknown> {
	const keys = [
		'requestId',
		'controlId',
		'operationId',
		'decisionId',
		'checkpointId',
		'proposalId',
		'revisionId',
		'executionId',
		'resourceId',
	]
	return Object.fromEntries(keys.filter((key) => key in payload).map((key) => [key, payload[key]]))
}
