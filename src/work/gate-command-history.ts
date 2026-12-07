import { createHash } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	attemptSchema,
	candidateSchema,
	executionSchema,
	gateSchema,
	receiptSchema,
	resourcePipe,
	resourceSchema,
	type OperationRecord,
	type ReceiptRecord,
	type ResourceRecord,
} from '../storages/models.ts'
import { validateJson } from '../utils/parse-json.ts'
import type { WriterClaim } from './ownership.ts'

const identityFields = {
	resourceId: resourceSchema.fields.id.pipe,
	gateId: gateSchema.fields.id.pipe,
	executionId: executionSchema.fields.id.pipe,
	attemptId: attemptSchema.fields.id.pipe,
	invocationId: resourceSchema.fields.id.pipe,
	workspacePath: v.string(),
	destinationKey: v.string(),
}
const indexPipe = v.number().pipe(v.int()).pipe(v.gte(0))
const streamPipe = v.object({
	chunkCount: indexPipe,
	firstSequence: v.nullable(attemptSchema.fields.ordinal.pipe),
	lastSequence: v.nullable(attemptSchema.fields.ordinal.pipe),
	totalBytes: indexPipe,
	retainedBytes: indexPipe,
	complete: v.is(true as const),
})
const launchPipe = v.object({ ...identityFields, commandIndex: indexPipe, priorResourceSnapshot: resourcePipe })
const ackPipe = v.object({
	...identityFields,
	commandIndex: indexPipe,
	candidateId: candidateSchema.fields.id.pipe,
	exitCode: v.nullable(v.number().pipe(v.int())),
	signal: v.nullable(v.string()),
	stdoutClosed: v.is(true as const),
	stderrClosed: v.is(true as const),
	outputPersistenceComplete: v.is(true as const),
	originalExitObserved: v.is(true as const),
	stdout: streamPipe,
	stderr: streamPipe,
})
const refusalPipe = v.object({
	resourceId: identityFields.resourceId,
	executionId: identityFields.executionId,
	invocationId: identityFields.invocationId,
	commandIndex: indexPipe,
	launchReceiptId: receiptSchema.fields.id.pipe,
	priorStopReceiptId: v.nullable(receiptSchema.fields.id.pipe),
	noChildLaunched: v.is(true as const),
	admission: v.object({
		admissible: v.boolean(),
		reason: v.nullable(v.string()),
		requestedStop: v.optional(v.boolean()),
	}),
})
const terminalPipe = v.object({
	...identityFields,
	candidateId: candidateSchema.fields.id.pipe,
	stdoutClosed: v.is(true as const),
	stderrClosed: v.is(true as const),
	outputPersistenceComplete: v.is(true as const),
	noChildLaunched: v.boolean(),
	originalExitObserved: v.boolean(),
	outcome: gateSchema.fields.status.pipe,
})
const reservationPipe = v.object({
	...identityFields,
	candidateId: candidateSchema.fields.id.pipe,
	revisionId: executionSchema.fields.revisionId.pipe,
	producerResourceId: v.nullable(resourceSchema.fields.id.pipe),
	storeIdentity: v.string(),
	producerAdmissionKey: v
		.string()
		.pipe(v.custom((value) => /^[0-9a-f]{64}$/.test(value), 'must be a SHA-256 digest')),
	producerAdmissionSnapshot: v.object({
		schema: v.is('trowel.gate-producer-snapshot.v1' as const),
		projection: receiptSchema.fields.payload.pipe,
	}),
})

/** Admit the complete selected-store command history, never a filtered index or referenced ACK alone.
 * Pending modes are used only inside the owning mutation transaction before publishing an ACK/refusal.
 * No current record or validation result survives this call. */
export function assertGateCommandHistory(args: {
	history: readonly ReceiptRecord[]
	resource: ResourceRecord
	claim: WriterClaim
	operation: OperationRecord
	commands: readonly Record<string, unknown>[]
	pending?: 'ack' | 'refusal'
}): void {
	const { history, resource, claim, operation, commands, pending } = args
	const related = (row: ReceiptRecord) =>
		row.payload.resourceId === resource.id ||
		row.payload.executionId === claim.executionId ||
		row.payload.gateId === resource.metadata.gateId
	const bound = (row: ReceiptRecord) =>
		row.changeId === operation.changeId &&
		row.operationId === operation.id &&
		row.sourceId === operation.expectedSource &&
		row.baseId === operation.expectedBase
	const identity = (proof: {
		resourceId: string
		gateId: string
		executionId: string
		attemptId: string
		invocationId: string
		workspacePath: string
		destinationKey: string
	}) =>
		proof.resourceId === resource.id &&
		proof.gateId === resource.metadata.gateId &&
		proof.executionId === claim.executionId &&
		proof.attemptId === claim.attemptId &&
		proof.invocationId === claim.invocationId &&
		proof.workspacePath === resource.path &&
		proof.destinationKey === claim.destinationKey
	const refuse = (): never => {
		throw new Error('Gate command history is missing, malformed, foreign, competing or unacknowledged.')
	}
	const reservations = history
		.filter((row) => row.kind === 'verification-gate-resource-reserved' && related(row))
		.map((row) => ({
			row,
			proof: validateJson(reservationPipe, JSON.stringify(row.payload), 'Gate reservation history rejected'),
		}))
	if (reservations.length !== 1) refuse()
	const reservation = reservations[0]!
	if (
		!bound(reservation.row) ||
		!identity(reservation.proof) ||
		reservation.proof.candidateId !== resource.metadata.candidateId ||
		reservation.proof.revisionId !== claim.revisionId ||
		reservation.proof.producerResourceId !== resource.metadata.producerResourceId ||
		reservation.proof.producerAdmissionKey !== resource.metadata.producerAdmissionKey ||
		createHash('sha256')
			.update(JSON.stringify(reservation.proof.producerAdmissionSnapshot.projection))
			.digest('hex') !== reservation.proof.producerAdmissionKey
	)
		refuse()
	const launches = history
		.filter((row) => row.kind === 'verification-gate-launch-claimed' && related(row))
		.map((row) => ({
			row,
			proof: validateJson(launchPipe, JSON.stringify(row.payload), 'Gate launch history rejected'),
		}))
	const acks = history
		.filter((row) => row.kind === 'verification-gate-command-acknowledged' && related(row))
		.map((row) => ({ row, proof: validateJson(ackPipe, JSON.stringify(row.payload), 'Gate ACK history rejected') }))
	const refusals = history
		.filter((row) => row.kind === 'verification-gate-launch-refused' && related(row))
		.map((row) => ({
			row,
			proof: validateJson(refusalPipe, JSON.stringify(row.payload), 'Gate refusal history rejected'),
		}))
	const terminals = history
		.filter((row) => row.kind === 'verification-gate-terminal' && related(row))
		.map((row) => ({
			row,
			proof: validateJson(terminalPipe, JSON.stringify(row.payload), 'Gate terminal history rejected'),
		}))
	if (terminals.length > 1 || (pending && terminals.length !== 0)) refuse()
	if (
		refusals.length > 1 ||
		(pending && refusals.length !== 0) ||
		launches.length !== commands.length + (pending === 'refusal' || refusals.length === 1 ? 1 : 0) ||
		acks.length !== commands.length - (pending === 'ack' ? 1 : 0)
	)
		refuse()
	for (const { row, proof } of launches)
		if (!bound(row) || !identity(proof) || history.indexOf(reservation.row) >= history.indexOf(row)) refuse()
	for (const { row, proof } of acks)
		if (!bound(row) || !identity(proof) || proof.candidateId !== resource.metadata.candidateId) refuse()
	let previousAck: ReceiptRecord | null = null
	for (const [index, command] of commands.entries()) {
		const matchingLaunches = launches.filter(({ proof }) => proof.commandIndex === index)
		if (matchingLaunches.length !== 1) refuse()
		const launch = matchingLaunches[0]!.row
		if (previousAck && history.indexOf(previousAck) >= history.indexOf(launch)) refuse()
		const matchingAcks = acks.filter(({ proof }) => proof.commandIndex === index)
		if (pending === 'ack' && index === commands.length - 1) {
			if (matchingAcks.length !== 0) refuse()
			continue
		}
		if (matchingAcks.length !== 1) refuse()
		const { row: acknowledgment, proof } = matchingAcks[0]!
		if (
			history.indexOf(launch) >= history.indexOf(acknowledgment) ||
			proof.exitCode !== command.exitCode ||
			proof.signal !== command.signal ||
			!isDeepStrictEqual(proof.stdout, command.stdout) ||
			!isDeepStrictEqual(proof.stderr, command.stderr)
		)
			refuse()
		previousAck = acknowledgment
	}
	if (pending === 'refusal' || refusals.length === 1) {
		const extra = launches.filter(({ proof }) => proof.commandIndex === commands.length)
		if (extra.length !== 1 || (previousAck && history.indexOf(previousAck) >= history.indexOf(extra[0]!.row)))
			refuse()
		if (refusals.length === 1) {
			const { row, proof } = refusals[0]!
			if (
				!bound(row) ||
				proof.resourceId !== resource.id ||
				proof.executionId !== claim.executionId ||
				proof.invocationId !== claim.invocationId ||
				proof.commandIndex !== commands.length ||
				proof.launchReceiptId !== extra[0]!.row.id ||
				proof.priorStopReceiptId !== (previousAck?.id ?? null) ||
				history.indexOf(extra[0]!.row) >= history.indexOf(row)
			)
				refuse()
		}
	}
	if (terminals.length === 1) {
		const { row, proof } = terminals[0]!
		const lastCommandReceipt = refusals[0]?.row ?? previousAck
		if (
			!bound(row) ||
			!identity(proof) ||
			proof.candidateId !== resource.metadata.candidateId ||
			proof.noChildLaunched !== (commands.length === 0) ||
			proof.originalExitObserved !== commands.length > 0 ||
			claim.stopReceiptId !== row.id ||
			(lastCommandReceipt && history.indexOf(lastCommandReceipt) >= history.indexOf(row))
		)
			refuse()
	}
}

/** Partial ACK cessation has no Gate yet. Validate the index before deriving its complete prefix. */
export function acknowledgedGateCommands(
	history: readonly ReceiptRecord[],
	resource: ResourceRecord,
): Record<string, unknown>[] {
	const last = validateJson(
		indexPipe,
		JSON.stringify(resource.metadata.lastAcknowledgedCommand),
		'Gate last acknowledged command rejected',
	)
	const executionId = resource.metadata.executionId
	const rows = history
		.filter(
			(row) =>
				row.kind === 'verification-gate-command-acknowledged' &&
				(row.payload.resourceId === resource.id ||
					row.payload.executionId === executionId ||
					row.payload.gateId === resource.metadata.gateId),
		)
		.map((row) => validateJson(ackPipe, JSON.stringify(row.payload), 'Gate partial ACK rejected'))
	if (rows.length !== last + 1) throw new Error('Gate partial ACK history is missing or competing.')
	return Array.from({ length: rows.length }, (_, index) => {
		const matches = rows.filter((row) => row.commandIndex === index)
		if (matches.length !== 1) throw new Error('Gate partial ACK indexes are missing or competing.')
		const proof = matches[0]!
		return { exitCode: proof.exitCode, signal: proof.signal, stdout: proof.stdout, stderr: proof.stderr }
	})
}
