import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	candidateSchema,
	findingSchema,
	operationSchema,
	receiptSchema,
	type FindingRecord,
	type OperationRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { validateJson } from '../utils/parse-json.ts'

const bindingPipe = v.object({
	operationId: operationSchema.pkField.pipe,
	findingIds: v.array(findingSchema.pkField.pipe),
	sliceIds: v.array(v.string()),
	revisionId: operationSchema.fields.revisionId.pipe,
	source: v.string(),
	originalReceipts: v.array(receiptSchema.pkField.pipe),
})

/** Cross-operation verification is admitted only by the exact host repair
 * request. Original Findings/PR history remain immutable, never copied. */
export async function readRepairFindingBinding(
	store: WorkflowStore,
	operation: OperationRecord,
	finding?: FindingRecord,
) {
	if (operation.metadata.integratedRepair !== true) return null
	return store.withSession(() => readRepairFindingBindingInSession(store, operation, finding))
}

async function readRepairFindingBindingInSession(
	store: WorkflowStore,
	operation: OperationRecord,
	finding?: FindingRecord,
) {
	const original =
		operation.metadata.workflowObserver === true
			? await store.read(operationSchema, String(operation.metadata.originalOperationId))
			: operation
	if (!original || original.metadata.integratedRepair !== true)
		throw new Error('Repair observer original owner missing.')
	const rows = (await store.readReceiptKinds(['repair-requested'])).filter(
		(r) => r.kind === 'repair-requested' && r.operationId === original.id,
	)
	if (rows.length !== 1) throw new Error('Integrated repair has no unique host request.')
	const row = rows[0]!,
		binding = validateJson(bindingPipe, JSON.stringify(row.payload), 'Integrated repair binding')
	if (
		row.changeId !== operation.changeId ||
		binding.operationId !== original.id ||
		binding.revisionId !== operation.revisionId ||
		!isDeepStrictEqual(binding.sliceIds, operation.sliceIds) ||
		binding.source !== original.expectedSource ||
		!isDeepStrictEqual(binding.findingIds, operation.metadata.findingIds) ||
		binding.findingIds.length === 0 ||
		new Set(binding.findingIds).size !== binding.findingIds.length ||
		binding.originalReceipts.length !== binding.findingIds.length
	)
		throw new Error('Integrated repair scope differs from exact host request.')
	const entries: FindingRecord[] = []
	for (const [index, id] of binding.findingIds.entries()) {
		const original = await store.read(receiptSchema, binding.originalReceipts[index]!),
			current = await store.read(findingSchema, id)
		const candidate = original ? await store.read(candidateSchema, String(original.payload.candidateId)) : null
		if (
			!current ||
			current.changeId !== operation.changeId ||
			!original ||
			original.kind !== 'finding-recorded' ||
			original.payload.findingId !== id ||
			original.operationId !== current.operationId ||
			original.changeId !== operation.changeId ||
			!candidate ||
			candidate.sourceSha !== binding.source ||
			original.payload.revisionId !== binding.revisionId
		)
			throw new Error('Integrated repair original Finding/source/revision differs.')
		entries.push(current)
	}
	if (
		finding &&
		!entries.some(
			(f) => f.id === finding.id && f.operationId === finding.operationId && f.version === finding.version,
		)
	)
		throw new Error('Foreign Finding cannot borrow integrated repair authority.')
	return { receipt: row, binding, findings: entries }
}
