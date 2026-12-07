import { randomUUID } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'

import { v } from 'valleyed'

import {
	changeSchema,
	operationPipe,
	operationSchema,
	receiptSchema,
	shippingRequestSchema,
	type OperationRecord,
} from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { validateJson } from '../utils/parse-json.ts'
import { runLocalEffect } from './local-effects.ts'
import { withInvocationClaim } from './ownership.ts'

const branchPlanPipe = v.object({
	operation: operationPipe,
	branch: v.string(),
	commit: v.string(),
	purpose: v.string(),
	effect: v.record(v.string(), v.any()),
})

export async function admitPlannedBranchOperation(args: {
	store: WorkflowStore
	operation: OperationRecord
	commit: string
	purpose: string
	effect: Record<string, unknown>
}) {
	return withInvocationClaim(args.store, async () => {
		const { store } = args,
			git = createRepoGit(store.identity.projectRoot)
		if (!args.operation.sourceRef?.startsWith('refs/heads/'))
			throw new Error('Owned branch requires exact local ref.')
		const branch = args.operation.sourceRef.slice('refs/heads/'.length)
		const existedBeforeIntent = await git.branchExists(branch)
		const planned = await store.withSession(async () => {
			const history = await store.readHistory(receiptSchema),
				change = await store.read(changeSchema, args.operation.changeId)
			const shipping =
				typeof args.operation.metadata.shippingRequestId === 'string'
					? await store.read(shippingRequestSchema, args.operation.metadata.shippingRequestId)
					: null
			if (
				args.operation.metadata.shippingRequestId &&
				(!shipping || (shipping.state !== 'active' && shipping.state !== 'waiting'))
			)
				throw new Error('Branch intent Ship request stopped; preserve without effect.')
			if (
				!change ||
				change.closedAt !== null ||
				change.activeRevisionId !== args.operation.revisionId ||
				history.some((r) => r.changeId === change.id && r.kind === 'change-abort-requested')
			)
				throw new Error('Branch owner closed, stopped or revised before intent.')
			const plans = history.filter(
				(r) => r.kind === 'operation-branch-planned' && r.operationId === args.operation.id,
			)
			if (plans.length > 1) throw new Error('Competing exact branch intents; preserve.')
			if (plans[0]) {
				const saved = validateJson(branchPlanPipe, JSON.stringify(plans[0].payload), 'Owned branch intent')
				if (
					plans[0].changeId !== args.operation.changeId ||
					plans[0].sourceId !== args.commit ||
					plans[0].baseId !== args.operation.expectedBase ||
					!isDeepStrictEqual(saved, {
						operation: args.operation,
						branch,
						commit: args.commit,
						purpose: args.purpose,
						effect: args.effect,
					})
				)
					throw new Error('Branch intent differs from exact recorded Operation/ref/source.')
				return plans[0]
			}
			if (existedBeforeIntent)
				throw new Error('Branch already exists without an exact recorded intent; no adoption.')
			if (await store.read(operationSchema, args.operation.id))
				throw new Error('Existing Operation lacks exact branch intent; no adoption.')
			return store.insertImmutable(receiptSchema, {
				id: randomUUID(),
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				kind: 'operation-branch-planned',
				sourceId: args.commit,
				baseId: args.operation.expectedBase,
				payload: {
					operation: args.operation,
					branch,
					commit: args.commit,
					purpose: args.purpose,
					effect: args.effect,
				},
				createdAt: new Date().toISOString(),
			})
		})
		const existing = await store.read(operationSchema, args.operation.id)
		if (existing) {
			if (!isDeepStrictEqual(existing, args.operation))
				throw new Error('Owned branch Operation changed; preserve without repeat.')
			if ((await git.resolveRef(args.operation.sourceRef)) !== args.commit)
				throw new Error('Owned branch replay ref changed; preserve without repair.')
			return existing
		}
		await store.assertChangeDispatchable(args.operation.changeId)
		const effects = await store.readHistory(receiptSchema),
			admitted = effects.filter((r) => r.kind === 'local-effect-admitted' && r.payload.planId === planned.id)
		if (
			admitted.some(
				(a) => !effects.some((r) => r.kind === 'local-effect-completed' && r.payload.admissionId === a.id),
			)
		)
			throw new Error('Local branch effect outcome unresolved; preserve without adoption or retry.')
		if (await git.branchExists(branch)) {
			if (
				(await git.resolveRef(args.operation.sourceRef)) !== args.commit ||
				(await git.worktreeList()).some((w) => w.branch === branch)
			)
				throw new Error('Planned branch diverged or is already owned; preserve without replacement.')
		} else
			await runLocalEffect({
				store,
				operation: args.operation,
				plan: planned,
				effect: { kind: 'branch-create', branch, expected: args.commit, path: null },
				run: async () => {
					await git.createBranchRef(branch, args.commit)
					if ((await git.resolveRef(args.operation.sourceRef!)) !== args.commit)
						throw new Error('Branch effect exact readback differs; preserve.')
				},
			})
		if ((await git.resolveRef(args.operation.sourceRef)) !== args.commit)
			throw new Error('Owned branch exact ref readback differs; retain intent.')
		return store.withSession(async () => {
			const change = await store.read(changeSchema, args.operation.changeId),
				history = await store.readHistory(receiptSchema)
			const shipping =
				typeof args.operation.metadata.shippingRequestId === 'string'
					? await store.read(shippingRequestSchema, args.operation.metadata.shippingRequestId)
					: null
			if (
				args.operation.metadata.shippingRequestId &&
				(!shipping || (shipping.state !== 'active' && shipping.state !== 'waiting'))
			)
				throw new Error('Branch admission Ship request stopped; preserve exact intent/ref.')
			if (
				!change ||
				change.closedAt !== null ||
				change.activeRevisionId !== args.operation.revisionId ||
				history.some((r) => r.changeId === change.id && r.kind === 'change-abort-requested')
			)
				throw new Error('Branch admission stopped/revised; preserve exact ref and intent.')
			const created = history.filter(
				(r) => r.kind === 'operation-branch-created' && r.payload.branchPlanId === planned.id,
			)
			if (created.length > 1) throw new Error('Competing exact branch readbacks; preserve.')
			if (!created.length)
				await store.insertImmutable(receiptSchema, {
					id: randomUUID(),
					changeId: args.operation.changeId,
					operationId: args.operation.id,
					kind: 'operation-branch-created',
					sourceId: args.commit,
					baseId: args.operation.expectedBase,
					payload: { branchPlanId: planned.id, branch, commit: args.commit },
					createdAt: new Date().toISOString(),
				})
			return store.admitOperation(args.operation, {
				id: randomUUID(),
				changeId: args.operation.changeId,
				operationId: args.operation.id,
				kind: 'operation-admitted',
				sourceId: args.commit,
				baseId: args.operation.expectedBase,
				payload: {
					branchPlanId: planned.id,
					branch,
					commit: args.commit,
					purpose: args.purpose,
					effect: args.effect,
				},
				createdAt: new Date().toISOString(),
			})
		})
	})
}
