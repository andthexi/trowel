import { randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { mkdir, open, unlink } from 'node:fs/promises'
import path from 'node:path'

import type { HarnessSpawnHandle } from '../harnesses/types.ts'
import { changeSchema, grillSchema, type GrillRecord } from '../storages/models.ts'
import type { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { observeInteractiveChild } from '../work/interactive-session.ts'
import { withInvocationClaim } from '../work/ownership.ts'
import { parseStartChangeOut, type StartChangeOut } from '../work/start-change-out.ts'

export type RepoGrillRuntime = {
	projectRoot: string
	store: WorkflowStore
	initialPrompt?: string
	changeStartPromptText: string
	preflight(): Promise<void>
	confirm(message: string): Promise<boolean>
	stdout(text: string): void
	launch(args: {
		cwd: string
		promptText: string
		initialPrompt?: string
		outputPath: string
	}): Promise<HarnessSpawnHandle>
}

/** Outcome/history belongs to the selected Repo. Unique files transport only
 * a final result; old root output files are never read, migrated or deleted. */
export async function resolveRepoGrill(rt: RepoGrillRuntime): Promise<{ request: GrillRecord; spec: StartChangeOut }> {
	return withInvocationClaim(
		rt.store,
		async (invocation) => {
			const requests = await rt.store.list(grillSchema)
			if (requests.some((r) => r.snapshot.writerState === 'running' || r.snapshot.writerState === 'unknown'))
				throw new Error(
					'Prior Grill interactive writer cessation is unproven; preserve source and hold without relaunch.',
				)
			const pending = requests
				.filter((r) => r.resumeDisposition === 'pending')
				.sort((a, b) => b.createdAt.localeCompare(a.createdAt))
			if (pending.length > 1) throw new Error('Competing pending Grill requests require human resolution.')
			if (pending[0]) {
				const request = pending[0]
				if (request.acceptedOutcome !== null) {
					const spec = parseStartChangeOut(request.acceptedOutcome)
					if (spec.outcome === 'existing-change' && !(await rt.store.read(changeSchema, spec.changeId)))
						throw new Error(`Recorded Grill references missing new-store Change '${spec.changeId}'.`)
					rt.stdout(`Pending recorded Grill ${request.id}:\n${JSON.stringify(spec, null, 2)}\n`)
					if (await rt.confirm('Resume this exact stored Grill outcome?')) return { request, spec }
				}
				if (
					!(await rt.confirm(
						'Discard this pending Grill request and start fresh? Prior source/outcome/history stay preserved.',
					))
				)
					throw new Error('Grill resume/discard cancelled.')
				await rt.store.transitionGrill(
					request,
					{ ...request, resumeDisposition: 'discarded', updatedAt: new Date().toISOString() },
					{ kind: 'discarded' },
				)
			}
			await rt.preflight()
			const git = createRepoGit(rt.projectRoot),
				status = await git.statusShort()
			if (
				status.trim() &&
				!(await rt.confirm('Working tree is dirty. Continue and let the Grill account for current changes?'))
			)
				throw new Error('Grill cancelled; source work preserved.')
			const id = randomUUID(),
				now = new Date().toISOString()
			const outputPath = path.join(rt.projectRoot, '.trowel/transports', `grill-${id}.json`)
			const promptText = `${rt.changeStartPromptText}\n\nFinal outcome transport: ${outputPath}. Write the final JSON only to this exact path in place; never read or overwrite .trowel/start-change-out.json.${status.trim() ? `\nDirty invocation context; preserve and account for current user work:\n${status}` : ''}`
			let request: GrillRecord = {
				id,
				initialRequest: rt.initialPrompt ?? '',
				acceptedOutcome: null,
				resumeDisposition: 'pending',
				materializedChangeId: null,
				createdAt: now,
				updatedAt: now,
				snapshot: {
					outputPath,
					invocationId: invocation.invocationId,
					instructions: promptText,
					writerState: 'reserved',
					history: [{ kind: 'requested', at: now }],
				},
			}
			await rt.store.insertGrill(request)
			let exited = false,
				launchAttempted = false,
				terminal: unknown = null
			let updateTail: Promise<void> = Promise.resolve()
			const update = (snapshot: Record<string, unknown>, event: Record<string, unknown>): Promise<void> => {
				const next = updateTail.then(async () => {
					const current = (await rt.store.read(grillSchema, request.id))!
					request = await rt.store.transitionGrill(
						current,
						{
							...current,
							snapshot: { ...current.snapshot, ...snapshot },
							updatedAt: new Date().toISOString(),
						},
						event,
					)
				})
				updateTail = next.catch(() => undefined)
				return next
			}
			try {
				await mkdir(path.dirname(outputPath), { recursive: true })
				const transport = await open(outputPath, 'wx', 0o600)
				try {
					const physical = await transport.stat()
					await update(
						{ writerState: 'running' },
						{ kind: 'launch-planned', outputPath, instructions: promptText },
					)
					launchAttempted = true
					const handle = await rt.launch({
						cwd: rt.projectRoot,
						promptText,
						initialPrompt: rt.initialPrompt,
						outputPath,
					})
					const observed = await observeInteractiveChild(handle, {
						append: (event) => update({}, event),
						stopRequested: () => update({ stopRequested: true }, { kind: 'stop-requested' }),
						terminalObserved: (value) => {
							exited = true
							terminal = value
						},
					})
					await update(
						{
							writerState: 'stopped',
							terminal,
							outputSessionId: observed.sessionId,
							...(observed.failure ? { outputFailed: true } : {}),
							capture: observed.captured
								? 'bounded captured public streams in Repo history'
								: 'inherited interactive terminal; no private transcript access',
						},
						{
							kind: 'writer-stopped',
							code: observed.code,
							terminal,
							interrupted: observed.interrupted,
							failedChunks: observed.failedChunks,
							childPid: handle.child.pid ?? null,
						},
					)
					if (observed.failure) throw observed.failure
					if (
						observed.interrupted ||
						observed.code !== 0 ||
						observed.terminal.code !== observed.code ||
						observed.terminal.signal !== null
					)
						throw new Error(`Grill exited ${observed.code}; result not admitted.`)
					const file = await open(outputPath, constants.O_RDONLY | constants.O_NOFOLLOW)
					let raw: string
					try {
						const after = await file.stat()
						if (!after.isFile() || physical.dev !== after.dev || physical.ino !== after.ino)
							throw new Error('Grill result transport physical identity changed during admission.')
						raw = await file.readFile('utf8')
					} finally {
						await file.close()
					}
					const spec = parseStartChangeOut(raw)
					if (spec.outcome === 'existing-change' && !(await rt.store.read(changeSchema, spec.changeId)))
						throw new Error(`Recorded Grill references missing new-store Change '${spec.changeId}'.`)
					request = await rt.store.transitionGrill(
						request,
						{
							...request,
							acceptedOutcome: JSON.stringify(spec),
							snapshot: { ...request.snapshot, outcome: spec },
							updatedAt: new Date().toISOString(),
						},
						{ kind: 'outcome-recorded', spec },
					)
					await unlink(outputPath)
					return { request, spec }
				} finally {
					await transport.close()
				}
			} catch (error) {
				try {
					await update(
						{ writerState: exited || !launchAttempted ? 'stopped' : 'unknown', terminal },
						{
							kind: 'held',
							launchAttempted,
							reason: error instanceof Error ? error.message : String(error),
						},
					)
				} catch (persistenceError) {
					throw grillCessationPersistenceFailure(error, persistenceError, request.id, outputPath)
				}
				throw error
			}
		},
		true,
	)
}

function grillCessationPersistenceFailure(
	primaryError: unknown,
	persistenceError: unknown,
	requestId: string,
	outputPath: string,
): AggregateError {
	return new AggregateError(
		[primaryError, persistenceError],
		`Grill ${requestId} held; cessation receipt persistence failed. Preserve transport ${outputPath} and inspect the owning Repo.`,
		{ cause: primaryError },
	)
}

if (import.meta.vitest) {
	const { expect, test } = import.meta.vitest

	test('Grill cessation aggregation retains primary failure as cause', () => {
		const primaryError = new Error('terminal receipt failure'),
			persistenceError = new Error('held receipt failure'),
			aggregate = grillCessationPersistenceFailure(primaryError, persistenceError, 'request-1', '/repo/result')
		expect(aggregate.message).toBe(
			'Grill request-1 held; cessation receipt persistence failed. Preserve transport /repo/result and inspect the owning Repo.',
		)
		expect(aggregate.errors).toEqual([primaryError, persistenceError])
		expect(aggregate.errors[0]).toBe(primaryError)
		expect(aggregate.errors[1]).toBe(persistenceError)
		expect(aggregate.cause).toBe(primaryError)
	})
}
