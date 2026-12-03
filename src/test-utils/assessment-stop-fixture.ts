import { ChildProcess } from 'node:child_process'
import { writeFile } from 'node:fs/promises'

import type { CandidateRecord, OperationRecord, ResourceRecord } from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { runConfiguredAssessment } from '../work/assessment-policy.ts'
import { recoverMechanicalExecution } from '../work/mechanical-recovery.ts'

const input = JSON.parse(process.argv[2]!) as {
	identity: WorkflowStore['identity']
	projectRoot: string
	operation: OperationRecord
	candidate: CandidateRecord
	resource: ResourceRecord
	executionId: string
	planId: string
	resultPath: string
	mode: 'assessment' | 'mechanical' | 'mechanical-drain'
}
const store = await WorkflowStore.open(input.identity)
const git = createRepoGit(input.projectRoot)
let signals = 0,
	launches = 0
let drainListeners: number | null = null,
	helperClosed = false
const prototype = ChildProcess.prototype as unknown as { spawn(this: ChildProcess, options: unknown): unknown }
const spawn = prototype.spawn
if (input.mode === 'mechanical-drain')
	prototype.spawn = function (options) {
		const result = spawn.call(this, options)
		if (this.spawnargs.includes('--input-type=module') && this.spawnargs.includes('-e')) {
			const helper = this,
				end = helper.stdin!.end.bind(helper.stdin!)
			helper.once('close', () => {
				helperClosed = true
			})
			helper.stdin!.end = ((...args: Parameters<typeof end>) => {
				drainListeners = process.listenerCount('SIGINT')
				void interrupt().then(() => end(...args))
				return helper.stdin!
			}) as typeof end
		}
		return result
	}

async function interrupt() {
	const timer = setInterval(() => {}, 100)
	try {
		const delivered = new Promise<void>((resolve) => process.once('SIGINT', resolve))
		process.kill(process.pid, 'SIGINT')
		await delivered
		signals++
	} finally {
		clearInterval(timer)
	}
}

try {
	const listeners = process.listenerCount('SIGINT')
	let result: unknown = null,
		error: string | null = null
	if (input.mode === 'assessment') {
		try {
			result = await runConfiguredAssessment({
				store,
				git,
				projectRoot: input.projectRoot,
				operation: input.operation,
				candidate: input.candidate,
				resource: input.resource,
				role: 'audit',
				runRole: async () => {
					await interrupt()
					return { exitCode: 0, raw: '{"result":"pass","summary":"Stopped","findings":[]}' }
				},
			})
		} catch (caught) {
			error = caught instanceof Error ? caught.message : String(caught)
		}
	} else {
		if (input.mode === 'mechanical') {
			const original = store.admitFailureAttempt.bind(store)
			store.admitFailureAttempt = async (...args) => {
				const admitted = await original(...args)
				await interrupt()
				return admitted
			}
		}
		result = await recoverMechanicalExecution({
			store,
			git,
			projectRoot: input.projectRoot,
			operation: input.operation,
			executionId: input.executionId,
			resourceId: input.resource.id,
			planId: input.planId,
			instructions: 'Retry.',
			commitCount: async () => 0,
			buildLaunch: () => async () => {
				launches++
				throw new Error('Stopped retry must not launch')
			},
			runRole: async () => {
				throw new Error('Stopped retry must not assess')
			},
		})
	}
	await writeFile(
		input.resultPath,
		JSON.stringify({
			result,
			error,
			signals,
			launches,
			listenersBefore: listeners,
			listenersAfter: process.listenerCount('SIGINT'),
			drainListeners,
			helperClosed,
		}),
	)
} finally {
	prototype.spawn = spawn
	await store.close()
}
