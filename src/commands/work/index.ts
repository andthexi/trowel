import { getStorage } from '../../storages/registry.ts'
import { runConfiguredWorkflow } from '../../work/runtime.ts'
import { loadCommandBase } from '../runtime.ts'

async function dispatchWork(
	store: Parameters<typeof runConfiguredWorkflow>[0],
	id: string | undefined,
	opts: { loop?: boolean },
	stdout: (s: string) => void,
): Promise<void> {
	await runConfiguredWorkflow(store, { mode: 'work', changeId: id, loop: opts.loop }, stdout)
}

export async function changeWork(id: string | undefined, opts: { loop?: boolean }): Promise<void> {
	try {
		const base = await loadCommandBase('change work')
		const store = await getStorage(base.config.storage, base.projectRoot, base.projectRoot)
		try {
			await dispatchWork(store, id, opts, (s) => {
				process.stdout.write(s)
			})
		} finally {
			await store.close()
		}
	} catch (e) {
		process.stderr.write(`trowel change work: ${(e as Error).message}\n`)
		process.exit(1)
	}
}
