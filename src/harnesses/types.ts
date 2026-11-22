import type { ChildProcess } from 'node:child_process'
import type { Writable } from 'node:stream'

export type HarnessSpawnPrintArgs = {
	model: string | null
	profile?: string | null
	prompt: string
	cwd: string
	logStream: Writable
}

export type HarnessSpawnInteractiveArgs = {
	model: string | null
	profile?: string | null
	systemPrompt: string
	cwd: string
	initialPrompt?: string
}

export type HarnessSpawnHandle = {
	child: ChildProcess
	waitForExit: Promise<number>
}

export type HarnessVersionInfo = {
	installed: boolean
	version?: string
}

export type HarnessRuntimePrintArgs = Omit<HarnessSpawnPrintArgs, 'model' | 'profile'>
export type HarnessRuntimeInteractiveArgs = Omit<HarnessSpawnInteractiveArgs, 'model' | 'profile'>

export type HarnessKind = 'claude' | 'codex' | 'pi' | 'hermes'
export type HarnessConfig = {
	type: string
	claude: { model: string | null }
	codex: { model: string | null }
	pi: { model: string | null }
	hermes: { model: string | null; profile: string | null }
}

export interface HarnessAdapter {
	readonly name: string
	readonly defaultModel: string
	spawnPrint(args: HarnessSpawnPrintArgs): Promise<HarnessSpawnHandle>
	spawnInteractive(args: HarnessSpawnInteractiveArgs): Promise<HarnessSpawnHandle>
	detectVersion(): Promise<HarnessVersionInfo>
}

export interface ConfiguredHarness {
	readonly name: string
	spawnPrint(args: HarnessRuntimePrintArgs): Promise<HarnessSpawnHandle>
	spawnInteractive(args: HarnessRuntimeInteractiveArgs): Promise<HarnessSpawnHandle>
	detectVersion(): Promise<HarnessVersionInfo>
}
