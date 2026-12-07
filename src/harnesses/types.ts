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
export type HarnessInstructionTransport =
	{ kind: 'argument'; flag: string } | { kind: 'environment'; name: string } | { kind: 'unsupported'; reason: string }

export type HarnessKind = 'claude' | 'codex' | 'pi' | 'hermes'
export type HarnessConfig = {
	[Kind in HarnessKind]: { type: Kind; model: string | null } & (Kind extends 'hermes'
		? { profile: string | null }
		: Record<never, never>)
}[HarnessKind]

export interface HarnessAdapter {
	readonly name: HarnessKind
	readonly defaultModel: string
	spawnPrint(args: HarnessSpawnPrintArgs): Promise<HarnessSpawnHandle>
	spawnInteractive(args: HarnessSpawnInteractiveArgs): Promise<HarnessSpawnHandle>
	detectVersion(): Promise<HarnessVersionInfo>
}

export interface ConfiguredHarness {
	readonly name: HarnessKind
	spawnPrint(args: HarnessRuntimePrintArgs): Promise<HarnessSpawnHandle>
	spawnInteractive(args: HarnessRuntimeInteractiveArgs): Promise<HarnessSpawnHandle>
	detectVersion(): Promise<HarnessVersionInfo>
}
