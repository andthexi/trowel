import { readFileSync } from 'node:fs'
import { readFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

export type Role = 'implement' | 'audit' | 'review'
export type WorkflowPromptRole =
	Role | 'classifier' | 'failure-classify' | 'revision-plan' | 'conflict-resolve' | 'environment-repair'
export type PromptName = WorkflowPromptRole | 'start-change' | 'lane'

const PROMPTS_DIR = path.dirname(fileURLToPath(import.meta.url))
const GRILL_PROCESS = 'grill-process.md'
const EXTERNAL_MODE = 'external-grilling.md'
const EXTERNAL_HANDOFF = 'grill-handoff.md'
const NATIVE_HANDOFF = 'start-change-handoff.md'

export async function loadPrompt(name: PromptName): Promise<string> {
	if (name === 'start-change') {
		const host = await readPrompt('start-change')
		const process = await readPromptFile(GRILL_PROCESS)
		const handoff = await readPromptFile(NATIVE_HANDOFF)
		return `[Managed Grill mode]\n\n${host.trim()}\n\n${process.trim()}\n\n${handoff.trim()}\n`
	}
	return readPrompt(name === 'classifier' ? 'failure-classify' : name)
}

export function loadExternalGrilling(): string {
	const mode = readPromptSync(EXTERNAL_MODE).trim()
	const process = readPromptSync(GRILL_PROCESS).trim()
	const handoff = readPromptSync(EXTERNAL_HANDOFF).trim()
	return `${mode}\n\n${process}\n\n${handoff}\n`
}

async function readPrompt(name: string): Promise<string> {
	return readPromptFile(`${name}.md`)
}

async function readPromptFile(fileName: string): Promise<string> {
	const filePath = path.join(PROMPTS_DIR, fileName)
	try {
		return await readFile(filePath, 'utf8')
	} catch (error) {
		throw new Error(`Prompt template not found: ${filePath}: ${(error as Error).message}`, { cause: error })
	}
}

function readPromptSync(fileName: string): string {
	const filePath = path.join(PROMPTS_DIR, fileName)
	try {
		return readFileSync(filePath, 'utf8')
	} catch (error) {
		throw new Error(`Prompt template not found: ${filePath}: ${(error as Error).message}`, { cause: error })
	}
}
