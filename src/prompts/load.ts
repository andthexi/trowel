import { readFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

export type Role = 'implement' | 'audit' | 'review'
export type WorkflowPromptRole =
	Role | 'classifier' | 'failure-classify' | 'revision-plan' | 'conflict-resolve' | 'environment-repair'
export type PromptName = WorkflowPromptRole | 'start-change' | 'lane'

const PROMPTS_DIR = path.dirname(fileURLToPath(import.meta.url))

export async function loadPrompt(name: PromptName): Promise<string> {
	const fileName = name === 'classifier' ? 'failure-classify' : name
	const filePath = path.join(PROMPTS_DIR, `${fileName}.md`)
	try {
		return await readFile(filePath, 'utf8')
	} catch (error) {
		throw new Error(`Prompt template not found: ${filePath}: ${(error as Error).message}`, { cause: error })
	}
}
