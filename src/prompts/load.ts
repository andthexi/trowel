import { readFile } from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

export type Role = 'implement' | 'audit' | 'review'
export type WorkflowPromptRole = Role | 'classifier' | 'failure-classify' | 'revision-plan' | 'conflict-resolve' | 'environment-repair'
export type PromptName = WorkflowPromptRole | 'start-change' | 'lane'

const PROMPTS_DIR = path.dirname(fileURLToPath(import.meta.url))

export async function loadPrompt(name: PromptName): Promise<string> {
	const fileName = name === 'classifier' ? 'failure-classify' : name
	const filePath = path.join(PROMPTS_DIR, `${fileName}.md`)
	try {
		return await readFile(filePath, 'utf8')
	} catch (error) {
		throw new Error(`Prompt template not found: ${filePath}: ${(error as Error).message}`)
	}
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('loadPrompt', () => {
		test('loads distinct role report prompts with no host-binding or lifecycle authority', async () => {
			for (const role of ['failure-classify', 'revision-plan', 'conflict-resolve', 'environment-repair'] as const) {
				const prompt = await loadPrompt(role)
				expect(prompt).toContain('report.json')
				expect(prompt).toContain('Do not choose or change')
				expect(prompt).not.toMatch(/\{\{.+?\}\}/)
			}
		})
		test('returns the implement prompt verbatim', async () => {
			const out = await loadPrompt('implement')
			expect(out).toContain('You are running in the Trowel-owned workspace as the **Implementer**')
			expect(out).not.toMatch(/\{\{.+?\}\}/)
		})

		test('audit and review prompts load verbatim', async () => {
			const audit = await loadPrompt('audit')
			expect(audit.length).toBeGreaterThan(0)
			expect(audit).not.toMatch(/\{\{.+?\}\}/)

			const review = await loadPrompt('review')
			expect(review.length).toBeGreaterThan(0)
			expect(review).not.toMatch(/\{\{.+?\}\}/)
		})

		test('start-change prompt loads and contains slice granularity and implementation-detail guidance', async () => {
			const start = await loadPrompt('start-change')
			expect(start.length).toBeGreaterThan(0)
			expect(start).toContain('small, reviewable chunk')
			expect(start).toContain('independently reviewable chunk')
			expect(start).toContain('split broad or mixed-purpose slices')
			expect(start).toContain('implementation-detail decision table')
			expect(start).toContain('clear signal')
			expect(start).toContain('zero-decision confirmation')
		})

		test('lane prompt loads and contains the confirmation gates', async () => {
			const lane = await loadPrompt('lane')
			expect(lane).toContain('Trowel Lane')
			expect(lane).toContain('Proceed with inline implementation in this lane?')
			expect(lane).toContain('human in the loop')
			expect(lane).toContain('Never commit automatically')
			expect(lane).toContain('small, reviewable chunks')
			expect(lane).toContain('implementation-detail decision table')
			expect(lane).toContain('resume from that state instead of restarting the concept grill')
			expect(lane).toContain('If the user accepts the chunk, that acceptance includes approval to commit')
			expect(lane).toContain('continue to the next chunk')
			expect(lane).toContain('will refuse while the Lane worktree is dirty')
			expect(lane).toContain('merge-compatible with its captured Target branch')
			expect(lane).toContain('git merge-tree --write-tree --messages --name-only <targetBranch> HEAD')
			expect(lane).toContain('do not suggest closing yet')
			expect(lane).toContain('git merge --no-ff --no-commit <targetBranch>')
			expect(lane).toContain("squash the Lane's per-chunk commits")
		})

		test('throws with a useful message when the template is missing', async () => {
			await expect(loadPrompt('missing' as PromptName)).rejects.toThrow(/Prompt template not found/)
		})
	})
}
