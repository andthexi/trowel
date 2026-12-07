import { readFile } from 'node:fs/promises'

import { describe, test, expect } from 'vitest'

import { loadExternalGrilling, loadPrompt, type PromptName } from './load.ts'

const managedMode = '[Managed Grill mode]'
const sharedStart = '## Shared Grill process'
const firstStage = '## Step 1 — orient yourself before asking anything'
const externalMode = '# External discussion mode'
const sharedOutcomeShape = '**Grill outcome shapes**'
const externalHandoff = '## External handoff'
const nativeHandoff = "## Step 11 — Write the host's unique Final outcome transport and signal exit"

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

	test('managed and external Grill compose one shared process with mode-specific handoffs', async () => {
		const start = await loadPrompt('start-change')
		const external = loadExternalGrilling()
		const [host, process, managedHandoffText, framing, externalHandoffText] = await Promise.all([
			readFile(new URL('./start-change.md', import.meta.url), 'utf8'),
			readFile(new URL('./grill-process.md', import.meta.url), 'utf8'),
			readFile(new URL('./start-change-handoff.md', import.meta.url), 'utf8'),
			readFile(new URL('./external-grilling.md', import.meta.url), 'utf8'),
			readFile(new URL('./grill-handoff.md', import.meta.url), 'utf8'),
		])
		const sharedBody = process.trim()
		const nativeExpected = [managedMode, host.trim(), sharedBody, managedHandoffText.trim()].join('\n\n') + '\n'
		const externalExpected = [framing.trim(), sharedBody, externalHandoffText.trim()].join('\n\n') + '\n'

		expect(start).toBe(nativeExpected)
		expect(external).toBe(externalExpected)
		expect(start.split(sharedBody).length - 1).toBe(1)
		expect(external.split(sharedBody).length - 1).toBe(1)
		expect(start).not.toContain('Do not finalize or write an outcome before concept and implementation decisions')
		expect(start.indexOf(managedMode)).toBeGreaterThanOrEqual(0)
		expect(start.indexOf(sharedStart)).toBeGreaterThan(start.indexOf(managedMode))
		expect(external.indexOf(externalMode)).toBe(0)
		expect(external.indexOf(sharedStart)).toBeGreaterThan(external.indexOf(externalMode))
		expect(external.slice(0, external.indexOf(sharedStart)).trim()).toBe(framing.trim())
		expect(start.indexOf(firstStage)).toBeLessThan(start.indexOf(nativeHandoff))
		expect(start.indexOf('## Step 10 — Slice body template')).toBeLessThan(start.indexOf(nativeHandoff))
		expect(start.indexOf(sharedOutcomeShape)).toBeGreaterThan(start.indexOf('## Step 10 — Slice body template'))
		expect(start.indexOf(nativeHandoff)).toBeGreaterThan(start.indexOf(sharedOutcomeShape))
		expect(start).toContain('You are inside a `trowel change start` managed orchestration session.')
		expect(start).toContain('Never run `gh`, `git push`, `git commit`, `git checkout`, `git branch`')
		expect(start).toContain('Source writes are allowed only under `CONTEXT.md`')
		expect(start).toContain('The host supplies a temporary unique Final outcome transport')
		expect(start).toContain('The owning Equipped Repo—not a result file—is authoritative')
		expect(start).toContain('host-supplied Final outcome transport path')
		expect(start).toContain("ready — exit when you're done")
		expect(start).not.toContain(externalMode)
		expect(start).not.toContain('The complete creation spec is approved')
		expect(start).toContain('clear signal')
		expect(start).toContain('zero-decision confirmation')

		expect(external).toContain(externalMode)
		expect(external).toContain(externalHandoff)
		expect(external).toContain('complete JSON object as one argument or raw stdin, never both')
		expect(external).not.toContain('A verified existing-Change specification is not submitted as')
		expect(external).toContain('already separately authorized and the complete specification is approved')
		expect(external).not.toContain('already authorized to create a Change')
		expect(external).not.toContain('Final outcome transport')
		expect(external).not.toContain("ready — exit when you're done")
		expect(external).toContain('creating a Change does not authorize Work or Ship')
		expect(external).toContain('## Step 1 — orient yourself before asking anything')
		expect(external.indexOf(externalHandoff)).toBeGreaterThan(external.indexOf(sharedOutcomeShape))
		expect(external.endsWith(externalHandoffText.trim() + '\n')).toBe(true)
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
