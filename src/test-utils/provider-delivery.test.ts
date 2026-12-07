import { describe, expect, test } from 'vitest'

import { createGhDelivery, type GhRunner } from '../utils/gh-ops.ts'

function runner(respond: (args: string[]) => unknown) {
	const calls: string[][] = []
	const run: GhRunner = async (args) => {
		calls.push(args)
		return { ok: true, stdout: JSON.stringify(respond(args)), stderr: '' }
	}
	return { calls, run }
}

describe('S7 exact provider raw request/response boundary', () => {
	test('paginated feedback preserves IDs, edited bodies, bots, empty formal reviews and reply ancestry', async () => {
		const r = runner((args) => {
			if (args.at(-1)!.endsWith('/reviews'))
				return [
					[
						{
							id: 2,
							user: { login: 'reviewer', type: 'User' },
							body: '',
							state: 'CHANGES_REQUESTED',
							submitted_at: '2026-01-01T00:00:00Z',
							commit_id: 'a'.repeat(40),
						},
					],
				]
			if (args.at(-1)!.includes('/pulls/'))
				return [
					[
						{
							id: 1,
							user: { login: 'bot', type: 'Bot' },
							body: 'first',
							created_at: '2026-01-01T00:00:00Z',
							updated_at: '2026-01-02T00:00:00Z',
							path: 'file.ts',
							line: null,
						},
					],
					[{ id: 4, user: { login: 'manual' }, body: 'reply', in_reply_to_id: 1 }],
				]
			return [[{ id: 3, user: { login: 'same-account' }, body: 'manual', created_at: '2026-01-01T00:00:00Z' }]]
		})
		const feedback = await createGhDelivery(r.run).readFeedback('fixture/project', 11)
		expect(feedback).toHaveLength(4)
		expect(feedback.find((f) => f.kind === 'review')).toMatchObject({
			externalId: '2',
			content: '',
			state: 'CHANGES_REQUESTED',
		})
		expect(feedback.find((f) => f.externalId === '1')).toMatchObject({
			actorType: 'Bot',
			updatedAt: '2026-01-02T00:00:00Z',
		})
		expect(feedback.find((f) => f.externalId === '4')!.replyTo).toBe('1')
		expect(r.calls.every((call) => call.includes('--paginate') && call.includes('--slurp'))).toBe(true)
	})

	test('expected-head REST merge includes literal head and configured method, no expected-base fiction', async () => {
		const r = runner(() => ({ merged: true, sha: 'c'.repeat(40), message: 'merged' }))
		await createGhDelivery(r.run).mergeExactPr('fixture/project', 11, 'a'.repeat(40), 'rebase')
		expect(r.calls).toEqual([
			[
				'api',
				'-X',
				'PUT',
				'repos/fixture/project/pulls/11/merge',
				'-f',
				`sha=${'a'.repeat(40)}`,
				'-f',
				'merge_method=rebase',
			],
		])
	})

	test('failed exact observation and foreign PR target are not absence', async () => {
		const failure: GhRunner = async () => ({ ok: false, error: new Error('provider unavailable') })
		await expect(createGhDelivery(failure).readPr('fixture/project', 11)).rejects.toThrow(/provider unavailable/)
		const r = runner(() => ({
			number: 11,
			state: 'open',
			draft: false,
			merged: false,
			merge_commit_sha: null,
			merged_by: null,
			head: { ref: 'source', sha: 'a'.repeat(40), repo: { full_name: 'fixture/project' } },
			base: { ref: 'main', sha: 'b'.repeat(40), repo: { full_name: 'foreign/project' } },
			updated_at: '2026-01-01T00:00:00Z',
			html_url: 'https://example.test/11',
			mergeable: true,
		}))
		await expect(createGhDelivery(r.run).readPr('fixture/project', 11)).rejects.toThrow(
			/destination repository differs/,
		)
	})

	test('reply post and readback preserve exact repository and PR target', async () => {
		const r = runner(() => ({
			id: 88,
			body: 'response',
			issue_url: 'https://api.github.com/repos/fixture/project/issues/11',
		}))
		const delivery = createGhDelivery(r.run)
		expect(await delivery.postReply('fixture/project', 11, 'response')).toMatchObject({
			externalId: '88',
			body: 'response',
			repo: 'fixture/project',
			pullRequest: 11,
		})
		expect(await delivery.readReply('fixture/project', '88')).toMatchObject({
			externalId: '88',
			body: 'response',
			repo: 'fixture/project',
			pullRequest: 11,
		})
	})
	test.each([
		'https://api.github.com/repos/other/project/issues/11',
		'https://api.github.com/repos/fixture/project/issues/12',
		null,
	])('reply post refuses foreign or missing issue target %s', async (issueUrl) => {
		const r = runner(() => ({ id: 88, body: 'response', issue_url: issueUrl }))
		await expect(createGhDelivery(r.run).postReply('fixture/project', 11, 'response')).rejects.toThrow()
	})

	test('independent reply readback rejects foreign repo, missing target and substituted comment ID', async () => {
		for (const item of [
			{ id: 88, issue_url: 'https://api.github.com/repos/other/project/issues/11' },
			{ id: 88, issue_url: null },
			{ id: 89, issue_url: 'https://api.github.com/repos/fixture/project/issues/11' },
		]) {
			await expect(
				createGhDelivery(runner(() => ({ ...item, body: 'response' })).run).readReply('fixture/project', '88'),
			).rejects.toThrow()
		}
	})
	test('check pagination includes both pages and legacy statuses; truncated evidence refuses', async () => {
		const r = runner((args) =>
			args.at(-1)!.includes('check-runs')
				? [
						{
							total_count: 2,
							check_runs: [
								{ name: 'one', head_sha: 'a'.repeat(40), status: 'completed', conclusion: 'success' },
							],
						},
						{
							total_count: 2,
							check_runs: [
								{ name: 'two', head_sha: 'a'.repeat(40), status: 'completed', conclusion: 'neutral' },
							],
						},
					]
				: [[{ context: 'legacy', sha: 'a'.repeat(40), state: 'success' }]],
		)
		expect(await createGhDelivery(r.run).readChecks('fixture/project', 'a'.repeat(40))).toHaveLength(3)
		const truncated = runner(() => [{ total_count: 2, check_runs: [] }])
		await expect(createGhDelivery(truncated.run).readChecks('fixture/project', 'a'.repeat(40))).rejects.toThrow(
			/incomplete/,
		)
	})
	test('classic branch protection and rulesets both contribute mandatory checks/reviews', async () => {
		const r = runner((args) => {
			if (args.at(-1)!.endsWith('/protection'))
				return {
					required_status_checks: { contexts: ['classic-check'], checks: [{ context: 'app-check' }] },
					required_pull_request_reviews: { required_approving_review_count: 2 },
				}
			if (args.at(-1)!.includes('/rules/'))
				return [
					[
						{
							type: 'required_status_checks',
							parameters: { required_status_checks: [{ context: 'ruleset-check' }] },
						},
					],
				]
			return { name: 'main', protected: true }
		})
		expect(await createGhDelivery(r.run).readRules('fixture/project', 'main')).toEqual({
			queueRequired: false,
			requiredChecks: ['ruleset-check', 'classic-check', 'app-check'],
			requiredApprovals: 2,
		})
		expect(r.calls).toContainEqual(['api', 'repos/fixture/project/branches/main/protection'])
	})
	test('inaccessible classic protection never becomes no required checks', async () => {
		const run: GhRunner = async (args) =>
			args.at(-1)!.endsWith('/protection')
				? { ok: false, error: new Error('protected rules unavailable') }
				: {
						ok: true,
						stdout: JSON.stringify(args.includes('--paginate') ? [[]] : { name: 'main', protected: true }),
						stderr: '',
					}
		await expect(createGhDelivery(run).readRules('fixture/project', 'main')).rejects.toThrow(/unavailable/)
	})
})
