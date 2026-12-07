import { v } from 'valleyed'

import type { ShipMergeMethod } from '../storages/types.ts'
import { validateJson } from './parse-json.ts'
import { parseSemver, tryExec, type ShellResult } from './shell.ts'

/**
 * Single canonical surface for every `gh` operation trowel performs. Parallel
 * to `GitOps` (`src/utils/git-ops.ts`): callers consume named typed methods,
 * tests stub a partial `GhOps` rather than mocking arg arrays.
 */

export type GhRunner = (args: string[]) => Promise<ShellResult>

type VersionInfo = { installed: boolean; version?: string }

export type IssueState = 'open' | 'closed'

export type IssueSummary = {
	number: number
	title: string
	createdAt: string
	body: string
	state: IssueState
	closedAt: string | null
}

export type IssueRecord = {
	internalId: number
	number: number
	title: string
	state: IssueState
	body: string
	createdAt: string
	closedAt?: string | null
}

export type CreatedIssue = {
	number: number
	internalId: number
	title: string
	url: string
}

export type CreatedPr = {
	number: number
	headRefName: string
	isDraft: boolean
	url: string
}

type ApiIssue = {
	id: number
	number: number
	title: string
	state: IssueState
	body: string | null
	created_at?: string
	closed_at?: string | null
	html_url?: string
}

type ApiPull = {
	number: number
	state: string
	draft?: boolean
	html_url?: string
	head?: { ref?: string }
}

type ApiReview = {
	user: { login: string }
	submitted_at: string
	body: string
	state: 'COMMENTED' | 'CHANGES_REQUESTED' | 'APPROVED'
}

type ApiIssueComment = {
	user: { login: string }
	created_at: string
	body: string
}

/**
 * Raw shape returned by the `repos/{owner}/{repo}/issues/{n}/sub_issues` endpoint.
 * Exposed as the GhOps boundary type so callers can map to their own domain shape.
 */
export type RawSubIssue = {
	number: number
	title: string
	body: string
	state: IssueState
	closed_at?: string | null
	closedAt?: string | null
	labels: Array<{ name: string }>
	issue_dependencies_summary?: { total_blocked_by?: number }
}

export type BlockerEntry = { id: number; number: number }

export type PrSummary = {
	number: number
	headRefName: string
	isDraft: boolean
	url?: string
	labels?: Array<{ name: string }>
	reviewDecision?: 'CHANGES_REQUESTED' | 'APPROVED' | 'REVIEW_REQUIRED' | string | null
}

export type PrMergeabilityFacts = {
	state: 'OPEN' | 'CLOSED' | 'MERGED' | string
	isDraft: boolean
	mergeable?: 'MERGEABLE' | 'CONFLICTING' | 'UNKNOWN' | string | null
	mergeStateStatus?:
		'CLEAN' | 'DIRTY' | 'UNKNOWN' | 'BLOCKED' | 'BEHIND' | 'UNSTABLE' | 'DRAFT' | 'HAS_HOOKS' | string | null
}

export type LineCommentRaw = {
	user: { login: string }
	created_at: string
	body: string
	path: string
	line: number
}

export type ReviewRaw = {
	author: { login: string }
	submittedAt: string
	body: string
	state: 'COMMENTED' | 'CHANGES_REQUESTED' | 'APPROVED'
}

export type ThreadCommentRaw = {
	author: { login: string }
	createdAt: string
	body: string
}

const providerRepoPipe = v
	.string()
	.pipe(v.custom((value) => /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(value), 'must be an exact owner/repository'))
const providerNumberPipe = v.number().pipe(v.int()).pipe(v.gte(1))
const providerShaPipe = v
	.string()
	.pipe(v.custom((value) => /^[0-9a-f]{40}$/.test(value), 'must be a complete provider commit SHA'))
const providerMergeResultPipe = v.discriminate((value: Record<string, unknown>) => String(value.merged), {
	true: v.object({ merged: v.is(true as const), sha: providerShaPipe, message: v.string() }),
	false: v.object({
		merged: v.is(false as const),
		sha: v.defaults(v.nullable(providerShaPipe), null),
		message: v.string(),
	}),
})
const providerUserPipe = v.object({ login: v.string(), type: v.optional(v.string()) })
const providerRefPipe = v.object({
	ref: v.string(),
	sha: providerShaPipe,
	repo: v.object({ full_name: providerRepoPipe }),
})
const deliveryPrPipe = v.object({
	number: providerNumberPipe,
	state: v.in(['open', 'closed'] as const),
	draft: v.boolean(),
	merged: v.boolean(),
	merge_commit_sha: v.nullable(providerShaPipe),
	merged_by: v.nullable(providerUserPipe),
	head: providerRefPipe,
	base: providerRefPipe,
	updated_at: v.string(),
	html_url: v.string(),
	mergeable: v.nullable(v.boolean()),
})
const deliveryFeedbackPipe = v.object({
	id: providerNumberPipe,
	user: providerUserPipe,
	body: v.nullable(v.string()),
	created_at: v.optional(v.string()),
	updated_at: v.optional(v.string()),
	submitted_at: v.optional(v.nullable(v.string())),
	state: v.optional(v.string()),
	commit_id: v.optional(v.nullable(providerShaPipe)),
	path: v.optional(v.string()),
	line: v.optional(v.nullable(v.number())),
	in_reply_to_id: v.optional(providerNumberPipe),
})
export type DeliveryPr = {
	repo: string
	number: number
	state: 'open' | 'closed' | 'merged'
	draft: boolean
	head: string
	base: string
	sourceBranch: string
	destinationBranch: string
	sourceRepo: string
	destinationRepo: string
	mergeCommit: string | null
	mergedBy: string | null
	updatedAt: string
	url: string
	mergeable: boolean | null
}
export type DeliveryFeedback = {
	kind: 'line' | 'review' | 'thread'
	externalId: string
	author: string
	actorType: string
	content: string
	state: string
	createdAt: string | null
	updatedAt: string | null
	commit: string | null
	path: string | null
	line: number | null
	replyTo: string | null
}
export type DeliveryRules = { queueRequired: boolean; requiredChecks: string[]; requiredApprovals: number }
export type DeliveryCheck = { name: string; head: string; status: string; conclusion: string | null }
export type DeliveryReply = { externalId: string; body: string; repo: string; pullRequest: number }
export type GhDeliveryOps = {
	readPr(repo: string, number: number): Promise<DeliveryPr>
	createDraftPr(
		repo: string,
		args: { title: string; body: string; sourceBranch: string; destinationBranch: string },
	): Promise<DeliveryPr>
	setPrDraft(repo: string, number: number, draft: boolean): Promise<DeliveryPr>
	readFeedback(repo: string, number: number): Promise<DeliveryFeedback[]>
	readRules(repo: string, branch: string): Promise<DeliveryRules>
	readChecks(repo: string, head: string): Promise<DeliveryCheck[]>
	mergeExactPr(
		repo: string,
		number: number,
		head: string,
		method: ShipMergeMethod,
	): Promise<{ merged: true; sha: string; message: string } | { merged: false; sha: string | null; message: string }>
	postReply(repo: string, number: number, body: string): Promise<DeliveryReply>
	readReply(repo: string, externalId: string): Promise<DeliveryReply>
}

/** Exact S7 provider boundary; unknown reads throw, no human approval inferred. */
export function createGhDelivery(runner: GhRunner = (args) => tryExec('gh', args)): GhDeliveryOps {
	async function call(args: string[]) {
		const result = await runner(args)
		if (!result.ok) throw result.error
		return result.stdout
	}
	function repoPath(repo: string) {
		return `repos/${validateJson(providerRepoPipe, JSON.stringify(repo), 'Provider repository')}`
	}
	function replyFromRaw(repo: string, raw: string): DeliveryReply {
		const item = validateJson(
			v.object({
				id: providerNumberPipe,
				body: v.string(),
				issue_url: v
					.string()
					.pipe(
						v.custom(
							(s) =>
								/^https:\/\/[^/?#@]+\/(?:api\/v3\/)?repos\/[^/?#]+\/[^/?#]+\/issues\/[1-9][0-9]*$/.test(
									s,
								),
							'must be an exact provider issue URL',
						),
					),
			}),
			raw,
			'Reply target readback',
		)
		const parts = new URL(item.issue_url).pathname.split('/'),
			offset = parts.indexOf('repos')
		const target = validateJson(
			v.object({ repo: providerRepoPipe, pullRequest: providerNumberPipe }),
			JSON.stringify({
				repo: `${parts[offset + 1]}/${parts[offset + 2]}`,
				pullRequest: Number(parts[offset + 4]),
			}),
			'Reply target identity',
		)
		if (target.repo !== repo) throw new Error('Reply readback repository differs.')
		return { externalId: String(item.id), body: item.body, ...target }
	}
	function numberValue(number: number) {
		return validateJson(providerNumberPipe, JSON.stringify(number), 'Provider PR number')
	}
	function readPrValue(repo: string, json: string): DeliveryPr {
		const pr = validateJson(deliveryPrPipe, json, 'Exact provider PR readback')
		if (pr.base.repo.full_name !== repo)
			throw new Error('Provider PR destination repository differs from requested repository.')
		return {
			repo,
			number: pr.number,
			state: pr.merged ? 'merged' : pr.state,
			draft: pr.draft,
			head: pr.head.sha,
			base: pr.base.sha,
			sourceBranch: pr.head.ref,
			destinationBranch: pr.base.ref,
			sourceRepo: pr.head.repo.full_name,
			destinationRepo: pr.base.repo.full_name,
			mergeCommit: pr.merge_commit_sha,
			mergedBy: pr.merged_by?.login ?? null,
			updatedAt: pr.updated_at,
			url: pr.html_url,
			mergeable: pr.mergeable,
		}
	}
	async function readPr(repo: string, number: number) {
		const pr = readPrValue(repo, await call(['api', `${repoPath(repo)}/pulls/${numberValue(number)}`]))
		if (pr.number !== number) throw new Error('Provider returned a different PR number.')
		return pr
	}
	async function pages(endpoint: string): Promise<unknown[]> {
		const json = await call(['api', '--paginate', '--slurp', endpoint])
		return validateJson(v.or([v.array(v.array(v.any())), v.array(v.any())]), json, 'Provider page envelope').flat()
	}
	return {
		readPr,
		async createDraftPr(repo, args) {
			const pr = readPrValue(
				repo,
				await call([
					'api',
					'-X',
					'POST',
					`${repoPath(repo)}/pulls`,
					'-f',
					`title=${args.title}`,
					'-f',
					`body=${args.body}`,
					'-f',
					`head=${args.sourceBranch}`,
					'-f',
					`base=${args.destinationBranch}`,
					'-F',
					'draft=true',
				]),
			)
			return readPr(repo, pr.number)
		},
		async setPrDraft(repo, number, draft) {
			const node = validateJson(
				v.object({ node_id: v.string(), number: providerNumberPipe }),
				await call(['api', `${repoPath(repo)}/pulls/${numberValue(number)}`]),
				'PR node identity',
			)
			if (node.number !== number) throw new Error('Draft transition PR identity differs.')
			const mutation = draft ? 'convertPullRequestToDraft' : 'markPullRequestReadyForReview'
			await call([
				'api',
				'graphql',
				'-f',
				`query=mutation($id:ID!){${mutation}(input:{pullRequestId:$id}){pullRequest{id}}}`,
				'-f',
				`id=${node.node_id}`,
			])
			const pr = await readPr(repo, number)
			if (pr.draft !== draft)
				throw new Error('Draft transition readback is unknown; do not repeat automatically.')
			return pr
		},
		async readFeedback(repo, number) {
			const root = repoPath(repo),
				n = numberValue(number)
			const groups = await Promise.all([
				pages(`${root}/pulls/${n}/comments`),
				pages(`${root}/pulls/${n}/reviews`),
				pages(`${root}/issues/${n}/comments`),
			])
			return groups.flatMap((group, index) =>
				group.map((raw) => {
					const item = validateJson(
						deliveryFeedbackPipe,
						JSON.stringify(raw),
						'Provider feedback identity/version',
					)
					return {
						kind: (['line', 'review', 'thread'] as const)[index]!,
						externalId: String(item.id),
						author: item.user.login,
						actorType: item.user.type ?? 'User',
						content: item.body ?? '',
						state: item.state ?? 'COMMENTED',
						createdAt: item.created_at ?? item.submitted_at ?? null,
						updatedAt: item.updated_at ?? item.submitted_at ?? item.created_at ?? null,
						commit: item.commit_id ?? null,
						path: item.path ?? null,
						line: item.line ?? null,
						replyTo: item.in_reply_to_id ? String(item.in_reply_to_id) : null,
					}
				}),
			)
		},
		async readRules(repo, branch) {
			const raw = await pages(`${repoPath(repo)}/rules/branches/${encodeURIComponent(branch)}`)
			const target = validateJson(
				v.object({ name: v.string(), protected: v.boolean() }),
				await call(['api', `${repoPath(repo)}/branches/${encodeURIComponent(branch)}`]),
				'Classic branch target',
			)
			if (target.name !== branch) throw new Error('Classic branch protection target differs.')
			const classic = target.protected
				? validateJson(
						v.object({
							required_status_checks: v.nullable(
								v.object({
									contexts: v.array(v.string()),
									checks: v.optional(v.array(v.object({ context: v.string() }))),
								}),
							),
							required_pull_request_reviews: v.nullable(
								v.object({ required_approving_review_count: v.number().pipe(v.int()).pipe(v.gte(0)) }),
							),
						}),
						await call(['api', `${repoPath(repo)}/branches/${encodeURIComponent(branch)}/protection`]),
						'Classic branch protection',
					)
				: null
			const rules = raw.map((r) =>
				validateJson(
					v.object({
						type: v.string(),
						parameters: v.optional(
							v.object({
								required_status_checks: v.optional(v.array(v.object({ context: v.string() }))),
								required_approving_review_count: v.optional(v.number().pipe(v.int()).pipe(v.gte(0))),
							}),
						),
					}),
					JSON.stringify(r),
					'Repository rules',
				),
			)
			return {
				queueRequired: rules.some((r) => r.type === 'merge_queue'),
				requiredChecks: [
					...new Set([
						...rules.flatMap((r) => r.parameters?.required_status_checks?.map((c) => c.context) ?? []),
						...(classic?.required_status_checks?.contexts ?? []),
						...(classic?.required_status_checks?.checks?.map((c) => c.context) ?? []),
					]),
				],
				requiredApprovals: Math.max(
					classic?.required_pull_request_reviews?.required_approving_review_count ?? 0,
					...rules.map((r) => r.parameters?.required_approving_review_count ?? 0),
				),
			}
		},
		async readChecks(repo, head) {
			const sha = validateJson(providerShaPipe, JSON.stringify(head), 'Provider check head')
			const raw = await call([
				'api',
				'--paginate',
				'--slurp',
				`${repoPath(repo)}/commits/${sha}/check-runs?per_page=100`,
			])
			const envelopes = validateJson(
				v.array(
					v.object({
						total_count: v.number(),
						check_runs: v.array(
							v.object({
								name: v.string(),
								head_sha: providerShaPipe,
								status: v.string(),
								conclusion: v.nullable(v.string()),
							}),
						),
					}),
				),
				raw,
				'Provider checks',
			)
			const checks = envelopes.flatMap((e) => e.check_runs)
			if (envelopes.length === 0 || envelopes.some((e) => e.total_count !== checks.length))
				throw new Error('Provider checks incomplete; merge held.')
			const statuses = await pages(`${repoPath(repo)}/commits/${sha}/statuses?per_page=100`)
			return [
				...checks.map((c) => ({ name: c.name, head: c.head_sha, status: c.status, conclusion: c.conclusion })),
				...statuses.map((rawStatus) => {
					const s = validateJson(
						v.object({ context: v.string(), state: v.string(), sha: providerShaPipe }),
						JSON.stringify(rawStatus),
						'Commit status',
					)
					return {
						name: s.context,
						head: s.sha,
						status: s.state === 'pending' ? 'pending' : 'completed',
						conclusion: s.state,
					}
				}),
			]
		},
		async mergeExactPr(repo, number, head, method) {
			const sha = validateJson(providerShaPipe, JSON.stringify(head), 'Expected merge head')
			return validateJson(
				providerMergeResultPipe,
				await call([
					'api',
					'-X',
					'PUT',
					`${repoPath(repo)}/pulls/${numberValue(number)}/merge`,
					'-f',
					`sha=${sha}`,
					'-f',
					`merge_method=${method}`,
				]),
				'Provider merge result',
			)
		},
		async postReply(repo, number, body) {
			const item = replyFromRaw(
				repo,
				await call([
					'api',
					'-X',
					'POST',
					`${repoPath(repo)}/issues/${numberValue(number)}/comments`,
					'-f',
					`body=${body}`,
				]),
			)
			if (item.pullRequest !== number || item.body !== body)
				throw new Error('Posted reply target or body differs.')
			return item
		},
		async readReply(repo, externalId) {
			const id = validateJson(
				v.string().pipe(v.custom((s) => /^[1-9][0-9]*$/.test(s), 'must be a provider comment ID')),
				JSON.stringify(externalId),
				'Reply identity',
			)
			const item = replyFromRaw(repo, await call(['api', `${repoPath(repo)}/issues/comments/${id}`]))
			if (item.externalId !== id) throw new Error('Reply readback returned a different identity.')
			return item
		},
	}
}

export type GhOps = {
	// Environment
	detectVersion(): Promise<VersionInfo>
	isAuthenticated(): Promise<boolean>

	// Issues
	createIssue(opts: { title: string; body: string; labels?: string[] }): Promise<CreatedIssue>
	viewIssue(issueNumber: number): Promise<IssueRecord>
	listIssues(opts: { label: string; state: 'open' | 'closed' | 'all' }): Promise<IssueSummary[]>
	closeIssue(issueNumber: number, opts?: { comment?: string }): Promise<void>
	reopenIssue(issueNumber: number): Promise<void>
	editIssueBody(issueNumber: number, body: string): Promise<void>
	editIssueLabels(issueNumber: number, opts: { add?: string[]; remove?: string[] }): Promise<void>

	// Sub-issues & blocker deps
	listSubIssues(issueNumber: number): Promise<RawSubIssue[]>
	addSubIssue(issueNumber: number, internalId: number): Promise<void>
	listBlockedBy(issueNumber: number): Promise<BlockerEntry[]>
	addBlockedBy(issueNumber: number, internalId: number): Promise<void>
	removeBlockedBy(issueNumber: number, internalId: number): Promise<void>

	// PRs
	createPr(opts: { title: string; head: string; base: string; body: string }): Promise<CreatedPr>
	findPrNumberByHead(head: string): Promise<number>
	listOpenPrs(opts?: { base?: string }): Promise<PrSummary[]>
	/**
	 * Look up the most recent PR for `head` regardless of state. Returns null when no PR exists.
	 * Used by state computation to detect that a Close-out PR has been merged on GitHub.
	 */
	findAnyPrByHead(head: string): Promise<{
		number: number
		state: 'OPEN' | 'CLOSED' | 'MERGED'
		isDraft?: boolean
		labels?: Array<{ name: string }>
		reviewDecision?: 'CHANGES_REQUESTED' | 'APPROVED' | 'REVIEW_REQUIRED' | string | null
	} | null>
	viewPrMergeability(prNumber: number): Promise<PrMergeabilityFacts>
	closePr(prNumber: number, opts?: { comment?: string }): Promise<void>
	mergePr(prNumber: number, method: ShipMergeMethod): Promise<void>

	// PR feedback
	fetchPrLineComments(prNumber: number): Promise<LineCommentRaw[]>
	fetchPrReviews(prNumber: number): Promise<ReviewRaw[]>
	fetchPrThread(prNumber: number): Promise<ThreadCommentRaw[]>
}

export function createGh(runner: GhRunner = (args) => tryExec('gh', args)): GhOps {
	async function ghOrThrow(args: string[]): Promise<string> {
		const r = await runner(args)
		if (!r.ok) throw r.error
		return r.stdout
	}

	async function ghJson<T>(args: string[]): Promise<T> {
		const r = await runner(args)
		if (!r.ok) throw new Error(`gh ${args.join(' ')} failed: ${r.error.message}`)
		return JSON.parse(r.stdout) as T
	}

	async function ghPaginatedArray<T>(args: string[]): Promise<T[]> {
		return parsePaginatedArray<T>(await ghOrThrow(args))
	}

	async function removeIssueLabel(id: number, label: string): Promise<void> {
		const endpoint = `repos/{owner}/{repo}/issues/${id}/labels`
		const result = await runner(['api', '-X', 'DELETE', `${endpoint}/${encodeURIComponent(label)}`])
		if (result.ok) return
		const stderr = 'stderr' in result.error ? String(result.error.stderr) : ''
		if (!/\bHTTP 404\b/.test(`${result.error.message}\n${stderr}`)) throw result.error
		// A DELETE 404 is harmless only if the exact issue is accessible and the
		// requested label is absent. Read all pages, including concurrent changes.
		const labels = await ghPaginatedArray<{ name: string }>(['api', '--paginate', '--slurp', endpoint])
		if (
			!Array.isArray(labels) ||
			labels.some((entry) => typeof entry?.name !== 'string' || entry.name.toLowerCase() === label.toLowerCase())
		)
			throw result.error
	}

	return {
		async detectVersion() {
			const r = await runner(['--version'])
			if (!r.ok) return { installed: false }
			return { installed: true, version: parseSemver(`${r.stdout}\n${r.stderr}`) }
		},
		async isAuthenticated() {
			const r = await runner(['auth', 'status'])
			return r.ok
		},

		async createIssue({ title, body, labels = [] }) {
			const issue = await ghJson<ApiIssue>([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/issues',
				'-f',
				`title=${title}`,
				'-f',
				`body=${body}`,
				...labelFields(labels),
			])
			return {
				number: issue.number,
				internalId: issue.id,
				title: issue.title,
				url: issue.html_url ?? `#${issue.number}`,
			}
		},
		async viewIssue(id) {
			const issue = await ghJson<ApiIssue>(['api', `repos/{owner}/{repo}/issues/${id}`])
			return {
				internalId: issue.id,
				number: issue.number,
				title: issue.title,
				state: issue.state,
				body: issue.body ?? '',
				createdAt: issue.created_at ?? '',
				closedAt: issue.closed_at ?? null,
			}
		},
		async listIssues({ label, state }) {
			const issues = await ghPaginatedArray<ApiIssue>([
				'api',
				'--paginate',
				'--slurp',
				'-X',
				'GET',
				'repos/{owner}/{repo}/issues',
				'-f',
				`labels=${label}`,
				'-f',
				`state=${state}`,
				'-F',
				'per_page=100',
			])
			return issues.map((issue) => ({
				number: issue.number,
				title: issue.title,
				createdAt: issue.created_at ?? '',
				body: issue.body ?? '',
				state: issue.state,
				closedAt: issue.closed_at ?? null,
			}))
		},
		async closeIssue(id, opts) {
			if (opts?.comment !== undefined)
				await ghOrThrow([
					'api',
					'-X',
					'POST',
					`repos/{owner}/{repo}/issues/${id}/comments`,
					'-f',
					`body=${opts.comment}`,
				])
			await ghOrThrow(['api', '-X', 'PATCH', `repos/{owner}/{repo}/issues/${id}`, '-f', 'state=closed'])
		},
		async reopenIssue(id) {
			await ghOrThrow(['api', '-X', 'PATCH', `repos/{owner}/{repo}/issues/${id}`, '-f', 'state=open'])
		},
		async editIssueBody(id, body) {
			await ghOrThrow(['api', '-X', 'PATCH', `repos/{owner}/{repo}/issues/${id}`, '-f', `body=${body}`])
		},
		async editIssueLabels(id, { add = [], remove = [] }) {
			if (add.length > 0)
				await ghOrThrow(['api', '-X', 'POST', `repos/{owner}/{repo}/issues/${id}/labels`, ...labelFields(add)])
			for (const label of remove) await removeIssueLabel(id, label)
		},

		async listSubIssues(changeId) {
			return ghPaginatedArray<RawSubIssue>([
				'api',
				'--paginate',
				'--slurp',
				`repos/{owner}/{repo}/issues/${changeId}/sub_issues`,
			])
		},
		async addSubIssue(changeId, internalId) {
			await ghOrThrow([
				'api',
				'-X',
				'POST',
				`repos/{owner}/{repo}/issues/${changeId}/sub_issues`,
				'-F',
				`sub_issue_id=${internalId}`,
			])
		},
		async listBlockedBy(issueId) {
			return ghPaginatedArray<BlockerEntry>([
				'api',
				'--paginate',
				'--slurp',
				`repos/{owner}/{repo}/issues/${issueId}/dependencies/blocked_by`,
			])
		},
		async addBlockedBy(issueId, internalId) {
			await ghOrThrow([
				'api',
				'-X',
				'POST',
				`repos/{owner}/{repo}/issues/${issueId}/dependencies/blocked_by`,
				'-F',
				`issue_id=${internalId}`,
			])
		},
		async removeBlockedBy(issueId, internalId) {
			await ghOrThrow([
				'api',
				'-X',
				'DELETE',
				`repos/{owner}/{repo}/issues/${issueId}/dependencies/blocked_by/${internalId}`,
			])
		},

		async createPr({ title, head, base, body }) {
			const pr = await ghJson<ApiPull>([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/pulls',
				'-f',
				`title=${title}`,
				'-f',
				`head=${head}`,
				'-f',
				`base=${base}`,
				'-f',
				`body=${body}`,
			])
			return {
				number: pr.number,
				headRefName: pr.head?.ref ?? '',
				isDraft: pr.draft ?? false,
				url: pr.html_url ?? `#${pr.number}`,
			}
		},
		async findPrNumberByHead(head) {
			const prs = await ghJson<Array<{ number: number }>>(['pr', 'list', '--head', head, '--json', 'number'])
			const pr = prs[0]
			if (!pr) throw new Error(`no PR found for head '${head}'`)
			return pr.number
		},
		async findAnyPrByHead(head) {
			const out = await ghOrThrow([
				'pr',
				'list',
				'--head',
				head,
				'--state',
				'all',
				'--json',
				'number,state,isDraft,labels,reviewDecision',
			])
			return parseAnyPrByHeadList(out)
		},
		async viewPrMergeability(prNumber) {
			const out = await ghOrThrow([
				'pr',
				'view',
				String(prNumber),
				'--json',
				'state,isDraft,mergeable,mergeStateStatus',
			])
			return JSON.parse(out) as PrMergeabilityFacts
		},
		async closePr(prNumber, opts) {
			if (opts?.comment !== undefined)
				await ghOrThrow([
					'api',
					'-X',
					'POST',
					`repos/{owner}/{repo}/issues/${prNumber}/comments`,
					'-f',
					`body=${opts.comment}`,
				])
			await ghOrThrow(['api', '-X', 'PATCH', `repos/{owner}/{repo}/pulls/${prNumber}`, '-f', 'state=closed'])
		},
		async mergePr(prNumber, method) {
			await ghOrThrow([
				'api',
				'-X',
				'PUT',
				`repos/{owner}/{repo}/pulls/${prNumber}/merge`,
				'-f',
				`merge_method=${method}`,
			])
		},
		async listOpenPrs(opts) {
			const args = [
				'pr',
				'list',
				'--state',
				'open',
				'--json',
				'number,headRefName,isDraft,url,labels,reviewDecision',
			]
			if (opts?.base !== undefined) {
				args.splice(2, 0, '--base', opts.base)
			}
			const out = await ghOrThrow(args)
			return JSON.parse(out) as PrSummary[]
		},

		async fetchPrLineComments(prNumber) {
			return ghPaginatedArray<LineCommentRaw>([
				'api',
				'--paginate',
				'--slurp',
				`repos/{owner}/{repo}/pulls/${prNumber}/comments`,
			])
		},
		async fetchPrReviews(prNumber) {
			const reviews = await ghPaginatedArray<ApiReview>([
				'api',
				'--paginate',
				'--slurp',
				`repos/{owner}/{repo}/pulls/${prNumber}/reviews`,
			])
			return reviews.map((review) => ({
				author: { login: review.user.login },
				submittedAt: review.submitted_at,
				body: review.body,
				state: review.state,
			}))
		},
		async fetchPrThread(prNumber) {
			const comments = await ghPaginatedArray<ApiIssueComment>([
				'api',
				'--paginate',
				'--slurp',
				`repos/{owner}/{repo}/issues/${prNumber}/comments`,
			])
			return comments.map((comment) => ({
				author: { login: comment.user.login },
				createdAt: comment.created_at,
				body: comment.body,
			}))
		},
	}
}

type AnyPrByHead = {
	number: number
	state: 'OPEN' | 'CLOSED' | 'MERGED'
	isDraft?: boolean
	labels?: Array<{ name: string }>
	reviewDecision?: 'CHANGES_REQUESTED' | 'APPROVED' | 'REVIEW_REQUIRED' | string | null
}
const anyPrByHeadPipe = v.array(
	v.object({
		number: v.number().pipe(v.int()).pipe(v.gte(1)),
		state: v.in(['OPEN', 'CLOSED', 'MERGED'] as const),
		isDraft: v.optional(v.boolean()),
		labels: v.optional(v.array(v.object({ name: v.string() }))),
		reviewDecision: v.optional(v.nullable(v.string())),
	}),
)

function parseAnyPrByHeadList(stdout: string): AnyPrByHead | null {
	const prs = validateJson(anyPrByHeadPipe, stdout, 'PR head lookup is unprovable')
	const pr = prs[0]
	return pr
		? {
				number: pr.number,
				state: pr.state,
				isDraft: pr.isDraft,
				labels: pr.labels,
				reviewDecision: pr.reviewDecision,
			}
		: null
}

function labelFields(labels: string[]): string[] {
	return labels.flatMap((label) => ['-f', `labels[]=${label}`])
}

function parsePaginatedArray<T>(stdout: string): T[] {
	const parsed = JSON.parse(stdout) as T[] | T[][]
	return Array.isArray(parsed[0]) ? (parsed as T[][]).flat() : (parsed as T[])
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	type Stub = { match: (args: string[]) => boolean; respond: ShellResult | ((args: string[]) => ShellResult) }

	function makeRunner(stubs: Stub[]): { runner: GhRunner; calls: string[][] } {
		const calls: string[][] = []
		const runner: GhRunner = async (args) => {
			calls.push(args)
			const m = stubs.find((s) => s.match(args))
			if (!m) return { ok: false, error: new Error(`unmatched gh call: ${args.join(' ')}`) }
			return typeof m.respond === 'function' ? m.respond(args) : m.respond
		}
		return { runner, calls }
	}

	const ok = (stdout = ''): ShellResult => ({ ok: true, stdout, stderr: '' })

	describe('createGh: environment probes', () => {
		test('detectVersion parses the semver out of `gh --version` stdout', async () => {
			const { runner, calls } = makeRunner([
				{ match: (a) => a[0] === '--version', respond: ok('gh version 2.50.0 (2026-04-01)\n') },
			])
			const v = await createGh(runner).detectVersion()
			expect(v).toEqual({ installed: true, version: '2.50.0' })
			expect(calls[0]).toEqual(['--version'])
		})

		test('detectVersion reports installed:false when gh is not on PATH', async () => {
			const { runner } = makeRunner([
				{ match: (a) => a[0] === '--version', respond: { ok: false, error: new Error('ENOENT') } },
			])
			expect(await createGh(runner).detectVersion()).toEqual({ installed: false })
		})

		test('isAuthenticated returns true when `gh auth status` succeeds', async () => {
			const { runner, calls } = makeRunner([
				{ match: (a) => a[0] === 'auth' && a[1] === 'status', respond: ok('Logged in to github.com as user') },
			])
			expect(await createGh(runner).isAuthenticated()).toBe(true)
			expect(calls[0]).toEqual(['auth', 'status'])
		})

		test('isAuthenticated returns false when `gh auth status` fails', async () => {
			const { runner } = makeRunner([
				{
					match: (a) => a[0] === 'auth' && a[1] === 'status',
					respond: { ok: false, error: new Error('not logged in') },
				},
			])
			expect(await createGh(runner).isAuthenticated()).toBe(false)
		})
	})

	describe('createGh: issue methods', () => {
		test('removing an absent label succeeds only after reading the accessible issue labels', async () => {
			const { runner, calls } = makeRunner([
				{
					match: (a) => a.includes('DELETE'),
					respond: { ok: false, error: new Error('gh: Label does not exist (HTTP 404)') },
				},
				{
					match: (a) => a.join(' ') === 'api --paginate --slurp repos/{owner}/{repo}/issues/7/labels',
					respond: ok('[[{"name":"unrelated"}]]'),
				},
			])
			await createGh(runner).editIssueLabels(7, { remove: ['ready-for-agent'] })
			await createGh(runner).editIssueLabels(7, { remove: ['ready-for-agent'] })
			expect(calls).toHaveLength(4)
			expect(calls[1]).toEqual(['api', '--paginate', '--slurp', 'repos/{owner}/{repo}/issues/7/labels'])
		})

		test.each(['ready-for-agent', 'needs-revision', 'custom / label'])(
			'does not suppress 404 when %s remains present',
			async (label) => {
				const error = new Error('gh: Not Found (HTTP 404)')
				const { runner } = makeRunner([
					{ match: (a) => a.includes('DELETE'), respond: { ok: false, error } },
					{ match: () => true, respond: ok(JSON.stringify([{ name: label }])) },
				])
				await expect(createGh(runner).editIssueLabels(7, { remove: [label] })).rejects.toBe(error)
			},
		)

		test.each(['HTTP 403', 'HTTP 429', 'network unavailable', 'HTTP 500'])(
			'preserves genuine deletion failure: %s',
			async (message) => {
				const error = new Error(message)
				const { runner, calls } = makeRunner([{ match: () => true, respond: { ok: false, error } }])
				await expect(createGh(runner).editIssueLabels(7, { remove: ['ready-for-agent'] })).rejects.toBe(error)
				expect(calls).toHaveLength(1)
			},
		)

		test('does not suppress 404 when exact-target verification fails', async () => {
			const { runner } = makeRunner([
				{ match: () => true, respond: { ok: false, error: new Error('gh: Not Found (HTTP 404)') } },
			])
			await expect(createGh(runner).editIssueLabels(7, { remove: ['ready-for-agent'] })).rejects.toThrow(
				'HTTP 404',
			)
		})

		test('handles another actor removing a custom label without replacing unrelated labels', async () => {
			const label = 'custom / label'
			const { runner, calls } = makeRunner([
				{
					match: (a) => a.includes('DELETE'),
					respond: {
						ok: false,
						error: Object.assign(new Error('command failed'), {
							stderr: 'gh: Label does not exist (HTTP 404)',
						}),
					},
				},
				{ match: () => true, respond: ok('[{"name":"unrelated"}]') },
			])
			await createGh(runner).editIssueLabels(7, { remove: [label] })
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'DELETE',
				'repos/{owner}/{repo}/issues/7/labels/custom%20%2F%20label',
			])
			expect(calls).toHaveLength(2)
		})

		test('createIssue POSTs through gh api and returns structured issue ids', async () => {
			const { runner, calls } = makeRunner([
				{
					match: (a) => a[0] === 'api' && a.includes('repos/{owner}/{repo}/issues'),
					respond: ok(
						JSON.stringify({
							id: 7000,
							number: 7,
							title: 'T',
							html_url: 'https://github.com/o/r/issues/7',
							state: 'open',
							body: 'B',
						}),
					),
				},
			])
			const issue = await createGh(runner).createIssue({ title: 'T', body: 'B', labels: ['change', 'urgent'] })
			expect(issue).toEqual({ number: 7, internalId: 7000, title: 'T', url: 'https://github.com/o/r/issues/7' })
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/issues',
				'-f',
				'title=T',
				'-f',
				'body=B',
				'-f',
				'labels[]=change',
				'-f',
				'labels[]=urgent',
			])
		})

		test('createIssue with no labels omits label fields', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(
						JSON.stringify({
							id: 7000,
							number: 7,
							title: 'T',
							html_url: 'https://github.com/o/r/issues/7',
							state: 'open',
							body: 'B',
						}),
					),
				},
			])
			await createGh(runner).createIssue({ title: 'T', body: 'B' })
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/issues',
				'-f',
				'title=T',
				'-f',
				'body=B',
			])
		})

		test('viewIssue throws when gh api fails (issue not found)', async () => {
			const { runner } = makeRunner([
				{ match: () => true, respond: { ok: false, error: new Error('not found') } },
			])
			await expect(createGh(runner).viewIssue(42)).rejects.toThrow(/not found/)
		})

		test('viewIssue maps snake_case API fields to IssueRecord', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(
						JSON.stringify({
							id: 4200,
							number: 42,
							title: 'X',
							state: 'open',
							body: null,
							created_at: '2026-01-01T00:00:00Z',
							closed_at: null,
						}),
					),
				},
			])
			expect(await createGh(runner).viewIssue(42)).toEqual({
				number: 42,
				internalId: 4200,
				title: 'X',
				state: 'open',
				body: '',
				createdAt: '2026-01-01T00:00:00Z',
				closedAt: null,
			})
			expect(calls[0]).toEqual(['api', 'repos/{owner}/{repo}/issues/42'])
		})

		test('closeIssue comments when provided, then patches state closed', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).closeIssue(7, { comment: 'closed via trowel' })
			expect(calls).toEqual([
				['api', '-X', 'POST', 'repos/{owner}/{repo}/issues/7/comments', '-f', 'body=closed via trowel'],
				['api', '-X', 'PATCH', 'repos/{owner}/{repo}/issues/7', '-f', 'state=closed'],
			])
		})

		test('closeIssue without comment only patches state closed', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).closeIssue(7)
			expect(calls).toEqual([['api', '-X', 'PATCH', 'repos/{owner}/{repo}/issues/7', '-f', 'state=closed']])
		})

		test('reopenIssue patches state open', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).reopenIssue(7)
			expect(calls[0]).toEqual(['api', '-X', 'PATCH', 'repos/{owner}/{repo}/issues/7', '-f', 'state=open'])
		})

		test('editIssueBody patches the issue body', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).editIssueBody(7, 'new body')
			expect(calls[0]).toEqual(['api', '-X', 'PATCH', 'repos/{owner}/{repo}/issues/7', '-f', 'body=new body'])
		})

		test('editIssueLabels adds labels in one API call and removes labels by encoded path segment', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).editIssueLabels(7, { add: ['a', 'b'], remove: ['needs review'] })
			expect(calls).toEqual([
				['api', '-X', 'POST', 'repos/{owner}/{repo}/issues/7/labels', '-f', 'labels[]=a', '-f', 'labels[]=b'],
				['api', '-X', 'DELETE', 'repos/{owner}/{repo}/issues/7/labels/needs%20review'],
			])
		})

		test('listIssues queries the issues API and maps paginated API fields', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(
						JSON.stringify([
							[
								{
									id: 7000,
									number: 7,
									title: 't',
									state: 'open',
									created_at: '2026-05-01T00:00:00Z',
									body: null,
								},
							],
						]),
					),
				},
			])
			const out = await createGh(runner).listIssues({ label: 'change', state: 'open' })
			expect(out).toEqual([
				{ number: 7, title: 't', createdAt: '2026-05-01T00:00:00Z', body: '', state: 'open', closedAt: null },
			])
			expect(calls[0]).toEqual([
				'api',
				'--paginate',
				'--slurp',
				'-X',
				'GET',
				'repos/{owner}/{repo}/issues',
				'-f',
				'labels=change',
				'-f',
				'state=open',
				'-F',
				'per_page=100',
			])
		})
	})

	describe('createGh: sub-issue + blocker methods', () => {
		test('listSubIssues paginates with --slurp and parses flattened pages', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(JSON.stringify([[{ number: 1, title: 'a', body: '', state: 'open', labels: [] }]])),
				},
			])
			const issues = await createGh(runner).listSubIssues(42)
			expect(issues).toEqual([{ number: 1, title: 'a', body: '', state: 'open', labels: [] }])
			expect(calls[0]).toEqual(['api', '--paginate', '--slurp', 'repos/{owner}/{repo}/issues/42/sub_issues'])
		})

		test('addSubIssue POSTs with sub_issue_id form', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok() }])
			await createGh(runner).addSubIssue(42, 999)
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/issues/42/sub_issues',
				'-F',
				'sub_issue_id=999',
			])
		})

		test('addBlockedBy POSTs with issue_id form', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok() }])
			await createGh(runner).addBlockedBy(57, 999)
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/issues/57/dependencies/blocked_by',
				'-F',
				'issue_id=999',
			])
		})

		test('listBlockedBy paginates with --slurp and parses flattened pages', async () => {
			const { runner, calls } = makeRunner([
				{ match: () => true, respond: ok(JSON.stringify([[{ id: 999, number: 57 }]])) },
			])
			expect(await createGh(runner).listBlockedBy(58)).toEqual([{ id: 999, number: 57 }])
			expect(calls[0]).toEqual([
				'api',
				'--paginate',
				'--slurp',
				'repos/{owner}/{repo}/issues/58/dependencies/blocked_by',
			])
		})

		test('removeBlockedBy DELETEs the internal id', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok() }])
			await createGh(runner).removeBlockedBy(57, 999)
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'DELETE',
				'repos/{owner}/{repo}/issues/57/dependencies/blocked_by/999',
			])
		})
	})

	describe('createGh: PR methods', () => {
		test('createPr POSTs through gh api and returns structured PR data', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(
						JSON.stringify({
							number: 12,
							draft: false,
							html_url: 'https://github.com/o/r/pull/12',
							head: { ref: 'h' },
							state: 'open',
						}),
					),
				},
			])
			const pr = await createGh(runner).createPr({ title: 'T', head: 'h', base: 'b', body: 'body' })
			expect(pr).toEqual({ number: 12, headRefName: 'h', isDraft: false, url: 'https://github.com/o/r/pull/12' })
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'POST',
				'repos/{owner}/{repo}/pulls',
				'-f',
				'title=T',
				'-f',
				'head=h',
				'-f',
				'base=b',
				'-f',
				'body=body',
			])
		})

		test('findPrNumberByHead parses structured gh pr list JSON', async () => {
			const { runner, calls } = makeRunner([
				{ match: () => true, respond: ok(JSON.stringify([{ number: 168 }])) },
			])
			expect(await createGh(runner).findPrNumberByHead('feature/x')).toBe(168)
			expect(calls[0]).toEqual(['pr', 'list', '--head', 'feature/x', '--json', 'number'])
		})

		test('findPrNumberByHead throws when no PR matches', async () => {
			const { runner } = makeRunner([{ match: () => true, respond: ok('[]') }])
			await expect(createGh(runner).findPrNumberByHead('feature/x')).rejects.toThrow(/no PR found/)
		})

		test('listOpenPrs without base lists all open PRs', async () => {
			const { runner, calls } = makeRunner([
				{ match: () => true, respond: ok(JSON.stringify([{ number: 1, headRefName: 'a', isDraft: false }])) },
			])
			const out = await createGh(runner).listOpenPrs()
			expect(out).toEqual([{ number: 1, headRefName: 'a', isDraft: false }])
			expect(calls[0]).toEqual([
				'pr',
				'list',
				'--state',
				'open',
				'--json',
				'number,headRefName,isDraft,url,labels,reviewDecision',
			])
		})

		test('listOpenPrs with base filters by --base', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('[]') }])
			await createGh(runner).listOpenPrs({ base: 'feature' })
			expect(calls[0]).toEqual([
				'pr',
				'list',
				'--base',
				'feature',
				'--state',
				'open',
				'--json',
				'number,headRefName,isDraft,url,labels,reviewDecision',
			])
		})

		test('findAnyPrByHead parses the first structured PR across all states', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(
						JSON.stringify([
							{
								number: 12,
								state: 'MERGED',
								isDraft: false,
								labels: [{ name: 'needs-revision' }],
								reviewDecision: 'CHANGES_REQUESTED',
							},
						]),
					),
				},
			])
			expect(await createGh(runner).findAnyPrByHead('feature/x')).toEqual({
				number: 12,
				state: 'MERGED',
				isDraft: false,
				labels: [{ name: 'needs-revision' }],
				reviewDecision: 'CHANGES_REQUESTED',
			})
			expect(calls[0]).toEqual([
				'pr',
				'list',
				'--head',
				'feature/x',
				'--state',
				'all',
				'--json',
				'number,state,isDraft,labels,reviewDecision',
			])
		})

		test('findAnyPrByHead refuses failed provider readback rather than interpreting it as PR absence', async () => {
			const { runner } = makeRunner([
				{ match: () => true, respond: { ok: false, error: new Error('provider unavailable') } },
			])
			await expect(createGh(runner).findAnyPrByHead('feature/x')).rejects.toThrow(/provider unavailable/)
		})

		test('findAnyPrByHead refuses unknown provider state rather than normalizing it to OPEN', async () => {
			const { runner } = makeRunner([
				{ match: () => true, respond: ok(JSON.stringify([{ number: 12, state: 'UNPROVABLE' }])) },
			])
			await expect(createGh(runner).findAnyPrByHead('feature/x')).rejects.toThrow()
		})

		test('findAnyPrByHead returns absence only from a successfully observed empty list', async () => {
			const { runner } = makeRunner([{ match: () => true, respond: ok('[]') }])
			expect(await createGh(runner).findAnyPrByHead('feature/x')).toBeNull()
		})

		test('closePr comments when provided, then patches PR state closed', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).closePr(12, { comment: 'aborting' })
			expect(calls).toEqual([
				['api', '-X', 'POST', 'repos/{owner}/{repo}/issues/12/comments', '-f', 'body=aborting'],
				['api', '-X', 'PATCH', 'repos/{owner}/{repo}/pulls/12', '-f', 'state=closed'],
			])
		})

		test('viewPrMergeability queries GitHub mergeability fields', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok('{"state":"OPEN","isDraft":false,"mergeable":"MERGEABLE","mergeStateStatus":"CLEAN"}'),
				},
			])
			expect(await createGh(runner).viewPrMergeability(12)).toEqual({
				state: 'OPEN',
				isDraft: false,
				mergeable: 'MERGEABLE',
				mergeStateStatus: 'CLEAN',
			})
			expect(calls[0]).toEqual(['pr', 'view', '12', '--json', 'state,isDraft,mergeable,mergeStateStatus'])
		})

		test('mergePr uses the PR merge API with the configured method', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('{}') }])
			await createGh(runner).mergePr(12, 'squash')
			expect(calls[0]).toEqual([
				'api',
				'-X',
				'PUT',
				'repos/{owner}/{repo}/pulls/12/merge',
				'-f',
				'merge_method=squash',
			])
		})
	})

	describe('createGh: feedback methods', () => {
		test('fetchPrLineComments paginates the pulls/{n}/comments endpoint', async () => {
			const { runner, calls } = makeRunner([{ match: () => true, respond: ok('[]') }])
			await createGh(runner).fetchPrLineComments(168)
			expect(calls[0]).toEqual(['api', '--paginate', '--slurp', 'repos/{owner}/{repo}/pulls/168/comments'])
		})

		test('fetchPrReviews maps pull review API fields', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(
						JSON.stringify([{ user: { login: 'r' }, submitted_at: 't', body: 'b', state: 'COMMENTED' }]),
					),
				},
			])
			const out = await createGh(runner).fetchPrReviews(168)
			expect(out).toEqual([{ author: { login: 'r' }, submittedAt: 't', body: 'b', state: 'COMMENTED' }])
			expect(calls[0]).toEqual(['api', '--paginate', '--slurp', 'repos/{owner}/{repo}/pulls/168/reviews'])
		})

		test('fetchPrThread maps issue comment API fields', async () => {
			const { runner, calls } = makeRunner([
				{
					match: () => true,
					respond: ok(JSON.stringify([{ user: { login: 'r' }, created_at: 't', body: 'b' }])),
				},
			])
			const out = await createGh(runner).fetchPrThread(168)
			expect(out).toEqual([{ author: { login: 'r' }, createdAt: 't', body: 'b' }])
			expect(calls[0]).toEqual(['api', '--paginate', '--slurp', 'repos/{owner}/{repo}/issues/168/comments'])
		})
	})
}
