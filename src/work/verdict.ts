import { v } from 'valleyed'

import type { Role } from '../prompts/load.ts'
import { validateJson } from '../utils/parse-json.ts'

type VerdictKind = 'ready' | 'no-work-needed' | 'partial'

export type TurnOut = {
	verdict: VerdictKind
	notes?: string
	commits: number
}

type FeedbackFreshness = { fresh: boolean }

export type FeedbackEntry =
	| ({
			kind: 'line'
			author: string
			createdAt: string
			body: string
			path: string
			line: number
			resolved: boolean
	  } & FeedbackFreshness)
	| ({
			kind: 'review'
			author: string
			createdAt: string
			body: string
			state: 'COMMENTED' | 'CHANGES_REQUESTED' | 'APPROVED'
	  } & FeedbackFreshness)
	| ({ kind: 'thread'; author: string; createdAt: string; body: string } & FeedbackFreshness)

export type TurnIn = {
	slice?: { id: string; title: string; body: string }
	change?: { id: string; title: string; body: string }
	changeBranch?: string
	pr?: { number: number; branch: string }
	feedback?: FeedbackEntry[]
}

export type WorkflowRole =
	'implement' | 'audit' | 'review' | 'classifier' | 'revision-plan' | 'conflict-resolve' | 'environment-repair'
export type ImplementationReport = { verdict: 'ready' | 'partial' | 'disputed'; explanation: string }
export type AuditReport = {
	result: 'pass' | 'findings'
	summary: string
	findings: Array<{ title: string; detail: string; severity: 'blocker' | 'issue' | 'note'; paths: string[] }>
}
export type ReviewReport = {
	result: 'triage'
	summary: string
	dispositions: Array<{
		findingId: string
		disposition: 'unresolved' | 'verified' | 'not-applicable'
		rationale: string
	}>
	targetedVerification: Array<{ findingId: string; evidenceRefs: string[]; rationale: string }>
	feedbackDispositions?: Array<{
		feedbackId: string
		version: string
		disposition: 'acknowledged' | 'blocking' | 'unresolved'
		findingIds: string[]
		rationale: string
	}>
}
export type TargetedVerificationRequest = { findingId: string; purpose: string }
export type TargetedVerificationResult = { findingId: string; passed: boolean; summary: string; evidenceRefs: string[] }
export type ClassifierReport = {
	cause: 'process' | 'protocol' | 'gate' | 'source' | 'configuration' | 'unsupported' | 'inconclusive'
	evidence: string[]
	proposal: 'retry' | 'repair' | 'revision' | 'human'
	explanation: string
}
export type RevisionPlanReport = {
	result: 'proposal' | 'inconclusive'
	rationale: string
	affectedSlices: string[]
	contractSummary: string
}
export type RepairReport = { result: 'applied' | 'partial' | 'blocked'; explanation: string; observedPaths: string[] }
export type WorkflowRoleReport =
	ImplementationReport | AuditReport | ReviewReport | ClassifierReport | RevisionPlanReport | RepairReport

const implementationReportPipe = v.object({
	verdict: v.in(['ready', 'partial', 'disputed'] as const),
	explanation: v
		.string()
		.pipe(v.custom((value) => value.trim().length > 0, 'must contain an implementation explanation')),
})
const auditFindingPipe = v.object({
	title: v.string(),
	detail: v.string(),
	severity: v.in(['blocker', 'issue', 'note'] as const),
	paths: v.array(v.string()),
})
const auditReportPipe = v.discriminate((value: Record<string, unknown>) => value.result as string, {
	pass: v.object({
		result: v.is('pass' as const),
		summary: v.string(),
		findings: v.array(auditFindingPipe).pipe(v.custom((items) => items.length === 0, 'pass cannot carry Findings')),
	}),
	findings: v.object({
		result: v.is('findings' as const),
		summary: v.string(),
		findings: v
			.array(auditFindingPipe)
			.pipe(v.custom((items) => items.length > 0, 'findings outcome requires Findings')),
	}),
})
const feedbackDispositionPipe = v.object({
	feedbackId: v.string().pipe(v.custom((s) => s.length > 0, 'must identify exact feedback')),
	version: v.string().pipe(v.custom((s) => s.length > 0, 'must identify exact version')),
	disposition: v.in(['acknowledged', 'blocking', 'unresolved'] as const),
	findingIds: v
		.array(v.string())
		.pipe(v.custom((ids) => new Set(ids).size === ids.length, 'must select unique Findings')),
	rationale: v.string().pipe(v.custom((s) => s.trim().length > 0, 'must explain disposition')),
})
const reviewFields = {
	result: v.in(['triage'] as const),
	summary: v.string(),
	dispositions: v.array(
		v.object({
			findingId: v.string(),
			disposition: v.in(['unresolved', 'verified', 'not-applicable'] as const),
			rationale: v.string(),
		}),
	),
	targetedVerification: v.array(
		v.object({ findingId: v.string(), evidenceRefs: v.array(v.string()), rationale: v.string() }),
	),
}
const reviewReportPipe = v.discriminate(
	(value: Record<string, unknown>) => ('feedbackDispositions' in value ? 'feedback' : 'candidate'),
	{
		candidate: v.object(reviewFields),
		feedback: v.object({ ...reviewFields, feedbackDispositions: v.array(feedbackDispositionPipe) }),
	},
)
const classifierReportPipe = v.object({
	cause: v.in(['process', 'protocol', 'gate', 'source', 'configuration', 'unsupported', 'inconclusive'] as const),
	evidence: v.array(v.string()),
	proposal: v.in(['retry', 'repair', 'revision', 'human'] as const),
	explanation: v.string(),
})
const revisionPlanReportPipe = v.object({
	result: v.in(['proposal', 'inconclusive'] as const),
	rationale: v.string(),
	affectedSlices: v.array(v.string()),
	contractSummary: v.string(),
})
const repairReportPipe = v.object({
	result: v.in(['applied', 'partial', 'blocked'] as const),
	explanation: v.string(),
	observedPaths: v.array(v.string()),
})
const ALL_VERDICTS = ['ready', 'no-work-needed', 'partial'] as const
const executionReportPipe = v.discriminate(
	(value: Record<string, unknown>) => ('explanation' in value ? 'canonical' : 'legacy'),
	{
		canonical: implementationReportPipe,
		legacy: v.object({ verdict: v.in([...ALL_VERDICTS]), notes: v.optional(v.string()) }),
	},
)

/** Execution transports may retain legacy notes, but canonical implementation
 * reports carry explanation and can stop for human resolution of a dispute. */
export function parseExecutionReport(
	raw: string,
	commits: number,
): { verdict: TurnOut | null; dispute: ImplementationReport | null } {
	const report = validateJson(executionReportPipe, raw, 'execution implementation report rejected')
	if ('explanation' in report) {
		if (report.verdict === 'disputed') return { verdict: null, dispute: report }
		assertImplementerReadyHasCommits('implement', report.verdict, report.explanation, commits)
		return { verdict: toTurnOut(report.verdict, report.explanation, commits), dispute: null }
	}
	assertImplementerReadyHasCommits('implement', report.verdict, report.notes, commits)
	return { verdict: toTurnOut(report.verdict, report.notes, commits), dispute: null }
}

/** Parse role-specific schema-owned reports. Host bindings and lifecycle fields are absent. */
export function parseWorkflowReport(role: WorkflowRole, raw: string): WorkflowRoleReport {
	switch (role) {
		case 'implement':
			return validateJson(implementationReportPipe, raw, 'implementation report rejected')
		case 'audit':
			return validateJson(auditReportPipe, raw, 'audit report rejected')
		case 'review':
			return validateJson(reviewReportPipe, raw, 'review report rejected')
		case 'classifier':
			return validateJson(classifierReportPipe, raw, 'classifier report rejected')
		case 'revision-plan':
			return validateJson(revisionPlanReportPipe, raw, 'revision plan report rejected')
		case 'conflict-resolve':
		case 'environment-repair':
			return validateJson(repairReportPipe, raw, `${role} report rejected`)
	}
}

const ROLE_VERDICTS: Record<Role, VerdictKind[]> = {
	implement: ['ready', 'no-work-needed', 'partial'],
	audit: ['ready', 'partial'],
	review: ['ready', 'no-work-needed', 'partial'],
}

const turnOutPipes = Object.fromEntries(
	Object.entries(ROLE_VERDICTS).map(([role, verdicts]) => [
		role,
		v.object({
			verdict: v.string().pipe(
				v.custom((value) => {
					if (!ALL_VERDICTS.includes(value as VerdictKind)) throw new Error(`unknown verdict kind '${value}'`)
					if (!verdicts.includes(value as VerdictKind))
						throw new Error(`verdict '${value}' is not valid for role '${role}'`)
					return true
				}),
			),
			notes: v.optional(v.string()),
		}),
	]),
)

export function parseVerdict(raw: string | null, role: Role, commits: number): TurnOut {
	if (raw === null) throw new Error('verdict file missing (.trowel/turn-out.json)')
	const value = validateJson(turnOutPipes[role]!, raw, 'verdict file rejected')
	const kind = value.verdict as VerdictKind
	assertImplementerReadyHasCommits(role, kind, value.notes, commits)
	return toTurnOut(kind, value.notes, commits)
}

function assertImplementerReadyHasCommits(
	role: Role,
	kind: VerdictKind,
	notes: string | undefined,
	commits: number,
): void {
	if (role === 'implement' && kind === 'ready' && commits === 0 && !notes?.trim())
		throw new Error('implementer reported ready but made no commits or documented unchanged-source rationale')
}

function toTurnOut(kind: VerdictKind, notes: string | undefined, commits: number): TurnOut {
	return notes === undefined ? { verdict: kind, commits } : { verdict: kind, notes, commits }
}

if (import.meta.vitest) {
	const { describe, test, expect } = import.meta.vitest

	describe('parseVerdict', () => {
		test('parses a valid implementer "ready" verdict', () => {
			const out = parseVerdict('{"verdict":"ready"}', 'implement', 1)
			expect(out.verdict).toBe('ready')
		})

		test('carries the commits count through onto the parsed verdict', () => {
			const out = parseVerdict('{"verdict":"ready"}', 'implement', 3)
			expect(out.commits).toBe(3)
		})

		test('throws on null input (missing verdict file) with a message naming the missing file', () => {
			expect(() => parseVerdict(null, 'implement', 0)).toThrow(/verdict file missing/i)
		})

		test('throws on malformed JSON', () => {
			expect(() => parseVerdict('this is not json {{{', 'implement', 0)).toThrow(/verdict file/i)
		})

		test('throws on missing or non-string verdict field', () => {
			expect(() => parseVerdict('{}', 'implement', 0)).toThrow(/verdict/i)
			expect(() => parseVerdict('{"verdict":42}', 'implement', 0)).toThrow(/verdict/i)
		})

		test('throws on an unknown verdict kind, surfacing the offending value', () => {
			expect(() => parseVerdict('{"verdict":"something-weird"}', 'implement', 0)).toThrow(/something-weird/)
		})

		test('throws on a role-invalid verdict, naming both the kind and the role', () => {
			expect(() => parseVerdict('{"verdict":"needs-revision"}', 'implement', 0)).toThrow(/needs-revision/)
			expect(() => parseVerdict('{"verdict":"needs-revision"}', 'review', 0)).toThrow(/needs-revision/)
		})

		test('accepts the valid verdicts for each role', () => {
			// implementer: ready, no-work-needed, partial
			expect(parseVerdict('{"verdict":"ready"}', 'implement', 1).verdict).toBe('ready')
			expect(parseVerdict('{"verdict":"no-work-needed"}', 'implement', 0).verdict).toBe('no-work-needed')
			expect(parseVerdict('{"verdict":"partial"}', 'implement', 0).verdict).toBe('partial')
			// reviewer: ready, no-work-needed, partial
			expect(parseVerdict('{"verdict":"ready"}', 'review', 0).verdict).toBe('ready')
			expect(parseVerdict('{"verdict":"no-work-needed"}', 'review', 0).verdict).toBe('no-work-needed')
			expect(parseVerdict('{"verdict":"partial"}', 'review', 0).verdict).toBe('partial')
		})

		test('preserves the notes field from the input when present', () => {
			const out = parseVerdict('{"verdict":"partial","notes":"hit cap mid-test"}', 'implement', 0)
			expect(out.verdict).toBe('partial')
			expect(out.notes).toBe('hit cap mid-test')
		})

		test('throws on a non-string notes field (no silent coercion)', () => {
			expect(() => parseVerdict('{"verdict":"ready","notes":42}', 'implement', 1)).toThrow(
				/verdict file rejected/i,
			)
		})

		test('throws when implementer reports ready but made zero commits', () => {
			expect(() => parseVerdict('{"verdict":"ready"}', 'implement', 0)).toThrow(
				/implementer.*no commits|no commits.*implementer/i,
			)
		})

		test('accepts legacy implementer ready with an explicit unchanged-source rationale and zero commits', () => {
			expect(
				parseVerdict('{"verdict":"ready","notes":"No source change was warranted."}', 'implement', 0),
			).toEqual({
				verdict: 'ready',
				notes: 'No source change was warranted.',
				commits: 0,
			})
		})

		test('rejects blank or whitespace-only unchanged-source rationale', () => {
			expect(() => parseVerdict('{"verdict":"ready","notes":"   "}', 'implement', 0)).toThrow(
				/no commits or documented unchanged-source rationale/i,
			)
		})

		test('reviewer ready + zero commits stays ready (coercion is implementer-only)', () => {
			expect(parseVerdict('{"verdict":"ready"}', 'review', 0).verdict).toBe('ready')
		})
	})
}
