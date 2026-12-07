import { expect, test } from 'vitest'

import { parseExecutionReport, parseWorkflowReport } from './verdict.ts'

const reports = [
	['implement', { verdict: 'disputed', explanation: 'Requires human resolution.' }],
	[
		'audit',
		{
			result: 'findings',
			summary: 'Issue',
			findings: [{ title: 'Issue', detail: 'Fix', severity: 'issue', paths: ['README.md'] }],
		},
	],
	['review', { result: 'triage', summary: 'Reviewed', dispositions: [], targetedVerification: [] }],
	['classifier', { cause: 'unsupported', evidence: [], proposal: 'human', explanation: 'No safe automatic action.' }],
	[
		'revision-plan',
		{
			result: 'proposal',
			rationale: 'Review proposed scope.',
			affectedSlices: ['1'],
			contractSummary: 'Proposed only.',
		},
	],
	['conflict-resolve', { result: 'blocked', explanation: 'Needs permission.', observedPaths: [] }],
	['environment-repair', { result: 'blocked', explanation: 'Host changes not authorized.', observedPaths: [] }],
] as const

test.each(reports)('%s validates its distinct report and strips caller lifecycle authority', (role, report) => {
	expect(
		parseWorkflowReport(role, JSON.stringify({ ...report, operationId: 'invented', approved: true, grant: 20 })),
	).toEqual(report)
	for (const raw of ['{bad', 'null', '{}']) expect(() => parseWorkflowReport(role, raw)).toThrow('rejected')
})

test('execution reports admit canonical explanation and preserve legacy notes without laundering disputes into ready', () => {
	expect(parseExecutionReport('{"verdict":"ready","explanation":"Unchanged source is correct."}', 0)).toEqual({
		verdict: { verdict: 'ready', notes: 'Unchanged source is correct.', commits: 0 },
		dispute: null,
	})
	expect(parseExecutionReport('{"verdict":"partial","explanation":"Needs follow-up."}', 0)).toEqual({
		verdict: { verdict: 'partial', notes: 'Needs follow-up.', commits: 0 },
		dispute: null,
	})
	expect(parseExecutionReport('{"verdict":"ready","notes":"Legacy unchanged source."}', 0)).toEqual({
		verdict: { verdict: 'ready', notes: 'Legacy unchanged source.', commits: 0 },
		dispute: null,
	})
	expect(parseExecutionReport('{"verdict":"disputed","explanation":"Finding disputed.","notes":"ready"}', 0)).toEqual(
		{
			verdict: null,
			dispute: { verdict: 'disputed', explanation: 'Finding disputed.' },
		},
	)
	for (const raw of [
		'null',
		'42',
		'[]',
		'{bad',
		'{"verdict":"disputed"}',
		'{"verdict":"ready","explanation":42}',
		'{"verdict":"ready","explanation":"   "}',
	])
		expect(() => parseExecutionReport(raw, 0)).toThrow()
	for (const verdict of ['ready', 'partial', 'disputed']) {
		expect(() => parseExecutionReport(JSON.stringify({ verdict, explanation: '   ' }), 1)).toThrow()
		expect(() => parseWorkflowReport('implement', JSON.stringify({ verdict, explanation: '' }))).toThrow()
	}
})
