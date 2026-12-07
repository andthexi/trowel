import { randomUUID } from 'node:crypto'
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'

import ts from 'typescript'
import { beforeEach, afterEach, describe, expect, test } from 'vitest'

import { spawnHarness, waitForChildClose, waitForChildExit } from '../harnesses/process.ts'
import {
	findingSchema,
	gateSchema,
	operationSchema,
	pullRequestSchema,
	feedbackSchema,
	receiptSchema,
	revisionSchema,
} from '../storages/models.ts'
import { WorkflowStore } from '../storages/workflow-store.ts'
import { FixtureLifetime } from '../test-utils/fixture-lifetime.ts'
import { setupTestRepo } from '../test-utils/git-repo.ts'
import { createRepoGit } from '../utils/git-ops.ts'
import { exec } from '../utils/shell.ts'
import { runReadOnlyAssessment } from './assessment.ts'
import { prepareOwnedWorktree, runOwnedExecution } from './execution.ts'
import { admitTargetedVerification, persistAssessmentFindings, persistAssessmentReportFindings } from './findings.ts'
import { parseWorkflowReport } from './verdict.ts'

const lifetime = new FixtureLifetime()
let preserveFixture = false
function ownCleanup(work: () => Promise<void>) {
	lifetime.cleanup(async () => {
		try {
			await work()
		} catch (error) {
			preserveFixture = true
			throw error
		}
	})
}
let f: Awaited<ReturnType<typeof fixture>>
const issue = {
	title: 'Original blocker',
	detail: 'Independent review must resolve this.',
	severity: 'blocker' as const,
	paths: ['README.md'],
}

function historicalGateReadHistoryLine(source: string): number {
	const sourceFile = ts.createSourceFile('recovery.ts', source, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS)
	const readers: ts.FunctionDeclaration[] = []
	const collectReader = (node: ts.Node): void => {
		if (ts.isFunctionDeclaration(node) && node.name?.text === 'readHistoricalFailedGateInSession')
			readers.push(node)
		ts.forEachChild(node, collectReader)
	}
	collectReader(sourceFile)
	if (readers.length !== 1 || !readers[0]!.body)
		throw new Error('Expected one historical failed-Gate session reader.')

	const isProperty = (node: ts.Node | undefined, receiver: string, property: string): boolean =>
		!!node &&
		ts.isPropertyAccessExpression(node) &&
		node.name.text === property &&
		ts.isIdentifier(node.expression) &&
		node.expression.text === receiver
	const isArgsStoreMethod = (node: ts.Node | undefined, method: string): boolean =>
		!!node &&
		ts.isPropertyAccessExpression(node) &&
		node.name.text === method &&
		ts.isPropertyAccessExpression(node.expression) &&
		node.expression.name.text === 'store' &&
		ts.isIdentifier(node.expression.expression) &&
		node.expression.expression.text === 'args'
	const isReadHistory = (node: ts.Expression | undefined): node is ts.AwaitExpression =>
		!!node &&
		ts.isAwaitExpression(node) &&
		ts.isCallExpression(node.expression) &&
		isArgsStoreMethod(node.expression.expression, 'readHistory') &&
		node.expression.arguments.length === 1 &&
		ts.isIdentifier(node.expression.arguments[0]!) &&
		node.expression.arguments[0]!.text === 'receiptSchema'
	const statements = readers[0]!.body.statements
	const bindings = statements.flatMap((statement, index) =>
		ts.isVariableStatement(statement)
			? statement.declarationList.declarations
					.filter(
						(declaration) =>
							ts.isIdentifier(declaration.name) &&
							declaration.name.text === 'history' &&
							isReadHistory(declaration.initializer),
					)
					.map((declaration) => ({ index, declaration, statement }))
			: [],
	)
	if (bindings.length !== 1)
		throw new Error('Expected one receipt-history read in the historical failed-Gate reader.')
	const { statement, index, declaration } = bindings[0]!
	const producerBinding = statement.declarationList.declarations.find(
		(candidate) =>
			ts.isIdentifier(candidate.name) &&
			candidate.name.text === 'producer' &&
			ts.isBinaryExpression(candidate.initializer!) &&
			candidate.initializer!.operatorToken.kind === ts.SyntaxKind.QuestionQuestionToken &&
			isProperty(candidate.initializer!.left, 'args', 'producer') &&
			isProperty(candidate.initializer!.right, 'captured', 'producer'),
	)
	if (!producerBinding) throw new Error('Historical receipt read is no longer bound alongside its captured producer.')

	const initializerCall = (name: string, matches: readonly ((node: ts.Expression) => boolean)[]): number => {
		const bindsCall = (initializer: ts.Expression | undefined): boolean => {
			if (!initializer || !ts.isAwaitExpression(initializer) || !ts.isCallExpression(initializer.expression))
				return false
			const call = initializer.expression
			return (
				ts.isIdentifier(call.expression) &&
				call.expression.text === name &&
				call.arguments.length === matches.length &&
				matches.every((match, argumentIndex) => match(call.arguments[argumentIndex]!))
			)
		}
		return statements.findIndex(
			(candidate) =>
				ts.isVariableStatement(candidate) &&
				candidate.declarationList.declarations.some((binding) => bindsCall(binding.initializer)),
		)
	}
	const argsStore = (argument: ts.Expression) => isProperty(argument, 'args', 'store')
	const argsGateId = (argument: ts.Expression) => isProperty(argument, 'args', 'gateId')
	const readsGateProof = initializerCall('readGateProof', [
		argsStore,
		argsGateId,
		(argument) => ts.isStringLiteral(argument) && argument.text === 'failed',
		(argument) => ts.isStringLiteral(argument) && argument.text === 'historical',
	])
	const readsCapturedProducer = initializerCall('readHistoricalGateProducer', [argsStore, argsGateId])
	if (
		readsGateProof < 0 ||
		readsCapturedProducer < 0 ||
		readsGateProof >= readsCapturedProducer ||
		readsCapturedProducer >= index
	)
		throw new Error('Historical receipt read no longer follows the exact Gate and captured-producer reads.')

	let checksHistory = false
	const inspectAfterHistory = (node: ts.Node): void => {
		if (
			ts.isCallExpression(node) &&
			ts.isIdentifier(node.expression) &&
			node.expression.text === 'assertGateCommandHistory' &&
			node.arguments.length === 1 &&
			ts.isObjectLiteralExpression(node.arguments[0]!) &&
			node.arguments[0]!.properties.some(
				(property) =>
					(ts.isShorthandPropertyAssignment(property) && property.name.text === 'history') ||
					(ts.isPropertyAssignment(property) &&
						ts.isIdentifier(property.name) &&
						property.name.text === 'history' &&
						ts.isIdentifier(property.initializer) &&
						property.initializer.text === 'history'),
			)
		)
			checksHistory = true
		ts.forEachChild(node, inspectAfterHistory)
	}
	for (const later of statements.slice(index + 1)) inspectAfterHistory(later)
	if (!checksHistory) throw new Error('Historical receipt read no longer feeds Gate command-history validation.')
	return sourceFile.getLineAndCharacterOfPosition(declaration.initializer!.getStart(sourceFile)).line + 1
}
async function fixture() {
	const repo = await setupTestRepo({ prefix: 's5-review-regression-' })
	ownCleanup(async () => {
		if (!preserveFixture) await repo.cleanup()
	})
	const root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 's5-review-regression-store-'))
	ownCleanup(async () => {
		if (!preserveFixture) await rm(root, { recursive: true, force: true })
	})
	const filePath = path.join(root, 'workflow.json')
	await mkdir(path.join(repo.root, '.trowel'))
	await writeFile(
		path.join(repo.root, '.trowel/config.json'),
		JSON.stringify({
			storage: { type: 'json', path: filePath },
			harness: { type: 'claude' },
			work: { gate: [':'] },
		}),
	)
	await exec('git', ['-C', repo.root, 'add', '.'])
	await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'regression fixture config'])
	const git = createRepoGit(repo.root),
		sha = await git.resolveRef('HEAD'),
		now = new Date().toISOString()
	const operation = {
		id: randomUUID(),
		changeId: '1',
		revisionId: randomUUID(),
		kind: 'sliceImplement',
		sliceIds: ['2'],
		sourceRef: 'refs/heads/regression',
		destinationRef: 'refs/heads/main',
		expectedSource: sha,
		expectedBase: sha,
		expectedVersion: '1',
		desiredControl: 'running' as const,
		status: 'pending',
		attemptCount: '0',
		metadata: {},
		updatedAt: now,
	}
	await exec('git', ['-C', repo.root, 'branch', 'regression'])
	const store = await WorkflowStore.open({
		filePath,
		projectRoot: repo.root,
		projectId: 'regression',
		initialize: true,
	})
	ownCleanup(() => store.close())
	await store.admitChange(
		{
			id: '1',
			title: 'Regression',
			body: 'Real boundaries',
			targetBranch: 'main',
			changeBranch: 'regression',
			activeRevisionId: operation.revisionId,
			createdAt: now,
			closedAt: null,
			materialization: {},
		},
		{
			id: randomUUID(),
			changeId: '1',
			operationId: null,
			kind: 'change-admitted',
			sourceId: null,
			baseId: null,
			payload: {},
			createdAt: now,
		},
	)
	await store.insertImmutable(revisionSchema, {
		id: operation.revisionId,
		changeId: '1',
		revision: '1',
		parentRevisionId: null,
		contract: {},
		blockerGraph: {},
		approvedBy: 'fixture',
		approvedAt: now,
	})
	await store.admitOperation(operation, {
		id: randomUUID(),
		changeId: '1',
		operationId: operation.id,
		kind: 'operation-admitted',
		sourceId: sha,
		baseId: sha,
		payload: {},
		createdAt: now,
	})
	const admittedOperation = (await store.read(operationSchema, operation.id))!
	const prepared = await prepareOwnedWorktree({ store, operation: admittedOperation, copyToWorktree: [] })
	const produced = await runOwnedExecution({
		store,
		git,
		operation: admittedOperation,
		workspacePath: prepared.worktreePath,
		inputApplicationReceiptId: prepared.inputApplicationReceiptId,
		attempt: {
			id: randomUUID(),
			changeId: '1',
			operationId: operation.id,
			ordinal: '1',
			budget: '0',
			recoveryEpisodeId: null,
			reworkEpisodeId: null,
			grantId: null,
			consumedAt: now,
		},
		destinationKey: operation.id,
		instructions: 'unchanged',
		contextSnapshot: {},
		maxConcurrent: 1,
		commitCount: async () => 0,
		resolveSelection: async () => ({
			harness: { name: 'fixture', model: null },
			configIdentity: 'fixture',
			instructions: 'unchanged',
			contextSnapshot: {},
			launch: async ({ outputPath }) => {
				const child = spawnHarness(
					process.execPath,
					[
						'-e',
						"const fs=require('node:fs'),p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.explanation='No change required.';fs.writeFileSync(p,JSON.stringify(o))",
						outputPath,
					],
					{ cwd: prepared.worktreePath, stdio: ['pipe', 'pipe', 'pipe'] },
				)
				const close = lifetime.retain(waitForChildClose(child).then(() => undefined))
				ownCleanup(() => close)
				child.stdout?.resume()
				child.stderr?.resume()
				child.stdin?.end()
				return { child, waitForExit: waitForChildExit(child) }
			},
		}),
	})
	if (!produced.candidate) throw new Error('Fixture Candidate absent')
	const args = {
		store,
		git,
		changeId: '1',
		operationId: operation.id,
		candidateId: produced.candidate.id,
		resourceId: produced.resource.id,
		workspacePath: prepared.worktreePath,
	}
	const assess = (
		role: 'audit' | 'review',
		report: unknown,
		extra: Partial<Parameters<typeof runReadOnlyAssessment>[0]> = {},
	) =>
		runReadOnlyAssessment({
			...args,
			role,
			runRole: async () => ({ exitCode: 0, raw: JSON.stringify(report) }),
			...extra,
		})
	return {
		...args,
		repo,
		operation: (await store.read(operationSchema, operation.id))!,
		candidate: produced.candidate,
		assess,
	}
}
beforeEach(async (context) => {
	await lifetime.begin(context.signal)
	preserveFixture = false
	f = await lifetime.run(fixture)
})
afterEach(() => lifetime.drain())

const competingGateAuthority = (
	launch: import('../storages/models.ts').ReceiptRecord,
	ack: import('../storages/models.ts').ReceiptRecord,
	variant: string,
) => {
	const original = variant === 'malformed-ACK' ? ack : launch
	return {
		...original,
		id: randomUUID(),
		payload: {
			...original.payload,
			...(variant === 'malformed-launch' || variant === 'malformed-ACK'
				? { commandIndex: variant === 'malformed-ACK' ? '0' : '1' }
				: { commandIndex: 2 }),
			...(variant === 'resource-only' ? { executionId: randomUUID() } : {}),
			...(variant === 'execution-only' ? { resourceId: randomUUID() } : {}),
		},
	}
}

test.each(['malformed-launch', 'future-launch', 'malformed-ACK', 'resource-only', 'execution-only'] as const)(
	'ordinary Gate completion refuses %s without admitting ceased authority',
	(variant) =>
		lifetime.run(async () => {
			const { runCandidateGates } = await import('./gates.ts'),
				{ attemptSchema, resourceSchema } = await import('../storages/models.ts')
			const root = path.dirname(f.store.identity.filePath),
				marker = path.join(root, 'ordinary-gate-effect')
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			await writeFile(
				configPath,
				JSON.stringify({
					...config,
					work: { ...config.work, gate: [`printf first >> '${marker}'`, `printf second >> '${marker}'`] },
				}),
			)
			const session = f.store.withSession.bind(f.store)
			let depth = 0,
				conflict: import('../storages/models.ts').ReceiptRecord | null = null,
				originalAck: unknown
			f.store.withSession = async (body) => {
				depth++
				let result
				try {
					result = await session(body)
				} finally {
					depth--
				}
				if (depth === 0 && !conflict) {
					const history = await f.store.list(receiptSchema),
						launch = history.find(
							(row) => row.kind === 'verification-gate-launch-claimed' && row.payload.commandIndex === 1,
						)
					if (launch) {
						const ack = history.find((row) => row.kind === 'verification-gate-command-acknowledged')!
						conflict = competingGateAuthority(launch, ack, variant)
						originalAck = ack
						await f.store.insertImmutable(receiptSchema, conflict)
					}
				}
				return result
			}
			let error: unknown
			try {
				await runCandidateGates({
					store: f.store,
					projectRoot: f.repo.root,
					workspace: f.workspacePath,
					candidateId: f.candidate.id,
					attemptId: (await f.store.list(attemptSchema))[0]!.id,
					step: 'repair',
				})
			} catch (caught) {
				error = caught
			} finally {
				f.store.withSession = session
			}
			expect(error).toBeInstanceOf(Error)
			expect(conflict).not.toBeNull()
			// Real command may complete; its exit cannot discharge another competing intent.
			expect(await readFile(marker, 'utf8')).toMatch(/^first(?:second)?$/)
			const resources = (await f.store.list(resourceSchema)).filter((row) => row.kind === 'verification-gate')
			expect(resources).toHaveLength(1)
			expect(resources[0]!.state).not.toBe('released')
			expect(await f.store.list(gateSchema)).toEqual([])
			expect(
				(await f.store.list(receiptSchema)).filter((row) => row.kind === 'verification-gate-terminal'),
			).toEqual([])
			await f.store.close()
			const reopened = await WorkflowStore.open(f.store.identity)
			ownCleanup(() => reopened.close())
			expect(await reopened.read(resourceSchema, resources[0]!.id)).toEqual(resources[0])
			expect(await reopened.list(receiptSchema)).toContainEqual(conflict)
			expect(await reopened.list(receiptSchema)).toContainEqual(originalAck)
		}),
)

for (const variant of ['malformed-launch', 'future-launch', 'malformed-ACK'] as const)
	describe(`persisted passed Gate reader ${variant}`, () => {
		let args: Parameters<typeof import('./gates.ts').runCandidateGates>[0],
			passed: Awaited<ReturnType<typeof import('./gates.ts').runCandidateGates>>
		beforeEach(() =>
			lifetime.run(async () => {
				const { runCandidateGates } = await import('./gates.ts'),
					{ attemptSchema } = await import('../storages/models.ts')
				args = {
					store: f.store,
					projectRoot: f.repo.root,
					workspace: f.workspacePath,
					candidateId: f.candidate.id,
					attemptId: (await f.store.list(attemptSchema))[0]!.id,
					step: 'repair',
				}
				const start = performance.now()
				passed = await runCandidateGates(args)
				expect(
					performance.now() - start,
					'Actual passed Gate prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		test('rejects stale authority without replacing terminal facts', () =>
			lifetime.run(async () => {
				const { runCandidateGates, assertCurrentCandidateGate } = await import('./gates.ts'),
					{ readSuccessfulGateEvidence } = await import('./recovery.ts')
				const history = await f.store.list(receiptSchema),
					launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!,
					ack = history.find((row) => row.kind === 'verification-gate-command-acknowledged')!
				await f.store.insertImmutable(receiptSchema, competingGateAuthority(launch, ack, variant))
				await f.store.close()
				const reopened = await WorkflowStore.open(f.store.identity)
				ownCleanup(() => reopened.close())
				const before = await readFile(reopened.identity.filePath)
				await expect(
					assertCurrentCandidateGate({ ...args, store: reopened, gateId: passed.gate.id }),
				).rejects.toThrow()
				await expect(
					readSuccessfulGateEvidence({ store: reopened, gateId: passed.gate.id, current: true }),
				).rejects.toThrow()
				await expect(
					runCandidateGates({ ...args, store: reopened, reuseGateId: passed.gate.id }),
				).rejects.toThrow()
				expect(await reopened.read(gateSchema, passed.gate.id)).toEqual(passed.gate)
				expect(await readFile(reopened.identity.filePath)).toEqual(before)
			}))
	})

test.each(['malformed-launch', 'future-launch', 'malformed-ACK'] as const)(
	'failed Gate classifier evidence rejects %s after reopen',
	(variant) =>
		lifetime.run(async () => {
			const { runCandidateGates, readGateFailureEvidence } = await import('./gates.ts'),
				{ readHistoricalFailedGate } = await import('./recovery.ts'),
				{ attemptSchema } = await import('../storages/models.ts')
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }))
			const failed = await runCandidateGates({
				store: f.store,
				projectRoot: f.repo.root,
				workspace: f.workspacePath,
				candidateId: f.candidate.id,
				attemptId: (await f.store.list(attemptSchema))[0]!.id,
				step: 'repair',
			})
			expect(failed.gate.status).toBe('failed')
			const history = await f.store.list(receiptSchema),
				launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!,
				ack = history.find((row) => row.kind === 'verification-gate-command-acknowledged')!
			await f.store.insertImmutable(receiptSchema, competingGateAuthority(launch, ack, variant))
			await f.store.close()
			const reopened = await WorkflowStore.open(f.store.identity)
			ownCleanup(() => reopened.close())
			const before = await readFile(reopened.identity.filePath)
			await expect(readHistoricalFailedGate({ store: reopened, gateId: failed.gate.id })).rejects.toThrow()
			expect(
				(
					await readGateFailureEvidence({
						store: reopened,
						gateId: failed.gate.id,
						executionId: failed.executionId,
					})
				).category,
			).toBe('unknown')
			expect(await readFile(reopened.identity.filePath)).toEqual(before)
		}),
)

test.each(['malformed-launch', 'malformed-ACK'] as const)(
	'targeted Finding readback refuses persisted %s authority',
	(variant) =>
		lifetime.run(async () => {
			const { listCurrentFindings } = await import('./findings.ts')
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id))
			await admitTargetedVerification({
				...f,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
			})
			const history = await f.store.list(receiptSchema),
				launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!,
				ack = history.find((row) => row.kind === 'verification-gate-command-acknowledged')!
			await f.store.insertImmutable(receiptSchema, competingGateAuthority(launch, ack, variant))
			await f.store.close()
			const reopened = await WorkflowStore.open(f.store.identity)
			ownCleanup(() => reopened.close())
			const before = await readFile(reopened.identity.filePath)
			await expect(
				listCurrentFindings({ store: reopened, changeId: '1', operationId: f.operationId }),
			).rejects.toThrow()
			expect(await readFile(reopened.identity.filePath)).toEqual(before)
		}),
)

test.each(['malformed-launch', 'malformed-ACK'] as const)(
	'targeted Finding admission rejects %s inserted after genuine Gate completion',
	(variant) =>
		lifetime.run(async () => {
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id))
			const session = f.store.withSession.bind(f.store)
			let depth = 0,
				conflict: import('../storages/models.ts').ReceiptRecord | null = null
			f.store.withSession = async (body) => {
				depth++
				let result
				try {
					result = await session(body)
				} finally {
					depth--
				}
				if (depth === 0 && !conflict) {
					const history = await f.store.list(receiptSchema)
					if (history.some((row) => row.kind === 'verification-gate-terminal')) {
						const launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!,
							ack = history.find((row) => row.kind === 'verification-gate-command-acknowledged')!
						conflict = competingGateAuthority(launch, ack, variant)
						await f.store.insertImmutable(receiptSchema, conflict)
					}
				}
				return result
			}
			try {
				await expect(
					admitTargetedVerification({
						...f,
						assessmentId: review.assessment.id,
						verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
					}),
				).rejects.toThrow()
			} finally {
				f.store.withSession = session
			}
			expect(conflict).not.toBeNull()
			expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
			expect(
				(await f.store.list(receiptSchema)).filter((row) =>
					['finding-targeted-verification', 'finding-disposition'].includes(row.kind),
				),
			).toEqual([])
			expect(await f.store.list(receiptSchema)).toContainEqual(conflict)
		}),
)

test.each(['before-role', 'during-role', 'current-readback'] as const)(
	'classifier Gate context rejects malformed history at %s',
	(boundary) =>
		lifetime.run(async () => {
			const { runCandidateGates } = await import('./gates.ts'),
				{ validateAssessmentContextFreshness, observeCurrentAssessmentSource } = await import('./assessment.ts')
			const { attemptSchema } = await import('../storages/models.ts')
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }))
			const failed = await runCandidateGates({
				store: f.store,
				projectRoot: f.repo.root,
				workspace: f.workspacePath,
				candidateId: f.candidate.id,
				attemptId: (await f.store.list(attemptSchema))[0]!.id,
				step: 'repair',
			})
			const insertConflict = async () => {
				const history = await f.store.list(receiptSchema),
					launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!
				await f.store.insertImmutable(receiptSchema, {
					...launch,
					id: randomUUID(),
					payload: { ...launch.payload, commandIndex: '0' },
				})
			}
			let calls = 0
			const args = {
				...f,
				role: 'classifier' as const,
				context: { kind: 'gate' as const, gateId: failed.gate.id, phase: 'repair' },
				runRole: async () => {
					calls++
					if (boundary === 'during-role') await insertConflict()
					return {
						exitCode: 0,
						raw: JSON.stringify({
							cause: 'gate',
							evidence: [`gate:${failed.gate.id}`, `execution:${failed.executionId}`],
							proposal: 'repair',
							explanation: 'Real failed Gate',
						}),
					}
				},
			}
			if (boundary === 'before-role') await insertConflict()
			if (boundary === 'current-readback') {
				const admission = await runReadOnlyAssessment(args)
				await insertConflict()
				const before = await readFile(f.store.identity.filePath)
				await expect(
					validateAssessmentContextFreshness({ store: f.store, assessment: admission.assessment }),
				).rejects.toThrow()
				await expect(
					observeCurrentAssessmentSource({
						store: f.store,
						assessmentId: admission.assessment.id,
						git: f.git,
					}),
				).rejects.toThrow()
				expect(await readFile(f.store.identity.filePath)).toEqual(before)
			} else {
				await expect(runReadOnlyAssessment(args)).rejects.toThrow()
				expect(calls).toBe(boundary === 'before-role' ? 0 : 1)
				expect(
					(await f.store.list(receiptSchema)).filter(
						(row) => row.kind === 'assessment-admitted' && row.payload.role === 'classifier',
					),
				).toEqual([])
			}
		}),
)

test.each(['late-history-gate-only', 'late-history-malformed'] as const)(
	'historical failed-Gate reader rejects final native history drift at %s and rolls back',
	(boundary) =>
		lifetime.run(async () => {
			const { runCandidateGates } = await import('./gates.ts'),
				{ readHistoricalFailedGate } = await import('./recovery.ts')
			const { attemptSchema } = await import('../storages/models.ts')
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }))
			const failed = await runCandidateGates({
				store: f.store,
				projectRoot: f.repo.root,
				workspace: f.workspacePath,
				candidateId: f.candidate.id,
				attemptId: (await f.store.list(attemptSchema))[0]!.id,
				step: 'repair',
			})
			expect(failed.gate.status).toBe('failed')
			const history = await f.store.readHistory(receiptSchema),
				launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!
			const conflict = {
				...launch,
				id: randomUUID(),
				payload: {
					...launch.payload,
					commandIndex: boundary === 'late-history-gate-only' ? 0 : '0',
					...(boundary === 'late-history-gate-only'
						? { resourceId: randomUUID(), executionId: randomUUID() }
						: {}),
				},
			}
			const source = await readFile(path.join(import.meta.dirname, 'recovery.ts'), 'utf8')
			const line = historicalGateReadHistoryLine(source)
			const before = await readFile(f.store.identity.filePath),
				readHistory = f.store.readHistory.bind(f.store)
			let injected = false
			f.store.readHistory = async (schema) => {
				if (!injected && schema === receiptSchema && new Error().stack?.includes(`recovery.ts:${line}:`)) {
					injected = true
					await f.store.insertImmutable(receiptSchema, conflict)
				}
				return readHistory(schema)
			}
			try {
				await expect(readHistoricalFailedGate({ store: f.store, gateId: failed.gate.id })).rejects.toThrow(
					/Gate (command history|launch history)/,
				)
			} finally {
				f.store.readHistory = readHistory
			}
			expect(injected).toBe(true)
			expect(await f.store.read(gateSchema, failed.gate.id)).toEqual(failed.gate)
			expect(await f.store.readHistory(receiptSchema)).toEqual(history)
			expect(await readFile(f.store.identity.filePath)).toEqual(before)
			await f.store.close()
			const reopened = await WorkflowStore.open(f.store.identity)
			ownCleanup(() => reopened.close())
			expect(await reopened.readHistory(receiptSchema)).toEqual(history)
			expect(await reopened.read(gateSchema, failed.gate.id)).toEqual(failed.gate)
		}),
)

describe('late-conflict corrective recovery', () => {
	let failed: Awaited<ReturnType<typeof import('./gates.ts').runCandidateGates>>, marker: string
	beforeEach(() =>
		lifetime.run(async () => {
			const { runCandidateGates } = await import('./gates.ts'),
				{ attemptSchema } = await import('../storages/models.ts')
			marker = path.join(path.dirname(f.store.identity.filePath), 'never-corrective-effect')
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			await writeFile(
				configPath,
				JSON.stringify({ ...config, work: { ...config.work, gate: [`test -f '${marker}'`] } }),
			)
			const attemptId = (await f.store.list(attemptSchema))[0]!.id,
				started = performance.now()
			// Authentic prerequisite, not fabricated Gate/ACK evidence. Its original
			// call budget remains enforced independently of the recovery callback.
			failed = await runCandidateGates({
				store: f.store,
				projectRoot: f.repo.root,
				workspace: f.workspacePath,
				candidateId: f.candidate.id,
				attemptId,
				step: 'repair',
			})
			const elapsed = performance.now() - started
			if (elapsed > 5000)
				throw new Error(`Actual failed Gate prerequisite exceeded unchanged 5000ms call budget (${elapsed}ms).`)
			expect(failed.gate.status).toBe('failed')
		}),
	)
	test('failed Gate prerequisite retains acknowledged evidence without planning a corrective attempt', () =>
		lifetime.run(async () => {
			const { readHistoricalFailedGate } = await import('./recovery.ts'),
				{ failureEpisodeSchema } = await import('../storages/models.ts')
			const proof = await readHistoricalFailedGate({ store: f.store, gateId: failed.gate.id })
			expect(proof.gate).toEqual(failed.gate)
			expect(proof.execution.id).toBe(failed.executionId)
			expect(proof.candidate).toEqual(f.candidate)
			expect(proof.resource.state).toBe('released')
			expect(await f.store.list(failureEpisodeSchema)).toEqual([])
			expect((await f.store.list(receiptSchema)).filter((row) => row.kind === 'failure-attempt-planned')).toEqual(
				[],
			)
			await expect(readFile(marker)).rejects.toMatchObject({ code: 'ENOENT' })
		}))
	describe.each([
		'after-plan',
		'after-plan-gate-only',
		'after-reservation',
		'final-stop-read',
		'late-history-gate-only',
		'late-history-malformed',
		'late-reservation-gate-only',
		'late-reservation-same-domain',
	] as const)('late failure-history %s', (boundary) => {
		async function* exercise() {
			const { recoverFailedGate } = await import('./failure-recovery.ts')
			const { attemptSchema, candidateSchema, gateSchema, resourceSchema, failureEpisodeSchema } =
				await import('../storages/models.ts')
			const planId = randomUUID(),
				attemptId = randomUUID(),
				session = f.store.withSession.bind(f.store)
			const persistedBefore = {
				attempts: await f.store.list(attemptSchema),
				gates: await f.store.list(gateSchema),
				receipts: await f.store.readHistory(receiptSchema),
				resources: await f.store.list(resourceSchema),
			}
			const conflictIdsBefore = new Set(persistedBefore.receipts.map((receipt) => receipt.id))
			const resourceIdsBefore = new Set(persistedBefore.resources.map((resource) => resource.id))
			const storeFileBefore = await readFile(f.store.identity.filePath)
			let depth = 0,
				conflict: import('../storages/models.ts').ReceiptRecord | null = null,
				calls = 0,
				consumedStopReads = 0
			let historicalInjectionFired = false
			const attemptIdsBefore = new Set(persistedBefore.attempts.map((attempt) => attempt.id))
			const read = f.store.read.bind(f.store)
			const readHistory = f.store.readHistory.bind(f.store)
			const executionSource = await readFile(path.join(import.meta.dirname, 'execution.ts'), 'utf8')
			const tailHistoryLine =
				executionSource
					.split('\n')
					.findIndex((line) =>
						line.includes('const finalFailureHistory = await args.store.readHistory(receiptSchema)'),
					) + 1
			const recoverySource = await readFile(path.join(import.meta.dirname, 'recovery.ts'), 'utf8')
			const historicalHistoryLine = historicalGateReadHistoryLine(recoverySource)
			if (boundary.startsWith('late-history-')) expect(historicalHistoryLine).toBeGreaterThan(0)
			if (boundary.startsWith('late-reservation-')) expect(tailHistoryLine).toBeGreaterThan(0)
			const inject = async () => {
				if (conflict) return
				const history = await readHistory(receiptSchema),
					launch = history.find(
						(row) =>
							row.kind ===
							(boundary.startsWith('late-reservation-')
								? 'verification-gate-resource-reserved'
								: 'verification-gate-launch-claimed'),
					)!
				conflict = {
					...launch,
					id: randomUUID(),
					payload: {
						...launch.payload,
						...(!boundary.startsWith('late-reservation-')
							? { commandIndex: boundary === 'late-history-gate-only' ? 0 : '0' }
							: {}),
						...(boundary === 'after-plan-gate-only' || boundary.endsWith('gate-only')
							? { resourceId: randomUUID(), executionId: randomUUID() }
							: {}),
					},
				}
				await f.store.insertImmutable(receiptSchema, conflict)
			}
			if (boundary.startsWith('after-'))
				f.store.withSession = async (body) => {
					depth++
					let result
					try {
						result = await session(body)
					} finally {
						depth--
					}
					if (depth === 0 && !conflict) {
						const history = await f.store.list(receiptSchema)
						if (
							boundary.startsWith('after-plan') &&
							history.some((row) => row.id === planId && row.kind === 'failure-attempt-planned')
						)
							await inject()
						if (
							boundary === 'after-reservation' &&
							history.some(
								(row) =>
									row.kind === 'execution-attempt-consumed' && row.payload.attemptId === attemptId,
							)
						)
							await inject()
					}
					return result
				}
			if (boundary === 'final-stop-read' || boundary.startsWith('late-'))
				f.store.read = async (schema, id) => {
					if (
						consumedStopReads < 2 &&
						schema === operationSchema &&
						!conflict &&
						new Error().stack?.includes('checkStop')
					) {
						if (
							(await f.store.list(receiptSchema)).some(
								(row) =>
									row.kind ===
										(boundary.startsWith('late-')
											? 'execution-launch-claimed'
											: 'execution-attempt-consumed') && row.payload.attemptId === attemptId,
							) &&
							++consumedStopReads === 2 &&
							boundary === 'final-stop-read'
						)
							await inject()
					}
					return read(schema, id)
				}
			if (boundary.startsWith('late-'))
				f.store.readHistory = async (schema) => {
					if (consumedStopReads === 2 && !conflict && schema === receiptSchema) {
						const stack = new Error().stack ?? ''
						if (
							boundary.startsWith('late-history-') &&
							stack.includes(`recovery.ts:${historicalHistoryLine}:`) &&
							stack.includes('readHistoricalFailedGateInSession')
						) {
							historicalInjectionFired = true
							await inject()
						}
						if (
							boundary.startsWith('late-reservation-') &&
							stack.includes(`execution.ts:${tailHistoryLine}:`)
						)
							await inject()
					}
					return readHistory(schema)
				}
			yield 'late-refusal baseline and injection setup'
			let outcome
			try {
				const started = performance.now()
				outcome = await recoverFailedGate({
					store: f.store,
					git: f.git,
					projectRoot: f.repo.root,
					operation: f.operation,
					candidate: f.candidate,
					resource: (await f.store.read(resourceSchema, f.resourceId))!,
					workspacePath: f.workspacePath,
					failureGate: failed,
					failureEvidence: failed.failureEvidence!,
					planId,
					attemptId,
					instructions: 'Repair exact failure',
					contextSnapshot: {},
					commitCount: async () => 0,
					runClassifier: async () => ({
						exitCode: 0,
						raw: JSON.stringify({
							cause: 'gate',
							evidence: [`gate:${failed.gate.id}`, `execution:${failed.executionId}`],
							proposal: 'repair',
							explanation: 'Real failed Gate',
						}),
					}),
					buildLaunch:
						() =>
						async ({ outputPath }) => {
							calls++
							const child = spawnHarness(
								process.execPath,
								[
									'-e',
									"const fs=require('node:fs');fs.writeFileSync(process.argv[2],'unexpected child');const p=process.argv[1],o=JSON.parse(fs.readFileSync(p));o.verdict='ready';o.explanation='No source changes';fs.writeFileSync(p,JSON.stringify(o))",
									outputPath,
									marker,
								],
								{ cwd: f.workspacePath, stdio: ['pipe', 'pipe', 'pipe'] },
							)
							lifetime.retain(waitForChildClose(child))
							child.stdout?.resume()
							child.stderr?.resume()
							child.stdin?.end()
							return { child, waitForExit: waitForChildExit(child) }
						},
				})
				const elapsed = performance.now() - started
				if (elapsed > 5000)
					throw new Error(
						`Actual late-conflict recovery exceeded unchanged 5000ms call budget (${elapsed}ms).`,
					)
			} finally {
				f.store.withSession = session
				f.store.read = read
				f.store.readHistory = readHistory
			}
			yield 'actual late-conflict recovery refusal'
			if (boundary.startsWith('late-history-')) {
				expect(historicalInjectionFired).toBe(true)
				expect(conflict).not.toBeNull()
				expect(
					(await f.store.list(attemptSchema)).filter((attempt) => attemptIdsBefore.has(attempt.id)),
				).toEqual(persistedBefore.attempts)
				expect((await f.store.list(gateSchema)).find((row) => row.id === failed.gate.id)).toEqual(failed.gate)
				expect(
					(await f.store.list(resourceSchema)).filter((resource) => resourceIdsBefore.has(resource.id)),
				).toEqual(persistedBefore.resources)
				const receiptsAfterFailure = await f.store.readHistory(receiptSchema)
				expect(receiptsAfterFailure.filter((receipt) => conflictIdsBefore.has(receipt.id))).toEqual(
					persistedBefore.receipts,
				)
				expect(receiptsAfterFailure).not.toContainEqual(conflict)
				expect(await readFile(f.store.identity.filePath)).not.toEqual(storeFileBefore)
			} else expect(conflict, JSON.stringify({ outcome, consumedStopReads })).not.toBeNull()
			expect(outcome.status).toBe('held')
			expect(calls).toBe(0)
			await expect(readFile(marker)).rejects.toMatchObject({ code: 'ENOENT' })
			expect(await f.store.list(candidateSchema)).toEqual([f.candidate])
			expect(await f.store.list(failureEpisodeSchema)).toMatchObject([{ used: '1', open: true }])
			expect((await f.store.list(receiptSchema)).filter((row) => row.id === planId)).toHaveLength(1)
			await f.store.close()
			const reopened = await WorkflowStore.open(f.store.identity)
			ownCleanup(() => reopened.close())
			if (boundary.startsWith('late-')) expect(await reopened.list(receiptSchema)).not.toContainEqual(conflict)
			else expect(await reopened.list(receiptSchema)).toContainEqual(conflict)
			expect(await reopened.list(candidateSchema)).toEqual([f.candidate])
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		for (const phase of ['late-refusal baseline and injection setup', 'actual late-conflict recovery refusal'])
			beforeEach(() =>
				lifetime.run(async () => {
					const started = performance.now()
					expect(await phases.next()).toMatchObject({ done: false, value: phase })
					expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
				}),
			)
		test(`recovery refuses corrective effect when failure history changes at ${boundary}`, () =>
			lifetime.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	})
})

test('recovery routing re-admits history after its initial exact failure read', () =>
	lifetime.run(async () => {
		const { runCandidateGates } = await import('./gates.ts'),
			{ recoverFailedGate } = await import('./failure-recovery.ts')
		const { attemptSchema, candidateSchema, resourceSchema, failureEpisodeSchema } =
			await import('../storages/models.ts')
		const configPath = path.join(f.repo.root, '.trowel/config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }))
		const failed = await runCandidateGates({
			store: f.store,
			projectRoot: f.repo.root,
			workspace: f.workspacePath,
			candidateId: f.candidate.id,
			attemptId: (await f.store.list(attemptSchema))[0]!.id,
			step: 'repair',
		})
		const session = f.store.withSession.bind(f.store)
		let depth = 0,
			injected = false,
			classifiers = 0,
			launches = 0
		f.store.withSession = async (body) => {
			depth++
			let result
			try {
				result = await session(body)
			} finally {
				depth--
			}
			if (
				depth === 0 &&
				!injected &&
				result &&
				typeof result === 'object' &&
				'evidence' in result &&
				'gate' in result
			) {
				const history = await f.store.list(receiptSchema),
					launch = history.find((row) => row.kind === 'verification-gate-launch-claimed')!
				injected = true
				await f.store.insertImmutable(receiptSchema, {
					...launch,
					id: randomUUID(),
					payload: { ...launch.payload, commandIndex: '0' },
				})
			}
			return result
		}
		try {
			const outcome = await recoverFailedGate({
				store: f.store,
				git: f.git,
				projectRoot: f.repo.root,
				operation: f.operation,
				candidate: f.candidate,
				resource: (await f.store.read(resourceSchema, f.resourceId))!,
				workspacePath: f.workspacePath,
				failureGate: failed,
				failureEvidence: failed.failureEvidence!,
				planId: randomUUID(),
				attemptId: randomUUID(),
				instructions: 'Exact failure',
				contextSnapshot: {},
				commitCount: async () => 0,
				runClassifier: async () => {
					classifiers++
					return {
						exitCode: 0,
						raw: JSON.stringify({
							cause: 'gate',
							evidence: [`gate:${failed.gate.id}`, `execution:${failed.executionId}`],
							proposal: 'repair',
							explanation: 'Real failure',
						}),
					}
				},
				buildLaunch: () => async () => {
					launches++
					throw new Error('No corrective effect permitted')
				},
			})
			expect(outcome.status).toBe('human')
		} finally {
			f.store.withSession = session
		}
		expect(injected).toBe(true)
		expect(classifiers).toBe(0)
		expect(launches).toBe(0)
		expect(
			(await f.store.list(receiptSchema)).filter(
				(row) => row.kind === 'assessment-admitted' && row.payload.role === 'classifier',
			),
		).toEqual([])
		expect(await f.store.list(failureEpisodeSchema)).toEqual([])
		expect(await f.store.list(candidateSchema)).toEqual([f.candidate])
	}))

test.each(['before-ACK', 'after-terminal'] as const)(
	'Gate reservation competition is refused at %s and current failure consumers',
	(boundary) =>
		lifetime.run(async () => {
			const { runCandidateGates, readGateFailureEvidence } = await import('./gates.ts'),
				{ readHistoricalFailedGate } = await import('./recovery.ts')
			const { attemptSchema, resourceSchema } = await import('../storages/models.ts')
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }))
			const args = {
				store: f.store,
				projectRoot: f.repo.root,
				workspace: f.workspacePath,
				candidateId: f.candidate.id,
				attemptId: (await f.store.list(attemptSchema))[0]!.id,
				step: 'repair' as const,
			}
			const inject = async () => {
				const history = await f.store.list(receiptSchema),
					reservation = history.find((row) => row.kind === 'verification-gate-resource-reserved')!
				await f.store.insertImmutable(receiptSchema, { ...reservation, id: randomUUID() })
			}
			if (boundary === 'before-ACK') {
				const session = f.store.withSession.bind(f.store)
				let depth = 0,
					injected = false
				f.store.withSession = async (body) => {
					depth++
					let result
					try {
						result = await session(body)
					} finally {
						depth--
					}
					if (
						depth === 0 &&
						!injected &&
						(await f.store.list(receiptSchema)).some(
							(row) => row.kind === 'verification-gate-launch-claimed',
						)
					) {
						injected = true
						await inject()
					}
					return result
				}
				try {
					await expect(runCandidateGates(args)).rejects.toThrow()
				} finally {
					f.store.withSession = session
				}
				expect(injected).toBe(true)
				expect(await f.store.list(gateSchema)).toEqual([])
				expect(
					(await f.store.list(resourceSchema)).filter((row) => row.kind === 'verification-gate'),
				).toMatchObject([{ state: 'active' }])
			} else {
				const failed = await runCandidateGates(args)
				expect(failed.failureEvidence?.category).toBe('verified-command-failure')
				await inject()
				await f.store.close()
				const reopened = await WorkflowStore.open(f.store.identity)
				ownCleanup(() => reopened.close())
				const before = await readFile(reopened.identity.filePath)
				await expect(readHistoricalFailedGate({ store: reopened, gateId: failed.gate.id })).rejects.toThrow()
				expect(
					(
						await readGateFailureEvidence({
							store: reopened,
							gateId: failed.gate.id,
							executionId: failed.executionId,
						})
					).category,
				).toBe('unknown')
				expect(await readFile(reopened.identity.filePath)).toEqual(before)
			}
		}),
)

for (const kind of ['gate', 'recovery', 'rework', 'gate-rejection'] as const)
	describe(`standalone ${kind} physical helper drain`, () => {
		let input: Record<string, unknown>, resultPath: string
		let child: ReturnType<typeof spawnHarness>, close: ReturnType<typeof waitForChildClose>, stderr: string
		beforeEach(async () =>
			lifetime.run(async () => {
				const started = performance.now()
				const { runCandidateGates } = await import('./gates.ts'),
					{ attemptSchema } = await import('../storages/models.ts')
				const configPath = path.join(f.repo.root, '.trowel/config.json'),
					config = JSON.parse(await readFile(configPath, 'utf8'))
				await writeFile(
					configPath,
					JSON.stringify({
						...config,
						work: {
							...config.work,
							gate: ['exit 17'],
							recovery: { maxAttempts: 0 },
							rework: { maxAttempts: 0 },
						},
					}),
				)
				const attemptId = (await f.store.list(attemptSchema))[0]!.id
				const failed =
					kind === 'recovery'
						? await runCandidateGates({
								store: f.store,
								projectRoot: f.repo.root,
								workspace: f.workspacePath,
								candidateId: f.candidate.id,
								attemptId,
								step: 'repair',
							})
						: null
				resultPath = path.join(path.dirname(f.store.identity.filePath), `outer-drain-${randomUUID()}.json`)
				input = {
					identity: f.store.identity,
					kind,
					candidateId: f.candidate.id,
					resourceId: f.resourceId,
					operationId: f.operationId,
					projectRoot: f.repo.root,
					workspace: f.workspacePath,
					attemptId,
					nextAttemptId: randomUUID(),
					planId: randomUUID(),
					failed,
					resultPath,
				}
				expect(
					performance.now() - started,
					'standalone config/Gate prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		beforeEach(async () =>
			lifetime.run(async () => {
				const started = performance.now()
				if (kind === 'rework') input.findingId = (await auditFinding()).finding.id
				expect(
					performance.now() - started,
					'standalone Audit/Finding prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now()
				const script = `
import { ChildProcess } from 'node:child_process';
import { writeFile } from 'node:fs/promises';
import { WorkflowStore } from './src/storages/workflow-store.ts';
import { candidateSchema, resourceSchema, operationSchema } from './src/storages/models.ts';
import { runCandidateGates } from './src/work/gates.ts';
import { recoverFailedGate } from './src/work/failure-recovery.ts';
import { reworkFinding } from './src/work/rework.ts';
import { createRepoGit } from './src/utils/git-ops.ts';
const input=JSON.parse(process.argv[1]),store=await WorkflowStore.open(input.identity),controller=new AbortController();
const candidate=await store.read(candidateSchema,input.candidateId),resource=await store.read(resourceSchema,input.resourceId),operation=await store.read(operationSchema,input.operationId);
process.stdout.write('READY'+String.fromCharCode(10));for await(const _ of process.stdin)break;
let drain=null,closed=false;
const spawn=ChildProcess.prototype.spawn;
ChildProcess.prototype.spawn=function(options){const result=spawn.call(this,options);if(this.spawnargs.includes('--input-type=module')&&this.spawnargs.includes('-e')){const helper=this,end=helper.stdin.end.bind(helper.stdin);helper.once('close',()=>{closed=true});helper.stdin.end=(...args)=>{drain={sigintListeners:process.listenerCount('SIGINT')};controller.abort();return end(...args)}}return result};
const args={store,git:createRepoGit(input.projectRoot),projectRoot:input.projectRoot,operation,candidate,resource,workspacePath:input.workspace,signal:controller.signal,planId:input.planId,attemptId:input.nextAttemptId,instructions:'No correction authorized',contextSnapshot:{},commitCount:async()=>0,buildLaunch:()=>async()=>{throw Error('Unexpected corrective launch')}};
if(input.kind==='gate-rejection'){const lock=store.withRunnerLock.bind(store);store.withRunnerLock=async(fn)=>{await lock(fn);throw Error('Actual Gate callback rejection after native unlock')}};
try{let result,error;try{if(input.kind.startsWith('gate'))result=await runCandidateGates({store,projectRoot:input.projectRoot,workspace:input.workspace,candidateId:input.candidateId,attemptId:input.attemptId,step:'repair',signal:controller.signal});else if(input.kind==='recovery')result=await recoverFailedGate({...args,failureGate:input.failed,failureEvidence:input.failed.failureEvidence,runClassifier:async()=>({exitCode:0,raw:JSON.stringify({cause:'inconclusive',evidence:[],proposal:'human',explanation:'No automatic correction'})})});else result=await reworkFinding({...args,findingId:input.findingId,runRole:async()=>{throw Error('Zero allowance cannot launch role')}})}catch(caught){error=String(caught)}await writeFile(input.resultPath,JSON.stringify({result,error,drain,closed,aborted:controller.signal.aborted,listenersAfter:process.listenerCount('SIGINT')}));}finally{ChildProcess.prototype.spawn=spawn;await store.close()}
`
				child = spawnHarness(process.execPath, ['--input-type=module', '-e', script, JSON.stringify(input)], {
					cwd: process.cwd(),
					stdio: ['pipe', 'pipe', 'pipe'],
				})
				stderr = ''
				child.stderr?.on('data', (chunk: Buffer) => {
					stderr += chunk.toString()
				})
				close = lifetime.retain(waitForChildClose(child))
				const signal = lifetime.signal
				const release = () => child.stdin?.end()
				signal.addEventListener('abort', release, { once: true })
				ownCleanup(async () => {
					release()
					await close
					signal.removeEventListener('abort', release)
				})
				await new Promise<void>((resolve, reject) => {
					let stdout = ''
					child.stdout?.on('data', (chunk: Buffer) => {
						stdout += chunk.toString()
						if (stdout.includes('READY\n')) resolve()
					})
					void close.then(
						() => reject(new Error(`Standalone fixture exited before readiness: ${stderr}`)),
						reject,
					)
				})
				expect(
					performance.now() - started,
					'standalone actual import/open prerequisite exceeded original 5000ms',
				).toBeLessThanOrEqual(5000)
			}),
		)
		test('retains abort and SIGINT listeners through physical helper drain', () =>
			lifetime.run(async () => {
				const { candidateSchema } = await import('../storages/models.ts')
				child.stdin?.end()
				expect(await close, stderr).toMatchObject({ code: 0, signal: null })
				const observed = JSON.parse(await readFile(resultPath, 'utf8'))
				expect(observed.drain).not.toBeNull()
				expect(observed.drain.sigintListeners).toBeGreaterThan(0)
				expect(observed.closed).toBe(true)
				expect(observed.aborted).toBe(true)
				if (kind === 'gate-rejection')
					expect(observed.error).toContain('Actual Gate callback rejection after native unlock')
				else expect(observed.result.stopRequested).toBe(true)
				expect(observed.listenersAfter).toBe(0)
				if (kind === 'gate') {
					expect(observed.result.gate.status).toBe('failed')
					expect(await f.store.read(gateSchema, observed.result.gate.id)).toEqual(observed.result.gate)
				}
				expect(await f.store.list(candidateSchema)).toEqual([f.candidate])
			}))
	})

const auditFinding = async () => {
	const audit = await f.assess('audit', { result: 'findings', summary: 'Original blocker', findings: [issue] })
	return (await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id }))[0]!
}
const report = (id: string, disposition = 'verified') => ({
	result: 'triage',
	summary: 'Review',
	dispositions: [{ findingId: id, disposition, rationale: 'Review determination' }],
	targetedVerification: [{ findingId: id, evidenceRefs: [] as string[], rationale: 'Independent Gate' }],
})

test('unresolved Review determination cannot be cleared by a passed targeted Gate', () =>
	lifetime.run(async () => {
		const finding = await auditFinding(),
			review = await f.assess('review', report(finding.finding.id, 'unresolved'))
		await expect(
			admitTargetedVerification({
				...f,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
			}),
		).rejects.toThrow(/unresolved|verified disposition/)
		expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
		expect(await f.store.list(gateSchema)).toEqual([])
	}))

test('abort after actual Gate observation refuses disposition persistence', () =>
	lifetime.run(async () => {
		const finding = await auditFinding(),
			review = await f.assess('review', report(finding.finding.id)),
			controller = new AbortController()
		const git = {
			...f.git,
			observeSourceState: async (...args: Parameters<NonNullable<typeof f.git.observeSourceState>>) => {
				const source = await f.git.observeSourceState!(...args)
				if ((await f.store.list(gateSchema)).length) controller.abort()
				return source
			},
		}
		await expect(
			admitTargetedVerification({
				...f,
				git,
				signal: controller.signal,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
			}),
		).rejects.toThrow(/stopped|abort/)
		expect(controller.signal.aborted).toBe(true)
		expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
		expect(
			(await f.store.list(receiptSchema)).filter(
				(r) => r.kind === 'finding-disposition' || r.kind === 'finding-targeted-verification',
			),
		).toEqual([])
		expect(await f.store.list(gateSchema)).toMatchObject([{ status: 'passed' }])
	}))

test('detached caller Findings and non-Audit Assessments cannot become original admissions', () =>
	lifetime.run(async () => {
		const audit = await f.assess('audit', { result: 'pass', summary: 'No issues', findings: [] })
		const review = await f.assess('review', {
			result: 'triage',
			summary: 'No issues',
			dispositions: [],
			targetedVerification: [],
		})
		const before = await readFile(f.store.identity.filePath)
		for (const assessmentId of [audit.assessment.id, review.assessment.id])
			await expect(
				persistAssessmentFindings({ store: f.store, assessmentId, findings: [issue] }),
			).rejects.toThrow(/Audit|audit|report/)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
		expect(await f.store.list(findingSchema)).toEqual([])
	}))

test('Reviewer receives exact original Finding details and source-bound identity', () =>
	lifetime.run(async () => {
		const finding = await auditFinding()
		await f.assess(
			'review',
			{ result: 'triage', summary: 'Input verified', dispositions: [], targetedVerification: [] },
			{
				runRole: async (invocation) => {
					expect(invocation).toHaveProperty('findings')
					expect((invocation as unknown as { findings: unknown[] }).findings).toMatchObject([
						{
							id: finding.finding.id,
							version: finding.finding.version,
							...issue,
							sourceKey: finding.payload.sourceKey,
							candidateId: finding.payload.candidateId,
							revisionId: finding.payload.revisionId,
							disposition: 'unresolved',
						},
					])
					return {
						exitCode: 0,
						raw: '{"result":"triage","summary":"Reviewed host Finding","dispositions":[],"targetedVerification":[]}',
					}
				},
			},
		)
	}))

test('Audit outcome schema rejects findings-with-empty-list and pass-with-findings', () =>
	lifetime.run(async () => {
		for (const value of [
			{ result: 'findings', summary: 'Cannot pass', findings: [] },
			{ result: 'pass', summary: 'Contradictory', findings: [issue] },
		])
			expect(() => parseWorkflowReport('audit', JSON.stringify(value))).toThrow(/audit report rejected/)
	}))

test('Feedback from unrelated same-Change PR is refused before role dispatch', () =>
	lifetime.run(async () => {
		const now = new Date().toISOString(),
			pr = {
				id: randomUUID(),
				changeId: '1',
				sliceId: '999',
				providerRepo: 'fixture/repo',
				number: '71',
				sourceBranch: 'foreign-source',
				destinationBranch: 'foreign-base',
				observedHead: 'foreign-head',
				observedBase: 'foreign-base',
				draft: false,
				state: 'open',
				updatedAt: now,
			}
		await f.store.insertProjection(pullRequestSchema, pr)
		const feedback = {
			id: randomUUID(),
			changeId: '1',
			providerRepo: pr.providerRepo,
			pullRequest: pr.number,
			kind: 'comment',
			externalId: 'c1',
			version: 'v1',
			state: 'open',
			content: 'Unrelated',
			updatedAt: now,
			processedAt: null,
		}
		await f.store.insertImmutable(feedbackSchema, feedback)
		const before = await readFile(f.store.identity.filePath)
		let calls = 0
		await expect(
			f.assess(
				'review',
				{},
				{
					context: { kind: 'feedback', feedback: [{ id: feedback.id, version: feedback.version }] },
					runRole: async () => {
						calls++
						return {
							exitCode: 0,
							raw: '{"result":"triage","summary":"No","dispositions":[],"targetedVerification":[]}',
						}
					},
				},
			),
		).rejects.toThrow(/PullRequest|PR|scope|Candidate/)
		expect(calls).toBe(0)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
	}))

test.each(['sourceBranch', 'destinationBranch', 'observedHead', 'observedBase', 'sliceId'] as const)(
	'Feedback independently refuses foreign PR %s',
	(field) =>
		lifetime.run(async () => {
			const now = new Date().toISOString(),
				pr = {
					id: randomUUID(),
					changeId: '1',
					sliceId: '2',
					providerRepo: 'fixture/repo',
					number: '72',
					sourceBranch: 'regression',
					destinationBranch: 'main',
					observedHead: f.candidate.sourceSha,
					observedBase: f.candidate.baseSha,
					draft: false,
					state: 'open',
					updatedAt: now,
				}
			await f.store.insertProjection(pullRequestSchema, {
				...pr,
				[field]: field === 'sliceId' ? '999' : 'foreign',
			})
			const feedback = {
				id: randomUUID(),
				changeId: '1',
				providerRepo: pr.providerRepo,
				pullRequest: pr.number,
				kind: 'comment',
				externalId: 'c2',
				version: 'v1',
				state: 'open',
				content: 'Review',
				updatedAt: now,
				processedAt: null,
			}
			await f.store.insertImmutable(feedbackSchema, feedback)
			let calls = 0
			await expect(
				f.assess(
					'review',
					{},
					{
						context: { kind: 'feedback', feedback: [{ id: feedback.id, version: feedback.version }] },
						runRole: async () => {
							calls++
							throw new Error('Foreign PR must not invoke role')
						},
					},
				),
			).rejects.toThrow(/PullRequest/)
			expect(calls).toBe(0)
		}),
)

test('exact Slice PR context includes persisted PR binding and becomes stale on head drift', () =>
	lifetime.run(async () => {
		const now = new Date().toISOString(),
			pr = {
				id: randomUUID(),
				changeId: '1',
				sliceId: '2',
				providerRepo: 'fixture/repo',
				number: '73',
				sourceBranch: 'regression',
				destinationBranch: 'main',
				observedHead: f.candidate.sourceSha,
				observedBase: f.candidate.baseSha,
				draft: false,
				state: 'open',
				updatedAt: now,
			}
		await f.store.insertProjection(pullRequestSchema, pr)
		const feedback = {
			id: randomUUID(),
			changeId: '1',
			providerRepo: pr.providerRepo,
			pullRequest: pr.number,
			kind: 'comment',
			externalId: 'c3',
			version: 'v1',
			state: 'open',
			content: 'Review',
			updatedAt: now,
			processedAt: null,
		}
		await f.store.insertImmutable(feedbackSchema, feedback)
		const review = await f.assess(
			'review',
			{},
			{
				context: { kind: 'feedback', feedback: [{ id: feedback.id, version: feedback.version }] },
				runRole: async (invocation) => {
					expect(invocation.assessmentContext.scope).toMatchObject({
						kind: 'feedback',
						feedback: [{ pullRequestBinding: pr }],
					})
					return {
						exitCode: 0,
						raw: '{"result":"triage","summary":"Exact PR","dispositions":[],"targetedVerification":[]}',
					}
				},
			},
		)
		await f.store.appendReceiptAndTransition(
			pullRequestSchema,
			pr.id,
			{ observedHead: pr.observedHead },
			{
				id: randomUUID(),
				changeId: '1',
				operationId: null,
				kind: 'fixture-pr-drift',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: now,
			},
			(row) => ({ ...row, observedHead: 'foreign' }),
		)
		const { observeCurrentAssessmentSource } = await import('./assessment.ts')
		await expect(
			observeCurrentAssessmentSource({ store: f.store, git: f.git, assessmentId: review.assessment.id }),
		).rejects.toThrow(/PullRequest/)
	}))

test.each(['finding-targeted-verification', 'finding-disposition'] as const)(
	'abort during %s insertion rolls back the entire disposition transaction',
	(kind) =>
		lifetime.run(async () => {
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id)),
				controller = new AbortController()
			const insert = f.store.insertImmutable.bind(f.store)
			f.store.insertImmutable = async (schema, value) => {
				const result = await insert(schema, value)
				if (schema === receiptSchema && (value as { kind?: string }).kind === kind) controller.abort()
				return result
			}
			try {
				await expect(
					admitTargetedVerification({
						...f,
						signal: controller.signal,
						assessmentId: review.assessment.id,
						verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
					}),
				).rejects.toThrow(/stopped|abort/)
			} finally {
				f.store.insertImmutable = insert
			}
			expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
			expect(
				(await f.store.list(receiptSchema)).filter(
					(r) => r.kind === 'finding-disposition' || r.kind === 'finding-targeted-verification',
				),
			).toEqual([])
			expect(await f.store.list(gateSchema)).toMatchObject([{ status: 'passed' }])
		}),
)

test('unknown report evidence references cannot authorize a Finding disposition', () =>
	lifetime.run(async () => {
		const finding = await auditFinding(),
			requested = report(finding.finding.id)
		requested.targetedVerification[0]!.evidenceRefs = ['forged:unknown']
		const review = await f.assess('review', requested)
		await expect(
			admitTargetedVerification({
				...f,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
			}),
		).rejects.toThrow(/evidence outside/)
		expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
	}))

describe('two-Finding immutable Review prerequisites', () => {
	async function* exercise() {
		const audit = await f.assess('audit', {
			result: 'findings',
			summary: 'Two issues',
			findings: [issue, { ...issue, title: 'Second issue' }],
		})
		const findings = await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id })
		yield 'actual two-Finding Audit admission'
		const review = await f.assess(
			'review',
			{},
			{
				runRole: async (invocation) => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'triage',
						summary: 'Both fixed',
						dispositions: invocation.findings.map(({ id }) => ({
							findingId: id,
							disposition: 'verified',
							rationale: 'Independently reviewed',
						})),
						targetedVerification: invocation.findings.map(({ id }) => ({
							findingId: id,
							evidenceRefs: [],
							rationale: 'Verify each',
						})),
					}),
				}),
			},
		)
		yield 'actual immutable two-Finding Review'
		const admitted = await admitTargetedVerification({
			...f,
			assessmentId: review.assessment.id,
			verificationPlans: findings.map(({ finding }) => ({ findingId: finding.id, phase: 'repair' })),
		})
		expect(admitted).toHaveLength(2)
		yield 'actual two-Finding targeted verification'
		const { observeCurrentAssessmentSource } = await import('./assessment.ts')
		expect(
			(await observeCurrentAssessmentSource({ store: f.store, git: f.git, assessmentId: review.assessment.id }))
				.contextKey,
		).toBe(review.contextKey)
		expect(await f.store.list(findingSchema)).toMatchObject([
			{ disposition: 'verified' },
			{ disposition: 'verified' },
		])
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (let phase = 0; phase < 3; phase++)
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now(),
					result = await phases.next()
				expect(result.done).toBe(false)
				expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
					5000,
				)
			}),
		)
	test('one Review verifies two Findings without invalidating immutable context after the first transition', () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

test('abort during original Finding insertion rolls back Finding and original receipt while retaining prior Audit/Gate', () =>
	lifetime.run(async () => {
		const controller = new AbortController(),
			insert = f.store.insertFinding.bind(f.store)
		f.store.insertFinding = async (value) => {
			const result = await insert(value)
			controller.abort()
			return result
		}
		const { verifyOperationCandidate } = await import('./assessment-policy.ts')
		try {
			await expect(
				verifyOperationCandidate({
					store: f.store,
					git: f.git,
					projectRoot: f.repo.root,
					operation: f.operation,
					candidate: f.candidate,
					resource: (await f.store.list((await import('../storages/models.ts')).resourceSchema)).find(
						(row) => row.id === f.resourceId,
					)!,
					attemptId: (await f.store.list((await import('../storages/models.ts')).attemptSchema))[0]!.id,
					phase: 'implement',
					signal: controller.signal,
					runRole: async () => ({
						exitCode: 0,
						raw: JSON.stringify({ result: 'findings', summary: 'Issue', findings: [issue] }),
					}),
				}),
			).rejects.toThrow(/stopped|abort/)
		} finally {
			f.store.insertFinding = insert
		}
		expect(controller.signal.aborted).toBe(true)
		expect(await f.store.list(findingSchema)).toEqual([])
		expect((await f.store.list(receiptSchema)).filter((row) => row.kind === 'finding-recorded')).toEqual([])
		expect(await f.store.list(gateSchema)).toMatchObject([{ status: 'passed' }])
	}))

test('projection-only verified state and invented refs are refused by reader and Reviewer dispatch', () =>
	lifetime.run(async () => {
		const finding = await auditFinding(),
			now = new Date().toISOString()
		await f.store.appendReceiptAndTransition(
			findingSchema,
			finding.finding.id,
			{ disposition: 'unresolved' },
			{
				id: randomUUID(),
				changeId: '1',
				operationId: f.operationId,
				kind: 'fixture-projection-only',
				sourceId: null,
				baseId: null,
				payload: {},
				createdAt: now,
			},
			(row) => ({ ...row, disposition: 'verified', verificationRefs: ['invented'] }),
		)
		const { listCurrentFindings } = await import('./findings.ts')
		await expect(
			listCurrentFindings({ store: f.store, changeId: '1', operationId: f.operationId }),
		).rejects.toThrow(/disposition|original/)
		let calls = 0
		await expect(
			f.assess(
				'review',
				{},
				{
					runRole: async () => {
						calls++
						throw new Error('Invalid projection must not dispatch')
					},
				},
			),
		).rejects.toThrow(/disposition|original/)
		expect(calls).toBe(0)
	}))

test('source drift after admitted pass Audit cannot authorize current policy acceptance', () =>
	lifetime.run(async () => {
		const read = f.store.read.bind(f.store),
			{ assessmentSchema, attemptSchema, resourceSchema } = await import('../storages/models.ts')
		let reads = 0,
			drifted = false
		f.store.read = async (schema, id) => {
			const value = await read(schema, id)
			if (schema === assessmentSchema && ++reads === 2) {
				await writeFile(path.join(f.workspacePath, 'README.md'), 'changed after Audit')
				drifted = true
			}
			return value
		}
		const { verifyOperationCandidate } = await import('./assessment-policy.ts')
		try {
			await expect(
				verifyOperationCandidate({
					store: f.store,
					git: f.git,
					projectRoot: f.repo.root,
					operation: f.operation,
					candidate: f.candidate,
					resource: (await f.store.list(resourceSchema)).find((row) => row.id === f.resourceId)!,
					attemptId: (await f.store.list(attemptSchema))[0]!.id,
					phase: 'implement',
					runRole: async () => ({
						exitCode: 0,
						raw: '{"result":"pass","summary":"No issues","findings":[]}',
					}),
				}),
			).rejects.toThrow(/source|clean committed/)
		} finally {
			f.store.read = read
		}
		expect(drifted).toBe(true)
		expect(await readFile(path.join(f.workspacePath, 'README.md'), 'utf8')).toBe('changed after Audit')
	}))

test.each(['finding-recorded', 'second-finding'] as const)(
	'abort at %s retains prior Audit but rolls back all original Finding admissions',
	(boundary) =>
		lifetime.run(async () => {
			const audit = await f.assess('audit', {
				result: 'findings',
				summary: 'Two findings',
				findings: [issue, { ...issue, title: 'Second' }],
			})
			const controller = new AbortController(),
				insertReceipt = f.store.insertImmutable.bind(f.store),
				insertFinding = f.store.insertFinding.bind(f.store)
			let count = 0
			f.store.insertImmutable = async (schema, value) => {
				const result = await insertReceipt(schema, value)
				if (
					boundary === 'finding-recorded' &&
					schema === receiptSchema &&
					(value as { kind?: string }).kind === boundary
				)
					controller.abort()
				return result
			}
			f.store.insertFinding = async (value) => {
				const result = await insertFinding(value)
				if (boundary === 'second-finding' && ++count === 2) controller.abort()
				return result
			}
			try {
				await expect(
					persistAssessmentReportFindings({
						store: f.store,
						assessmentId: audit.assessment.id,
						signal: controller.signal,
					}),
				).rejects.toThrow(/stopped|abort/)
			} finally {
				f.store.insertImmutable = insertReceipt
				f.store.insertFinding = insertFinding
			}
			expect(await f.store.list(findingSchema)).toEqual([])
			expect((await f.store.list(receiptSchema)).filter((row) => row.kind === 'finding-recorded')).toEqual([])
		}),
)

describe.each(['projection', 'targeted', 'disposition', 'competing-disposition'] as const)(
	'verified Finding authority %s',
	(boundary) => {
		async function* exercise() {
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id))
			yield 'original Finding and independent Review'
			await admitTargetedVerification({
				...f,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
			})
			const { listCurrentFindings } = await import('./findings.ts')
			expect(
				(await listCurrentFindings({ store: f.store, changeId: '1', operationId: f.operationId }))[0]!.finding
					.disposition,
			).toBe('verified')
			yield 'actual verified Finding authority'
			if (boundary === 'competing-disposition') {
				const prior = (await f.store.list(receiptSchema)).find((row) => row.kind === 'finding-disposition')!
				await f.store.insertImmutable(receiptSchema, { ...prior, id: randomUUID(), changeId: '999' })
			} else {
				const data = JSON.parse(await readFile(f.store.identity.filePath, 'utf8'))
				if (boundary === 'projection') data.trowelFinding[finding.finding.id].verificationRefs = ['invented']
				else {
					const kind = boundary === 'targeted' ? 'finding-targeted-verification' : 'finding-disposition'
					const value = Object.values(data.trowelReceipt).find(
						(row) => (row as { kind: string }).kind === kind,
					) as {
						payload: Record<string, unknown>
					}
					value.payload.executionId = randomUUID()
				}
				await writeFile(f.store.identity.filePath, JSON.stringify(data))
			}
			await expect(
				listCurrentFindings({ store: f.store, changeId: '1', operationId: f.operationId }),
			).rejects.toThrow(/authority|competing|proof/)
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		for (const phase of ['original Finding and independent Review', 'actual verified Finding authority'])
			beforeEach(() =>
				lifetime.run(async () => {
					const started = performance.now()
					expect(await phases.next()).toMatchObject({ done: false, value: phase })
					expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
				}),
			)
		test(`verified Finding reader refuses detached or conflicting ${boundary} authority`, () =>
			lifetime.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	},
)

test('owning Gate-policy advancement during pass Audit refuses current acceptance without rewriting historical Gate', () =>
	lifetime.run(async () => {
		const { verifyOperationCandidate } = await import('./assessment-policy.ts'),
			{ resourceSchema, attemptSchema } = await import('../storages/models.ts')
		const configPath = path.join(f.repo.root, '.trowel/config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		await expect(
			verifyOperationCandidate({
				...f,
				projectRoot: f.repo.root,
				resource: (await f.store.read(resourceSchema, f.resourceId))!,
				attemptId: (await f.store.list(attemptSchema))[0]!.id,
				phase: 'implement',
				runRole: async () => {
					await writeFile(
						configPath,
						JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }),
					)
					return { exitCode: 0, raw: '{"result":"pass","summary":"Source unchanged","findings":[]}' }
				},
			}),
		).rejects.toThrow(/Gate|policy/)
		expect(await f.store.list(gateSchema)).toMatchObject([{ status: 'passed', policy: [':'] }])
		expect(JSON.parse(await readFile(configPath, 'utf8')).work.gate).toEqual(['exit 17'])
	}))

describe.each(['abort', 'failed-second-Gate'] as const)('partial multi-Finding %s phases', (boundary) => {
	async function* exercise() {
		const controlPath = path.join(path.dirname(f.store.identity.filePath), 'gate-result'),
			configPath = path.join(f.repo.root, '.trowel/config.json')
		const config = JSON.parse(await readFile(configPath, 'utf8'))
		if (boundary === 'failed-second-Gate') {
			await writeFile(controlPath, 'pass')
			await writeFile(
				configPath,
				JSON.stringify({
					...config,
					work: { ...config.work, gate: [`test "$(cat '${controlPath}')" = pass`] },
				}),
			)
		}
		const audit = await f.assess('audit', {
			result: 'findings',
			summary: 'Two issues',
			findings: [issue, { ...issue, title: 'Second' }],
		})
		await persistAssessmentReportFindings({ store: f.store, assessmentId: audit.assessment.id })
		yield 'original multi-Finding Audit'
		const review = await f.assess(
			'review',
			{},
			{
				runRole: async (invocation) => ({
					exitCode: 0,
					raw: JSON.stringify({
						result: 'triage',
						summary: 'Both reviewed',
						dispositions: invocation.findings.map(({ id }) => ({
							findingId: id,
							disposition: 'verified',
							rationale: 'Independently inspected',
						})),
						targetedVerification: invocation.findings.map(({ id }) => ({
							findingId: id,
							evidenceRefs: [],
							rationale: 'Actual Gate',
						})),
					}),
				}),
			},
		)
		const controller = new AbortController(),
			{ listCurrentFindings } = await import('./findings.ts')
		let intervened = false
		const git = {
			...f.git,
			observeSourceState: async (...args: Parameters<NonNullable<typeof f.git.observeSourceState>>) => {
				const source = await f.git.observeSourceState!(...args)
				if (!intervened && (await f.store.list(findingSchema)).some((row) => row.disposition === 'verified')) {
					intervened = true
					if (boundary === 'abort') controller.abort()
					else await writeFile(controlPath, 'fail')
				}
				return source
			},
		}
		const requests = (review.assessment.report as { targetedVerification: Array<{ findingId: string }> })
			.targetedVerification
		const args = {
			...f,
			assessmentId: review.assessment.id,
			verificationPlans: requests.map(({ findingId }) => ({ findingId, phase: 'repair' as const })),
		}
		yield 'exact independent Review'
		await expect(admitTargetedVerification({ ...args, git, signal: controller.signal })).rejects.toThrow(
			/stopped|abort|passed Gate/,
		)
		const first = (await listCurrentFindings({ store: f.store, changeId: '1', operationId: f.operationId })).find(
			({ finding }) => finding.disposition === 'verified',
		)!
		expect(first).toBeDefined()
		expect((await f.store.list(findingSchema)).filter((row) => row.disposition === 'unresolved')).toHaveLength(1)
		const before = await f.store.list(receiptSchema),
			gates = await f.store.list(gateSchema)
		if (boundary === 'failed-second-Gate') await writeFile(controlPath, 'pass')
		yield 'partial targeted verification and retained first proof'
		const resumed = await admitTargetedVerification({ ...args, resume: true })
		expect(resumed).toHaveLength(2)
		expect(await f.store.read(receiptSchema, first.receipt.id)).toEqual(first.receipt)
		expect((await f.store.list(gateSchema)).length).toBe(gates.length + 1)
		expect(
			(await f.store.list(receiptSchema)).filter(
				(row) => row.kind === 'finding-disposition' && row.payload.findingId === first.finding.id,
			),
		).toEqual(
			before.filter((row) => row.kind === 'finding-disposition' && row.payload.findingId === first.finding.id),
		)
		expect(
			(await listCurrentFindings({ store: f.store, changeId: '1', operationId: f.operationId })).map(
				({ finding }) => finding.disposition,
			),
		).toEqual(['verified', 'verified'])
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (let phase = 0; phase < 3; phase++)
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now(),
					result = await phases.next()
				expect(result.done).toBe(false)
				expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
					5_000,
				)
			}),
		)
	test(`partial multi-Finding verification resumes exact Review after ${boundary} without repeating completed proof`, () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

describe.each(['source', 'phase', 'policy', 'Review', 'projection'] as const)(
	'completed targeted continuation %s phases',
	(changed) => {
		async function* exercise() {
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id))
			yield 'original Finding and independent Review'
			const args = {
				...f,
				assessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' as const }],
			}
			await admitTargetedVerification(args)
			yield 'completed exact targeted verification'
			if (changed === 'source') await writeFile(path.join(f.workspacePath, 'README.md'), 'drift after completion')
			if (changed === 'policy') {
				const configPath = path.join(f.repo.root, '.trowel/config.json'),
					config = JSON.parse(await readFile(configPath, 'utf8'))
				await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: ['exit 17'] } }))
			}
			if (changed === 'projection') {
				const data = JSON.parse(await readFile(f.store.identity.filePath, 'utf8'))
				data.trowelFinding[finding.finding.id].verificationRefs = ['invented']
				await writeFile(f.store.identity.filePath, JSON.stringify(data))
			}
			const before = await f.store.list(receiptSchema),
				gates = await f.store.list(gateSchema)
			await expect(
				admitTargetedVerification({
					...args,
					resume: true,
					...(changed === 'phase'
						? { verificationPlans: [{ findingId: finding.finding.id, phase: 'implement' as const }] }
						: {}),
					...(changed === 'Review' ? { assessmentId: randomUUID() } : {}),
				}),
			).rejects.toThrow()
			expect(await f.store.list(receiptSchema)).toEqual(before)
			expect(await f.store.list(gateSchema)).toEqual(gates)
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		for (let phase = 0; phase < 2; phase++)
			beforeEach(() =>
				lifetime.run(async () => {
					const started = performance.now(),
						result = await phases.next()
					expect(result.done).toBe(false)
					expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(
						5_000,
					)
				}),
			)
		test(`completed targeted continuation refuses changed ${changed} without new Gate or disposition`, () =>
			lifetime.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	},
)

test('disabled Audit still refuses owning policy change at final Gate applicability boundary', () =>
	lifetime.run(async () => {
		const { verifyOperationCandidate } = await import('./assessment-policy.ts'),
			{ resourceSchema, attemptSchema } = await import('../storages/models.ts')
		const configPath = path.join(f.repo.root, '.trowel/config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		await writeFile(
			configPath,
			JSON.stringify({ ...config, work: { ...config.work, audit: { slice: false, change: false } } }),
		)
		const read = f.store.read.bind(f.store)
		let drifted = false,
			calls = 0
		f.store.read = async (schema, id) => {
			const result = await read(schema, id)
			if (!drifted && schema === gateSchema && result) {
				drifted = true
				await writeFile(
					configPath,
					JSON.stringify({
						...config,
						work: { ...config.work, gate: ['exit 17'], audit: { slice: false, change: false } },
					}),
				)
			}
			return result
		}
		try {
			await expect(
				verifyOperationCandidate({
					...f,
					projectRoot: f.repo.root,
					resource: (await f.store.read(resourceSchema, f.resourceId))!,
					attemptId: (await f.store.list(attemptSchema))[0]!.id,
					phase: 'implement',
					runRole: async () => {
						calls++
						throw new Error('Disabled Audit must not dispatch')
					},
				}),
			).rejects.toThrow(/Gate|policy/)
		} finally {
			f.store.read = read
		}
		expect(drifted).toBe(true)
		expect(calls).toBe(0)
		expect(await f.store.list(gateSchema)).toMatchObject([{ status: 'passed', policy: [':'] }])
	}))

test('truthfully empty Gate current applicability is verification-only and refuses later policy', () =>
	lifetime.run(async () => {
		const { verifyOperationCandidate } = await import('./assessment-policy.ts'),
			{ assertCurrentCandidateGate } = await import('./gates.ts')
		const { resourceSchema, attemptSchema } = await import('../storages/models.ts')
		const configPath = path.join(f.repo.root, '.trowel/config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		await writeFile(
			configPath,
			JSON.stringify({ ...config, work: { gate: [], audit: { slice: false, change: false } } }),
		)
		const resource = (await f.store.read(resourceSchema, f.resourceId))!,
			attemptId = (await f.store.list(attemptSchema))[0]!.id
		const outcome = await verifyOperationCandidate({
			...f,
			resource,
			attemptId,
			phase: 'implement',
			projectRoot: f.repo.root,
			runRole: async () => {
				throw new Error('Disabled')
			},
		})
		expect(outcome).toMatchObject({
			accepted: true,
			auditSkipped: true,
			gate: { gate: { status: 'empty', commands: [] } },
		})
		const before = await readFile(f.store.identity.filePath)
		const args = {
			store: f.store,
			candidateId: f.candidate.id,
			attemptId,
			step: 'implement' as const,
			projectRoot: f.repo.root,
			workspace: f.workspacePath,
			gateId: outcome.gate.gate.id,
		}
		expect(await assertCurrentCandidateGate(args)).toEqual(outcome.gate.gate)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
		await writeFile(
			configPath,
			JSON.stringify({ ...config, work: { gate: ['exit 17'], audit: { slice: false, change: false } } }),
		)
		await expect(assertCurrentCandidateGate(args)).rejects.toThrow(/Gate/)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
	}))

test('current merge-phase Gate applicability verifies without launching another merge Gate', () =>
	lifetime.run(async () => {
		const { runCandidateGates, assertCurrentCandidateGate } = await import('./gates.ts'),
			{ attemptSchema } = await import('../storages/models.ts')
		const args = {
			store: f.store,
			candidateId: f.candidate.id,
			attemptId: (await f.store.list(attemptSchema))[0]!.id,
			step: 'slice-merge' as const,
			projectRoot: f.repo.root,
			workspace: f.workspacePath,
		}
		const gate = await runCandidateGates(args),
			before = await readFile(f.store.identity.filePath)
		expect(await assertCurrentCandidateGate({ ...args, gateId: gate.gate.id })).toEqual(gate.gate)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
	}))

describe('configured Feedback continuation', () => {
	async function* exercise() {
		const finding = await auditFinding(),
			now = new Date().toISOString(),
			pr = {
				id: randomUUID(),
				changeId: '1',
				sliceId: '2',
				providerRepo: 'fixture/repo',
				number: '74',
				sourceBranch: 'regression',
				destinationBranch: 'main',
				observedHead: f.candidate.sourceSha,
				observedBase: f.candidate.baseSha,
				draft: false,
				state: 'open',
				updatedAt: now,
			}
		await f.store.insertProjection(pullRequestSchema, pr)
		const feedback = {
			id: randomUUID(),
			changeId: '1',
			providerRepo: pr.providerRepo,
			pullRequest: pr.number,
			kind: 'comment',
			externalId: 'c4',
			version: 'v1',
			state: 'open',
			content: 'Review',
			updatedAt: now,
			processedAt: null,
		}
		await f.store.insertImmutable(feedbackSchema, feedback)
		yield 'original Finding and Feedback'
		const context = { kind: 'feedback' as const, feedback: [{ id: feedback.id, version: feedback.version }] }
		const review = await f.assess('review', report(finding.finding.id), { context })
		yield 'original independent Review'
		const { verifyOperationFindings } = await import('./assessment-policy.ts'),
			{ resourceSchema } = await import('../storages/models.ts')
		let calls = 0
		const args = {
			...f,
			projectRoot: f.repo.root,
			resource: (await f.store.read(resourceSchema, f.resourceId))!,
			context,
			resumeAssessmentId: review.assessment.id,
			verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' as const }],
			runRole: async () => {
				calls++
				throw new Error('Continuation must not dispatch duplicate role')
			},
		}
		const admitted = await verifyOperationFindings(args)
		expect(admitted).toHaveLength(1)
		yield 'targeted verification admission'
		const before = await readFile(f.store.identity.filePath)
		expect(await verifyOperationFindings(args)).toEqual(admitted)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
		expect(calls).toBe(0)
		await expect(
			verifyOperationFindings({
				...args,
				context: { kind: 'feedback', feedback: [{ id: feedback.id, version: 'foreign' }] },
			}),
		).rejects.toThrow(/Feedback context/)
		expect(await readFile(f.store.identity.filePath)).toEqual(before)
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	for (const phase of [
		'original Finding and Feedback',
		'original independent Review',
		'targeted verification admission',
	])
		beforeEach(() =>
			lifetime.run(async () => {
				const started = performance.now()
				expect(await phases.next()).toMatchObject({ done: false, value: phase })
				expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
			}),
		)
	test('configured Feedback continuation rejoins original Review and does not dispatch another role', () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

describe.each(['foreign-owner', 'selected-store', 'completed-selected-store'] as const)(
	'configured Review resume %s',
	(change) => {
		async function* exercise() {
			const finding = await auditFinding(),
				now = new Date().toISOString(),
				pr = {
					id: randomUUID(),
					changeId: '1',
					sliceId: '2',
					providerRepo: 'fixture/repo',
					number: '75',
					sourceBranch: 'regression',
					destinationBranch: 'main',
					observedHead: f.candidate.sourceSha,
					observedBase: f.candidate.baseSha,
					draft: false,
					state: 'open',
					updatedAt: now,
				}
			await f.store.insertProjection(pullRequestSchema, pr)
			const feedback = {
				id: randomUUID(),
				changeId: '1',
				providerRepo: pr.providerRepo,
				pullRequest: pr.number,
				kind: 'comment',
				externalId: 'c5',
				version: 'v1',
				state: 'open',
				content: 'Review',
				updatedAt: now,
				processedAt: null,
			}
			await f.store.insertImmutable(feedbackSchema, feedback)
			yield 'actual Finding and original Feedback'
			const context = { kind: 'feedback' as const, feedback: [{ id: feedback.id, version: feedback.version }] }
			const review = await f.assess('review', report(finding.finding.id), { context })
			yield 'actual immutable original Review'
			const { verifyOperationFindings } = await import('./assessment-policy.ts'),
				{ resourceSchema } = await import('../storages/models.ts')
			let calls = 0
			const args = {
				...f,
				projectRoot: f.repo.root,
				resource: (await f.store.read(resourceSchema, f.resourceId))!,
				context,
				resumeAssessmentId: review.assessment.id,
				verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' as const }],
				runRole: async () => {
					calls++
					throw new Error('Resume must not dispatch a role')
				},
			}
			if (change === 'completed-selected-store') expect(await verifyOperationFindings(args)).toHaveLength(1)
			yield 'actual completed verification when required'
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			const foreignStore = path.join(path.dirname(f.store.identity.filePath), 'other-selected.json')
			if (change !== 'foreign-owner')
				await writeFile(
					configPath,
					JSON.stringify({ ...config, storage: { type: 'json', path: foreignStore } }),
				)
			const before = await readFile(f.store.identity.filePath),
				gates = await f.store.list(gateSchema)
			await expect(
				verifyOperationFindings({
					...args,
					projectRoot: change === 'foreign-owner' ? path.dirname(f.repo.root) : f.repo.root,
				}),
			).rejects.toThrow(/owning-project|owner|selected store/)
			expect(await readFile(f.store.identity.filePath)).toEqual(before)
			expect(await f.store.list(gateSchema)).toEqual(gates)
			expect(calls).toBe(0)
			await expect(readFile(foreignStore)).rejects.toMatchObject({ code: 'ENOENT' })
		}
		let phases: ReturnType<typeof exercise>
		beforeEach(() => {
			phases = exercise()
		})
		for (const phase of [
			'actual Finding and original Feedback',
			'actual immutable original Review',
			'actual completed verification when required',
		])
			beforeEach(() =>
				lifetime.run(async () => {
					const started = performance.now()
					expect(await phases.next()).toMatchObject({ done: false, value: phase })
					expect(performance.now() - started, `${phase} exceeded original 5000ms`).toBeLessThanOrEqual(5000)
				}),
			)
		test(`configured Review resume refuses ${change} before any new Gate/disposition`, () =>
			lifetime.run(async () => {
				expect((await phases.next()).done).toBe(true)
			}))
	},
)

test.each(['before-Gate', 'during-disposition'] as const)(
	'configured continuation refuses selected-store drift %s and preserves original evidence',
	(boundary) =>
		lifetime.run(async () => {
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id))
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			const foreignStore = path.join(path.dirname(f.store.identity.filePath), 'not-opened.json')
			const switchStore = async () =>
				writeFile(configPath, JSON.stringify({ ...config, storage: { type: 'json', path: foreignStore } }))
			const insert = f.store.insertImmutable.bind(f.store)
			let changed = false
			const git = {
				...f.git,
				observeSourceState: async (...args: Parameters<NonNullable<typeof f.git.observeSourceState>>) => {
					const source = await f.git.observeSourceState!(...args)
					if (boundary === 'before-Gate' && !changed) {
						changed = true
						await switchStore()
					}
					return source
				},
			}
			f.store.insertImmutable = async (schema, value) => {
				const result = await insert(schema, value)
				if (
					boundary === 'during-disposition' &&
					schema === receiptSchema &&
					(value as { kind?: string }).kind === 'finding-disposition'
				) {
					changed = true
					await switchStore()
				}
				return result
			}
			try {
				await expect(
					admitTargetedVerification({
						...f,
						git,
						assessmentId: review.assessment.id,
						resume: true,
						owningProjectRoot: f.repo.root,
						verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
					}),
				).rejects.toThrow(/selected store/)
			} finally {
				f.store.insertImmutable = insert
			}
			expect(changed).toBe(true)
			expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
			expect(
				(await f.store.list(receiptSchema)).filter((row) =>
					['finding-targeted-verification', 'finding-disposition', 'finding-projection-transition'].includes(
						row.kind,
					),
				),
			).toEqual([])
			expect(await f.store.list(gateSchema)).toHaveLength(boundary === 'before-Gate' ? 0 : 1)
			await expect(readFile(foreignStore)).rejects.toMatchObject({ code: 'ENOENT' })
		}),
)

test.each(['native-lock', 'reservation', 'launch-claim', 'claim-commit'] as const)(
	'actual Gate refuses selected-store switch at %s before command effects',
	(boundary) =>
		lifetime.run(async () => {
			const configPath = path.join(f.repo.root, '.trowel/config.json'),
				config = JSON.parse(await readFile(configPath, 'utf8'))
			const root = path.dirname(f.store.identity.filePath),
				marker = path.join(root, 'actual-gate-effect'),
				foreignStore = path.join(root, 'never-opened.json')
			await writeFile(
				configPath,
				JSON.stringify({ ...config, work: { ...config.work, gate: [`printf actual-gate-ran > '${marker}'`] } }),
			)
			const finding = await auditFinding(),
				review = await f.assess('review', report(finding.finding.id))
			const lock = f.store.withRunnerLock.bind(f.store),
				admit = f.store.admitResource.bind(f.store),
				transition = f.store.appendReceiptAndTransition.bind(f.store),
				session = f.store.withSession.bind(f.store)
			let switched = false,
				depth = 0
			const switchStore = async () => {
				switched = true
				await writeFile(
					configPath,
					JSON.stringify({
						...config,
						storage: { type: 'json', path: foreignStore },
						work: { ...config.work, gate: [`printf actual-gate-ran > '${marker}'`] },
					}),
				)
			}
			f.store.withRunnerLock = async (body) =>
				lock(async () => {
					if (boundary === 'native-lock' && !switched) await switchStore()
					return body()
				})
			f.store.admitResource = async (...args) => {
				const result = await admit(...args)
				if (boundary === 'reservation' && args[1].kind === 'verification-gate-resource-reserved')
					await switchStore()
				return result
			}
			f.store.appendReceiptAndTransition = async (...args) => {
				const result = await transition(...args)
				if (boundary === 'launch-claim' && args[3].kind === 'verification-gate-launch-claimed')
					await switchStore()
				return result
			}
			f.store.withSession = async (body) => {
				depth++
				let result
				try {
					result = await session(body)
				} finally {
					depth--
				}
				if (
					boundary === 'claim-commit' &&
					depth === 0 &&
					!switched &&
					(await f.store.list(receiptSchema)).some((row) => row.kind === 'verification-gate-launch-claimed')
				)
					await switchStore()
				return result
			}
			let error: unknown
			try {
				await admitTargetedVerification({
					...f,
					assessmentId: review.assessment.id,
					owningProjectRoot: f.repo.root,
					verificationPlans: [{ findingId: finding.finding.id, phase: 'repair' }],
				})
			} catch (caught) {
				error = caught
			} finally {
				f.store.withRunnerLock = lock
				f.store.admitResource = admit
				f.store.appendReceiptAndTransition = transition
				f.store.withSession = session
			}
			expect(error).toBeInstanceOf(Error)
			expect(switched).toBe(true)
			await expect(readFile(marker)).rejects.toMatchObject({ code: 'ENOENT' })
			await expect(readFile(foreignStore)).rejects.toMatchObject({ code: 'ENOENT' })
			expect((await f.store.read(findingSchema, finding.finding.id))!.disposition).toBe('unresolved')
			const receipts = await f.store.list(receiptSchema)
			expect(receipts.filter((row) => row.kind === 'finding-disposition')).toEqual([])
			expect(receipts.filter((row) => row.kind === 'verification-gate-launch-claimed')).toHaveLength(
				boundary === 'claim-commit' ? 1 : 0,
			)
			const gates = await f.store.list(gateSchema)
			if (boundary === 'launch-claim' || boundary === 'claim-commit') {
				expect(gates).toMatchObject([{ status: 'failed', commands: [] }])
				expect(receipts.find((row) => row.kind === 'verification-gate-terminal')).toMatchObject({
					payload: { noChildLaunched: true, originalExitObserved: false },
				})
			} else expect(gates).toEqual([])
		}),
)

describe('acknowledged predecessor and full-policy retry phases', () => {
	async function* exercise() {
		const { runCandidateGates } = await import('./gates.ts'),
			{ attemptSchema, resourceSchema } = await import('../storages/models.ts')
		const root = path.dirname(f.store.identity.filePath),
			marker = path.join(root, 'multi-command-effect'),
			foreignStore = path.join(root, 'not-selected.json')
		const configPath = path.join(f.repo.root, '.trowel/config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		const policy = [`printf first >> '${marker}'`, `printf second >> '${marker}'`]
		await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: policy } }))
		const session = f.store.withSession.bind(f.store)
		let depth = 0,
			switched = false
		f.store.withSession = async (body) => {
			depth++
			let result
			try {
				result = await session(body)
			} finally {
				depth--
			}
			if (
				depth === 0 &&
				!switched &&
				(await f.store.list(receiptSchema)).some(
					(row) => row.kind === 'verification-gate-launch-claimed' && row.payload.commandIndex === 1,
				)
			) {
				switched = true
				await writeFile(
					configPath,
					JSON.stringify({
						...config,
						storage: { type: 'json', path: foreignStore },
						work: { ...config.work, gate: policy },
					}),
				)
			}
			return result
		}
		const args = {
			store: f.store,
			projectRoot: f.repo.root,
			workspace: f.workspacePath,
			candidateId: f.candidate.id,
			attemptId: (await f.store.list(attemptSchema))[0]!.id,
			step: 'repair' as const,
		}
		let failed: Awaited<ReturnType<typeof runCandidateGates>>
		try {
			failed = await runCandidateGates(args)
		} finally {
			f.store.withSession = session
		}
		expect(switched).toBe(true)
		expect(await readFile(marker, 'utf8')).toBe('first')
		expect(failed.gate).toMatchObject({
			status: 'failed',
			commands: [{ status: 'passed', stdout: { complete: true }, stderr: { complete: true } }],
		})
		const receipts = await f.store.list(receiptSchema),
			acknowledgment = receipts.find((row) => row.kind === 'verification-gate-command-acknowledged')!
		expect(acknowledgment).toMatchObject({
			payload: { commandIndex: 0, originalExitObserved: true, stdoutClosed: true, stderrClosed: true },
		})
		expect(receipts.find((row) => row.kind === 'verification-gate-launch-refused')).toMatchObject({
			payload: { commandIndex: 1, noChildLaunched: true, priorStopReceiptId: acknowledgment.id },
		})
		expect(receipts.find((row) => row.kind === 'verification-gate-terminal')).toMatchObject({
			payload: { outcome: 'failed', noChildLaunched: false, originalExitObserved: true },
		})
		const resource = (await f.store.list(resourceSchema)).find((row) => row.metadata.gateId === failed.gate.id)!
		expect(resource).toMatchObject({
			state: 'released',
			metadata: {
				lastAcknowledgedCommand: 0,
				claim: { phase: 'stopped', originalExitObserved: true, stdoutClosed: true, stderrClosed: true },
			},
		})
		await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: policy } }))
		yield 'original stopped Gate refusal with acknowledged predecessor'
		await f.store.close()
		const reopened = await WorkflowStore.open(f.store.identity)
		ownCleanup(() => reopened.close())
		expect(await reopened.read(resourceSchema, resource.id)).toEqual(resource)
		const retried = await runCandidateGates({ ...args, store: reopened, retry: true })
		expect(retried.gate).toMatchObject({ status: 'passed', commands: [{ status: 'passed' }, { status: 'passed' }] })
		expect(await readFile(marker, 'utf8')).toBe('firstfirstsecond')
		expect(await reopened.read(gateSchema, failed.gate.id)).toEqual(failed.gate)
		await expect(readFile(foreignStore)).rejects.toMatchObject({ code: 'ENOENT' })
	}
	let phases: ReturnType<typeof exercise>
	beforeEach(() => {
		phases = exercise()
	})
	beforeEach(() =>
		lifetime.run(async () => {
			const started = performance.now(),
				result = await phases.next()
			expect(result.done).toBe(false)
			expect(performance.now() - started, `${result.value} exceeded original 5000ms`).toBeLessThanOrEqual(5_000)
		}),
	)
	test('later unlaunched Gate command preserves acknowledged predecessor and permits full-policy retry after reopen', () =>
		lifetime.run(async () => {
			expect((await phases.next()).done).toBe(true)
		}))
})

test.each([
	'current-owner',
	'current-path',
	'current-branch',
	'prior-exit-flag',
	'prior-stdout-flag',
	'prior-stderr-flag',
	'duplicate-ACK',
	'foreign-ACK',
	'contradictory-ACK',
	'sole-bad-ACK',
	'missing-snapshot',
	'foreign-stop-reference',
	'current-resource-claim',
	'current-execution-claim',
	'malformed-launch-index',
	'future-launch-index',
] as const)('unlaunched Gate restoration refuses %s without overwriting current authority', (variant) =>
	lifetime.run(async () => {
		const { runCandidateGates } = await import('./gates.ts'),
			{ attemptSchema, resourceSchema } = await import('../storages/models.ts')
		const root = path.dirname(f.store.identity.filePath),
			marker = path.join(root, 'negative-predecessor-effect'),
			foreignStore = path.join(root, 'never-opened.json')
		const configPath = path.join(f.repo.root, '.trowel/config.json'),
			config = JSON.parse(await readFile(configPath, 'utf8'))
		const policy = [`printf first >> '${marker}'`, `printf second >> '${marker}'`]
		await writeFile(configPath, JSON.stringify({ ...config, work: { ...config.work, gate: policy } }))
		const session = f.store.withSession.bind(f.store)
		let depth = 0,
			injected = false,
			retained: unknown,
			retainedAcknowledgment: unknown,
			retainedConflict: unknown
		f.store.withSession = async (body) => {
			depth++
			let result
			try {
				result = await session(body)
			} finally {
				depth--
			}
			if (depth === 0 && !injected) {
				const receipts = await f.store.list(receiptSchema),
					launch = receipts.find(
						(row) => row.kind === 'verification-gate-launch-claimed' && row.payload.commandIndex === 1,
					)
				if (launch) {
					injected = true
					if (['duplicate-ACK', 'foreign-ACK', 'contradictory-ACK'].includes(variant)) {
						const prior = receipts.find((row) => row.kind === 'verification-gate-command-acknowledged')!
						await f.store.insertImmutable(receiptSchema, {
							...prior,
							id: randomUUID(),
							...(variant === 'foreign-ACK' ? { changeId: '999' } : {}),
							...(variant === 'contradictory-ACK'
								? {
										payload: {
											...prior.payload,
											originalExitObserved: false,
											outputPersistenceComplete: false,
										},
									}
								: {}),
						})
					} else if (variant === 'current-resource-claim' || variant === 'current-execution-claim') {
						await f.store.insertImmutable(receiptSchema, {
							...launch,
							id: randomUUID(),
							changeId: '999',
							payload: {
								...launch.payload,
								...(variant === 'current-resource-claim'
									? { executionId: randomUUID() }
									: { resourceId: randomUUID() }),
							},
						})
					} else if (variant === 'malformed-launch-index' || variant === 'future-launch-index') {
						const conflict = {
							...launch,
							id: randomUUID(),
							changeId: '999',
							payload: {
								...launch.payload,
								commandIndex: variant === 'malformed-launch-index' ? '1' : 2,
							},
						}
						await f.store.insertImmutable(receiptSchema, conflict)
						retainedConflict = conflict
						retainedAcknowledgment = receipts.find(
							(row) => row.kind === 'verification-gate-command-acknowledged',
						)!
					} else {
						const data = JSON.parse(await readFile(f.store.identity.filePath, 'utf8'))
						const row = data.trowelResource[String(launch.payload.resourceId)]
						if (variant === 'current-owner') row.ownerInvocationId = randomUUID()
						if (variant === 'current-path') row.path = path.join(root, 'foreign-workspace')
						if (variant === 'current-branch') row.branch = 'foreign-branch'
						if (variant === 'sole-bad-ACK') {
							const ack = receipts.find((row) => row.kind === 'verification-gate-command-acknowledged')!
							data.trowelReceipt[ack.id].payload.stdoutClosed = 'not-a-boolean'
						}
						if (variant === 'missing-snapshot')
							delete data.trowelReceipt[launch.id].payload.priorResourceSnapshot
						if (variant === 'foreign-stop-reference')
							data.trowelReceipt[launch.id].payload.priorResourceSnapshot.metadata.claim.stopReceiptId =
								randomUUID()
						if (variant.startsWith('prior-')) {
							const snapshot = data.trowelReceipt[launch.id].payload.priorResourceSnapshot
							const key =
								variant === 'prior-exit-flag'
									? 'originalExitObserved'
									: variant === 'prior-stdout-flag'
										? 'stdoutClosed'
										: 'stderrClosed'
							snapshot.metadata.claim[key] = 'not-a-boolean'
						}
						await writeFile(f.store.identity.filePath, JSON.stringify(data))
					}
					retained = await f.store.read(resourceSchema, String(launch.payload.resourceId))
					await writeFile(
						configPath,
						JSON.stringify({
							...config,
							storage: { type: 'json', path: foreignStore },
							work: { ...config.work, gate: policy },
						}),
					)
				}
			}
			return result
		}
		let error: unknown
		try {
			await runCandidateGates({
				store: f.store,
				projectRoot: f.repo.root,
				workspace: f.workspacePath,
				candidateId: f.candidate.id,
				attemptId: (await f.store.list(attemptSchema))[0]!.id,
				step: 'repair',
			})
		} catch (caught) {
			error = caught
		} finally {
			f.store.withSession = session
		}
		expect(error).toBeInstanceOf(Error)
		expect(injected).toBe(true)
		expect(await readFile(marker, 'utf8')).toBe('first')
		const receipts = await f.store.list(receiptSchema),
			launch = receipts.find(
				(row) => row.kind === 'verification-gate-launch-claimed' && row.payload.commandIndex === 1,
			)!
		expect(await f.store.read(resourceSchema, String(launch.payload.resourceId))).toEqual(retained)
		expect(
			receipts.filter((row) =>
				['verification-gate-launch-refused', 'verification-gate-terminal'].includes(row.kind),
			),
		).toEqual([])
		expect(await f.store.list(gateSchema)).toEqual([])
		await expect(readFile(foreignStore)).rejects.toMatchObject({ code: 'ENOENT' })
		if (retainedConflict) {
			const identity = f.store.identity
			await f.store.close()
			const reopened = await WorkflowStore.open(identity)
			ownCleanup(() => reopened.close())
			expect(await reopened.read(resourceSchema, String(launch.payload.resourceId))).toEqual(retained)
			const reopenedReceipts = await reopened.list(receiptSchema)
			expect(reopenedReceipts).toContainEqual(retainedConflict)
			expect(reopenedReceipts).toContainEqual(retainedAcknowledgment)
			expect(
				reopenedReceipts.filter((row) =>
					['verification-gate-launch-refused', 'verification-gate-terminal'].includes(row.kind),
				),
			).toEqual([])
			expect(await reopened.list(gateSchema)).toEqual([])
		}
	}),
)
