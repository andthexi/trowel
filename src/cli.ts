import { Command } from 'commander'

import { registerOperationCommands } from './commands/operation/index.ts'
import { registerRevisionCommands } from './commands/revision/index.ts'
import { registerShippingCommands } from './commands/shipping/index.ts'
import { loadExternalGrilling } from './prompts/load.ts'

async function initialRequest(requestWords: string[]): Promise<string | undefined> {
	return chooseInitialRequest(requestWords, await pipedStdin())
}

function chooseInitialRequest(requestWords: string[], stdin: string): string | undefined {
	const positional = requestWords.join(' ').trim()
	return positional ? initialRequestFromPositional(positional, stdin) : stdin || undefined
}

function initialRequestFromPositional(positional: string, stdin: string): string {
	if (stdin) throw new Error('provide the change start request either as arguments or via stdin, not both')
	return positional
}

async function pipedStdin(): Promise<string> {
	if (process.stdin.isTTY) return ''
	const chunks: Buffer[] = []
	for await (const chunk of process.stdin) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
	return Buffer.concat(chunks).toString('utf8').trim()
}

function createInput(positional: string | undefined, stdin: string): string {
	if (positional !== undefined && stdin)
		throw new Error('provide change create JSON either as an argument or via stdin, not both')
	const raw = positional ?? stdin
	if (!raw.trim()) throw new Error('change create requires non-empty JSON as one argument or via stdin')
	return raw
}

export function run(): void {
	const program = new Command()

	program.name('trowel').description('Personal CLI for Change-driven feature work').version('0.0.0')

	const changeCmd = program
		.command('change')
		.description('Manage Change lifecycle and AFK work for the current project')
	changeCmd.addHelpText(
		'after',
		'\nPrerequisite: run inside an initialized project. Change commands read/write the configured workflow Repo; work may run configured harnesses, and ship/abort may change repository state. Examples: trowel change status 12; trowel change work 12. Missing or invalid config: run trowel init or repair .trowel/config.json manually.',
	)
	program.addHelpText(
		'after',
		'\nFor help on discussing repository work before a Change exists, run `trowel change start --help`. `change start` launches the managed Grill when run with its operational prerequisites.',
	)

	changeCmd
		.command('start')
		.description('Understand a user request by grilling, plan repository work, and create a Change when needed')
		.argument('[request...]', 'Initial request words')
		.addHelpText(
			'after',
			'Input: request words, stdin, or interactive Grill. Requires initialized project/config and installed configured `changeStart` harness. A create-change outcome additionally needs usable origin and remote Target branch; existing-change/no-Change outcomes do not. May run an agent, inspect code, create Change/Revision/Slices, and alter Git branches/worktrees. Existing/no-Change is success without updating a matched Change. Fresh runs confirm dirty-tree use. On interruption, preserve project and configured Repo state; re-enter only via `trowel change start` for its exact pending-Grill resume/discard flow. If prior writer cessation is unproven, it holds without relaunch. Do not interpret or edit `.trowel/start-change-out.json` or retry creation blindly. Missing config: `trowel init`. Example: `trowel change start add-audit-logging`.',
		)
		.addHelpText('after', () => `\n${loadExternalGrilling()}`)
		.action(async (requestWords: string[]) => {
			const { changeStart } = await import('./commands/change-start.ts')
			await changeStart({ request: await initialRequest(requestWords) })
		})

	changeCmd
		.command('create')
		.description('Create a Change from caller-supplied JSON without a Grill')
		.argument('[json]', 'Raw create-change JSON (or supply it via stdin)')
		.addHelpText(
			'after',
			'\nInput: provide the complete create-change JSON as one argument or non-empty stdin, never both. Prerequisites: initialized project with usable origin and remote Target branch; caller prepares the schema-valid Change/Slice snapshot and exact blocker references. Effects: validates before storage/Git mutation, then creates the durable Change/Revision/Slices and remote Change branch; successful creation leaves you on the new Change branch and restores captured dirty user work when possible. No Grill, prompt, harness, Work, Ship or automatic commit. Failure after admission can leave recoverable partial creation; inspect the reported exact IDs, exact stash and Repo/Git state before action; never retry. Schematic example only (ellipsis and placeholders are not valid JSON): trowel change create \'{"outcome":"create-change",...}\'.',
		)
		.action(async (json: string | undefined) => {
			const raw = createInput(json, await pipedStdin())
			const { changeCreate } = await import('./commands/change-create')
			await changeCreate(raw)
		})

	changeCmd
		.command('list')
		.description('List all Changes in this project, newest first')
		.addHelpText(
			'after',
			'\nPrerequisite: initialized project. Effects: reads Change/Slice state and may query configured Git/PR state; no storage mutation or checkout. Missing config: trowel init. Example: trowel change list.',
		)
		.action(async () => {
			const { list } = await import('./commands/list/index.ts')
			await list()
		})

	changeCmd
		.command('status')
		.description("Show a Change's current state and Slice states")
		.argument('<change-id>', 'Exact positive decimal Change id')
		.addHelpText(
			'after',
			'\nPrerequisite: initialized project and exact Change id. Effects: read-only lifecycle projection; may query configured Git/PR state, but does not finalize, write storage or switch branches. Unknown external state remains an error, not a stored-state fallback. Missing config: trowel init. Example: trowel change status 12.',
		)
		.action(async (changeId: string) => {
			const { statusChange } = await import('./commands/status/index.ts')
			await statusChange(changeId)
		})

	changeCmd
		.command('work')
		.description('Run AFK work across Changes, or on one Change when a Change id is provided')
		.argument('[change-id]', 'Exact positive decimal Change id; omit for project work')
		.option('--loop', 'Keep polling for newly actionable work')
		.addHelpText(
			'after',
			'\nPrerequisite: initialized project with configured harnesses; --loop polls at work.loopPollSeconds (project polling ends only when all Changes are terminal). Effects: may launch configured agents and mutate owned workflow/Git resources but never Ship, publish or clean up. Fully completed Changes print explicit Ship guidance. Inspect operation show and current holds before resolving unknown effects; do not rerun blindly. Example: trowel change work 12 --loop.',
		)
		.action(async (changeId: string | undefined, opts: { loop?: boolean }) => {
			const { changeWork } = await import('./commands/work/index.ts')
			await changeWork(changeId, opts)
		})

	changeCmd
		.command('ship')
		.description('Ship a finished Change')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.addHelpText(
			'after',
			'\nPrerequisite: explicit operator invocation, clean working tree, and Change/Slices at the required terminal/approved state. Effects: acquires the mutation lock; may merge/publish, finalize, cleanup managed worktrees and apply local branch-deletion policy. It does not run the AFK Work loop. Refusal explains nonterminal Slice/state guidance; change work <id> is separate. Unknown effects: inspect Change status, operation and shipping readbacks before action; never repeat blindly. Example: trowel change ship 12.',
		)
		.action(async (changeId: string) => {
			const { shipChange } = await import('./commands/ship/index.ts')
			await shipChange(changeId)
		})

	changeCmd
		.command('abort')
		.description('Abort a Change and tidy branches/orphans')
		.argument('<change-id>', 'Exact positive decimal Change id')
		.addHelpText(
			'after',
			'\nPrerequisite: explicit operator invocation and exact Change id; open or ready Changes abort directly, while review states require exact-ID confirmation. Effects: closes applicable records/PRs without merging and cleans managed worktrees; configured policy may delete local Change/Slice branches, never remote branches. Landed/done Changes require trowel change ship <id>. Cancellation is not provider rollback; inspect current state if outcome is unknown. Example: trowel change abort 12.',
		)
		.action(async (changeId: string) => {
			const { abortChange } = await import('./commands/abort/index.ts')
			await abortChange(changeId)
		})

	const laneCmd = program.command('lane').description('Manage interactive local implementation Lanes')

	laneCmd
		.command('start')
		.description('Start a foreground human-in-the-loop implementation Lane in a managed worktree')
		.argument('<title...>', 'Lane title/request words')
		.addHelpText(
			'after',
			"\nInput: title/request words. Prerequisite: initialized project and a checked-out local Target branch. If the tree is dirty, Lane start asks before proceeding and leaves that user work untouched. Effects: creates a durable Lane and managed worktree/branch, then starts an interactive configured agent session; it does not create a Change or run AFK Work. Review each chunk before the next. If a session outcome is uncertain, inspect the Lane record and worktree with `trowel lane list`; do not blindly restart. Example: trowel lane start 'Refactor parser'.",
		)
		.action(async (titleWords: string[]) => {
			const { laneStart } = await import('./commands/lane/index.ts')
			await laneStart(titleWords.join(' '))
		})

	laneCmd
		.command('continue')
		.description('Open an interactive agent session in an existing Lane worktree')
		.argument('<lane-id>', 'Exact positive decimal Lane id')
		.addHelpText(
			'after',
			'\nPrerequisite: initialized project and existing open Lane worktree. Effects: launches an interactive configured agent in that worktree; no Change lifecycle or Ship. Inspect the Lane record/worktree before continuing after an uncertain session. Example: trowel lane continue 3.',
		)
		.action(async (laneId: string) => {
			const { laneContinue } = await import('./commands/lane/index.ts')
			await laneContinue(laneId)
		})

	laneCmd
		.command('close')
		.description('Confirm, merge a Lane into its captured Target branch, and clean up')
		.argument('<lane-id>', 'Exact positive decimal Lane id')
		.addHelpText(
			'after',
			'\nPrerequisite: explicitly accept closing this Lane after reviewing all chunks and current Git state. Effects: prompts for confirmation, squash-merges into the captured Target branch and removes the managed Lane worktree; the Lane branch is retained. No Change or Ship lifecycle. Refusal retains the Lane/worktree for inspection. Example: trowel lane close 3.',
		)
		.action(async (laneId: string) => {
			const { laneClose } = await import('./commands/lane/index.ts')
			await laneClose(laneId)
		})

	laneCmd
		.command('list')
		.description('List all Lanes newest first')
		.addHelpText(
			'after',
			'\nPrerequisite: initialized project. Effects: read-only Lane metadata projection; does not enter a Lane or change branches. Closed Lane records remain so their ids are not reused. Example: trowel lane list.',
		)
		.action(async () => {
			const { laneList } = await import('./commands/lane/index.ts')
			await laneList()
		})

	program
		.command('init')
		.description('Initialise project config and schema')
		.addHelpText(
			'after',
			'\nPrerequisite: run in a Git project so Trowel can find the project root. Effects: prompts for harness and workflow storage location, validates effective config, and writes or updates only .trowel/config.json and its schema; it does not initialize or migrate workflow Repo data. Existing malformed config must be repaired manually. Declining the final confirmation writes nothing. Example: trowel init.',
		)
		.action(async () => {
			const { init } = await import('./commands/init.ts')
			await init()
		})

	program
		.command('doctor')
		.description("Verify trowel's environment (node, gh, git, project root)")
		.addHelpText(
			'after',
			'\nEffects: read-only diagnostics for Node, Git, gh/auth, configured harness and project/config resolution. It does not install tools, initialize config, repair state or contact workflow services beyond environment/auth checks. Missing config: trowel init; an invalid config must be repaired manually. Example: trowel doctor.',
		)
		.action(async () => {
			const { doctor } = await import('./commands/doctor.ts')
			await doctor()
		})

	program
		.command('config')
		.description('Print the resolved project config, effective values and config reference')
		.addHelpText(
			'after',
			'\nPrerequisite: run inside a Trowel project with valid project config. Effects: read-only; prints the resolved project config path, effective values, and config reference/defaults. Project values override schema defaults; it does not discover or merge global config. Output may contain sensitive local paths or settings. Missing config: trowel init. Invalid config is not overwritten; repair it manually. Example: trowel config.',
		)
		.action(async () => {
			const { showConfig } = await import('./commands/config.ts')
			await showConfig()
		})

	registerOperationCommands(program)
	registerRevisionCommands(program)
	registerShippingCommands(program)

	program.parseAsync(process.argv).catch((error: Error) => {
		process.stderr.write(`trowel: ${error.message}\n`)
		process.exit(1)
	})
}

if (import.meta.vitest) {
	const { describe, expect, test } = import.meta.vitest

	describe('initial request selection', () => {
		test('joins and trims positional request words', () => {
			expect(chooseInitialRequest(['  add', 'feature  '], '')).toBe('add feature')
		})

		test('uses piped request when there is no positional input', () => {
			expect(chooseInitialRequest([], 'add feature')).toBe('add feature')
		})

		test('no positional or piped request stays undefined for interactive prompt', () => {
			expect(chooseInitialRequest([], '')).toBeUndefined()
		})

		test('positional request conflicts with non-empty piped request', () => {
			expect(() => chooseInitialRequest(['add', 'feature'], 'other request')).toThrow(
				/either as arguments or via stdin, not both/,
			)
		})
	})

	describe('change create input selection', () => {
		test('preserves raw positional JSON text', () => {
			const raw = ' {"outcome":"create-change"} '
			expect(createInput(raw, '')).toBe(raw)
		})

		test('preserves raw piped JSON text', () => {
			const raw = ' {"outcome":"create-change"}\n'
			expect(createInput(undefined, raw)).toBe(raw)
		})

		test.each([undefined, '', '  \n'])('rejects missing/empty input %#', (raw) => {
			expect(() => createInput(raw, '')).toThrow(/non-empty JSON/)
		})

		test.each(['{}', '', ' \n'])('rejects both JSON channels even when positional input is %j', (positional) => {
			expect(() => createInput(positional, '{}')).toThrow(/either as an argument or via stdin, not both/)
		})
	})
}
