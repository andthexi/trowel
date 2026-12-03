import { Command } from 'commander'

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
	if (positional !== undefined && stdin) throw new Error('provide change create JSON either as an argument or via stdin, not both')
	const raw = positional ?? stdin
	if (!raw.trim()) throw new Error('change create requires non-empty JSON as one argument or via stdin')
	return raw
}

export function run(): void {
	const program = new Command()

	program.name('trowel').description('Personal CLI for Change-driven feature work').version('0.0.0')

	const changeCmd = program.command('change').description('Manage Changes')

	changeCmd
		.command('start')
		.description('Understand a user request by grilling, plan repository work, and create a Change when needed')
		.argument('[request...]', 'Initial request words')
		.action(async (requestWords: string[]) => {
			const { changeStart } = await import('./commands/change-start.ts')
			await changeStart({ request: await initialRequest(requestWords) })
		})

	changeCmd
		.command('create')
		.description('Create a Change from caller-supplied JSON without a Grill')
		.argument('[json]', 'Raw create-change JSON (or supply it via stdin)')
		.action(async (json: string | undefined) => {
			const raw = createInput(json, await pipedStdin())
			const { changeCreate } = await import('./commands/change-create')
			await changeCreate(raw)
		})

	changeCmd
		.command('list')
		.description('List all Changes in this project, newest first')
		.action(async () => {
			const { list } = await import('./commands/list/index.ts')
			await list()
		})

	changeCmd
		.command('status')
		.description("Show a Change's current state and Slice states")
		.argument('<change-id>')
		.action(async (changeId: string) => {
			const { statusChange } = await import('./commands/status/index.ts')
			await statusChange(changeId)
		})

	changeCmd
		.command('work')
		.description('Run AFK work across Changes, or on one Change when a Change id is provided')
		.argument('[change-id]')
		.option('--loop', 'Keep polling for newly actionable work')
		.action(async (changeId: string | undefined, opts: { loop?: boolean }) => {
			const { changeWork } = await import('./commands/work/index.ts')
			await changeWork(changeId, opts)
		})

	changeCmd
		.command('ship')
		.description('Ship a finished Change')
		.argument('<change-id>')
		.action(async (changeId: string) => {
			const { shipChange } = await import('./commands/ship/index.ts')
			await shipChange(changeId)
		})

	changeCmd
		.command('abort')
		.description('Abort a Change and tidy branches/orphans')
		.argument('<change-id>')
		.action(async (changeId: string) => {
			const { abortChange } = await import('./commands/abort/index.ts')
			await abortChange(changeId)
		})

	const laneCmd = program.command('lane').description('Manage interactive local implementation Lanes')

	laneCmd
		.command('start')
		.description('Start a foreground human-in-the-loop implementation Lane in a managed worktree')
		.argument('<title...>', 'Lane title/request words')
		.action(async (titleWords: string[]) => {
			const { laneStart } = await import('./commands/lane/index.ts')
			await laneStart(titleWords.join(' '))
		})

	laneCmd
		.command('continue')
		.description('Open an interactive agent session in an existing Lane worktree')
		.argument('<lane-id>')
		.action(async (laneId: string) => {
			const { laneContinue } = await import('./commands/lane/index.ts')
			await laneContinue(laneId)
		})

	laneCmd
		.command('close')
		.description('Confirm, merge a Lane into its captured Target branch, and clean up')
		.argument('<lane-id>')
		.action(async (laneId: string) => {
			const { laneClose } = await import('./commands/lane/index.ts')
			await laneClose(laneId)
		})

	laneCmd
		.command('list')
		.description('List all Lanes newest first')
		.action(async () => {
			const { laneList } = await import('./commands/lane/index.ts')
			await laneList()
		})

	program
		.command('init')
		.description('Initialise project config and schema')
		.action(async () => {
			const { init } = await import('./commands/init.ts')
			await init()
		})

	program
		.command('doctor')
		.description("Verify trowel's environment (node, gh, git, project root)")
		.action(async () => {
			const { doctor } = await import('./commands/doctor.ts')
			await doctor()
		})

	program
		.command('config')
		.description('Print the resolved effective config and loaded layers')
		.action(async () => {
			const { showConfig } = await import('./commands/config.ts')
			await showConfig()
		})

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
			expect(() => chooseInitialRequest(['add', 'feature'], 'other request')).toThrow(/either as arguments or via stdin, not both/)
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
