import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { pathToFileURL } from 'node:url'

import { afterEach, beforeEach, expect, test } from 'vitest'

import { prepareCli, type PreparedCli } from './prepared-cli.ts'

let root: string, controller: AbortController
const children: PreparedCli[] = []
beforeEach(async () => {
	root = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-prepared-cli-'))
	controller = new AbortController()
	await writeFile(path.join(root, 'package.json'), '{"type":"module"}')
})
afterEach(async () => {
	controller.abort()
	await Promise.all(children.splice(0).map((child) => child.result))
	await rm(root, { recursive: true, force: true })
})
function prepare(module = 'command.mjs'): PreparedCli {
	const child = prepareCli({
		commandModule: pathToFileURL(path.join(root, module)),
		entry: pathToFileURL(path.join(root, 'entry.mjs')),
		argv: ['literal argument', '--flag'],
		cwd: root,
		env: process.env,
		signal: controller.signal,
	})
	children.push(child)
	return child
}

test('actual import readiness precedes entry; literal argv, stdin and both output streams survive release', async () => {
	await writeFile(path.join(root, 'command.mjs'), 'export const ready = true')
	await writeFile(
		path.join(root, 'entry.mjs'),
		"import {writeFile} from 'node:fs/promises';let stdin='';for await(const bytes of process.stdin)stdin+=bytes;await writeFile('entry.json',JSON.stringify({argv:process.argv.slice(2),stdin}));process.stdout.write('actual stdout');process.stderr.write('actual stderr');",
	)
	const child = prepare()
	expect(() => child.release()).toThrow('before actual imports')
	await child.ready
	await expect(readFile(path.join(root, 'entry.json'))).rejects.toMatchObject({ code: 'ENOENT' })
	child.release('literal stdin\n')
	child.release('must not duplicate')
	expect(await child.result).toEqual({ code: 0, signal: null, stdout: 'actual stdout', stderr: 'actual stderr' })
	expect(JSON.parse(await readFile(path.join(root, 'entry.json'), 'utf8'))).toEqual({
		argv: ['literal argument', '--flag'],
		stdin: 'literal stdin\n',
	})
})

test('failed real command import refuses readiness without running entry', async () => {
	await writeFile(path.join(root, 'entry.mjs'), "throw Error('Entry must not run')")
	const child = prepare('absent.mjs')
	await expect(child.ready).rejects.toThrow('CLI imports failed before readiness')
	const result = await child.result
	expect(result.code).toBe(1)
	expect(result.stderr).not.toContain('Entry must not run')
})

test('abort closes the exact waiting child and both pipes without releasing an entry', async () => {
	await writeFile(path.join(root, 'command.mjs'), 'export const ready = true')
	await writeFile(path.join(root, 'entry.mjs'), "throw Error('Entry must not run')")
	const child = prepare()
	await child.ready
	controller.abort()
	expect(await child.result).toMatchObject({ code: null, signal: 'SIGTERM', stdout: '', stderr: '' })
})
