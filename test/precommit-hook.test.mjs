import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'

const execFileAsync = promisify(execFile)
const repositoryRoot = fileURLToPath(new URL('../', import.meta.url))
const hookPath = path.join(repositoryRoot, '.husky/pre-commit')
const nodeModulesPath = path.join(repositoryRoot, 'node_modules')

async function git(directory, ...args) {
	return execFileAsync('git', args, { cwd: directory })
}

async function tempRepository(t) {
	const directory = await mkdtemp(path.join(process.env.TMPDIR ?? tmpdir(), 'trowel-hook-'))
	t.after(() => rm(directory, { recursive: true, force: true }))
	const project = path.join(directory, 'repo with spaces')
	const bin = path.join(directory, 'bin')
	await mkdir(project, { recursive: true })
	await mkdir(bin, { recursive: true })
	await git(project, 'init', '-q')
	await git(project, 'config', 'user.name', 'Hook Test')
	await git(project, 'config', 'user.email', 'hook-test@example.invalid')
	await git(project, 'config', 'core.hooksPath', 'hooks')
	await mkdir(path.join(project, 'hooks'), { recursive: true })
	await writeFile(path.join(project, 'base.ts'), 'const base = "baseline"\n')
	await git(project, 'add', 'base.ts')
	await execFileAsync('git', ['-c', 'core.hooksPath=/dev/null', 'commit', '-m', 'baseline'], { cwd: project })
	const sourceHook = hookPath
	await writeFile(path.join(project, 'hooks/pre-commit'), `#!/bin/sh\n${await readFile(sourceHook, 'utf8')}`, {
		mode: 0o755,
	})
	await writeFile(
		path.join(project, 'eslint.config.mjs'),
		"export default [{ files: ['**/*.ts'], rules: { 'no-unused-vars': 'off' } }]\n",
	)
	await writeFile(
		path.join(project, 'package.json'),
		JSON.stringify({
			private: true,
			name: 'trowel',
			version: '0.0.0',
			scripts: { 'lint-staged': 'lint-staged --concurrent false' },
			'lint-staged': {
				'*.{js,jsx,mjs,cjs,ts,tsx,mts,cts}': 'eslint --fix',
				'*': 'prettier --write --ignore-unknown',
			},
		}),
	)
	const nodeModules = nodeModulesPath
	await symlink(nodeModules, path.join(project, 'node_modules'), 'dir')
	await writeFile(
		path.join(bin, 'pnpm'),
		`#!/bin/sh\nif [ "$1" = "lint-staged" ]; then shift; exec "${path.join(nodeModules, '.bin/lint-staged')}" "$@"; fi\nexit 99\n`,
		{ mode: 0o755 },
	)
	return { project, bin: `${bin}${path.delimiter}${process.env.PATH}` }
}

test('commit uses copied real hook and checks only index-listed files', async (t) => {
	const { project, bin } = await tempRepository(t)
	const code = 'const value="staged";\n'
	await writeFile(path.join(project, 'source.ts'), code)
	await writeFile(path.join(project, 'notes.md'), '# Staged note\n')
	await git(project, 'add', 'source.ts', 'notes.md')
	const hook = await execFileAsync('git', ['commit', '-m', 'test'], {
		cwd: project,
		env: { ...process.env, PATH: bin, PNPM_CONFIG_VERIFY_DEPS_BEFORE_RUN: 'false' },
	})
	const staged = (await git(project, 'show', 'HEAD:source.ts')).stdout
	assert.notEqual(staged, code)
	assert.equal(await readFile(path.join(project, 'source.ts'), 'utf8'), staged)
	assert.equal((await git(project, 'show', 'HEAD:notes.md')).stdout, '# Staged note\n')
	assert.equal((await git(project, 'log', '-1', '--pretty=%s')).stdout.trim(), 'test')
	assert.match(hook.stdout + hook.stderr, /eslint --fix/)
	assert.match(hook.stdout + hook.stderr, /prettier --write --ignore-unknown/)
})

test('pre-commit preserves unstaged work while committing staged file content', async (t) => {
	const { project, bin } = await tempRepository(t)
	const staged = 'const staged="commit";\n'
	const unstaged = 'const unstaged="preserve";\n'
	await writeFile(path.join(project, 'staged.ts'), staged)
	await git(project, 'add', 'staged.ts')
	await writeFile(path.join(project, 'unstaged.ts'), unstaged)
	await execFileAsync('git', ['commit', '-m', 'staged-only'], {
		cwd: project,
		env: { ...process.env, PATH: bin, PNPM_CONFIG_VERIFY_DEPS_BEFORE_RUN: 'false' },
	})
	const committed = (await git(project, 'show', 'HEAD:staged.ts')).stdout
	assert.match(committed, /const staged = "commit";/)
	assert.equal(
		await git(project, 'cat-file', '-e', 'HEAD:unstaged.ts').then(
			() => true,
			() => false,
		),
		false,
	)
	assert.equal(await readFile(path.join(project, 'unstaged.ts'), 'utf8'), unstaged)
	assert.match((await git(project, 'status', '--short')).stdout, /\?\? unstaged\.ts/)
})

test('pre-commit hook processes staged non-code', async (t) => {
	const { project, bin } = await tempRepository(t)
	await writeFile(path.join(project, 'notes.md'), 'staged text\n')
	await git(project, 'add', 'notes.md')
	await execFileAsync('git', ['commit', '-m', 'docs'], {
		cwd: project,
		env: { ...process.env, PATH: bin, PNPM_CONFIG_VERIFY_DEPS_BEFORE_RUN: 'false' },
	})
	assert.equal((await git(project, 'show', 'HEAD:notes.md')).stdout, 'staged text\n')
})
