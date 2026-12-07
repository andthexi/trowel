import { writeFile } from 'node:fs/promises'
import path from 'node:path'

import { afterEach, beforeEach, expect, test } from 'vitest'

import { setupTestRepo } from '../test-utils/git-repo.ts'
import { observeGitSourceState } from './git-ops.ts'
import { readGitSourceMetadata } from './git-source-metadata.ts'
import { exec } from './shell.ts'

let repo: Awaited<ReturnType<typeof setupTestRepo>>
beforeEach(async () => {
	repo = await setupTestRepo({ prefix: 'source-observation-' })
})
afterEach(async () => {
	await repo?.cleanup()
})

// Independent Git commands retain the original observation contract as an oracle.
test.each(['branch', 'detached', 'rename', 'index-flags'])(
	'source snapshot retains exact HEAD/ref and tracked paths: %s',
	async (mode) => {
		await writeFile(path.join(repo.root, 'name with	 tab\nnewline.txt'), 'tracked\n')
		await exec('git', ['-C', repo.root, 'add', '.'])
		await exec('git', ['-C', repo.root, 'commit', '-q', '-m', 'snapshot fixture'])
		if (mode === 'detached') await exec('git', ['-C', repo.root, 'checkout', '--detach', '-q'])
		if (mode === 'rename') await exec('git', ['-C', repo.root, 'mv', 'README.md', 'renamed README.md'])
		if (mode === 'index-flags')
			await exec('git', ['-C', repo.root, 'update-index', '--assume-unchanged', 'README.md'])
		const head = (await exec('git', ['-C', repo.root, 'rev-parse', '--verify', 'HEAD'])).stdout.trimEnd()
		const headRef = await exec('git', ['-C', repo.root, 'symbolic-ref', '-q', 'HEAD']).then(
			(result) => result.stdout.trimEnd(),
			() => 'HEAD',
		)
		const tracked = (await exec('git', ['-C', repo.root, 'ls-files', '-z'])).stdout
			.split('\0')
			.filter(Boolean)
			.sort()
		const snapshot = await observeGitSourceState(repo.root)
		expect(snapshot.head).toBe(head)
		expect(snapshot.headRef).toBe(headRef)
		expect(snapshot.treeSha).toBe(
			(await exec('git', ['-C', repo.root, 'rev-parse', '--verify', 'HEAD^{tree}'])).stdout.trimEnd(),
		)
		expect(snapshot.tracked.map((item) => item.path)).toEqual(tracked)
	},
)

test('source snapshot preserves unmerged stage paths without duplicate source entries', async () => {
	await exec('git', ['-C', repo.root, 'checkout', '-q', '-b', 'conflict-side'])
	await writeFile(path.join(repo.root, 'README.md'), 'side\n')
	await exec('git', ['-C', repo.root, 'commit', '-q', '-am', 'side'])
	await exec('git', ['-C', repo.root, 'checkout', '-q', 'main'])
	await writeFile(path.join(repo.root, 'README.md'), 'main\n')
	await exec('git', ['-C', repo.root, 'commit', '-q', '-am', 'main'])
	await expect(exec('git', ['-C', repo.root, 'merge', 'conflict-side'])).rejects.toThrow()
	const tracked = [
		...new Set((await exec('git', ['-C', repo.root, 'ls-files', '-z'])).stdout.split('\0').filter(Boolean)),
	].sort()
	const snapshot = await observeGitSourceState(repo.root)
	expect(snapshot.tracked.map((item) => item.path)).toEqual(tracked)
	expect(snapshot.dirtyPaths).toContain('README.md')
})

test('batched source metadata preserves exact independent command bytes with unusual paths', async () => {
	await writeFile(path.join(repo.root, 'new	file\nname'), 'untracked\n')
	const commands = [
		['rev-parse', 'HEAD', 'HEAD^{tree}', '--symbolic-full-name', 'HEAD'],
		['for-each-ref', '--format=%(refname)%00%(objectname)%00%(symref)'],
		['status', '--porcelain', '-z', '--untracked-files=all'],
		['ls-files', '--stage', '-z'],
		['ls-files', '-v', '-z'],
		['ls-files', '--others', '--exclude-standard', '-z'],
		['ls-files', '--others', '--ignored', '--exclude-standard', '-z'],
	]
	const expected: Buffer[] = []
	for (const args of commands)
		expected.push((await exec('git', ['-C', repo.root, ...args], { encoding: 'buffer' })).stdout)
	expect(await readGitSourceMetadata(repo.root)).toEqual(expected)
	await expect(readGitSourceMetadata(path.join(repo.root, 'absent'))).rejects.toThrow('Git source observation failed')
})
