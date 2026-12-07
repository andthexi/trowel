import { spawn } from 'node:child_process'

import { readControlledGit } from './git-read-controller.ts'

/** Fixed read-only commands, separate byte pipes, one controller-originated fork.
 * Shell children do not inherit Node's thread-heavy address space. No observations
 * survive this call; every admission boundary obtains fresh Git data.
 */
export function readGitSourceMetadata(worktreePath: string): Promise<Buffer[]> {
	const controlled = readControlledGit({ kind: 'metadata', cwd: worktreePath })
	if (controlled) return controlled
	const commands = [
		'rev-parse HEAD HEAD^{tree} --symbolic-full-name HEAD',
		'for-each-ref --format="%(refname)%00%(objectname)%00%(symref)"',
		'status --porcelain -z --untracked-files=all',
		'ls-files --stage -z',
		'ls-files -v -z',
		'ls-files --others --exclude-standard -z',
		'ls-files --others --ignored --exclude-standard -z',
	]
	return new Promise((resolve, reject) => {
		const script = commands.map((command, index) => `git -C "$1" ${command} >&${index + 3} || exit $?`).join('\n')
		const child = spawn('sh', ['-c', script, 'trowel-source-observation', worktreePath], {
			stdio: ['ignore', 'ignore', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe', 'pipe'],
		})
		const outputs: Buffer[][] = commands.map(() => [])
		const lengths = commands.map(() => 0)
		let failure: Error | null = null
		const stderr: Buffer[] = []
		let stderrLength = 0
		child.stderr?.on('data', (bytes: Buffer) => {
			stderrLength += bytes.length
			if (stderrLength <= 64 * 1024) stderr.push(bytes)
		})
		child.on('error', (error) => {
			failure = error
		})
		for (const [index, stream] of child.stdio.slice(3).entries()) {
			if (!stream || !('on' in stream)) {
				failure = new Error('Git source observation pipe is missing.')
				continue
			}
			stream.on('error', (error: Error) => {
				failure = error
			})
			stream.on('data', (bytes: Buffer) => {
				lengths[index]! += bytes.length
				if (lengths[index]! > 64 * 1024 * 1024)
					failure = new Error('Git source observation exceeds its output bound.')
				else outputs[index]!.push(bytes)
			})
		}
		// close, not exit, acknowledges every captured pipe even on refusal.
		child.on('close', (code, signal) => {
			if (failure) reject(failure)
			else if (code !== 0 || signal !== null)
				reject(
					new Error(
						`Git source observation failed (${code ?? signal}): ${Buffer.concat(stderr).toString('utf8')}`,
					),
				)
			else resolve(outputs.map((chunks) => Buffer.concat(chunks)))
		})
	})
}
