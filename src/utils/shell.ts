import { execFile } from 'node:child_process'
import { promisify } from 'node:util'

export const exec = promisify(execFile)

export type ShellResult = { ok: true; stdout: string; stderr: string } | { ok: false; error: Error }

export type ShellRunner = (cmd: string, args: string[]) => Promise<ShellResult>

export const tryExec: ShellRunner = async (cmd, args) => {
	try {
		const { stdout, stderr } = await exec(cmd, args)
		return { ok: true, stdout, stderr }
	} catch (error) {
		return { ok: false, error: error as Error }
	}
}

export function parseSemver(s: string): string | undefined {
	const m = s.trim().match(/(\d+\.\d+\.\d+)/)
	return m?.[1]
}
