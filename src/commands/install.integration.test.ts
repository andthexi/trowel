import { spawnSync } from 'node:child_process'
import { constants } from 'node:fs'
import { access, chmod, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { delimiter, dirname, join, relative, resolve } from 'node:path'

import { expect, test } from 'vitest'

const repository = resolve(import.meta.dirname, '../..')
const installerSource = join(repository, 'scripts/install.sh')
const launcherSource = join(repository, 'bin/trowel')
const scratch = process.env.TMPDIR ?? '/home/hermes/.hermes/cache/scratch'

async function executableOnPath(name: string): Promise<string> {
	for (const directory of (process.env.PATH ?? '').split(delimiter)) {
		const candidate = resolve(directory, name)
		try {
			await access(candidate, constants.X_OK)
			return candidate
		} catch {
			continue
		}
	}
	throw new Error(`${name} is not available on PATH`)
}

async function makeDirectory(prefix: string): Promise<string> {
	return mkdtemp(join(scratch || tmpdir(), prefix))
}

async function makeTools(root: string, options: { node?: boolean; npm?: boolean } = {}) {
	const tools = join(root, 'isolated tools')
	await mkdir(tools, { recursive: true })
	await symlink(await executableOnPath('bash'), join(tools, 'bash'))
	await symlink(await executableOnPath('readlink'), join(tools, 'readlink'))
	await symlink(await executableOnPath('dirname'), join(tools, 'dirname'))
	if (options.node !== false) {
		await writeFile(join(tools, 'node'), '#!/bin/sh\nprintf \'%s\\n\' "${TROWEL_NODE_VERSION:-v24.11.0}"\n')
		await chmod(join(tools, 'node'), 0o755)
	}
	if (options.npm !== false) {
		await writeFile(
			join(tools, 'npm'),
			'#!/bin/sh\nprintf \'%s\\0\' "$PWD" "$@" > "$TROWEL_NPM_LOG"\nexit "${TROWEL_NPM_EXIT:-0}"\n',
		)
		await chmod(join(tools, 'npm'), 0o755)
	}
	return tools
}

async function makeCheckout(root: string) {
	const checkout = join(root, 'source checkout with spaces')
	await mkdir(join(checkout, 'scripts'), { recursive: true })
	await mkdir(join(checkout, 'src'), { recursive: true })
	await mkdir(join(checkout, 'bin'), { recursive: true })
	await mkdir(join(checkout, 'node_modules/.bin'), { recursive: true })
	await writeFile(join(checkout, 'package.json'), await readFile(join(repository, 'package.json')))
	await writeFile(join(checkout, 'src/main.ts'), 'fixture entrypoint\n')
	await writeFile(join(checkout, 'bin/trowel'), await readFile(launcherSource))
	await chmod(join(checkout, 'bin/trowel'), 0o755)
	await writeFile(join(checkout, 'scripts/install.sh'), await readFile(installerSource))
	await chmod(join(checkout, 'scripts/install.sh'), 0o755)
	const tsx = join(checkout, 'node_modules/.bin/tsx')
	await writeFile(
		tsx,
		'#!/bin/sh\nprintf \'%s\\0\' "$PWD" "$@" > "$TROWEL_LAUNCH_LOG"\nexit "${TROWEL_CHILD_EXIT:-0}"\n',
	)
	await chmod(tsx, 0o755)
	return { checkout, tsx }
}

function callEnvironment(tools: string, extra: Record<string, string> = {}) {
	return { ...process.env, ...extra, PATH: tools }
}

function decodeNulFile(content: string): string[] {
	return content.split('\0').slice(0, -1)
}

async function installAliases(root: string, script: string) {
	const relativePath = join(root, 'relative installer alias', 'install')
	const secondRelativePath = join(root, 'second relative installer alias', 'install')
	const absolutePath = join(root, 'absolute installer alias', 'install')
	await mkdir(dirname(relativePath), { recursive: true })
	await mkdir(dirname(secondRelativePath), { recursive: true })
	await mkdir(dirname(absolutePath), { recursive: true })
	await symlink(relative(dirname(relativePath), script), relativePath)
	await symlink(relativePath, secondRelativePath)
	await symlink(relative(dirname(absolutePath), secondRelativePath), absolutePath)
	return absolutePath
}

async function launcherAliases(root: string, script: string) {
	const relativePath = join(root, 'relative launcher alias', 'trowel')
	const secondRelativePath = join(root, 'second relative launcher alias', 'trowel')
	const absolutePath = join(root, 'absolute launcher alias', 'trowel')
	await mkdir(dirname(relativePath), { recursive: true })
	await mkdir(dirname(secondRelativePath), { recursive: true })
	await mkdir(dirname(absolutePath), { recursive: true })
	await symlink(relative(dirname(relativePath), script), relativePath)
	await symlink(relativePath, secondRelativePath)
	await symlink(relative(dirname(absolutePath), secondRelativePath), absolutePath)
	return absolutePath
}

test('installer resolves its owning checkout and invokes only exact npm link from that checkout', async () => {
	const root = await makeDirectory('trowel-installer-success-')
	try {
		const tools = await makeTools(root)
		const { checkout } = await makeCheckout(root)
		const caller = join(root, 'unrelated caller project')
		const npmLog = join(root, 'npm invocation')
		await mkdir(caller)
		await writeFile(join(caller, 'keep.txt'), 'caller bytes\n')
		const installer = await installAliases(root, join(checkout, 'scripts/install.sh'))
		const result = spawnSync(installer, [], {
			cwd: caller,
			env: callEnvironment(tools, { TROWEL_NPM_LOG: npmLog }),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status, result.stderr).toBe(0)
		expect(decodeNulFile(await readFile(npmLog, 'utf8'))).toEqual([checkout, 'link'])
		expect(result.stdout).toContain(`Trowel linked globally from ${checkout}.`)
		expect(await readFile(join(caller, 'keep.txt'), 'utf8')).toBe('caller bytes\n')
		expect(await readFile(join(checkout, 'src/main.ts'), 'utf8')).toBe('fixture entrypoint\n')
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})

test.each([
	{ name: 'package.json', remove: (checkout: string) => join(checkout, 'package.json') },
	{ name: 'src/main.ts', remove: (checkout: string) => join(checkout, 'src/main.ts') },
	{ name: 'bin/trowel', remove: (checkout: string) => join(checkout, 'bin/trowel') },
	{ name: 'local tsx', remove: (checkout: string) => join(checkout, 'node_modules/.bin/tsx') },
])('installer refuses missing $name before npm link', async ({ remove }) => {
	const root = await makeDirectory('trowel-installer-missing-')
	try {
		const tools = await makeTools(root)
		const { checkout } = await makeCheckout(root)
		const npmLog = join(root, 'npm invocation')
		const target = remove(checkout)
		await rm(target)
		const result = spawnSync(join(checkout, 'scripts/install.sh'), [], {
			cwd: root,
			env: callEnvironment(tools, { TROWEL_NPM_LOG: npmLog }),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status, result.stderr).toBe(1)
		expect(result.stderr).toMatch(/not found|not found\.|Run pnpm install/i)
		await expect(access(npmLog)).rejects.toMatchObject({ code: 'ENOENT' })
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})

test('installer refuses an unavailable Node executable without invoking npm', async () => {
	const root = await makeDirectory('trowel-installer-no-node-')
	try {
		const tools = await makeTools(root, { node: false })
		const { checkout } = await makeCheckout(root)
		const npmLog = join(root, 'npm invocation')
		const result = spawnSync(join(checkout, 'scripts/install.sh'), [], {
			cwd: root,
			env: callEnvironment(tools, { TROWEL_NPM_LOG: npmLog }),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status, result.stderr).toBe(1)
		expect(result.stderr).toContain('Node.js 24.11.0 or newer')
		await expect(access(npmLog)).rejects.toMatchObject({ code: 'ENOENT' })
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})

test.each(['v20.19.0', 'v24.10.9', 'v25.0.0', 'not-a-version'])(
	'installer refuses Node version %s before npm link',
	async (version) => {
		const root = await makeDirectory('trowel-installer-node-version-')
		try {
			const tools = await makeTools(root)
			const { checkout } = await makeCheckout(root)
			const npmLog = join(root, 'npm invocation')
			const result = spawnSync(join(checkout, 'scripts/install.sh'), [], {
				cwd: root,
				env: callEnvironment(tools, { TROWEL_NODE_VERSION: version, TROWEL_NPM_LOG: npmLog }),
				encoding: 'utf8',
				timeout: 5000,
			})
			expect(result.error).toBeUndefined()
			expect(result.status, result.stderr).toBe(1)
			expect(result.stderr).toMatch(/Node.js|version/)
			await expect(access(npmLog)).rejects.toMatchObject({ code: 'ENOENT' })
		} finally {
			await rm(root, { recursive: true, force: true })
		}
	},
)

test('installer refuses when npm is unavailable and does not use host npm', async () => {
	const root = await makeDirectory('trowel-installer-no-npm-')
	try {
		const tools = await makeTools(root, { npm: false })
		const { checkout } = await makeCheckout(root)
		const toolsWithoutNpm = join(root, 'tools without npm')
		await mkdir(toolsWithoutNpm)
		for (const name of ['bash', 'readlink', 'dirname', 'node']) {
			await symlink(join(tools, name), join(toolsWithoutNpm, name))
		}
		const result = spawnSync(join(checkout, 'scripts/install.sh'), [], {
			cwd: root,
			env: callEnvironment(toolsWithoutNpm),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status, result.stderr).toBe(1)
		expect(result.stderr).toContain('npm is required')
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})

test('installer preserves npm failure status and omits its success message', async () => {
	const root = await makeDirectory('trowel-installer-npm-failure-')
	try {
		const tools = await makeTools(root)
		const { checkout } = await makeCheckout(root)
		const npmLog = join(root, 'npm invocation')
		const result = spawnSync(join(checkout, 'scripts/install.sh'), [], {
			cwd: root,
			env: callEnvironment(tools, { TROWEL_NPM_LOG: npmLog, TROWEL_NPM_EXIT: '37' }),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status, result.stderr).toBe(37)
		expect(result.stdout).not.toContain('Trowel linked globally')
		expect(decodeNulFile(await readFile(npmLog, 'utf8'))).toEqual([checkout, 'link'])
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})

test('launcher resolves mixed symlink chains and preserves caller cwd, literal argv, and child exit status', async () => {
	const root = await makeDirectory('trowel-launcher-success-')
	try {
		const tools = await makeTools(root)
		const { checkout } = await makeCheckout(root)
		const caller = join(root, 'unrelated caller project')
		const launchLog = join(root, 'tsx invocation')
		const args = ['--literal', 'space value', 'single\'double"quotes', '', 'line one\nline two']
		await mkdir(caller)
		const launcher = await launcherAliases(root, join(checkout, 'bin/trowel'))
		const result = spawnSync(launcher, args, {
			cwd: caller,
			env: callEnvironment(tools, { TROWEL_LAUNCH_LOG: launchLog, TROWEL_CHILD_EXIT: '73' }),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status, result.stderr).toBe(73)
		expect(decodeNulFile(await readFile(launchLog, 'utf8'))).toEqual([
			caller,
			join(checkout, 'src/main.ts'),
			...args,
		])
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})

test('launcher refuses a missing owning-checkout local tsx without a global fallback', async () => {
	const root = await makeDirectory('trowel-launcher-no-tsx-')
	try {
		const tools = await makeTools(root)
		const { checkout, tsx } = await makeCheckout(root)
		const launchLog = join(root, 'tsx invocation')
		await rm(tsx)
		const result = spawnSync(join(checkout, 'bin/trowel'), ['--version'], {
			cwd: root,
			env: callEnvironment(tools, { TROWEL_LAUNCH_LOG: launchLog }),
			encoding: 'utf8',
			timeout: 5000,
		})
		expect(result.error).toBeUndefined()
		expect(result.status).toBe(127)
		expect(result.stderr).toContain('node_modules/.bin/tsx')
		await expect(access(launchLog)).rejects.toMatchObject({ code: 'ENOENT' })
	} finally {
		await rm(root, { recursive: true, force: true })
	}
})
