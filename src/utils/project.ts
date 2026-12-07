import { access } from 'node:fs/promises'
import path from 'node:path'

async function exists(p: string): Promise<boolean> {
	try {
		await access(p)
		return true
	} catch {
		return false
	}
}

/**
 * Walk up from `cwd` to the nearest `.trowel/` (preferred) or `.git/` (fallback).
 * Returns the resolved project root, or null if neither is found.
 */
export async function resolveProjectRoot(cwd: string): Promise<string | null> {
	let dir = path.resolve(cwd)
	while (true) {
		const managedOwner = await managedWorktreeOwner(dir)
		if (managedOwner) return managedOwner
		if (await exists(path.join(dir, '.trowel'))) return dir
		if (await exists(path.join(dir, '.git'))) return dir
		const parent = path.dirname(dir)
		if (parent === dir) return null
		dir = parent
	}
}

async function managedWorktreeOwner(dir: string): Promise<string | null> {
	const parts = managedWorktreeParts(dir)
	if (!parts) return null
	return (await exists(path.join(parts.owner, '.trowel'))) ? parts.owner : null
}

function managedWorktreeParts(dir: string): { owner: string; worktreeKind: string } | null {
	const resolved = path.resolve(dir)
	const marker = `${path.sep}.trowel${path.sep}worktrees${path.sep}`
	const markerIndex = resolved.indexOf(marker)
	if (markerIndex === -1) return null
	const worktreeKind = resolved.slice(markerIndex + marker.length).split(path.sep)[0]!
	return isManagedWorktreeKind(worktreeKind) ? { owner: resolved.slice(0, markerIndex), worktreeKind } : null
}

function isManagedWorktreeKind(kind: string): boolean {
	return kind === 'changes' || kind === 'lanes'
}
