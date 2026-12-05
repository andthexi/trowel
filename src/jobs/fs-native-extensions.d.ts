declare module 'fs-native-extensions' {
	export function tryLock(fd: number, options?: { shared?: boolean; offset?: number; length?: number }): boolean
	export function waitForLock(fd: number, offset?: number, length?: number, options?: { shared?: boolean }): Promise<void>
	export function unlock(fd: number, offset?: number, length?: number): void
}
