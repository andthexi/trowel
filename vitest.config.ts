import { defineConfig } from 'vitest/config'

export default defineConfig({
	test: {
		include: ['src/**/*.{test,spec}.ts'],
		includeSource: ['src/**/*.ts'],
		setupFiles: ['./test/setup-clean-git-env.ts'],
		pool: 'threads',
	},
})
