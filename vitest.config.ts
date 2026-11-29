import { defineConfig } from 'vitest/config'

export default defineConfig({
	test: {
		include: ['src/**/*.{test,spec}.ts'],
		includeSource: ['src/**/*.ts'],
		setupFiles: ['./test/setup-clean-git-env.ts'],
		pool: 'threads',
		// Native process/lock integration tests retain their internal concurrency;
		// unrelated files must not consume each other's bounded wall-clock budget.
		fileParallelism: false,
	},
})
