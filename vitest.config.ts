import { defineConfig } from 'vitest/config'

for (const key of [
	'GIT_DIR',
	'GIT_INDEX_FILE',
	'GIT_WORK_TREE',
	'GIT_PREFIX',
	'GIT_OBJECT_DIRECTORY',
	'GIT_COMMON_DIR',
]) {
	delete process.env[key]
}

export default defineConfig({
	test: {
		include: ['src/**/*.{test,spec}.ts'],
		includeSource: ['src/**/*.ts'],
		maxWorkers: 2,
		testTimeout: 5000,
		hookTimeout: 10000,
	},
})
