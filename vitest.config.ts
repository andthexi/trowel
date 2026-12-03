import { defineConfig } from 'vitest/config'

// Clean hook-inherited Git paths before forked test workers inherit the environment.
for (const key of ['GIT_DIR', 'GIT_INDEX_FILE', 'GIT_WORK_TREE', 'GIT_PREFIX', 'GIT_OBJECT_DIRECTORY', 'GIT_COMMON_DIR']) {
	delete process.env[key]
}

export default defineConfig({
	test: {
		include: ['src/**/*.{test,spec}.ts'],
		includeSource: ['src/**/*.ts'],
	},
})
