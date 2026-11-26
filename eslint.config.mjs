import config from 'xi-configs/eslint/node-ts'

export default [
	...config,
	{ ignores: ['.trowel/**'] },
	{
		files: ['**/*.ts'],
		rules: {
			// Validation pipes and deliberately invalid test fixtures use explicit any.
			'@typescript-eslint/no-explicit-any': 'off',
			// In-source tests use typeof import() to type vi.importActual without runtime imports.
			'@typescript-eslint/consistent-type-imports': [
				'error',
				{ prefer: 'type-imports', disallowTypeAnnotations: false },
			],
		},
	},
]
