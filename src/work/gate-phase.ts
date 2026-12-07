export type GatePhase =
	'implement' | 'repair' | 'resolve-conflict' | 'change-assess' | 'slice-merge' | 'change-merge' | 'post-merge'

export const gatePhases: GatePhase[] = [
	'implement',
	'repair',
	'resolve-conflict',
	'change-assess',
	'slice-merge',
	'change-merge',
	'post-merge',
] as const
