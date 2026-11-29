export const gatePhases = ['implement', 'repair', 'resolve-conflict', 'change-assess', 'slice-merge', 'change-merge', 'post-merge'] as const
export type GatePhase = (typeof gatePhases)[number]
