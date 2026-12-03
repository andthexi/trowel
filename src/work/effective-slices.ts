import { enrichSlicesFromOpenPrs } from './pr-flow.ts'
import type { ClassifiedSlice } from './slice-types.ts'
import type { Storage } from '../storages/types.ts'
import type { GhOps } from '../utils/gh-ops.ts'
import { classifySlices } from '../utils/slice-state.ts'

export type EffectiveSliceReader = {
	findSlices(changeId: string): Promise<ClassifiedSlice[]>
	findSlice(changeId: string, sliceId: string): Promise<ClassifiedSlice | null>
}

export function createEffectiveSliceReader(deps: {
	storage: Storage
	gh: GhOps
	pr: boolean
	needsRevisionLabel?: string
}): EffectiveSliceReader {
	return {
		async findSlices(changeId) {
			const raw = await deps.storage.findSlices(changeId)
			const enriched = deps.pr
				? await enrichSlicesFromOpenPrs(deps.gh, changeId, raw, { needsRevisionLabel: deps.needsRevisionLabel })
				: raw
			return classifySlices(enriched)
		},
		async findSlice(changeId, sliceId) {
			const slices = await this.findSlices(changeId)
			return slices.find((s) => s.id === sliceId) ?? null
		},
	}
}
