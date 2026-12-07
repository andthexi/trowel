import type { Storage } from '../storages/types.ts'
import type { GhOps } from '../utils/gh-ops.ts'
import { createEffectiveSliceReader } from './effective-slices.ts'
import type { ClassifiedSlice } from './slice-types.ts'

export async function classifySlicesForChange(args: {
	storage: Storage
	gh: GhOps
	changeId: string
	pr: boolean
	needsRevisionLabel?: string
}): Promise<ClassifiedSlice[]> {
	const reader = createEffectiveSliceReader({
		storage: args.storage,
		gh: args.gh,
		pr: args.pr,
		needsRevisionLabel: args.needsRevisionLabel,
	})
	return reader.findSlices(args.changeId)
}
