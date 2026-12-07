# Human-approved immutable breakdown revisions

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

An approved Change/Slice breakdown is an immutable contract. Changes affect blockers, executions, evidence and shipping intent; in-place edits make prior approvals/results ambiguous.

## Decision

Blocker relationships remain declarative and one-directional: `blockedBy` is authoritative, while inverse `blocking` is derived; body trailers are not an authority. The old issue API and file `store.json` are not workflow runtime authorities. Persist relationships in the selected Equipped Repo and validate the complete graph at revision/domain admission. A proposal binds the exact active revision, complete diff/digest, impact and disposition. Approval creates a new immutable snapshot; rejection leaves it unchanged and clears only proposal-owned holds. Determine affected Slices and blocker-dependent closure. Stop affected writers and fence late results before activation. Reassess affected evidence; unaffected work may continue only through explicit unchanged-contract mapping. Material revision suspends Ship intent pending explicit reauthorization.

## Rationale and trade-offs

Exact authorization and append-only history preserve what was accepted and which work depended on it. Scoped impact avoids unrelated stops, at cost of dependency closure/evidence rebinding.

## Consequences and limitations

Approval authorizes only displayed diff/disposition; it does not waive checks, native approval or defects. It does not rewrite integration history or imply correctness. No out-of-band spec policing/migration.

## Historical relationships

- **Partial supersession —** [Backend-native blocker storage; no body trailers](./2026-05-11-backend-native-blocker-storage.md): Retains declarative `blockedBy`, one-way authority (derive inverse `blocking` rather than storing it), and rejection of body trailers as authority. Supersedes the predecessor’s issue-backend dependency API and file-backend `store.json` runtime representations, plus its statement that storage backends do not validate references. Workflow relations are Equipped Repo records; revision admission validates the graph as a domain transition. See the [Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md).

## Related decisions

[Code-authoritative workflow](./2026-11-24-code-authoritative-workflow.md), [Durable explicit shipping intent](./2026-11-24-durable-explicit-shipping-intent.md), [Bounded recovery and rework](./2026-11-24-bounded-recovery-and-rework.md)
