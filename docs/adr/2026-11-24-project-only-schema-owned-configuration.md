# Project-only schema-owned configuration

**Status:** Accepted decision\
**Decision date:** 2026-11-24\
**Implementation status:** Not established by this decision record.

## Context

Configuration must select owning project/store without hidden global precedence or hand-written validation. Operational commands need required harness/storage identity and independent optional overrides.

## Decision

Discover only the owning project’s workflow config; project values override schema defaults, and no global config is loaded or merged. Require a root harness and discriminated JSON store path. Parse and validate once through the approved schema. Harness options are flat for the selected harness; model values remain nullable/opaque, and optional per-operation harness overrides are independent nullish values rather than inherited root-field copies. Ordinary unknown object properties strip; unknown override keys fail. Init writes only prompted/existing values after confirmation; native help/diagnostics need no store effects.

## Rationale and trade-offs

Project-local authority/schema-native parsing improve reproducibility and avoid fallback; explicit identity costs config effort, strip/reject balances extensibility/typos.

## Consequences and limitations

No global config inheritance/map, fallback, legacy migration, aliases, coercion or duplicated validation. Config edits do not authorize effects/reset history. Native CLI help only; no guide namespace. The approved exact root/override shapes and unknown-key semantics are governed by this decision; this ADR does not claim runtime implementation is complete.

## Historical relationships

- **Partial supersession —** [Configurable agent harness; support `claude`, `codex`, `pi` behind a per-project choice](./2026-05-17-configurable-agent-harness.md): Replaces its nested `agent.harness`/`agent.model`, Claude default, `--harness`/`--storage` invocation overrides and harness-switch model-reset clauses with required project root identity, flat selected-harness options, nullable opaque models and per-operation nullish overrides. Preserves adapter selection, adapter invocation asymmetries and opaque model pass-through; the old config shape does not remain supported.
- **Extends —** [Init writes prompted or existing config only](./2026-06-09-init-writes-prompted-or-existing-config-only.md): Preserves writing only prompted/copied values, not hidden defaults; adds the approved required project workflow config without authorizing wholesale default writes.
- **Partial supersession —** [Worker-pool AFK loop and retired sliceStepCap](./2026-06-03-worker-pool-loop-and-retire-slice-step-cap.md): Supersedes only the requirement to reject configs containing retired `work.sliceStepCap`; the approved current schema strips ordinary unknown object properties. One claim remains one phase step: that scheduling decision is unchanged, and no step cap is restored.

## Related decisions

[Equipped JSON as sole workflow runtime authority](./2026-11-24-equipped-json-sole-runtime-authority.md), [Same-operation harness-switch preservation](./2026-11-24-same-operation-harness-switch-preservation.md)
