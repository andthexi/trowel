# Deferred machine-scoped jobs — unfinished WIP

**Status: preservation only. Jobs implementation is paused and unaccepted.** This branch preserves the existing J1 foundation and partial J2 source; it does not finish or ship jobs.

- **Intended branch:** `deferred/jobs`, based on S9 commit `939fb1216391b1b085b2159959ea9ba0960898f7`.
- **Tracking issue:** a self-contained draft titled “Deferred: machine-scoped jobs (J1–J4, JE and final integration)” is prepared for parent review. It has not been created; this file is not a public issue link.
- **No installed CLI:** no jobs command is registered in Trowel’s root CLI. Jobs scripts, root integration, and the four service ADRs remain deferred.
- **J1/J2 distinction:** the six-file J1 foundation was accepted and committed as `d2304cda4c332e9e15d90ff8f8c77919f3ee86e2`; current derived J2 remains unaccepted. That J1 milestone does not establish whole jobs or JE acceptance.

## Current held state

The current source retains seven intentional Create-finalization refusal regressions. They expect `held` for unaccounted execution context/policy; the current candidate reports `finalized`. No production correction is included. The guarded finalizer remains incomplete for manager-effective environment/policy coverage (**CFG-1**) and is not wired through the normal fixed Create entry (**INT-1**). All reserved/positive Stop behavior remains unaccepted.

The 3-second systemd Stop/cgroup behavior, internal operation-unit lifetime (including the unqualified 30-second setting), raw `InvocationID` representation, five-verb runtime behavior, client-death/response-loss behavior, and other runtime gaps are not qualified. JE’s actual guest/image/launcher/source-delivery/bus/runtime/teardown path is incomplete. Do not run host systemd, bus, guest, reboot, signal, credential, or service preflight actions from this branch.

## Preservation and resume boundary

The branch preserves the existing 29 `src/jobs` source/test files plus four portable offline JE Python source/test fixtures under `test/fixtures/jobs-je/`. The original source snapshot is separately archived and hash-verified by the parent. No private receipts, guest images, runtime stores, credentials, raw environment values, or scratch evidence are part of this repository handoff.

Before any future jobs implementation resumes, verify the exact accepted workflow/tooling baseline and this branch’s source identity, obtain any required fresh authority for missing JE/runtime capabilities, resolve or explicitly retain CFG-1/INT-1 holds, and re-establish unit ownership and acceptance gates. The revised deferred graph is `JE[]; J1[accepted S2 foundation]; J2[J1,JE]; J3[J2]; J4[J3]`, followed by jobs-specific root CLI/scripts/ADR/runtime integration. Workflow-only S10 no longer depends on J4; that separation does not accept jobs.

See the deferred-plan issue draft and its complete scope/acceptance checklist in the parent handoff. No issue, PR, push, merge, or runtime permission is implied by this marker.
