## External handoff

This mode provides a create-input contract only; it does not grant permission to use it. Use target-project `trowel change create` only when already separately authorized and the complete specification is approved.

### `change create` input

Supply the complete JSON object as one argument or raw stdin, never both. Do not pass a filename as the argument. The existing JSON contract is:

```json
{
	"outcome": "create-change",
	"change": { "title": "Short title", "body": "Complete approved markdown" },
	"slices": [
		{ "title": "Slice title", "body": "Complete vertical-slice markdown", "blockedBy": [], "readyForAgent": true }
	]
}
```

`blockedBy` is a list of zero-based indexes into `slices`; `readyForAgent` is `true` for AFK slices and `false` for HITL. Validation precedes mutation. The command requires initialized project config, a checked-out Target branch, and usable `origin`/remote Target.

`change create` does not launch a Grill, run Work or Ship, or automatically commit source changes; creating a Change does not authorize Work or Ship.

Do not claim a host is waiting for transport or ask the user to exit this external session.
