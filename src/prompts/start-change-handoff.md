## Managed Grill handoff

When the shared grilling process is complete and accepted, use the host's managed handoff:

## Step 11 — Write the host's unique Final outcome transport and signal exit

- `change.title` is the short one-line Change name; `change.body` is the complete markdown Change body.
- Each Slice has a short `title`, full markdown `body`, zero-based `blockedBy` indexes into the Slice array, and `readyForAgent` (`true` for AFK, `false` for HITL).
- If reporting an existing Change, verify its exact reference through the owning new-store command/read surface, not legacy files or remote issues.
- If no repository work is needed, report the no-Change outcome with its reason.

Write exactly one outcome in place to the exact host-supplied Final outcome transport path. Do not choose another path, read or alter legacy `.trowel/start-change-out.json`, or change instruction files as transport. Then say:

> ready — exit when you're done

Do not exit the session yourself. The user closes the managed session; the host then reads the JSON and materializes a created Change.
