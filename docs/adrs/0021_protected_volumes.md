# ADR 0021: Protected Volumes

* **Status:** Accepted
* **Date:** 2026-12-22
* **Extends:** ADR 0019 (file identity and the one write door)

## Context

A host protects files by name (`register_protected_vfs_targets`): a mutation that would replace or shadow one goes to
the host's protected-write handler, whoever makes it. Some hosts also have folders of configuration that steers what a
machine does next (insetu's prompts and routines). A person edits, renames and deletes files there freely; a machine
should only propose changes. File-level targets can't say that: they apply to every origin, a host's handler refuses
moves of protected files outright (a person's rename too), and a target names a fixed path, not a folder a setting can
place anywhere.

## Decision

1. **`register_protected_volumes(*volumes)`** registers volumes (such as `ctx://prompts`) whose files only a person
   writes directly. A save, move or delete that writes a file in one, from any origin whose class isn't `human`
   (machines, and the host's upkeep `system`), goes to the protected-write handler like a protected target. A person's
   own writes there are ordinary writes.
2. **Judged by identity.** The door matches the file's identity (`FileIdentity.volume`, the mounted volume that holds
   it), so every spelling of a path into the volume counts: the URI in any case, a link from another volume, a host
   path. A move counts when its source or its destination is in a protected volume.
3. **`is_protected_vfs_target` answers the same way**, by the active origin, so a host that sorts a batch by it (a
   protected path to the handler, the rest to `execute_vfs_batch`, which is not split) agrees with the door.
4. A confirmed protected write (`execute_confirmed_protected_write`) passes, as it does for protected targets.
5. **`register_protected_folders(source)`** does the same for real folders that aren't volumes of their own (the other
   places a host's loaders read the same configuration from: templates, legacy folders). `source(workspace_id)` names
   them for the write's workspace and the frame's (a host rule may exempt by either), whether or not they exist yet, and a write counts when the folder's identity
   contains the file's (so a link or another volume's path into the folder counts too) or the file's contains the
   folder's (a delete or move of a folder holding one). A move whose destination is a folder on disk is judged by where
   it lands inside it: a file moved into a folder that holds a protected one lands beside it and is ordinary, while a
   folder that lands as one, or lands holding one, counts (12-22, from Gemini's closeout). Any other destination is
   judged whole, holding included, even when a later operation of the batch writes into it (it doesn't exist yet when
   the move runs), and a move whose destination was a folder at the check and isn't at commit is refused. The folders' identities are kept for up to a second, and
   forgotten at a VFS reset, since a write is checked against many folders.

## Consequences

* insetu registers `ctx://prompts` and `ctx://routines` (its round 4); its handler holds a machine's save or delete
  for a person's confirmation and refuses a machine's move.
* insetu also registers the folders behind them (user and module templates, its legacy folders, each module's own
  `prompts/` and `routines/`), so no other spelling of the same file gets past.
* Registrations survive `reset_state`, like protected targets.
