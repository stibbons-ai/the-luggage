# Bound forgetting to managed data, not future imports

Keep data until explicitly deleted. V1 permanent deletion is CLI-only. Preview the affected objects in human-readable or machine-readable form, require confirmation of a specific plan and reject it if the affected set has changed. A successful deletion must prevent retrieval or reconstruction from managed originals, revisions, memories, indexes and pending workflow state. It is not forensic media erasure.

To avoid reconstructing forgotten memories from retained originals, allow individual memory deletion only for standalone sources. Otherwise require deletion of the affected source or revision.

V1 has no automatic retention, in-place redaction, persistent re-import tombstones or automatic cascade through independent facts. Use the [manual replacement workflow](../correcting-sensitive-content.md) for a sensitive passage. Sync clients own upstream exclusions and checkpoints. A fresh submission may reintroduce deleted content; recovery of existing work must not.

New backups must reflect completed deletions. Earlier backups and external snapshots are outside the live deletion guarantee. Reapply later deletions on restore where records are available; an old snapshot alone cannot establish what was deleted after it was taken.

Source: Daniel, design interview, 2026-12-23, Q159: “das muss kein Version 1 Feature von Luggage sein.” Q160: “beim Meeting Sync ist es unsere Aufgabe”; Q163: “Nice to have.” Remaining recommendations: “Sonst alles ja.” Deletion granularity, Q187–Q193: “bisher alles ja”.
