# Recompute unpublished embeddings instead of persisting intermediate vectors

Generation and indexing are separate operations but generation alone is not a durable recovery point. Keep unpublished vectors in bounded memory only, including between handlers. Persist the work identity and reproducible inputs, never the vector in a job, event or checkpoint. After a crash, regenerate missing vectors from the retained content and the same embedding configuration. Confirm indexing before marking the work complete.

This trades extra inference after interruption or index loss for simpler storage and backups. It does not require byte-identical floating-point output to prevent duplicate index entries.

Source: Daniel, design interview, 2026-12-23, Q63: “Nein, sorry. Frage 63. Dann, ach so, bei Absturz neu berechnet. Ja. Es ist idempotent. Ja, nein, C. Alles was wir deterministisch neu berechnen können, ist okay, wenn wir das machen nach einem Abbruch.”
