# The Luggage

The Luggage is a shared memory for AI agents. Agents can use it locally or share it across machines.

## Language

**Vault**:
An isolated body of knowledge with its own access rules. Each source, memory and fact belongs to exactly one vault.
_Avoid_: Project, profile

**Profile**:
A client context with explicit access to one or more vaults. Access to one vault implies no access to another.

**Default vault**:
The vault a profile uses when the working context does not select another authorized vault.

**Active vault**:
The vault selected for the current work. It is the default search scope even when the profile can access other vaults.

**Project**:
A scope for organizing related memories within a vault. A project does not restrict which authorized agents can read those memories.
_Avoid_: Wing, tenant

**Ingestion route**:
The rule that selects a destination vault for incoming sources. A route grants no access and does not move previously stored content.

**Exclusion**:
An ingestion rule that skips matching inputs unless a later inclusion reverses it.

**Denial**:
A mandatory rule that bars matching inputs from ingestion regardless of inclusion rules.

**Repository**:
A version-controlled origin of source files, independent of any particular checkout. A repository may contribute to several projects, and a project may draw from several repositories.

**Provenance**:
The circumstances in which content was captured, such as the originating device, branch, commit and presence of uncommitted changes.
_Avoid_: Source identity

**Source**:
The origin of remembered information, such as a session, a document or a directly submitted note. Its identity is stable within a vault across content changes; it may belong to several projects or none.

**Source revision**:
An immutable version of a source's content. A retry of the same revision is not a new revision.

**Active revision**:
The version of a source used by default search. For a snapshot, it is the lexically ready revision named by the newest accepted job with a ready revision of that source. For an append-only source, it is the newest revision whose entire history is lexically ready; search includes that history.

**Append-only source**:
A source that grows by adding content after an unchanged body, such as a continuing session. A separately identified mutable header is not part of that body.

**Part**:
The body content first introduced by one revision of an append-only source. A header-only change introduces an empty part.

**Snapshot source**:
A source whose latest complete revision replaces the previously active content without erasing its history.

**Immutable source**:
A source whose content is fixed at creation.

**Ingestion job**:
A durable request to incorporate a defined set of sources into a vault. Its identity survives a caller disconnect, restart or retry.

**Acceptance**:
The point at which the vault has durably taken custody of all required original content and can finish the job without the caller or source files.
_Avoid_: Completion, submission

**Lexical readiness**:
Whether a source revision's verbatim memories are available to exact-text search: pending, ready or failed. A revision remains pending until extraction finishes, even if some memories have been stored. For an append-only source, readiness also requires all earlier parts to be lexically ready. A job stays pending while any of its sources is pending; otherwise it is failed if any source failed, and ready if all sources are ready.

**Semantic readiness**:
Whether a source revision's required chunks have been confirmed in the vector index: pending, ready or failed. For an append-only source, readiness also requires all earlier parts to be semantically ready. A job aggregates semantic readiness the same way it aggregates lexical readiness.

**Ingestion success**:
The point at which every required source is retained, its memories are lexically searchable and all required embeddings are indexed for semantic search.
_Avoid_: Acceptance

**Partial success**:
An ingestion outcome in which some sources succeeded and others failed. The failed sources remain individually identifiable for retry.

**Ingestion failure**:
An ingestion outcome in which every source failed. The failed sources remain individually identifiable for retry.

**Interactive work**:
An operation a client is waiting for. Submissions, failed-job retries and query embeddings are preferred over the next competing background batch.

**Background work**:
Extraction and indexing of accepted jobs, including recording failure and cleaning up partial extraction. It yields briefly to interactive work before starting a competing batch.

**Revision attempt**:
The first effort to extract and index a source revision, or a later one started by an explicit retry of its failed stages. Recovery after a restart continues the same attempt.

**Memory**:
An independently retrievable, verbatim unit of information from a source. A memory may belong to several projects or none.
_Avoid_: Drawer, chunk

**Extraction**:
Identifying coherent, verbatim memories in a source revision using the structure of its contents.
_Avoid_: Summarization

**Chunk**:
A portion of a memory prepared for embedding. A memory may span multiple chunks without losing its identity.
_Avoid_: Memory

**Enrichment**:
Deriving additional information about a source or memory without changing the original content.
_Avoid_: Extraction

**Memory kind**:
The single classification from a controlled vocabulary describing what a memory represents, independent of its subject.

**Tag**:
A freely chosen subject label whose identity survives renaming. A memory may have several tags or none.

**Collection**:
A named, deliberately curated selection of memories that can be recalled together.
_Avoid_: Tag, saved search

**Diary entry**:
A memory recording an agent's observation at a particular time.

**Entity**:
A person, project, technology or other identifiable subject of knowledge. Its identity is distinct from its canonical name and aliases.

**Predicate**:
A named relationship asserted between two entities, such as `uses` or `depends_on`.

**Fact**:
An independently queryable assertion linking two entities by a predicate. A fact has provenance, may cite supporting memories and can coexist with conflicting assertions.
_Avoid_: Memory metadata, association

**Valid time**:
The period during which a fact is asserted to apply.

**Record time**:
The period during which the vault held a particular version of an assertion. A later correction can change the asserted valid time without changing what the vault knew earlier.

**Association**:
A connection derived from entities occurring together in memories. Co-occurrence does not establish a fact.

**Forgetting**:
Explicit removal of selected knowledge and its recoverable copies from the active vault. It does not prevent a new submission of that knowledge.
_Avoid_: Hiding, exclusion

**Deletion plan**:
The specific set of stored items a proposed forgetting operation would affect. Confirmation applies only to that set.

**Hybrid search**:
A search combining exact textual matches with matches based on meaning. Multiple matching chunks of a memory contribute to one result.

**Recall**:
An explicit request for project context at the start of a session, without requiring a search query.
_Avoid_: Automatic context injection

**Context budget**:
The maximum number of tokens allotted to a search or recall response. It limits the returned context, not the stored memories.
