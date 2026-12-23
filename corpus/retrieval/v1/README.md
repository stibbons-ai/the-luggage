# Synthetic retrieval corpus v1

`memories.jsonl` has one object per line: `id`, `lang` (`de` or `en`), and `text`. Each memory stands on its own; its text is the retrieval input. `queries.jsonl` has `id`, `category`, `lang`, `text`, and `relevant`, the exhaustive list of memory IDs that answer the query. IDs are unique within each file. IDs, languages and labels are evaluation metadata, not model input.

| Category | Query and answer |
| --- | --- |
| `exact_term` | Same language; the query and answer share a verbatim backtick-marked identifier from the memory. |
| `paraphrase` | Same language; the query describes the answer without its distinctive wording. |
| `de_to_en` | German query, at least one English answer; may also list German answers. |
| `en_to_de` | English query, at least one German answer; may also list English answers. |

All text is invented. Thirty topics each include same-subject memories that do not answer the question, including near misses in the query language for both cross-language categories. Each category has thirty queries; the two same-language categories are each split evenly between German and English.

Published corpus versions never change. Add or revise content in a new directory (`v2/`, then `v3/`).

A memory is relevant if its text alone states or directly entails a correct answer, in any language. Sharing a topic or requiring a guess is not enough. For `exact_term`, every relevant memory must also contain the identifier.

## Label corrections

After the first run, before v1 was published, these corrections added answers without changing any memory or query text.

| Query | Added | Reason |
| --- | --- | --- |
| `10e` | `10d` | Reporting an empty block requires successful decoding. |
| `15g` | `15c` | The question does not specify which key; the print-view key accounts for normalized line endings. |
| `20e` | `20d` | Production only replaces queued work. |
| `22e` | `22d` | Deleting an override exposes the value below it, not necessarily the built-in value. |
| `27g` | `27c` | An unknown end does not automatically mark an entry current. |
| `28e` | `28d` | The production transition waits for its workers. |

`24d` was briefly added to `24e` and removed again because it states only what can stale a preview, not that an edit requires another review.
