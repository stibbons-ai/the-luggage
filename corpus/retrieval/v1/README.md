# Synthetic retrieval corpus v1

`memories.jsonl` has one object per line: `id`, `lang` (`de` or `en`), and `text`. Each memory stands on its own; its text is the retrieval input. `queries.jsonl` has `id`, `category`, `lang`, `text`, and `relevant`, the exhaustive list of memory IDs that answer the query. IDs are unique within each file. IDs, languages and labels are evaluation metadata, not model input.

| Category | Query and answer |
| --- | --- |
| `exact_term` | Same language; the query and answer share a verbatim backtick-marked identifier from the memory. |
| `paraphrase` | Same language; the query describes the answer without its distinctive wording. |
| `de_to_en` | German query, English answer. |
| `en_to_de` | English query, German answer. |

All text is invented. Thirty topics each include same-subject memories that do not answer the question, including near misses in the query language for both cross-language categories. Each category has thirty queries; the two same-language categories are each split evenly between German and English.

Published corpus versions never change. Add or revise content in a new directory (`v2/`, then `v3/`).
