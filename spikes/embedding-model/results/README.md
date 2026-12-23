# Embedding model spike results

**Default: `qwen3-embedding:4b`.** It led macro MRR@10 at 0.7984. Every paired 95% interval against it excluded zero, so throughput did not break a tie. Its cross-language Recall@5 was 0.7333 (German queries) and 0.9500 (English queries), its measured context ceiling is 32,767 tokens, and its upstream Apache-2.0 license permits commercial use and redistribution alongside MIT code, subject to Apache-2.0 terms.

## Run and configuration

Run started 2026-12-23 17:16:12 UTC on a Mac Studio (`Mac16,9`, Apple M4 Max, 128 GiB) with Ollama 0.40.25. Initial 1/5/15-minute loads: 10.85 / 8.00 / 7.79. Reproduce from the repository root with `cargo run --release --locked --manifest-path spikes/embedding-model/Cargo.toml` after pulling the four tags and checking their digests. Ollama must be running locally and the pinned tokenizer files must be reachable. Every embed request used `truncate: false`; only the server-default context diagnostic omitted explicit `num_ctx` (the smaller of the card and tag limits). [Run metadata](run.json) records the exact tag manifests and pinned card URLs. The harness overwrites the result JSON only after all measurements finish and the tag digests are confirmed unchanged.

| Ollama tag | Served weights / runner | Digest | Upstream license |
| --- | --- | --- | --- |
| `embeddinggemma-2:latest` | `nvfp4` SafeTensors / MLX | `eaff2253e2bac3d274a149848ff2af480c47c42d28c81ee7b4ced9246e3d9ba0` | Apache-2.0 |
| `bge-m3:latest` | `F16` GGUF / GGML | `7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab` | MIT |
| `qwen3-embedding:0.6b` | `Q8_0` GGUF / GGML | `ac6da0dfba84a81fdbfbaf330198c33cd77c4cdfc53e8bc50eb581914a15621d` | Apache-2.0 |
| `qwen3-embedding:4b` | `Q4_K_M` GGUF / GGML | `df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907` | Apache-2.0 |

Prefixes below are JSON strings: `\n` means a newline, and `""` means no prefix. Qwen uses the card's instruction format with a task-specific English instruction; raw query text follows the colon with no extra space.

| Model | Query prefix | Document prefix |
| --- | --- | --- |
| [EmbeddingGemma 2](https://huggingface.co/google/embeddinggemma-2/blob/f9972ac22e696a105c482202646979e33e4b5a1e/README.md) | `"task: search result \| query: "` | `"title: none \| text: "` |
| [BGE-M3](https://huggingface.co/BAAI/bge-m3/blob/5617a9f61b028005a4858fdac845db406aefb181/README.md) | `""` | `""` |
| [Qwen 0.6B](https://huggingface.co/Qwen/Qwen3-Embedding-0.6B/blob/97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3/README.md), [Qwen 4B](https://huggingface.co/Qwen/Qwen3-Embedding-4B/blob/5cf2132abc99cad020ac570b19d031efec650f2b/README.md) | `"Instruct: Given a search query, retrieve relevant passages that answer the query\nQuery:"` | `""` |

The Gemma card forbids `float16` activations. All returned vectors passed the nonempty and finite checks (no NaN); the tag's weight quantization and finite outputs do not establish its internal activation dtype or rule out degradation. These results compare served artifacts, not upstream full-precision checkpoints.

## Retrieval quality

Exact dense cosine ranking over all 150 memories in [corpus v1](../../../corpus/retrieval/v1/README.md). Recall@k is the fraction of labeled relevant memories retrieved; MRR@10 uses the first relevant rank and is zero if not found. Each category has 30 queries; macro averages weight categories equally. [Raw rankings and intervals](quality.json) retain each query's top ten IDs and scores.

| Model | Category | Recall@1 | Recall@5 | MRR@10 |
| --- | --- | ---: | ---: | ---: |
| Qwen 4B | Macro | 0.6667 | 0.9125 | 0.7984 |
| Qwen 4B | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| Qwen 4B | `paraphrase` | 0.8333 | 0.9667 | 0.8944 |
| Qwen 4B | `de_to_en` | 0.3333 | 0.7333 | 0.5276 |
| Qwen 4B | `en_to_de` | 0.5167 | 0.9500 | 0.7714 |
| BGE-M3 | Macro | 0.5250 | 0.8375 | 0.6844 |
| BGE-M3 | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| BGE-M3 | `paraphrase` | 0.3333 | 0.8000 | 0.5674 |
| BGE-M3 | `de_to_en` | 0.3000 | 0.7333 | 0.5062 |
| BGE-M3 | `en_to_de` | 0.4833 | 0.8167 | 0.6642 |
| Qwen 0.6B | Macro | 0.5000 | 0.8333 | 0.6618 |
| Qwen 0.6B | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| Qwen 0.6B | `paraphrase` | 0.5333 | 0.9333 | 0.7139 |
| Qwen 0.6B | `de_to_en` | 0.1833 | 0.5500 | 0.3498 |
| Qwen 0.6B | `en_to_de` | 0.3000 | 0.8500 | 0.5837 |
| EmbeddingGemma 2 | Macro | 0.5042 | 0.7625 | 0.6376 |
| EmbeddingGemma 2 | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| EmbeddingGemma 2 | `paraphrase` | 0.5333 | 0.9000 | 0.6898 |
| EmbeddingGemma 2 | `de_to_en` | 0.2167 | 0.4167 | 0.3470 |
| EmbeddingGemma 2 | `en_to_de` | 0.2833 | 0.7333 | 0.5137 |

The label correction followed a review that had seen the first run's scores. All models were rerun with the seven corrected relevance lists, unchanged memory and query text, and explicit context limits. The table compares complete runs, not a rescore of the old rankings. First-run raw results are in commit `59a5e9c`.

| Model | Macro Recall@1, first → rerun | Macro Recall@5, first → rerun | Macro MRR@10, first → rerun |
| --- | ---: | ---: | ---: |
| Qwen 4B | 0.6792 → 0.6667 | 0.9083 → 0.9125 | 0.7850 → 0.7984 |
| BGE-M3 | 0.5208 → 0.5250 | 0.8333 → 0.8375 | 0.6627 → 0.6844 |
| Qwen 0.6B | 0.4958 → 0.5000 | 0.8333 → 0.8333 | 0.6431 → 0.6618 |
| EmbeddingGemma 2 | 0.4875 → 0.5042 | 0.7500 → 0.7625 | 0.6051 → 0.6376 |

Paired percentile bootstrap: 10,000 resamples of the per-query MRR@10 differences within each category, then macro-averaged. Intervals are per comparison, not simultaneous, and do not account for dependence across queries on the same topic. They describe this synthetic benchmark, not production quality.

| Left − right | Macro MRR@10 difference | 95% interval |
| --- | ---: | ---: |
| Qwen 4B − BGE-M3 | +0.1139 | [+0.0583, +0.1712] |
| Qwen 4B − Qwen 0.6B | +0.1365 | [+0.0875, +0.1861] |
| Qwen 4B − EmbeddingGemma 2 | +0.1607 | [+0.1003, +0.2223] |
| BGE-M3 − Qwen 0.6B | +0.0226 | [−0.0299, +0.0746] |
| BGE-M3 − EmbeddingGemma 2 | +0.0468 | [−0.0082, +0.1030] |
| Qwen 0.6B − EmbeddingGemma 2 | +0.0242 | [−0.0270, +0.0728] |

The winner is unchanged, with no ties against it in either run. Among nonleaders, only BGE-M3 versus Gemma changed from excluding zero to including it; the rule does not use that comparison. If there were a tie, the rule would use short-workload document tokens/s, subject to license, context and cross-language Recall@5. BGE-M3 trails the leader by 0.1333 on `en_to_de`; Qwen 0.6B trails by 0.1833 on `de_to_en`; Gemma trails by 0.3167 on `de_to_en` and 0.2167 on `en_to_de`. Each would fail the 0.10 guard.

## Warm throughput and context

Each of three interleaved rounds warmed each model separately for each workload. The short workload embedded 150 chunks of 17–53 Ollama tokens in batches of 16 (last batch: six). The long workload joined consecutive groups of 15 memory texts with blank lines, using one document prefix per input, and embedded all ten inputs in a single batch. Token counts include prefixes and special tokens. Rates divide summed `prompt_eval_count` or completed texts by summed client wall time. [Raw timings](throughput.json) include every batch, warmup, sample and before/after 1/5/15-minute load (1-minute range: 15.63–25.94).

Single-query latency pools the same 12 inputs per repeat (36 timings/model) at batch size one. Every tenth query was sampled, yielding only `exact_term` and `de_to_en` queries. Timings include local HTTP and response decoding, not a service-level target.

| Model | Dimensions | Short tokens/s: median [min–max] | Short texts/s: median [min–max] | Query ms: median [min–max] |
| --- | ---: | ---: | ---: | ---: |
| EmbeddingGemma 2 | 768 | 8,891.9 [8,863.9–9,426.3] | 251.00 [250.20–266.08] | 8.32 [7.43–17.50] |
| BGE-M3 | 1,024 | 2,908.9 [2,745.1–2,920.0] | 86.23 [81.38–86.56] | 12.19 [11.61–16.78] |
| Qwen 0.6B | 1,024 | 2,629.2 [2,367.0–2,647.8] | 85.09 [76.60–85.69] | 13.22 [12.07–24.25] |
| Qwen 4B | 2,560 | 632.7 [593.1–635.3] | 20.48 [19.20–20.56] | 59.71 [42.88–69.76] |

| Model | Long tokens/input | Long tokens/s: median [min–max] | Long texts/s: median [min–max] |
| --- | ---: | ---: | ---: |
| EmbeddingGemma 2 | 400–487 | 25,860.0 [25,105.4–26,249.7] | 59.65 [57.91–60.55] |
| BGE-M3 | 445–537 | 12,589.7 [11,123.4–13,108.9] | 26.34 [23.27–27.42] |
| Qwen 0.6B | 411–493 | 9,902.1 [7,124.4–10,067.7] | 22.03 [15.85–22.40] |
| Qwen 4B | 411–493 | 1,501.6 [1,497.9–1,503.7] | 3.34 [3.33–3.35] |

The context probe uses the document prefix and repeated `apple`, calibrated to one token per word after fixed overhead. The largest accepted value is the actual returned count at the boundary, not the configured value. In both modes for every model, adding one more word caused an explicit context error. [Raw probes](context.json) contain the accepted counts and refusal messages. These are acceptance boundaries on the tested runner, not long-input retrieval scores.

| Model | Card tokens | Ollama tag metadata | Largest accepted, default | Explicit `num_ctx` | Largest accepted, explicit | Usable on this setup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| EmbeddingGemma 2 | 8,192 | 262,144 | 8,192 | 8,192 | 8,192 | 8,192 |
| BGE-M3 | 8,192 | 8,192 | 2,048 | 8,192 | 2,048 | 2,048 |
| Qwen 0.6B | 32,768 | 32,768 | 32,767 | 32,768 | 32,767 | 32,767 |
| Qwen 4B | 32,768 | 40,960 | 40,959 | 32,768 | 32,767 | 32,767 |

Gemma's default refusal reported 8,193 tokens against 8,192; probing did not allocate the advertised 262,144. BGE's explicit `num_ctx` did not raise its observed limit. Both Qwen variants accepted 32,767 tokens with `num_ctx=32768` and rejected the next token, so 32,767 is the usable ceiling. The 4B server default accepted more than the upstream card limit.

## Tokenizer audit

The Rust `tokenizers` crate encoded the same inputs sent one at a time to Ollama: all 150 documents, all 120 queries, and eight edge inputs (mixed-form umlauts, a composed/decomposed sentence pair, emoji, code, whitespace runs, whitespace-only source, and raw input with an empty prefix). Normal document/query prefixes were included; edges used the query prefix except the explicit empty-prefix case. [Raw counts](token-counts.json) contain all 1,112 comparisons, edge strings, download URLs, revisions and hashes. The tokenizer assets are not in the repository.

| Model | Pinned tokenizer asset | SHA-256 | Mismatches with / without special tokens (of 278 each) |
| --- | --- | --- | ---: |
| EmbeddingGemma 2 | [f9972ac22e696a105c482202646979e33e4b5a1e](https://huggingface.co/google/embeddinggemma-2/resolve/f9972ac22e696a105c482202646979e33e4b5a1e/tokenizer.json) | `4d777ef5bdc1aa36227abdfb77c3e49e7b9c892d16e1b6bda41c393504828be4` | 0 / 278 |
| BGE-M3 | [5617a9f61b028005a4858fdac845db406aefb181](https://huggingface.co/BAAI/bge-m3/resolve/5617a9f61b028005a4858fdac845db406aefb181/tokenizer.json) | `21106b6d7dab2952c1d496fb21d5dc9db75c28ed361a05f5020bbba27810dd08` | 2 / 278 |
| Qwen 0.6B | [97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3](https://huggingface.co/Qwen/Qwen3-Embedding-0.6B/resolve/97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3/tokenizer.json) | `def76fb086971c7867b829c23a26261e38d9d74e02139253b38aeb9df8b4b50a` | 2 / 278 |
| Qwen 4B | [5cf2132abc99cad020ac570b19d031efec650f2b](https://huggingface.co/Qwen/Qwen3-Embedding-4B/resolve/5cf2132abc99cad020ac570b19d031efec650f2b/tokenizer.json) | `83cdf8c3a34f68862319cb1810ee7b1e2c0a44e0864ae930194ddb76bb7feb8d` | 2 / 278 |

With special tokens all 270 corpus inputs matched for every model. BGE counted 7 vs Ollama's 6 on whitespace runs and 3 vs 2 on whitespace-only input. Both Qwen variants counted 35 vs Ollama's 37 on mixed-form umlauts. The local Qwen tokenizer normalizes to NFC: it counted 26 in both forms of the paired sentence, while Ollama counted 26 in NFC and 31 in NFD. Omitting special tokens undercounted all inputs. For Qwen, local counting is a budget estimate that can be too low on decomposed text. With explicit `num_ctx` and `truncate: false`, Ollama rejects overflow; split oversized documents rather than truncating.
