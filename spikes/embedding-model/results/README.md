# Embedding model spike results

**Default: `qwen3-embedding:4b`.** It led macro MRR@10 at 0.7850. Every paired 95% interval against it excluded zero, so throughput did not break a tie. Its cross-language Recall@5 was 0.7333 (German queries) and 0.9333 (English queries), its supported context is at least 2,048 tokens, and its upstream Apache-2.0 license permits commercial use and redistribution alongside MIT code, subject to Apache-2.0 terms.

## Run and configuration

Run started 2026-12-23 16:21:35 UTC on a Mac Studio (`Mac16,9`, Apple M4 Max, 128 GiB) with Ollama 0.40.25. Initial 1/5/15-minute loads: 10.62 / 10.04 / 12.27. Reproduce from the repository root with `cargo run --release --locked --manifest-path spikes/embedding-model/Cargo.toml` after pulling the four tags and checking their digests; the harness overwrites the result JSON. Ollama must be running locally and the pinned tokenizer files must be reachable. Every embed request used `truncate: false`. [Run metadata](run.json) records the exact tag manifests and pinned card URLs; the harness checked that the digests were unchanged at the end.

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
| Qwen 4B | Macro | 0.6792 | 0.9083 | 0.7850 |
| Qwen 4B | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| Qwen 4B | `paraphrase` | 0.8333 | 0.9667 | 0.8944 |
| Qwen 4B | `de_to_en` | 0.3667 | 0.7333 | 0.5276 |
| Qwen 4B | `en_to_de` | 0.5333 | 0.9333 | 0.7179 |
| BGE-M3 | Macro | 0.5208 | 0.8333 | 0.6627 |
| BGE-M3 | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| BGE-M3 | `paraphrase` | 0.3333 | 0.8000 | 0.5674 |
| BGE-M3 | `de_to_en` | 0.3000 | 0.7333 | 0.4895 |
| BGE-M3 | `en_to_de` | 0.4667 | 0.8000 | 0.5939 |
| Qwen 0.6B | Macro | 0.4958 | 0.8333 | 0.6431 |
| Qwen 0.6B | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| Qwen 0.6B | `paraphrase` | 0.5333 | 0.9333 | 0.7139 |
| Qwen 0.6B | `de_to_en` | 0.1667 | 0.5667 | 0.3331 |
| Qwen 0.6B | `en_to_de` | 0.3000 | 0.8333 | 0.5254 |
| EmbeddingGemma 2 | Macro | 0.4875 | 0.7500 | 0.6051 |
| EmbeddingGemma 2 | `exact_term` | 0.9833 | 1.0000 | 1.0000 |
| EmbeddingGemma 2 | `paraphrase` | 0.5333 | 0.9000 | 0.6898 |
| EmbeddingGemma 2 | `de_to_en` | 0.2000 | 0.4000 | 0.3095 |
| EmbeddingGemma 2 | `en_to_de` | 0.2333 | 0.7000 | 0.4212 |

Paired percentile bootstrap: 10,000 resamples of the per-query MRR@10 differences within each category, then macro-averaged. Intervals are per comparison, not simultaneous, and do not account for dependence across queries on the same topic. They describe this synthetic benchmark, not production quality.

| Left − right | Macro MRR@10 difference | 95% interval |
| --- | ---: | ---: |
| Qwen 4B − BGE-M3 | +0.1223 | [+0.0641, +0.1819] |
| Qwen 4B − Qwen 0.6B | +0.1419 | [+0.0933, +0.1921] |
| Qwen 4B − EmbeddingGemma 2 | +0.1798 | [+0.1188, +0.2426] |
| BGE-M3 − Qwen 0.6B | +0.0196 | [−0.0363, +0.0739] |
| BGE-M3 − EmbeddingGemma 2 | +0.0576 | [+0.0018, +0.1144] |
| Qwen 0.6B − EmbeddingGemma 2 | +0.0380 | [−0.0118, +0.0862] |

The predeclared rule compares each contender with the leader, not with other nonleaders. BGE-M3 is also 0.1333 behind the leader on `en_to_de` Recall@5; Qwen 0.6B is 0.1667 behind on `de_to_en`; Gemma is 0.3333 and 0.2333 behind respectively. Each fails the 0.10 guard even if considered for a tie.

## Warm throughput and context

Each of three interleaved rounds warmed each model once, then embedded the same 150 short chunks in batches of 16 (last batch: six). Individual corpus documents were 17–53 Ollama tokens including prefixes and special tokens, across the models. Rates sum Ollama's per-batch `prompt_eval_count` or completed text counts and divide by summed client wall time. Single-query latency pools the same 12 sampled inputs per repeat (36 timings/model), at batch size one. This includes local HTTP and response decoding; it is not a service-level latency target. [Raw timings](throughput.json) include every batch, warmup, sample and before/after 1/5/15-minute load (1-minute range: 8.12–9.26). Document rates varied by less than 5% of median within each model; Qwen 4B's single-query range was wider relative to its median. Qwen 4B processed about one-fourteenth the document tokens/s of the fastest candidate on this run.

| Model | Dimensions | Document tokens/s: median [min–max] | Texts/s: median [min–max] | Single-query ms: median [min–max] |
| --- | ---: | ---: | ---: | ---: |
| EmbeddingGemma 2 | 768 | 8,842.2 [8,716.1–8,971.4] | 249.59 [246.03–253.24] | 8.41 [7.60–10.06] |
| BGE-M3 | 1,024 | 2,746.5 [2,673.4–2,770.7] | 81.42 [79.25–82.14] | 14.11 [12.70–16.60] |
| Qwen 0.6B | 1,024 | 2,535.0 [2,458.5–2,560.2] | 82.04 [79.56–82.85] | 14.42 [13.16–17.22] |
| Qwen 4B | 2,560 | 619.2 [616.7–621.6] | 20.04 [19.96–20.12] | 60.87 [43.63–64.85] |

The context probe uses the document prefix and repeated `apple`, calibrated to one token per word after fixed overhead. The largest accepted value is the actual returned count at the boundary, not the configured value. In both modes for every model, adding one more word caused an explicit context error. [Raw probes](context.json) contain the accepted counts and refusal messages. These are acceptance boundaries on the tested runner, not long-input retrieval scores.

| Model | Card tokens | Ollama tag metadata | Largest accepted, default | Explicit `num_ctx` | Largest accepted, explicit | Usable on this setup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| EmbeddingGemma 2 | 8,192 | 262,144 | 8,192 | 8,192 | 8,192 | 8,192 |
| BGE-M3 | 8,192 | 8,192 | 2,048 | 8,192 | 2,048 | 2,048 |
| Qwen 0.6B | 32,768 | 32,768 | 32,767 | 32,768 | 32,767 | 32,767 |
| Qwen 4B | 32,768 | 40,960 | 40,959 | 40,960 | 40,959 | 32,768 |

Gemma's default refusal explicitly reported 8,193 tokens against 8,192; probing did not allocate the advertised 262,144. BGE's explicit `num_ctx` did not raise its observed limit. For Qwen 0.6B the observed boundary governs; for Qwen 4B the smaller upstream card limit governs even though this runner accepted more.

## Tokenizer audit

The Rust `tokenizers` crate encoded the same inputs sent one at a time to Ollama: all 150 documents, all 120 queries, and six edge inputs (composed/decomposed umlauts, emoji, code, whitespace runs, whitespace-only source, and raw input with an empty prefix). Normal document/query prefixes were included; edges used the query prefix except the explicit empty-prefix case. [Raw counts](token-counts.json) contain all 1,104 comparisons, edge strings, download URLs, revisions and hashes. The tokenizer assets are not in the repository.

| Model | Pinned tokenizer asset | SHA-256 | Mismatches with / without special tokens (of 276 each) |
| --- | --- | --- | ---: |
| EmbeddingGemma 2 | [f9972ac22e696a105c482202646979e33e4b5a1e](https://huggingface.co/google/embeddinggemma-2/resolve/f9972ac22e696a105c482202646979e33e4b5a1e/tokenizer.json) | `4d777ef5bdc1aa36227abdfb77c3e49e7b9c892d16e1b6bda41c393504828be4` | 0 / 276 |
| BGE-M3 | [5617a9f61b028005a4858fdac845db406aefb181](https://huggingface.co/BAAI/bge-m3/resolve/5617a9f61b028005a4858fdac845db406aefb181/tokenizer.json) | `21106b6d7dab2952c1d496fb21d5dc9db75c28ed361a05f5020bbba27810dd08` | 2 / 276 |
| Qwen 0.6B | [97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3](https://huggingface.co/Qwen/Qwen3-Embedding-0.6B/resolve/97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3/tokenizer.json) | `def76fb086971c7867b829c23a26261e38d9d74e02139253b38aeb9df8b4b50a` | 1 / 276 |
| Qwen 4B | [5cf2132abc99cad020ac570b19d031efec650f2b](https://huggingface.co/Qwen/Qwen3-Embedding-4B/resolve/5cf2132abc99cad020ac570b19d031efec650f2b/tokenizer.json) | `83cdf8c3a34f68862319cb1810ee7b1e2c0a44e0864ae930194ddb76bb7feb8d` | 1 / 276 |

With special tokens all 270 corpus inputs matched for every model. BGE's whitespace-run and whitespace-only inputs counted 7 vs Ollama's 6 and 3 vs 2, respectively. Both Qwen variants counted 35 vs Ollama's 37 on the umlaut edge. Omitting special tokens undercounted all inputs: by two for Gemma, by two for BGE except its whitespace mismatches (one), and by one for Qwen except the umlaut mismatch (three). The Qwen discrepancy means local counting is a budget convention, not a proof Ollama will accept every input inside that budget.
