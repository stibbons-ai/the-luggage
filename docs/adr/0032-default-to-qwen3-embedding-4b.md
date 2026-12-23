# Default to Qwen3-Embedding-4B

Use Ollama `qwen3-embedding:4b` (`Q4_K_M`, digest `sha256:df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907`) with 2,560 dimensions for new V1 vaults. Pin the digest, dimensions and both prefixes as part of the vault's embedding configuration. [ADR 0013](0013-use-ollama-without-model-switching-in-v1.md) rules out switching models within an existing vault in V1.

The document prefix is empty. The query prefix is `Instruct: Given a search query, retrieve relevant passages that answer the query\nQuery:` (`\n` is one newline; append the query immediately after the colon). Keep the instructions fixed for the same embedding configuration.

Use a 32,768-token ceiling for complete embedding inputs, including any prefix, chunk context and special tokens, with `truncate: false`. The measurement accepted 40,959 tokens under both the server default and explicit `num_ctx=40960`; 32,768 is the smaller limit documented by the [pinned upstream card](https://huggingface.co/Qwen/Qwen3-Embedding-4B/blob/5cf2132abc99cad020ac570b19d031efec650f2b/README.md) and is within the observed capacity. Ollama can still reject an input: do not truncate on overflow.

Use the local [Qwen3-Embedding-4B `tokenizer.json`](https://huggingface.co/Qwen/Qwen3-Embedding-4B/resolve/5cf2132abc99cad020ac570b19d031efec650f2b/tokenizer.json), revision `5cf2132abc99cad020ac570b19d031efec650f2b`, SHA-256 `83cdf8c3a34f68862319cb1810ee7b1e2c0a44e0864ae930194ddb76bb7feb8d`, with special tokens enabled for both budget purposes:

- Count complete embedding input before embedding or splitting chunks, as in [ADR 0017](0017-separate-extraction-from-chunking.md). The local tokenizer matched all 270 corpus inputs, but counted 35 tokens where Ollama counted 37 on one umlaut edge input. Ollama's no-truncation request is the final acceptance check; a count within budget does not guarantee acceptance.
- Default to the same configurable local tokenizer for search and recall response context budgets and the complete serialized MCP tool-schema budget in [ADR 0020](0020-keep-agent-interfaces-small.md). Count the serialized text as delivered, including formatting and metadata, without embedding prefixes. This defines the budget count; it does not predict the caller's tokenizer.

Qwen 4B had the highest macro MRR@10 (0.7850) of four tested models. Every paired 95% difference interval against it excluded zero, so throughput did not break a tie. Its German-to-English and English-to-German Recall@5 were 0.7333 and 0.9333. The 32,768-token ceiling exceeds the 2,048-token minimum; the upstream Apache-2.0 terms permit commercial use and distribution alongside MIT code. The tradeoff was 619 document tokens/s versus 8,842 for the fastest candidate on this shared Mac Studio. The evidence covers one synthetic bilingual corpus, dense-only ranking, the served model variants, and one host; it does not establish production ranking quality, long-input quality or a latency target.

Source: [Embedding model spike measurements and decision rule](../../spikes/embedding-model/results/README.md), issue [#5](https://github.com/stibbons-ai/the-luggage/issues/5).
