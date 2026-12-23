# Use Ollama behind an embedding trait; defer model switching

Application defines the embedding trait. A separate adapter implements it using [Ollama's native API](https://docs.ollama.com/api/embed). This allows explicit control over input truncation and access to [model digests](https://docs.ollama.com/api/tags) without exposing provider types to callers. LM Studio is not required for V1.

Choose the default model by measurement before creating the first production vault: compare multilingual candidates on German and English retrieval and measure embedding throughput through Ollama. The model is fixed at vault creation and V1 cannot switch, so a wrong first choice means embedding everything again.

V1 does not implement model changes or migration between embedding spaces. A future model change should build a separate index while the old one remains searchable, verify completeness and only then switch. This exclusion does not prevent rebuilding a lost index with the same model.

Source for the model evaluation: Daniel, design review, 2026-12-23: “sonst stimme ich zu”.

Source: Daniel, design interview, 2026-12-23, Q70: “Ja, auch hier wieder Trade und Implementierung getrennt.” Q72: “Also ja, so wird es dann laufen, aber das wird nicht in Version 1 implementiert.”
