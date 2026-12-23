# Use traits for dependencies between crates

Share domain types in a common crate. Express dependencies between crates through traits from the first implementation onward, including dependencies on third-party adapters. No trait may depend on a particular implementation. This lets a new backend implement the same contract without changing consumers.

Source: Daniel, design interview, 2026-12-23, round 1: “Die Crades kommunizieren ausschließlich über Trades miteinander.” “Backend tauschen ist dann einfach nur eine zusätzliche Implementierung.”
