# Use explicit construction and synchronous ports

Domain owns validated values and rules. Application owns use cases and synchronous service traits. Adapters implement those traits. The `luggage` binary wires them with ordinary constructors, not a DI container. Borrow by default, use `Box` for exclusive ownership and `Arc` only for actual sharing. Do not impose `Send`, `Sync` or `'static` solely for injection: the [Hex comparison](https://github.com/stibbons-ai/hex/pull/114) found Shaku rejected borrowed registrations.

Keep required async runtimes private to adapters. Isolate blocking work, bound concurrency and shutdown, and define deadlines and cancellation explicitly. A caller timing out does not establish that a write failed. See the [Hex isolation spike](https://github.com/stibbons-ai/hex/pull/113).

Use validated newtypes for distinct identifiers and values, including on deserialization. Each trait may define additional typed errors. Every failure must map to a shared domain error without losing decision-relevant information or diagnostic distinctions. Keep dependency types out of the contract.

Source: Daniel, design interview, 2026-12-23, round 3, accepted Q15–Q20 and their recommendations: “Es muss halt immer am Ende alles klar auf einen Domänenfehler gemappt werden und es dürfen auch keine Details verloren gehen beim Mapping. Sonst alles ja.”
