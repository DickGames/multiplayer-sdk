# Multiplayer SDK

Independent Rust and browser components for native worlds and hosted matches.
There is no shared running service. Each host owns its process, state, database,
admission policy and release schedule. No renderer or account provider is required.

| Package | Purpose |
| --- | --- |
| server | Room loading, membership transfers, movement budgets, visibility, compact pose replication, scheduling, metrics and bounded snapshot writes |
| wasm-host | Optional Wasmtime component host for isolated rules |
| sdk/rust | Rules ABI, turn and round helpers, timers, teams and deterministic randomness |
| sdk/wire | Rust Protobuf codec and schema |
| sdk/browser | WebSocket client, reconnect and replay, diagnostics, local Wasm execution |
| sdk/typescript | TypeScript rule authoring tools |

Use the Git revision for Cargo packages and the same commit archive for JavaScript.
Browser imports are @dickgames/multiplayer-sdk/match and /local.
See the [wire contract](docs/wire.md). Native applications can use arena-wire
with their own socket. World-specific messages remain application contracts.

A fixed match assigns seats up front. Dynamic rooms use Rooms::load to serialize
initialization per key and Rooms::unload to release idle instances without
evicting active handles. Persist durable state before allowing eviction. Zones
checks capacity before transferring membership inside a single owner. It does
not coordinate cross-process migration. Frame sends an initial roster, then
compact deltas and catches up slow readers. Use a separate Frame per visibility
group. The application validates geometry, ownership and access.

Saving supports none, periodic, on-turn, on-event and strict. CheckpointWriter
is the storage boundary. The caller must fence ownership and await final writes.
Keep account transactions separate from recoverable simulation snapshots.

Run cargo test --manifest-path server/Cargo.toml and cargo test
--manifest-path sdk/wire/Cargo.toml. Build the optional host separately.

Native rules implement server::runtime::Rules. The same execution step handles
projection, scheduling and optional snapshots for native and Wasm instances.
MemoryStore retains a single in-process recovery image. Arena supplies its
own lease-fenced PostgreSQL writer. The browser motion decoder is exported
at /motion. Swift hosts can compile native/Motion.swift into their target.
