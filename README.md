# Telostate

**Telostate — Runtime State, Dialogue & Goal-Closure Custodian.**

A host-agnostic Rust state engine and Go SDK that persists both goal-closure state (`<Origin S0, Working St, Telos S*>`) and durable dialogue runtime state in SQLite (WAL) backed by append-only JSONL logs and BLAKE3 content-addressed blobs.

## Core Capabilities

### 1. Goal-Closure Triad (`<Origin S0, Working St, Telos S*>`)

1. **Origin (`S0`)** — epoch-immutable starting baseline (`summary`, `baseline_ref`, non-regression `invariants`). Advances only via explicit `advance_epoch` archival.
2. **Working (`St`)** — single capacity-bounded working cache unifying continuation frontier (`focus`, explicit `blocker`) and live key-value working slots (LRU-evicted on overflow, rewindable to `S0` via `rewind_to_origin`).
3. **Telos (`S*`)** — concise objective plus explicit closure conditions (`ClosureCondition`), each satisfied only by bound evidence without `S0` baseline regression.

### 2. Dialogue Runtime Primitives (`telostate::dialogue`)

1. **`Dialogue`** (`telostate_dialogues`) — lifecycle header (`Active | Archived`), `active_leaf_id`, optional first-class `telos_id` triad link, optimistic CAS `revision`, and open JSON object `meta`.
2. **`Entry` & CAS Blobs** (`entries/<safe_id>.jsonl`, `blobs/<2hex>/<64hex>`, `telostate_entries`, `telostate_entries_fts`) — append-only tree/DAG transcript with FTS5 search, branch switching (`checkout_leaf`), zero-copy blob-sharing forks (`fork_dialogue`), automatic >16 KiB payload offloading to deduplicated BLAKE3 blobs, and full index reconstruction from JSONL (`rebuild_index_from_jsonl`) with torn-line recovery.
3. **`Submission`** (`telostate_submissions`) — idempotent inbound inbox keyed by `(dialogue_id, idempotency_key)`.
4. **`Task`** (`telostate_tasks`) — effect-sandwich checkpointing (`Pending | InFlight | Suspended | Settled | InDoubt | Failed | Cancelled`), 0-cost suspension/wakeup, external session binding, and atomic boot crash recovery (`recover_tasks_on_boot`).
5. **`Document`** (`telostate_documents`, `telostate_document_deltas`) — mutable JSON state projections (per-dialogue or store-wide with `dialogue_id = ""`), optimistic CAS revisions, and auto-compacted delta logs (retaining the latest 64 revisions per document).

## Run

```sh
cargo run --locked --bin telostate -- serve --root /tmp/telostate-root
```

The `serve` subcommand accepts either `--root <dir>` (opening `<dir>/telostate.sqlite3`, `<dir>/entries/`, and `<dir>/blobs/`) or `--db <sqlite-path>` and speaks the `telostate.runtime.v1` NDJSON protocol on stdin/stdout. Use `--help` for one-shot triad subcommands (`create`, `patch`, `evidence`, `close`, `rewind`, `advance-epoch`, `anchor`).

## Documentation

See [`docs/README.md`](docs/README.md) and [`docs/architecture.md`](docs/architecture.md) for architecture details and custody boundaries.

## License

Apache-2.0. See [`LICENSE`](LICENSE).

## Verify

```sh
./scripts/verify.sh
```
