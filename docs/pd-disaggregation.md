# lpcache — Prefill/Decode (PD) Disaggregated Workflow (Design)

Proposed design for splitting LLM inference into two independent,
separately-routable tasks — **prefill** (build the prompt KV cache) and
**decode** (generate the completion from that KV) — each routed to *any*
available slot, optionally on different backends.

**Status:** initial implementation landed — the per-backend `role` pools
(`SlotManager::acquire_pd`), the `PD_DISAGGREGATION` / `PD_DECODE_MODE` /
`PD_PREFILL_MAX_TOKENS` flags, the `sticky` / `disagg` / `fused` decode
modes and the fused fallback on every failure are implemented and tested
(5 `slot_manager` unit tests + 2 `tests/api.rs` E2E tests — see
[test-cases/06](../test-cases/06-slot-management.md) and
[test-cases/07](../test-cases/07-api-e2e.md)). The prefill task reuses the
**existing wire calls** — a bounded `chat` plus `action=save` (strategy
(A) of §8) — so no new `LlamaBackend` trait method was added; the
native-prefill seam (strategy (B)) and the remaining planned tests (§13)
are still open. Companion reading:
[architecture.md](architecture.md) (the fused pipeline),
[PARAMETERS.md](../PARAMETERS.md), [PLUGINS.md](../PLUGINS.md).

---

## 1. Goal & motivation

Today a client request is served **end-to-end on a single slot**: the proxy
picks one slot, restores a cached KV prefix into it, makes one
`chat` call (which runs *prefill-tail + decode together* inside
llama-server), saves the KV, and releases the slot. See §4 of
[architecture.md](architecture.md) (steps ⑥–⑩).

Prefill and decode have different scaling profiles:

| Phase | Character | Scales with |
|---|---|---|
| **Prefill** — build the prompt KV cache (after restoring any cached prefix) | compute-bound, short, bursty | FLOPs (strong GPUs) |
| **Decode** — generate the completion tokens from that KV | memory-bandwidth-bound, long, steady | HBM bandwidth / capacity (many slots) |

PD disaggregation decouples the two phases so each can be routed
independently:

- a prefill slot is **freed before generation finishes** → new requests
  queue for prefill, not for the whole (long) completion;
- the long decode phase can land on a different, possibly lower-cost node;
- operators can specialize hardware (compute-heavy prefill nodes,
  bandwidth/capacity-heavy decode nodes).

The KV handoff between the two phases reuses the **existing save/restore
contract** lpcache already uses for caching: prefill `action=save`s the KV
file; decode `action=restore`s it. No new transfer protocol is required at
the proxy layer.

## 2. Relationship to the current pipeline

The unchanging front of the pipeline is identical to today:

```
 ① middleware → ② parse/model → ③ cache-key → ④ prefilter → ⑤ coalescing
```

What changes is steps ⑥–⑩: the single "acquire → restore → chat → save →
release" sequence becomes **two tasks with a KV handoff** between them.
Everything else (hashing, meta files, coalescing, logging, plugins) is
reused unchanged.

## 3. Core concepts

### 3.1 Two tasks: Prefill and Decode

- **Prefill task** — routed to any available *prefill-eligible* slot `P`:
  1. restore a cached KV prefix into `P` (reuse the existing LCP/restore);
  2. compute the KV for the full prompt (prefill);
  3. `action=save` → persist the KV to the shared `slot_save_path` as
     `{model}_{key}` (reuse `SlotManager::save_after`);
  4. release `P` (unless the decode reuses it — §3.3).

- **Decode task** — routed to any available *decode-eligible* slot `D`:
  1. `action=restore` → load `{model}_{key}` into `D` (reuse
     `SlotManager::acquire`'s restore path);
  2. generate the completion tokens (the restored KV already covers the
     whole prompt, so this is effectively pure decode);
  3. stream the tokens to the client;
  4. release `D`.

`P` and `D` may be the same slot (see §3.3) or different slots, even on
different backends.

### 3.2 The KV handoff

The handoff medium is **the KV file in the shared `slot_save_path`** —
exactly the artifact lpcache already writes on save and reads on restore.
Prefill writes `{lowercase(model)}_{key}`; decode reads it. The
`meta` file write that accompanies a save is unchanged.

### 3.3 Same-slot reuse (the fast path)

When a slot's backend **`role` is `both`** (it belongs to *both* the prefill
and decode pools), the prefill task and decode task may run **on the same
slot `P` with no KV transfer** — the KV is already resident in `P`'s memory,
so both `action=save` and `action=restore` are skipped. This is exactly the
current fused behavior, re-expressed inside the two-task model, so a
`role: both` + `PD_DECODE_MODE=sticky` single-backend deployment is
byte-identical to today (see §8, §10).

The orchestrator makes a **handoff decision** at the prefill→decode
boundary:

```
 prefill completes on slot P
   │
   ├─ P is decode-eligible (role=both) AND mode says reuse
   │        → IN-PLACE DECODE on P
   │          · keep P's slot permit across the boundary (no release/re-acquire)
   │          · skip save + skip restore (KV already in P)
   │          · prefill-slot == decode-slot, zero transfer
   │
   └─ P is prefill-only, OR a separate decode slot is preferred
            → HANDOFF to decode slot D (D ≠ P)
              · save KV on P → release P
              · acquire D from the decode pool → restore into D → decode
```

## 4. Backend role model

The `role` field is a **lpcache-side routing tag**, not a new backend type.
A "prefill backend" and a "decode backend" are both ordinary `llama-server`
instances; the role only controls *which phase* the proxy is allowed to
send to that backend.

| Role | Belongs to | Tasks lpcache may send it |
|---|---|---|
| `prefill` | prefill pool only | the **prefill** task (a `chat` call bounded to `PD_PREFILL_MAX_TOKENS` (default 0) → computes KV → `action=save` → release). Never asked to generate a full completion. |
| `decode` | decode pool only | the **decode** task (`action=restore` → `chat` that generates + streams). Never asked to cold-prefill a fresh prompt. |
| `both` (default) | **both** pools | either task. Under `sticky`, a `both` slot that ran the prefill also runs the decode in place (§3.3). |

`role` is omitted = `both`, so a stock single-backend setup is unchanged.

## 5. The `kv_cache` eligibility gate

Both halves of the PD flow depend on the KV save/restore contract: **prefill
must `action=save` and decode must `action=restore`**. Therefore a backend is
**PD-eligible** iff:

```
kv_cache == true   AND   role allows the phase
```

- **`kv_cache` (the existing per-backend `BackendConf::kv_cache`, surfaced
  as `SlotManager::kv_enabled`) is the hard gate for PD.** A `kv_cache:
  false` backend is **excluded from both the prefill and decode pools
  entirely**. It is only ever reachable on the fused/fallback path.
- **`role`** then refines *which* pool an eligible backend joins.

No new capability detection is required — the design reuses the existing
`kv_enabled` flag (a static per-backend config value; lpcache does not probe
KV support at runtime).

### 5.1 Startup validation (tightened)

- `role ∈ {decode, both}` ⇒ **require** `kv_cache: true`. A decode/both
  backend with `kv_cache: false` is a **startup error** (it could never run a
  decode task), naming the offending entry — the same all-or-nothing style as
  `model_id`.
- `role: prefill` with `kv_cache: false` ⇒ **warning** (it can prefill but
  cannot `action=save` the handoff KV) — or an **error** in deployments where
  prefill must always mean "can save."
- `PD_DISAGGREGATION=true` with **no** `kv_cache: true` backend ⇒ **warning**
  at startup (`pd enabled but no KV-capable backend — will always fall back
  to fused`), not fatal, so the proxy still serves.

## 6. Per-request workflow

```
 prefill_pending → prefill_running → kv_ready
      → handoff_decision
            ├─ sticky & P decode-eligible (role=both)
            │        → decode_running (on P, no transfer) → complete
            └─ else / disagg / P prefill-only
                     → [save KV on P, release P]
                        → decode_pending → decode_running (on D) → complete
```

Error branches: `prefill_failed → decode_not_started`; `decode_failed →
aborted`; `kv_transfer_failed → fallback_fused` (the request is re-run on the
current fused path so serving never breaks).

## 7. Routing model

Extend `SlotManager` with a **task kind** dimension. Each kind is served by
the existing tier logic (`key_affinity → free → LRU`) but independently, and
gated on `kv_enabled`:

| Task | Eligible slots |
|---|---|
| Prefill | `role(be) ∈ {prefill, both}` **∧** `kv_enabled[be]` **∧** `model_ok(be, model)` |
| Decode | `role(be) ∈ {decode, both}` **∧** `kv_enabled[be]` **∧** `model_ok(be, model)` |

- The prefill predicate is exactly today's restore predicate
  (`model_ok_for && kv_enabled`) plus the `role` term, so a `kv_cache:
  false` backend is filtered out the same way it already is for restores.
- `acquire(kind, …)` replaces the single `acquire(…)` in the PD path.
- The `key_affinity` "already running this key" tier still applies *within*
  the decode pool: a decode slot that already holds `{model}_{key}` makes the
  decode restore a zero-wire-call skip (the existing warm-skip logic).
- **Same-slot reuse:** under `sticky`, if the prefill slot `P` is
  `role: both` (decode-eligible), the decode task reuses `P` directly —
  `acquire(decode)` returns `P` without a new semaphore wait (P's permit was
  never released) and skips save/restore.

### 7.1 `PD_DECODE_MODE`

| Mode | Behavior | Best for |
|---|---|---|
| `fused` (default when `PD_DISAGGREGATION=false`) | one slot, no split — today's behavior | backward compat, single-node |
| `sticky` | prefill on `P`; **decode on the same `P` when `P` is `role=both`**, else hand off to a decode slot | lowest TTFT, fewest transfers, still allows partitioning |
| `disagg` | prefill on `P`; **always** save→restore→decode on a separate decode slot | max prefill throughput, hardware specialization |

`sticky` is the natural default when PD is enabled: it reuses the same slot
whenever that slot is in both pools (the same-slot rule), and only hands off
when the prefill slot is prefill-only.

### 7.2 Routing-model compatibility

The PD pools do **not** introduce a new selection algorithm — each task kind
is picked by the *same* core the fused path uses (`pick_filtered`, with the
tiers `key_affinity → free → LRU`), so every existing routing behavior is
inherited. The only addition is the `role` term, folded into the core's
per-slot `extra` filter:

- **Prefill pool:** `pick_filtered(|g| role(g) ∈ {prefill, both} && model_ok(g))`
- **Decode pool:** `pick_filtered(|g| role(g) ∈ {decode, both} && model_ok(g))`

(`kv_enabled` is a hard gate on both pools, §5.) Because the exclusions live
inside `pick_filtered`'s `eligible()`, the following carry over unchanged,
**per pool**:

| Existing behavior | Status under PD |
|---|---|
| Circuit-breaker cooldown (a down backend's slots are skipped) | inherited per pool — a cooling prefill backend is excluded from the prefill pool; a cooling decode backend from the decode pool |
| Operator drain | inherited per pool — a drained prefill (or decode) backend is excluded unconditionally |
| Idle-awareness (a held slot is never picked while an idle one exists) | inherited per pool |
| `acquire_excluding` retry (failed backend → a different one) | per pool — a prefill connection failure retries prefill on another *prefill-eligible* backend; a decode failure retries decode on another *decode-eligible* backend |

**Per-pool fail-open.** The existing all-down fail-open rule (*"if every
non-drained backend is in cooldown, all non-drained slots become eligible"*)
is applied **independently within each pool**, not globally:

- prefill fails open when every **prefill-eligible** (non-drained) backend is
  in cooldown → all (non-drained) prefill-pool slots become eligible;
- decode fails open when every **decode-eligible** (non-drained) backend is in
  cooldown → all (non-drained) decode-pool slots become eligible.

Drained backends are never fail-open candidates in either pool (unchanged).

**Empty-pool → fused fallback.** Two cases the global rule does not cover,
both degrade to the fused path (never an error):

1. the relevant pool is **empty** — e.g. no backend is
   `role ∈ {prefill, both}` (every backend is `role: decode`), or no
   `kv_cache: true` backend exists (§5);
2. fail-open cannot rescue the pool — every pool member is drained.

In either case the request is served by the existing fused pipeline on the
general eligible pool (which may include `role: decode` and `kv_cache: false`
backends), logged as `lpcache-pd-mode=fallback`.

**Invariants.**

- **Per-task affinity key.** The `key_affinity` "already running this key"
  tier uses a different key per task: the **prefill** task matches the LCP
  *restore candidate* (the best cached prefix); the **decode** task matches the
  request's **own key** `{model}_{key}` (the KV the prefill just saved — the
  same-slot-reuse case, §3.3).
- **Cross-model handoff.** Because the KV file is model-scoped
  (`{model}_{key}`), the prefill and decode backends must **both** satisfy
  `model_ok` for the request's model — the handoff only ever happens between
  same-model backends. `model_ok` in both predicates enforces this.

**Policy.** Both pools use the single global `SLOT_ROUTING_POLICY` by default
(the existing `key_affinity`/`lru`). Per-pool policy values (e.g.
`key_affinity` for prefill, `lru` to spread decode) are a possible extension,
not part of this design.

## 8. Backend requirements & strategies

llama-server's `/v1/chat/completions` fuses prefill and decode in one call —
there is no native prefill-only / decode-only endpoint. Two implementation
strategies:

- **(A) Save/restore handoff (proxy-level, no backend change).**
  - *Prefill task:* run a `chat` call with `max_tokens` bounded to
    `PD_PREFILL_MAX_TOKENS` (default 0; llama-server clamps any below-1
    bound to one predicted token) to force KV computation, discard the
    generated token, then `action=save`.
  - *Decode task:* `action=restore` the full-prompt KV, then `chat`. Because
    the restored KV covers the entire prompt, the prefill of the *tail* is
    empty → effectively pure decode.
  - Cost: the prompt is transmitted twice and one token is computed twice.
    Works on stock llama-server ≥ 1.05.40 with `--slot-save-path`. **This is
    the default strategy.**
- **(B) Native PD endpoints (backend change).** If the llama.cpp build
  exposes prefill-only / decode-only operations, the proxy calls those
  directly — no wasted prefill. The orchestration design is identical; only
  the two `LlamaBackend` method bodies differ. A clean seam lets (B) drop in
  later.

**Shared-dir requirement:** for any handoff (prefill saves, decode restores
on a different backend), the prefill backend's `slot_save_path` must be
**readable by** the decode backend — the same local path on one host, or a
network-visible path (NFS/GPFS) across hosts. The `sticky`/same-slot path has
no cross-host transfer.

## 9. Fallback & failure model

| Failure | Treatment |
|---|---|
| `kv_transfer_failed` (prefill save fails, or decode restore `Rejected`/`Failed`) | degrade to the **fused single-slot path** (never an error) |
| Prefill slot dies mid-task | no KV produced → re-run prefill on another slot (bounded retry, like `acquire_excluding`), or fail the request |
| Decode slot dies mid-stream | abort upstream (drop the stream — the existing cancellation path); return the partial result or an error; release both `P` and `D` |
| No `kv_cache: true` backend | every request falls back to fused on the general pool; big requests run un-restored, skip save, write no meta (today's no-KV-backend behavior) |
| PD pool empty / unrescuable by per-pool fail-open | served by the fused path on the general eligible pool, `lpcache-pd-mode=fallback` (the two cases defined in §7.2) |

Design rules (unchanged from the current model): (1) a cache-layer failure
degrades, never errors; (2) slot release is RAII in **both** tasks, so no
failure path leaks either slot; (3) the same-slot (in-place) path has **no**
transfer failure mode — strictly more robust. New `lpcache-reason` values:
`prefill_timeout`, `decode_timeout`, `kv_transfer_failed`, `pd_fallback`.

## 10. Component changes (mapping to existing modules)

| Module | Change |
|---|---|
| `config.rs` | Per-backend `role` field (`prefill` \| `decode` \| `both`, default `both`) + validation (§5.1). New flags: `PD_DISAGGREGATION`, `PD_DECODE_MODE`, `PD_PREFILL_MAX_TOKENS`. |
| `slot_manager.rs` | Add a task-kind dimension to `acquire(kind, …)` and to the tier logic; per-backend `role`; a `decode_on(same_slot) -> bool` check for the handoff decision. When reusing `P`, its `SlotGuard` permit is carried over (no release). `save_after` / restore path reused unchanged. |
| `plugins/src/api.rs` (`LlamaBackend`) | Add `prefill_slot(slot, basename) -> PrefillOutcome` (strategy A: bounded chat + save; strategy B: native prefill). Keep `chat_*` as the decode call. |
| `plugins/src/builtin/llama.rs` | Implement `prefill_slot` (strategy A by default). |
| `app.rs` | Split steps ⑦–⑩ into a **prefill task** and a **decode task** orchestrated around the KV handoff + handoff decision; the SSE streaming reader belongs to the decode task only. |
| `coalesce.rs` | Unchanged for prefill; decode followers still follow the leader's SSE pump. |
| `meta_store.rs` / `hashing.rs` | Reused for the KV key; the prefill task writes the meta on save. |

> **Implementation note:** the landed version keeps the `LlamaBackend`
> trait untouched — the prefill task is orchestrated in `app.rs`
> (`run_pd_prefill`) from the existing `chat` (bounded to
> `PD_PREFILL_MAX_TOKENS`) and `action=save` wire calls, and the decode
> task from `action=restore` + `chat`; the `prefill_slot` seam above
> stays a design option for strategy (B).

## 11. Configuration surface

```
PD_DISAGGREGATION=false          # off = fused (today's behavior, default)
PD_DECODE_MODE=sticky            # fused | sticky | disagg   (sticky = same-slot reuse when role=both)
PD_PREFILL_MAX_TOKENS=0          # strategy (A) prefill bound (default 0; llama-server clamps <1 to one token)

BACKENDS=[
  {"url":"http://gpu-heavy:8000","n_slots":4,"role":"prefill","kv_cache":true,"slot_save_path":"/shared/kv"},
  {"url":"http://hbm-node:8001",  "n_slots":8,"role":"decode", "kv_cache":true,"slot_save_path":"/shared/kv"},
  {"url":"http://worker:8002",    "n_slots":4,"role":"both",   "kv_cache":true,"slot_save_path":"/shared/kv"},
  {"url":"http://legacy:8003",    "n_slots":2,"role":"both",   "kv_cache":false }   # fused/fallback only
]
```

CLI equivalents: `--pd-disaggregation`, `--pd-decode-mode`,
`--pd-prefill-max-tokens`. Precedence (CLI > env > default) is unchanged.

Default `role=both` + `PD_DISAGGREGATION=false` ⇒ a stock setup behaves
**identically to today** while the PD machinery sits idle; benefits appear
only when you add dedicated prefill/decode backends or switch to `disagg`.

## 12. Observability

New request-log XLF fields (rendered `-` when the fused path is used):

- `lpcache-prefill-slot` — the slot the prefill task ran on.
- `lpcache-decode-slot` — the slot the decode task ran on (equals the
  prefill slot in the same-slot path).
- `lpcache-pd-mode` — `fused` | `disagg` | `fallback`.
- `lpcache-kv-transfer-ms` — save+restore duration for the handoff (0 /
  absent on the same-slot path).
- `lpcache-prefill-ms` already exists and now reports the true prefill.

The dashboard gains a **PD** panel: prefill vs. decode occupancy (per pool),
handoff vs. same-slot ratio, and transfer latency.

## 13. Testing plan (mirrors the 4-layer pyramid)

1. **Unit (`slot_manager`):** two-pool `acquire(kind)`; `role` filtering;
   `kv_cache: false` backend excluded from both pools; prefill/decode picked
   independently; key_affinity in the decode pool (affinity key = own key) vs.
   prefill pool (affinity key = LCP candidate); same-slot permit carry-over;
   per-pool breaker/drain exclusion; per-pool fail-open; empty-pool → fused
   fallback.
2. **Component (`backend`):** `prefill_slot` (strategy A) save-then-verify;
   restore-then-decode; fallback on transfer failure — against `MockLlama`
   (extend it with the prefill/save/restore hooks it already has).
3. **Config:** `backends_role_parsed`; `backends_role_decode_requires_kv`;
   `pd_flags_env_and_cli`.
4. **E2E (`tests/api.rs`):** a big request with `PD_DISAGGREGATION=true`:
   - `role=both` + `sticky` ⇒ `prefill-slot == decode-slot`, no save/restore
     calls, one slot held end-to-end (proves fused-equivalence);
   - prefill-only backend + `sticky` ⇒ handoff to a decode slot with
     save+restore;
   - `disagg` on a `both` fleet ⇒ prefill and decode on different slots;
   - all `kv_cache: false` ⇒ fused fallback, 200, no save/restore, no meta;
   - mixed fleet ⇒ prefill+decode land only on `kv_cache: true` backends.
5. **Real-TCP (`tests/client.rs`):** client disconnect during the *decode*
   task aborts upstream and releases both `P` and `D`; prefill-phase
   disconnect releases only `P`.

Quality gates: `cargo clippy --all-targets` + `cargo fmt --check`; new cases
added to `test-cases/`.

## 14. Tradeoffs & open questions

1. **Strategy (A) vs (B):** (A) works on stock llama-server but sends the
   prompt twice and wastes one prefill token; (B) is cleaner but needs a
   backend that exposes PD endpoints. Default (A); seam for (B).
2. **Shared vs partitioned pools:** shared (`role: both`) is simpler and still
   decouples timing; partitioned gives hardware specialization but needs more
   backends. Default shared; partition via `role`.
3. **KV transfer locality:** the handoff goes through `slot_save_path`; across
   hosts that dir must be network-visible. A fast local handoff path is an
   optimization for later.
4. **Coalescing + PD:** a follower shares the *leader's* prefill+decode
   outcome (no change). Coalescing still ignores generation parameters.
5. **`prefill`-only `kv_cache: false`:** warning (flexible) vs. error (strict)
   — see §5.1; the default here is a warning.
