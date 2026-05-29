# CLAUDE.md — nest-proxy

You're cleaning up and hardening a Rust translation proxy that was written tonight (May 28-29 2026) over ~6 hours of debugging. It works end-to-end but the code is messy. Your job: refactor for clarity, add unit tests, write a real README. **Do NOT change the behavior** — the protocol semantics are hard-won and verified. The cleanup is purely about code quality.

## What this proxy does

Sits between an old Nest Learning Thermostat Gen 2 (Display-2.14, firmware 4.3.3, "AddLightness/4.3.3") and a vanilla [`NoLongerEvil-SelfHosted`](https://github.com/codykociemba/NoLongerEvil-SelfHosted) Python server. Translates the device's v3 wire protocol to/from the v7 wire protocol the server speaks. The device speaks v3 only and the upstream Python server doesn't yet support v3 — Cody is reportedly working on it ([issue #111](https://github.com/codykociemba/NoLongerEvil-Thermostat/issues/111)), but the patch isn't out as of tonight.

End-to-end flow: device → proxy → NLE server → proxy → device. Proxy listens on `0.0.0.0:8000`, forwards to `http://10.1.1.199:8001` (NLE on krypton). NLE's `/entry` advertises the proxy URL (via `API_ORIGIN` env var) so the device hits us for all transport.

## What's in the protocol that matters

Read `src/main.rs` end-to-end before touching anything. The non-obvious bits:

**PUT requests**: device sends `{"shared":{"<SERIAL>":{...}}, "device":{"<SERIAL>":{...}}}` (v3 nested-by-bucket-type-then-serial). Server expects `{"objects":[{"object_key":"shared.<SERIAL>","value":{...}}, ...]}` (v7 objects array). Today the v3→v7 INPUT conversion lives in NLE (a Python patch). Future cleanup ticket: move it into the proxy so NLE can run vanilla.

**PUT responses**: server returns `{"objects":[{"object_revision":N,"object_timestamp":T,"object_key":"...","value":{...}}, ...]}`. The proxy rewraps into v3 nested envelope (`{"shared":{"<SERIAL>":{rev,ts,key,value}}, ...}`) — that's what the device's parser expects. Done in `transform_put_response()`.

**Subscribe requests**: device sends `{"keys":[{"key":"device.<SERIAL>"}, {"key":"shared.<SERIAL>"}]}`. Server expects `{"chunked":true,"objects":[{"object_key":"...","object_revision":N,"object_timestamp":T}, ...]}`. Done in `transform_subscribe_request()`. Three critical sub-points:

1. **`chunked:true` MUST be set** or NLE returns immediately instead of holding the long-poll.
2. **Per-bucket `object_revision`/`object_timestamp` MUST be accurate**: NLE compares `client_rev < server_rev` to decide whether to push. If client claims `0`, NLE push-dumps everything immediately (closes connection). If client claims `MAX`, the device REJECTS real server pushes as stale. The proxy maintains a `bucket_state` HashMap (`object_key → (rev, ts)`) learned from PUT and GET-device responses. **This is the most important state in the whole proxy.** Anything that misuses it breaks bidirectional control.
3. **Synthesize `user.<owner>` and `structure.<id>` keys** — the device doesn't ask for them but NLE auto-injects them on subscribe (via `ensure_user`), and if our claimed revs don't cover those keys NLE will push-dump them and close the long-poll. Hardcoded `homeassistant` for now; could derive from the DB but a single-device deployment doesn't need that.

**Subscribe responses**: NLE sends `Transfer-Encoding: chunked` + holds the TCP connection up to ~300s. The proxy MUST stream byte-for-byte from upstream to downstream — buffering kills the long-poll. Done via `reqwest::Response::bytes_stream()` + `axum::body::Body::from_stream`. The `DropLoggingStream` wrapper logs when the downstream is dropped (device disconnect), which closes upstream so NLE GCs the subscription instead of pushing to a dead socket.

**GET `/nest/transport/v3/device/<serial>`**: device polls this during bootstrap and on reconnect. Response is `{"objects":[{"object_revision":N,"object_timestamp":T,"object_key":"..."}, ...]}` — perfect for seeding `bucket_state`. The proxy records from these too (handled by `record_bucket_state_from_put_response` despite the name — there's a fixme to rename).

## Hard-won non-obvious facts

- Device subscribe times out client-side at ~8s ("IMMEDIATE" mode per device strings, despite `chunked:true` in body). Don't try to make held connections longer than this; they'll be killed by the device.
- The Authorization header on subscribes is DIFFERENT from PUTs (`d.<serial>.<...>` vs `a.<serial>:<...>`). Don't strip or rewrite Authorization. Proxy passes through verbatim.
- `Host` and `Content-Length` headers MUST be stripped from forwarded requests/responses (reqwest sets them itself; passing through duplicates breaks things).
- Field order in response JSON matters for the device: `object_revision` and `object_timestamp` MUST appear before `object_key`. Today this is incidental (serde_json::json! macro preserves insertion order); make sure tests verify it stays so.
- Logging is verbose (per-chunk body excerpts) for debug; consider keeping that gated behind an env var (`PROXY_LOG_BODIES=1`) so production runs aren't 1.5 MB/min.

## Concrete tasks for this cleanup session

1. **Read the existing `src/main.rs`** end-to-end. Identify dead code, redundant comments, awkward control flow.
2. **Split into modules**: `main.rs` should be ~100 lines (binary entry + config). Move transforms to `transforms.rs`, state to `state.rs` (the `BucketState` typedef + helpers), logging to `logging.rs`. Keep public boundaries minimal.
3. **Add unit tests** in a `tests/` module or `#[cfg(test)] mod tests`:
   - `transform_subscribe_request` with concrete v3 input + empty/populated `bucket_state` → assert exact v7 output JSON.
   - `transform_put_response` for both `TsProto` and `V3Nested` modes — exact byte output.
   - `record_bucket_state_from_put_response` for both PUT and GET-device shapes — assert the HashMap state after.
   - `truncate_for_log` on multi-byte UTF-8 — verify no panic at the boundary (this used to crash).
   - Edge cases: missing fields, malformed JSON, unknown bucket types.
4. **Write `README.md`** at the repo root: what it does, how to build, how to run, how to point a device at it, env vars (`UPSTREAM`, `BIND`, `TRANSFORM`), expected protocol shape on the wire (cite the v3↔v7 thing concretely), known limitations (single device, single user_id hardcoded, 8s device timeout caps best-case latency).
5. **Add a `flake.nix` outputs.packages.default`** so the proxy can be `nix build`'d into a closed package (currently only the dev shell is defined).
6. **Don't change observable behavior**. After your changes, the proxy must still: hold long-poll subscribes, push commands to the device, track per-bucket rev/ts, drop upstream on device-disconnect. Manual verification before declaring done: `cargo test` passes, `cargo build --release` succeeds, `./target/release/nest-proxy` starts cleanly.

## Things explicitly OUT of scope

- Moving the v3-INPUT-to-v7 PUT-body conversion from NLE into the proxy. (Future ticket; needs separate testing.)
- Per-user_id derivation for the synthesized subscribe keys. (Hardcoded `homeassistant` is fine for now.)
- TLS (the device hits us over HTTP only; HTTPS would require certs the firmware trusts).
- Performance tuning beyond what's already there.
- Removing the hard dependency on the NLE notify-on-PUT patch — that's a separate ticket on the NLE side.

## Workflow

- Run `cargo test` and `cargo build --release` after every meaningful change.
- Commit logical chunks (one commit per module-split, one per test-batch, etc.). Don't push.
- Final deliverable: a single commit-readable refactor + tests + README. The user will review and push tomorrow.

The proxy is currently running on this host (`pgrep -f "target/release/nest-proxy"`). Don't kill it unless you've verified your new build works in isolation — it's actively serving the user's thermostat.

If anything in the runtime behavior surprises you, the original session notes are at `/tmp/claude-1000/-home-luiz-ops/60317fc3-4edb-497b-99e9-2b4296556ba4/` — but you shouldn't need them.
