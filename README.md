# nest-proxy

A tiny Rust HTTP proxy that lets an **original Nest Learning Thermostat (Gen 2,
firmware 4.3.3)** talk to a vanilla
[`NoLongerEvil-SelfHosted`](https://github.com/codykociemba/NoLongerEvil-SelfHosted)
server.

The device speaks the Nest **v3** transport protocol; NoLongerEvil currently
speaks **v7**. This proxy sits in the middle and translates between the two
on the fly:

```
   thermostat  →  nest-proxy  →  NLE server
       (v3)         (v3↔v7)         (v7)
       (v3)  ←  nest-proxy  ←  NLE server
```

It is single-device, opinionated, and exists because Cody is still working on
in-server v3 support
([NoLongerEvil-Thermostat#111](https://github.com/codykociemba/NoLongerEvil-Thermostat/issues/111)).

## What it does on the wire

### `PUT /nest/transport/v3/put`

- **Request** (device → proxy → NLE): the device sends the v3 nested-by-bucket
  envelope:
  ```json
  {
    "shared":  {"<SERIAL>": { ... }},
    "device":  {"<SERIAL>": { ... }}
  }
  ```
  NLE expects the v7 `objects` array. **The v3→v7 input conversion currently
  lives in NLE** (a small Python patch); moving it into this proxy is a known
  follow-up.
- **Response** (NLE → proxy → device): NLE returns
  ```json
  {"objects":[
    {"object_revision": N, "object_timestamp": T, "object_key": "shared.<SERIAL>", "value": {...}},
    ...
  ]}
  ```
  The proxy strips `$version`/`$timestamp` and re-wraps into the v3 envelope
  the device expects (`{"shared":{"<SERIAL>":{rev,ts,key,value}}, ...}`).

### `POST /nest/transport/v?/subscribe`

- **Request** (device → proxy → NLE): the device sends
  `{"keys":[{"key":"device.<SERIAL>"}, {"key":"shared.<SERIAL>"}]}`.
  The proxy rewrites this to
  `{"chunked":true,"objects":[{"object_key":"...","object_revision":N,"object_timestamp":T}, ...]}`.
  Three things are critical:
  1. `chunked:true` — without it NLE returns immediately instead of holding
     the long-poll.
  2. The per-bucket `(rev, ts)` must be accurate (see "State tracking" below).
  3. The proxy synthesises `user.<owner>` and `structure.<id>` entries even
     though the device doesn't list them, because NLE auto-injects those keys
     on subscribe and will push-dump them on every connect if we don't claim
     them. The owner is hardcoded to `homeassistant` — single-device deploy.
- **Response** (NLE → proxy → device): NLE responds with
  `Transfer-Encoding: chunked` and holds the TCP connection for up to ~300s.
  The proxy **streams the response byte-for-byte** — buffering would defeat
  the long-poll. When the device disconnects, the proxy drops the upstream
  connection so NLE garbage-collects the subscription.

### `GET /nest/transport/v3/device/<serial>`

Used by the device during bootstrap and on reconnect. The proxy also reads
the `objects[]` in the response to seed its bucket-revision map.

## State tracking

A `HashMap<object_key, (revision, timestamp)>` is maintained for every bucket
seen in a PUT response or a GET-device response. The subscribe-request
transform looks the revisions up in this map so it can tell NLE
"the device is on rev N for shared.SERIAL". This is what lets NLE actually
*hold* the long-poll: if the proxy claims `0`, NLE push-dumps everything
immediately and closes the connection; if it claims `MAX`, the device
rejects real pushes as stale. Tracking the actual rev hits the only working
window.

## Other quirks worth knowing

- Device subscribe times out client-side at ~8 s, regardless of
  `chunked:true`. Upstream subscribe timeout is capped at 10 s so stale
  held connections don't pile up.
- The `Authorization` header is **not** rewritten — it differs between PUTs
  (`a.<serial>:…`) and subscribes (`d.<serial>.…`).
- `Host` and `Content-Length` are stripped on forwarded requests; reqwest
  sets them itself.
- `X-nl-defer-device-window` is forced to `0` and `X-nl-suspend-time-max` to
  `60` on responses, so cloud→device pushes propagate as fast as the
  protocol allows. The device is wallplate-powered, so battery cost is
  irrelevant.

## Building

```sh
cargo build --release
./target/release/nest-proxy
```

Or with Nix:

```sh
nix build
./result/bin/nest-proxy

# Dev shell
nix develop
```

## Configuration

All configuration is via environment variables:

| Var                | Default                  | Meaning                                                      |
| ------------------ | ------------------------ | ------------------------------------------------------------ |
| `UPSTREAM`         | `http://10.1.1.199:8001` | Base URL of the NLE server.                                  |
| `BIND`             | `0.0.0.0:8000`           | `addr:port` to listen on.                                    |
| `TRANSFORM`        | `v3`                     | Response transform: `v3` (nested envelope, the working one), `ts` (TS-prototype style; strip `$version`/`$timestamp` only), or `none` (passthrough). |
| `PROXY_LOG_BODIES` | unset                    | If `1`/`true`/`yes`, include full request and response body excerpts plus per-stream chunks in the log. Off by default — at steady state these traces run ~1.5 MB/min. |
| `RUST_LOG`         | `info,nest_proxy=trace`  | Standard `tracing-subscriber` env filter.                    |

## Pointing the thermostat at the proxy

NLE's `/entry` endpoint advertises a transport URL to the device. Set
`API_ORIGIN` on the NLE server to point at this proxy so the device hits us
instead of NLE directly:

```sh
API_ORIGIN=http://<host>:8000 ./nle-server
```

## Known limitations

- **Single device, single user.** The synthesised `user.<owner>` /
  `structure.<id>` subscribe keys are hardcoded to `homeassistant`. Adding
  a second device would require a DB lookup against `DeviceOwners`.
- **PUT request body is not transformed.** The v3→v7 input rewrite still
  lives in a Python patch on the NLE side. Moving it here is a known
  follow-up.
- **HTTP only.** The device only speaks HTTP to this URL; HTTPS would
  require certs the firmware trusts.
- **Latency floor.** The device's IMMEDIATE-mode subscribe times out at
  ~8 s, so that's the best-case latency for a cloud→device push.
- **Requires the NLE notify-on-PUT patch.** Without it, NLE won't push a PUT
  side-effect down the subscribe channel.

## Layout

- `src/main.rs` — binary entrypoint, env config, axum router.
- `src/proxy.rs` — the actual request handler.
- `src/transforms.rs` — v3↔v7 body rewrites.
- `src/state.rs` — `BucketState` map + revision recording.
- `src/logging.rs` — verbose request/response logging and the
  drop-detector stream wrapper.

Run `cargo test` to exercise the transform and state logic end-to-end on
realistic JSON fixtures.
