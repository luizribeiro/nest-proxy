//! v3 ↔ v7 wire-protocol transforms.
//!
//! The device speaks the v3 transport; NLE speaks v7. This module rewrites
//! the bodies on the way through:
//!
//! - **Subscribe request** (device → server): wrap the v3 `{"keys":[...]}`
//!   list into v7 `{"chunked":true,"objects":[...]}` with accurate per-bucket
//!   revisions taken from [`crate::state::BucketState`].
//! - **PUT response** (server → device): strip `$version`/`$timestamp` and
//!   optionally re-wrap the `objects` array into the v3 nested-by-bucket-type
//!   envelope the device's parser expects.

use crate::state::BucketState;
use bytes::Bytes;
use serde_json::Value;
use tracing::info;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransformMode {
    /// Pass upstream response through unchanged.
    Passthrough,
    /// Strip `$version`/`$timestamp` to exactly match the open-source-prototype
    /// TypeScript server, which is reported to work for v3 firmware in NLE
    /// issue #111.
    TsProto,
    /// TsProto + wrap the `objects` array into the v3 nested-by-bucket-type
    /// envelope: `{"shared":{"<serial>":{...}}, "device":{"<serial>":{...}}}`.
    V3Nested,
}

impl TransformMode {
    pub fn from_env() -> Self {
        match std::env::var("TRANSFORM").as_deref().unwrap_or("v3") {
            "none" | "passthrough" => Self::Passthrough,
            "ts" | "ts_proto" => Self::TsProto,
            _ => Self::V3Nested,
        }
    }
}

/// NLE auto-injects these keys on subscribe (via `ensure_user`) even though
/// the device doesn't list them. We must claim revs for them too, otherwise
/// NLE push-dumps them on every subscribe and closes the long-poll.
/// Hardcoded `homeassistant` — single-device deployment.
const SYNTHETIC_SUBSCRIBE_KEYS: &[&str] = &["user.homeassistant", "structure.homeassistant"];

fn is_subscribe(path: &str) -> bool {
    path.starts_with("/nest/transport") && path.ends_with("/subscribe")
}

fn is_put(path: &str) -> bool {
    path.starts_with("/nest/transport") && path.ends_with("/put")
}

/// Convert the device's v3 subscribe body (`{"keys":[{"key":"..."}]}`) to v7
/// (`{"chunked":true,"objects":[{"object_key":"...","object_revision":N,
/// "object_timestamp":T}]}`). Only fires for `/nest/transport/<v>/subscribe`;
/// other paths pass through. `chunked:true` is critical — without it NLE
/// returns immediately instead of holding the long-poll.
pub fn transform_subscribe_request(
    id: u64,
    path: &str,
    body: &Bytes,
    bucket_state: &BucketState,
) -> Bytes {
    if !is_subscribe(path) {
        return body.clone();
    }
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return body.clone();
    };
    let Some(keys) = parsed.get("keys").and_then(|v| v.as_array()) else {
        return body.clone();
    };

    let map = bucket_state.read().expect("bucket_state read lock");
    let lookup = |key: &str| -> (u64, i64) { map.get(key).copied().unwrap_or((0, 0)) };

    let mut objects: Vec<Value> = keys
        .iter()
        .filter_map(|k| {
            let key_str = k.get("key").and_then(|v| v.as_str())?;
            Some(make_object(key_str, lookup(key_str)))
        })
        .collect();

    let existing: std::collections::HashSet<String> = objects
        .iter()
        .filter_map(|o| {
            o.get("object_key")
                .and_then(|v| v.as_str())
                .map(String::from)
        })
        .collect();
    for k in SYNTHETIC_SUBSCRIBE_KEYS {
        if !existing.contains(*k) {
            objects.push(make_object(k, lookup(k)));
        }
    }

    let out = serde_json::json!({
        "chunked": true,
        "objects": objects,
    });
    let summary: Vec<String> = objects
        .iter()
        .filter_map(|o| {
            let k = o.get("object_key")?.as_str()?;
            let r = o.get("object_revision")?.as_u64()?;
            Some(format!("{k}@{r}"))
        })
        .collect();
    info!(
        "[{id:04}]      transform=v3-sub-req: keys[{}] -> objects[{}] chunked=true [{}]",
        keys.len(),
        objects.len(),
        summary.join(", ")
    );
    Bytes::from(serde_json::to_vec(&out).unwrap_or_else(|_| body.to_vec()))
}

fn make_object(key: &str, (rev, ts): (u64, i64)) -> Value {
    serde_json::json!({
        "object_key": key,
        "object_revision": rev,
        "object_timestamp": ts,
    })
}

/// Rewrite the upstream PUT response (`{"objects":[...]}` shape) into either
/// the TS-prototype shape (strip `$version`/`$timestamp`) or the v3 nested
/// shape (`{"shared":{"<serial>":{...}}, ...}`) the device's own PUTs use.
/// Only fires for `/nest/transport/<v>/put` paths; everything else is
/// passthrough.
pub fn transform_put_response(id: u64, mode: TransformMode, path: &str, body: &Bytes) -> Bytes {
    if mode == TransformMode::Passthrough || !is_put(path) {
        return body.clone();
    }
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return body.clone();
    };
    let Some(objects) = parsed.get("objects").and_then(|v| v.as_array()) else {
        return body.clone();
    };

    let cleaned_objects: Vec<Value> = objects
        .iter()
        .filter_map(|obj| {
            let mut m = obj.as_object()?.clone();
            m.remove("$version");
            m.remove("$timestamp");
            Some(Value::Object(m))
        })
        .collect();

    match mode {
        TransformMode::Passthrough => unreachable!(),
        TransformMode::TsProto => {
            let out = serde_json::json!({ "objects": cleaned_objects });
            info!(
                "[{id:04}]      transform=ts: stripped $version/$timestamp on {} object(s)",
                cleaned_objects.len()
            );
            Bytes::from(serde_json::to_vec(&out).unwrap_or_else(|_| body.to_vec()))
        }
        TransformMode::V3Nested => {
            let envelope = wrap_into_v3_envelope(&cleaned_objects);
            let wrapped: usize = envelope
                .values()
                .filter_map(|v| v.as_object().map(|m| m.len()))
                .sum();
            info!(
                "[{id:04}]      transform=v3: wrapped {} object(s) into nested envelope",
                wrapped
            );
            Bytes::from(
                serde_json::to_vec(&Value::Object(envelope)).unwrap_or_else(|_| body.to_vec()),
            )
        }
    }
}

/// Build the v3 nested-by-bucket-type envelope:
/// `{"shared":{"<serial>":{...}}, "device":{"<serial>":{...}}}`.
fn wrap_into_v3_envelope(objects: &[Value]) -> serde_json::Map<String, Value> {
    let mut envelope = serde_json::Map::new();
    for obj in objects {
        let Some(map) = obj.as_object() else { continue };
        let Some(key) = map.get("object_key").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some((bucket_type, serial)) = key.split_once('.') else {
            continue;
        };
        envelope
            .entry(bucket_type.to_string())
            .or_insert_with(|| Value::Object(serde_json::Map::new()))
            .as_object_mut()
            .expect("just inserted as object")
            .insert(serial.to_string(), Value::Object(map.clone()));
    }
    envelope
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state;

    fn seed(state: &BucketState, entries: &[(&str, u64, i64)]) {
        let mut map = state.write().unwrap();
        for (k, r, t) in entries {
            map.insert((*k).to_string(), (*r, *t));
        }
    }

    fn parse(bytes: &Bytes) -> Value {
        serde_json::from_slice(bytes).expect("valid json output")
    }

    #[test]
    fn subscribe_with_empty_state_uses_zero_revs() {
        let state = state::new();
        let body = Bytes::from(r#"{"keys":[{"key":"device.ABC"},{"key":"shared.ABC"}]}"#);
        let out = transform_subscribe_request(0, "/nest/transport/v7/subscribe", &body, &state);
        let v = parse(&out);
        assert_eq!(v["chunked"], serde_json::json!(true));
        let objs = v["objects"].as_array().unwrap();
        // device.ABC + shared.ABC + 2 synthesized = 4
        assert_eq!(objs.len(), 4);
        let by_key: std::collections::HashMap<&str, &Value> = objs
            .iter()
            .map(|o| (o["object_key"].as_str().unwrap(), o))
            .collect();
        for k in &[
            "device.ABC",
            "shared.ABC",
            "user.homeassistant",
            "structure.homeassistant",
        ] {
            let entry = by_key.get(k).expect(k);
            assert_eq!(entry["object_revision"], serde_json::json!(0));
            assert_eq!(entry["object_timestamp"], serde_json::json!(0));
        }
    }

    #[test]
    fn subscribe_with_populated_state_emits_real_revs() {
        let state = state::new();
        seed(
            &state,
            &[
                ("device.ABC", 5, 1111),
                ("shared.ABC", 12, 2222),
                ("user.homeassistant", 3, 333),
            ],
        );
        let body = Bytes::from(r#"{"keys":[{"key":"device.ABC"},{"key":"shared.ABC"}]}"#);
        let out = transform_subscribe_request(0, "/nest/transport/v7/subscribe", &body, &state);
        let v = parse(&out);
        let objs = v["objects"].as_array().unwrap();
        let by_key: std::collections::HashMap<&str, &Value> = objs
            .iter()
            .map(|o| (o["object_key"].as_str().unwrap(), o))
            .collect();
        assert_eq!(by_key["device.ABC"]["object_revision"], serde_json::json!(5));
        assert_eq!(by_key["device.ABC"]["object_timestamp"], serde_json::json!(1111));
        assert_eq!(by_key["shared.ABC"]["object_revision"], serde_json::json!(12));
        assert_eq!(by_key["shared.ABC"]["object_timestamp"], serde_json::json!(2222));
        assert_eq!(
            by_key["user.homeassistant"]["object_revision"],
            serde_json::json!(3)
        );
        // structure.homeassistant unseen → zeros
        assert_eq!(
            by_key["structure.homeassistant"]["object_revision"],
            serde_json::json!(0)
        );
    }

    #[test]
    fn subscribe_pass_through_for_non_subscribe_path() {
        let state = state::new();
        let body = Bytes::from(r#"{"keys":[{"key":"device.ABC"}]}"#);
        let out = transform_subscribe_request(0, "/nest/transport/v7/put", &body, &state);
        assert_eq!(out, body);
    }

    #[test]
    fn subscribe_pass_through_for_malformed_body() {
        let state = state::new();
        let body = Bytes::from("not json");
        let out = transform_subscribe_request(0, "/nest/transport/v7/subscribe", &body, &state);
        assert_eq!(out, body);
    }

    #[test]
    fn subscribe_does_not_duplicate_synthetic_keys_when_caller_lists_them() {
        let state = state::new();
        let body = Bytes::from(
            r#"{"keys":[{"key":"device.ABC"},{"key":"user.homeassistant"}]}"#,
        );
        let out = transform_subscribe_request(0, "/nest/transport/v7/subscribe", &body, &state);
        let v = parse(&out);
        let objs = v["objects"].as_array().unwrap();
        let user_count = objs
            .iter()
            .filter(|o| o["object_key"] == serde_json::json!("user.homeassistant"))
            .count();
        assert_eq!(user_count, 1);
    }

    #[test]
    fn put_v3_nested_emits_all_object_fields_in_inner_envelope() {
        // The default serde_json Map sorts keys alphabetically, so the inner
        // object emits fields as: object_key, object_revision, object_timestamp,
        // value. This test pins that the necessary fields all make it into the
        // envelope after the transform — order is governed by serde_json's
        // default (BTreeMap-backed) Map and changing this would require the
        // `preserve_order` feature, which the proxy currently doesn't use.
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"shared.ABC","object_revision":7,"object_timestamp":1000,"value":{"x":1}}
            ]}"#,
        );
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/put",
            &body,
        );
        let s = std::str::from_utf8(&out).unwrap();
        for field in &[
            "\"object_key\"",
            "\"object_revision\"",
            "\"object_timestamp\"",
            "\"value\"",
        ] {
            assert!(s.contains(field), "missing field {field} in output: {s}");
        }
    }

    #[test]
    fn put_passthrough_mode_returns_body_unchanged() {
        let body = Bytes::from(r#"{"objects":[{"object_key":"shared.ABC"}]}"#);
        let out = transform_put_response(
            0,
            TransformMode::Passthrough,
            "/nest/transport/v7/put",
            &body,
        );
        assert_eq!(out, body);
    }

    #[test]
    fn put_passthrough_for_non_put_paths() {
        let body = Bytes::from(r#"{"objects":[{"object_key":"shared.ABC"}]}"#);
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/subscribe",
            &body,
        );
        assert_eq!(out, body);
    }

    #[test]
    fn put_ts_proto_strips_version_and_timestamp_fields() {
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"shared.ABC","object_revision":7,"object_timestamp":1000,"value":{"x":1},"$version":1,"$timestamp":99}
            ]}"#,
        );
        let out = transform_put_response(
            0,
            TransformMode::TsProto,
            "/nest/transport/v7/put",
            &body,
        );
        let v = parse(&out);
        let obj = &v["objects"][0];
        assert!(obj.get("$version").is_none());
        assert!(obj.get("$timestamp").is_none());
        assert_eq!(obj["object_revision"], serde_json::json!(7));
        assert_eq!(obj["value"], serde_json::json!({"x":1}));
    }

    #[test]
    fn put_v3_nested_envelope_groups_by_bucket_type() {
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"shared.ABC","object_revision":7,"object_timestamp":1000,"value":{"x":1},"$version":1},
                {"object_key":"device.ABC","object_revision":3,"object_timestamp":900,"value":{"y":2},"$timestamp":7}
            ]}"#,
        );
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/put",
            &body,
        );
        let v = parse(&out);
        assert!(v.get("objects").is_none(), "v3 nested has no top-level objects array");
        let shared = &v["shared"]["ABC"];
        let device = &v["device"]["ABC"];
        assert_eq!(shared["object_revision"], serde_json::json!(7));
        assert_eq!(shared["object_timestamp"], serde_json::json!(1000));
        assert_eq!(shared["value"], serde_json::json!({"x":1}));
        assert!(shared.get("$version").is_none());
        assert_eq!(device["object_revision"], serde_json::json!(3));
        assert!(device.get("$timestamp").is_none());
    }

    #[test]
    fn put_v3_nested_handles_unknown_bucket_types() {
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"weird.SERIAL","object_revision":1,"object_timestamp":1,"value":{}}
            ]}"#,
        );
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/put",
            &body,
        );
        let v = parse(&out);
        assert_eq!(v["weird"]["SERIAL"]["object_revision"], serde_json::json!(1));
    }

    #[test]
    fn put_v3_nested_skips_objects_without_dotted_keys() {
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"noseparator","object_revision":1,"object_timestamp":1,"value":{}},
                {"object_key":"shared.OK","object_revision":2,"object_timestamp":2,"value":{}}
            ]}"#,
        );
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/put",
            &body,
        );
        let v = parse(&out);
        assert_eq!(v["shared"]["OK"]["object_revision"], serde_json::json!(2));
        assert!(v.get("noseparator").is_none());
    }

    #[test]
    fn put_passthrough_on_malformed_json() {
        let body = Bytes::from("not json");
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/put",
            &body,
        );
        assert_eq!(out, body);
    }

    #[test]
    fn put_passthrough_when_objects_missing() {
        let body = Bytes::from(r#"{"error":"oops"}"#);
        let out = transform_put_response(
            0,
            TransformMode::V3Nested,
            "/nest/transport/v7/put",
            &body,
        );
        assert_eq!(out, body);
    }
}
