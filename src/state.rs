//! Per-bucket `(object_revision, object_timestamp)` learned from PUT
//! responses and GET-device responses. The subscribe-request transform reads
//! this map to claim accurate revs — letting NLE actually HOLD the long-poll
//! (instead of immediately push-dumping) while still allowing real pushes
//! (which bump rev > our claim) to be applied by the device (instead of being
//! rejected as stale, which is what `u32::MAX` caused).

use bytes::Bytes;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Map from full `object_key` (e.g. `"shared.<serial>"`, `"user.<owner>"`) to
/// the latest `(revision, timestamp)` we've observed.
pub type BucketState = Arc<RwLock<HashMap<String, (u64, i64)>>>;

pub fn new() -> BucketState {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Record `(object_revision, object_timestamp)` for each bucket from a PUT
/// response or a GET `/device/<serial>` response — both share the
/// `{"objects":[{"object_key":..,"object_revision":..,"object_timestamp":..}]}`
/// shape. GET /device is what the device polls during bootstrap to learn
/// current server-side revs — so we MUST seed from it, otherwise the proxy
/// has 0/0 for every bucket and NLE push-dumps on every subscribe.
pub fn record_bucket_state(path: &str, body: &Bytes, state: &BucketState) {
    if !is_recordable_path(path) {
        return;
    }
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let Some(objects) = parsed.get("objects").and_then(|v| v.as_array()) else {
        return;
    };
    let mut map = state.write().expect("bucket_state write lock");
    for obj in objects {
        let Some(key) = obj.get("object_key").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(rev) = obj.get("object_revision").and_then(|v| v.as_u64()) else {
            continue;
        };
        let Some(ts) = obj.get("object_timestamp").and_then(|v| v.as_i64()) else {
            continue;
        };
        let entry = map.entry(key.to_string()).or_insert((0, 0));
        // Only upgrade — never downgrade — so a stale-out-of-order response
        // doesn't lose us a higher rev we already saw.
        if rev > entry.0 || (rev == entry.0 && ts > entry.1) {
            *entry = (rev, ts);
        }
    }
}

fn is_recordable_path(path: &str) -> bool {
    if !path.starts_with("/nest/transport") {
        return false;
    }
    path.ends_with("/put") || path.contains("/device/")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(state: &BucketState) -> HashMap<String, (u64, i64)> {
        state.read().unwrap().clone()
    }

    #[test]
    fn records_from_put_response() {
        let state = new();
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"shared.ABC","object_revision":7,"object_timestamp":1000},
                {"object_key":"device.ABC","object_revision":3,"object_timestamp":900}
            ]}"#,
        );
        record_bucket_state("/nest/transport/v7/put", &body, &state);
        let snap = snapshot(&state);
        assert_eq!(snap.get("shared.ABC"), Some(&(7, 1000)));
        assert_eq!(snap.get("device.ABC"), Some(&(3, 900)));
    }

    #[test]
    fn records_from_get_device_response() {
        let state = new();
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"shared.ABC","object_revision":42,"object_timestamp":1234}
            ]}"#,
        );
        record_bucket_state("/nest/transport/v3/device/ABC", &body, &state);
        assert_eq!(snapshot(&state).get("shared.ABC"), Some(&(42, 1234)));
    }

    #[test]
    fn ignores_non_recordable_paths() {
        let state = new();
        let body = Bytes::from(
            r#"{"objects":[{"object_key":"shared.ABC","object_revision":7,"object_timestamp":1}]}"#,
        );
        record_bucket_state("/nest/transport/v7/subscribe", &body, &state);
        assert!(snapshot(&state).is_empty());
    }

    #[test]
    fn ignores_malformed_json() {
        let state = new();
        record_bucket_state("/nest/transport/v7/put", &Bytes::from("not json"), &state);
        assert!(snapshot(&state).is_empty());
    }

    #[test]
    fn ignores_missing_objects_field() {
        let state = new();
        record_bucket_state(
            "/nest/transport/v7/put",
            &Bytes::from(r#"{"unrelated":1}"#),
            &state,
        );
        assert!(snapshot(&state).is_empty());
    }

    #[test]
    fn skips_objects_with_missing_fields() {
        let state = new();
        let body = Bytes::from(
            r#"{"objects":[
                {"object_key":"shared.ABC"},
                {"object_revision":5,"object_timestamp":1},
                {"object_key":"device.ABC","object_revision":2,"object_timestamp":50}
            ]}"#,
        );
        record_bucket_state("/nest/transport/v7/put", &body, &state);
        let snap = snapshot(&state);
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.get("device.ABC"), Some(&(2, 50)));
    }

    #[test]
    fn upgrades_to_higher_rev_only() {
        let state = new();
        let first = Bytes::from(
            r#"{"objects":[{"object_key":"shared.ABC","object_revision":10,"object_timestamp":500}]}"#,
        );
        let stale = Bytes::from(
            r#"{"objects":[{"object_key":"shared.ABC","object_revision":3,"object_timestamp":1000}]}"#,
        );
        record_bucket_state("/nest/transport/v7/put", &first, &state);
        record_bucket_state("/nest/transport/v7/put", &stale, &state);
        assert_eq!(snapshot(&state).get("shared.ABC"), Some(&(10, 500)));
    }

    #[test]
    fn upgrades_timestamp_when_rev_equal() {
        let state = new();
        let first = Bytes::from(
            r#"{"objects":[{"object_key":"shared.ABC","object_revision":5,"object_timestamp":500}]}"#,
        );
        let later = Bytes::from(
            r#"{"objects":[{"object_key":"shared.ABC","object_revision":5,"object_timestamp":900}]}"#,
        );
        record_bucket_state("/nest/transport/v7/put", &first, &state);
        record_bucket_state("/nest/transport/v7/put", &later, &state);
        assert_eq!(snapshot(&state).get("shared.ABC"), Some(&(5, 900)));
    }
}
