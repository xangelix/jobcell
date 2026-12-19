//! A running job's progress: the JSON it last wrote to `$JOB_PROGRESS`.
//!
//! The server reads the file once a second ([`POLL`]) while the job runs,
//! and keeps what it read, with when it last changed (`progress_updated_at`),
//! so a client can tell a slow job from a stalled one, and a long-poll can
//! wake on a change.
//!
//! The progress is the job's own JSON, passed through as it is, but for a
//! few typed fields of an object ([`read`]): `done` and `total` (counts,
//! `done <= total`), `unit` (what they count), `fraction` (0 to 1) and
//! `message`. A typed field that isn't what its type says is dropped, and
//! the server logs one line that says why, in fixed words; the job never
//! fails over its progress. With `done` and `total`, the server works out
//! `fraction` itself, so there is one number to show.

use std::time::Duration;

use serde_json::{Map, Value};

/// How often a running job's `$JOB_PROGRESS` is read.
pub const POLL: Duration = Duration::from_secs(1);
/// The longest `unit`.
pub const MAX_UNIT: usize = 32;
/// The largest count read exactly from a JSON number with a fraction part
/// of zero (`5.0`): 2^53, past which a float no longer holds every integer.
const MAX_WHOLE_FLOAT: f64 = 9_007_199_254_740_992.0;

/// A job's progress as the server shows it, and when it last changed.
#[derive(Clone, Debug, PartialEq)]
pub struct Tracked {
    pub value: Value,
    /// When the server first read this value (unix seconds).
    pub updated_at: u64,
}

/// The progress a job's file holds: its JSON with its typed fields
/// checked ([`checked`]). `None` when it isn't JSON (as before typed
/// fields: an unreadable file shows no progress), or is `null` (no
/// progress, as a typed field that is `null` is none).
pub fn read(bytes: &[u8]) -> Option<Value> {
    serde_json::from_slice(bytes)
        .ok()
        .filter(|v: &Value| !v.is_null())
        .map(checked)
}

/// `value` with its typed fields checked. Anything but an object is passed
/// through as it is. In an object:
///
/// - `done` and `total`: non-negative integers (a number with a zero
///   fraction part, such as `5.0`, is read as that integer), and `done`
///   at most `total`, or both are dropped;
/// - `unit`: 1 to [`MAX_UNIT`] of `[A-Za-z0-9_.-]`;
/// - `fraction`: a number from 0 to 1;
/// - `message`: a string.
///
/// A typed field that is `null` is taken for absent and removed, silently;
/// one of the wrong type or out of range is removed, and logged. With both
/// `done` and `total`, and `total` above 0, `fraction` is `done / total`,
/// whatever the job gave. Every other field is kept as it is.
pub fn checked(value: Value) -> Value {
    let Value::Object(mut map) = value else {
        return value;
    };
    let done = count(&mut map, "done");
    let total = count(&mut map, "total");
    let counts = match (done, total) {
        (Some(done), Some(total)) if done > total => {
            map.remove("done");
            map.remove("total");
            dropped("done and total", "done is greater than total");
            None
        }
        (Some(done), Some(total)) => Some((done, total)),
        _ => None,
    };
    check(
        &mut map,
        "unit",
        "it is not 1 to 32 of A-Z, a-z, 0-9, _, . and -",
        |v| v.as_str().is_some_and(valid_unit),
    );
    check(&mut map, "message", "it is not a string", Value::is_string);
    check(
        &mut map,
        "fraction",
        "it is not a number from 0 to 1",
        |v| v.as_f64().is_some_and(|f| (0.0..=1.0).contains(&f)),
    );
    if let Some((done, total)) = counts.filter(|&(_, total)| total > 0) {
        // `done <= total`, so this is at most 1.
        map.insert("fraction".into(), Value::from(done as f64 / total as f64));
    }
    Value::Object(map)
}

/// `[A-Za-z0-9_.-]`, 1 to [`MAX_UNIT`] bytes.
pub fn valid_unit(unit: &str) -> bool {
    !unit.is_empty()
        && unit.len() <= MAX_UNIT
        && unit
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// The count at `key`, rewritten as an integer, if it is a non-negative
/// one; otherwise it is removed (and logged, unless it was `null`).
fn count(map: &mut Map<String, Value>, key: &str) -> Option<u64> {
    let n = match map.get(key)? {
        Value::Null => None,
        Value::Number(n) => n.as_u64().or_else(|| {
            n.as_f64()
                .filter(|f| f.fract() == 0.0 && (0.0..=MAX_WHOLE_FLOAT).contains(f))
                .map(|f| f as u64)
        }),
        _ => None,
    };
    match n {
        Some(n) => {
            map.insert(key.into(), Value::from(n));
            Some(n)
        }
        None => {
            if !map.remove(key).is_some_and(|v| v.is_null()) {
                dropped(key, "it is not a non-negative integer");
            }
            None
        }
    }
}

/// Keep the field at `key` if `ok` holds for it; otherwise remove it (and
/// log `why`, unless it was `null`).
fn check(map: &mut Map<String, Value>, key: &str, why: &str, ok: impl Fn(&Value) -> bool) {
    match map.get(key) {
        None => {}
        Some(Value::Null) => {
            map.remove(key);
        }
        Some(v) if ok(v) => {}
        Some(_) => {
            map.remove(key);
            dropped(key, why);
        }
    }
}

/// One line for a dropped field: which, and why, never its content.
fn dropped(field: &str, why: &str) {
    tracing::warn!("ignoring the job's progress {field}: {why}");
}

/// A running job's progress, as it wrote it to `$JOB_PROGRESS`: a JSON
/// object, with these fields typed. A typed field that isn't valid is left
/// out (the server logs why); every other field is the job's own, passed
/// through as it is.
// The OpenAPI document's `Progress`: what `checked` lets through of an
// object. Never built; its schema only.
#[cfg(test)]
#[derive(schemars::JsonSchema)]
#[schemars(extend("additionalProperties" = true))]
#[allow(dead_code)]
pub(crate) struct Progress {
    /// How much is done, in `unit`s: a non-negative integer, at most
    /// `total`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u64")]
    done: Option<u64>,
    /// How much there is to do, in `unit`s: a non-negative integer.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "u64")]
    total: Option<u64>,
    /// What `done` and `total` count: a short token such as `bytes`,
    /// `files` or `items` (1 to 32 of `[A-Za-z0-9_.-]`).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String", regex(pattern = r"^[A-Za-z0-9_.-]{1,32}$"))]
    unit: Option<String>,
    /// How far along the job is, from 0 to 1. With `done` and `total`
    /// (`total` above 0), jobcell works it out, `done / total`, whatever
    /// the job gave.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "f64", range(min = 0.0, max = 1.0))]
    fraction: Option<f64>,
    /// What the job is doing, for people.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String")]
    message: Option<String>,
}

/// The schema of a job view's `progress`: a `Progress` object, or, as a
/// job may write any JSON, anything but an object, passed through.
#[cfg(test)]
pub(crate) struct ProgressValue;

#[cfg(test)]
impl schemars::JsonSchema for ProgressValue {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ProgressValue".into()
    }

    fn inline_schema() -> bool {
        true
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let progress = generator.subschema_for::<Progress>();
        schemars::json_schema!({
            "anyOf": [progress, { "type": ["array", "boolean", "number", "string"] }],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn of(v: Value) -> Value {
        checked(v)
    }

    #[test]
    fn done_and_total_make_the_fraction() {
        assert_eq!(
            of(json!({"done": 1, "total": 4, "unit": "files"})),
            json!({"done": 1, "total": 4, "unit": "files", "fraction": 0.25})
        );
        // The derived fraction stands, whatever the job gave.
        assert_eq!(
            of(json!({"done": 3, "total": 4, "fraction": 0.1})),
            json!({"done": 3, "total": 4, "fraction": 0.75})
        );
        assert_eq!(
            of(json!({"done": 4, "total": 4}))["fraction"],
            json!(1.0),
            "all done is exactly 1"
        );
        assert_eq!(of(json!({"done": 0, "total": 7}))["fraction"], json!(0.0));
        // Counts past 2^53 still give a fraction of at most 1.
        let big = of(json!({"done": u64::MAX - 1, "total": u64::MAX}));
        assert!(big["fraction"].as_f64().unwrap() <= 1.0, "{big}");
    }

    #[test]
    fn without_both_counts_the_job_s_fraction_stands() {
        assert_eq!(
            of(json!({"done": 5, "fraction": 0.5})),
            json!({"done": 5, "fraction": 0.5})
        );
        assert_eq!(
            of(json!({"total": 5, "fraction": 0.5})),
            json!({"total": 5, "fraction": 0.5})
        );
        // Nothing to do: no fraction from the counts (0 of 0 is neither
        // started nor done); the job's own, if any, stands.
        assert_eq!(
            of(json!({"done": 0, "total": 0})),
            json!({"done": 0, "total": 0})
        );
        assert_eq!(
            of(json!({"done": 0, "total": 0, "fraction": 1})),
            json!({"done": 0, "total": 0, "fraction": 1})
        );
    }

    #[test]
    fn invalid_typed_fields_are_dropped_and_the_rest_kept() {
        assert_eq!(
            of(
                json!({"done": -1, "total": 2.5, "unit": "per cent", "fraction": 1.5,
                      "message": 7, "percent": 40, "stage": {"n": 2}})
            ),
            json!({"percent": 40, "stage": {"n": 2}})
        );
        // done > total: both go, the rest stays.
        assert_eq!(
            of(json!({"done": 5, "total": 4, "fraction": 0.3, "unit": "items"})),
            json!({"fraction": 0.3, "unit": "items"})
        );
        assert_eq!(of(json!({"done": "1", "total": 2})), json!({"total": 2}));
        assert_eq!(of(json!({"unit": ""})), json!({}));
        assert_eq!(of(json!({"unit": "x".repeat(33)})), json!({}));
        assert_eq!(
            of(json!({"unit": "x".repeat(32)})),
            json!({"unit": "x".repeat(32)})
        );
        assert_eq!(of(json!({"fraction": -0.01})), json!({}));
        assert_eq!(of(json!({"fraction": "0.5"})), json!({}));
    }

    #[test]
    fn null_typed_fields_are_absent() {
        assert_eq!(
            of(
                json!({"message": "fetching", "fraction": null, "done": null, "total": null,
                      "unit": null, "other": null})
            ),
            json!({"message": "fetching", "other": null})
        );
    }

    #[test]
    fn whole_floats_are_counts() {
        assert_eq!(
            of(json!({"done": 2.0, "total": 8.0})),
            json!({"done": 2, "total": 8, "fraction": 0.25})
        );
        assert_eq!(of(json!({"done": 2.5})), json!({}));
        assert_eq!(of(json!({"done": 1e300})), json!({}));
    }

    #[test]
    fn anything_but_an_object_passes_through() {
        for v in [json!(0.5), json!("halfway"), json!([1, 2]), json!(true)] {
            assert_eq!(of(v.clone()), v);
        }
        assert_eq!(read(b"not json"), None);
        assert_eq!(read(b"null"), None, "null is no progress");
        assert_eq!(read(b" null\n"), None);
        assert_eq!(
            read(br#"{"message": "x", "fraction": 0.5}"#),
            Some(json!({"message": "x", "fraction": 0.5}))
        );
    }
}
