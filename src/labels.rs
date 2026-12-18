//! A job's labels: the caller's own short `key: value` strings, given at
//! submit, kept with the job, shown in its view and its listing, matched
//! by `GET /jobs?label=key:value`, and sent in its webhooks. jobcell never
//! reads them otherwise.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// The most labels a job may have.
pub const MAX_LABELS: usize = 16;
/// The longest key, in bytes (keys are ASCII).
pub const MAX_KEY: usize = 63;
/// The longest value, in characters.
pub const MAX_VALUE: usize = 128;

/// A job's labels, by key.
pub type Labels = BTreeMap<String, String>;

/// `[a-z0-9_.-]`, 1 to [`MAX_KEY`].
pub fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_KEY
        && key.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        })
}

/// A string of at most [`MAX_VALUE`] characters, none of them a control
/// character (so a value is one line of text wherever it is shown).
pub fn valid_value(value: &str) -> bool {
    value.chars().count() <= MAX_VALUE && !value.chars().any(char::is_control)
}

/// A submit's `labels`: a JSON object of at most [`MAX_LABELS`] keys
/// ([`valid_key`]) to strings ([`valid_value`]); `None` (or `null`) is
/// none. The error says what is wrong and with which key, never a value.
pub fn parse(given: Option<Value>) -> Result<Labels, String> {
    let map = match given {
        None | Some(Value::Null) => return Ok(Labels::new()),
        Some(Value::Object(map)) => map,
        Some(_) => return Err("labels must be a JSON object of strings".into()),
    };
    if map.len() > MAX_LABELS {
        return Err(format!("too many labels ({} > {MAX_LABELS})", map.len()));
    }
    let mut labels = Labels::new();
    for (key, value) in map {
        if !valid_key(&key) {
            return Err(format!(
                "label key {:?} is not 1 to {MAX_KEY} of a-z, 0-9, _, . and -",
                clip(&key)
            ));
        }
        let Value::String(value) = value else {
            return Err(format!("label {key:?} is not a string"));
        };
        if !valid_value(&value) {
            return Err(format!(
                "label {key:?} is longer than {MAX_VALUE} characters or has a control character"
            ));
        }
        labels.insert(key, value);
    }
    Ok(labels)
}

/// A key that isn't one, cut short for an error.
fn clip(key: &str) -> String {
    key.chars().take(MAX_KEY + 1).collect()
}

/// A manifest's stored labels, read so they never fail their manifest (as
/// `failure::lenient` reads a failure): labels of another shape (a later
/// version's, say) are left out, and logged in fixed words.
pub fn lenient<'de, D: Deserializer<'de>>(d: D) -> Result<Labels, D::Error> {
    let Some(value) = Option::<Value>::deserialize(d)? else {
        return Ok(Labels::new());
    };
    match serde_json::from_value(value) {
        Ok(labels) => Ok(labels),
        Err(_) => {
            tracing::warn!("a manifest's stored labels don't read as labels: they are left out");
            Ok(Labels::new())
        }
    }
}

/// The OpenAPI document's `Labels`.
#[cfg(test)]
pub(crate) struct LabelsSchema;

#[cfg(test)]
impl schemars::JsonSchema for LabelsSchema {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Labels".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "The caller's labels: at most 16 keys of 1 to 63 of `[a-z0-9_.-]`, \
                each to a string of at most 128 characters, none of them a control character. \
                jobcell keeps them with the job and never reads them otherwise.",
            "type": "object",
            "maxProperties": MAX_LABELS,
            "propertyNames": { "pattern": "^[a-z0-9_.-]{1,63}$" },
            "additionalProperties": {
                "type": "string",
                "maxLength": MAX_VALUE,
                "pattern": "^[^\\u0000-\\u001f\\u007f-\\u009f]*$",
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn labels_are_short_strings_under_plain_keys() {
        let ok = parse(Some(
            json!({"env": "prod", "team.name": "a-b_c", "x": "", "run-3": "é"}),
        ))
        .unwrap();
        assert_eq!(ok.len(), 4);
        assert_eq!(ok["run-3"], "é");
        assert_eq!(parse(None), Ok(Labels::new()));
        assert_eq!(parse(Some(Value::Null)), Ok(Labels::new()));
        assert_eq!(parse(Some(json!({}))), Ok(Labels::new()));
        // At the bounds.
        let most: serde_json::Map<String, Value> = (0..MAX_LABELS)
            .map(|i| (format!("{i:0>63}"), json!("é".repeat(MAX_VALUE))))
            .collect();
        assert_eq!(parse(Some(Value::Object(most))).unwrap().len(), MAX_LABELS);
    }

    #[test]
    fn invalid_labels_say_why_without_their_value() {
        let err = |v: Value| parse(Some(v)).unwrap_err();
        assert_eq!(
            err(json!(["env"])),
            "labels must be a JSON object of strings"
        );
        assert_eq!(
            err(json!("env=prod")),
            "labels must be a JSON object of strings"
        );
        let many: serde_json::Map<String, Value> = (0..=MAX_LABELS)
            .map(|i| (format!("k{i}"), json!("v")))
            .collect();
        assert_eq!(err(Value::Object(many)), "too many labels (17 > 16)");
        for key in ["", "Env", "a b", "a:b", "ü", &"k".repeat(64)] {
            let e = err(json!({ key: "v" }));
            assert!(e.starts_with("label key "), "{key:?}: {e}");
        }
        assert_eq!(err(json!({"n": 1})), "label \"n\" is not a string");
        assert_eq!(err(json!({"n": null})), "label \"n\" is not a string");
        let long = err(json!({"n": "s3cr3t".repeat(22)}));
        assert_eq!(
            long,
            "label \"n\" is longer than 128 characters or has a control character"
        );
        assert!(!long.contains("s3cr3t"));
        assert!(err(json!({"n": "two\nlines"})).contains("control character"));
        assert!(err(json!({"n": "\u{85}"})).contains("control character"));
    }

    #[test]
    fn stored_labels_never_fail_their_manifest() {
        #[derive(Deserialize)]
        struct M {
            #[serde(default, deserialize_with = "lenient")]
            labels: Labels,
        }
        let read = |v: Value| serde_json::from_value::<M>(v).unwrap().labels;
        assert_eq!(read(json!({})), Labels::new());
        assert_eq!(read(json!({"labels": null})), Labels::new());
        assert_eq!(read(json!({"labels": {"a": "b"}}))["a"], "b");
        assert_eq!(read(json!({"labels": {"a": {"v": 2}}})), Labels::new());
    }
}
