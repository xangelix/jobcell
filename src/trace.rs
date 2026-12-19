//! A job's W3C trace context (<https://www.w3.org/TR/trace-context/>):
//! the `traceparent` and `tracestate` its submit came with, checked as the
//! recommendation says, kept with the job, handed to its command
//! (`TRACEPARENT`, `TRACESTATE`), sent with its webhooks, and named in the
//! server's log lines for it (`trace_id`). jobcell makes no spans of its
//! own and exports nothing: it passes the caller's context on as it is.
//!
//! As the recommendation asks, a context that isn't valid is ignored, not
//! refused: a `traceparent` that isn't one leaves the job without a
//! context (and its `tracestate` with it), and a `tracestate` that isn't
//! one leaves only the `traceparent`. The server logs one line that says
//! why, in fixed words.

use serde::{Deserialize, Deserializer, Serialize};

/// The longest `tracestate` kept (the recommendation's least a vendor must
/// pass on); a longer one is dropped whole.
pub const MAX_TRACESTATE: usize = 512;
/// The most list members a `tracestate` may have.
const MAX_MEMBERS: usize = 32;

/// A job's trace context.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct TraceContext {
    /// A valid `traceparent`, as it came.
    pub traceparent: String,
    /// A valid `tracestate`, its header lines joined with `,`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracestate: Option<String>,
}

impl TraceContext {
    /// The trace id: the `traceparent`'s 32 hex digits after its version.
    pub fn trace_id(&self) -> &str {
        &self.traceparent[3..35]
    }
}

/// The trace context of a submit's `traceparent` header lines (valid only
/// as one) and `tracestate` header lines (joined), if they make one; see
/// the module's doc for what is ignored.
pub fn from_headers(traceparents: &[&str], tracestates: &[&str]) -> Option<TraceContext> {
    let traceparent = match traceparents {
        [] => return None,
        [one] => one.trim(),
        _ => {
            ignored("traceparent", "it is given more than once");
            return None;
        }
    };
    if let Err(why) = check_traceparent(traceparent) {
        ignored("traceparent", why);
        if !tracestates.is_empty() {
            ignored("tracestate", "it has no valid traceparent");
        }
        return None;
    }
    let tracestate = if tracestates.is_empty() {
        None
    } else {
        let joined = tracestates
            .iter()
            .map(|s| s.trim())
            .collect::<Vec<_>>()
            .join(",");
        match check_tracestate(&joined) {
            Ok(()) if joined.split(',').all(|m| m.trim().is_empty()) => None,
            Ok(()) => Some(joined),
            Err(why) => {
                ignored("tracestate", why);
                None
            }
        }
    };
    Some(TraceContext {
        traceparent: traceparent.to_string(),
        tracestate,
    })
}

fn ignored(header: &str, why: &str) {
    tracing::warn!("ignoring the submit's {header}: {why}");
}

/// Lowercase hex digits only, exactly `len` of them.
fn hex(s: &str, len: usize) -> bool {
    s.len() == len
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// `version "-" trace-id "-" parent-id "-" trace-flags`, each lowercase
/// hex: a version other than `ff`; a trace id of 32 digits and a parent id
/// of 16, neither all zeros; flags of 2. Version `00` is exactly that (55
/// characters); a later version may go on after a `-`, and its first 55
/// characters are read as version `00` is.
pub fn check_traceparent(value: &str) -> Result<(), &'static str> {
    let version = value.get(..2).filter(|v| hex(v, 2)).ok_or(NOT_VERSIONED)?;
    if version == "ff" {
        return Err("its version is ff, which is never valid");
    }
    let head = match (version, value.len()) {
        ("00", 55) => value,
        ("00", _) => return Err("a version 00 traceparent is 55 characters"),
        (_, n) if n < 55 => return Err("it is shorter than 55 characters"),
        (_, 55) => value,
        _ if value.as_bytes()[55] == b'-' => &value[..55],
        _ => return Err("a later version's fields after the first 55 characters follow a -"),
    };
    let parts: Vec<&str> = head.split('-').collect();
    let [_, trace_id, parent_id, flags] = parts[..] else {
        return Err(NOT_FOUR);
    };
    if !hex(trace_id, 32) || !hex(parent_id, 16) || !hex(flags, 2) {
        return Err(NOT_FOUR);
    }
    if trace_id.bytes().all(|b| b == b'0') {
        return Err("its trace id is all zeros");
    }
    if parent_id.bytes().all(|b| b == b'0') {
        return Err("its parent id is all zeros");
    }
    Ok(())
}

const NOT_VERSIONED: &str = "it doesn't start with a version of two lowercase hex digits";
const NOT_FOUR: &str = "it isn't version-traceid-parentid-flags in lowercase hex of 2, 32, 16 \
                        and 2 digits";

/// A list of at most 32 `key=value` members, comma-separated (blanks
/// around them, and empty members, allowed), at most [`MAX_TRACESTATE`]
/// characters, no key twice. A key is `lcalpha 0*255(lcalpha / DIGIT /
/// "_" / "-" / "*" / "/")`, or `tenant@system`: a tenant of 1 to 241 of
/// those characters (starting with a letter or a digit) and a system of 1
/// to 14 (starting with a letter). A value is 1 to 256 printable ASCII
/// characters but `,` and `=`, the last of them not a space.
pub fn check_tracestate(value: &str) -> Result<(), &'static str> {
    if value.len() > MAX_TRACESTATE {
        return Err("it is longer than 512 characters");
    }
    let mut keys = Vec::new();
    for member in value.split(',').map(|m| m.trim_matches([' ', '\t'])) {
        if member.is_empty() {
            continue;
        }
        let (key, val) = member.split_once('=').ok_or("a member isn't key=value")?;
        if !valid_key(key) {
            return Err("a member's key isn't one");
        }
        if !valid_value(val) {
            return Err("a member's value isn't one");
        }
        if keys.contains(&key) {
            return Err("a key is given twice");
        }
        keys.push(key);
        if keys.len() > MAX_MEMBERS {
            return Err("it has more than 32 members");
        }
    }
    Ok(())
}

/// A key character after the first: `lcalpha / DIGIT / "_" / "-" / "*" / "/"`.
fn key_char(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-' | b'*' | b'/')
}

fn valid_key(key: &str) -> bool {
    let rest_ok = |s: &str, max: usize| s.len() <= max && s.bytes().all(key_char);
    match key.split_once('@') {
        None => {
            key.as_bytes().first().is_some_and(u8::is_ascii_lowercase) && rest_ok(&key[1..], 255)
        }
        Some((tenant, system)) => {
            tenant
                .as_bytes()
                .first()
                .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                && rest_ok(&tenant[1..], 240)
                && system
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_lowercase)
                && rest_ok(&system[1..], 13)
        }
    }
}

fn valid_value(value: &str) -> bool {
    let printable = |b: u8| (0x20..=0x7e).contains(&b) && b != b',' && b != b'=';
    !value.is_empty() && value.len() <= 256 && value.bytes().all(printable) && !value.ends_with(' ')
}

/// A manifest's stored trace context, read so it never fails its manifest
/// (as `failure::lenient` reads a failure): one of another shape, or not
/// valid, is left out, and logged in fixed words.
pub fn lenient<'de, D: Deserializer<'de>>(d: D) -> Result<Option<TraceContext>, D::Error> {
    let Some(value) = Option::<serde_json::Value>::deserialize(d)? else {
        return Ok(None);
    };
    match serde_json::from_value::<TraceContext>(value) {
        Ok(t) if check_traceparent(&t.traceparent).is_ok() => Ok(Some(t)),
        _ => {
            tracing::warn!("a manifest's stored trace context doesn't read as one: it is left out");
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The recommendation's own example.
    const GOOD: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn a_valid_traceparent_is_taken_as_it_came() {
        let t = from_headers(&[GOOD], &[]).unwrap();
        assert_eq!(t.traceparent, GOOD);
        assert_eq!(t.trace_id(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(t.tracestate, None);
        assert_eq!(
            from_headers(&[&format!(" {GOOD} ")], &[])
                .unwrap()
                .traceparent,
            GOOD
        );
        // Any flags; a later version, with or without more after a `-`.
        for ok in [
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ff",
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "cc-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-what-the-future-has",
        ] {
            assert_eq!(check_traceparent(ok), Ok(()), "{ok}");
        }
        assert_eq!(from_headers(&[], &["a=b"]), None);
    }

    #[test]
    fn traceparents_that_are_not_valid() {
        let tp = |t: &str, p: &str| format!("00-{t}-{p}-01");
        let (t, p) = ("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7");
        for (bad, why) in [
            (String::new(), NOT_VERSIONED),
            ("0".into(), NOT_VERSIONED),
            (
                format!("ff{}", &GOOD[2..]),
                "its version is ff, which is never valid",
            ),
            (format!("0g{}", &GOOD[2..]), NOT_VERSIONED),
            (format!("0A{}", &GOOD[2..]), NOT_VERSIONED),
            (
                format!("{GOOD}-"),
                "a version 00 traceparent is 55 characters",
            ),
            (
                GOOD[..54].to_string(),
                "a version 00 traceparent is 55 characters",
            ),
            (
                format!("01{}x", &GOOD[2..]),
                "a later version's fields after the first 55 characters follow a -",
            ),
            (
                format!("01{}", &GOOD[2..54]),
                "it is shorter than 55 characters",
            ),
            (tp(&t.to_uppercase(), p), NOT_FOUR),
            (tp(t, &p.to_uppercase()), NOT_FOUR),
            (format!("00-{t}-{p}-0X"), NOT_FOUR),
            (format!("00_{t}-{p}-01"), NOT_FOUR),
            (
                format!("00-{}-{p}-01", &t[..31]),
                "a version 00 traceparent is 55 characters",
            ),
            (format!("00-{t}0-{}-01", &p[..15]), NOT_FOUR),
            (
                format!("00-{t}-{p}-1a").replace("-1a", "-1"),
                "a version 00 traceparent is 55 characters",
            ),
            (tp(&"0".repeat(32), p), "its trace id is all zeros"),
            (tp(t, &"0".repeat(16)), "its parent id is all zeros"),
        ] {
            assert_eq!(check_traceparent(&bad), Err(why), "{bad:?}");
            assert_eq!(from_headers(&[&bad], &["a=b"]), None, "{bad:?}");
        }
        assert_eq!(from_headers(&[GOOD, GOOD], &[]), None, "given twice");
    }

    #[test]
    fn a_tracestate_is_kept_only_valid() {
        let with = |states: &[&str]| from_headers(&[GOOD], states).unwrap().tracestate;
        assert_eq!(
            with(&["congo=t61rcWkgMzE"]),
            Some("congo=t61rcWkgMzE".into())
        );
        // Several lines join; blanks and empty members are allowed.
        assert_eq!(
            with(&["rojo=00f067aa0ba902b7", " congo=t61rcWkgMzE , ,"]),
            Some("rojo=00f067aa0ba902b7,congo=t61rcWkgMzE , ,".into())
        );
        assert!(with(&["fw529a3039@dt=00f067aa0ba902b7", "1x@y=a b"]).is_some());
        assert_eq!(with(&[""]), None, "nothing in it");
        // Not valid: dropped alone; the traceparent stays.
        let thirty_three: Vec<String> = (0..33).map(|i| format!("k{i}=v")).collect();
        for bad in [
            "novalue",
            "=v",
            "Key=v",
            "1key=v",
            "k=",
            "k=a,b=",
            "k=v=w",
            "k=v\u{7f}",
            "k=é",
            "k=v,k=w",
            "@sys=v",
            "t@=v",
            "t@1sys=v",
            "t@systemtoolong15=v",
            &format!("k={}", "v".repeat(257)),
            &thirty_three.join(","),
            &format!("k={}", "v".repeat(511)),
        ] {
            assert!(check_tracestate(bad).is_err(), "{bad:?}");
            let t = from_headers(&[GOOD], &[bad]).unwrap();
            assert_eq!(
                (t.traceparent.as_str(), t.tracestate),
                (GOOD, None),
                "{bad:?}"
            );
        }
        let thirty_two: Vec<String> = (0..32).map(|i| format!("k{i}=v")).collect();
        assert!(check_tracestate(&thirty_two.join(",")).is_ok());
        assert!(check_tracestate(&format!("k={}", "v".repeat(256))).is_ok());
        assert!(check_tracestate(&format!("{}=v", "k".repeat(256))).is_ok());
        assert!(check_tracestate(&format!("{}=v", "k".repeat(257))).is_err());
        // At most 512 characters, whatever its members: three valid ones
        // of 202 characters are too long together, and dropped.
        let member = |k: &str, n: usize| format!("{k}={}", "v".repeat(n));
        let long = [member("a", 200), member("b", 200), member("c", 200)].join(",");
        assert_eq!(long.len(), 608);
        assert_eq!(
            check_tracestate(&long),
            Err("it is longer than 512 characters")
        );
        let exact = [member("a", 254), member("b", 253)].join(",");
        assert_eq!(exact.len(), MAX_TRACESTATE);
        assert_eq!(check_tracestate(&exact), Ok(()));
        assert_eq!(from_headers(&[GOOD], &[&long]).unwrap().tracestate, None);
    }

    #[test]
    fn a_stored_context_never_fails_its_manifest() {
        #[derive(Deserialize)]
        struct M {
            #[serde(default, deserialize_with = "lenient")]
            trace: Option<TraceContext>,
        }
        let read = |v: serde_json::Value| serde_json::from_value::<M>(v).unwrap().trace;
        assert_eq!(read(serde_json::json!({})), None);
        assert_eq!(
            read(serde_json::json!({"trace": {"traceparent": GOOD, "tracestate": "a=b"}})),
            Some(TraceContext {
                traceparent: GOOD.into(),
                tracestate: Some("a=b".into())
            })
        );
        assert_eq!(
            read(serde_json::json!({"trace": {"traceparent": "x"}})),
            None
        );
        assert_eq!(read(serde_json::json!({"trace": 7})), None);
    }
}
