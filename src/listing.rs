//! `GET /jobs`: which of the caller's jobs, and how many at a time.
//!
//! Jobs are listed newest first, by id: an id is a UUIDv7, whose first 48
//! bits are its creation time in milliseconds, so the ids' order is the
//! order the jobs were created in, and no two jobs tie. A page ends at a
//! job; its cursor is that job's place in the order (the id's 16 bytes,
//! base64url-encoded behind a version byte: opaque to callers, and nothing
//! the page doesn't show). The next page is the jobs after that place, so
//! a job created meanwhile (newer than every job listed) is never listed
//! on a later page, and one that expires or is deleted meanwhile only
//! leaves its page shorter: every job that is there throughout is listed
//! once, in order.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::failure::Refusal;
use crate::job::{JobState, JobView};

/// The most jobs one page may hold.
pub const MAX_LIMIT: usize = 1000;
/// The cursor's version byte.
const CURSOR_V1: u8 = 1;
/// How much later than its id's time a job's `created_at` may be: none
/// for jobs created since `created_at` comes from the id, a moment for
/// older ones (it was read from the clock just after the id was made).
/// Only used to skip jobs too old for `created_after` without reading
/// them; each job read is held to its `created_at` exactly.
const CREATED_SLACK: u64 = 60;

/// What `GET /jobs` was asked for.
#[derive(Debug, Default, PartialEq)]
pub struct Query {
    /// Only jobs in one of these states (`None`: any).
    pub states: Option<Vec<JobState>>,
    /// Only jobs created after this (unix seconds, exclusive).
    pub created_after: Option<u64>,
    /// Only jobs created before this (unix seconds, exclusive).
    pub created_before: Option<u64>,
    /// Only jobs with every one of these labels.
    pub labels: Vec<(String, String)>,
    /// A page of at most this many (`None`: every job, in one list).
    pub limit: Option<usize>,
    /// The page after this place.
    pub cursor: Option<uuid::Uuid>,
}

/// A query parameter refused: why, and its refusal.
pub type Refused = (Refusal, String);

fn invalid(msg: String) -> Refused {
    (Refusal::Query, msg)
}

/// The query string of `GET /jobs`. Parameters it doesn't name are
/// passed over, as before; one it does that isn't valid is refused, and so
/// is one given twice that takes a single value. `state` takes several,
/// comma-separated or repeated; `label` (`key:value`) may be repeated, and
/// all must match.
pub fn parse(query: &str) -> Result<Query, Refused> {
    let mut q = Query::default();
    let mut seen = Vec::new();
    for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let once = |seen: &mut Vec<String>| {
            if seen.contains(&name.to_string()) {
                return Err(invalid(format!("{name} is given more than once")));
            }
            seen.push(name.to_string());
            Ok(())
        };
        match name.as_ref() {
            "state" => {
                let states = q.states.get_or_insert_with(Vec::new);
                for s in value.split(',') {
                    let state = serde_json::from_value(serde_json::Value::String(s.into()))
                        .map_err(|_| {
                            invalid(format!(
                                "state must be queued, running, uploading, succeeded, failed \
                                 or cancelled, got {s:?}"
                            ))
                        })?;
                    states.push(state);
                }
            }
            "created_after" | "created_before" => {
                once(&mut seen)?;
                let t = value
                    .parse::<u64>()
                    .map_err(|_| invalid(format!("{name} must be unix seconds, got {value:?}")))?;
                if name == "created_after" {
                    q.created_after = Some(t);
                } else {
                    q.created_before = Some(t);
                }
            }
            "label" => {
                let (key, val) = value
                    .split_once(':')
                    .filter(|(k, v)| crate::labels::valid_key(k) && crate::labels::valid_value(v))
                    .ok_or_else(|| {
                        invalid(
                            "label must be key:value, a label's key and value (see labels)".into(),
                        )
                    })?;
                q.labels.push((key.into(), val.into()));
            }
            "limit" => {
                once(&mut seen)?;
                q.limit = Some(
                    value
                        .parse::<usize>()
                        .ok()
                        .filter(|n| (1..=MAX_LIMIT).contains(n))
                        .ok_or_else(|| {
                            invalid(format!("limit must be 1 to {MAX_LIMIT}, got {value:?}"))
                        })?,
                );
            }
            "cursor" => {
                once(&mut seen)?;
                q.cursor = Some(decode(&value).ok_or_else(|| {
                    (
                        Refusal::Cursor,
                        "cursor is not a cursor of this server's (pass next_cursor as it is)"
                            .into(),
                    )
                })?);
            }
            _ => {}
        }
    }
    if q.cursor.is_some() && q.limit.is_none() {
        return Err(invalid("cursor needs limit".into()));
    }
    Ok(q)
}

/// The cursor of the place just after the job `uuid`.
pub fn encode(uuid: uuid::Uuid) -> String {
    let mut bytes = [0u8; 17];
    bytes[0] = CURSOR_V1;
    bytes[1..].copy_from_slice(uuid.as_bytes());
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The place a cursor names, if it is one [`encode`] made.
pub fn decode(cursor: &str) -> Option<uuid::Uuid> {
    let bytes = URL_SAFE_NO_PAD.decode(cursor).ok()?;
    let (&version, uuid) = bytes.split_first()?;
    (version == CURSOR_V1)
        .then(|| uuid::Uuid::from_slice(uuid).ok())
        .flatten()
}

/// The UUID of a job id (`{instance}.{uuid}`).
pub fn uuid_of(id: &str) -> Option<uuid::Uuid> {
    uuid::Uuid::parse_str(id.split_once('.')?.1).ok()
}

/// The unix second a UUIDv7 was made in (`None` for another version).
pub fn uuid_secs(uuid: uuid::Uuid) -> Option<u64> {
    uuid.get_timestamp().map(|t| t.to_unix().0)
}

impl Query {
    /// Whether the job `uuid` may be on the page: after the cursor, and not
    /// clearly outside the `created_` bounds by its id's time (`created_at`
    /// is never before the id's second, and at most [`CREATED_SLACK`] after
    /// it). Decides without reading the job.
    pub fn may_list(&self, uuid: uuid::Uuid) -> bool {
        if self.cursor.is_some_and(|c| uuid >= c) {
            return false;
        }
        let Some(secs) = uuid_secs(uuid) else {
            return true;
        };
        if self.created_before.is_some_and(|before| secs >= before) {
            return false;
        }
        if self
            .created_after
            .is_some_and(|after| secs.saturating_add(CREATED_SLACK) <= after)
        {
            return false;
        }
        true
    }

    /// Whether the job matches every filter.
    pub fn matches(&self, v: &JobView) -> bool {
        self.states.as_ref().is_none_or(|s| s.contains(&v.state))
            && self.created_after.is_none_or(|t| v.created_at > t)
            && self.created_before.is_none_or(|t| v.created_at < t)
            && self
                .labels
                .iter()
                .all(|(k, val)| v.labels.get(k) == Some(val))
    }
}

/// What `GET /jobs` answers.
pub enum Listing {
    /// Without `limit`: every job that matches, as before (a JSON array).
    All(Vec<JobView>),
    /// With `limit`: a page.
    Page(crate::job::JobPage),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(s: &str) -> Query {
        parse(s).unwrap()
    }

    #[test]
    fn filters_and_pages_are_read_from_the_query() {
        assert_eq!(q(""), Query::default());
        assert_eq!(
            q("wait=5&other=x"),
            Query::default(),
            "others are passed over"
        );
        assert_eq!(
            q("state=queued,running&state=failed").states,
            Some(vec![JobState::Queued, JobState::Running, JobState::Failed])
        );
        let all = q("created_after=10&created_before=20&label=env:prod&label=k:a%3Ab%20c&limit=5");
        assert_eq!(
            (all.created_after, all.created_before, all.limit),
            (Some(10), Some(20), Some(5))
        );
        assert_eq!(
            all.labels,
            vec![("env".into(), "prod".into()), ("k".into(), "a:b c".into())]
        );
        assert_eq!(
            q("label=empty:").labels,
            vec![("empty".into(), String::new())]
        );
        let id = uuid::Uuid::now_v7();
        assert_eq!(
            q(&format!("limit=1&cursor={}", encode(id))).cursor,
            Some(id)
        );
        assert_eq!(q("limit=1000").limit, Some(1000));
    }

    #[test]
    fn invalid_parameters_are_refused_with_their_code() {
        let err = |s: &str| parse(s).unwrap_err();
        for (s, msg) in [
            (
                "state=done",
                "state must be queued, running, uploading, succeeded, failed or cancelled, got \"done\"",
            ),
            (
                "state=",
                "state must be queued, running, uploading, succeeded, failed or cancelled, got \"\"",
            ),
            (
                "created_after=yesterday",
                "created_after must be unix seconds, got \"yesterday\"",
            ),
            (
                "created_before=-1",
                "created_before must be unix seconds, got \"-1\"",
            ),
            (
                "created_after=1&created_after=2",
                "created_after is given more than once",
            ),
            ("limit=0", "limit must be 1 to 1000, got \"0\""),
            ("limit=1001", "limit must be 1 to 1000, got \"1001\""),
            ("limit=1&limit=2", "limit is given more than once"),
            (
                "label=env",
                "label must be key:value, a label's key and value (see labels)",
            ),
            (
                "label=Env:prod",
                "label must be key:value, a label's key and value (see labels)",
            ),
        ] {
            let (refusal, m) = err(s);
            assert_eq!((refusal, m.as_str()), (Refusal::Query, msg), "{s}");
        }
        let cursor = format!("cursor={}", encode(uuid::Uuid::now_v7()));
        assert_eq!(err(&cursor), (Refusal::Query, "cursor needs limit".into()));
        for bad in ["x", "AQ", "AA", &encode(uuid::Uuid::nil())[..22], "!!!"] {
            let (refusal, msg) = err(&format!("limit=1&cursor={bad}"));
            assert_eq!(refusal, Refusal::Cursor, "{bad}");
            assert_eq!(
                msg,
                "cursor is not a cursor of this server's (pass next_cursor as it is)"
            );
        }
        // Another version byte is not a cursor of this one.
        let mut other = [0u8; 17];
        other[0] = 2;
        let other = URL_SAFE_NO_PAD.encode(other);
        assert_eq!(err(&format!("limit=1&cursor={other}")).0, Refusal::Cursor);
    }

    /// A cursor is opaque: base64url of a version byte and the id's 16
    /// bytes, with no id, instance or tenant in it as text.
    #[test]
    fn a_cursor_names_a_place_and_nothing_else() {
        let id = uuid::Uuid::now_v7();
        let c = encode(id);
        assert_eq!(c.len(), 23);
        assert!(
            c.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "{c}"
        );
        assert!(!c.contains(&id.simple().to_string()[..8]));
        assert_eq!(decode(&c), Some(id));
    }

    /// The cursor's place: only jobs strictly after it (older), so no job
    /// is listed twice and none made meanwhile (newer) shows up later.
    #[test]
    fn a_page_starts_strictly_after_its_cursor() {
        let at = |ms: u64| {
            uuid::Uuid::new_v7(uuid::Timestamp::from_unix(
                uuid::NoContext,
                ms / 1000,
                (ms % 1000) as u32 * 1_000_000,
            ))
        };
        let (older, cursor, newer) = (at(1_000_000), at(1_000_001), at(1_000_002));
        let query = Query {
            cursor: Some(cursor),
            limit: Some(10),
            ..Query::default()
        };
        assert!(query.may_list(older));
        assert!(
            !query.may_list(cursor),
            "the cursor's own job was on the last page"
        );
        assert!(!query.may_list(newer));
    }

    #[test]
    fn created_bounds_skip_by_the_id_and_hold_to_created_at() {
        let at = |secs: u64| {
            uuid::Uuid::new_v7(uuid::Timestamp::from_unix(
                uuid::NoContext,
                secs,
                500_000_000,
            ))
        };
        let before = Query {
            created_before: Some(1000),
            ..Query::default()
        };
        // created_at is never before the id's second: an id of 1000 or later
        // is skipped unread; earlier ones are read and held to created_at.
        assert!(before.may_list(at(999)) && !before.may_list(at(1000)));
        let after = Query {
            created_after: Some(1000),
            ..Query::default()
        };
        // created_at is at most a moment after the id's: skipped unread only
        // well before the bound.
        assert!(after.may_list(at(1001)) && after.may_list(at(990)));
        assert!(!after.may_list(at(1000 - CREATED_SLACK)));
        let view = |created_at, state, labels: &[(&str, &str)]| JobView {
            created_at,
            state,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..crate::job::tests::view()
        };
        assert!(after.matches(&view(1001, JobState::Running, &[])));
        assert!(
            !after.matches(&view(1000, JobState::Running, &[])),
            "exclusive"
        );
        assert!(before.matches(&view(999, JobState::Running, &[])));
        assert!(
            !before.matches(&view(1000, JobState::Running, &[])),
            "exclusive"
        );
        let labelled = q("label=env:prod&label=team:asr&state=failed,succeeded");
        assert!(labelled.matches(&view(
            1,
            JobState::Failed,
            &[("env", "prod"), ("team", "asr"), ("x", "y")]
        )));
        assert!(!labelled.matches(&view(1, JobState::Failed, &[("env", "prod")])));
        assert!(!labelled.matches(&view(
            1,
            JobState::Failed,
            &[("env", "dev"), ("team", "asr")]
        )));
        assert!(!labelled.matches(&view(
            1,
            JobState::Running,
            &[("env", "prod"), ("team", "asr")]
        )));
    }
}
