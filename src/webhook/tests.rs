//! Signing (Standard Webhooks' official vectors), secrets, targets and the
//! retry schedule. End-to-end delivery is in `e2e.rs`.

use std::str::FromStr as _;

use reqwest::dns::{Name, Resolve as _};
use serde::Deserialize;

use super::*;

// ------------------------------------------------------------------ vectors

/// Known-answer vectors from the official libraries (see `source` in the file).
const VECTORS: &str = include_str!("../../testdata/standard-webhooks/vectors.json");

#[derive(Deserialize)]
struct Vectors {
    sign: Vec<SignVector>,
    reject: Vec<RejectVector>,
    decoy_signatures: Vec<String>,
}

#[derive(Deserialize)]
struct SignVector {
    name: String,
    secret: String,
    msg_id: String,
    timestamp: u64,
    #[serde(default)]
    payload: Option<String>,
    #[serde(default)]
    payload_hex: Option<String>,
    signature: String,
}

impl SignVector {
    fn body(&self) -> Vec<u8> {
        match (&self.payload, &self.payload_hex) {
            (Some(text), None) => text.as_bytes().to_vec(),
            (None, Some(h)) => hex::decode(h).expect("hex payload"),
            _ => panic!("{}: exactly one of payload, payload_hex", self.name),
        }
    }
}

#[derive(Deserialize)]
struct RejectVector {
    name: String,
    secret: String,
    msg_id: String,
    payload: String,
    signature: String,
}

fn vectors() -> Vectors {
    serde_json::from_str(VECTORS).expect("vectors.json parses")
}

/// The bytes of a `whsec_…` secret.
pub(crate) fn secret_bytes(whsec: &str) -> Vec<u8> {
    STANDARD
        .decode(whsec.strip_prefix("whsec_").expect("whsec_ prefix"))
        .expect("base64 secret")
}

/// A receiver's check, as Standard Webhooks specifies it: the timestamp
/// within 5 minutes of `now`, and any `v1` entry of the space-separated
/// signature list matching, compared in constant time (entries that don't
/// parse are skipped).
pub(crate) fn verify(
    whsec: &str,
    msg_id: &str,
    timestamp: &str,
    signatures: &str,
    body: &[u8],
    now: u64,
) -> bool {
    let Ok(ts) = timestamp.parse::<u64>() else {
        return false;
    };
    if ts.abs_diff(now) > 5 * 60 {
        return false;
    }
    let expected = sign(&secret_bytes(whsec), msg_id, ts, body);
    let expected = STANDARD
        .decode(&expected["v1,".len()..])
        .expect("own signature");
    let mut ok = false;
    for candidate in signatures.split(' ').filter_map(|s| s.strip_prefix("v1,")) {
        if let Ok(sig) = STANDARD.decode(candidate) {
            ok |= aws_lc_rs::constant_time::verify_slices_are_equal(&sig, &expected).is_ok();
        }
    }
    ok
}

#[test]
fn signs_the_official_vectors() {
    let v = vectors();
    assert!(v.sign.len() >= 3);
    for vector in &v.sign {
        let got = sign(
            &secret_bytes(&vector.secret),
            &vector.msg_id,
            vector.timestamp,
            &vector.body(),
        );
        assert_eq!(got, vector.signature, "{}", vector.name);
        // And a receiver accepts it.
        let ts = vector.timestamp.to_string();
        assert!(verify(
            &vector.secret,
            &vector.msg_id,
            &ts,
            &got,
            &vector.body(),
            vector.timestamp
        ));
    }
}

#[test]
fn the_official_bad_signatures_do_not_verify() {
    let v = vectors();
    let now = crate::job::now();
    for vector in &v.reject {
        let ts = now.to_string();
        let body = vector.payload.as_bytes();
        assert!(
            !verify(
                &vector.secret,
                &vector.msg_id,
                &ts,
                &vector.signature,
                body,
                now
            ),
            "{}",
            vector.name
        );
        // The real signature for that message does.
        let good = sign(&secret_bytes(&vector.secret), &vector.msg_id, now, body);
        assert!(
            verify(&vector.secret, &vector.msg_id, &ts, &good, body, now),
            "{}",
            vector.name
        );
    }
}

#[test]
fn verification_skips_decoys_and_checks_the_timestamp() {
    let v = vectors();
    let s = &v.sign[0];
    let ts = s.timestamp.to_string();
    let decoys = v.decoy_signatures.join(" ");
    let with_real = format!("{decoys} {}", s.signature);
    assert!(verify(
        &s.secret,
        &s.msg_id,
        &ts,
        &with_real,
        &s.body(),
        s.timestamp
    ));
    assert!(!verify(
        &s.secret,
        &s.msg_id,
        &ts,
        &decoys,
        &s.body(),
        s.timestamp
    ));
    // Outside the 5-minute tolerance, either way.
    assert!(!verify(
        &s.secret,
        &s.msg_id,
        &ts,
        &s.signature,
        &s.body(),
        s.timestamp + 301
    ));
    assert!(!verify(
        &s.secret,
        &s.msg_id,
        &ts,
        &s.signature,
        &s.body(),
        s.timestamp - 301
    ));
    // Another id, timestamp or body breaks it.
    assert!(!verify(
        &s.secret,
        "msg_other",
        &ts,
        &s.signature,
        &s.body(),
        s.timestamp
    ));
    let later = (s.timestamp + 1).to_string();
    assert!(!verify(
        &s.secret,
        &s.msg_id,
        &later,
        &s.signature,
        &s.body(),
        s.timestamp
    ));
    assert!(!verify(
        &s.secret,
        &s.msg_id,
        &ts,
        &s.signature,
        b"{}",
        s.timestamp
    ));
}

// ------------------------------------------------------------------ secrets

const JOB_A: &str = "default.0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a11";
const JOB_B: &str = "default.0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a12";

#[test]
fn job_secrets_are_hkdf_sha256_of_the_server_key() {
    // Expected values computed independently (RFC 5869 by hand with Python's
    // hmac module): salt "jobcell webhook v1", IKM the key, info the job id.
    let key = ServerKey::new(crate::testutil::SERVER_KEY);
    assert_eq!(
        key.job_secret(JOB_A).encoded(),
        "whsec_SOSl5BoXQTAuIwavhDZE0EUFU05tOgrhp8XiIRPX+bk="
    );
    assert_eq!(
        key.job_secret(JOB_B).encoded(),
        "whsec_KFhPND0b6f6ELLDlV6FC3EvGbHVv8pQLpWlbEnRfYKg="
    );
    // Deterministic (deliveries re-derive it), 32 bytes, and per key.
    assert_eq!(
        key.job_secret(JOB_A).encoded(),
        key.job_secret(JOB_A).encoded()
    );
    assert_eq!(secret_bytes(&key.job_secret(JOB_A).encoded()).len(), 32);
    let other = ServerKey::new(b"another-server-key-0123456789abcdef0123456789");
    assert_ne!(
        other.job_secret(JOB_A).encoded(),
        key.job_secret(JOB_A).encoded()
    );
}

#[test]
fn a_job_secret_signs_like_its_whsec_string() {
    let secret = ServerKey::new(crate::testutil::SERVER_KEY).job_secret(JOB_A);
    let body = br#"{"type":"job.succeeded"}"#;
    assert_eq!(
        secret.sign("msg_x", 1_700_000_000, body),
        sign(
            &secret_bytes(&secret.encoded()),
            "msg_x",
            1_700_000_000,
            body
        )
    );
}

#[test]
fn delivery_ids_are_stable_and_free_of_dots() {
    let id = delivery_id(JOB_A, JobState::Succeeded);
    assert_eq!(
        id,
        "msg_default_0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a11_succeeded"
    );
    assert_eq!(id, delivery_id(JOB_A, JobState::Succeeded));
    assert_ne!(id, delivery_id(JOB_A, JobState::Failed));
    assert_ne!(id, delivery_id(JOB_B, JobState::Succeeded));
    assert!(!id.contains('.'));
}

#[test]
fn wipe_zeroes() {
    let mut b = *b"secret bytes";
    wipe(&mut b);
    assert_eq!(b, [0; 12]);
}

// ------------------------------------------------------------------ payload

#[test]
fn timestamps_are_rfc3339() {
    assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
    assert_eq!(rfc3339(951_782_400), "2000-02-29T00:00:00Z");
    assert_eq!(rfc3339(1_614_265_330), "2021-02-25T15:02:10Z");
}

pub(crate) fn manifest(callback: Option<Callback>) -> Manifest {
    Manifest {
        id: JOB_A.into(),
        tenant: "tenant-a".into(),
        state: JobState::Queued,
        params: serde_json::json!({}),
        inputs: vec![],
        outputs: vec![],
        delivered: vec![],
        idempotency_key: None,
        attempts: 0,
        created_at: 1_765_500_000,
        started_at: None,
        finished_at: None,
        expires_at: None,
        error: None,
        failure: None,
        files: vec![],
        has_log: false,
        callback,
        aborts: vec![],
        timeout_secs: None,
        labels: Default::default(),
        trace: None,
    }
}

fn callback(events: &[JobState]) -> Callback {
    Callback {
        url: "https://hooks.example.com/x".into(),
        events: events.to_vec(),
        deliveries: vec![],
        stopped: false,
        key_id: None,
    }
}

#[test]
fn the_payload_is_a_thin_envelope() {
    let mut m = manifest(Some(callback(&[JobState::Running, JobState::Failed])));
    note(&mut m, JobState::Running, 1_765_500_010);
    m.error = Some("job exited with exit status: 3".into());
    note(&mut m, JobState::Failed, 1_765_500_020);
    let deliveries = m.callback.clone().unwrap().deliveries;
    let body: serde_json::Value = serde_json::from_slice(&payload(&m, &deliveries[0])).unwrap();
    assert_eq!(
        body,
        serde_json::json!({
            "type": "job.running",
            "timestamp": "2025-12-12T00:40:10Z",
            "data": {"id": JOB_A, "state": "running", "error": null, "created_at": 1_765_500_000u64, "updated_at": 1_765_500_010u64},
        })
    );
    let failed: serde_json::Value = serde_json::from_slice(&payload(&m, &deliveries[1])).unwrap();
    assert_eq!(failed["type"], "job.failed");
    assert_eq!(failed["data"]["error"], "job exited with exit status: 3");
    // The same bytes every attempt.
    assert_eq!(payload(&m, &deliveries[1]), payload(&m, &deliveries[1]));
    // No URL anywhere.
    assert!(
        !String::from_utf8(payload(&m, &deliveries[1]))
            .unwrap()
            .contains("hooks.example.com")
    );
}

/// A failed job's body carries its failure's `by`, `code` and `retryable`
/// (`null` included), never its message or details, and the same bytes on
/// every attempt. Other states' bodies, and a failed job's without a
/// failure, are as they were: no `failure` key.
#[test]
fn a_failed_job_s_payload_carries_only_by_code_and_retryable() {
    let mut m = manifest(Some(callback(&[JobState::Running, JobState::Failed])));
    note(&mut m, JobState::Running, 1_765_500_010);
    m.error = Some("line 3: bad header (job exited with exit status: 2)".into());
    note(&mut m, JobState::Failed, 1_765_500_020);
    let deliveries = m.callback.clone().unwrap().deliveries;
    let without = payload(&m, &deliveries[1]);
    assert!(!String::from_utf8(without).unwrap().contains("failure"));

    m.failure = Some(
        crate::failure::from_job(
            br#"{"code": "input.invalid", "retryable": false, "message": "jcwh-message",
                 "details": {"secret-ish": "jcwh-details"}}"#,
        )
        .unwrap(),
    );
    let body = payload(&m, &deliveries[1]);
    assert_eq!(
        std::str::from_utf8(&body).unwrap(),
        format!(
            r#"{{"type":"job.failed","timestamp":"2025-12-12T00:40:20Z","data":{{"id":"{JOB_A}","state":"failed","error":"line 3: bad header (job exited with exit status: 2)","failure":{{"by":"job","code":"input.invalid","retryable":false}},"created_at":1765500000,"updated_at":1765500020}}}}"#
        )
    );
    assert_eq!(
        payload(&m, &deliveries[1]),
        body,
        "the same bytes every attempt"
    );
    let running = payload(&m, &deliveries[0]);
    assert!(!String::from_utf8(running).unwrap().contains("failure"));

    m.failure = Some(crate::failure::Code::Timeout.because("timed out").failure());
    let body: serde_json::Value = serde_json::from_slice(&payload(&m, &deliveries[1])).unwrap();
    assert_eq!(
        body["data"]["failure"],
        serde_json::json!({"by": "jobcell", "code": "jobcell.timeout", "retryable": null})
    );
}

#[test]
fn each_listed_state_is_noted_once_in_order() {
    let mut m = manifest(Some(callback(&[
        JobState::Queued,
        JobState::Running,
        JobState::Succeeded,
    ])));
    note(&mut m, JobState::Queued, 1);
    note(&mut m, JobState::Running, 2);
    note(&mut m, JobState::Uploading, 3); // not listed
    note(&mut m, JobState::Queued, 4); // re-queued after a restart: already noted
    note(&mut m, JobState::Running, 5);
    note(&mut m, JobState::Succeeded, 6);
    let events: Vec<_> = m
        .callback
        .as_ref()
        .unwrap()
        .deliveries
        .iter()
        .map(|d| (d.event, d.at))
        .collect();
    assert_eq!(
        events,
        [
            (JobState::Queued, 1),
            (JobState::Running, 2),
            (JobState::Succeeded, 6)
        ]
    );
    assert_eq!(
        next_pending(&m).map(|(i, d)| (i, d.event)),
        Some((0, JobState::Queued))
    );
    // Without a callback nothing happens.
    let mut plain = manifest(None);
    note(&mut plain, JobState::Succeeded, 1);
    assert!(plain.callback.is_none() && next_pending(&plain).is_none());
}

// ----------------------------------------------------------------- schedule

#[test]
fn retry_delays_double_with_jitter_up_to_a_cap() {
    for failures in 1..=40u32 {
        let exp = (10u64 << (failures - 1).min(32)).min(7200);
        let (lo, hi) = (
            retry_delay(failures, 0.0, None),
            retry_delay(failures, 0.999_999, None),
        );
        assert_eq!(lo, exp / 2, "failure {failures}");
        assert!(
            hi <= exp && hi + 1 >= exp,
            "failure {failures}: {hi} vs {exp}"
        );
    }
    assert_eq!(retry_delay(1, 0.0, None), 5);
    assert_eq!(retry_delay(2, 0.0, None), 10);
    assert_eq!(retry_delay(4, 0.0, None), 40);
    // Retry-After lengthens a delay, never past the cap.
    assert_eq!(retry_delay(1, 0.0, Some(120)), 120);
    assert_eq!(retry_delay(1, 0.0, Some(u64::MAX)), 7200);
    assert_eq!(retry_delay(10, 0.0, Some(1)), retry_delay(10, 0.0, None));
    // Jitter spreads the values.
    let spread: std::collections::HashSet<u64> =
        (0..64).map(|_| retry_delay(8, jitter(), None)).collect();
    assert!(spread.len() > 8, "{spread:?}");
    assert!((0..1000).map(|_| jitter()).all(|j| (0.0..1.0).contains(&j)));
}

fn pending(at: u64) -> Callback {
    let mut cb = callback(&[JobState::Queued, JobState::Running, JobState::Succeeded]);
    for (i, e) in [JobState::Queued, JobState::Running, JobState::Succeeded]
        .into_iter()
        .enumerate()
    {
        cb.deliveries.push(Delivery {
            event: e,
            status: DeliveryStatus::Pending,
            at: at + i as u64,
            attempts: 0,
            next_attempt_at: Some(at),
            last_error: None,
        });
    }
    cb
}

fn failure(status: &str) -> Answer {
    Answer::Failed {
        error: format!("HTTP {status}"),
        retry_after: None,
    }
}

#[test]
fn a_delivery_gives_up_after_max_attempts() {
    let limits = Limits {
        max_attempts: 3,
        max_age: 1_000_000,
    };
    let mut cb = pending(1000);
    record(
        &mut cb,
        0,
        &failure("500 Internal Server Error"),
        1000,
        limits,
        0.0,
    );
    assert_eq!(
        (cb.deliveries[0].status, cb.deliveries[0].attempts),
        (DeliveryStatus::Pending, 1)
    );
    assert_eq!(cb.deliveries[0].next_attempt_at, Some(1005));
    record(
        &mut cb,
        0,
        &failure("500 Internal Server Error"),
        1005,
        limits,
        0.0,
    );
    assert_eq!(cb.deliveries[0].next_attempt_at, Some(1015));
    record(&mut cb, 0, &failure("502 Bad Gateway"), 1015, limits, 0.0);
    let d = &cb.deliveries[0];
    assert_eq!(
        (d.status, d.attempts, d.next_attempt_at),
        (DeliveryStatus::Failed, 3, None)
    );
    assert_eq!(
        d.last_error.as_deref(),
        Some("HTTP 502 Bad Gateway (gave up after 3 attempts)")
    );
    // The next one is untouched.
    assert_eq!(cb.deliveries[1].status, DeliveryStatus::Pending);
}

#[test]
fn a_delivery_gives_up_after_max_age() {
    let limits = Limits {
        max_attempts: 100,
        max_age: 60,
    };
    let mut cb = pending(1000);
    let mut now = 1000;
    while cb.deliveries[0].status == DeliveryStatus::Pending {
        record(
            &mut cb,
            0,
            &failure("503 Service Unavailable"),
            now,
            limits,
            0.999,
        );
        if let Some(next) = cb.deliveries[0].next_attempt_at {
            assert!(next <= 1000 + 60);
            now = next;
        }
    }
    let d = &cb.deliveries[0];
    assert!(d.attempts < 10, "{}", d.attempts);
    assert!(
        d.last_error
            .as_deref()
            .unwrap()
            .ends_with("(gave up: CALLBACK_MAX_AGE_SECS reached)")
    );
}

#[test]
fn delivered_and_refused_end_a_delivery() {
    let limits = Limits {
        max_attempts: 3,
        max_age: 1000,
    };
    let mut cb = pending(1000);
    record(
        &mut cb,
        0,
        &failure("500 Internal Server Error"),
        1000,
        limits,
        0.5,
    );
    record(&mut cb, 0, &Answer::Delivered, 1010, limits, 0.5);
    let d = &cb.deliveries[0];
    assert_eq!(
        (
            d.status,
            d.attempts,
            d.next_attempt_at,
            d.last_error.as_deref()
        ),
        (DeliveryStatus::Delivered, 2, None, None)
    );
    record(
        &mut cb,
        1,
        &Answer::Refused("refused: callback_url must be https".into()),
        1010,
        limits,
        0.5,
    );
    let d = &cb.deliveries[1];
    // Refused: not sent, so not an attempt.
    assert_eq!((d.status, d.attempts), (DeliveryStatus::Failed, 0));
    assert_eq!(
        next_pending(&manifest(Some(cb.clone()))).map(|(i, _)| i),
        Some(2)
    );
}

#[test]
fn gone_stops_every_later_delivery() {
    let limits = Limits {
        max_attempts: 3,
        max_age: 1000,
    };
    let mut cb = pending(1000);
    record(&mut cb, 0, &Answer::Gone, 1000, limits, 0.5);
    assert!(cb.stopped);
    assert!(
        cb.deliveries
            .iter()
            .all(|d| d.status == DeliveryStatus::Failed && d.next_attempt_at.is_none())
    );
    assert_eq!(cb.deliveries[0].attempts, 1);
    assert_eq!(cb.deliveries[1].attempts, 0);
    let mut m = manifest(Some(cb));
    m.callback.as_mut().unwrap().events.push(JobState::Failed);
    note(&mut m, JobState::Failed, 2000);
    assert_eq!(
        m.callback.unwrap().deliveries.len(),
        3,
        "nothing is queued after a 410"
    );
}

// ------------------------------------------------------------------ targets

/// URLs carry tokens in the path and query, to show errors never quote them.
const TOKEN: &str = "s3cr3t-t0ken";

fn refused(t: &Targets, url: &str) -> String {
    let e = t
        .check_url(url)
        .err()
        .unwrap_or_else(|| panic!("{url} should be refused"));
    assert!(
        !e.contains(TOKEN) && !e.contains("example") && !e.contains("://"),
        "{e}"
    );
    e
}

#[test]
fn callbacks_go_over_https_to_public_addresses_only() {
    let t = Targets::parse("", false).unwrap();
    for ok in [
        format!("https://hooks.example.com/{TOKEN}?k={TOKEN}"),
        "https://8.8.8.8/hook".into(),
        "https://[2606:4700:4700::1111]:8443/hook".into(),
        // IPv6 forms carrying a public IPv4 address (NAT64, 6to4).
        "https://[64:ff9b::808:808]/hook".into(),
        "https://[2002:808:808::1]/hook".into(),
    ] {
        assert!(t.check_url(&ok).is_ok(), "{ok}");
    }
    // Plain http, without an allowlist.
    assert!(refused(&t, &format!("http://hooks.example.com/{TOKEN}")).contains("https"));
    // Credentials in the URL.
    for url in [
        format!("https://user:{TOKEN}@hooks.example.com/x"),
        format!("https://{TOKEN}@hooks.example.com/x"),
    ] {
        assert!(refused(&t, &url).contains("credentials"));
    }
    // Loopback, private, link-local, metadata and other non-public addresses,
    // in every spelling the URL parser accepts.
    for host in [
        "127.0.0.1",
        "127.1",
        "2130706433",
        "0x7f000001",
        "0x7f.0.0.1",
        "[::1]",
        "[::ffff:127.0.0.1]",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "[fd00::1]",
        "[::ffff:10.0.0.1]",
        "169.254.169.254",
        "[fe80::1]",
        // IPv6 forms carrying a non-public IPv4 address, and special ranges.
        "[::127.0.0.1]",
        "[::a9fe:a9fe]",
        "[64:ff9b::a9fe:a9fe]",
        "[64:ff9b::7f00:1]",
        "[64:ff9b:1::808:808]",
        "[2002:7f00:1::1]",
        "[2002:a00:1::1]",
        "[2001:0:4136:e378:8000:63bf:3fff:fdd2]",
        "[fec0::1]",
        "[100::1]",
        "[fd00:ec2::254]",
        "100.100.100.200",
        "100.64.0.1",
        "0.0.0.0",
        "[::]",
        "224.0.0.1",
        "255.255.255.255",
        "198.18.0.1",
        "240.0.0.1",
    ] {
        let e = refused(&t, &format!("https://{host}/{TOKEN}?k={TOKEN}"));
        assert!(e.contains("non-public"), "{host}: {e}");
    }
    for url in [
        "ftp://hooks.example.com/",
        "file:///etc/passwd",
        "hooks.example.com/x",
        "https://",
        "javascript:alert(1)",
    ] {
        refused(&t, url);
    }
    let long = format!("https://hooks.example.com/{}", "a".repeat(MAX_URL_BYTES));
    assert!(refused(&t, &long).contains("longer"));
}

#[test]
fn the_allowlist_opens_internal_receivers() {
    let t = Targets::parse("10.0.0.0/8, fd00::/8 127.0.0.1,hooks.internal", false).unwrap();
    for ok in [
        "https://10.1.2.3/x",
        "https://[fd00::5]/x",
        "https://127.0.0.1:8443/x",
        "https://hooks.internal/x",
        "https://HOOKS.internal./x",
    ] {
        assert!(t.check_url(ok).is_ok(), "{ok}");
    }
    for no in [
        "https://192.168.1.1/x",
        "https://169.254.169.254/x",
        "https://127.0.0.2/x",
        "https://0.0.0.0/x",
    ] {
        refused(&t, no);
    }
    // http needs CALLBACK_ALLOW_HTTP as well, and goes only to listed targets.
    assert!(refused(&t, "http://10.1.2.3/x").contains("CALLBACK_ALLOW_HTTP"));
    let h = Targets::parse("10.0.0.0/8, hooks.internal", true).unwrap();
    assert!(h.check_url("http://10.1.2.3/x").is_ok());
    assert!(h.check_url("http://hooks.internal:8080/x").is_ok());
    assert!(refused(&h, "http://hooks.example.com/x").contains("https"));
    assert!(refused(&h, "http://8.8.8.8/x").contains("https"));

    // Resolved addresses: a listed name may resolve anywhere but 0.0.0.0,
    // multicast or broadcast; other names only to public or listed ones.
    let private: IpAddr = "192.168.1.1".parse().unwrap();
    assert!(t.addr_allowed(true, private) && !t.addr_allowed(false, private));
    assert!(t.addr_allowed(false, "10.9.9.9".parse().unwrap()));
    assert!(t.addr_allowed(false, "::ffff:10.9.9.9".parse().unwrap()));
    assert!(t.addr_allowed(false, "8.8.8.8".parse().unwrap()));
    for never in ["0.0.0.0", "::", "224.0.0.1", "ff02::1", "255.255.255.255"] {
        assert!(!t.addr_allowed(true, never.parse().unwrap()), "{never}");
    }
    // IPv4-mapped networks are their IPv4 network.
    let mapped = Targets::parse("::ffff:10.0.0.0/104", false).unwrap();
    assert!(mapped.check_url("https://10.200.0.1/x").is_ok());
    assert!(mapped.check_url("https://11.0.0.1/x").is_ok()); // public anyway
    assert!(mapped.check_url("https://192.168.0.1/x").is_err());
}

#[test]
fn bad_allowlist_entries_are_errors() {
    for bad in [
        "10.0.0.0/33",
        "::/129",
        "10.0.0.0/x",
        "*.example.com",
        "host:8080",
        "a..b",
        "-/8",
        "::ffff:10.0.0.0/64",
    ] {
        assert!(Targets::parse(bad, false).is_err(), "{bad}");
    }
    assert!(Targets::parse("", false).is_ok());
    assert!(Targets::parse(" , ", false).is_ok());
}

// ----------------------------------------------------------------- resolver

#[tokio::test]
async fn names_that_resolve_inward_are_refused() {
    // `localhost` resolves (from /etc/hosts, no network) to loopback only.
    let guarded = |allow: &str| {
        GuardedResolver::new(AddrPolicy::Callbacks(Targets::parse(allow, false).unwrap()))
    };
    let e = guarded("")
        .resolve(Name::from_str("localhost").unwrap())
        .await
        .err()
        .expect("refused");
    assert!(
        e.to_string().contains("refused addresses") && !e.to_string().contains("localhost"),
        "{e}"
    );
    // A name in the allowlist opens private networks, never loopback: that
    // takes a listed network (L3).
    let by_name = guarded("localhost")
        .resolve(Name::from_str("localhost").unwrap())
        .await
        .err()
        .expect("loopback through a listed name is refused");
    assert!(
        by_name.to_string().contains("refused addresses"),
        "{by_name}"
    );
    let by_net: Vec<_> = guarded("127.0.0.0/8, ::1")
        .resolve(Name::from_str("localhost").unwrap())
        .await
        .unwrap()
        .collect();
    assert!(!by_net.is_empty());
    // Input fetching keeps its own policy.
    let inputs = GuardedResolver::new(AddrPolicy::Inputs {
        allow_private: false,
    });
    assert!(
        inputs
            .resolve(Name::from_str("localhost").unwrap())
            .await
            .is_err()
    );
    let open = GuardedResolver::new(AddrPolicy::Inputs {
        allow_private: true,
    });
    assert!(
        open.resolve(Name::from_str("localhost").unwrap())
            .await
            .is_ok()
    );
}

#[test]
fn the_readme_example_verifies() {
    // README.md, "Webhooks": the worked example a receiver can check against.
    let secret = ServerKey::new(crate::testutil::SERVER_KEY).job_secret(JOB_A);
    assert_eq!(
        secret.encoded(),
        "whsec_SOSl5BoXQTAuIwavhDZE0EUFU05tOgrhp8XiIRPX+bk="
    );
    let mut m = manifest(Some(callback(&[JobState::Succeeded])));
    m.created_at = 1_797_046_800;
    note(&mut m, JobState::Succeeded, 1_797_046_900);
    let d = &m.callback.as_ref().unwrap().deliveries[0];
    let body = payload(&m, d);
    let readme = include_str!("../../README.md");
    assert!(
        readme.contains(std::str::from_utf8(&body).unwrap()),
        "the README shows the body as sent"
    );
    let id = delivery_id(&m.id, d.event);
    assert!(readme.contains(&format!("webhook-id: {id}\n")));
    let signature = secret.sign(&id, 1_797_046_900, &body);
    assert_eq!(signature, "v1,ZYYR1niOt83WJp6s+YWFu50XiImg+5wzQKTzKvm7Xz0=");
    assert!(readme.contains(&format!("webhook-signature: {signature}\n")));
}

#[test]
fn the_job_id_can_be_read_back_from_the_delivery_id() {
    // README.md: `msg_` + the job id with its `.` turned into `_` + `_` + the state.
    for job in [JOB_A, "eu_west-2.0193f2a4-7c1e-7b3a-9e55-2f0d4c8b6a11"] {
        for state in [JobState::Queued, JobState::Uploading, JobState::Cancelled] {
            let id = delivery_id(job, state);
            let rest = id.strip_prefix("msg_").unwrap();
            let (rest, s) = rest.rsplit_once('_').unwrap();
            let (instance, uuid) = rest.rsplit_once('_').unwrap();
            assert_eq!(
                (format!("{instance}.{uuid}"), s),
                (job.to_string(), state.as_str())
            );
        }
    }
}

/// M2 and I2 (review tests R6 and R8), for callbacks: the one address check
/// input fetching uses refuses the IETF protocol block (192.0.0.192 is a
/// cloud metadata address) and SIIT's IPv4-translated loopback.
#[test]
fn callbacks_share_the_strict_address_check() {
    let t = Targets::default();
    for ip in [
        "192.0.0.192",
        "192.88.99.1",
        "::ffff:0:7f00:1",
        "3fff::1",
        "100:0:0:1::1",
    ] {
        let ip: IpAddr = ip.parse().unwrap();
        assert!(!t.addr_allowed(false, ip), "{ip}");
        assert!(!fetch::is_public(ip), "{ip}");
    }
    assert!(t.addr_allowed(false, "::ffff:0:808:808".parse().unwrap()));
}

/// L3 (review test R9): a host name in `CALLBACK_ALLOW` reaches the private
/// networks it resolves to, but not loopback, link-local or a cloud metadata
/// address; those need a listed network (an address or CIDR).
#[test]
fn a_listed_name_reaches_private_networks_only() {
    let t = Targets::parse("hooks.internal", false).unwrap();
    for ip in [
        "10.1.2.3",
        "172.16.0.9",
        "192.168.1.1",
        "100.64.0.1",
        "fd12:3456::1",
        "::ffff:10.0.0.1",
        "8.8.8.8",
    ] {
        assert!(t.addr_allowed(true, ip.parse().unwrap()), "{ip}");
    }
    for ip in [
        "169.254.169.254",
        "127.0.0.1",
        "::1",
        "fe80::1",
        "fd00:ec2::254",
        "fd20:ce::254",
        "100.100.100.200",
        "192.0.0.192",
        "::ffff:127.0.0.1",
    ] {
        assert!(!t.addr_allowed(true, ip.parse().unwrap()), "{ip}");
    }
    // Listed by address, they are reachable (a receiver on the same host).
    let by_net = Targets::parse("127.0.0.1/32, 169.254.0.0/16, hooks.internal", false).unwrap();
    for ip in ["127.0.0.1", "169.254.169.254"] {
        assert!(by_net.addr_allowed(true, ip.parse().unwrap()), "{ip}");
        assert!(by_net.addr_allowed(false, ip.parse().unwrap()), "{ip}");
    }
}

/// Open question 2 and I3: key ids are stable, public and distinct, and
/// during a rotation a delivery is signed with the job's own key first,
/// then the other one. A job submitted before key ids counts as the current
/// key's; one whose key is gone gets no secret.
#[test]
fn key_ids_and_rotation_signatures() {
    let a = ServerKey::new(crate::testutil::SERVER_KEY);
    let b = ServerKey::new(b"another-server-key-0123456789abcdef0123456789");
    assert_eq!(a.id(), ServerKey::new(crate::testutil::SERVER_KEY).id());
    assert_ne!(a.id(), b.id());
    assert!(a.id().len() == 16 && a.id().bytes().all(|c| c.is_ascii_hexdigit()));
    let mut wh = crate::testutil::webhooks("", false);
    wh.key = b.clone();
    wh.previous = Some(a.clone());
    let own = wh.signing_secrets(Some(a.id()), JOB_A).unwrap();
    let both: Vec<String> = own.iter().map(JobSecret::encoded).collect();
    assert_eq!(
        both,
        [a.job_secret(JOB_A).encoded(), b.job_secret(JOB_A).encoded()]
    );
    let legacy = wh.signing_secrets(None, JOB_A).unwrap();
    assert_eq!(legacy[0].encoded(), b.job_secret(JOB_A).encoded());
    assert!(
        wh.signing_secrets(Some("0000000000000000"), JOB_A)
            .is_none()
    );
    assert!(wh.key_for(Some("0000000000000000")).is_none());
    // Without a previous key, one signature.
    wh.previous = None;
    assert_eq!(wh.signing_secrets(Some(b.id()), JOB_A).unwrap().len(), 1);
}

/// I1 (open question 5): TLS errors become fixed texts. rustls's own message
/// for a certificate that doesn't match names the host and every name the
/// certificate is valid for; the delivery's error carries neither, however
/// deep in the error chain (and inside an `io::Error`) rustls's error sits.
#[test]
fn tls_errors_name_nothing() {
    use rustls::CertificateError as C;
    use rustls::pki_types::ServerName;
    #[derive(Debug)]
    struct Outer(std::io::Error);
    impl std::fmt::Display for Outer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("error sending request")
        }
    }
    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }
    let wrapped = |e: rustls::Error| Outer(std::io::Error::new(std::io::ErrorKind::InvalidData, e));
    let named = rustls::Error::InvalidCertificate(C::NotValidForNameContext {
        expected: ServerName::try_from("hooks.example.com").unwrap(),
        presented: vec!["DNS name \"jcfix-secret.internal\"".into()],
    });
    assert!(
        named.to_string().contains("jcfix-secret.internal"),
        "{named}"
    );
    let why = tls_failure(&wrapped(named)).unwrap();
    assert_eq!(
        why,
        "TLS: the receiver's certificate is not valid for its host name"
    );
    for (e, want) in [
        (
            rustls::Error::InvalidCertificate(C::UnknownIssuer),
            "TLS: the receiver's certificate is not issued by a trusted authority",
        ),
        (
            rustls::Error::InvalidCertificate(C::Expired),
            "TLS: the receiver's certificate has expired",
        ),
        (
            rustls::Error::InvalidCertificate(C::BadEncoding),
            "TLS: the receiver's certificate was rejected",
        ),
        (
            rustls::Error::AlertReceived(rustls::AlertDescription::HandshakeFailure),
            "TLS: the receiver ended the handshake",
        ),
        (
            rustls::Error::HandshakeNotComplete,
            "TLS: the handshake failed",
        ),
    ] {
        assert_eq!(tls_failure(&wrapped(e.clone())), Some(want), "{e}");
        assert_eq!(tls_failure(&e), Some(want), "{e}");
    }
    // As hyper-rustls hands it up: an io::Error inside an io::Error.
    let nested = Outer(std::io::Error::other(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        rustls::Error::InvalidCertificate(C::UnknownIssuer),
    )));
    assert_eq!(
        tls_failure(&nested),
        Some("TLS: the receiver's certificate is not issued by a trusted authority")
    );
    let plain = Outer(std::io::Error::from(std::io::ErrorKind::ConnectionRefused));
    assert_eq!(tls_failure(&plain), None);
}
