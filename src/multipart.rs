//! S3 multipart uploads, the parts both kinds share: the part arithmetic,
//! a part's bytes streamed from its range of the file, running the parts a
//! few at a time with retries, and the completion request and its answer.
//! Results and logs go to the server's bucket this way (`s3.rs`, signed
//! requests), and declared outputs to the caller's (`fetch.rs`, URLs the
//! caller presigned).
//!
//! A part is never held in memory: it is read from the file in chunks of
//! [`CHUNK`] bytes (by offset, so parts in flight don't share a file
//! position), once to hash it where the store checks the hash, and again
//! as it is sent.
//!
//! No upload request may stall: one that goes `UPLOAD_IDLE_TIMEOUT_SECS`
//! without a chunk of its body taken to be sent or a chunk of its answer
//! received is given up ([`unless_idle`], [`read_body`]), then retried like
//! a network error, so a store that stops reading or answering can't hold a
//! job's slot. (reqwest's own read timeout runs from the request's start to
//! its answer, whatever the body does, so it would cut a slow large part.)

use std::fmt::Display;
use std::fs::File;
use std::future::Future;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;

pub const MIB: u64 = 1024 * 1024;
/// The smallest part S3 accepts, except the last one.
pub const MIN_PART: u64 = 5 * MIB;
/// The largest part S3 accepts (and the largest single PUT).
pub const MAX_PART: u64 = 5 * 1024 * MIB;
/// The most parts one upload may have.
pub const MAX_PARTS: u64 = 10_000;
/// The largest object S3 stores.
pub const MAX_OBJECT: u64 = 5 * 1024 * 1024 * MIB;
/// How much of a part is read at a time, to hash it or to send it.
const CHUNK: u64 = 256 * 1024;
/// Attempts per request, as for inputs and single-PUT outputs.
pub const ATTEMPTS: u32 = 3;
/// The longest ETag kept (S3's are 34 bytes, quotes included): a store's
/// ETag is held until the completion and goes into it, for every part.
pub const MAX_ETAG: usize = 256;

/// A part's ETag from its answer's header: present, and at most
/// [`MAX_ETAG`] bytes.
pub fn etag(resp: &reqwest::Response) -> Result<String, String> {
    let etag = resp
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty())
        .ok_or("no ETag in the answer")?;
    if etag.len() > MAX_ETAG {
        return Err(format!("an ETag longer than {MAX_ETAG} bytes"));
    }
    Ok(etag.to_string())
}

/// The part size for a `len`-byte upload into the server's bucket: the
/// larger of `min` (`S3_PART_SIZE_MIB`, from 5 MiB to 5 GiB) and what keeps
/// the count within [`MAX_PARTS`], rounded up to a whole MiB. At 5 TiB, the
/// largest object, that is 525 MiB, well within [`MAX_PART`].
pub fn part_size(len: u64, min: u64) -> Result<u64, String> {
    if len > MAX_OBJECT {
        return Err(format!(
            "{len} bytes is more than one object may hold (5 TiB)"
        ));
    }
    Ok(min.max(len.div_ceil(MAX_PARTS)).div_ceil(MIB) * MIB)
}

/// How many parts of `part_size` hold `len` bytes: every part full but the
/// last. An empty file is one empty part (an upload needs at least one).
pub fn part_count(len: u64, part_size: u64) -> u64 {
    len.div_ceil(part_size).max(1)
}

/// Part `n`'s (counted from 1) offset and length.
pub fn part_range(n: u64, part_size: u64, len: u64) -> (u64, u64) {
    let start = (n - 1) * part_size;
    (start, part_size.min(len.saturating_sub(start)))
}

/// The hex SHA-256 of `len` bytes of `file` from `offset`.
pub async fn sha256(file: &Arc<File>, offset: u64, len: u64) -> std::io::Result<String> {
    let file = file.clone();
    tokio::task::spawn_blocking(move || {
        let mut ctx = aws_lc_rs::digest::Context::new(&aws_lc_rs::digest::SHA256);
        let mut buf = vec![0; CHUNK.min(len) as usize];
        let mut done = 0;
        while done < len {
            let n = (len - done).min(CHUNK) as usize;
            file.read_exact_at(&mut buf[..n], offset + done)?;
            ctx.update(&buf[..n]);
            done += n as u64;
        }
        Ok(hex::encode(ctx.finish()))
    })
    .await
    .map_err(std::io::Error::other)?
}

/// When an upload request last moved: a chunk of its body taken to be
/// sent, or (see [`read_body`]) a chunk of its answer received.
#[derive(Clone)]
pub struct Progress(Arc<std::sync::Mutex<tokio::time::Instant>>);

impl Progress {
    pub fn new() -> Self {
        Progress(Arc::new(std::sync::Mutex::new(tokio::time::Instant::now())))
    }

    fn moved(&self) {
        *self.0.lock().unwrap() = tokio::time::Instant::now();
    }

    fn last(&self) -> tokio::time::Instant {
        *self.0.lock().unwrap()
    }
}

/// `request` (a request being sent, until its answer's head arrives), or
/// `None` once `idle` passes without `progress` moving.
pub async fn unless_idle<T>(
    progress: &Progress,
    idle: Duration,
    request: impl Future<Output = T>,
) -> Option<T> {
    let mut request = std::pin::pin!(request);
    loop {
        tokio::select! {
            out = &mut request => return Some(out),
            () = tokio::time::sleep_until(progress.last() + idle) => {
                if progress.last() + idle <= tokio::time::Instant::now() {
                    return None;
                }
            }
        }
    }
}

/// How long any one answer may take to read, whatever its pace: a
/// completion's, which S3 may keep sending whitespace in for minutes while
/// it assembles a large object, or one from the server's own bucket.
pub const ANSWER_DEADLINE: Duration = Duration::from_secs(15 * 60);

/// A response's body, a chunk at a time, each within `idle` of the one
/// before and all of it within `total`: at most `max` bytes (`Ok(None)`
/// past it; the rest is never read).
pub async fn read_body(
    mut resp: reqwest::Response,
    max: usize,
    idle: Duration,
    total: Duration,
) -> Result<Option<Vec<u8>>, String> {
    let deadline = tokio::time::Instant::now() + total;
    let mut body = Vec::new();
    loop {
        let next = deadline.min(tokio::time::Instant::now() + idle);
        let chunk = match tokio::time::timeout_at(next, resp.chunk()).await {
            Err(_) if tokio::time::Instant::now() >= deadline => {
                return Err(format!("the answer took longer than {total:?}"));
            }
            Err(_) => return Err(format!("stalled for {idle:?}")),
            Ok(Err(e)) => return Err(crate::fetch::error_chain(&e.without_url())),
            Ok(Ok(None)) => return Ok(Some(body)),
            Ok(Ok(Some(chunk))) => chunk,
        };
        if body.len() + chunk.len() > max {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
}

/// A request body of `len` bytes of `file` from `offset`, read a chunk at a
/// time as it is sent, each chunk taken moving `progress`. A file that ends
/// early fails the request.
pub fn body(file: &Arc<File>, offset: u64, len: u64, progress: &Progress) -> reqwest::Body {
    let (file, progress) = (file.clone(), progress.clone());
    let chunks = futures_util::stream::try_unfold(0u64, move |done| {
        let (file, progress) = (file.clone(), progress.clone());
        async move {
            progress.moved();
            if done == len {
                return Ok(None);
            }
            let n = (len - done).min(CHUNK);
            let chunk = tokio::task::spawn_blocking(move || {
                let mut buf = vec![0; n as usize];
                file.read_exact_at(&mut buf, offset + done).map(|()| buf)
            })
            .await
            .map_err(std::io::Error::other)??;
            Ok::<_, std::io::Error>(Some((chunk, done + n)))
        }
    });
    reqwest::Body::wrap_stream(chunks)
}

/// Upload parts `1..=count` with `upload(n)`, at most `concurrency` at once,
/// and return their ETags in part order. The first failure stops the rest
/// (the parts still in flight are dropped) and is returned.
pub async fn each_part<F, Fut, E>(
    count: u64,
    concurrency: usize,
    upload: F,
) -> Result<Vec<String>, E>
where
    F: Fn(u64) -> Fut,
    Fut: Future<Output = Result<String, E>>,
{
    let mut etags = vec![String::new(); count as usize];
    let mut parts = futures_util::stream::iter(1..=count)
        .map(|n| {
            let part = upload(n);
            async move { part.await.map(|etag| (n, etag)) }
        })
        .buffer_unordered(concurrency.max(1));
    while let Some(done) = parts.next().await {
        let (n, etag) = done?;
        etags[(n - 1) as usize] = etag;
    }
    Ok(etags)
}

/// Run `request` up to [`ATTEMPTS`] times while it fails with an error
/// `transient` says is worth retrying (network errors, `5xx`, `429`), with
/// the same backoff as input fetches (2 s, then 4 s).
pub async fn retry<T, E, Fut>(
    what: &str,
    transient: impl Fn(&E) -> bool,
    mut request: impl FnMut() -> Fut,
) -> Result<T, E>
where
    E: Display,
    Fut: Future<Output = Result<T, E>>,
{
    let mut attempt = 0;
    loop {
        attempt += 1;
        match request().await {
            Ok(v) => return Ok(v),
            Err(e) if attempt < ATTEMPTS && transient(&e) => {
                tracing::warn!("{what}: {e} (attempt {attempt}, retrying)");
                tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// The `CompleteMultipartUpload` body: every part, numbered from 1, with the
/// ETag the store answered it with.
pub fn complete_xml(etags: &[String]) -> String {
    let mut xml = String::from(
        r#"<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
    );
    for (i, etag) in etags.iter().enumerate() {
        let etag = etag
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;");
        xml.push_str(&format!(
            "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
            i + 1
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

/// The S3 error code in an error body, if it looks like one (letters and
/// digits, at most 64): nothing else of a store's error ever goes into an
/// error or a log, since its `<Message>` (or any other part) is the store's
/// to fill, of any length, with anything.
pub fn s3_code(body: &str) -> Option<String> {
    crate::s3::tag(body, "Code")
        .filter(|c| !c.is_empty() && c.len() <= 64 && c.bytes().all(|b| b.is_ascii_alphanumeric()))
}

/// What a `2xx` answer to `CompleteMultipartUpload` says. S3 can answer
/// `200` and report an error in the body (it sends the status before it has
/// assembled the object), so a success is a body that holds a
/// `CompleteMultipartUploadResult`; an `<Error>` is a failure, worth a retry
/// only for the codes S3 says are (`InternalError`, `SlowDown`). Its detail
/// is the error's code only (see [`s3_code`]).
pub fn check_complete(body: &str) -> Result<(), Failed> {
    if body.contains("<Error>") {
        let code = s3_code(body);
        let transient = matches!(
            code.as_deref(),
            Some("InternalError" | "SlowDown" | "ServiceUnavailable")
        );
        let detail = code.map_or_else(
            || "an error without a code".to_string(),
            |c| format!("error {c}"),
        );
        return Err(Failed { detail, transient });
    }
    if body.contains("<CompleteMultipartUploadResult") {
        Ok(())
    } else {
        Err(Failed {
            detail: "the answer holds no CompleteMultipartUploadResult".into(),
            transient: false,
        })
    }
}

/// A completion the store refused in the body of a `2xx`.
#[derive(Debug)]
pub struct Failed {
    pub detail: String,
    pub transient: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * MIB;
    const TIB: u64 = 1024 * GIB;

    /// Every part but the last is `size`, the last is 1 to `size` bytes, and
    /// together they are `len`.
    fn assert_plan(len: u64, size: u64) {
        let count = part_count(len, size);
        assert!(count <= MAX_PARTS, "{len}: {count} parts");
        assert!((MIN_PART..=MAX_PART).contains(&size), "{len}: part {size}");
        assert_eq!(size % MIB, 0, "{len}: {size} is not whole MiB");
        let mut total = 0;
        for n in 1..=count {
            let (offset, part) = part_range(n, size, len);
            assert_eq!(offset, total);
            if n < count {
                assert_eq!(part, size, "{len}: part {n}");
            } else {
                assert!(part <= size && (part > 0 || len == 0), "{len}: last {part}");
            }
            total += part;
        }
        assert_eq!(total, len);
    }

    #[test]
    fn part_size_is_the_minimum_until_the_part_count_needs_more() {
        let min = 64 * MIB;
        // Up to 10,000 parts of the minimum: 625 GiB.
        assert_eq!(part_size(1, min), Ok(min));
        assert_eq!(part_size(625 * GIB, min), Ok(min));
        assert_eq!(part_count(625 * GIB, min), MAX_PARTS);
        // One byte more needs bigger parts, rounded up to a whole MiB.
        assert_eq!(part_size(625 * GIB + 1, min), Ok(65 * MIB));
        assert_eq!(part_count(625 * GIB + 1, 65 * MIB), 9847);
        // The largest object: 525 MiB parts, 9,987 of them.
        assert_eq!(part_size(5 * TIB, min), Ok(525 * MIB));
        assert_eq!(part_count(5 * TIB, 525 * MIB), 9987);
        // The 5 MiB floor and the 5 GiB ceiling of S3_PART_SIZE_MIB.
        assert_eq!(part_size(5 * TIB, MIN_PART), Ok(525 * MIB));
        assert_eq!(part_size(5 * TIB, MAX_PART), Ok(MAX_PART));
        assert_eq!(part_count(5 * TIB, MAX_PART), 1024);
        // 50 GiB needs 5.12 MiB parts: 6 MiB.
        assert_eq!(part_size(50 * GIB, MIN_PART), Ok(6 * MIB));
    }

    #[test]
    fn plans_stay_within_s3_s_bounds_up_to_5_tib() {
        let lens = [
            0,
            1,
            MIN_PART - 1,
            MIN_PART,
            MIN_PART + 1,
            64 * MIB,
            64 * MIB + 1,
            5 * GIB,
            5 * GIB + 1,
            48_828 * MIB,
            48_829 * MIB,
            625 * GIB,
            625 * GIB + 1,
            TIB,
            TIB + 12_345,
            3 * TIB + 7,
            5 * TIB - 1,
            5 * TIB,
        ];
        for min in [MIN_PART, 8 * MIB, 64 * MIB, 100 * MIB, GIB, MAX_PART] {
            for len in lens {
                let size = part_size(len, min).unwrap();
                assert!(size >= min);
                assert_plan(len, size);
            }
        }
    }

    #[test]
    fn more_than_5_tib_is_refused() {
        assert!(part_size(5 * TIB + 1, 64 * MIB).is_err());
        assert!(part_size(u64::MAX, MAX_PART).is_err());
    }

    #[test]
    fn caller_part_counts_round_up_and_an_empty_file_is_one_part() {
        assert_eq!(part_count(0, MIN_PART), 1);
        assert_eq!(part_range(1, MIN_PART, 0), (0, 0));
        assert_eq!(part_count(MIN_PART, MIN_PART), 1);
        assert_eq!(part_count(MIN_PART + 1, MIN_PART), 2);
        assert_eq!(part_range(2, MIN_PART, MIN_PART + 1), (MIN_PART, 1));
        assert_eq!(part_count(12 * MIB, MIN_PART), 3);
        assert_eq!(part_range(3, MIN_PART, 12 * MIB), (10 * MIB, 2 * MIB));
        // A caller's 5 GiB parts reach the largest object in 1,024 of them.
        assert_eq!(part_count(5 * TIB, MAX_PART), 1024);
    }

    /// The idle timeout counts from the last progress, not from the start:
    /// a request that keeps moving runs well past it, one that stops is
    /// given up about `idle` after its last move.
    #[tokio::test]
    async fn the_idle_timeout_counts_from_the_last_progress() {
        let idle = Duration::from_millis(300);
        let progress = Progress::new();
        let moving = async {
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                progress.moved();
            }
            "done"
        };
        let started = tokio::time::Instant::now();
        assert_eq!(unless_idle(&progress, idle, moving).await, Some("done"));
        assert!(started.elapsed() >= Duration::from_millis(1000));

        let progress = Progress::new();
        let stuck = async {
            for _ in 0..4 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                progress.moved();
            }
            std::future::pending::<()>().await
        };
        let started = tokio::time::Instant::now();
        assert_eq!(unless_idle(&progress, idle, stuck).await, None);
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(500) && took < Duration::from_millis(1500),
            "{took:?}"
        );
    }

    /// Review finding 3: an answer was read with the idle timer reset per
    /// chunk, so one that trickled a byte at a time never ended. It now has a
    /// total deadline too.
    #[tokio::test]
    async fn an_answer_that_trickles_is_cut_off_at_its_deadline() {
        let (addr, _) = crate::testutil::trickler(200, Duration::ZERO);
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let resp = client.get(format!("http://{addr}/")).send().await.unwrap();
        let started = tokio::time::Instant::now();
        let read = read_body(
            resp,
            1 << 20,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .await;
        let took = started.elapsed();
        assert_eq!(read, Err("the answer took longer than 1s".into()));
        assert!(took < Duration::from_millis(1500), "{took:?}");
    }

    #[test]
    fn the_completion_lists_every_part_in_order() {
        let xml = complete_xml(&["\"a1\"".into(), "\"b&2\"".into()]);
        assert_eq!(
            xml,
            "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Part><PartNumber>1</PartNumber><ETag>\"a1\"</ETag></Part>\
             <Part><PartNumber>2</PartNumber><ETag>\"b&amp;2\"</ETag></Part>\
             </CompleteMultipartUpload>"
        );
    }

    #[test]
    fn a_200_with_an_error_is_a_failure() {
        let ok = "<?xml version=\"1.0\"?><CompleteMultipartUploadResult><ETag>\"x-2\"</ETag>\
                  </CompleteMultipartUploadResult>";
        assert!(check_complete(ok).is_ok());
        let err = check_complete(
            "<?xml version=\"1.0\"?>\n<Error><Code>InternalError</Code>\
             <Message>We encountered an internal error. Please try again.</Message></Error>",
        )
        .unwrap_err();
        // The code only, never the message.
        assert!(
            err.transient && err.detail == "error InternalError",
            "{err:?}"
        );
        let err = check_complete("<Error><Code>InvalidPart</Code></Error>").unwrap_err();
        assert!(
            !err.transient && err.detail == "error InvalidPart",
            "{err:?}"
        );
        let err = check_complete("<Error><Code>Bad\nCode</Code><Message>x</Message></Error>")
            .unwrap_err();
        assert!(
            !err.transient && err.detail == "an error without a code",
            "{err:?}"
        );
        // A body that says nothing (a proxy's page, a truncated answer) is
        // no success either.
        assert!(check_complete("").is_err());
        assert!(check_complete("<html>ok</html>").is_err());
    }
}
