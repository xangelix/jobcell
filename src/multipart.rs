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

/// A request body of `len` bytes of `file` from `offset`, read a chunk at a
/// time as it is sent. A file that ends early fails the request.
pub fn body(file: &Arc<File>, offset: u64, len: u64) -> reqwest::Body {
    let file = file.clone();
    let chunks = futures_util::stream::try_unfold(0u64, move |done| {
        let file = file.clone();
        async move {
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

/// What a `2xx` answer to `CompleteMultipartUpload` says. S3 can answer
/// `200` and report an error in the body (it sends the status before it has
/// assembled the object), so a success is a body that holds a
/// `CompleteMultipartUploadResult`; an `<Error>` is a failure, worth a retry
/// only for the codes S3 says are (`InternalError`, `SlowDown`).
pub fn check_complete(body: &str) -> Result<(), Failed> {
    if body.contains("<Error>") {
        let code = crate::s3::tag(body, "Code").unwrap_or_default();
        let message = crate::s3::tag(body, "Message").unwrap_or_default();
        let transient = matches!(
            code.as_str(),
            "InternalError" | "SlowDown" | "ServiceUnavailable"
        );
        let detail = if message.is_empty() {
            code
        } else {
            format!("{code}: {message}")
        };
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
        assert!(
            err.transient && err.detail.starts_with("InternalError: We"),
            "{err:?}"
        );
        let err = check_complete("<Error><Code>InvalidPart</Code></Error>").unwrap_err();
        assert!(!err.transient && err.detail == "InvalidPart", "{err:?}");
        // A body that says nothing (a proxy's page, a truncated answer) is
        // no success either.
        assert!(check_complete("").is_err());
        assert!(check_complete("<html>ok</html>").is_err());
    }
}
