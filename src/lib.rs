//! Download and decode UCDP GED and GED Candidate event releases.
//!
//! [`history`] reads the UCDP/PRIO historical conflict releases.

pub mod history;

use rand::Rng;
use reqwest::blocking::Client as HttpClient;
use reqwest::header::RETRY_AFTER;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use thiserror::Error;
use zip::ZipArchive;

/// GED global release 26.1 bulk CSV archive.
pub const GED_URL: &str = "https://ucdp.uu.se/downloads/ged/ged261-csv.zip";
/// Directory holding the monthly global GED Candidate CSV releases (`GEDEvent_v26_0_<n>.csv`).
pub const CANDIDATE_BASE_URL: &str = "https://ucdp.uu.se/downloads/candidateged";
/// Versioned UCDP GED API base; a version such as `26.1` or `26.0.10` is appended.
pub const API_BASE_URL: &str = "https://ucdpapi.pcr.uu.se/api/gedevents";
/// Versioned UCDP GED API endpoint.
pub const API_GED_URL: &str = "https://ucdpapi.pcr.uu.se/api/gedevents/26.1";
const GED_MEMBER: &str = "GEDEvent_v26_1.csv";
/// The annual GED 26.1 release ends here; monthly Candidate releases start the next year.
const GED_LAST_YEAR: u16 = 2025;
/// GED events span up to a year (`date_start` to `date_end`), so a window starting at `since`
/// can contain events that began a year earlier.
const GED_MAX_SPAN_YEARS: u16 = 1;
const RELEASES_PER_YEAR: u8 = 12;
const LAST_CANDIDATE_YEAR: u16 = 2099;
/// How long a discovered "latest published release" is trusted before it is probed again.
const DISCOVERY_TTL: Duration = Duration::from_hours(24);
const MAX_ATTEMPTS: u32 = 6;
const RETRY_BASE: Duration = Duration::from_millis(500);
const RETRY_CAP: Duration = Duration::from_secs(20);
/// Longest `Retry-After` the client will sleep through before giving up on a request.
const RETRY_AFTER_CAP: Duration = Duration::from_secs(60);

/// Errors returned by the UCDP download and decoding operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// A local cache could not be read or written.
    #[error("cache I/O failed: {0}")]
    Cache(#[from] std::io::Error),
    /// An HTTP request failed after retries or returned an unsuccessful status.
    #[error("UCDP download failed: {0}")]
    Http(#[from] reqwest::Error),
    /// A release did not match its expected archive or CSV layout.
    #[error("invalid UCDP release: {0}")]
    Decode(String),
    /// The requested release was not available in offline mode.
    #[error("offline cache miss for {0}")]
    OfflineMiss(String),
    /// The server answered 404: the requested release is not published (yet).
    #[error("release not published: {0}")]
    NotPublished(String),
}

impl Error {
    /// Whether the server said the requested release does not exist.
    #[must_use]
    pub fn is_not_published(&self) -> bool {
        matches!(self, Self::NotPublished(_))
    }
}

/// One monthly GED Candidate release: `number` is the month of `year` it covers (`26.0.10` is
/// October 2026).
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CandidateRelease {
    year: u16,
    number: u8,
}

impl CandidateRelease {
    /// The release covering month `number` (1-12) of `year`, or `None` when out of range.
    #[must_use]
    pub fn new(year: u16, number: u8) -> Option<Self> {
        ((1..=RELEASES_PER_YEAR).contains(&number) && year >= 2000).then_some(Self { year, number })
    }

    /// Calendar year the release belongs to.
    #[must_use]
    pub fn year(self) -> u16 {
        self.year
    }

    /// Month number, which is also the release's sequence number within its year.
    #[must_use]
    pub fn number(self) -> u8 {
        self.number
    }

    /// UCDP version string, for example `26.0.10`.
    #[must_use]
    pub fn version(self) -> String {
        format!("{}.0.{}", self.year % 100, self.number)
    }

    /// First day of the covered month as `YYYY-MM-DD`.
    #[must_use]
    pub fn month_start(self) -> String {
        format!("{:04}-{:02}-01", self.year, self.number)
    }

    /// Last day of the covered month as `YYYY-MM-DD`.
    #[must_use]
    pub fn month_end(self) -> String {
        format!(
            "{:04}-{:02}-{:02}",
            self.year,
            self.number,
            days_in_month(self.year, self.number)
        )
    }

    fn csv_url(self, base: &str) -> String {
        format!("{base}/GEDEvent_v{}_0_{}.csv", self.year % 100, self.number)
    }

    fn api_url(self, base: &str) -> String {
        format!("{base}/{}", self.version())
    }
}

impl std::fmt::Display for CandidateRelease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.version())
    }
}

fn days_in_month(year: u16, month: u8) -> u8 {
    match month {
        2 if year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400)) => {
            29
        }
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// A decoded UCDP event row containing fields used by common consumers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Event {
    /// Persistent UCDP event identifier.
    pub id: String,
    /// Gleditsch–Ward numeric country identifier used by GED.
    pub country_id: String,
    /// Country label, when included in the release.
    pub country: Option<String>,
    /// Event start date in the upstream `YYYY-MM-DD` layout.
    pub date_start: Option<String>,
    /// Event end date in the upstream `YYYY-MM-DD` layout.
    pub date_end: String,
    /// Best estimate of direct fatalities; malformed or missing values decode as zero.
    pub best: u64,
    /// Stable conflict identifier, when present.
    pub conflict_new_id: Option<String>,
    /// Whether the conflict was active during the release year.
    pub active_year: bool,
    /// Coded type of violence, when included in the release.
    pub type_of_violence: Option<String>,
    /// Coded actors and location fields used for event titles and geography.
    pub side_a: Option<String>,
    pub side_b: Option<String>,
    pub where_description: Option<String>,
    pub admin1: Option<String>,
    pub admin2: Option<String>,
    /// Candidate release version (`26.0.3`) this row was taken from; `None` for GED rows and
    /// for rows decoded without release context.
    pub release: Option<String>,
}

/// The event collections returned by one fetch.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Dataset {
    /// Annual GED 26.1 events.
    pub ged: Vec<Event>,
    /// Events of every monthly GED Candidate release in [`Dataset::candidate_releases`],
    /// deduplicated by event id (the later release wins).
    pub candidate: Vec<Event>,
    /// Candidate releases that were fetched, in publication order.
    pub candidate_releases: Vec<CandidateRelease>,
    /// HTTP requests sent while building this dataset; cache hits send none.
    pub http_requests: usize,
}

/// Controls how the optional on-disk cache is used.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CachePolicy {
    /// Use cached content and download missing releases.
    PreferCache,
    /// Ignore cached content and download fresh releases.
    Refresh,
    /// Read only cached content; missing files are errors.
    Offline,
}

/// Blocking UCDP bulk-release client.
#[derive(Clone, Debug)]
pub struct Client {
    http: HttpClient,
    cache_dir: Option<PathBuf>,
    ged_url: String,
    candidate_base: String,
    api_base: String,
    requests: Arc<AtomicUsize>,
}

impl Client {
    /// Build a client with the default timeout and retry policy.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP client cannot be configured.
    pub fn new() -> Result<Self, Error> {
        let http = HttpClient::builder()
            .user_agent(concat!("ucdp-rs/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(120))
            .build()?;
        Ok(Self {
            http,
            cache_dir: None,
            ged_url: GED_URL.to_owned(),
            candidate_base: CANDIDATE_BASE_URL.to_owned(),
            api_base: API_BASE_URL.to_owned(),
            requests: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Use a caller-owned directory for cached release files.
    #[must_use]
    pub fn with_cache_dir(mut self, path: impl AsRef<Path>) -> Self {
        self.cache_dir = Some(path.as_ref().to_path_buf());
        self
    }

    /// Point the GED archive, the monthly Candidate CSV directory and the GED API at other
    /// hosts, for mirrors and local test servers. Neither base ends in a slash.
    #[must_use]
    pub fn with_endpoints(
        mut self,
        ged_url: impl Into<String>,
        candidate_base: impl Into<String>,
        api_base: impl Into<String>,
    ) -> Self {
        self.ged_url = ged_url.into();
        self.candidate_base = candidate_base.into();
        self.api_base = api_base.into();
        self
    }

    /// Download and decode GED 26.1 (only when `since` is in 2025 or earlier) and every monthly
    /// Candidate release needed to cover events ending on or after `since` (`YYYY-MM-DD`).
    ///
    /// Candidate releases are found by walking the monthly files from the month of `since`
    /// until one is not published. Events repeated across releases are kept once, from the
    /// latest release that carries them.
    ///
    /// # Errors
    ///
    /// Returns an error when a release cannot be downloaded, cached, or decoded, when `since`
    /// is not a `YYYY-MM-DD` date, or in offline mode when not even the first release is cached.
    pub fn fetch(&self, policy: CachePolicy, since: &str) -> Result<Dataset, Error> {
        let sent_before = self.requests_sent();
        let ged = if ged_needed(since)? {
            decode_candidate_csv(&self.get_release(&self.ged_url, policy, extract_ged_member)?)?
        } else {
            Vec::new()
        };
        let gathered = self.gather_candidates(since, policy, "csv", |release| {
            let url = release.csv_url(&self.candidate_base);
            let bytes = self.cached(&url, policy, || self.download(&url))?;
            Ok(stamp_release(decode_candidate_csv(&bytes)?, release))
        })?;
        Ok(Dataset {
            ged,
            candidate: gathered.events,
            candidate_releases: gathered.releases,
            http_requests: self.requests_sent() - sent_before,
        })
    }

    /// Fetch versioned GED (only when `start_date` is in 2025 or earlier) and every monthly
    /// Candidate release needed for `start_date` with a UCDP API token.
    ///
    /// The API caps usage at 5,000 requests per day (errors count). Pages use the provider's
    /// documented 100-row size, are zero-indexed, and the result version is fixed in each URL.
    /// With a cache directory, each release is stored once as a compact extract, so a repeat
    /// run inside the caller's TTL sends no requests.
    ///
    /// # Errors
    ///
    /// Returns an error when an API page cannot be fetched or decoded, when `start_date` is not
    /// a `YYYY-MM-DD` date, or in offline mode when not even the first release is cached.
    pub fn fetch_api(
        &self,
        token: &str,
        start_date: &str,
        policy: CachePolicy,
    ) -> Result<Dataset, Error> {
        let sent_before = self.requests_sent();
        let ged = if ged_needed(start_date)? {
            let ged_url = format!("{}/26.1", self.api_base);
            self.api_events(&ged_url, token, Some(&ged_start_date(start_date)?), policy)?
        } else {
            Vec::new()
        };
        let gathered = self.gather_candidates(start_date, policy, "api", |release| {
            let url = release.api_url(&self.api_base);
            Ok(stamp_release(
                self.api_events(&url, token, None, policy)?,
                release,
            ))
        })?;
        Ok(Dataset {
            ged,
            candidate: gathered.events,
            candidate_releases: gathered.releases,
            http_requests: self.requests_sent() - sent_before,
        })
    }

    /// HTTP requests this client (and its clones) has sent so far, retries included.
    #[must_use]
    pub fn requests_sent(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    fn gather_candidates(
        &self,
        since: &str,
        policy: CachePolicy,
        mode: &str,
        fetch_release: impl Fn(CandidateRelease) -> Result<Vec<Event>, Error>,
    ) -> Result<Gathered, Error> {
        let (year, month) = since_year_month(since)?;
        let manifest_key = |year: u16| format!("latest-published|{mode}|{year}");
        gather_releases(
            (year, month),
            |year| {
                (policy != CachePolicy::Refresh)
                    .then(|| self.read_fresh(&manifest_key(year), DISCOVERY_TTL))
                    .flatten()
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .and_then(|text| text.trim().parse().ok())
            },
            |year, latest| {
                if policy != CachePolicy::Offline {
                    // Best effort: a failed write only costs one probe request next run.
                    let _ = self.write_cache(&manifest_key(year), latest.to_string().as_bytes());
                }
            },
            fetch_release,
        )
    }

    fn api_events(
        &self,
        endpoint: &str,
        token: &str,
        start_date: Option<&str>,
        policy: CachePolicy,
    ) -> Result<Vec<Event>, Error> {
        let key = format!("{endpoint}|start={}", start_date.unwrap_or(""));
        let extract = self.cached(&key, policy, || {
            encode_extract(&self.fetch_api_pages(endpoint, token, start_date)?)
        })?;
        decode_candidate_csv(&extract)
    }

    fn fetch_api_pages(
        &self,
        endpoint: &str,
        token: &str,
        start_date: Option<&str>,
    ) -> Result<Vec<Event>, Error> {
        let mut events = Vec::new();
        let mut page = Some(0_u64);
        while let Some(current) = page {
            let page_number = current.to_string();
            let body = self.send_retrying(|| {
                let request = self
                    .http
                    .get(endpoint)
                    .header("x-ucdp-access-token", token)
                    .query(&[("pagesize", "100"), ("page", page_number.as_str())]);
                match start_date {
                    Some(start_date) => request.query(&[("StartDate", start_date)]),
                    None => request,
                }
            })?;
            let (total_pages, page_events) = decode_api_page(&body)?;
            events.extend(page_events);
            page = next_api_page(current, total_pages);
        }
        Ok(events)
    }

    /// Returns the release's extract. `extract` runs on the downloaded bytes before anything
    /// is cached, so a bulk archive is never written to disk; only the extract is.
    fn get_release(
        &self,
        url: &str,
        policy: CachePolicy,
        extract: impl Fn(&[u8]) -> Result<Vec<u8>, Error>,
    ) -> Result<Vec<u8>, Error> {
        self.cached(url, policy, || extract(&self.download(url)?))
    }

    fn cache_path(&self, key: &str) -> Option<PathBuf> {
        self.cache_dir
            .as_ref()
            .map(|directory| directory.join(format!("{:x}", Sha256::digest(key.as_bytes()))))
    }

    fn read_fresh(&self, key: &str, max_age: Duration) -> Option<Vec<u8>> {
        let path = self.cache_path(key)?;
        let age = fs::metadata(&path)
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())?;
        (age <= max_age).then(|| fs::read(path).ok()).flatten()
    }

    fn write_cache(&self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        let Some(path) = self.cache_path(key) else {
            return Ok(());
        };
        let parent = path
            .parent()
            .ok_or_else(|| Error::Decode("cache path has no parent directory".to_owned()))?;
        fs::create_dir_all(parent)?;
        let temporary = parent.join(format!(
            ".{}.{}.tmp",
            path.file_name().unwrap_or_default().to_string_lossy(),
            std::process::id()
        ));
        fs::write(&temporary, bytes)?;
        fs::rename(temporary, path)?;
        Ok(())
    }

    /// Cache-aware read of one keyed entry: `produce` runs only on a miss (or on `Refresh`).
    fn cached(
        &self,
        key: &str,
        policy: CachePolicy,
        produce: impl FnOnce() -> Result<Vec<u8>, Error>,
    ) -> Result<Vec<u8>, Error> {
        if policy != CachePolicy::Refresh {
            if let Some(path) = self.cache_path(key) {
                match fs::read(&path) {
                    Ok(bytes) => return Ok(bytes),
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(error.into())
                    }
                    Err(_) => {}
                }
            }
        }
        if policy == CachePolicy::Offline {
            return Err(Error::OfflineMiss(key.to_owned()));
        }
        let bytes = produce()?;
        self.write_cache(key, &bytes)?;
        Ok(bytes)
    }

    fn download(&self, url: &str) -> Result<Vec<u8>, Error> {
        self.send_retrying(|| self.http.get(url))
    }

    /// Send a request, retrying 408, 429 and 5xx responses and transient transport errors
    /// with `Retry-After` or jittered backoff.
    fn send_retrying(
        &self,
        build: impl Fn() -> reqwest::blocking::RequestBuilder,
    ) -> Result<Vec<u8>, Error> {
        let mut last_error = None;
        for attempt in 0..MAX_ATTEMPTS {
            self.requests.fetch_add(1, Ordering::Relaxed);
            match build().send() {
                Ok(response) if response.status().is_success() => {
                    return Ok(response.bytes()?.to_vec());
                }
                Ok(response) => {
                    let status = response.status();
                    let retry_after = response
                        .headers()
                        .get(RETRY_AFTER)
                        .and_then(|value| value.to_str().ok())
                        .and_then(|value| value.parse::<u64>().ok())
                        .map(Duration::from_secs)
                        .map(|wait| wait.min(RETRY_AFTER_CAP));
                    let error = match response.error_for_status() {
                        Ok(response) => return Ok(response.bytes()?.to_vec()),
                        Err(error) => error,
                    };
                    if status == reqwest::StatusCode::NOT_FOUND {
                        let url = error.url().map_or_else(String::new, ToString::to_string);
                        return Err(Error::NotPublished(url));
                    }
                    if !is_retryable_status(status) || attempt + 1 == MAX_ATTEMPTS {
                        return Err(error.into());
                    }
                    last_error = Some(Error::Http(error));
                    thread::sleep(retry_after.unwrap_or_else(|| retry_delay(attempt)));
                }
                Err(error) => {
                    let retryable = error.is_timeout() || error.is_connect() || error.is_request();
                    if !retryable || attempt + 1 == MAX_ATTEMPTS {
                        return Err(error.into());
                    }
                    last_error = Some(Error::Http(error));
                    thread::sleep(retry_delay(attempt));
                }
            }
        }
        Err(last_error.unwrap_or_else(|| Error::Decode("download attempts exhausted".to_owned())))
    }
}

/// Candidate releases and their merged events.
struct Gathered {
    releases: Vec<CandidateRelease>,
    events: Vec<Event>,
}

/// Whether annual GED 26.1 can hold events ending on or after `since`: it ends with 2025, so
/// later windows need the monthly Candidate releases only.
fn ged_needed(since: &str) -> Result<bool, Error> {
    let (year, _) = since_year_month(since)?;
    Ok(year <= GED_LAST_YEAR)
}

/// The API `StartDate` that catches every GED event ending on or after `since`. The API filters
/// on `date_start`, and an event can start up to a year before it ends, so the bound is the first
/// day of `since`'s month one year earlier.
fn ged_start_date(since: &str) -> Result<String, Error> {
    let (year, month) = since_year_month(since)?;
    Ok(format!(
        "{:04}-{month:02}-01",
        year.saturating_sub(GED_MAX_SPAN_YEARS)
    ))
}

fn since_year_month(since: &str) -> Result<(u16, u8), Error> {
    year_month(since)
        .ok_or_else(|| Error::Decode(format!("since is not a YYYY-MM-DD date: {since}")))
}

/// `(year, month)` of a `YYYY-MM-DD` date.
fn year_month(date: &str) -> Option<(u16, u8)> {
    let year = date.get(..4)?.parse().ok()?;
    let month = date.get(5..7)?.parse().ok()?;
    ((1..=12).contains(&month) && date.get(4..5) == Some("-")).then_some((year, month))
}

fn stamp_release(events: Vec<Event>, release: CandidateRelease) -> Vec<Event> {
    let version = release.version();
    events
        .into_iter()
        .map(|event| Event {
            release: Some(version.clone()),
            ..event
        })
        .collect()
}

/// Walk monthly Candidate releases from `(year, month)` until one is not published.
///
/// `known_last` reports the newest published number of a year when a fresh discovery is
/// remembered, which saves the closing "not published" probe. `remember` stores a newly
/// discovered newest number. `fetch_release` returns one release's events; a 404 ends the
/// year, and an offline miss ends it too once something was gathered. A later year is tried
/// only after a full twelve-release year.
fn gather_releases(
    (first_year, first_month): (u16, u8),
    known_last: impl Fn(u16) -> Option<u8>,
    remember: impl Fn(u16, u8),
    fetch_release: impl Fn(CandidateRelease) -> Result<Vec<Event>, Error>,
) -> Result<Gathered, Error> {
    let mut releases = Vec::new();
    let mut batches = Vec::new();
    let mut year = first_year.max(GED_LAST_YEAR + 1);
    while year <= LAST_CANDIDATE_YEAR {
        let first_number = if year == first_year { first_month } else { 1 };
        let last_known = known_last(year);
        let mut newest = first_number.saturating_sub(1);
        for number in first_number..=RELEASES_PER_YEAR {
            if last_known.is_some_and(|last| number > last) {
                break;
            }
            let Some(release) = CandidateRelease::new(year, number) else {
                break;
            };
            match fetch_release(release) {
                Ok(events) => {
                    releases.push(release);
                    batches.push(events);
                    newest = number;
                }
                Err(error) if error.is_not_published() => break,
                Err(Error::OfflineMiss(_)) if !releases.is_empty() => break,
                Err(error) => return Err(error),
            }
        }
        let published_here = newest >= first_number;
        if last_known.is_none() && (published_here || first_number == 1) {
            remember(year, newest);
        }
        if !(published_here && newest == RELEASES_PER_YEAR) {
            break;
        }
        year += 1;
    }
    Ok(Gathered {
        releases,
        events: merge_releases(batches),
    })
}

/// Concatenate release batches oldest first, keeping one event per id: the first position, the
/// latest content. Rows without an id are all kept.
fn merge_releases(batches: impl IntoIterator<Item = Vec<Event>>) -> Vec<Event> {
    let mut merged: Vec<Event> = Vec::new();
    let mut slots: HashMap<String, usize> = HashMap::new();
    for event in batches.into_iter().flatten() {
        let known = slots
            .get(&event.id)
            .copied()
            .filter(|_| !event.id.is_empty());
        if let Some(slot) = known {
            merged[slot] = event;
        } else {
            if !event.id.is_empty() {
                slots.insert(event.id.clone(), merged.len());
            }
            merged.push(event);
        }
    }
    merged
}

const EXTRACT_COLUMNS: [&str; 15] = [
    "id",
    "country_id",
    "country",
    "date_start",
    "date_end",
    "best",
    "conflict_new_id",
    "active_year",
    "type_of_violence",
    "side_a",
    "side_b",
    "where_description",
    "adm_1",
    "adm_2",
    "release",
];

/// Compact CSV form of decoded events, in the layout [`decode_candidate_csv`] reads back.
fn encode_extract(events: &[Event]) -> Result<Vec<u8>, Error> {
    let decode_error = |error: csv::Error| Error::Decode(error.to_string());
    let mut writer = csv::Writer::from_writer(Vec::new());
    writer.write_record(EXTRACT_COLUMNS).map_err(decode_error)?;
    for event in events {
        let optional = |value: &Option<String>| value.clone().unwrap_or_default();
        writer
            .write_record([
                event.id.clone(),
                event.country_id.clone(),
                optional(&event.country),
                optional(&event.date_start),
                event.date_end.clone(),
                event.best.to_string(),
                optional(&event.conflict_new_id),
                event.active_year.to_string(),
                optional(&event.type_of_violence),
                optional(&event.side_a),
                optional(&event.side_b),
                optional(&event.where_description),
                optional(&event.admin1),
                optional(&event.admin2),
                optional(&event.release),
            ])
            .map_err(decode_error)?;
    }
    writer
        .into_inner()
        .map_err(|error| Error::Decode(error.to_string()))
}

/// UCDP API pages are zero-indexed: `page=0` is the first page and `TotalPages - 1` the last.
fn next_api_page(current: u64, total_pages: u64) -> Option<u64> {
    let next = current + 1;
    (next < total_pages).then_some(next)
}

fn event_from_api(row: &serde_json::Value) -> Result<Event, Error> {
    let text = |key: &str| {
        row.get(key)
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
    };
    let numeric_text = |key: &str| {
        row.get(key).and_then(|value| match value {
            serde_json::Value::Number(number) => Some(number.to_string()),
            serde_json::Value::String(value) => Some(value.clone()),
            _ => None,
        })
    };
    let required = |key: &str| {
        numeric_text(key).ok_or_else(|| Error::Decode(format!("API event lacks {key}")))
    };
    let best = row
        .get("best")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| Error::Decode("API event lacks numeric best fatalities".to_owned()))?;
    Ok(Event {
        id: required("id")?,
        country_id: required("country_id")?,
        country: text("country"),
        date_start: text("date_start"),
        date_end: text("date_end")
            .ok_or_else(|| Error::Decode("API event lacks date_end".to_owned()))?,
        best,
        conflict_new_id: numeric_text("conflict_new_id"),
        active_year: row
            .get("active_year")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        type_of_violence: numeric_text("type_of_violence"),
        side_a: text("side_a"),
        side_b: text("side_b"),
        where_description: text("where_description"),
        admin1: text("adm_1"),
        admin2: text("adm_2"),
        release: None,
    })
}

fn decode_api_page(bytes: &[u8]) -> Result<(u64, Vec<Event>), Error> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|error| Error::Decode(format!("invalid API JSON page: {error}")))?;
    let total_pages = value
        .get("TotalPages")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| Error::Decode("API response has no TotalPages".to_owned()))?;
    let rows = value
        .get("Result")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| Error::Decode("API response has no Result array".to_owned()))?;
    let events = rows
        .iter()
        .map(event_from_api)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((total_pages, events))
}

/// Extract the named GED CSV member from an upstream ZIP release.
///
/// # Errors
///
/// Returns an error if the archive is invalid or lacks the expected member.
pub fn extract_ged_member(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let mut archive =
        ZipArchive::new(Cursor::new(bytes)).map_err(|error| Error::Decode(error.to_string()))?;
    let mut member = archive
        .by_name(GED_MEMBER)
        .map_err(|error| Error::Decode(error.to_string()))?;
    let mut csv = Vec::new();
    member.read_to_end(&mut csv)?;
    Ok(csv)
}

/// Decode the named GED CSV member from an upstream ZIP release.
///
/// # Errors
///
/// Returns an error if the archive is invalid, lacks the expected member, or its CSV is malformed.
pub fn decode_ged_zip(bytes: &[u8]) -> Result<Vec<Event>, Error> {
    let mut archive =
        ZipArchive::new(Cursor::new(bytes)).map_err(|error| Error::Decode(error.to_string()))?;
    let mut csv_file = archive
        .by_name(GED_MEMBER)
        .map_err(|error| Error::Decode(error.to_string()))?;
    decode_csv(&mut csv_file)
}

/// Decode an upstream-layout GED or Candidate CSV file.
///
/// # Errors
///
/// Returns an error if required columns are absent or CSV decoding fails.
pub fn decode_candidate_csv(bytes: &[u8]) -> Result<Vec<Event>, Error> {
    decode_csv(Cursor::new(bytes))
}

fn decode_csv(reader: impl Read) -> Result<Vec<Event>, Error> {
    let mut csv = csv::ReaderBuilder::new().flexible(true).from_reader(reader);
    let headers = csv
        .headers()
        .map_err(|error| Error::Decode(error.to_string()))?
        .clone();
    let column = |name: &str| {
        headers
            .iter()
            .position(|header| header == name)
            .ok_or_else(|| Error::Decode(format!("UCDP file has no {name} column")))
    };
    let country_id = column("country_id")?;
    let date_end = column("date_end")?;
    let best = column("best")?;
    let country = headers.iter().position(|header| header == "country");
    let id = headers.iter().position(|header| header == "id");
    let relid = headers.iter().position(|header| header == "relid");
    let date_start = headers.iter().position(|header| header == "date_start");
    let type_of_violence = headers
        .iter()
        .position(|header| header == "type_of_violence");
    let side_a = headers.iter().position(|header| header == "side_a");
    let side_b = headers.iter().position(|header| header == "side_b");
    let where_description = headers
        .iter()
        .position(|header| header == "where_description")
        .or_else(|| headers.iter().position(|header| header == "where"));
    let admin1 = headers.iter().position(|header| header == "adm_1");
    let admin2 = headers.iter().position(|header| header == "adm_2");
    let conflict = headers
        .iter()
        .position(|header| header == "conflict_new_id");
    let active = headers.iter().position(|header| header == "active_year");
    let release = headers.iter().position(|header| header == "release");
    csv.records()
        .map(|row| {
            let row = row.map_err(|error| Error::Decode(error.to_string()))?;
            Ok(Event {
                id: id
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .or_else(|| relid.and_then(|index| row.get(index)))
                    .unwrap_or_default()
                    .to_owned(),
                country_id: row.get(country_id).unwrap_or_default().to_owned(),
                country: country.and_then(|index| row.get(index)).map(str::to_owned),
                date_start: date_start
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                date_end: row.get(date_end).unwrap_or_default().to_owned(),
                best: row.get(best).unwrap_or_default().parse().unwrap_or(0),
                conflict_new_id: conflict
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                active_year: active.and_then(|index| row.get(index)) == Some("true"),
                type_of_violence: type_of_violence
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                side_a: side_a
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                side_b: side_b
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                where_description: where_description
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                admin1: admin1
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                admin2: admin2
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
                release: release
                    .and_then(|index| row.get(index))
                    .filter(|value| !value.is_empty())
                    .map(str::to_owned),
            })
        })
        .collect()
}

fn is_retryable_status(status: reqwest::StatusCode) -> bool {
    status.as_u16() == 408 || status.as_u16() == 429 || status.is_server_error()
}

fn retry_delay(attempt: u32) -> Duration {
    let multiplier = 1_u32.checked_shl(attempt).unwrap_or(u32::MAX);
    let ceiling = RETRY_BASE.saturating_mul(multiplier).min(RETRY_CAP);
    let ceiling_ms = u64::try_from(ceiling.as_millis()).unwrap_or(u64::MAX);
    Duration::from_millis(rand::rng().random_range(0..=ceiling_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    const GED: &[u8] = include_bytes!("../tests/fixtures/ged/GEDEvent_v26_1.csv");
    const GED_ZIP: &[u8] = include_bytes!("../tests/fixtures/ged/ged261-csv.zip");
    const CANDIDATE: &[u8] = include_bytes!("../tests/fixtures/candidate/GEDEvent_v26_0_10.csv");

    #[test]
    fn decodes_synthetic_upstream_csv_layouts() {
        let ged = decode_candidate_csv(GED).expect("synthetic GED CSV decodes");
        let candidate = decode_candidate_csv(CANDIDATE).expect("synthetic Candidate CSV decodes");
        assert_eq!(ged.len(), 2);
        assert_eq!(ged[0].country_id, "987");
        assert_eq!(ged[0].best, 4);
        assert!(ged[0].active_year);
        assert_eq!(candidate[0].country, Some("Example Republic".to_owned()));
    }

    #[test]
    fn decodes_synthetic_api_event_fields() {
        let event = event_from_api(&serde_json::json!({
            "id": 71, "country_id": 987, "country": "Example Republic",
            "date_start": "2026-01-02", "date_end": "2026-01-03",
            "best": 9, "conflict_new_id": 22, "active_year": true,
            "type_of_violence": 1, "side_a": "Example A", "side_b": "Example B",
            "where_description": "Example City", "adm_1": "North", "adm_2": "District"
        }))
        .expect("synthetic API event decodes");
        assert_eq!(event.id, "71");
        assert_eq!(event.country_id, "987");
        assert_eq!(event.best, 9);
        assert_eq!(event.admin1.as_deref(), Some("North"));
        assert_eq!(event.conflict_new_id.as_deref(), Some("22"));
    }

    #[test]
    fn decodes_synthetic_api_page_metadata_and_rows() {
        let body = serde_json::to_vec(&serde_json::json!({
            "TotalCount": 1,
            "TotalPages": 3,
            "Result": [{
                "id": 71, "country_id": 987, "date_end": "2026-01-03", "best": 9
            }]
        }))
        .expect("synthetic API response serializes");
        let (pages, events) = decode_api_page(&body).expect("synthetic API page decodes");
        assert_eq!(pages, 3);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].best, 9);
    }

    #[test]
    fn api_pages_are_zero_indexed() {
        let pages: Vec<u64> =
            std::iter::successors(Some(0), |&page| next_api_page(page, 3)).collect();
        assert_eq!(pages, vec![0, 1, 2]);
        assert_eq!(next_api_page(0, 1), None);
        assert_eq!(next_api_page(0, 0), None);
    }

    #[test]
    fn decodes_the_named_ged_archive_member() {
        let events = decode_ged_zip(GED_ZIP).expect("synthetic GED archive decodes");
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].country_id, "654");
    }

    #[test]
    fn extracted_member_decodes_without_the_archive() {
        let csv = extract_ged_member(GED_ZIP).expect("member extracts");
        assert!(
            !csv.starts_with(b"PK"),
            "extract is the CSV, not the archive"
        );
        assert_eq!(decode_candidate_csv(&csv).expect("csv decodes").len(), 2);
    }

    #[test]
    fn offline_without_cache_returns_a_clear_error() {
        let client = Client::new().expect("client builds");
        assert!(matches!(
            client.fetch(CachePolicy::Offline, "2025-12-19"),
            Err(Error::OfflineMiss(_))
        ));
    }

    fn event(id: &str, best: u64, release: Option<&str>) -> Event {
        Event {
            id: id.to_owned(),
            country_id: "987".to_owned(),
            country: Some("Example Republic".to_owned()),
            date_start: Some("2026-03-01".to_owned()),
            date_end: "2026-03-02".to_owned(),
            best,
            conflict_new_id: Some("9901".to_owned()),
            active_year: true,
            type_of_violence: Some("1".to_owned()),
            side_a: Some("A, with comma".to_owned()),
            side_b: None,
            where_description: Some("Town \"quoted\"".to_owned()),
            admin1: None,
            admin2: Some("District".to_owned()),
            release: release.map(str::to_owned),
        }
    }

    #[test]
    fn candidate_release_names_versions_urls_and_month_bounds() {
        let release = CandidateRelease::new(2026, 10).expect("October is a month");
        assert_eq!(release.version(), "26.0.10");
        assert_eq!(
            release.csv_url(CANDIDATE_BASE_URL),
            "https://ucdp.uu.se/downloads/candidateged/GEDEvent_v26_0_10.csv"
        );
        assert_eq!(
            release.api_url(API_BASE_URL),
            "https://ucdpapi.pcr.uu.se/api/gedevents/26.0.10"
        );
        assert_eq!(release.month_start(), "2026-10-01");
        assert_eq!(release.month_end(), "2026-10-31");
        assert_eq!(
            CandidateRelease::new(2028, 2).unwrap().month_end(),
            "2028-02-29"
        );
        assert_eq!(
            CandidateRelease::new(2100, 2).unwrap().month_end(),
            "2100-02-28"
        );
        assert!(CandidateRelease::new(2026, 0).is_none());
        assert!(CandidateRelease::new(2026, 13).is_none());
    }

    #[test]
    fn year_month_reads_only_iso_dates() {
        assert_eq!(year_month("2025-12-19"), Some((2025, 12)));
        assert_eq!(year_month("2026-13-01"), None);
        assert_eq!(year_month("20261201"), None);
        assert_eq!(year_month("soon"), None);
    }

    #[test]
    fn ged_is_only_needed_for_windows_that_reach_2025() {
        assert!(ged_needed("2025-12-19").expect("valid date"));
        assert!(!ged_needed("2026-01-01").expect("valid date"));
        assert!(ged_needed("soon").is_err());
    }

    #[test]
    fn ged_start_date_reaches_a_year_before_since_for_long_events() {
        assert_eq!(
            ged_start_date("2025-12-19").expect("valid date"),
            "2024-12-01"
        );
        assert_eq!(
            ged_start_date("2025-01-31").expect("valid date"),
            "2024-01-01"
        );
    }

    #[test]
    fn merge_keeps_one_event_per_id_from_the_latest_release() {
        let merged = merge_releases([
            vec![event("1", 5, Some("26.0.1")), event("2", 7, Some("26.0.1"))],
            vec![event("2", 9, Some("26.0.2")), event("3", 1, Some("26.0.2"))],
        ]);
        let summary: Vec<(&str, u64, Option<&str>)> = merged
            .iter()
            .map(|e| (e.id.as_str(), e.best, e.release.as_deref()))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("1", 5, Some("26.0.1")),
                ("2", 9, Some("26.0.2")),
                ("3", 1, Some("26.0.2"))
            ]
        );
    }

    #[test]
    fn merge_never_collapses_rows_without_an_id() {
        let merged = merge_releases([vec![event("", 1, None), event("", 2, None)]]);
        assert_eq!(merged.len(), 2);
    }

    #[test]
    fn extract_round_trips_every_field() {
        let events = vec![event("71", 9, Some("26.0.3")), event("72", 0, None)];
        let bytes = encode_extract(&events).expect("events encode");
        assert_eq!(
            decode_candidate_csv(&bytes).expect("extract decodes"),
            events
        );
    }

    fn rows(number: u8) -> Vec<Event> {
        vec![event(&format!("only-{number}"), 1, None)]
    }

    /// Version names, releases fetched, and the discoveries remembered.
    type Walk = (Vec<String>, Vec<(u16, u8)>, Vec<(u16, u8)>);

    fn walk(start: (u16, u8), published: &[(u16, u8)], known_last: Option<u8>) -> Walk {
        let fetched = std::cell::RefCell::new(Vec::new());
        let remembered = std::cell::RefCell::new(Vec::new());
        let gathered = gather_releases(
            start,
            |_| known_last,
            |year, latest| remembered.borrow_mut().push((year, latest)),
            |release| {
                fetched
                    .borrow_mut()
                    .push((release.year(), release.number()));
                if published.contains(&(release.year(), release.number())) {
                    Ok(rows(release.number()))
                } else {
                    Err(Error::NotPublished("not here".to_owned()))
                }
            },
        )
        .map_or_default(|gathered| gathered.releases.iter().map(|r| r.version()).collect());
        (gathered, fetched.into_inner(), remembered.into_inner())
    }

    #[test]
    fn walk_fetches_every_release_from_the_start_month_through_the_latest() {
        let published: Vec<(u16, u8)> = (1..=10).map(|n| (2026, n)).collect();
        let (versions, fetched, remembered) = walk((2025, 12), &published, None);
        assert_eq!(versions.len(), 10);
        assert_eq!(versions.first().map(String::as_str), Some("26.0.1"));
        assert_eq!(versions.last().map(String::as_str), Some("26.0.10"));
        assert_eq!(fetched.len(), 11, "ten releases plus one closing probe");
        assert_eq!(remembered, vec![(2026, 10)]);
    }

    #[test]
    fn walk_starts_at_the_month_of_since_within_the_candidate_year() {
        let published: Vec<(u16, u8)> = (1..=10).map(|n| (2026, n)).collect();
        let (versions, _, _) = walk((2026, 9), &published, None);
        assert_eq!(versions, vec!["26.0.9", "26.0.10"]);
    }

    #[test]
    fn a_remembered_latest_release_skips_the_closing_probe() {
        let published: Vec<(u16, u8)> = (1..=10).map(|n| (2026, n)).collect();
        let (versions, fetched, remembered) = walk((2026, 1), &published, Some(10));
        assert_eq!(versions.len(), 10);
        assert_eq!(fetched.len(), 10, "no request for release 11");
        assert_eq!(remembered, Vec::<(u16, u8)>::new());
    }

    #[test]
    fn a_window_newer_than_every_release_gathers_nothing() {
        let published: Vec<(u16, u8)> = (1..=10).map(|n| (2026, n)).collect();
        let (versions, fetched, _) = walk((2026, 11), &published, None);
        assert_eq!(versions, Vec::<String>::new());
        assert_eq!(fetched, vec![(2026, 11)]);
    }

    #[test]
    fn a_full_year_continues_into_the_next_one() {
        let published: Vec<(u16, u8)> = (1..=12)
            .map(|n| (2026, n))
            .chain((1..=2).map(|n| (2027, n)))
            .collect();
        let (versions, _, remembered) = walk((2026, 12), &published, None);
        assert_eq!(versions, vec!["26.0.12", "27.0.1", "27.0.2"]);
        assert_eq!(remembered, vec![(2026, 12), (2027, 2)]);
    }

    #[test]
    fn offline_with_nothing_cached_is_an_error() {
        let result = gather_releases(
            (2026, 1),
            |_| None,
            |_, _| {},
            |_| Err(Error::OfflineMiss("cold cache".to_owned())),
        );
        assert!(matches!(result, Err(Error::OfflineMiss(_))));
    }

    #[test]
    fn offline_after_some_cached_releases_stops_at_the_first_miss() {
        let gathered = gather_releases(
            (2026, 1),
            |_| None,
            |_, _| {},
            |release| {
                if release.number() <= 3 {
                    Ok(rows(release.number()))
                } else {
                    Err(Error::OfflineMiss("cold".to_owned()))
                }
            },
        )
        .expect("a partly warm cache still answers");
        assert_eq!(gathered.releases.len(), 3);
    }

    #[test]
    fn other_failures_abort_the_walk() {
        let result = gather_releases(
            (2026, 1),
            |_| None,
            |_, _| {},
            |_| Err(Error::Decode("bad page".to_owned())),
        );
        assert!(matches!(result, Err(Error::Decode(_))));
    }
}
