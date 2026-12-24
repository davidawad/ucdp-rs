//! End-to-end release discovery, paging and caching against a local HTTP server.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use ucdp::{CachePolicy, Client, Error};

const GED_ZIP: &[u8] = include_bytes!("fixtures/ged/ged261-csv.zip");
/// Releases 26.0.1 through 26.0.3 exist; each lists 150 events, 50 of which repeat the
/// previous release's last events.
const PUBLISHED: u8 = 3;
const PER_RELEASE: u64 = 150;

struct Server {
    base: String,
    hits: Arc<AtomicUsize>,
    targets: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wake the blocking accept so the thread exits.
        let _ = std::net::TcpStream::connect(self.base.trim_start_matches("http://"));
    }
}

/// Event ids of release `number`: 50 shared with the release before it.
fn ids(number: u64) -> std::ops::Range<u64> {
    let start = (number - 1) * 100;
    start..start + PER_RELEASE
}

fn api_event(id: u64, best: u64) -> String {
    format!(
        r#"{{"id":{id},"country_id":987,"country":"Example Republic","date_start":"2026-0{m}-02","date_end":"2026-0{m}-03","best":{best},"conflict_new_id":9901,"active_year":true}}"#,
        m = (id / 100) % 9 + 1
    )
}

fn csv_row(id: u64, best: u64) -> String {
    format!(
        "{id},987,Example Republic,2026-0{m}-03,{best},9901,true",
        m = (id / 100) % 9 + 1
    )
}

fn respond(target: &str) -> (u16, &'static str, Vec<u8>) {
    let path = target.split('?').next().unwrap_or("");
    let query = target.split_once('?').map_or("", |(_, query)| query);
    if let Some(version) = path.strip_prefix("/api/gedevents/") {
        let number = version
            .strip_prefix("26.0.")
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|n| (1..=u64::from(PUBLISHED)).contains(n));
        let (rows, best): (Vec<u64>, u64) = match (version, number) {
            ("26.1", _) => ((900..903).collect(), 1),
            (_, Some(n)) => (ids(n).collect(), 10 + n),
            _ => {
                return (
                    404,
                    "text/plain",
                    format!("Version '{version}' does not exist.").into_bytes(),
                );
            }
        };
        let page: usize = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("page="))
            .and_then(|page| page.parse().ok())
            .unwrap_or(0);
        let pages = rows.len().div_ceil(100);
        let slice: Vec<String> = rows
            .iter()
            .skip(page * 100)
            .take(100)
            .map(|id| api_event(*id, best))
            .collect();
        let body = format!(
            r#"{{"TotalCount":{},"TotalPages":{pages},"Result":[{}]}}"#,
            rows.len(),
            slice.join(",")
        );
        return (200, "application/json", body.into_bytes());
    }
    if path == "/ged/ged261-csv.zip" {
        return (200, "application/zip", GED_ZIP.to_vec());
    }
    let number = path
        .strip_prefix("/candidate/GEDEvent_v26_0_")
        .and_then(|rest| rest.strip_suffix(".csv"))
        .and_then(|n| n.parse::<u64>().ok())
        .filter(|n| (1..=u64::from(PUBLISHED)).contains(n));
    match number {
        Some(n) => {
            let rows: Vec<String> = ids(n).map(|id| csv_row(id, 10 + n)).collect();
            let body = format!(
                "id,country_id,country,date_end,best,conflict_new_id,active_year\n{}\n",
                rows.join("\n")
            );
            (200, "text/csv", body.into_bytes())
        }
        None => (404, "text/plain", b"not found".to_vec()),
    }
}

fn serve() -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").expect("local port binds");
    let base = format!("http://{}", listener.local_addr().expect("bound address"));
    let hits = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let targets = Arc::new(Mutex::new(Vec::new()));
    let (thread_hits, thread_stop) = (Arc::clone(&hits), Arc::clone(&stop));
    let thread_targets = Arc::clone(&targets);
    thread::spawn(move || {
        for stream in listener.incoming() {
            if thread_stop.load(Ordering::SeqCst) {
                break;
            }
            let Ok(mut stream) = stream else { continue };
            let mut request = [0_u8; 4096];
            let read = stream.read(&mut request).unwrap_or(0);
            let text = String::from_utf8_lossy(&request[..read]);
            let target = text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .unwrap_or("/")
                .to_owned();
            thread_hits.fetch_add(1, Ordering::SeqCst);
            thread_targets
                .lock()
                .expect("target log lock")
                .push(target.clone());
            let (status, kind, body) = respond(&target);
            let head = format!(
                "HTTP/1.1 {status} X\r\ncontent-type: {kind}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(&body);
        }
    });
    Server {
        base,
        hits,
        targets,
        stop,
    }
}

fn client(server: &Server, cache: Option<&std::path::Path>) -> Client {
    let client = Client::new().expect("client builds").with_endpoints(
        format!("{}/ged/ged261-csv.zip", server.base),
        format!("{}/candidate", server.base),
        format!("{}/api/gedevents", server.base),
    );
    match cache {
        Some(path) => client.with_cache_dir(path),
        None => client,
    }
}

fn scratch(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("ucdp-rs-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    path
}

#[test]
fn csv_mode_fetches_every_monthly_release_and_dedupes_overlap() {
    let server = serve();
    let dataset = client(&server, None)
        .fetch(CachePolicy::Refresh, "2025-12-19")
        .expect("releases fetch");
    let versions: Vec<String> = dataset
        .candidate_releases
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(versions, ["26.0.1", "26.0.2", "26.0.3"]);
    // 3 releases x 150 rows, minus the 50 ids each later release repeats.
    assert_eq!(dataset.candidate.len(), 300 + 50);
    let repeated = dataset
        .candidate
        .iter()
        .find(|event| event.id == "150")
        .expect("event 150");
    assert_eq!(
        repeated.release.as_deref(),
        Some("26.0.2"),
        "later release wins"
    );
    assert_eq!(repeated.best, 12);
    // zip + 3 releases + one 404 probe for 26.0.4
    assert_eq!(dataset.http_requests, 5);
}

#[test]
fn api_mode_pages_from_zero_and_serves_repeat_runs_from_the_cache() {
    let server = serve();
    let cache = scratch("api");
    let first = client(&server, Some(&cache))
        .fetch_api("token", "2025-12-19", CachePolicy::PreferCache)
        .expect("api fetch");
    assert_eq!(first.candidate_releases.len(), usize::from(PUBLISHED));
    assert_eq!(
        first.candidate.len(),
        350,
        "page 0 included and overlap deduped"
    );
    assert_eq!(first.ged.len(), 3);
    // GED 1 page + 3 releases x 2 pages + the 26.0.4 probe.
    assert_eq!(first.http_requests, 1 + 6 + 1);

    let hits_after_first = server.hits.load(Ordering::SeqCst);
    let second = client(&server, Some(&cache))
        .fetch_api("token", "2025-12-19", CachePolicy::PreferCache)
        .expect("cached api fetch");
    assert_eq!(
        second.http_requests, 0,
        "a repeat run inside the TTL sends nothing"
    );
    assert_eq!(server.hits.load(Ordering::SeqCst), hits_after_first);
    assert_eq!(second.candidate, first.candidate);
    assert_eq!(second.ged, first.ged);
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
fn refresh_ignores_the_cache_and_offline_never_touches_the_network() {
    let server = serve();
    let cache = scratch("refresh");
    let warm = client(&server, Some(&cache))
        .fetch_api("token", "2025-12-19", CachePolicy::PreferCache)
        .expect("warm the cache");
    let refreshed = client(&server, Some(&cache))
        .fetch_api("token", "2025-12-19", CachePolicy::Refresh)
        .expect("refresh");
    assert_eq!(refreshed.http_requests, warm.http_requests);

    let before = server.hits.load(Ordering::SeqCst);
    let offline = client(&server, Some(&cache))
        .fetch_api("token", "2025-12-19", CachePolicy::Offline)
        .expect("offline reads the cache");
    assert_eq!(offline.candidate, warm.candidate);
    assert_eq!(server.hits.load(Ordering::SeqCst), before);

    let empty = scratch("offline-empty");
    let miss = client(&server, Some(&empty)).fetch_api("token", "2025-12-19", CachePolicy::Offline);
    assert!(matches!(miss, Err(Error::OfflineMiss(_))));
    let _ = std::fs::remove_dir_all(cache);
    let _ = std::fs::remove_dir_all(empty);
}

#[test]
fn a_window_starting_after_the_newest_release_fetches_no_candidates() {
    let server = serve();
    let dataset = client(&server, None)
        .fetch_api("token", "2026-06-01", CachePolicy::Refresh)
        .expect("api fetch");
    assert_eq!(dataset.candidate_releases.len(), 0);
    assert_eq!(dataset.candidate.len(), 0);
}

#[test]
fn ged_is_skipped_for_windows_after_2025_and_reaches_a_year_back_otherwise() {
    let server = serve();
    let after = client(&server, None)
        .fetch_api("token", "2026-03-01", CachePolicy::Refresh)
        .expect("api fetch");
    assert!(after.ged.is_empty(), "GED ends with 2025");
    let seen = server.targets.lock().expect("target log lock").join("\n");
    assert!(!seen.contains("/26.1"), "no GED request: {seen}");

    client(&server, None)
        .fetch_api("token", "2025-12-19", CachePolicy::Refresh)
        .expect("api fetch");
    let seen = server.targets.lock().expect("target log lock").join("\n");
    assert!(
        seen.contains("/26.1?") && seen.contains("StartDate=2024-12-01"),
        "events that began up to a year earlier still end in the window: {seen}"
    );

    let csv = client(&server, None)
        .fetch(CachePolicy::Refresh, "2026-03-01")
        .expect("csv fetch");
    assert_eq!(csv.ged.len(), 0);
    let seen = server.targets.lock().expect("target log lock").join("\n");
    assert!(!seen.contains("ged261"), "no GED archive download: {seen}");
}

#[test]
fn a_malformed_start_date_is_rejected() {
    let server = serve();
    let result = client(&server, None).fetch_api("token", "soon", CachePolicy::Refresh);
    assert!(matches!(result, Err(Error::Decode(_))));
}
