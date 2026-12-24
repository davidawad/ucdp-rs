use ucdp::{CachePolicy, Client};

#[test]
#[ignore = "downloads the current public UCDP GED and Candidate bulk releases"]
fn current_bulk_releases_decode() {
    let dataset = Client::new()
        .expect("client builds")
        .fetch(CachePolicy::Refresh, "2025-12-19")
        .expect("UCDP releases download and decode");
    assert_ne!(dataset.ged.len(), 0);
    assert_ne!(dataset.candidate.len(), 0);
    eprintln!(
        "LIVE_EVIDENCE GED events={} Candidate events={}",
        dataset.ged.len(),
        dataset.candidate.len()
    );
}

#[test]
#[ignore = "calls the token-gated UCDP API; needs UCDP_ACCESS_TOKEN"]
fn api_returns_every_candidate_row() {
    let token = std::env::var("UCDP_ACCESS_TOKEN").expect("UCDP_ACCESS_TOKEN set");
    let dataset = Client::new()
        .expect("client builds")
        .fetch_api(&token, "2025-12-01", CachePolicy::Refresh)
        .expect("UCDP API pages fetch and decode");
    let mut ids: Vec<&str> = dataset
        .candidate
        .iter()
        .map(|event| event.id.as_str())
        .collect();
    let fetched = ids.len();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), fetched, "no page fetched twice");
    assert!(
        dataset.candidate_releases.len() >= 10,
        "26.0.1 through 26.0.10 are published"
    );
    // Release 26.0.1 publishes 1,727 events; a skipped first page would leave 1,627 of them.
    let first = dataset
        .candidate
        .iter()
        .filter(|event| event.release.as_deref() == Some("26.0.1"))
        .count();
    assert!(first > 1_600, "first page of 26.0.1 included, got {first}");
    eprintln!(
        "LIVE_EVIDENCE api GED events={} Candidate events={fetched}",
        dataset.ged.len()
    );
}
