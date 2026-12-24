# ucdp-rs

Read the Uppsala Conflict Data Program's armed-conflict events from Rust: the yearly dataset and each monthly update, with no API key.

![Events and deaths by country from invented releases](docs/showcase/showcase.png)

*Real output on invented sample data; more in [docs/showcase.md](docs/showcase.md).*

Download and decode UCDP GED and GED Candidate event data with a reusable blocking Rust client.

## Install

```toml
[dependencies]
ucdp = { git = "https://github.com/davidawad/ucdp-rs", tag = "v0.1.0" }
```

## Usage

The same example is in [`examples/basic.rs`](examples/basic.rs). These public bulk files do not require an API key; the separate UCDP REST API requires a token in the `x-ucdp-access-token` header.

```rust,no_run
use ucdp::{CachePolicy, Client};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new()?.with_cache_dir("./ucdp-cache");
    // Events ending on or after 2025-12-19: GED 26.1 plus every monthly Candidate release.
    let dataset = client.fetch(CachePolicy::PreferCache, "2025-12-19")?;
    println!("GED: {} events", dataset.ged.len());
    Ok(())
}
```

`CachePolicy::Offline` reads only the optional caller-supplied cache. `Refresh` downloads fresh files, while `PreferCache` uses cached files and downloads misses. The caller owns expiry: the client reads any cached entry, so delete or sweep old files to force a refetch. The client retries HTTP 408, 429, server errors, and transport failures with exponential full jitter and honors integer `Retry-After` values.

For the API path, call `Client::fetch_api(token, start_date, policy)`. It fetches GED 26.1 (only when `start_date` is in 2025 or earlier; `StartDate` is the first day of that month one year earlier, because GED events span up to a year and the API filters on `date_start`) and every monthly Candidate version `26.0.<n>` from the month of `start_date` until the API answers 404 for a version that is not published, following the provider's zero-indexed page count (`page=0..TotalPages-1`, pagesize 100). With a cache directory each release is stored once as a compact extract, so a repeat run inside the caller's TTL sends no requests; `Dataset::http_requests` reports how many requests a call sent. The API is free, requires a token requested from the maintainer, and permits 5,000 requests per day, errors included. UCDP reported API maintenance on 2026-12-14; see the [current API docs](https://ucdp.uu.se/apidocs/).

Monthly releases overlap (an event ending in the first days of the next month is in both files). Events are deduplicated by id in `Dataset::candidate`, the later release wins, and each event's `release` names the version it came from. `Dataset::candidate_releases` lists the releases fetched, so a caller can tell how far the data reaches (`CandidateRelease::month_end`).

## Covered releases

| Data | Source | Decoding |
| --- | --- | --- |
| UCDP Georeferenced Event Dataset (GED) global 26.1 | [GED CSV archive](https://ucdp.uu.se/downloads/ged/ged261-csv.zip) | Opens `GEDEvent_v26_1.csv` in the ZIP |
| UCDP Candidate Events global, monthly 26.0.1 .. latest (26.0.10 is October 2026) | `https://ucdp.uu.se/downloads/candidateged/GEDEvent_v26_0_<n>.csv`, for example [26.0.10](https://ucdp.uu.se/downloads/candidateged/GEDEvent_v26_0_10.csv) | Parses the upstream CSV layout; one file per month, probed upward until a 404 |

Decoded rows retain: country ID and name, event end date, best fatality estimate, conflict ID, and active-year flag.

## Historical conflicts

`ucdp::history` downloads and decodes the UCDP/PRIO historical conflict releases (example: [`examples/history.rs`](examples/history.rs)). The caller names the release URL and archive member; rows come back keyed by the published column names. Downloads and extracted members are limited to 16 MiB and stay in memory.

```rust,no_run
use ucdp::history::{decode_csv, fetch_archive_member};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let csv = fetch_archive_member(
        "https://ucdp.uu.se/downloads/ucdpprio/ucdp-prio-acd-251.zip",
        "ucdp-prio-acd.csv",
    )?;
    println!("{} rows", decode_csv(&csv)?.len());
    Ok(())
}
```

## Terms

Terms reviewed 2026-11-22 against the [UCDP API documentation](https://ucdp.uu.se/apidocs/) and [UCDP Dataset Download Center](https://ucdp.uu.se/downloads/).

| Question | Finding |
| --- | --- |
| Automated access allowed? | Yes. UCDP describes programmatic and bulk access; REST API use requires an issued token. The API was under maintenance on 2026-12-14. |
| Redistribution of data | Yes, the datasets are CC BY 4.0 and may be used and redistributed. |
| Attribution required? | Yes. Cite the publications listed with each dataset. GED 26.1 asks for Davies et al. (2026) and Sundberg & Melander (2013); Candidate asks for Hegre et al. (2020). |
| Rate limits | REST API quota is 5,000 requests per day (errors count). No limit is stated for the bulk download files. |

## Tests

Offline tests use synthesized rows with the upstream GED and Candidate CSV column layout, plus a local HTTP server (`tests/releases.rs`) that checks release discovery, zero-indexed paging, overlap deduplication and cache reuse without the network. The ignored live tests download the public releases and call the token-gated API.

```sh
cargo test
cargo test -- --ignored
```

## Related crates

No crate on crates.io covers UCDP. Checked on crates.io 2026-12-24.

## License

GPL-3.0-or-later; see [LICENSE](LICENSE). Unofficial: see [NOT-AFFILIATED.md](NOT-AFFILIATED.md).
