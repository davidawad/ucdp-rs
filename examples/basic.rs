use ucdp::{CachePolicy, Client};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new()?;
    let dataset = client.fetch(CachePolicy::PreferCache, "2025-12-19")?;
    println!(
        "GED events: {}; Candidate events: {}",
        dataset.ged.len(),
        dataset.candidate.len()
    );
    Ok(())
}
