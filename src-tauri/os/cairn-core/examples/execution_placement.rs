//! Deterministic placement benchmark; all policy decisions use the production dispatcher.
#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(error) = cairn_core::internal::fleet::placement_sim::run_cli(&args).await {
        eprintln!("execution-placement: {error}");
        std::process::exit(1);
    }
}
