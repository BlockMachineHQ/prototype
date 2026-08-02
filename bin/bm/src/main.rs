#[cfg(all(
    feature = "jemalloc",
    not(any(target_env = "msvc", target_os = "freebsd"))
))]
use jemallocator::Jemalloc;

#[cfg(all(
    feature = "jemalloc",
    not(any(target_env = "msvc", target_os = "freebsd"))
))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

mod cli;

use clap::Parser;

fn init_tracing() {
    use tracing_subscriber::EnvFilter;
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let vote_configured = std::env::var("RUST_LOG")
        .map(|value| value.contains("solana_vote_program"))
        .unwrap_or(false);
    if !vote_configured {
        filter = filter.add_directive(
            "solana_vote_program=error"
                .parse()
                .expect("static directive parses"),
        );
    }
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let shutdown = bm_atc::ShutdownToken::new();
    let signal_shutdown = shutdown.clone();
    ctrlc::set_handler(move || signal_shutdown.request())?;

    let _ = dotenvy::dotenv();
    init_tracing();
    tracing::info!(
        allocator = if cfg!(all(
            feature = "jemalloc",
            not(any(target_env = "msvc", target_os = "freebsd"))
        )) {
            "jemalloc"
        } else {
            "system"
        },
        "memory allocator selected",
    );

    let config = cli::CliArgs::parse().into_atc_config()?;
    match bm_atc::run(config, shutdown) {
        Ok(bm_atc::RunOutcome::Shutdown | bm_atc::RunOutcome::CleanHalt) => Ok(()),
        Err(error) => {
            tracing::error!(%error, "ATC process composition failed");
            Err(error.into())
        }
    }
}
