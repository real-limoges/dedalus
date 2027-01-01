//! CLI entry point: one `clap` subcommand per operation.

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use dedalus::analytics::{AnalyticsConfig, AnalyticsStats};
use dedalus::extract::{ExtractJob, run_extract_job};
use dedalus::infobox_tables::{InfoboxConfig, InfoboxStats};
use dedalus::load::{LoadConfig, LoadStats};
use dedalus::stats::ExtractionStats;
use std::fs;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;
use tracing::{Level, error, info};
use tracing_subscriber::FmtSubscriber;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(name = "dedalus")]
#[command(
    about = "Extract Wikipedia dumps into graph CSVs, article content, analytics, and DuckDB"
)]
struct Cli {
    /// Verbosity level (-v, -vv, -vvv)
    #[arg(short, long, action = clap::ArgAction::Count, global = true)]
    verbose: u8,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Download one dated multistream dump and its index, verified by SHA-1
    Download(DownloadArgs),
    /// Extract a Wikipedia dump into CSV files and content.jsonl
    Extract(ExtractArgs),
    /// Compute graph analytics (PageRank, communities, degree) into analytics.csv
    Analytics(AnalyticsArgs),
    /// Flatten infoboxes from content.jsonl into infobox_fields.csv and infobox_field_targets.csv
    Infoboxes(InfoboxesArgs),
    /// Load the CSVs and analytics.csv into a DuckDB database file
    Load(LoadArgs),
    /// Run the full pipeline: extract, analytics, load
    Pipeline(PipelineArgs),
    /// Show output directory statistics
    Stats(StatsArgs),
    /// Open the interactive TUI to configure and monitor runs
    Tui,
}

#[derive(Args)]
struct DownloadArgs {
    /// Directory to download the dump and index into
    #[arg(short, long)]
    output: String,

    /// Dump date (YYYYMMDD); defaults to the release latest/ points at
    #[arg(long)]
    date: Option<dedalus::download::DumpDate>,

    /// Mirror base URL, ending in `/`, to use instead of the built-in list
    #[arg(long)]
    mirror: Option<String>,
}

#[derive(Args)]
struct ExtractArgs {
    /// Path to the Wikipedia dump file (.xml.bz2)
    #[arg(short, long)]
    input: String,

    /// Output directory for generated files
    #[arg(short, long)]
    output: String,

    /// Read only this many pages from the start of the dump (for testing)
    #[arg(long)]
    limit: Option<u64>,

    /// Run without writing any output files
    #[arg(long, conflicts_with = "resume")]
    dry_run: bool,

    /// Resume from last checkpoint if available
    #[arg(long)]
    resume: bool,

    /// Rebuild the index cache instead of loading it
    #[arg(long)]
    no_cache: bool,

    /// Pages per extraction chunk; a checkpoint is saved after each chunk
    #[arg(long, default_value_t = dedalus::config::CHECKPOINT_INTERVAL, value_parser = at_least_one)]
    checkpoint_interval: u32,

    /// Clear existing checkpoint and outputs before starting
    #[arg(long)]
    clean: bool,

    /// Path to multistream index file (.txt.bz2) for parallel parsing
    #[arg(long)]
    multistream_index: Option<String>,
}

#[derive(Args)]
struct AnalyticsArgs {
    /// Directory containing Dedalus CSV output files
    #[arg(short, long)]
    output: String,

    /// Maximum number of PageRank iterations
    #[arg(long, default_value_t = dedalus::config::PAGERANK_ITERATIONS)]
    pagerank_iterations: u32,

    /// PageRank damping factor, between 0 and 1
    #[arg(
        long,
        default_value_t = dedalus::config::PAGERANK_DAMPING,
        value_parser = dedalus::analytics::parse_damping
    )]
    damping: f64,
}

#[derive(Args)]
struct InfoboxesArgs {
    /// The dump index.cache was built from; the cache is checked against it
    #[arg(short, long)]
    input: String,

    /// Output directory holding content.jsonl, nodes.csv and index.cache
    #[arg(short, long)]
    output: String,
}

#[derive(Args)]
struct LoadArgs {
    /// Directory containing Dedalus CSV output files
    #[arg(short, long)]
    output: String,

    /// DuckDB database file (relative paths are inside the output directory)
    #[arg(long, default_value = dedalus::load::DEFAULT_DB_FILE)]
    db_path: String,

    /// Replace the database if it already exists
    #[arg(long)]
    clean: bool,
}

#[derive(Args)]
struct PipelineArgs {
    /// Path to the Wikipedia dump file (.xml.bz2)
    #[arg(short, long)]
    input: String,

    /// Output directory for generated files
    #[arg(short, long)]
    output: String,

    /// Read only this many pages from the start of the dump (for testing)
    #[arg(long)]
    limit: Option<u64>,

    /// Resume from last checkpoint if available
    #[arg(long)]
    resume: bool,

    /// Rebuild the index cache instead of loading it
    #[arg(long)]
    no_cache: bool,

    /// Pages per extraction chunk; a checkpoint is saved after each chunk
    #[arg(long, default_value_t = dedalus::config::CHECKPOINT_INTERVAL, value_parser = at_least_one)]
    checkpoint_interval: u32,

    /// Clear existing outputs before starting
    #[arg(long)]
    clean: bool,

    /// Skip analytics computation
    #[arg(long)]
    no_analytics: bool,

    /// Skip flattening infoboxes
    #[arg(long)]
    no_infoboxes: bool,

    /// Skip loading into DuckDB
    #[arg(long)]
    no_load: bool,

    /// DuckDB database file, replaced on every run (relative paths are inside the output directory)
    #[arg(long, default_value = dedalus::load::DEFAULT_DB_FILE)]
    db_path: String,

    /// Path to multistream index file (.txt.bz2) for parallel parsing
    #[arg(long)]
    multistream_index: Option<String>,
}

#[derive(Args)]
struct StatsArgs {
    /// Output directory to inspect
    #[arg(short, long, default_value = "output")]
    output: String,
}

fn at_least_one(s: &str) -> Result<u32, String> {
    match s.parse::<u32>() {
        Ok(n) if n >= 1 => Ok(n),
        Ok(_) => Err("must be at least 1".to_string()),
        Err(e) => Err(e.to_string()),
    }
}

fn run_download(args: DownloadArgs) -> Result<()> {
    let mirrors = match args.mirror {
        Some(mirror) => vec![mirror],
        None => dedalus::download::MIRRORS
            .iter()
            .map(|mirror| mirror.to_string())
            .collect(),
    };
    let job = dedalus::download::DownloadJob {
        output_dir: args.output.into(),
        date: match args.date {
            Some(date) => dedalus::download::DateChoice::On(date),
            None => dedalus::download::DateChoice::Latest,
        },
        mirrors,
    };
    let downloaded = dedalus::download::run_download(&job)?;

    println!();
    println!("=== Download Summary ===");
    println!("Dump date: {}", downloaded.date);
    println!("Dump:      {}", downloaded.dump.display());
    println!("Index:     {}", downloaded.index.display());
    println!();
    println!("Both match Wikimedia's SHA-1 list. Run:");
    println!(
        "  dedalus pipeline -i {} -o output/ -v",
        downloaded.dump.display()
    );
    Ok(())
}

fn run_extract(args: ExtractArgs) -> Result<()> {
    let mode = if args.dry_run {
        dedalus::extract::JobMode::DryRun
    } else if args.resume {
        dedalus::extract::JobMode::Resume
    } else {
        dedalus::extract::JobMode::Fresh
    };
    let job = ExtractJob {
        input: args.input,
        output: args.output,
        limit: args.limit,
        mode,
        no_cache: args.no_cache,
        clean: args.clean,
        checkpoint_interval: args.checkpoint_interval,
        multistream_index: match args.multistream_index {
            Some(path) => dedalus::extract::IndexChoice::At(path),
            None => dedalus::extract::IndexChoice::Detect,
        },
    };
    let stats = Arc::new(ExtractionStats::new());
    let cancel = Arc::new(AtomicBool::new(false));
    let report = run_extract_job(&job, Arc::clone(&stats), cancel, false)?;

    println!();
    println!("=== Summary ===");
    println!("Indexing time:      {:.2}s", report.indexing_secs);
    println!("Extraction time:    {:.2}s", report.extraction_secs);
    println!(
        "Total time:         {:.2}s",
        report.indexing_secs + report.extraction_secs
    );
    println!();
    println!("Articles processed: {}", stats.articles());
    println!("Edges extracted:    {}", stats.edges());
    println!("See also edges:     {}", stats.see_also_edges());
    println!("Blobs written:      {}", stats.blobs());
    println!("Invalid links:      {}", stats.invalid());
    println!("Categories found:   {}", stats.categories());
    println!("Category edges:     {}", stats.category_edges());
    println!("Infoboxes found:    {}", stats.infoboxes());
    println!("Images found:       {}", stats.images());
    println!("External links:     {}", stats.external_links());

    Ok(())
}

fn run_analytics(args: AnalyticsArgs) -> Result<()> {
    let config = AnalyticsConfig {
        output_dir: args.output,
        pagerank_iterations: args.pagerank_iterations,
        pagerank_damping: args.damping,
        ..Default::default()
    };
    let stats = dedalus::analytics::run_analytics(&config)?;

    println!();
    println!("=== Analytics Summary ===");
    print_analytics_stats(&stats);
    Ok(())
}

fn print_analytics_stats(stats: &AnalyticsStats) {
    println!("Nodes:            {}", stats.node_count);
    println!("Edges:            {}", stats.edge_count);
    println!("Skipped edges:    {}", stats.skipped_edges);
    println!("Duplicate nodes:  {}", stats.duplicate_nodes);
    println!(
        "PageRank:         {} iterations, residual {:.2e}",
        stats.pagerank_iterations_run, stats.pagerank_residual
    );
    println!("Communities:      {}", stats.communities_found);
    println!("Elapsed:          {:.2}s", stats.elapsed_secs);
}

fn run_infoboxes(args: InfoboxesArgs) -> Result<()> {
    let config = InfoboxConfig {
        input: args.input,
        output_dir: args.output,
    };
    let stats = dedalus::infobox_tables::run_infoboxes(&config)?;

    println!();
    println!("=== Infobox Summary ===");
    print_infobox_stats(&stats);
    Ok(())
}

fn print_infobox_stats(stats: &InfoboxStats) {
    println!("Field rows:   {}", stats.field_rows);
    println!("Link targets: {}", stats.target_rows);
    println!("Elapsed:      {:.1}s", stats.elapsed_secs);
}

fn run_load(args: LoadArgs) -> Result<()> {
    let config = LoadConfig {
        output_dir: args.output,
        db_path: args.db_path,
        replace: args.clean,
    };
    let stats = dedalus::load::run_load(&config)?;

    println!();
    println!("=== Load Summary ===");
    print_load_stats(&stats);
    Ok(())
}

fn print_load_stats(stats: &LoadStats) {
    println!("Database:         {}", stats.db_path.display());
    for (table, rows) in &stats.tables {
        println!("  {table:<24}{rows} rows");
    }
    println!("Elapsed:          {:.2}s", stats.elapsed_secs);
}

fn run_pipeline(args: PipelineArgs) -> Result<()> {
    let overall_start = Instant::now();

    let input_path = Path::new(&args.input);
    if !input_path.exists() {
        bail!(
            "Wikipedia dump not found: {}\n\n\
             Please specify a valid dump file:\n  \
             dedalus pipeline -i path/to/dump.xml.bz2 -o output/\n\n\
             Download Wikipedia dumps from:\n  \
             https://dumps.wikimedia.org/enwiki/latest/",
            args.input
        );
    }
    let dump_size = fs::metadata(input_path)?.len();
    println!("==> Using Wikipedia dump: {}", args.input);
    println!("    Size: {}", format_size(dump_size));
    println!();

    // Extract always runs; analytics, infoboxes and load unless skipped.
    let step_count = 1
        + u32::from(!args.no_analytics)
        + u32::from(!args.no_infoboxes)
        + u32::from(!args.no_load);

    let mut step = 1;
    println!("==> Step {step}/{step_count}: Extracting Wikipedia dump...");
    println!("    Input:       {}", args.input);
    println!("    Output:      {}", args.output);
    if let Some(limit) = args.limit {
        println!("    Limit:       {} pages", limit);
    }
    println!();

    run_extract(ExtractArgs {
        input: args.input.clone(),
        output: args.output.clone(),
        limit: args.limit,
        dry_run: false,
        resume: args.resume,
        no_cache: args.no_cache,
        checkpoint_interval: args.checkpoint_interval,
        clean: args.clean,
        multistream_index: args.multistream_index.clone(),
    })
    .context("Extraction step failed")?;

    if args.no_analytics {
        println!();
        println!("==> Skipping analytics (--no-analytics)");
    } else {
        step += 1;
        println!();
        println!("==> Step {step}/{step_count}: Computing graph analytics...");
        let config = AnalyticsConfig {
            output_dir: args.output.clone(),
            ..Default::default()
        };
        let stats = dedalus::analytics::run_analytics(&config).context("Analytics step failed")?;
        println!(
            "    PageRank ({} iters), {} communities, {:.1}s",
            stats.pagerank_iterations_run, stats.communities_found, stats.elapsed_secs
        );
    }

    if args.no_infoboxes {
        println!();
        println!("==> Skipping infoboxes (--no-infoboxes)");
    } else {
        step += 1;
        println!();
        println!("==> Step {step}/{step_count}: Flattening infoboxes...");
        let config = InfoboxConfig {
            input: args.input.clone(),
            output_dir: args.output.clone(),
        };
        let stats =
            dedalus::infobox_tables::run_infoboxes(&config).context("Infobox step failed")?;
        println!(
            "    {} fields, {} link targets, {:.1}s",
            stats.field_rows, stats.target_rows, stats.elapsed_secs
        );
    }

    // The database mirrors the CSVs this run just wrote, so it is always replaced.
    let load_config = LoadConfig {
        output_dir: args.output.clone(),
        db_path: args.db_path.clone(),
        replace: true,
    };
    if args.no_load {
        println!();
        println!("==> Skipping DuckDB load (--no-load)");
    } else {
        step += 1;
        println!();
        println!("==> Step {step}/{step_count}: Loading into DuckDB...");
        let stats = dedalus::load::run_load(&load_config).context("Load step failed")?;
        println!(
            "    {} tables in {:.1}s",
            stats.tables.len(),
            stats.elapsed_secs
        );
    }

    let total_duration = overall_start.elapsed();
    println!();
    println!(
        "==> Pipeline complete! ({:.1}s)",
        total_duration.as_secs_f64()
    );
    println!("    Output:   {}", args.output);
    if !args.no_load {
        println!("    Database: {}", load_config.resolved_db_path().display());
    }
    println!();

    Ok(())
}

fn run_stats(args: StatsArgs) -> Result<()> {
    let output_dir = Path::new(&args.output);
    if !output_dir.exists() {
        bail!("Output directory does not exist: {}", args.output);
    }

    println!("==> Output Statistics");
    println!();
    println!("Directory: {}", args.output);
    println!();

    println!("CSV Files:");
    let mut csv_files: Vec<_> = fs::read_dir(output_dir)?
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_type().map(|t| t.is_file()).unwrap_or(false)
                && e.file_name().to_string_lossy().ends_with(".csv")
        })
        .collect();
    csv_files.sort_by_key(|e| e.file_name());

    if csv_files.is_empty() {
        println!("  None found");
    } else {
        for entry in &csv_files {
            let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
            println!(
                "  {} ({})",
                entry.file_name().to_string_lossy(),
                format_size(size)
            );
        }
    }
    println!();

    println!("Content:");
    let content = output_dir.join(dedalus::models::CONTENT_FILE);
    match fs::metadata(&content) {
        Ok(meta) => println!(
            "  {} ({})",
            dedalus::models::CONTENT_FILE,
            format_size(meta.len())
        ),
        Err(_) => println!("  None found"),
    }
    println!();

    let db_file = output_dir.join(dedalus::load::DEFAULT_DB_FILE);
    if let Ok(meta) = fs::metadata(&db_file) {
        println!("DuckDB:");
        println!("  Path: {}", db_file.display());
        println!("  Size: {}", format_size(meta.len()));
        println!();
    }

    let total_size = dir_size(output_dir);
    println!("Total size: {}", format_size(total_size));
    println!();

    Ok(())
}

/// Unreadable entries count as zero; symlinks are not followed, so a cycle cannot recurse.
fn dir_size(path: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .filter_map(|entry| entry.ok())
        .map(|entry| match entry.metadata() {
            Ok(meta) if meta.is_dir() => dir_size(&entry.path()),
            Ok(meta) if meta.is_file() => meta.len(),
            _ => 0,
        })
        .sum()
}

fn format_size(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * 1024;
    const GB: u64 = 1024 * 1024 * 1024;
    match bytes {
        b if b >= GB => format!("{:.1}G", b as f64 / GB as f64),
        b if b >= MB => format!("{:.1}M", b as f64 / MB as f64),
        b if b >= KB => format!("{:.1}K", b as f64 / KB as f64),
        b => format!("{}B", b),
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    // The TUI installs its own tracing subscriber, so it runs before the default is set.
    if matches!(cli.command, Commands::Tui) {
        return match dedalus::tui::run_tui() {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("TUI error: {:#}", e);
                ExitCode::FAILURE
            }
        };
    }

    let level = match cli.verbose {
        0 => Level::WARN,
        1 => Level::INFO,
        2 => Level::DEBUG,
        _ => Level::TRACE,
    };

    let subscriber = FmtSubscriber::builder()
        .with_max_level(level)
        .with_target(false)
        .finish();

    tracing::subscriber::set_global_default(subscriber).expect("Failed to set tracing subscriber");

    let result = match cli.command {
        Commands::Download(args) => run_download(args),
        Commands::Extract(args) => run_extract(args),
        Commands::Analytics(args) => run_analytics(args),
        Commands::Infoboxes(args) => run_infoboxes(args),
        Commands::Load(args) => run_load(args),
        Commands::Pipeline(args) => run_pipeline(args),
        Commands::Stats(args) => run_stats(args),
        Commands::Tui => unreachable!(),
    };

    match result {
        Ok(()) => {
            info!("Completed successfully");
            ExitCode::SUCCESS
        }
        Err(e) => {
            error!("Error: {:#}", e);
            ExitCode::FAILURE
        }
    }
}
