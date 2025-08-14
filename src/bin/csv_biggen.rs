use anyhow::{Context, Result};
use clap::Parser;
use csv::WriterBuilder;
use rand::distributions::{Distribution, WeightedIndex};
use rand::Rng;
use rand_pcg::Pcg64;
use rand::SeedableRng;
use std::io::Write;
use rayon::prelude::*;
use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flate2::write::GzEncoder;
use flate2::Compression;

#[derive(Parser, Debug)]
#[command(name="csv-biggen", about="Stream-generate large CSV files quickly")]
struct Args {
    /// Total number of rows to generate
    #[arg(long, default_value_t = 10000000u64)]
    rows: u64,

    /// Output path. If shards==1 -> single file. If shards>1 -> treated as directory.
    #[arg(long, default_value = "out.csv")]
    out: PathBuf,

    /// Number of parallel shard files to write (best for throughput)
    #[arg(long, default_value_t = 1usize)]
    shards: usize,

    /// Optional gzip compression for each output file
    #[arg(long, default_value_t = false)]
    gzip: bool,

    /// Random seed for reproducibility
    #[arg(long)]
    seed: Option<u64>,

    /// Flush every N rows per shard (0 = let OS/cache decide)
    #[arg(long, default_value_t = 0u64)]
    flush_every: u64,
}

#[derive(Clone)]
struct RowGenCfg {
    start_ts: u64,
    end_ts: u64,
}

#[inline]
fn make_row<R: Rng>(rng: &mut R, cfg: &RowGenCfg) -> (u64, &'static str, u64, f64, &'static str) {
    static EVENTS: [&str; 5] = ["view", "add_to_cart", "checkout", "search", "wishlist"];
    static WEIGHTS: [u32; 5] = [55, 15, 5, 15, 10];
    static COUNTRIES: [&str; 8] = ["US", "CA", "GB", "DE", "FR", "AU", "IN", "BR"];

    thread_local! {
        static INDEX: WeightedIndex<u32> = WeightedIndex::new(WEIGHTS).unwrap();
    }

    let user_id = rng.gen_range(1..=2000000u64);

    let ev_idx = INDEX.with(|idx| idx.sample(rng));
    let event = EVENTS[ev_idx];

    let ts = rng.gen_range(cfg.start_ts..=cfg.end_ts);

    let base: f64 = rng.gen::<f64>();
    let amount = if event == "view" {
        0.0
    } else {
        (base.powf(3.5) * 250.0 * 100.0).round() / 100.0
    };

    let country = COUNTRIES[rng.gen_range(0..COUNTRIES.len())];
    (user_id, event, ts, amount, country)
}

fn write_shard(
    shard_id: usize,
    rows: u64,
    out_path: &Path,
    gzip: bool,
    seed: Option<u64>,
    flush_every: u64,
) -> Result<()> {
    let cfg = RowGenCfg {
        start_ts: unix_now() - 3600 * 24 * 365,
        end_ts: unix_now(),
    };

    let file_path = if gzip {
        if out_path.is_dir() {
            out_path.join(format!("part-{:05}.csv.gz", shard_id))
        } else {
            with_ext(out_path, &format!("part-{:05}.csv.gz", shard_id))
        }
    } else if out_path.is_dir() {
        out_path.join(format!("part-{:05}.csv", shard_id))
    } else {
        with_ext(out_path, &format!("part-{:05}.csv", shard_id))
    };

    let mut rng = match seed {
    Some(s) => Pcg64::new(s as u128 + shard_id as u128, 0),
    None => Pcg64::from_entropy(),
    };

    let file = File::create(&file_path)
        .with_context(|| format!("Failed to create {:?}", file_path))?;
    let buf = BufWriter::with_capacity(8 * 1024 * 1024, file);

    if gzip {
        let enc = GzEncoder::new(buf, Compression::fast());
        let mut wtr = WriterBuilder::new()
            .has_headers(true)
            .from_writer(enc);

        wtr.write_record(["user_id", "event", "ts", "amount", "country"])?;

        for i in 0..rows {
            let (user_id, event, ts, amount, country) = make_row(&mut rng, &cfg);
            wtr.write_record(&[
                user_id.to_string(),
                event.to_string(),
                ts.to_string(),
                format!("{:.2}", amount),
                country.to_string(),
            ])?;
            if flush_every != 0 && (i + 1) % flush_every == 0 {
                wtr.flush()?;
            }
        }
    let enc = wtr.into_inner()?;
    enc.finish()?;
    } else {
        let mut wtr = WriterBuilder::new()
            .has_headers(true)
            .from_writer(buf);

        wtr.write_record(["user_id", "event", "ts", "amount", "country"])?;

        for i in 0..rows {
            let (user_id, event, ts, amount, country) = make_row(&mut rng, &cfg);
            wtr.write_record(&[
                user_id.to_string(),
                event.to_string(),
                ts.to_string(),
                format!("{:.2}", amount),
                country.to_string(),
            ])?;
            if flush_every != 0 && (i + 1) % flush_every == 0 {
                wtr.flush()?;
            }
        }
    // wtr.flush()?; // Removed: wtr is moved above
    }
    Ok(())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_secs()
}

fn with_ext(path: &Path, suffix: &str) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy())
        .unwrap_or_else(|| "out".into());
    let mut p = parent.to_path_buf();
    p.push(format!("{}-{}", stem, suffix));
    p
}

fn main() -> Result<()> {
    let args = Args::parse();

    if args.shards == 1 {
        let parent = args
            .out
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        std::fs::create_dir_all(&parent)?;
        write_shard(0, args.rows, &args.out, args.gzip, args.seed, args.flush_every)?;
    } else {
        if !args.out.exists() {
            std::fs::create_dir_all(&args.out)?;
        } else if !args.out.is_dir() {
            anyhow::bail!("When --shards > 1, --out must be a directory (or not exist yet).");
        }

        let rows_per_shard = args.rows / args.shards as u64;
        let remainder = args.rows % args.shards as u64;

        (0..args.shards).into_par_iter().try_for_each(|shard_id| {
            let rows = if shard_id == args.shards - 1 {
                rows_per_shard + remainder
            } else {
                rows_per_shard
            };
            write_shard(
                shard_id,
                rows,
                &args.out,
                args.gzip,
                args.seed,
                args.flush_every,
            )
        })?;
    }

    Ok(())
}
