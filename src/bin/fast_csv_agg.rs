use anyhow::Result;
use clap::Parser;
use polars::prelude::*;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "fast-csv-agg", version, about = "Blazing-fast CSV aggregator in Rust (Polars)")]
struct Args {
    /// Input CSV path
    #[arg(short, long)]
    input: PathBuf,

    /// Output directory (CSV files will be written here)
    #[arg(short, long, default_value = "out")]
    out_dir: PathBuf,

    /// Name of the grouping column (e.g., "event")
    #[arg(long, default_value = "event")]
    group_col: String,

    /// Numeric column to aggregate (e.g., "amount")
    #[arg(long, default_value = "amount")]
    value_col: String,

    /// Column containing user id (for distinct count)
    #[arg(long, default_value = "user_id")]
    user_col: String,

    /// Top-K rows to keep when sorting by sum(value_col)
    #[arg(long, default_value_t = 20)]
    topk: usize,

    /// Optional predicate to filter rows (simple equality: col=value)
    #[arg(long)]
    filter: Option<String>,

    /// CSV delimiter (default: ,)
    #[arg(long, default_value = ",")]
    delimiter: String,
}

fn parse_filter(filter: &str) -> PolarsResult<Expr> {
    if let Some((k, v)) = filter.split_once('=') {
        Ok(col(k.trim()).eq(lit(v.trim())))
    } else {
        Err(PolarsError::ComputeError(
            "filter must be in form col=value".into(),
        ))
    }
}

fn main() -> Result<()> {
    let args = Args::parse();

    std::fs::create_dir_all(&args.out_dir)?;

    let mut reader = LazyCsvReader::new(&args.input)
    .with_has_header(true)
        .with_infer_schema_length(Some(50000))
        .finish()?;

    if let Some(f) = args.filter.as_deref() {
        let pred = parse_filter(f)?;
        reader = reader.filter(pred);
    }

    let unique_users_lf = reader.clone().select([col(&args.user_col).n_unique().alias("distinct_users")]);

    let per_group_lf = reader
    .clone()
    .group_by([col(&args.group_col)])
        .agg([
            col(&args.value_col).count().alias("count"),
            col(&args.value_col).sum().alias("sum"),
            col(&args.value_col).mean().alias("avg"),
        ])
        .sort_by_exprs(
            [col("sum")],
            SortMultipleOptions::new().with_order_descending(true),
        )
        .limit(args.topk as u32);

    let mut unique_users = unique_users_lf.collect()?;
    let mut per_group = per_group_lf.collect()?;

    let out_unique = args.out_dir.join("distinct_users.csv");
    let out_groups = args.out_dir.join("topk_groups.csv");

    {
    let mut f = std::fs::File::create(&out_unique)?;
    CsvWriter::new(&mut f).finish(&mut unique_users)?;
    }
    {
    let mut f = std::fs::File::create(&out_groups)?;
    CsvWriter::new(&mut f).finish(&mut per_group)?;
    }

    println!("== Distinct users ==");
    println!("{unique_users}");

    println!("
== Top-{} '{}' by SUM({}) ==", args.topk, args.group_col, args.value_col);
    println!("{per_group}");

    Ok(())
}
