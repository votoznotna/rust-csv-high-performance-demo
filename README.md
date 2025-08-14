# Rust CSV High-Performance Demo (macOS + VS Code)

This project contains two Rust binaries:

- **csv-biggen** – generates very large CSV files quickly (streamed, optional sharding and gzip).
- **fast-csv-agg** – processes a CSV using **Polars** (Arrow) for ultra-fast group-bys and aggregations.

> Works great on macOS with Visual Studio Code.

---

## 1) Prereqs (macOS)

1. Install Command Line Tools (for Clang/LLVM):  
   ```bash
   xcode-select --install
   ```
2. Install Rust toolchain (stable):  
   ```bash
   curl https://sh.rustup.rs -sSf | sh
   source "$HOME/.cargo/env"
   rustup update stable
   ```
3. (Optional) Install VS Code + Rust extensions:  
   - Extensions: **rust-analyzer**, **CodeLLDB**, **Even Better TOML**.

---

## 2) Build (Release mode for speed)

```bash
cargo build --release
```

The binaries will be in `target/release/`:

- `target/release/csv-biggen`
- `target/release/fast-csv-agg`

---

## 3) Generate BIG CSV data

### Single large CSV (streamed to disk)

```bash
./target/release/csv-biggen   --rows 50000000   --out big.csv   --seed 42
```

### Parallel sharded output (fastest path)

```bash
./target/release/csv-biggen   --rows 100000000   --out out-shards   --shards 16   --seed 42
```

This produces `out-shards/part-00000.csv` ... `part-00015.csv`.

### Optional: gzip shards

```bash
./target/release/csv-biggen   --rows 100000000   --out out-gz   --shards 16   --gzip   --seed 42
```

---

## 4) Run fast analytics with Polars

For a single big CSV:

```bash
./target/release/fast-csv-agg   --input big.csv   --group-col event   --value-col amount   --user-col user_id   --topk 20
```

For a specific subset (filter rows where `event=checkout`):

```bash
./target/release/fast-csv-agg   --input big.csv   --filter 'event=checkout'
```

Output files are written to `out/`:

- `out/distinct_users.csv`  
- `out/topk_groups.csv`

---

## 5) Tips

- Always build with `--release` for performance.
- Set threads for Polars (defaults to all cores):  
  ```bash
  POLARS_MAX_THREADS=$(sysctl -n hw.ncpu) ./target/release/fast-csv-agg --input big.csv
  ```
- Generate and analyze **shards** independently if you want to scale horizontally.
- For merging shards later:  
  ```bash
  (head -n 1 out-shards/part-00000.csv && tail -n +2 -q out-shards/part-*.csv) > merged.csv
  ```

---

## 6) Open in VS Code

```bash
code .
```
- `src/bin/csv_biggen.rs` – generator binary
- `src/bin/fast_csv_agg.rs` – analytics binary
- Edit, run, and debug with rust-analyzer and CodeLLDB.
