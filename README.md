# logpulse

![logpulse terminal banner](docs/logpulse-header.svg)

**A blazing-fast, low-memory Rust CLI for searching massive `.log`, `.csv`, and `.gz` files across all CPU cores.**

[![Rust](https://img.shields.io/badge/Rust-2021-orange?logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![CI](https://github.com/THAZEEM-MD/logpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/THAZEEM-MD/logpulse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

⚡ [How it works](#how-it-works) · 🛠️ [Build & install](#build-and-install) · 🚀 [Usage examples](#usage-examples) · 🎛️ [CLI options](#cli-options) · 📂 [Project layout](#project-layout)

## How it works

`logpulse` streams input files in configurable `10,000`-line chunks using `BufReader` instead of loading the entire file into memory. Each chunk is searched in parallel across every CPU core with `rayon` and SIMD-accelerated matching (`memchr::memmem` / `regex::bytes`), written through `BufWriter`, and immediately cleared from RAM so memory stays low even on 5 GB+ files.

| Capability | Implementation |
| --- | --- |
| ⚡ **Multi-core SIMD speed** | Parallel batch filtering with `rayon` + `memchr::memmem` and byte-level `regex` |
| 🧠 **Constant low RAM** | Streams raw bytes (`read_until(b'\n')`) in batches and clears each batch after writing |
| 🗜️ **Auto `.gz` support** | Detects gzip magic bytes (`0x1f 0x8b`) automatically on both files and piped `stdin` |
| 🔍 **Rich search flags** | Supports `-i` ignore-case, `-r` regex, `-v` invert match, `-n` line numbers, and `-C` context lines |
| 🛡️ **Binary-safe on Linux** | Never crashes on corrupted or invalid UTF-8 bytes in real-world production logs |
| 🔗 **Unix pipeline ready** | Streams `stdin` → `stdout` cleanly while sending live progress and summaries to `stderr` |

```mermaid
flowchart LR
    In["Input (.log / .csv / .gz / stdin)"] --> Gz["Auto Gzip Detector<br/>(MultiGzDecoder)"]
    Gz --> Reader["BufReader<br/>10,000-line raw byte batches"]
    Reader --> Rayon["Rayon Parallel Pool<br/>SIMD memmem / regex::bytes"]
    Rayon --> Emit["ContextEmitter<br/>(-n line numbers, -C context)"]
    Emit --> Writer["BufWriter<br/>(output file / stdout)"]
```

### Terminal preview

```text
$ ./target/release/logpulse -f test.log -q "ERROR" -o errors.log
logpulse finished!
  Lines scanned : 100000
  Matches found : 16774
  Output file   : errors.log
  Time taken    : 0.021s (392.1 MB/s)
```

## Build and install

Requires Rust (`cargo`). On Linux/macOS:

```bash
git clone https://github.com/THAZEEM-MD/logpulse.git
cd logpulse
cargo build --release
```

Run the built-in test suite:

```bash
cargo test
```

*(Optional)* Install `logpulse` globally into `~/.cargo/bin`:

```bash
cargo install --path .
```

## Usage examples

### 1. Generate a 100,000-line sample log and test immediately

```bash
python3 scripts/make_test_log.py
./target/release/logpulse -f test.log -q "ERROR" -o errors.log
```

### 2. Case-insensitive regex with line numbers and 2 lines of context

```bash
./target/release/logpulse -f server.log -q "status=(500|502|503)" -r -i -n -C 2 -o failures.log
```

### 3. Exclude noisy `INFO` lines (`-v` invert match)

```bash
./target/release/logpulse -f test.log -q "INFO" -v -o non_info.log
```

### 4. Search compressed `.gz` logs directly

```bash
./target/release/logpulse -f /var/log/syslog.1.gz -q "ERROR" -o syslog_errors.log
```

### 5. Use in a Linux pipeline (`stdin` → `stdout`)

```bash
cat test.log | ./target/release/logpulse -q "ERROR" -n | head -n 5
```

## CLI options

| Flag | Short | Description | Default |
| --- | --- | --- | --- |
| `--file` | `-f` | Input file path (plain text or `.gz`). Omit or `-` for `stdin` | `stdin` |
| `--query` | `-q` | Text or regex pattern to search for | *(required)* |
| `--output` | `-o` | Output file path, or `-` for `stdout` | `output.txt` (file) / `stdout` (`stdin`) |
| `--ignore-case` | `-i` | Case-insensitive matching | `false` |
| `--regex` | `-r` | Treat `--query` as a regular expression | `false` |
| `--invert-match` | `-v` | Output lines that do **not** match | `false` |
| `--line-number` | `-n` | Prefix output lines with 1-based line numbers | `false` |
| `--context` | `-C` | Include `N` lines before and after each match | `0` |
| `--batch-size` | | Number of lines per parallel batch | `10000` |
| `--no-progress` | | Disable live progress updates on `stderr` | `false` |

## Project layout

```text
logpulse/
├── .github/workflows/ci.yml   # GitHub Actions CI (cargo test + release build)
├── docs/logpulse-header.svg   # Terminal banner SVG
├── scripts/make_test_log.py   # 100,000-line dummy log generator
├── src/main.rs                # Streaming engine, CLI, and 10 unit tests
├── Cargo.toml                 # Dependencies (clap, rayon, anyhow, memchr, regex, flate2)
├── LICENSE                    # MIT License
└── README.md
```
