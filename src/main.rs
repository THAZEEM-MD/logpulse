use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::Parser;
use flate2::read::MultiGzDecoder;
use memchr::memmem;
use rayon::prelude::*;
use regex::bytes::RegexBuilder;

/// Default number of lines read into memory at one time.
const DEFAULT_BATCH_SIZE: usize = 10_000;

/// Fast, low-memory CLI tool for searching large log and CSV files.
#[derive(Parser, Debug)]
#[command(name = "logpulse", version, about)]
struct Args {
    /// Path to the input file (plain text or .gz). Omit or use "-" to read from stdin.
    #[arg(short, long)]
    file: Option<PathBuf>,

    /// Text or regex pattern to search for (e.g., "ERROR" or "status=(500|502)")
    #[arg(short, long)]
    query: String,

    /// Path to the output file. Use "-" for stdout.
    /// Defaults to "output.txt" when reading a file, or stdout when reading from stdin.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// Perform case-insensitive matching
    #[arg(short = 'i', long)]
    ignore_case: bool,

    /// Treat --query as a regular expression
    #[arg(short = 'r', long)]
    regex: bool,

    /// Invert the match (output lines that do NOT match --query)
    #[arg(short = 'v', long)]
    invert_match: bool,

    /// Prefix each output line with its 1-based line number
    #[arg(short = 'n', long)]
    line_number: bool,

    /// Print N lines of context before and after each match
    #[arg(short = 'C', long, default_value_t = 0)]
    context: usize,

    /// Number of lines to read and filter per parallel batch
    #[arg(long, default_value_t = DEFAULT_BATCH_SIZE)]
    batch_size: usize,

    /// Disable live progress updates on stderr
    #[arg(long)]
    no_progress: bool,
}

/// Runtime options passed to the streaming search engine.
#[derive(Debug, Clone)]
struct SearchConfig {
    invert_match: bool,
    line_number: bool,
    context: usize,
    batch_size: usize,
}

/// Summary statistics returned after scanning a stream.
#[derive(Debug, Clone)]
struct SearchStats {
    total_lines: usize,
    total_matches: usize,
    bytes_scanned: u64,
    elapsed: Duration,
}

/// Byte-level matcher supporting fast SIMD literal search and regex search.
/// Operating on raw bytes (`&[u8]`) avoids UTF-8 crashes on real-world logs.
enum Matcher {
    /// SIMD-accelerated literal substring finder (case-sensitive).
    Literal(memmem::Finder<'static>),
    /// Compiled byte-level regular expression (used for `--regex` and `--ignore-case`).
    Regex(regex::bytes::Regex),
}

impl Matcher {
    fn new(query: &str, use_regex: bool, ignore_case: bool) -> Result<Self> {
        if use_regex {
            let re = RegexBuilder::new(query)
                .case_insensitive(ignore_case)
                .build()
                .with_context(|| format!("Invalid regular expression '{query}'"))?;
            Ok(Self::Regex(re))
        } else if ignore_case {
            // Escape literal text and let the regex engine's SIMD prefilter handle case folding.
            let escaped = regex::escape(query);
            let re = RegexBuilder::new(&escaped)
                .case_insensitive(true)
                .build()
                .with_context(|| format!("Failed to compile case-insensitive query '{query}'"))?;
            Ok(Self::Regex(re))
        } else {
            Ok(Self::Literal(
                memmem::Finder::new(query.as_bytes()).into_owned(),
            ))
        }
    }

    #[inline]
    fn is_match(&self, line: &[u8]) -> bool {
        match self {
            Self::Literal(finder) => finder.find(line).is_some(),
            Self::Regex(re) => re.is_match(line),
        }
    }
}

/// Tracks cross-batch context lines (`-C`) so matches near batch boundaries
/// behave identically to GNU `grep -C` without holding the whole file in RAM.
struct ContextEmitter {
    /// Ring buffer holding at most `context` unemitted preceding lines.
    before_ring: VecDeque<(usize, Vec<u8>)>,
    /// Number of trailing context lines still to emit after the last match.
    after_remaining: usize,
    /// 1-based line number of the most recently written line (for `--` separators).
    last_emitted_line: Option<usize>,
}

impl ContextEmitter {
    fn new(context: usize) -> Self {
        Self {
            before_ring: VecDeque::with_capacity(context + 1),
            after_remaining: 0,
            last_emitted_line: None,
        }
    }

    /// Writes a single line, optionally prefixed with its 1-based line number.
    fn write_line<W: Write>(
        writer: &mut W,
        line_num: usize,
        line: &[u8],
        separator: u8,
        show_line_number: bool,
    ) -> Result<()> {
        if show_line_number {
            write!(writer, "{line_num}{}", separator as char)
                .context("Failed to write line number to output")?;
        }
        writer
            .write_all(line)
            .context("Failed to write line to output")?;
        writer
            .write_all(b"\n")
            .context("Failed to write newline to output")?;
        Ok(())
    }

    /// Filters a batch in parallel with `rayon`, writes matching (and context) lines,
    /// and clears the batch vector to keep RAM usage low.
    fn process_batch<W: Write>(
        &mut self,
        batch: &mut Vec<Vec<u8>>,
        batch_start_line: usize,
        matcher: &Matcher,
        config: &SearchConfig,
        writer: &mut W,
    ) -> Result<usize> {
        // 1. Evaluate every line in this batch across all CPU cores in parallel.
        let invert = config.invert_match;
        let flags: Vec<bool> = batch
            .par_iter()
            .map(|line| matcher.is_match(line) ^ invert)
            .collect();

        let mut batch_matches = 0;

        // 2. Fast path when no context lines are requested.
        if config.context == 0 {
            for (idx, (line, &matched)) in batch.iter().zip(flags.iter()).enumerate() {
                if matched {
                    batch_matches += 1;
                    let line_num = batch_start_line + idx;
                    Self::write_line(writer, line_num, line, b':', config.line_number)?;
                }
            }
            batch.clear();
            return Ok(batch_matches);
        }

        // 3. Context-aware path: drain `batch` to move buffers without extra cloning.
        let context = config.context;
        for (idx, (line, matched)) in batch.drain(..).zip(flags.into_iter()).enumerate() {
            let line_num = batch_start_line + idx;

            if matched {
                batch_matches += 1;

                // Flush buffered lines immediately preceding this match.
                while let Some((prev_num, prev_line)) = self.before_ring.pop_front() {
                    if let Some(last) = self.last_emitted_line {
                        if prev_num > last + 1 {
                            writer
                                .write_all(b"--\n")
                                .context("Failed to write context separator")?;
                        }
                    }
                    Self::write_line(writer, prev_num, &prev_line, b'-', config.line_number)?;
                    self.last_emitted_line = Some(prev_num);
                }

                // Emit a group separator if there is a gap since the last emitted line.
                if let Some(last) = self.last_emitted_line {
                    if line_num > last + 1 {
                        writer
                            .write_all(b"--\n")
                            .context("Failed to write context separator")?;
                    }
                }

                // Emit the matching line itself.
                Self::write_line(writer, line_num, &line, b':', config.line_number)?;
                self.last_emitted_line = Some(line_num);
                self.after_remaining = context;
            } else if self.after_remaining > 0 {
                // Emit trailing context line following a previous match.
                Self::write_line(writer, line_num, &line, b'-', config.line_number)?;
                self.last_emitted_line = Some(line_num);
                self.after_remaining -= 1;
            } else {
                // Keep only the most recent `context` unemitted lines.
                if self.before_ring.len() == context {
                    self.before_ring.pop_front();
                }
                self.before_ring.push_back((line_num, line));
            }
        }

        Ok(batch_matches)
    }
}

/// Wraps any `Read` in a buffered reader and transparently decompresses gzip streams
/// when the gzip magic bytes (`0x1f, 0x8b`) are detected.
fn wrap_reader<R: Read + 'static>(raw: R) -> Result<Box<dyn BufRead>> {
    let mut buf_reader = BufReader::with_capacity(64 * 1024, raw);
    let is_gzip = {
        let header = buf_reader
            .fill_buf()
            .context("Failed to inspect input stream header")?;
        header.len() >= 2 && header[0] == 0x1f && header[1] == 0x8b
    };

    if is_gzip {
        Ok(Box::new(BufReader::with_capacity(
            64 * 1024,
            MultiGzDecoder::new(buf_reader),
        )))
    } else {
        Ok(Box::new(buf_reader))
    }
}

/// Opens the input file (or `stdin` when omitted or `"-"`) with automatic gzip support.
fn open_input(file: Option<&Path>) -> Result<Box<dyn BufRead>> {
    match file {
        None => wrap_reader(io::stdin()),
        Some(path) if path.as_os_str() == "-" => wrap_reader(io::stdin()),
        Some(path) => {
            let f = File::open(path)
                .with_context(|| format!("Could not open input file '{}'", path.display()))?;
            wrap_reader(f)
        }
    }
}

/// Opens the output destination and returns `(writer, display_label, is_stdout)`.
fn open_output(
    output: Option<&Path>,
    reading_stdin: bool,
) -> Result<(BufWriter<Box<dyn Write>>, String, bool)> {
    let use_stdout = match output {
        Some(path) if path.as_os_str() == "-" => true,
        None if reading_stdin => true,
        _ => false,
    };

    if use_stdout {
        let stdout: Box<dyn Write> = Box::new(io::stdout());
        return Ok((
            BufWriter::with_capacity(64 * 1024, stdout),
            "stdout".to_string(),
            true,
        ));
    }

    let path = output.unwrap_or_else(|| Path::new("output.txt"));
    let file = File::create(path)
        .with_context(|| format!("Could not create output file '{}'", path.display()))?;
    Ok((
        BufWriter::with_capacity(64 * 1024, Box::new(file)),
        path.display().to_string(),
        false,
    ))
}

/// Streams through `reader` in batches, filters each batch in parallel, and writes matches.
fn search_stream<R: BufRead, W: Write>(
    mut reader: R,
    writer: &mut W,
    matcher: &Matcher,
    config: &SearchConfig,
    show_progress: bool,
) -> Result<SearchStats> {
    if config.batch_size == 0 {
        bail!("--batch-size must be at least 1");
    }

    let start_time = Instant::now();
    let mut last_progress = Instant::now();

    let mut batch: Vec<Vec<u8>> = Vec::with_capacity(config.batch_size);
    let mut line_buf: Vec<u8> = Vec::new();
    let mut emitter = ContextEmitter::new(config.context);

    let mut total_lines: usize = 0;
    let mut total_matches: usize = 0;
    let mut bytes_scanned: u64 = 0;
    let mut batch_start_line: usize = 1;

    // Stream raw bytes line by line so invalid UTF-8 never crashes the tool.
    loop {
        line_buf.clear();
        let n = reader
            .read_until(b'\n', &mut line_buf)
            .with_context(|| format!("Failed to read line {}", total_lines + 1))?;
        if n == 0 {
            break; // End of input
        }
        bytes_scanned += n as u64;

        // Strip trailing LF / CRLF line endings.
        if line_buf.last() == Some(&b'\n') {
            line_buf.pop();
            if line_buf.last() == Some(&b'\r') {
                line_buf.pop();
            }
        }

        total_lines += 1;
        batch.push(std::mem::take(&mut line_buf));

        // When the batch is full, filter it across all CPU cores and clear RAM.
        if batch.len() >= config.batch_size {
            total_matches +=
                emitter.process_batch(&mut batch, batch_start_line, matcher, config, writer)?;
            batch_start_line = total_lines + 1;

            // Update live progress on stderr at most every 100ms.
            if show_progress && last_progress.elapsed() >= Duration::from_millis(100) {
                let secs = start_time.elapsed().as_secs_f64().max(1e-6);
                let mb_per_sec = (bytes_scanned as f64 / (1024.0 * 1024.0)) / secs;
                eprint!(
                    "\rScanning... {total_lines} lines | {total_matches} matches | {mb_per_sec:.1} MB/s"
                );
                let _ = io::stderr().flush();
                last_progress = Instant::now();
            }
        }
    }

    // Process any remaining lines in the final partial batch.
    if !batch.is_empty() {
        total_matches +=
            emitter.process_batch(&mut batch, batch_start_line, matcher, config, writer)?;
    }

    writer.flush().context("Failed to flush output")?;

    // Clear the inline progress line if one was printed.
    if show_progress {
        eprint!("\r{:80}\r", "");
        let _ = io::stderr().flush();
    }

    Ok(SearchStats {
        total_lines,
        total_matches,
        bytes_scanned,
        elapsed: start_time.elapsed(),
    })
}

fn main() -> Result<()> {
    let args = Args::parse();

    if args.batch_size == 0 {
        bail!("--batch-size must be at least 1");
    }

    let matcher = Matcher::new(&args.query, args.regex, args.ignore_case)?;
    let reading_stdin = match args.file.as_deref() {
        None => true,
        Some(p) => p.as_os_str() == "-",
    };

    let reader = open_input(args.file.as_deref())?;
    let (mut writer, output_label, writing_stdout) =
        open_output(args.output.as_deref(), reading_stdin)?;

    let config = SearchConfig {
        invert_match: args.invert_match,
        line_number: args.line_number,
        context: args.context,
        batch_size: args.batch_size,
    };

    let show_progress = !args.no_progress && io::stderr().is_terminal();
    let stats = search_stream(reader, &mut writer, &matcher, &config, show_progress)?;

    let secs = stats.elapsed.as_secs_f64();
    let mb_per_sec = if secs > 0.0 {
        (stats.bytes_scanned as f64 / (1024.0 * 1024.0)) / secs
    } else {
        0.0
    };

    // Keep stdout pure when piped by printing the summary to stderr.
    if writing_stdout {
        eprintln!("logpulse finished!");
        eprintln!("  Lines scanned : {}", stats.total_lines);
        eprintln!("  Matches found : {}", stats.total_matches);
        eprintln!("  Output        : {output_label}");
        eprintln!("  Time taken    : {secs:.3}s ({mb_per_sec:.1} MB/s)");
    } else {
        println!("logpulse finished!");
        println!("  Lines scanned : {}", stats.total_lines);
        println!("  Matches found : {}", stats.total_matches);
        println!("  Output file   : {output_label}");
        println!("  Time taken    : {secs:.3}s ({mb_per_sec:.1} MB/s)");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Cursor;

    fn run_search(
        input: &[u8],
        query: &str,
        use_regex: bool,
        ignore_case: bool,
        config: SearchConfig,
    ) -> (String, SearchStats) {
        let matcher = Matcher::new(query, use_regex, ignore_case).unwrap();
        let reader = BufReader::new(Cursor::new(input));
        let mut output = Vec::new();
        let stats = search_stream(reader, &mut output, &matcher, &config, false).unwrap();
        (String::from_utf8(output).unwrap(), stats)
    }

    #[test]
    fn literal_case_sensitive_search() {
        let data = b"INFO ok\nERROR failed\nerror lowercase\nWARN slow\n";
        let cfg = SearchConfig {
            invert_match: false,
            line_number: false,
            context: 0,
            batch_size: 2,
        };
        let (out, stats) = run_search(data, "ERROR", false, false, cfg);
        assert_eq!(out, "ERROR failed\n");
        assert_eq!(stats.total_lines, 4);
        assert_eq!(stats.total_matches, 1);
    }

    #[test]
    fn case_insensitive_literal_search() {
        let data = b"INFO ok\nERROR failed\nerror lowercase\nError Mixed\n";
        let cfg = SearchConfig {
            invert_match: false,
            line_number: true,
            context: 0,
            batch_size: 2,
        };
        let (out, stats) = run_search(data, "error", false, true, cfg);
        assert_eq!(out, "2:ERROR failed\n3:error lowercase\n4:Error Mixed\n");
        assert_eq!(stats.total_matches, 3);
    }

    #[test]
    fn regex_and_case_insensitive_regex() {
        let data = b"status=200\nstatus=500\nSTATUS=503\nstatus=404\n";
        let cfg = SearchConfig {
            invert_match: false,
            line_number: false,
            context: 0,
            batch_size: 10,
        };
        let (out, _) = run_search(data, r"status=(500|503)", true, true, cfg);
        assert_eq!(out, "status=500\nSTATUS=503\n");
    }

    #[test]
    fn invert_match_filters_out_query() {
        let data = b"INFO a\nERROR b\nINFO c\nWARN d\n";
        let cfg = SearchConfig {
            invert_match: true,
            line_number: true,
            context: 0,
            batch_size: 2,
        };
        let (out, stats) = run_search(data, "INFO", false, false, cfg);
        assert_eq!(out, "2:ERROR b\n4:WARN d\n");
        assert_eq!(stats.total_matches, 2);
    }

    #[test]
    fn context_lines_across_batch_boundaries_and_gaps() {
        let data = b"L1\nL2\nL3\nMATCH4\nL5\nL6\nL7\nL8\nL9\nMATCH10\nL11\n";
        // Use a tiny batch size (3) to stress cross-batch before/after context.
        let cfg = SearchConfig {
            invert_match: false,
            line_number: true,
            context: 2,
            batch_size: 3,
        };
        let (out, stats) = run_search(data, "MATCH", false, false, cfg);
        let expected = "\
2-L2
3-L3
4:MATCH4
5-L5
6-L6
--
8-L8
9-L9
10:MATCH10
11-L11
";
        assert_eq!(out, expected);
        assert_eq!(stats.total_matches, 2);
    }

    #[test]
    fn overlapping_and_touching_context_no_duplicates() {
        // Matches at lines 1, 4 (overlapping with C=2), and 9 (touching: after=6, before=7).
        let data = b"M1\nL2\nL3\nM4\nL5\nL6\nL7\nL8\nM9\nL10\n";
        let cfg = SearchConfig {
            invert_match: false,
            line_number: true,
            context: 2,
            batch_size: 3,
        };
        let (out, stats) = run_search(data, "M", false, false, cfg);
        let expected = "\
1:M1
2-L2
3-L3
4:M4
5-L5
6-L6
7-L7
8-L8
9:M9
10-L10
";
        assert_eq!(out, expected);
        assert_eq!(stats.total_matches, 3);
    }

    #[test]
    fn invalid_utf8_bytes_do_not_crash() {
        let data = b"valid line\nERROR bad bytes \xff\xfe here\nother \x80 line\n";
        let matcher = Matcher::new("ERROR", false, false).unwrap();
        let cfg = SearchConfig {
            invert_match: false,
            line_number: false,
            context: 0,
            batch_size: 2,
        };
        let mut output = Vec::new();
        let stats = search_stream(
            BufReader::new(Cursor::new(data.as_slice())),
            &mut output,
            &matcher,
            &cfg,
            false,
        )
        .unwrap();
        assert_eq!(stats.total_lines, 3);
        assert_eq!(stats.total_matches, 1);
        assert_eq!(output, b"ERROR bad bytes \xff\xfe here\n");
    }

    #[test]
    fn crlf_and_empty_input() {
        let crlf_data = b"INFO 1\r\nERROR 2\r\n";
        let cfg = SearchConfig {
            invert_match: false,
            line_number: false,
            context: 0,
            batch_size: 10,
        };
        let (out, stats) = run_search(crlf_data, "ERROR 2$", true, false, cfg.clone());
        assert_eq!(out, "ERROR 2\n");
        assert_eq!(stats.total_matches, 1);

        let (empty_out, empty_stats) = run_search(b"", "ERROR", false, false, cfg);
        assert_eq!(empty_out, "");
        assert_eq!(empty_stats.total_lines, 0);
        assert_eq!(empty_stats.total_matches, 0);
    }

    #[test]
    fn gzip_auto_decompression() {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(b"INFO boot\nERROR disk full\nWARN retry\n")
            .unwrap();
        let compressed = encoder.finish().unwrap();

        let reader = wrap_reader(Cursor::new(compressed)).unwrap();
        let matcher = Matcher::new("ERROR", false, false).unwrap();
        let cfg = SearchConfig {
            invert_match: false,
            line_number: true,
            context: 0,
            batch_size: 10,
        };
        let mut output = Vec::new();
        let stats = search_stream(reader, &mut output, &matcher, &cfg, false).unwrap();
        assert_eq!(String::from_utf8(output).unwrap(), "2:ERROR disk full\n");
        assert_eq!(stats.total_lines, 3);
        assert_eq!(stats.total_matches, 1);
    }

    #[test]
    fn rejects_invalid_regex_and_zero_batch_size() {
        assert!(Matcher::new("[unclosed", true, false).is_err());

        let matcher = Matcher::new("ok", false, false).unwrap();
        let cfg = SearchConfig {
            invert_match: false,
            line_number: false,
            context: 0,
            batch_size: 0,
        };
        let mut out = Vec::new();
        assert!(search_stream(
            BufReader::new(Cursor::new(b"ok\n".as_slice())),
            &mut out,
            &matcher,
            &cfg,
            false
        )
        .is_err());
    }
}
