//! `trellis self-check [--strict] [--timeout <SECONDS>] [TARGET...]` — audits
//! each target against a recompute of it from its source
//! ([`Trellis::self_check`]).
//!
//! `self_check` is a background job a process that runs drain workers
//! (`trellis run`) walks, so this command starts one job per target, polls
//! them by id ([`Trellis::self_check_job`]) and prints each report. It runs
//! no worker itself, and never migrates. Exit status: 0 every target
//! converged, 1 an error or a failed job, 2 a divergence, 3 nothing
//! concluded for some target (not caught up, not live).

use std::time::{Duration, Instant};

use trellis::{
    Config, Divergence, SelfCheckJob, SelfCheckJobState, SelfCheckMode, SelfCheckOutcome,
    SelfCheckReport, TransformStatus, Trellis, TrellisOptions,
};

/// Help text for `trellis self-check -h`/`--help`, and prefixed to any
/// argument-parsing error so a mistake also shows correct usage.
pub const USAGE: &str = "\
Usage: trellis self-check [--strict] [--timeout <SECONDS>] [--database-url <URL>]
                          [TARGET...]

Compares each target with a recompute of it from its source and prints what
differs; it repairs nothing (see known correctness gaps for the repair). With
no TARGET, checks every `live` definition. A TARGET is a transform's target
table, bare or `schema.table`.

The check is a background job that a process running drain workers (`trellis
run --drain-threads N`, any process of the fleet) walks; this command starts
one job per target, waits for them and prints each report. With no such
process the jobs stay queued. A target with a job already running joins it.

Options:
  --strict           Skip the re-check of a divergence. Sound only once
                      writes to the audited tables have stopped. The default
                      is safe under live load.
  --timeout <SECONDS>
                      How long each page of the job waits for the target to
                      catch up (default 30, at most 3600). A target still
                      behind reports `not_caught_up`, not a divergence.
  --ring-warn-bytes <BYTES>
                      Warn when the staging ring is larger than this many
                      bytes (default 1 GiB; 0 checks no size), as `trellis
                      status` does.
  -d, --database-url <URL>  Postgres connection string. May be given before
                             or after the subcommand name. Falls back to
                             TRELLIS_DATABASE_URL, then PGHOST/PGPORT/PGUSER/
                             PGPASSWORD/PGDATABASE, if omitted.
  -h, --help                 Print this help and exit.

Output: one `<target>: <outcome>` line per target, then its divergences,
held keys, drain failures and the staging ring's warning, if any. Outcomes: converged, diverged, not_caught_up,
not_live, failed.

Exit status: 0 every target converged; 1 an error or a failed job; 2 a
divergence; 3 some target was not concluded (not_caught_up or not_live).
When several apply, 1 wins over 2, and 2 over 3.
";

/// A parsed `self-check` invocation.
#[derive(Debug, PartialEq, Eq)]
pub struct Args {
    pub mode: SelfCheckMode,
    pub timeout: Duration,
    /// Empty: every live definition.
    pub targets: Vec<String>,
    /// `--ring-warn-bytes`; `None` keeps the library default.
    pub ring_warn_bytes: Option<u64>,
}

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Parses the remaining args.
pub fn parse(args: &[String]) -> Result<Args, String> {
    let usage = |what: String| format!("{USAGE}\nerror: {what}");
    let (ring_warn_bytes, args) = super::status::take_ring_warn_bytes(args, USAGE)?;
    let mut parsed = Args {
        mode: SelfCheckMode::Standard,
        timeout: DEFAULT_TIMEOUT,
        targets: Vec::new(),
        ring_warn_bytes,
    };
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--strict" => parsed.mode = SelfCheckMode::Strict,
            "--timeout" => {
                let value = iter
                    .next()
                    .ok_or_else(|| usage("--timeout needs a number of seconds".into()))?;
                let secs: u64 = value
                    .parse()
                    .ok()
                    .filter(|secs| (1..=3600).contains(secs))
                    .ok_or_else(|| {
                        usage(format!(
                            "--timeout must be 1 to 3600 seconds, got {value:?}"
                        ))
                    })?;
                parsed.timeout = Duration::from_secs(secs);
            }
            flag if flag.starts_with('-') => return Err(usage(format!("unknown option {flag:?}"))),
            target => parsed.targets.push(target.to_string()),
        }
    }
    Ok(parsed)
}

/// How a run ended; the discriminant is the exit status. Not `Ord`: the
/// exit statuses don't rank by severity, [`Verdict::worse`] does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Converged = 0,
    Inconclusive = 3,
    Diverged = 2,
    Failed = 1,
}

impl Verdict {
    /// The exit status.
    pub fn code(self) -> u8 {
        self as u8
    }

    /// The more severe of two: failed, then diverged, then inconclusive.
    fn worse(self, other: Verdict) -> Verdict {
        let rank = |v: Verdict| match v {
            Verdict::Converged => 0,
            Verdict::Inconclusive => 1,
            Verdict::Diverged => 2,
            Verdict::Failed => 3,
        };
        if rank(other) > rank(self) {
            other
        } else {
            self
        }
    }
}

/// Connects, runs the jobs, disconnects. `Ok` carries the full report and
/// the verdict (a divergence is an `Ok`, not an error); `Err` is a failure
/// before or around the jobs.
pub async fn run(args: Args, database_url: Option<String>) -> Result<(String, Verdict), String> {
    let config = Config::resolve(database_url).map_err(|err| err.to_string())?;
    let mut options = TrellisOptions::default();
    if let Some(bound) = args.ring_warn_bytes {
        options.ring_warn_bytes = bound;
    }
    let trellis = Trellis::connect(config, options)
        .await
        .map_err(|err| err.to_string())?;
    let outcome = check_all(&trellis, &args).await;
    let shutdown_outcome = trellis.shutdown().await.map_err(|err| err.to_string());
    let result = outcome?;
    shutdown_outcome?;
    Ok(result)
}

async fn check_all(trellis: &Trellis, args: &Args) -> Result<(String, Verdict), String> {
    let targets = if args.targets.is_empty() {
        trellis
            .definitions()
            .await
            .map_err(|err| err.to_string())?
            .into_iter()
            .filter(|def| def.status == TransformStatus::Live)
            .map(|def| def.target_table)
            .collect()
    } else {
        args.targets.clone()
    };
    if targets.is_empty() {
        return Ok((
            "no live definition to check\n".to_string(),
            Verdict::Converged,
        ));
    }

    let mut out = String::new();
    let mut verdict = Verdict::Converged;
    // Start every job first so they walk side by side.
    let mut running = Vec::new();
    for target in &targets {
        match trellis.self_check(target, args.mode, args.timeout).await {
            Ok(job) => running.push((target.clone(), job)),
            Err(err) => {
                out.push_str(&format!("{target}: failed\n  {err}\n"));
                verdict = verdict.worse(Verdict::Failed);
            }
        }
    }

    let started = Instant::now();
    let mut warned = false;
    for (target, mut job) in running {
        while !job.state.is_finished() {
            if job.state == SelfCheckJobState::Queued
                && !warned
                && started.elapsed() > Duration::from_secs(30)
            {
                warned = true;
                eprintln!(
                    "warning: a job is still queued after 30 s; a `trellis run` process \
                     with drain threads (the default) must be up to run it"
                );
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            match trellis.self_check_job(job.id).await {
                Ok(Some(next)) => job = next,
                Ok(None) => {
                    out.push_str(&format!(
                        "{target}: failed\n  the job is gone: a newer check replaced it or \
                         the transform was dropped\n"
                    ));
                    verdict = verdict.worse(Verdict::Failed);
                    break;
                }
                Err(err) => return Err(err.to_string()),
            }
        }
        if !job.state.is_finished() {
            continue;
        }
        let (text, job_verdict) = render(&target, &job);
        out.push_str(&text);
        verdict = verdict.worse(job_verdict);
    }
    Ok((out, verdict))
}

/// One finished job's lines and verdict.
pub fn render(target: &str, job: &SelfCheckJob) -> (String, Verdict) {
    let report = match (&job.state, &job.report) {
        (SelfCheckJobState::Done, Some(report)) => report,
        _ => {
            let why = job.error.as_deref().unwrap_or("no reason recorded");
            return (
                format!("{target}: failed ({})\n  {why}\n", job.state.as_str()),
                Verdict::Failed,
            );
        }
    };
    let (word, verdict) = match &report.outcome {
        SelfCheckOutcome::Converged => ("converged".to_string(), Verdict::Converged),
        SelfCheckOutcome::NotCaughtUp => ("not_caught_up".to_string(), Verdict::Inconclusive),
        SelfCheckOutcome::Diverged(_) => ("diverged".to_string(), Verdict::Diverged),
        SelfCheckOutcome::NotLive(status) => (
            format!("not_live (status {})", status.as_str()),
            Verdict::Inconclusive,
        ),
        // A newer release's outcome: say nothing was concluded.
        _ => ("unknown outcome".to_string(), Verdict::Inconclusive),
    };
    let truncated = if report.truncated { ", truncated" } else { "" };
    let mut out = format!(
        "{target}: {word} ({} keys compared{truncated})\n",
        report.rows_compared
    );
    if let SelfCheckOutcome::Diverged(divergences) = &report.outcome {
        for divergence in divergences {
            out.push_str(&format!("  {}\n", divergence_line(divergence)));
        }
    }
    held_and_drain_lines(report, &mut out);
    (out, verdict)
}

fn held_and_drain_lines(report: &SelfCheckReport, out: &mut String) {
    if let Some(held) = &report.held_keys {
        out.push_str(&format!(
            "  holds {} key(s) in quarantine; see `trellis status`\n",
            held.count
        ));
    }
    for failure in &report.drain_failures {
        out.push_str(&format!(
            "  drain failure on {} ({} attempts): {}\n",
            failure.tables.join(", "),
            failure.attempts,
            failure.error
        ));
    }
    if let Some(warning) = report.ring.as_ref().and_then(super::status::ring_warning) {
        out.push_str(&format!("  warning: {warning}\n"));
    }
}

fn divergence_line(divergence: &Divergence) -> String {
    let show = |value: &Option<String>| match value {
        Some(text) => format!("{text:?}"),
        None => "NULL".to_string(),
    };
    match divergence {
        Divergence::Cell {
            key,
            column,
            persisted,
            recomputed,
        } => format!(
            "cell key={key:?} column={column} persisted={} recomputed={}",
            show(persisted),
            show(recomputed)
        ),
        Divergence::MissingRow { key } => format!("missing_row key={key:?}"),
        Divergence::ExtraRow { key } => format!("extra_row key={key:?}"),
        Divergence::MissingColumn { column } => format!("missing_column column={column}"),
        Divergence::ExtraColumn { column } => format!("extra_column column={column}"),
        Divergence::Capture(fault) => format!("capture {fault}"),
        // A newer release's kind.
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn defaults_and_flags_parse() {
        let defaults = parse(&[]).unwrap();
        assert_eq!(defaults.mode, SelfCheckMode::Standard);
        assert_eq!(defaults.timeout, DEFAULT_TIMEOUT);
        assert!(defaults.targets.is_empty());

        let set = parse(&strings(&["a", "--strict", "--timeout", "90", "public.b"])).unwrap();
        assert_eq!(set.mode, SelfCheckMode::Strict);
        assert_eq!(set.timeout, Duration::from_secs(90));
        assert_eq!(set.targets, strings(&["a", "public.b"]));
    }

    #[test]
    fn a_bad_flag_or_timeout_is_a_usage_error() {
        for args in [
            &["--nope"][..],
            &["--timeout"][..],
            &["--timeout", "0"][..],
            &["--timeout", "3601"][..],
            &["--timeout", "soon"][..],
        ] {
            let err = parse(&strings(args)).unwrap_err();
            assert!(err.contains("Usage: trellis self-check"), "{err}");
        }
    }

    #[test]
    fn the_worst_verdict_wins() {
        use Verdict::*;
        assert_eq!(Converged.worse(Inconclusive), Inconclusive);
        assert_eq!(Inconclusive.worse(Diverged), Diverged);
        assert_eq!(Diverged.worse(Failed), Failed);
        assert_eq!(Failed.worse(Converged), Failed);
        assert_eq!(
            [
                Converged.code(),
                Failed.code(),
                Diverged.code(),
                Inconclusive.code()
            ],
            [0, 1, 2, 3]
        );
    }

    #[test]
    fn divergences_print_one_line_each() {
        let cell = Divergence::Cell {
            key: "1".into(),
            column: "n".into(),
            persisted: Some("1".into()),
            recomputed: None,
        };
        assert_eq!(
            divergence_line(&cell),
            r#"cell key="1" column=n persisted="1" recomputed=NULL"#
        );
        assert_eq!(
            divergence_line(&Divergence::MissingRow { key: "7".into() }),
            r#"missing_row key="7""#
        );
    }
}
