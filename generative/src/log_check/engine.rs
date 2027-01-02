//! The engine's `WARN` and `ERROR` events of this process, and its panics, by
//! the database its instance runs on.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::Write;
use std::path::Path;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Instant;

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// The field every engine event names its instance in, as
/// `<database>/<schema>`.
const INSTANCE: &str = "trellis_instance";

/// One `WARN` or `ERROR` event of the engine.
#[derive(Debug, Clone)]
pub struct EngineEvent {
    pub level: Level,
    /// The module that logged it.
    pub target: String,
    pub message: String,
    /// Its other fields, as `name=value`, by name.
    pub fields: String,
    pub time: Instant,
}

impl fmt::Display for EngineEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {}: {} {{{}}}",
            self.level, self.target, self.message, self.fields
        )
    }
}

impl EngineEvent {
    /// Reads back what `Display` wrote.
    pub fn parse(line: &str) -> Option<Self> {
        let (level, rest) = line.split_once(' ')?;
        let (target, rest) = rest.split_once(": ")?;
        let (message, fields) = rest.strip_suffix('}')?.split_once(" {")?;
        Some(Self {
            level: level.parse().ok()?,
            target: target.to_string(),
            message: message.to_string(),
            fields: fields.to_string(),
            time: Instant::now(),
        })
    }
}

/// The events not yet taken, by database.
static EVENTS: Mutex<Option<HashMap<String, Vec<EngineEvent>>>> = Mutex::new(None);

/// Starts collecting, once per process.
///
/// # Panics
///
/// When something else set the process's `tracing` subscriber: the check
/// would pass every case without seeing an event.
pub fn install() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        set_subscriber(Collector(Sink::Memory));
        log_panics();
    });
}

/// [`install`] for an engine in a child process: appends each event to the
/// file at `path`, which the parent reads with [`absorb`].
pub fn install_to(path: &Path) -> std::io::Result<()> {
    let file = std::fs::File::options()
        .create(true)
        .append(true)
        .open(path)?;
    set_subscriber(Collector(Sink::File(Mutex::new(file))));
    log_panics();
    Ok(())
}

/// The target of a panic's event. No entry of `super::allowed` covers it.
const PANIC: &str = "panic";

/// Logs a panic under the instance of its thread. The engine's tasks are
/// joined without a look at how they ended, so a drain worker that panicked
/// leaves the others to finish its case.
fn log_panics() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        let instance = trellis::dev::instance_log::current();
        // A harness thread has no instance, and its panic fails the test.
        if instance.contains('/') {
            tracing::error!(target: PANIC, trellis_instance = %instance, "{panic}");
        }
        report(panic);
    }));
}

fn set_subscriber(collector: Collector) {
    tracing::subscriber::set_global_default(collector)
        .expect("the log check needs to be the process's tracing subscriber");
}

/// Files the events a child process wrote to `path` ([`install_to`]) as if
/// this process's engine had logged them.
pub fn absorb(path: &Path) {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    for line in text.lines() {
        // A kill can cut the last line short.
        if let Some((database, event)) = line.split_once('\t')
            && let Some(event) = EngineEvent::parse(event)
        {
            file_under(database, event);
        }
    }
    let _ = std::fs::remove_file(path);
}

/// Where an event of no instance goes: under the thread it was logged on. The
/// harness calls some engine functions itself, on the thread of its case. A
/// task it spawns to call one names the instance
/// ([`trellis::dev::instance_log::scoped`]): no case reads another thread's
/// events.
pub fn this_thread() -> String {
    format!("{:?}", std::thread::current().id())
}

/// The events logged for `database`, or for [`this_thread`], since the last
/// call, oldest first.
pub fn take(database: &str) -> Vec<EngineEvent> {
    EVENTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_mut()
        .and_then(|events| events.remove(database))
        .unwrap_or_default()
}

fn file_under(database: &str, event: EngineEvent) {
    EVENTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get_or_insert_default()
        .entry(database.to_string())
        .or_default()
        .push(event);
}

/// Keeps the engine's events of `WARN` and up.
struct Collector(Sink);

enum Sink {
    Memory,
    File(Mutex<std::fs::File>),
}

impl Subscriber for Collector {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && *metadata.level() <= Level::WARN
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::WARN)
    }

    fn event(&self, event: &Event<'_>) {
        let Some((database, event)) = read(event) else {
            return;
        };
        match &self.0 {
            Sink::Memory => file_under(&database, event),
            Sink::File(file) => {
                let mut file = file.lock().unwrap_or_else(PoisonError::into_inner);
                let _ = writeln!(file, "{database}\t{event}");
            }
        }
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// An engine event, and the database of the instance it names.
fn read(event: &Event<'_>) -> Option<(String, EngineEvent)> {
    let mut fields = Fields::default();
    event.record(&mut fields);
    let instance = fields.0.remove(INSTANCE)?;
    let database = instance
        .rsplit_once('/')
        .map_or_else(this_thread, |(database, _)| database.to_string());
    let message = fields.0.remove("message").unwrap_or_default();
    let event = EngineEvent {
        level: *event.metadata().level(),
        target: event.metadata().target().to_string(),
        message,
        fields: fields
            .0
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join(" "),
        time: Instant::now(),
    };
    Some((database, event))
}

#[derive(Default)]
struct Fields(BTreeMap<&'static str, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), one_line(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name(), one_line(&format!("{value:?}")));
    }
}

fn one_line(text: &str) -> String {
    text.split('\n')
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An instance's events go to its database, and those of no instance to
    /// the thread that logged them. Nothing below `WARN` is kept.
    #[test]
    fn an_event_is_filed_by_its_database() {
        let logged = || {
            tracing::warn!(
                trellis_instance = "filed-1/trellis",
                step = "seal",
                failures = 2,
                "a"
            );
            tracing::info!(trellis_instance = "filed-1/trellis", "b");
            tracing::error!(trellis_instance = "filed-2/trellis", "c");
            tracing::warn!(trellis_instance = "unknown", "d\n  e");
            tracing::warn!("not the engine's");
        };
        tracing::subscriber::with_default(Collector(Sink::Memory), logged);
        let taken = |from: &str| {
            take(from)
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        };
        let target = module_path!();
        assert_eq!(
            taken("filed-1"),
            [format!("WARN {target}: a {{failures=2 step=seal}}")]
        );
        assert_eq!(taken("filed-2"), [format!("ERROR {target}: c {{}}")]);
        assert_eq!(taken(&this_thread()), [format!("WARN {target}: d e {{}}")]);
        assert!(take("filed-1").is_empty(), "taken");
    }

    #[test]
    fn a_printed_event_reads_back() {
        for line in [
            "WARN trellis::client: a: b {error=T0190: c: {d} retry_in=250ms}",
            "ERROR trellis::capture::reconcile: a: b {}",
        ] {
            assert_eq!(EngineEvent::parse(line).expect(line).to_string(), line);
        }
        assert!(EngineEvent::parse("WARN trellis::client: cut sho").is_none());
    }

    /// An engine in a child process: its events reach the parent through a
    /// file, and a kill can leave the last one short.
    #[test]
    fn a_childs_events_are_read_from_its_file() {
        let path = std::env::temp_dir().join(format!("engine-log-{}", std::process::id()));
        let file = std::fs::File::create(&path).expect("file");
        let child = Collector(Sink::File(Mutex::new(file)));
        tracing::subscriber::with_default(child, || {
            tracing::warn!(trellis_instance = "child-1/trellis", "a");
        });
        let mut text = std::fs::read_to_string(&path).expect("written");
        text.push_str("child-1\tWARN trellis::cli");
        std::fs::write(&path, text).expect("cut short");
        absorb(&path);
        assert_eq!(take("child-1").len(), 1);
        assert!(!path.exists());
    }
}
