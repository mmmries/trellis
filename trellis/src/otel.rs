//! Optional OTLP export layer (ADR-0009 decisions 1 and 3).
//!
//! Compiled **only** when the `otlp` Cargo feature is enabled — off by
//! default. With the feature off, none of this module's dependencies
//! (`opentelemetry`, `opentelemetry_sdk`, `opentelemetry-otlp`,
//! `tracing-opentelemetry`) are compiled in.
//!
//! **This module never installs a global subscriber.** [`layer`] hands back
//! a plain `tracing_subscriber::Layer` for the *embedder* to compose into
//! their own subscriber (`tracing_subscriber::registry().with(...)`,
//! optionally alongside `tracing_subscriber::fmt::layer()` for local
//! structured logs) and call `tracing::subscriber::set_global_default` on
//! themselves. Every span/event this crate emits flows through the ordinary
//! `tracing` facade whether or not this module is used: with no subscriber
//! installed, or one with no OTLP layer, they cost only `tracing`'s own
//! near-zero no-subscriber overhead.
//!
//! # Usage
//!
//! ```no_run
//! # #[cfg(feature = "otlp")]
//! # fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use tracing_subscriber::layer::SubscriberExt;
//!
//! let provider = trellis::otel::tracer_provider("http://localhost:4317", "trellis")?;
//! let otlp_layer = trellis::otel::layer(&provider);
//! tracing::subscriber::set_global_default(tracing_subscriber::registry().with(otlp_layer))?;
//!
//! // ... run the embedder's application ...
//!
//! // On shutdown: flush any spans still buffered in the batch exporter.
//! provider.shutdown()?;
//! # Ok(())
//! # }
//! ```
//!
//! [`tracer_provider`] and [`layer`] are two separate functions so the
//! embedder keeps the [`opentelemetry_sdk::trace::SdkTracerProvider`] handle
//! to call `.shutdown()` on process exit (flushing the batch exporter's
//! buffer).

use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::Layer;
use tracing_subscriber::registry::LookupSpan;

/// The error building an OTLP exporter can return
/// ([`opentelemetry_otlp::ExporterBuildError`], re-exported).
pub use opentelemetry_otlp::ExporterBuildError as OtelError;

/// Builds a [`SdkTracerProvider`] whose batch span processor exports to
/// `endpoint` over OTLP/gRPC. `endpoint` is a plain `http://host:port` URL
/// (e.g. `http://localhost:4317` for a collector's default gRPC port), not
/// validated until the exporter is built.
///
/// `service_name` becomes the exported `service.name` resource attribute,
/// the label OTLP backends group spans by; callers typically pass their own
/// binary's name (`env!("CARGO_PKG_NAME")` or similar), since the embedder's
/// process may emit spans from more than one crate.
///
/// The returned provider is *not* installed anywhere — [`layer`] derives a
/// `tracing_subscriber::Layer` from it, and the caller is responsible for
/// composing that layer into their own subscriber and for calling
/// `.shutdown()` on the provider before the process exits, so the batch
/// exporter's buffer flushes rather than dropping in-flight spans silently.
pub fn tracer_provider(endpoint: &str, service_name: &str) -> Result<SdkTracerProvider, OtelError> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;
    let resource = Resource::builder()
        .with_service_name(service_name.to_string())
        .build();
    Ok(SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build())
}

/// A `tracing_subscriber::Layer` that exports every span it sees to
/// `provider`'s configured OTLP endpoint. Compose it into an embedder's own
/// subscriber (see this module's doc comment for a full example); this
/// function never installs anything globally itself.
///
/// Takes `&SdkTracerProvider` rather than consuming it: the caller keeps
/// the provider to call `.shutdown()` on later (see [`tracer_provider`]).
/// Dropping the provider leaves the export pipeline running but removes the
/// only handle for a clean shutdown flush.
pub fn layer<S>(provider: &SdkTracerProvider) -> impl Layer<S> + Send + Sync + 'static
where
    S: tracing::Subscriber + for<'span> LookupSpan<'span> + Send + Sync,
{
    let tracer = opentelemetry::trace::TracerProvider::tracer(provider, "trellis");
    tracing_opentelemetry::layer().with_tracer(tracer)
}
