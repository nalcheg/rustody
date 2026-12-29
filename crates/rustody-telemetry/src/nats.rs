use async_nats::HeaderMap;
use chrono::Utc;
use opentelemetry::propagation::{Extractor, Injector};
use opentelemetry::{global, Context};
use std::str::FromStr;
use tracing_opentelemetry::OpenTelemetrySpanExt;

pub const PUBLISHED_AT_HEADER: &str = "x-published-at-ms";

struct HeaderMapInjector<'a>(&'a mut HeaderMap);

impl Injector for HeaderMapInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let Ok(name) = async_nats::HeaderName::from_str(key) {
            self.0.insert(name, value.as_str());
        }
    }
}

struct HeaderMapExtractor<'a>(&'a HeaderMap);

impl Extractor for HeaderMapExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(|v| v.as_str())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.iter().map(|(k, _)| k.as_ref()).collect()
    }
}

pub fn inject_nats_context(headers: &mut HeaderMap) {
    let cx = tracing::Span::current().context();
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&cx, &mut HeaderMapInjector(headers));
    });
    let now_ms = Utc::now().timestamp_millis().to_string();
    headers.insert(PUBLISHED_AT_HEADER, now_ms.as_str());
}

pub fn extract_nats_context(headers: Option<&HeaderMap>) -> (Context, Option<i64>) {
    let Some(headers) = headers else {
        return (Context::new(), None);
    };

    let parent_cx =
        global::get_text_map_propagator(|propagator| propagator.extract(&HeaderMapExtractor(headers)));

    let published_at_ms = headers
        .get(PUBLISHED_AT_HEADER)
        .and_then(|v| v.as_str().parse::<i64>().ok());

    (parent_cx, published_at_ms)
}
