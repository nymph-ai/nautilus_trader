// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! A data client for state published over HTTP: live scores, weather indexes, prices.
//!
//! One client serves every source. A subscription names its document and how often to read it, as [`HttpFeedUpdate`]
//! metadata: `url`, and `interval_ms` (default [`DEFAULT_INTERVAL`], at least [`MIN_INTERVAL`]). Each good read is
//! published, changed or not, so a subscriber sees the age of what it knows; a failed read publishes nothing, and the
//! next waits longer.

use std::{any::Any, cell::RefCell, collections::HashMap, rc::Rc, sync::Arc, time::Duration};

use anyhow::Context;
use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
    live::{dst::time, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeCustomData, UnsubscribeCustomData},
    },
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::task::TaskGroup;
use nautilus_model::{
    custom_data,
    data::{CustomData, Data, DataType},
    identifiers::{ClientId, Venue},
};
use nautilus_network::http::{HttpClient, create_standard_nautilus_headers};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// Registry name of the HTTP feed client.
pub const HTTP_FEED: &str = "HTTP_FEED";

/// Time between reads when a subscription names none.
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);

/// Shortest time between reads of one document.
pub const MIN_INTERVAL: Duration = Duration::from_millis(500);

const MAX_BACKOFF: Duration = Duration::from_secs(120);
const TASK_GRACE: Duration = Duration::from_secs(1);
const TASK_FORCE: Duration = Duration::from_secs(1);

/// One good read of a document.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.kalshi")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.kalshi")]
pub struct HttpFeedUpdate {
    /// The document read.
    pub url: String,
    /// The document as sent, or empty when it equals the last one published.
    pub body: String,
    /// Whether the document differs from the last one published.
    pub changed: bool,
    /// UNIX timestamp (nanoseconds) when the document was asked for: it may lack anything later.
    pub ts_event: UnixNanos,
    /// UNIX timestamp (nanoseconds) when the document arrived.
    pub ts_init: UnixNanos,
}

/// Registers the feed's custom data type. Safe to call more than once.
pub fn register_http_feed_custom_data() {
    #[cfg(feature = "arrow")]
    nautilus_serialization::ensure_custom_data_registered::<HttpFeedUpdate>();
    #[cfg(not(feature = "arrow"))]
    let _ = nautilus_model::data::ensure_custom_data_json_registered::<HttpFeedUpdate>();
}

/// Configuration for the HTTP feed client.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader._libnautilus.kalshi", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.kalshi")
)]
pub struct HttpFeedClientConfig {
    /// Request timeout in seconds.
    #[builder(default = 10)]
    pub timeout_secs: u64,
}

impl Default for HttpFeedClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl ClientConfig for HttpFeedClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Factory for creating HTTP feed clients.
#[derive(Clone, Debug, Default)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader._libnautilus.kalshi", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.adapters.kalshi")
)]
pub struct HttpFeedClientFactory;

impl DataClientFactory for HttpFeedClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<HttpFeedClientConfig>()
            .context("HttpFeedClientFactory requires an HttpFeedClientConfig")?;
        let sender = try_get_data_event_sender().context("data event sender is not installed")?;
        Ok(Box::new(HttpFeedClient::new(
            ClientId::from(name),
            config,
            sender,
        )?))
    }

    fn name(&self) -> &'static str {
        HTTP_FEED
    }

    fn config_type(&self) -> &'static str {
        "HttpFeedClientConfig"
    }
}

/// Reads subscribed documents and publishes each good read.
#[derive(Debug)]
pub struct HttpFeedClient {
    client_id: ClientId,
    http: HttpClient,
    sender: EventSender<DataEvent>,
    tasks: TaskGroup,
    feeds: HashMap<DataType, CancellationToken>,
    connected: bool,
}

impl HttpFeedClient {
    /// Creates a client without subscriptions.
    ///
    /// # Errors
    ///
    /// Returns an error if the HTTP transport cannot be built.
    pub fn new(
        client_id: ClientId,
        config: &HttpFeedClientConfig,
        sender: EventSender<DataEvent>,
    ) -> anyhow::Result<Self> {
        let http = HttpClient::builder()
            .headers(create_standard_nautilus_headers().into_iter().collect())
            .timeout_secs(config.timeout_secs)
            .build()
            .map_err(|e| anyhow::anyhow!("failed to build HTTP feed transport: {e}"))?;
        Ok(Self {
            client_id,
            http,
            sender,
            tasks: TaskGroup::new(),
            feeds: HashMap::new(),
            connected: false,
        })
    }

    fn start_feed(&self, data_type: DataType) -> anyhow::Result<CancellationToken> {
        let (url, interval) = terms(&data_type)?;
        let cancellation = self.tasks.cancellation_token();
        let feed = Feed {
            http: self.http.clone(),
            sender: self.sender.clone(),
            data_type,
            url,
            interval,
        };
        let stop = cancellation.clone();
        self.tasks.spawn(async move {
            tokio::select! {
                biased;
                () = stop.cancelled() => {}
                () = feed.run() => {}
            }
        })?;
        Ok(cancellation)
    }
}

fn terms(data_type: &DataType) -> anyhow::Result<(String, Duration)> {
    anyhow::ensure!(
        data_type.type_name() == stringify!(HttpFeedUpdate),
        "HTTP feed does not publish {}",
        data_type.type_name()
    );
    let metadata = data_type.metadata();
    let value = |key| metadata.as_ref().and_then(|metadata| metadata.get(key));
    let url = value("url")
        .and_then(|url| url.as_str())
        .filter(|url| url.starts_with("https://") || url.starts_with("http://"))
        .context("HTTP feed subscription lacks a url")?;
    // Metadata from Python can carry the number as text
    let interval = match value("interval_ms") {
        None => DEFAULT_INTERVAL,
        Some(value) => value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
            .map(Duration::from_millis)
            .context("HTTP feed interval_ms is not a whole number")?,
    };
    Ok((url.to_string(), interval.max(MIN_INTERVAL)))
}

struct Feed {
    http: HttpClient,
    sender: EventSender<DataEvent>,
    data_type: DataType,
    url: String,
    interval: Duration,
}

impl Feed {
    async fn run(self) {
        let clock = get_atomic_clock_realtime();
        let mut last = String::new();
        let mut failures = 0u32;

        loop {
            let started = time::Instant::now();
            let ts_event = clock.get_time_ns();

            match self.read().await {
                Ok(body) => {
                    if failures > 0 {
                        log::info!("HTTP feed reads {} again", self.url);
                    }
                    failures = 0;
                    let changed = body != last;
                    if changed {
                        last.clone_from(&body);
                    }
                    let update = HttpFeedUpdate {
                        url: self.url.clone(),
                        body: if changed { body } else { String::new() },
                        changed,
                        ts_event,
                        ts_init: clock.get_time_ns(),
                    };
                    let data = CustomData::new(Arc::new(update), self.data_type.clone());

                    if self
                        .sender
                        .send(DataEvent::Data(Data::Custom(data)))
                        .is_err()
                    {
                        return;
                    }
                }
                Err(e) => {
                    if failures == 0 {
                        log::warn!("HTTP feed cannot read {}: {e}", self.url);
                    }
                    failures += 1;
                }
            }

            time::sleep_until(started + pause(self.interval, failures)).await;
        }
    }

    async fn read(&self) -> anyhow::Result<String> {
        let response = self
            .http
            .get(self.url.clone(), None, None, None, None)
            .await?;
        anyhow::ensure!(
            response.status.is_success(),
            "HTTP {}",
            response.status.as_u16()
        );
        Ok(String::from_utf8(response.body.to_vec())?)
    }
}

/// Doubles the wait with each failure in a row, up to [`MAX_BACKOFF`] or the interval itself.
fn pause(interval: Duration, failures: u32) -> Duration {
    interval
        .saturating_mul(1 << failures.min(10))
        .min(MAX_BACKOFF.max(interval))
}

#[async_trait(?Send)]
impl DataClient for HttpFeedClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        None
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        self.tasks.begin_shutdown();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.feeds.clear();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.reset()
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn is_disconnected(&self) -> bool {
        !self.connected
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.connected {
            return Ok(());
        }

        if !self.tasks.is_open() {
            self.tasks.finish_shutdown(TASK_GRACE, TASK_FORCE).await?;
            self.tasks.start_generation()?;
        }

        let wanted: Vec<_> = self.feeds.keys().cloned().collect();
        for data_type in wanted {
            let feed = self.start_feed(data_type.clone())?;
            self.feeds.insert(data_type, feed);
        }

        self.connected = true;
        log::info!("Connected {}", self.client_id);
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.tasks.finish_shutdown(TASK_GRACE, TASK_FORCE).await?;
        log::info!("Disconnected {}", self.client_id);
        Ok(())
    }

    fn subscribe(&mut self, cmd: SubscribeCustomData) -> anyhow::Result<()> {
        if self.feeds.contains_key(&cmd.data_type) {
            return Ok(());
        }

        // A subscription made before the client connects starts with it
        let feed = if self.connected {
            self.start_feed(cmd.data_type.clone())?
        } else {
            terms(&cmd.data_type)?;
            CancellationToken::new()
        };
        self.feeds.insert(cmd.data_type, feed);
        Ok(())
    }

    fn unsubscribe(&mut self, cmd: &UnsubscribeCustomData) -> anyhow::Result<()> {
        if let Some(feed) = self.feeds.remove(&cmd.data_type) {
            feed.cancel();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{Router, http::StatusCode, routing::get};
    use nautilus_core::{Params, UUID4};
    use rstest::rstest;
    use serde_json::json;

    use super::*;

    /// Serves `a`, `a`, a failure, then `b` for good.
    async fn peer() -> (String, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&reads);
        let app = Router::new().route(
            "/state",
            get(move || {
                let read = count.fetch_add(1, Ordering::SeqCst);
                async move {
                    match read {
                        0 | 1 => (StatusCode::OK, "a"),
                        2 => (StatusCode::TOO_MANY_REQUESTS, "slow down"),
                        _ => (StatusCode::OK, "b"),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/state", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, reads)
    }

    fn data_type(metadata: serde_json::Value) -> DataType {
        let metadata: Params = serde_json::from_value(metadata).unwrap();
        DataType::new("HttpFeedUpdate", Some(metadata), None)
    }

    fn subscribe(data_type: &DataType) -> SubscribeCustomData {
        SubscribeCustomData::new(
            Some(ClientId::from(HTTP_FEED)),
            None,
            data_type.clone(),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )
    }

    #[rstest]
    #[case::before(false)]
    #[case::after(true)]
    #[tokio::test]
    async fn publishes_each_good_read_until_unsubscribed(#[case] connect_first: bool) {
        let (url, reads) = peer().await;
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        let config = HttpFeedClientConfig::default();
        let mut client =
            HttpFeedClient::new(ClientId::from(HTTP_FEED), &config, sender.into()).unwrap();
        let data_type = data_type(json!({"url": url, "interval_ms": 500}));

        if connect_first {
            client.connect().await.unwrap();
        }
        client.subscribe(subscribe(&data_type)).unwrap();
        client.subscribe(subscribe(&data_type)).unwrap();
        client.connect().await.unwrap();

        let mut seen = Vec::new();
        while seen.len() < 4 {
            let event = time::timeout(Duration::from_secs(10), output.recv())
                .await
                .unwrap()
                .unwrap();
            let DataEvent::Data(Data::Custom(data)) = event else {
                panic!("expected custom data");
            };
            assert_eq!(data.data_type, data_type);
            let update = data
                .data
                .as_any()
                .downcast_ref::<HttpFeedUpdate>()
                .unwrap()
                .clone();
            assert_eq!(update.url, url);
            assert!(update.ts_event <= update.ts_init);
            seen.push((update.body, update.changed));
        }
        assert_eq!(
            seen,
            [
                ("a".to_string(), true),
                (String::new(), false),
                ("b".to_string(), true),
                (String::new(), false)
            ]
        );
        assert_eq!(reads.load(Ordering::SeqCst), 5, "one failure, one reader");

        client
            .unsubscribe(&UnsubscribeCustomData::new(
                Some(ClientId::from(HTTP_FEED)),
                None,
                data_type,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .unwrap();
        time::sleep(Duration::from_millis(700)).await;
        while output.try_recv().is_ok() {}
        let stopped = reads.load(Ordering::SeqCst);
        time::sleep(Duration::from_millis(1_200)).await;
        assert_eq!(reads.load(Ordering::SeqCst), stopped);
        client.disconnect().await.unwrap();
        assert!(client.is_disconnected());
    }

    #[rstest]
    fn terms_come_from_the_subscription() {
        let read = |value| terms(&data_type(value));
        assert_eq!(
            read(json!({"url": "https://a/b", "interval_ms": "2000"})).unwrap(),
            ("https://a/b".to_string(), Duration::from_secs(2))
        );
        assert_eq!(
            read(json!({"url": "https://a/b", "interval_ms": 1}))
                .unwrap()
                .1,
            MIN_INTERVAL
        );
        assert_eq!(
            read(json!({"url": "https://a/b"})).unwrap().1,
            DEFAULT_INTERVAL
        );
        assert!(read(json!({"url": "file:///etc/passwd"})).is_err());
        assert!(read(json!({"interval_ms": 2000})).is_err());
        assert!(terms(&DataType::new("Other", None, None)).is_err());
    }

    #[rstest]
    fn failures_in_a_row_wait_longer_up_to_a_limit() {
        let two = Duration::from_secs(2);
        assert_eq!(pause(two, 0), two);
        assert_eq!(pause(two, 3), Duration::from_secs(16));
        assert_eq!(pause(two, 40), MAX_BACKOFF);
        assert_eq!(pause(MAX_BACKOFF * 5, 2), MAX_BACKOFF * 5);
    }
}
