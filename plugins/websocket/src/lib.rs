// Copyright 2019-2023 Tauri Programme within The Commons Conservancy
// SPDX-License-Identifier: Apache-2.0
// SPDX-License-Identifier: MIT

//! Open a WebSocket connection using a Rust client in JS.

#![doc(
    html_logo_url = "https://github.com/tauri-apps/tauri/raw/dev/app-icon.png",
    html_favicon_url = "https://github.com/tauri-apps/tauri/raw/dev/app-icon.png"
)]

use futures_util::{
    SinkExt, StreamExt,
    future::{Either, select},
    stream::SplitSink,
};
use http::{
    HeaderMap,
    header::{HeaderName, HeaderValue},
};
use serde::{Deserialize, Serialize, de::Error as _, ser::Serializer};
use tauri::{
    AppHandle, Manager, Runtime, State, Webview,
    ipc::{Invoke, InvokeBody, InvokeError, JavaScriptChannelId},
    plugin::{Builder as PluginBuilder, TauriPlugin},
    webview::PageLoadEvent,
};
use tokio::{
    net::TcpStream,
    sync::{Mutex, watch},
};
#[cfg(any(
    feature = "rustls-tls",
    feature = "rustls-tls-native-roots",
    feature = "native-tls"
))]
use tokio_tungstenite::connect_async_tls_with_config;
#[cfg(not(any(
    feature = "rustls-tls",
    feature = "rustls-tls-native-roots",
    feature = "native-tls"
)))]
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        protocol::{CloseFrame as ProtocolCloseFrame, WebSocketConfig},
    },
};

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::str::FromStr;
use std::sync::{Arc, Mutex as StdMutex, PoisonError};

#[cfg(test)]
mod test;

type Id = u32;
type WebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type WebSocketWriter = SplitSink<WebSocket, Message>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Websocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("connection not found for the given id: {0}")]
    ConnectionNotFound(Id),
    #[error(transparent)]
    InvalidHeaderValue(#[from] tokio_tungstenite::tungstenite::http::header::InvalidHeaderValue),
    #[error(transparent)]
    InvalidHeaderName(#[from] tokio_tungstenite::tungstenite::http::header::InvalidHeaderName),
    #[error("the page that opened this connection was replaced")]
    PageReplaced,
}

impl Serialize for Error {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.to_string().as_str())
    }
}

#[derive(Default)]
struct ConnectionManager(Mutex<HashMap<Id, Connection>>);

/// Its own lock, so a write the network holds up never holds up the others.
#[derive(Clone)]
struct Connection {
    writer: Arc<Mutex<WebSocketWriter>>,
    page: Page,
}

/// The page each webview shows, by webview label. A page's connections live as
/// long as its sender: a page that is reloaded, or killed by the system and
/// loaded again, never closes them itself.
#[derive(Default)]
struct Pages(StdMutex<HashMap<String, watch::Sender<()>>>);

impl Pages {
    fn current(&self, label: &str) -> Page {
        let mut pages = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let page = pages
            .entry(label.to_owned())
            .or_insert_with(|| watch::channel(()).0);
        Page(page.subscribe())
    }

    /// Ends every connection the webview's page opened, those still being made
    /// included. What opens next belongs to the page that replaces it.
    fn replace(&self, label: &str) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(label);
    }
}

#[derive(Clone)]
struct Page(watch::Receiver<()>);

impl Page {
    /// Runs `work` for as long as the page is there.
    async fn run<T>(&mut self, work: impl Future<Output = T>) -> Result<T> {
        // Nothing is ever sent: this resolves when the page's sender is dropped.
        // Polled first, so work that is always ready can't starve it.
        let replaced = pin!(self.0.changed());
        match select(replaced, pin!(work)).await {
            Either::Left(_) => Err(Error::PageReplaced),
            Either::Right((output, _)) => Ok(output),
        }
    }
}

/// Default number of incoming messages retained per connection for replay.
const DEFAULT_REPLAY_BUFFER_SIZE: usize = 256;

/// Ring buffer of recent incoming messages so the frontend can recover
/// messages it missed while the webview was suspended.
struct ConnectionBuffer {
    next_seq: u64,
    capacity: usize,
    buffer: VecDeque<(u64, serde_json::Value)>,
}

impl ConnectionBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            next_seq: 1,
            capacity,
            buffer: VecDeque::new(),
        }
    }

    /// Assigns the next sequence number to `message`, retains it in the ring
    /// buffer and returns the `{ seq, message }` envelope to send to JS.
    fn push(&mut self, message: serde_json::Value) -> serde_json::Value {
        let seq = self.next_seq;
        self.next_seq += 1;
        if self.capacity > 0 {
            if self.buffer.len() == self.capacity {
                self.buffer.pop_front();
            }
            self.buffer.push_back((seq, message.clone()));
        }
        serde_json::json!({ "seq": seq, "message": message })
    }
}

/// Maximum number of connections to retain replay buffers for. When exceeded,
/// the oldest buffer is dropped to free memory.
const MAX_REPLAY_BUFFERS: usize = 5;

#[derive(Default)]
struct ReplayBuffersInner {
    /// Connection ids in insertion order, oldest first.
    order: VecDeque<Id>,
    buffers: HashMap<Id, ConnectionBuffer>,
}

impl ReplayBuffersInner {
    fn insert(&mut self, id: Id, buffer: ConnectionBuffer) {
        if self.buffers.insert(id, buffer).is_none() {
            self.order.push_back(id);
        }
        while self.buffers.len() > MAX_REPLAY_BUFFERS {
            match self.order.pop_front() {
                Some(oldest) => {
                    self.buffers.remove(&oldest);
                }
                None => break,
            }
        }
    }

    fn remove(&mut self, id: Id) {
        self.buffers.remove(&id);
        self.order.retain(|kept| *kept != id);
    }
}

#[derive(Default)]
struct ReplayBuffers(Mutex<ReplayBuffersInner>);

#[derive(Serialize)]
struct ReplayedMessage {
    seq: u64,
    message: serde_json::Value,
}

#[derive(Serialize)]
struct RecoverResponse {
    messages: Vec<ReplayedMessage>,
    /// `true` if messages newer than `after` were already evicted from the
    /// replay buffer; the application must resync at the protocol level.
    gap: bool,
}

#[cfg(any(
    feature = "rustls-tls",
    feature = "rustls-tls-native-roots",
    feature = "native-tls"
))]
struct TlsConnector(Mutex<Option<Connector>>);

#[derive(Deserialize)]
#[serde(untagged, rename_all = "camelCase")]
enum Max {
    None,
    Number(usize),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ConnectionConfig {
    pub read_buffer_size: Option<usize>,
    pub write_buffer_size: Option<usize>,
    pub max_write_buffer_size: Option<usize>,
    pub max_message_size: Option<Max>,
    pub max_frame_size: Option<Max>,
    #[serde(default)]
    pub accept_unmasked_frames: bool,
    pub headers: Option<Vec<(String, String)>>,
    /// Number of incoming messages retained for replay via the `recover`
    /// command. Defaults to 256. Set to 0 to disable buffering.
    pub replay_buffer_size: Option<usize>,
}

impl From<ConnectionConfig> for WebSocketConfig {
    fn from(config: ConnectionConfig) -> Self {
        let mut builder =
            WebSocketConfig::default().accept_unmasked_frames(config.accept_unmasked_frames);

        if let Some(read_buffer_size) = config.read_buffer_size {
            builder = builder.read_buffer_size(read_buffer_size)
        }

        if let Some(write_buffer_size) = config.write_buffer_size {
            builder = builder.write_buffer_size(write_buffer_size)
        }

        if let Some(max_write_buffer_size) = config.max_write_buffer_size {
            builder = builder.max_write_buffer_size(max_write_buffer_size)
        }

        if let Some(max_message_size) = config.max_message_size {
            let max_size = match max_message_size {
                Max::None => Option::None,
                Max::Number(n) => Some(n),
            };
            builder = builder.max_message_size(max_size);
        }

        if let Some(max_frame_size) = config.max_frame_size {
            let max_size = match max_frame_size {
                Max::None => Option::None,
                Max::Number(n) => Some(n),
            };
            builder = builder.max_frame_size(max_size);
        }

        builder
    }
}

#[derive(Deserialize, Serialize)]
struct CloseFrame {
    pub code: u16,
    pub reason: String,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", content = "data")]
enum WebSocketMessage {
    Text(String),
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<CloseFrame>),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConnectArgs {
    url: String,
    on_message: JavaScriptChannelId,
    config: Option<ConnectionConfig>,
}

/// Runs `connect` for the page that called it. `#[tauri::command]` would look
/// that page up on a worker thread, where another may have replaced it already.
fn invoke_connect<R: Runtime>(
    Invoke {
        message, resolver, ..
    }: Invoke<R>,
) {
    let webview = message.webview();
    let page = webview.state::<Pages>().current(webview.label());
    let args = match message.payload() {
        InvokeBody::Json(args) => ConnectArgs::deserialize(args),
        InvokeBody::Raw(_) => Err(serde_json::Error::custom("expected JSON arguments")),
    };
    match args {
        Ok(args) => resolver
            .respond_async(async move { connect(webview, page, args).await.map_err(Into::into) }),
        Err(error) => resolver.invoke_error(InvokeError::from_error(error)),
    }
}

async fn connect<R: Runtime>(
    webview: Webview<R>,
    mut page: Page,
    ConnectArgs {
        url,
        on_message,
        config,
    }: ConnectArgs,
) -> Result<Id> {
    let id = rand::random();
    let on_message = on_message.channel_on::<_, serde_json::Value>(webview.clone());
    let replay_capacity = config
        .as_ref()
        .and_then(|c| c.replay_buffer_size)
        .unwrap_or(DEFAULT_REPLAY_BUFFER_SIZE);
    let mut request = url.as_str().into_client_request()?;

    if let Some(headers) = config.as_ref().and_then(|c| c.headers.as_ref()) {
        for (k, v) in headers {
            let header_name = HeaderName::from_str(k.as_str())?;
            let header_value = HeaderValue::from_str(v.as_str())?;
            request.headers_mut().insert(header_name, header_value);
        }
    }

    if let Some(state) = webview.app_handle().try_state::<RequestCallback<R>>() {
        (state.inner().0)(url, request.headers_mut(), webview.app_handle());
    }

    #[cfg(any(
        feature = "rustls-tls",
        feature = "rustls-tls-native-roots",
        feature = "native-tls"
    ))]
    let tls_connector = match webview.try_state::<TlsConnector>() {
        Some(tls_connector) => tls_connector.0.lock().await.clone(),
        None => None,
    };

    #[cfg(any(
        feature = "rustls-tls",
        feature = "rustls-tls-native-roots",
        feature = "native-tls"
    ))]
    let handshake =
        connect_async_tls_with_config(request, config.map(Into::into), false, tls_connector);
    #[cfg(not(any(
        feature = "rustls-tls",
        feature = "rustls-tls-native-roots",
        feature = "native-tls"
    )))]
    let handshake = connect_async_with_config(request, config.map(Into::into), false);
    let (ws_stream, _) = page.run(handshake).await??;

    let (write, read) = ws_stream.split();
    let connection = Connection {
        writer: Arc::new(Mutex::new(write)),
        page: page.clone(),
    };
    webview
        .state::<ConnectionManager>()
        .0
        .lock()
        .await
        .insert(id, connection);
    webview
        .state::<ReplayBuffers>()
        .0
        .lock()
        .await
        .insert(id, ConnectionBuffer::new(replay_capacity));

    tauri::async_runtime::spawn(async move {
        let reading = read.for_each(|message| {
            let webview_ = webview.clone();
            let on_message_ = on_message.clone();
            async move {
                if let Ok(Message::Close(_)) = message {
                    let manager = webview_.state::<ConnectionManager>();
                    manager.0.lock().await.remove(&id);
                }

                let response = match message {
                    Ok(Message::Text(t)) => {
                        serde_json::to_value(WebSocketMessage::Text(t.to_string())).unwrap()
                    }
                    Ok(Message::Binary(t)) => {
                        serde_json::to_value(WebSocketMessage::Binary(t.to_vec())).unwrap()
                    }
                    Ok(Message::Ping(t)) => {
                        serde_json::to_value(WebSocketMessage::Ping(t.to_vec())).unwrap()
                    }
                    Ok(Message::Pong(t)) => {
                        serde_json::to_value(WebSocketMessage::Pong(t.to_vec())).unwrap()
                    }
                    Ok(Message::Close(t)) => {
                        serde_json::to_value(WebSocketMessage::Close(t.map(|v| CloseFrame {
                            code: v.code.into(),
                            reason: v.reason.to_string(),
                        })))
                        .unwrap()
                    }
                    Ok(Message::Frame(_)) => serde_json::Value::Null, // This value can't be recieved.
                    Err(e) => serde_json::to_value(Error::from(e)).unwrap(),
                };

                let envelope = {
                    let buffers = webview_.state::<ReplayBuffers>();
                    let mut buffers = buffers.0.lock().await;
                    match buffers.buffers.get_mut(&id) {
                        Some(buffer) => buffer.push(response),
                        None => serde_json::json!({ "seq": 0, "message": response }),
                    }
                };

                let _ = on_message_.send(envelope);
            }
        });
        let read_to_the_end = page.run(reading).await;
        // Also after a failed read: the writer alone keeps the socket open.
        webview
            .state::<ConnectionManager>()
            .0
            .lock()
            .await
            .remove(&id);
        if let Err(replaced) = read_to_the_end {
            webview.state::<ReplayBuffers>().0.lock().await.remove(id);
            // The page is gone, so nobody hears this. If it isn't, it has to
            // know that the connection is.
            let message = serde_json::to_value(replaced).unwrap();
            let _ = on_message.send(serde_json::json!({ "seq": 0, "message": message }));
        }
    });

    Ok(id)
}

/// Returns buffered incoming messages with a sequence number greater than
/// `after`, so the frontend can catch up after the webview was suspended.
#[tauri::command]
async fn recover(
    buffers: State<'_, ReplayBuffers>,
    id: Id,
    after: u64,
) -> Result<RecoverResponse> {
    let buffers = buffers.0.lock().await;
    let buffer = buffers
        .buffers
        .get(&id)
        .ok_or(Error::ConnectionNotFound(id))?;

    let last_received = buffer.next_seq - 1;
    let messages: Vec<ReplayedMessage> = buffer
        .buffer
        .iter()
        .filter(|(seq, _)| *seq > after)
        .map(|(seq, message)| ReplayedMessage {
            seq: *seq,
            message: message.clone(),
        })
        .collect();

    let gap = last_received > after
        && messages.first().map_or(true, |m| m.seq > after + 1);

    Ok(RecoverResponse { messages, gap })
}

#[tauri::command]
async fn send(
    manager: State<'_, ConnectionManager>,
    id: Id,
    message: WebSocketMessage,
) -> Result<()> {
    let connection = manager.0.lock().await.get(&id).cloned();
    let Connection { writer, mut page } = connection.ok_or(Error::ConnectionNotFound(id))?;
    let message = match message {
        WebSocketMessage::Text(t) => Message::Text(t.into()),
        WebSocketMessage::Binary(t) => Message::Binary(t.into()),
        WebSocketMessage::Ping(t) => Message::Ping(t.into()),
        WebSocketMessage::Pong(t) => Message::Pong(t.into()),
        WebSocketMessage::Close(t) => Message::Close(t.map(|v| ProtocolCloseFrame {
            code: v.code.into(),
            reason: v.reason.into(),
        })),
    };
    page.run(async { writer.lock().await.send(message).await })
        .await??;
    Ok(())
}

pub fn init<R: Runtime>() -> TauriPlugin<R> {
    Builder::new().build()
}

type RqCb<R> =
    Box<dyn Fn(String, &mut HeaderMap<HeaderValue>, &AppHandle<R>) + Send + Sync + 'static>;

/// Struct to provide concrete type for the manager
struct RequestCallback<R: Runtime>(RqCb<R>);

pub struct Builder<R: Runtime> {
    tls_connector: Option<Connector>,
    merge_headers: Option<RequestCallback<R>>,
}

impl<R> Builder<R>
where
    R: Runtime,
{
    pub fn new() -> Self {
        Self {
            tls_connector: None,
            merge_headers: None,
        }
    }

    /// add a callback which is able to modify the initial headers of the http upgrade request.
    /// This is useful for scenarios where the frontend may not know all the required headers that must be sent.
    /// e.g. in the scenario of http-only cookies
    pub fn merge_header_callback(mut self, cb: RqCb<R>) -> Self {
        self.merge_headers.replace(RequestCallback(cb));
        self
    }

    pub fn tls_connector(mut self, connector: Connector) -> Self {
        self.tls_connector.replace(connector);
        self
    }

    pub fn build(self) -> TauriPlugin<R> {
        let commands: Box<dyn Fn(Invoke<R>) -> bool + Send + Sync> =
            Box::new(tauri::generate_handler![send, recover]);
        PluginBuilder::new("websocket")
            .invoke_handler(move |invoke| match invoke.message.command() {
                "connect" => {
                    invoke_connect(invoke);
                    true
                }
                _ => commands(invoke),
            })
            .setup(|app, _api| {
                #[cfg(any(feature = "rustls-tls", feature = "rustls-tls-native-roots"))]
                if (self.tls_connector.is_none()
                    || matches!(self.tls_connector, Some(Connector::Plain)))
                    && rustls::crypto::CryptoProvider::get_default().is_none()
                {
                    // This can only fail if there is already a default provider which we checked for already.
                    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
                }

                app.manage(ConnectionManager::default());
                app.manage(ReplayBuffers::default());
                app.manage(Pages::default());

                if let Some(cb) = self.merge_headers {
                    app.manage(cb);
                }

                #[cfg(any(
                    feature = "rustls-tls",
                    feature = "rustls-tls-native-roots",
                    feature = "native-tls"
                ))]
                app.manage(TlsConnector(Mutex::new(self.tls_connector)));
                Ok(())
            })
            .on_page_load(|webview, payload| {
                // Runs before the new page's first script.
                if payload.event() == PageLoadEvent::Started {
                    webview.state::<Pages>().replace(webview.label());
                }
            })
            .build()
    }
}
