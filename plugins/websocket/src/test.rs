// Copyright 2019-2023 Tauri Programme within The Commons Conservancy
// SPDX-License-Identifier: Apache-2.0
// SPDX-License-Identifier: MIT

use super::*;
use std::{sync::Barrier, time::Duration};
use tauri::{
    WebviewWindow, WebviewWindowBuilder,
    ipc::{CallbackFn, InvokeBody, InvokeResponse},
    test::{INVOKE_KEY, MockRuntime, mock_builder, mock_context, noop_assets},
    utils::acl::ExecutionContext,
    webview::InvokeRequest,
};
use tokio::{
    io::AsyncReadExt,
    net::TcpListener,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    time::timeout,
};
use tokio_tungstenite::accept_async;

const TIMEOUT: Duration = Duration::from_secs(20);

struct TestApp {
    app: tauri::App<MockRuntime>,
    webview: WebviewWindow<MockRuntime>,
    /// Every message the plugin hands the page, with its channel.
    delivered: UnboundedReceiver<(u32, String)>,
}

fn test_app() -> TestApp {
    let (deliver, delivered) = unbounded_channel();
    let mut context = mock_context(noop_assets());
    for command in ["connect", "send"] {
        context.runtime_authority_mut().__allow_command(
            format!("plugin:websocket|{command}"),
            ExecutionContext::Local,
        );
    }
    let app = mock_builder()
        .plugin(init())
        .channel_interceptor(move |_, channel, _, body| {
            let tauri::ipc::InvokeResponseBody::Json(body) = body else {
                return true;
            };
            let _ = deliver.send((channel.0, body.clone()));
            true
        })
        .build(context)
        .unwrap();
    let webview = WebviewWindowBuilder::new(&app, "main", Default::default())
        .build()
        .unwrap();
    TestApp {
        app,
        webview,
        delivered,
    }
}

/// Calls a command as the page does. The call is made once this returns, its
/// answer comes later.
fn call<T: serde::de::DeserializeOwned>(
    webview: &WebviewWindow<MockRuntime>,
    command: &str,
    args: serde_json::Value,
) -> impl Future<Output = std::result::Result<T, serde_json::Value>> {
    let (respond, mut answer) = unbounded_channel();
    let request = InvokeRequest {
        cmd: format!("plugin:websocket|{command}"),
        callback: CallbackFn(1),
        error: CallbackFn(2),
        url: "tauri://localhost".parse().unwrap(),
        body: InvokeBody::Json(args),
        headers: Default::default(),
        invoke_key: INVOKE_KEY.to_string(),
    };
    let webview: &Webview<MockRuntime> = webview.as_ref();
    webview.clone().on_message(
        request,
        Box::new(move |_, _, response, _, _| {
            let _ = respond.send(response);
        }),
    );
    async move {
        match next(&mut answer).await {
            InvokeResponse::Ok(body) => Ok(body.deserialize().unwrap()),
            InvokeResponse::Err(error) => Err(error.0),
        }
    }
}

fn connect_from(
    webview: &WebviewWindow<MockRuntime>,
    port: u16,
    channel: u32,
) -> impl Future<Output = std::result::Result<Id, serde_json::Value>> {
    let args = serde_json::json!({
        "url": format!("ws://127.0.0.1:{port}"),
        "onMessage": format!("__CHANNEL__:{channel}"),
    });
    call(webview, "connect", args)
}

/// A server that reports each connection it accepts and each one that ends.
async fn server() -> (u16, UnboundedReceiver<&'static str>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (report, events) = unbounded_channel();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, report.clone()));
        }
    });
    (port, events)
}

async fn serve(stream: TcpStream, report: UnboundedSender<&'static str>) {
    let mut socket = accept_async(stream).await.unwrap();
    let _ = report.send("opened");
    while let Some(Ok(_)) = socket.next().await {}
    let _ = report.send("ended");
}

async fn next<T>(events: &mut UnboundedReceiver<T>) -> T {
    timeout(TIMEOUT, events.recv()).await.unwrap().unwrap()
}

async fn open_connections(app: &tauri::App<MockRuntime>) -> usize {
    app.state::<ConnectionManager>().0.lock().await.len()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_page_takes_its_connections_with_it() {
    let TestApp {
        app,
        webview,
        mut delivered,
    } = test_app();
    let (port, mut events) = server().await;
    let mut ended = Vec::new();
    for channel in [1, 2, 3, 4] {
        ended.push(connect_from(&webview, port, channel).await.unwrap());
        assert_eq!(next(&mut events).await, "opened");
    }

    app.state::<Pages>().replace("main");
    let kept = connect_from(&webview, port, 5).await.unwrap();

    let mut seen = Vec::new();
    for _ in 0..5 {
        seen.push(next(&mut events).await);
    }
    seen.sort_unstable();
    assert_eq!(seen, ["ended", "ended", "ended", "ended", "opened"]);

    let mut told = Vec::new();
    for _ in 0..4 {
        let (channel, message) = next(&mut delivered).await;
        assert!(message.contains("was replaced"), "{message}");
        told.push(channel);
    }
    told.sort_unstable();
    assert_eq!(told, [1, 2, 3, 4]);

    let manager = app.state::<ConnectionManager>();
    assert_eq!(
        manager.0.lock().await.keys().copied().collect::<Vec<_>>(),
        [kept]
    );
    let buffers = app.state::<ReplayBuffers>();
    let buffers = buffers.0.lock().await;
    assert!(ended.iter().all(|id| !buffers.buffers.contains_key(id)));
    assert_eq!(buffers.order, [kept]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_being_made_ends_with_its_page() {
    let TestApp { app, webview, .. } = test_app();
    // Takes the connection and never answers the handshake.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let connecting = connect_from(&webview, port, 1);
    let (mut stream, _) = listener.accept().await.unwrap();

    app.state::<Pages>().replace("main");

    assert_eq!(
        connecting.await.unwrap_err(),
        Error::PageReplaced.to_string()
    );
    let mut handshake = Vec::new();
    timeout(TIMEOUT, stream.read_to_end(&mut handshake))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(open_connections(&app).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_asked_for_before_the_page_was_replaced_ends_with_it() {
    let TestApp { app, webview, .. } = test_app();
    let (port, mut events) = server().await;
    // Keeps every worker that runs commands busy until the page is replaced.
    let commands = tauri::async_runtime::handle();
    let workers = commands.inner().metrics().num_workers();
    let busy = Arc::new(Barrier::new(workers + 1));
    let replaced = Arc::new(Barrier::new(workers + 1));
    for _ in 0..workers {
        let (busy, replaced) = (busy.clone(), replaced.clone());
        commands.spawn(async move {
            busy.wait();
            replaced.wait();
        });
    }
    busy.wait();

    let connecting = connect_from(&webview, port, 1);
    app.state::<Pages>().replace("main");
    replaced.wait();

    assert_eq!(
        connecting.await.unwrap_err(),
        Error::PageReplaced.to_string()
    );
    assert_eq!(open_connections(&app).await, 0);
    assert!(events.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_connection_is_let_go() {
    let TestApp {
        app,
        webview,
        mut delivered,
    } = test_app();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        drop(accept_async(stream).await.unwrap());
        listener
    });
    connect_from(&webview, port, 1).await.unwrap();
    server.await.unwrap();

    // The read error reaches the page first, then the connection goes.
    next(&mut delivered).await;
    timeout(TIMEOUT, async {
        while open_connections(&app).await > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_the_network_holds_up_ends_with_its_page() {
    let TestApp { app, webview, .. } = test_app();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    // Answers the handshake, then reads nothing.
    let accepting = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        accept_async(stream).await.unwrap()
    });
    let id = connect_from(&webview, port, 1).await.unwrap();
    let mut socket = accepting.await.unwrap();
    // More than the sockets' buffers hold.
    let message = serde_json::json!({ "type": "Text", "data": "x".repeat(32 << 20) });
    let args = serde_json::json!({ "id": id, "message": message });
    let sending = call::<()>(&webview, "send", args);
    let writer = app.state::<ConnectionManager>().0.lock().await[&id]
        .writer
        .clone();
    timeout(TIMEOUT, async {
        while writer.try_lock().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(writer);

    app.state::<Pages>().replace("main");

    assert_eq!(sending.await.unwrap_err(), Error::PageReplaced.to_string());
    // The message was cut short, so the server reads an error, not a message.
    assert!(
        timeout(TIMEOUT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(open_connections(&app).await, 0);
}
