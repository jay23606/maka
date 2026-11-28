/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use super::{RpcDriver, logs_host};
use futures_util::{SinkExt, StreamExt};
use maka_host_runtime::{application::host::websocket::WebSocketListener, ipc::LocalListener};
use maka_ios_shell::bridge::HostBridge;
use maka_remote_client::TlsTrust;
use maka_remote_transport::websocket::WebSocketEndpoint;
use nsh_engine::{Bundle, EngineConfig, HostChannel};
use nsh_testing::Headless;
use serde_json::{Value, json};
use std::{net::SocketAddr, path::Path, time::Duration};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

struct Remote {
    root: String,
    bearer: String,
    addr: SocketAddr,
    stop: CancellationToken,
    server: JoinHandle<Result<(), String>>,
    _dir: tempfile::TempDir,
}

impl Remote {
    async fn start() -> Self {
        let (dir, host) = logs_host().await;
        #[cfg(unix)]
        let socket = dir.path().join("host.sock");
        #[cfg(windows)]
        let socket = std::path::PathBuf::from(format!(
            r"\\.\pipe\maka-ios-recovery-{}",
            uuid::Uuid::new_v4()
        ));
        let local = LocalListener::bind(&socket).unwrap();
        let listener = WebSocketListener::bind("127.0.0.1:0".parse().unwrap(), vec![])
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let access = host
            .prepare_access("ios-recovery-fixture".into())
            .await
            .unwrap();
        let stop = CancellationToken::new();
        let server = tokio::spawn({
            let stop = stop.clone();
            async move { host.serve(local, Some(listener), stop).await }
        });
        Self {
            root: access.root_id,
            bearer: access.credential,
            addr,
            stop,
            server,
            _dir: dir,
        }
    }

    async fn connect(&self, driver: &mut RpcDriver, addr: SocketAddr) -> Value {
        let snapshot = driver
            .call(
                "ios.connectWebSocket",
                json!({
                    "rootId": self.root,
                    "endpoint": format!("ws://{addr}/runtime-host"),
                    "bearer": self.bearer,
                }),
            )
            .await;
        snapshot["connections"][&self.root]["connection"].clone()
    }

    async fn web_snapshot(&self, driver: &mut RpcDriver) -> Value {
        driver
            .call(
                "ios.hostQuery",
                json!({
                    "rootId": self.root, "endpoint": "web", "method": "snapshot", "input": {}
                }),
            )
            .await["value"]
            .clone()
    }

    async fn close(mut self) {
        self.stop.cancel();
        (&mut self.server).await.unwrap().unwrap();
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.stop.cancel();
        self.server.abort();
    }
}

async fn launch(
    support: &Path,
) -> (
    HostBridge,
    Headless,
    RpcDriver,
    mpsc::UnboundedReceiver<Value>,
) {
    let runtime = Handle::current();
    let channel = HostChannel::new();
    let bridge = HostBridge::attach(channel.clone(), support.into(), runtime.clone())
        .await
        .unwrap();
    let (reply, replies) = mpsc::unbounded_channel();
    let (recovery, recovered) = mpsc::unbounded_channel();
    for (name, sender) in [("test.reply", reply), ("test.recovery", recovery)] {
        channel.handle(name, move |mut call| {
            sender.send(call.take_data()).unwrap();
        });
    }
    let bundle = Bundle::source(
        r#"
        import { host } from 'nsh';
        host.on('test.rpc', async ([[name, data]]) => {
          try { host.post('test.reply', [{ok: await host.call(name, data, {timeout: 0})}]); }
          catch (error) { host.post('test.reply', [{error: String(error)}]); }
        });
        host.on('ios.operationRecovery', data => host.post('test.recovery', data));
        "#
        .to_owned(),
    )
    .with_capabilities_json(Some(r#"{"host":true}"#))
    .unwrap();
    let mut config = EngineConfig::new(bundle);
    config.host = channel.clone();
    config.runtime = Some(runtime);
    let engine = Headless::start(config).unwrap();
    (bridge, engine, RpcDriver { channel, replies }, recovered)
}

async fn next_message<S>(socket: &mut WebSocketStream<S>) -> Message
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    socket.next().await.unwrap().unwrap()
}

async fn hold_mutation_reply(
    listener: TcpListener,
    upstream_addr: SocketAddr,
    bearer: String,
    terminal: oneshot::Sender<Value>,
    release: oneshot::Receiver<()>,
) {
    let mut streams = JoinSet::new();
    // The finalization and anchor streams are forwarded unchanged.
    for _ in 0..2 {
        let (mut phone, _) = listener.accept().await.unwrap();
        streams.spawn(async move {
            let mut host = TcpStream::connect(upstream_addr).await.unwrap();
            copy_bidirectional(&mut phone, &mut host).await
        });
    }
    let (socket, _) = listener.accept().await.unwrap();
    let mut phone = accept_async(socket).await.unwrap();
    let endpoint = WebSocketEndpoint::new(
        &format!("ws://{upstream_addr}/runtime-host"),
        TlsTrust::System,
    )
    .unwrap();
    let mut host = endpoint.open(Some(&bearer)).await.unwrap();
    // Each JSON frame has a separate length and payload WebSocket message.
    // Forward open, call and descriptors, and confirm through the real Host.
    for (sent, received) in [(2, 2), (4, 4), (2, 0)] {
        for _ in 0..sent {
            host.send(next_message(&mut phone).await).await.unwrap();
        }
        for _ in 0..received {
            phone.send(next_message(&mut host).await).await.unwrap();
        }
    }
    let _length = next_message(&mut host).await;
    let mutation: Value =
        serde_json::from_slice(&next_message(&mut host).await.into_data()).unwrap();
    assert_eq!(mutation["kind"], "mutation", "{mutation}");
    terminal.send(mutation).unwrap();
    // The Host finished. Hold the response until the bridge and engine are gone.
    release.await.unwrap();
    streams.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn interrupted_write_reopens_and_reconciles_only_on_its_original_host() {
    timeout(Duration::from_secs(30), async {
        let support = tempfile::tempdir().unwrap();
        let a = Remote::start().await;
        let b = Remote::start().await;
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy.local_addr().unwrap();
        let (terminal, completed) = oneshot::channel();
        let (release, dropped) = oneshot::channel();
        let proxy = tokio::spawn(hold_mutation_reply(proxy, a.addr, a.bearer.clone(), terminal, dropped));

        let (bridge, engine, mut driver, _) = launch(support.path()).await;
        let admission = a.connect(&mut driver, proxy_addr).await;
        b.connect(&mut driver, b.addr).await;
        let untouched_b = b.web_snapshot(&mut driver).await;
        let missing = driver.batch(json!([
            ["ios.hostQuery", {"endpoint":"web","method":"snapshot","input":{}}]
        ])).await;
        assert!(missing[0]["error"].as_str().unwrap().contains("rootId"));
        let unknown = driver.batch(json!([
            ["ios.hostQuery", {"rootId":"unregistered","endpoint":"web","method":"snapshot","input":{}}]
        ])).await;
        assert!(unknown[0]["error"].as_str().unwrap().contains("unknown Root 'unregistered'"));

        driver.channel.send("test.rpc", json!([["ios.hostMutate", {
            "rootId": a.root, "generation": admission["generation"],
            "endpoint": "web", "method": "save",
            "input": {"revision":null,"settings":{"enabled":true,"source":"custom","backend":{"kind":"tavily"}}},
        }]])).unwrap();
        let finished = completed.await.unwrap();
        let committed = &finished["reply"]["receipt"]["outcome"]["result"]["value"];
        assert_eq!(committed["kind"], "updated", "{finished}");
        assert!(driver.replies.try_recv().is_err(), "the terminal reply reached iOS");

        drop(bridge);
        drop(engine);
        drop(driver);
        release.send(()).unwrap();
        proxy.await.unwrap();

        let (bridge, engine, mut driver, mut recovered) = launch(support.path()).await;
        b.connect(&mut driver, b.addr).await;
        assert_eq!(b.web_snapshot(&mut driver).await, untouched_b);
        let a_reopened = a.connect(&mut driver, a.addr).await;
        assert_ne!(a_reopened["session"], admission["session"]);
        assert_eq!(
            recovered.recv().await.unwrap(),
            json!({"rootId":a.root,"session":a_reopened["session"],"settled":1,"pending":0}),
        );
        assert_eq!(a.web_snapshot(&mut driver).await, committed["snapshot"]);
        assert_eq!(b.web_snapshot(&mut driver).await, untouched_b);

        drop(engine);
        bridge.close().await.unwrap();
        a.close().await;
        b.close().await;
    }).await.expect("timed out recovering the interrupted iOS write");
}
