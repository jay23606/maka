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

use super::{
    DeviceIdentity, InviteRole, MakaServerClient, Sandbox, TlsTrust, command_for, invite_request,
    output, spawn_ready, stop,
};
use futures_util::{SinkExt, StreamExt};
use maka_event_log::root::{RootNamespaces, RootOwner};
use maka_host_runtime::application::{
    host::{
        Client, VERSION,
        protocol::{Opening, Request, Response},
    },
    transport::{Reply, wire},
};
use maka_plugin_core::operation::{OperationOutcome, OperationResult, Receipt};
use reqwest::{StatusCode, header};
use serde_json::{Value, json};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    process::{Child, Command},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::client::generate_key,
        protocol::{CloseFrame, Role, frame::coding::CloseCode},
    },
};

const ORIGIN: &str = "https://maka.example.test";

struct Server {
    child: Child,
    control: MakaServerClient,
    http: reqwest::Client,
    admin: String,
    pin: String,
}

fn command(sandbox: &Sandbox, process: &str) -> Command {
    let tmp = sandbox.directory.path().join(process);
    std::fs::create_dir_all(&tmp).unwrap();
    let mut command = command_for(&crate::maka_executable(), &sandbox.home, &sandbox.workspace);
    command.env("TMPDIR", tmp);
    command
}

impl Server {
    async fn start(sandbox: &Sandbox, web: bool) -> Self {
        let state = sandbox.directory.path().join("server");
        let mut server = command(sandbox, "s");
        server
            .args([
                "server",
                "up",
                "--http",
                "127.0.0.1:0",
                "--api-https",
                "127.0.0.1:0",
                "--self-signed",
                "--tls-san",
                "127.0.0.1",
                "--state-dir",
            ])
            .arg(&state);
        if web {
            server.args([
                "--web-origin",
                ORIGIN,
                "--web-origin",
                "http://localhost:3000",
            ]);
        }
        let (child, ready) = spawn_ready(server, Stdio::inherit()).await;
        let pin = ready["certSha256"].as_str().unwrap().to_owned();
        let control = MakaServerClient::new(
            ready["serverUrl"].as_str().unwrap(),
            TlsTrust::LeafSha256(hex::decode(&pin).unwrap().try_into().unwrap()),
        )
        .unwrap();
        let cert: Value = serde_json::from_slice(
            &tokio::fs::read(state.join("server-tls.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        let certificate = reqwest::Certificate::from_der(
            &hex::decode(cert["certDer"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        let http = reqwest::Client::builder()
            .no_proxy()
            .add_root_certificate(certificate)
            .build()
            .unwrap();
        Self {
            child,
            control,
            http,
            pin,
            admin: ready["adminToken"].as_str().unwrap().to_owned(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.control.server_url())
    }

    async fn join(&self, sandbox: &Sandbox, opt_out: bool) -> Value {
        let invite = self
            .control
            .invite(&self.admin, &invite_request(InviteRole::Host))
            .await
            .unwrap();
        output(self.join_command(sandbox, &invite.token, opt_out)).await
    }

    fn join_command(&self, sandbox: &Sandbox, token: &str, opt_out: bool) -> Command {
        let mut join = command(sandbox, "j");
        join.args([
            "host",
            "join",
            self.control.server_url(),
            "--cert-sha256",
            &self.pin,
            "--token",
            token,
            "--no-mirror",
            "--root",
        ])
        .arg(&sandbox.root);
        if opt_out {
            join.arg("--no-config-sync");
        }
        join
    }

    async fn ticket(&self, token: &str, root: &str) -> String {
        let response = self
            .http
            .post(self.url("api/v1/web/ticket"))
            .bearer_auth(token)
            .header(header::ORIGIN, ORIGIN)
            .json(&json!({"rootId":root}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            ORIGIN
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let ticket = response.json::<Value>().await.unwrap();
        assert_eq!(ticket["expiresInSecs"], 60);
        ticket["ticket"].as_str().unwrap().to_owned()
    }

    async fn websocket(&self, ticket: &str, origin: &str) -> reqwest::Response {
        self.http
            .get(self.url(&format!("api/v1/web/ws?ticket={ticket}")))
            .header(header::ORIGIN, origin)
            .header(header::UPGRADE, "websocket")
            .header(header::CONNECTION, "Upgrade")
            .header(header::SEC_WEBSOCKET_VERSION, "13")
            .header(header::SEC_WEBSOCKET_KEY, generate_key())
            .send()
            .await
            .unwrap_or_else(|error| panic!("{}", error.without_url()))
    }
}

async fn start_host(sandbox: &Sandbox) -> (Child, Value, Client) {
    let mut host = command(sandbox, "h");
    host.args(["host", "serve", "--root"]).arg(&sandbox.root);
    let (child, ready) = spawn_ready(host, Stdio::inherit()).await;
    let mut client = Client::connect(Path::new(ready["socketPath"].as_str().unwrap()), None)
        .await
        .unwrap();
    while client
        .catalogue()
        .describe("settings")
        .unwrap()
        .registration_epoch
        .is_none()
    {
        client.refresh().await.unwrap();
        tokio::task::yield_now().await;
    }
    (child, ready, client)
}

async fn cleanup_root(root: &Path) {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let namespaces = RootNamespaces::for_current_account().unwrap();
        let owner = RootOwner::open_existing(&root, &namespaces).unwrap();
        let control = owner.control_directory().to_owned();
        let lock = owner.lock_path().to_owned();
        // The fixture has stopped its children and is the only user of this Root.
        drop(owner);
        std::fs::remove_dir_all(control).unwrap();
        std::fs::remove_file(lock).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn https_web_ticket_routes_host_rpc_once_and_reports_offline() {
    timeout(Duration::from_secs(90), async {
        let sandbox = Sandbox::new().await.unwrap();
        let server = Server::start(&sandbox, true).await;
        let preflight = server
            .http
            .request(reqwest::Method::OPTIONS, server.url("api/v1/web/ticket"))
            .header(header::ORIGIN, ORIGIN)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                "authorization,content-type",
            )
            .send()
            .await
            .unwrap();
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            preflight.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            ORIGIN
        );
        let join = server.join(&sandbox, false).await;
        let root = join["rootId"].as_str().unwrap();
        let invite = server
            .control
            .invite(&server.admin, &invite_request(InviteRole::Device))
            .await
            .unwrap();
        let device = DeviceIdentity::generate().unwrap();
        let joined = server
            .control
            .join_device(&invite.token, &device, "Browser".into())
            .await
            .unwrap();
        let (host, ready, mut local) = start_host(&sandbox).await;

        let mut ticket = server.ticket(&joined.device_token, root).await;
        assert_eq!(
            server
                .websocket(&ticket, "https://unknown.example.test")
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        let response = loop {
            let response = server.websocket(&ticket, ORIGIN).await;
            if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                break response;
            }
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            sleep(Duration::from_millis(100)).await;
            ticket = server.ticket(&joined.device_token, root).await;
        };
        assert_eq!(
            server.websocket(&ticket, ORIGIN).await.status(),
            StatusCode::UNAUTHORIZED
        );
        let mut websocket =
            WebSocketStream::from_raw_socket(response.upgrade().await.unwrap(), Role::Client, None)
                .await;
        let mut opening = Vec::new();
        wire::write(
            &mut opening,
            &Opening {
                version: VERSION,
                epoch: None,
                client_instance: None,
                request: Request::Status,
            },
        )
        .await
        .unwrap();
        websocket
            .send(Message::Binary(opening.into()))
            .await
            .unwrap();
        let mut data = Vec::new();
        loop {
            let Message::Binary(frame) = websocket.next().await.unwrap().unwrap() else {
                panic!("missing Host RPC reply")
            };
            data.extend_from_slice(&frame);
            if data.len() >= 4
                && data.len() - 4 >= u32::from_be_bytes(data[0..4].try_into().unwrap()) as usize
            {
                break;
            }
        }
        let Response::Status(status) = wire::Reader::new(data.as_slice()).read().await.unwrap()
        else {
            panic!("expected Host status RPC response");
        };
        assert_eq!(status.root_id, root);
        assert_eq!(
            status.epoch.to_string(),
            ready["hostEpoch"].as_str().unwrap()
        );
        assert_eq!(status.pid.get(), host.id().unwrap());
        drop(websocket);

        // Use an idle tunnel so the browser initiates the closing handshake.
        let ticket = server.ticket(&joined.device_token, root).await;
        let response = server.websocket(&ticket, ORIGIN).await;
        assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
        let mut websocket =
            WebSocketStream::from_raw_socket(response.upgrade().await.unwrap(), Role::Client, None)
                .await;
        let close = CloseFrame {
            code: CloseCode::Normal,
            reason: "done".into(),
        };
        websocket
            .send(Message::Close(Some(close.clone())))
            .await
            .unwrap();
        let reply = timeout(Duration::from_secs(3), websocket.next())
            .await
            .unwrap();
        assert_eq!(reply.unwrap().unwrap(), Message::Close(Some(close)));
        drop(websocket);

        local.close().await.unwrap();
        stop(host).await;

        let offline_ticket = server.ticket(&server.admin, root).await;
        let offline = server.websocket(&offline_ticket, ORIGIN).await;
        assert_eq!(offline.status(), StatusCode::SERVICE_UNAVAILABLE);
        let error: Value = offline.json().await.unwrap();
        assert_eq!(error["code"], "host_offline");
        assert_eq!(error["rootId"], root);
        assert_eq!(error["mirrorPath"], "/api/v1/mirror");
        stop(server.child).await;
        cleanup_root(&sandbox.root).await;
    })
    .await
    .expect("Web gateway scenario timed out");
}

async fn call(client: &Client, endpoint: &str, method: &str, input: Value) -> Value {
    let mut call = client
        .call(endpoint, method.into(), input, Default::default())
        .await
        .unwrap();
    call.start().await.unwrap();
    let reply = match call.receive().await.unwrap() {
        Reply::Prepared { .. } => call.confirm(Value::Null).await.unwrap(),
        reply => reply,
    };
    reply.cleanup().unwrap().as_ref().unwrap();
    match reply {
        Reply::Finished { result, .. } => result.unwrap(),
        Reply::Mutation { reply, .. } => match reply.receipt {
            Receipt::Recorded {
                outcome:
                    OperationOutcome::Returned {
                        result: OperationResult::Success { value },
                    },
                ..
            } => value,
            reply => panic!("unexpected Settings receipt: {reply:?}"),
        },
        reply => panic!("unexpected Settings reply: {reply:?}"),
    }
}

#[tokio::test]
async fn shared_config_adopts_on_joined_host_and_survives_server_shutdown() {
    timeout(Duration::from_secs(90), async {
        let sandbox = Sandbox::new().await.unwrap();
        let server = Server::start(&sandbox, false).await;
        assert_eq!(
            server.join(&sandbox, true).await["configSyncEnabled"],
            false
        );
        let file = sandbox.root.join("maka-server.json");
        let before = tokio::fs::read(&file).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&before).unwrap()["noConfigSync"],
            true
        );
        let rejected = server
            .join_command(&sandbox, "maka_invalid_invite", false)
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(!rejected.status.success());
        assert_eq!(tokio::fs::read(&file).await.unwrap(), before);
        assert_eq!(
            server.join(&sandbox, false).await["configSyncEnabled"],
            true
        );
        let (host, _, mut local) = start_host(&sandbox).await;

        let prefs = call(&local, "settings", "assistantPreferences", json!({})).await;
        let shell = sandbox.directory.path().join("local-shell");
        let sandbox_mode = "read-only";
        let shell_config = json!({"preference":"auto","executable":shell,"titles":false});
        let changed = call(
            &local,
            "settings",
            "updateAssistantPreferences",
            json!({
                "expectedRevision": prefs["revision"],
                "mutation": {"kind":"shell","value":shell_config},
            }),
        )
        .await;
        assert_eq!(changed["kind"], "committed");
        let changed = call(
            &local,
            "settings",
            "updateAssistantPreferences",
            json!({
                "expectedRevision": changed["revision"],
                "mutation": {"kind":"default_sandbox","mode":sandbox_mode},
            }),
        )
        .await;
        assert_eq!(changed["kind"], "committed");

        let bundle = json!({
            "settings":{"displayName":"Shared Operator","language":"ja"},
            "skills":[{"name":"portable-review", "sha256":"b".repeat(64)}],
            "modelAliases":{"review-model":{"connectionSlug":"portable-api","modelId":"gpt-4.1"}},
            "connectionTemplates":[{
                "slug":"portable-api", "name":"Portable API",
                "provider":{
                    "packageId":"maka.providers", "entryId":"maka.providers",
                    "scope":"profile", "name":"openai-compatible"
                },
                "baseUrl":"https://models.example.test/v1",
                "enabledModelIds":["gpt-4.1"],
                "modelOverrides":{"gpt-4.1":{"apiProtocol":"openai-chat-completions"}}
            }],
            "presets":[{
                "name":"Shared Review", "description":"Review a change",
                "instruction":"Check observable behavior.", "modelAlias":"review-model"
            }],
            "encryptedCredentials":{"format":"fixture-envelope","ciphertext":"ciphertext-fixture"},
        });
        let path = sandbox.directory.path().join("bundle.json");
        tokio::fs::write(&path, serde_json::to_vec(&bundle).unwrap())
            .await
            .unwrap();
        let mut publish = command(&sandbox, "p");
        publish
            .args([
                "server",
                "config",
                "publish",
                "--server",
                server.control.server_url(),
                "--token",
                &server.admin,
                "--cert-sha256",
                &server.pin,
                "--expected-revision",
                "0",
                "--file",
            ])
            .arg(path);
        assert_eq!(output(publish).await["revision"], 1);
        let mut show = command(&sandbox, "v");
        show.args([
            "server",
            "config",
            "show",
            "--server",
            server.control.server_url(),
            "--token",
            &server.admin,
            "--cert-sha256",
            &server.pin,
            "--since-revision",
            "1",
        ]);
        assert_eq!(output(show).await, Value::Null);
        let conflict = server
            .http
            .post(server.url("api/v1/config/publish"))
            .bearer_auth(&server.admin)
            .json(&json!({"expectedRevision":0,"config":{}}))
            .send()
            .await
            .unwrap();
        assert_eq!(conflict.status(), StatusCode::CONFLICT);
        assert_eq!(conflict.json::<Value>().await.unwrap()["actualRevision"], 1);

        let adopted_path = sandbox.root.join("shared-config.json");
        loop {
            match tokio::fs::read(&adopted_path).await {
                Ok(data) => {
                    let adopted: Value = serde_json::from_slice(&data).unwrap();
                    assert_eq!(adopted["adoptedRevision"], 1);
                    assert_eq!(adopted["config"]["skills"], bundle["skills"]);
                    assert_eq!(
                        adopted["config"]["encryptedCredentials"],
                        bundle["encryptedCredentials"]
                    );
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    sleep(Duration::from_millis(100)).await
                }
                Err(error) => panic!("{error}"),
            }
        }
        let assert_settings = |preferences: Value| {
            assert_eq!(preferences["displayName"], "Shared Operator");
            assert_eq!(preferences["language"], "ja");
            assert_eq!(preferences["shell"], shell_config);
            assert_eq!(preferences["defaultSandboxMode"], sandbox_mode);
        };
        assert_settings(call(&local, "settings", "assistantPreferences", json!({})).await);

        let presets = call(&local, "agent", "presets", json!({})).await;
        let [preset] = presets.as_array().unwrap().as_slice() else {
            panic!("expected the shared preset in the live Agent catalog");
        };
        assert_eq!(preset["name"], "Shared Review");
        assert_eq!(preset["model"]["modelId"], "gpt-4.1");
        let connection_id = preset["model"]["connectionId"].as_str().unwrap();
        let connection = call(
            &local,
            "settings",
            "connection",
            json!({"connectionId":connection_id}),
        )
        .await;
        assert_eq!(connection["target"]["slug"], "portable-api");
        assert_eq!(
            connection["target"]["configuration"]["baseUrl"],
            "https://models.example.test/v1"
        );

        stop(server.child).await;
        assert!(server.control.health().await.is_err());
        assert_settings(call(&local, "settings", "assistantPreferences", json!({})).await);
        local.close().await.unwrap();
        stop(host).await;
        let (offline, _, mut local) = start_host(&sandbox).await;
        assert_settings(call(&local, "settings", "assistantPreferences", json!({})).await);
        local.close().await.unwrap();
        stop(offline).await;
        cleanup_root(&sandbox.root).await;
    })
    .await
    .expect("Shared config scenario timed out");
}
