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

use super::{output, read_logs, spawn_ready, stop};
use crate::host_support::{Host, Sandbox, command_for};
use http_body_util::{BodyExt as _, Empty};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use maka_remote_pairing::{DeviceIdentity, parse_peer_id};
use maka_remote_transport::{
    PeerAccessRevoked, PeerConnection, PeerEndpoint, Relay, TlsTrust,
    maka_server::{
        Invite, InviteRequest, InviteRole, MakaServer, MakaServerClient, MakaServerOptions,
        Notification,
    },
};
use serde_json::{Value, json};
use std::{convert::Infallible, process::Stdio, time::Duration};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::JoinSet,
    time::{sleep, timeout},
};

#[tokio::test]
async fn directory_enrolls_two_real_hosts_revokes_live_peers_and_survives_restart() {
    timeout(Duration::from_secs(120), async {
        let a = Sandbox::new().await.unwrap();
        let b = Sandbox::new().await.unwrap();
        let executable = crate::maka_executable();
        let command = || command_for(&executable, &a.home, &a.workspace);
        let server_command = |relay: &str, api: &str| {
            let mut command = command();
            command.args([
                "server", "up", "--https", relay, "--api-https", api, "--quic", "127.0.0.1:0",
                "--self-signed", "--tls-san", "127.0.0.1", "--relay-auth-token", "fixture-relay",
                "--state-dir",
            ]).arg(a.directory.path().join("server"));
            command
        };
        let (server, ready) = spawn_ready(server_command("127.0.0.1:0", "127.0.0.1:0"), Stdio::inherit()).await;
        let origin = ready["serverUrl"].as_str().unwrap();
        let pin = ready["certSha256"].as_str().unwrap();
        let admin = ready["adminToken"].as_str().unwrap();
        let client = MakaServerClient::new(origin, TlsTrust::LeafSha256(hex::decode(pin).unwrap().try_into().unwrap())).unwrap();
        let health = client.health().await.unwrap();
        assert_eq!(health.directory_revision, 0);
        assert_eq!(health.relay_urls[0].quic_port, Some(ready["quicAddr"].as_str().unwrap().parse::<std::net::SocketAddr>().unwrap().port()));

        let mut invite = command();
        invite.args(["server", "invite", "--server", origin, "--admin-token", admin,
            "--cert-sha256", pin, "--role", "host", "--max-uses", "2"]);
        let invite: Invite = serde_json::from_value(output(invite).await).unwrap();
        assert_eq!(invite.server_url, origin);
        assert_eq!(invite.cert_sha256.as_deref(), Some(pin));

        let mut join_a = command();
        join_a.args(["host", "join", origin, "--token", &invite.token,
            "--cert-sha256", pin, "--name", "Alpha", "--root"]).arg(&a.root);
        let mut join_b = command_for(&executable, &b.home, &b.workspace);
        join_b.args(["host", "join", origin, "--token", &invite.token,
            "--cert-sha256", pin, "--name", "Beta", "--root"]).arg(&b.root);
        let (joined_a, joined_b) = tokio::join!(output(join_a), output(join_b));

        let mut first = Host::spawn_with(&executable, &a.root, &a.home, &a.workspace).unwrap();
        let mut second = Host::spawn_with(&executable, &b.root, &b.home, &b.workspace).unwrap();
        let (local_a, local_b) = tokio::join!(first.ready(), second.ready());
        let (mut local_a, _) = local_a.unwrap();
        let (mut local_b, _) = local_b.unwrap();

        loop {
            let directory = client.directory(admin).await.unwrap();
            if directory.hosts.iter().all(|host| host.online) {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        let device_invite = client.invite(admin, &invite_request(InviteRole::Device)).await.unwrap();
        let identity = DeviceIdentity::generate().unwrap();
        let unused_identity = DeviceIdentity::generate().unwrap();
        let joined = client.join_device(&device_invite.token, &identity, "Traveler".into()).await.unwrap();
        assert!(rejection(client.join_device(&device_invite.token, &unused_identity, "Other".into()).await).contains("401"));
        let directory = joined.directory;
        let mut names: Vec<_> = directory.hosts.iter().map(|host| host.display_name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, ["Alpha", "Beta"]);
        assert!(directory.hosts.iter().all(|host| host.online && host.capabilities == ["native-peer"]));
        for join in [joined_a, joined_b] {
            assert!(directory.hosts.iter().any(|host| Some(host.root_id.as_str()) == join["rootId"].as_str()
                && Some(host.peer_id.as_str()) == join["peerId"].as_str()));
        }
        let relays = directory.hosts.iter().map(|host| &host.relay_urls[0]);
        assert!(relays.clone().all(|route| route.url == health.relay_urls[0].url));
        let relay = Relay::new(&directory.hosts[0].relay_urls[0], None, directory.relay_auth_token).unwrap();
        let peers = PeerEndpoint::bind(&identity, &[relay], true).await.unwrap();
        let peer_a = directory.hosts[0].peer_id.as_str();
        let peer_b = directory.hosts[1].peer_id.as_str();
        let (connection_a, connection_b) = tokio::join!(connect(&peers, peer_a), connect(&peers, peer_b));

        let peer_id = identity.public_key().to_string();
        let denied = client.revoke(&joined.device_token, peer_id.clone().try_into().unwrap()).await;
        assert!(rejection(denied).contains("403"));
        let mut revoke = command();
        revoke.args(["server", "devices", "revoke", "--server", origin, "--token", admin,
            "--cert-sha256", pin, "--peer-id", &peer_id]);
        let revoked = output(revoke).await;
        assert_eq!(revoked["revoked"], true);
        let revision = revoked["directoryRevision"].as_u64().unwrap();
        assert!(revision > directory.directory_revision);
        for connection in [&connection_a, &connection_b] {
            timeout(Duration::from_secs(20), connection.closed()).await.unwrap();
            assert!(connection.access_revoked());
        }
        for peer in [peer_a, peer_b] {
            match peers.connect(&parse_peer_id(peer).unwrap()).await {
                Ok(connection) => {
                    assert!(connection.connect_client().await.is_err());
                    connection.closed().await;
                    assert!(connection.access_revoked());
                }
                Err(error) => assert!(error.is::<PeerAccessRevoked>(), "{error}"),
            }
        }
        assert!(rejection(client.directory(&joined.device_token).await).contains("401"));
        peers.close().await;

        stop(server).await;
        assert!(client.health().await.is_err());
        timeout(Duration::from_secs(3), read_logs(&mut local_a)).await.unwrap();
        timeout(Duration::from_secs(3), read_logs(&mut local_b)).await.unwrap();
        second.quit(&mut local_b).await.unwrap();
        let mut second = Host::spawn_with(&executable, &b.root, &b.home, &b.workspace).unwrap();
        let (mut local_b, _) = second.ready().await.unwrap();
        read_logs(&mut local_b).await;

        let (server, restarted) = spawn_ready(server_command(
            ready["relayHttpsAddr"].as_str().unwrap(), ready["apiHttpsAddr"].as_str().unwrap(),
        ), Stdio::inherit()).await;
        assert!(restarted.get("adminToken").is_none());
        assert_eq!(restarted["certSha256"], ready["certSha256"]);
        let mut hosts = command();
        hosts.args(["server", "hosts", "--server", origin, "--token", admin, "--cert-sha256", pin]);
        let restored = output(hosts).await;
        for expected in directory.hosts {
            assert!(restored["hosts"].as_array().unwrap().iter().any(|host|
                host["rootId"] == expected.root_id.as_str() && host["peerId"] == expected.peer_id.as_str()
                    && host["relayUrls"][0]["url"] == expected.relay_urls[0].url));
        }
        let mut devices = command();
        devices.args(["server", "devices", "list", "--server", origin, "--token", admin, "--cert-sha256", pin]);
        assert_eq!(output(devices).await, json!({"authorizedDevices": [], "revokedPeers": [peer_id], "directoryRevision": revision}));
        first.quit(&mut local_a).await.unwrap();
        second.quit(&mut local_b).await.unwrap();
        stop(server).await;
    }).await.expect("Maka Server end-to-end test timed out");
}

async fn connect(peers: &PeerEndpoint, peer_id: &str) -> PeerConnection {
    let key = parse_peer_id(peer_id).unwrap();
    timeout(Duration::from_secs(25), async {
        loop {
            match peers.connect(&key).await {
                Ok(connection) => match connection.connect_client().await {
                    Ok(mut client) => {
                        assert!(!connection.path_summary().unwrap().direct);
                        read_logs(&mut client).await;
                        client.close().await.unwrap();
                        return connection;
                    }
                    Err(error) => {
                        connection.closed().await;
                        assert!(connection.access_revoked(), "{error}");
                    }
                },
                Err(error) => assert!(error.is::<PeerAccessRevoked>(), "{error}"),
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("Host did not authorize the enrolled device through Relay")
}

fn invite_request(role: InviteRole) -> InviteRequest {
    InviteRequest {
        role,
        label: None,
        ttl_secs: 60,
        max_uses: 1,
        control: false,
    }
}

fn rejection<T>(result: maka_remote_transport::Result<T>) -> String {
    match result {
        Ok(_) => panic!("expected the server to reject the request"),
        Err(error) => error.to_string(),
    }
}

#[tokio::test]
async fn webhook_delivery_does_not_wait_on_a_stalled_or_unavailable_destination() {
    timeout(Duration::from_secs(20), async {
        let temp = tempfile::tempdir().unwrap();
        let mock = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let webhook = format!("http://{}/notify", mock.local_addr().unwrap())
            .parse()
            .unwrap();
        let (sent, received) = oneshot::channel();
        let (acknowledge, acknowledged) = oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let (stream, _) = mock.accept().await.unwrap();
            let exchange = std::sync::Mutex::new(Some((sent, acknowledged)));
            let service = service_fn(|request: Request<Incoming>| {
                let (sent, acknowledged) =
                    exchange.lock().unwrap().take().expect("one notification");
                async move {
                    assert_eq!(request.method(), "POST");
                    assert_eq!(request.uri().path(), "/notify");
                    let body = request.into_body().collect().await.unwrap().to_bytes();
                    sent.send(serde_json::from_slice::<Value>(&body).unwrap())
                        .unwrap();
                    acknowledged.await.unwrap();
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(204)
                            .header("connection", "close")
                            .body(Empty::<Bytes>::new())
                            .unwrap(),
                    )
                }
            });
            http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
                .unwrap();
        });
        let (server, ready) = MakaServer::bind(MakaServerOptions {
            state_dir: temp.path().to_owned(),
            relay_http: Some("127.0.0.1:0".parse().unwrap()),
            relay_https: None,
            quic: None,
            api_http: Some("127.0.0.1:0".parse().unwrap()),
            api_https: None,
            advertise_host: None,
            credentials: None,
            publish_pin: false,
            relay_auth_token: None,
            admin_token: None,
            notify_webhook: Some(webhook),
        })
        .await
        .unwrap();
        let client = MakaServerClient::new(&ready.server_url, TlsTrust::System).unwrap();
        let token = ready.admin_token.unwrap();
        let invite = client
            .invite(&token, &invite_request(InviteRole::Host))
            .await
            .unwrap();
        let enrolled = client
            .join_host(
                &invite.token,
                &DeviceIdentity::generate().unwrap(),
                "12".repeat(32).try_into().unwrap(),
                "Publisher".into(),
            )
            .await
            .unwrap();
        let notification = Notification {
            title: "Build finished".into(),
            message: "Preview ready".into(),
        };
        assert!(rejection(client.notify(&token, &notification).await).contains("401"));
        timeout(
            Duration::from_secs(1),
            client.notify(&enrolled.host_token, &notification),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            received.await.unwrap(),
            json!({"title": "Build finished", "message": "Preview ready"})
        );
        acknowledge.send(()).unwrap();
        tasks.join_next().await.unwrap().unwrap();
        timeout(
            Duration::from_secs(1),
            client.notify(&enrolled.host_token, &notification),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(client.health().await.unwrap().ok);
        server.shutdown().await.unwrap();
    })
    .await
    .expect("webhook test timed out");
}

#[tokio::test]
async fn server_up_can_enroll_and_serve_a_colocated_host() {
    use maka_host_runtime::application::host::Client;
    use tokio::io::{AsyncBufReadExt, BufReader};

    timeout(Duration::from_secs(60), async {
        let sandbox = Sandbox::new().await.unwrap();
        let mut child = command_for(&crate::maka_executable(), &sandbox.home, &sandbox.workspace)
            .args([
                "server",
                "up",
                "--http",
                "127.0.0.1:0",
                "--with-host",
                "--root",
            ])
            .arg(&sandbox.root)
            .arg("--state-dir")
            .arg(sandbox.directory.path().join("server"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        let host: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_ne!(ready["apiHttpAddr"], ready["relayHttpAddr"]);
        let origin = ready["serverUrl"].as_str().unwrap();
        let admin = ready["adminToken"].as_str().unwrap();
        let api = MakaServerClient::new(origin, TlsTrust::System).unwrap();
        let directory = api.directory(admin).await.unwrap();
        assert_eq!(directory.hosts.len(), 1);
        assert_eq!(
            Some(directory.hosts[0].root_id.as_str()),
            host["rootId"].as_str()
        );
        assert_eq!(
            Some(directory.hosts[0].peer_id.as_str()),
            host["peerId"].as_str()
        );
        let epoch = serde_json::from_value(host["hostEpoch"].clone()).unwrap();
        let socket = std::path::Path::new(host["socketPath"].as_str().unwrap());
        let mut client = Client::connect(socket, Some(epoch)).await.unwrap();
        read_logs(&mut client).await;
        client.close().await.unwrap();
        stop(child).await;
    })
    .await
    .expect("co-located Host test timed out");
}
