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

use super::{EnvDirs, build_command};
use maka_remote_transport::{
    TlsTrust,
    maka_server::{
        HeartbeatRequest, InviteRequest, InviteRole, MakaServer, MakaServerClient,
        MakaServerOptions,
    },
    server::RelayTls,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

const ADMIN: &str = "maka-directory-compat-fixture";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Fixture {
    root_id: String,
    peer_id: String,
    pin: String,
    revision: u64,
}

async fn start(path: &Path, admin_token: Option<String>) -> (MakaServer, MakaServerClient, String) {
    let address = "127.0.0.1:0".parse().unwrap();
    let credentials = RelayTls::persistent_self_signed(path.to_owned(), vec!["127.0.0.1".into()])
        .await
        .unwrap();
    let pin = credentials.cert_sha256();
    let (server, ready) = MakaServer::bind(MakaServerOptions {
        state_dir: path.to_owned(),
        relay_http: None,
        relay_https: Some(address),
        quic: None,
        api_http: None,
        api_https: Some(address),
        advertise_host: None,
        credentials: Some(credentials),
        publish_pin: true,
        relay_auth_token: None,
        admin_token,
        notify_webhook: None,
    })
    .await
    .unwrap();
    assert!(
        ready.admin_token.is_none(),
        "expected persisted administrator"
    );
    let client = MakaServerClient::new(&ready.server_url, TlsTrust::LeafSha256(pin)).unwrap();
    (server, client, hex::encode(pin))
}

pub(super) async fn produce(bin: &Path, capsule_dir: &Path, dirs: &EnvDirs) -> Fixture {
    let (server, client, pin) = start(&capsule_dir.join("maka-server"), Some(ADMIN.into())).await;
    let invite = client
        .invite(
            ADMIN,
            &InviteRequest {
                role: InviteRole::Host,
                label: None,
                ttl_secs: 60,
                max_uses: 1,
                control: false,
            },
        )
        .await
        .unwrap();
    let joined = build_command(bin, dirs)
        .args([
            "host",
            "join",
            client.server_url(),
            "--token",
            &invite.token,
            "--cert-sha256",
            &pin,
            "--name",
            "Compat Host",
            "--root",
        ])
        .arg(&dirs.root)
        .output()
        .await
        .unwrap();
    assert!(
        joined.status.success(),
        "Host join: {}",
        String::from_utf8_lossy(&joined.stderr)
    );
    let joined: Value = serde_json::from_slice(&joined.stdout).unwrap();
    let revision = client.directory(ADMIN).await.unwrap().directory_revision;
    server.shutdown().await.unwrap();
    Fixture {
        root_id: joined["rootId"].as_str().unwrap().into(),
        peer_id: joined["peerId"].as_str().unwrap().into(),
        pin,
        revision,
    }
}

pub(super) async fn verify(capsule_dir: &Path, dirs: &EnvDirs, fixture: &Fixture) {
    let (server, client, pin) = start(&capsule_dir.join("maka-server"), None).await;
    assert_eq!(pin, fixture.pin);
    let directory = client.directory(ADMIN).await.unwrap();
    assert_eq!(directory.directory_revision, fixture.revision);
    let [host] = &directory.hosts[..] else {
        panic!("expected one saved Host")
    };
    assert_eq!(host.root_id.as_str(), fixture.root_id);
    assert_eq!(host.peer_id.as_str(), fixture.peer_id);
    assert_eq!(host.display_name, "Compat Host");

    let membership = std::fs::read(dirs.root.join("maka-server.json")).unwrap();
    let membership: Value = serde_json::from_slice(&membership).unwrap();
    assert_eq!(membership["rootId"], fixture.root_id);
    assert_eq!(membership["peerId"], fixture.peer_id);
    assert_eq!(
        membership["relayUrls"],
        serde_json::to_value(&host.relay_urls).unwrap()
    );
    let heartbeat = client
        .heartbeat(
            membership["hostToken"].as_str().unwrap(),
            &HeartbeatRequest {
                capabilities: vec!["compat".into()],
                relay_urls: host.relay_urls.clone(),
                since_revision: Some(fixture.revision),
            },
        )
        .await
        .unwrap();
    assert_eq!(heartbeat.directory_revision, fixture.revision + 1);
    let directory = client.directory(ADMIN).await.unwrap();
    assert_eq!(directory.hosts[0].capabilities, ["compat"]);
    assert!(directory.hosts[0].online);
    server.shutdown().await.unwrap();
}
