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

use super::*;
use futures_util::future::BoxFuture;
use maka_remote_client::{
    FleetRouter, OperationState, PendingOperationJournal, PreparedRootMutation, RemoteClientError,
    RootId, RootTransport, ServerDeviceRole, ServerDirectorySnapshot,
};
use std::io;
use tokio::{sync::oneshot, task::JoinSet};

async fn paired_client(
    host: &Arc<Host>,
    route: &RelayEndpoint,
    identity: &DeviceIdentity,
    saved: &SavedHosts,
    cancel: &CancellationToken,
    servers: &mut JoinSet<()>,
) -> (maka_remote_client::HostProfile, RemoteHostConnection) {
    let relay = Relay::new(route, None, Some(TOKEN.into())).unwrap();
    let transport = HostPeerTransport::bind(host, &[relay], true).await.unwrap();
    transport.wait_for_relay().await.unwrap();
    let (sender, ingress) = HostPeerTransport::ingress();
    servers.spawn({
        let cancel = cancel.clone();
        async move { transport.serve(sender, cancel, |_, _| {}).await.unwrap() }
    });
    servers.spawn({
        let host = Arc::clone(host);
        let cancel = cancel.clone();
        async move { host.serve_peer_streams(ingress, cancel).await.unwrap() }
    });
    let invite = host
        .prepare_peer_pairing(PeerPairingOptions {
            host_name: "Fleet fixture".into(),
            label: None,
            ttl_secs: None,
        })
        .await
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let pending = PendingPairing::begin(identity, &invite.uri, now, relay_auth(route), saved)
        .await
        .unwrap();
    let sas = pending.sas().to_owned();
    pending.confirm(&sas, None).await.unwrap()
}

fn relay_auth(route: &RelayEndpoint) -> Option<RelayAuthorization<'_>> {
    Some(RelayAuthorization {
        relay_url: &route.url,
        bearer: TOKEN,
    })
}

enum Interrupt {
    Disconnect,
    Suspend(oneshot::Sender<()>),
}

struct InterruptedTransport {
    connection: Arc<RemoteHostConnection>,
    journal: PendingOperationJournal,
    interrupt: std::sync::Mutex<Option<Interrupt>>,
}

impl RootTransport for InterruptedTransport {
    fn root_id(&self) -> &str {
        self.connection.root_id()
    }

    fn call<'a>(
        &'a self,
        endpoint: &'a str,
        method: &'a str,
        params: Value,
    ) -> BoxFuture<'a, Result<Value, RemoteClientError>> {
        self.connection.call(endpoint, method, params)
    }

    fn prepare_mutation<'a>(
        &'a self,
        op_id: Uuid,
        endpoint: &'a str,
        method: &'a str,
        params: Value,
    ) -> BoxFuture<'a, Result<Box<dyn PreparedRootMutation>, RemoteClientError>> {
        Box::pin(async move {
            let pending = self.journal.get(op_id).await.unwrap().unwrap();
            assert_eq!(pending.state, OperationState::Pending);
            assert_eq!(pending.payload_json, params.to_string());
            let prepared = self
                .connection
                .prepare_mutation(op_id, endpoint, method, params)
                .await?;
            let interrupt = self.interrupt.lock().unwrap().take().unwrap();
            Ok(Box::new(InterruptedConfirmation {
                prepared,
                interrupt,
            }) as Box<dyn PreparedRootMutation>)
        })
    }
}

struct InterruptedConfirmation {
    prepared: Box<dyn PreparedRootMutation>,
    interrupt: Interrupt,
}

impl PreparedRootMutation for InterruptedConfirmation {
    fn reference(&self) -> &Value {
        self.prepared.reference()
    }

    fn confirm(self: Box<Self>) -> BoxFuture<'static, Result<Value, RemoteClientError>> {
        Box::pin(async move {
            self.prepared.confirm().await?;
            match self.interrupt {
                Interrupt::Disconnect => {
                    Err(io::Error::from(io::ErrorKind::ConnectionReset).into())
                }
                Interrupt::Suspend(sent) => {
                    sent.send(()).unwrap();
                    std::future::pending().await
                }
            }
        })
    }
}

#[tokio::test]
async fn explicit_fleet_routes_and_reopens_unacknowledged_operations() {
    let mut stage = "opening Hosts";
    timeout(DEADLINE, async {
        let (relay, route) = https_relay().await;
        let (dir_a, host_a) = logs_host().await;
        let (_dir_b, host_b) = logs_host().await;
        let client_dir = tempfile::tempdir().unwrap();
        let journal_path = client_dir.path().join("operations.sqlite");
        let identity = DeviceIdentity::load_or_create(&client_dir.path().join("device.ed25519")).unwrap();
        // Separate QUIC endpoints need distinct active peer IDs on one relay.
        let second_identity =
            DeviceIdentity::load_or_create(&client_dir.path().join("second-device.ed25519")).unwrap();
        let saved = SavedHosts::load(client_dir.path().join("hosts.json")).unwrap();
        let cancel = CancellationToken::new();
        let _cancel = cancel.clone().drop_guard();
        let mut servers = JoinSet::new();
        stage = "pairing first Host";
        let (profile_a, remote_a) = paired_client(&host_a, &route, &identity, &saved, &cancel, &mut servers).await;
        stage = "pairing second Host";
        let (_, remote_b) = paired_client(&host_b, &route, &second_identity, &saved, &cancel, &mut servers).await;
        let a: RootId = host_a.root_id().parse().unwrap();
        let b: RootId = host_b.root_id().parse().unwrap();
        let unknown: RootId = "unregistered-root".parse().unwrap();
        let journal = PendingOperationJournal::open(&journal_path).await.unwrap();
        let fleet = FleetRouter::new(journal.clone());
        let remote_a = Arc::new(remote_a);
        assert!(matches!(
            fleet.register(b.clone(), remote_a.clone()),
            Err(RemoteClientError::RootIdMismatch { .. })
        ));
        fleet.register(a.clone(), remote_a.clone()).unwrap();
        fleet.register(b.clone(), Arc::new(remote_b)).unwrap();
        stage = "calling both Roots";
        let (first, second, missing) = tokio::join!(
            fleet.call(&a, "probe", "inspect", json!({})),
            fleet.call(&b, "probe", "inspect", json!({})),
            fleet.call(&unknown, "probe", "inspect", json!({})),
        );
        assert_eq!(first.unwrap(), json!({"root": a, "commits": 0}));
        assert_eq!(second.unwrap(), json!({"root": b, "commits": 0}));
        assert!(matches!(missing, Err(RemoteClientError::UnknownRoot(root)) if root == unknown));
        assert!(matches!(
            fleet.call_idempotent(&unknown, Uuid::new_v4(), "session", "probe", "record", json!({})).await,
            Err(RemoteClientError::UnknownRoot(root)) if root == unknown
        ));

        stage = "interrupting mutation delivery";
        let pending_id = Uuid::new_v4();
        let uncertain_id = Uuid::new_v4();
        let (sent, mut acknowledged) = oneshot::channel();
        for (id, interrupt, payload) in [
            (uncertain_id, Interrupt::Disconnect, json!({"message": "lost response"})),
            (pending_id, Interrupt::Suspend(sent), json!({"message": "killed before saving"})),
        ] {
            fleet.register(a.clone(), Arc::new(InterruptedTransport {
                connection: remote_a.clone(),
                journal: PendingOperationJournal::open(&journal_path).await.unwrap(),
                interrupt: std::sync::Mutex::new(Some(interrupt)),
            })).unwrap();
            let call = fleet.call_idempotent(&a, id, "session", "probe", "record", payload);
            if id == uncertain_id {
                assert!(matches!(call.await, Err(RemoteClientError::Io(error)) if error.kind() == io::ErrorKind::ConnectionReset));
            } else {
                tokio::select! {
                    result = call => panic!("received a result before simulating app termination: {result:?}"),
                    result = &mut acknowledged => result.unwrap(),
                }
            }
        }
        assert!(matches!(
            fleet.call_idempotent(&b, uncertain_id, "session", "probe", "record", json!({"message": "lost response"})).await,
            Err(RemoteClientError::OperationConflict(id)) if id == uncertain_id
        ));
        drop(fleet);
        drop(journal);
        stage = "closing the original client";
        Arc::into_inner(remote_a).unwrap().close().await.unwrap();

        let journal = PendingOperationJournal::open(&journal_path).await.unwrap();
        let pending = journal.unresolved(&a).await.unwrap();
        assert_eq!(pending.len(), 2);
        assert!(pending.iter().any(|op| op.op_id == pending_id && op.state == OperationState::Pending));
        assert!(pending.iter().any(|op| op.op_id == uncertain_id && op.state == OperationState::Uncertain));
        assert!(journal.unresolved(&b).await.unwrap().is_empty());
        let fleet = FleetRouter::new(journal.clone());
        stage = "reconnecting the original Root";
        let connection = profile_a.reconnect(&identity, relay_auth(&route)).await.unwrap();
        fleet.register(a.clone(), Arc::new(connection)).unwrap();
        stage = "reconciling mutations";
        let (first, second) = tokio::join!(
            fleet.reconcile(&a, uncertain_id, "receipts"),
            fleet.reconcile(&a, pending_id, "receipts"),
        );
        assert_eq!(first.unwrap(), json!({"recorded": {"message": "lost response"}, "count": 1}));
        assert_eq!(second.unwrap(), json!({"recorded": {"message": "killed before saving"}, "count": 2}));
        assert_eq!(
            fleet.call_idempotent(&a, uncertain_id, "session", "probe", "record", json!({"message": "lost response"})).await.unwrap(),
            json!({"recorded": {"message": "lost response"}, "count": 1})
        );
        assert!(matches!(
            fleet.call_idempotent(&a, uncertain_id, "session", "probe", "record", json!({"message": "different"})).await,
            Err(RemoteClientError::OperationConflict(id)) if id == uncertain_id
        ));
        assert_eq!(fleet.call(&a, "probe", "inspect", json!({})).await.unwrap(), json!({"root": a, "commits": 2}));

        let failed = Uuid::new_v4();
        for _ in 0..2 {
            assert!(matches!(
                fleet.call_idempotent(&a, failed, "session", "probe", "record", json!({"reject": true})).await,
                Err(RemoteClientError::HostRejected(diagnostic)) if diagnostic.contains("fixture rejected mutation")
            ));
        }
        assert_eq!(journal.get(failed).await.unwrap().unwrap().state, OperationState::Failed);
        assert!(journal.unresolved(&a).await.unwrap().is_empty());
        drop(fleet.unregister(&a));
        assert!(matches!(fleet.get(&a), Err(RemoteClientError::UnknownRoot(root)) if root == a));

        stage = "shutting down both Hosts";
        cancel.cancel();
        while let Some(result) = servers.join_next().await {
            result.unwrap();
        }
        host_a.shutdown().await.unwrap();
        host_b.shutdown().await.unwrap();
        relay.shutdown().await.unwrap();
        drop(dir_a);
    })
    .await
    .unwrap_or_else(|error| panic!("Fleet behavior test timed out while {stage}: {error}"));
}

#[test]
fn directory_roundtrips_the_server_wire_shape() {
    let dir = tempfile::tempdir().unwrap();
    let peer = DeviceIdentity::load_or_create(&dir.path().join("device.ed25519"))
        .unwrap()
        .public_key()
        .to_string();
    let json = json!({
        "directoryRevision": 7,
        "hosts": [{
            "rootId": "a".repeat(64), "peerId": peer, "displayName": "Fleet Host",
            "relayUrls": [{"url": "https://relay.example/", "quicPort": 8443, "certSha256": null}],
            "capabilities": ["agent"], "lastHeartbeatAtMs": null, "joinedAtMs": 123,
            "revision": 2, "online": false,
        }],
        "authorizedDevices": [{
            "peerId": peer, "displayName": "Operator", "role": "control", "joinedAtMs": 456, "revision": 5,
        }],
        "revokedPeers": [peer],
        "relayAuthToken": "fixture-token",
    });
    let directory: ServerDirectorySnapshot = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(directory.hosts[0].relay_urls[0].quic_port, Some(8443));
    assert_eq!(
        directory.authorized_devices[0].role,
        ServerDeviceRole::Control
    );
    assert_eq!(directory.revoked_peers[0].as_str(), peer);
    assert_eq!(serde_json::to_value(directory).unwrap(), json);
}
