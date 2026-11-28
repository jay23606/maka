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

mod operation;

use maka_remote_client::{
    DeviceIdentity, FleetRouter, HostProfile, PairingNameError, PendingOperationJournal,
    PendingPairing, RelayAuthorization, RemoteCallHandle, RemoteClientError, RemoteHostConnection,
    RootId, SavedHosts, TlsTrust, validate_pairing_name,
};
use nsh_engine::{HostCall, HostChannel, HostSender};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc, Mutex as SyncMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime::Handle,
    sync::{Mutex, oneshot},
    task::AbortHandle,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use operation::Operations;

const PAIR_SCHEME: &str = "maka://pair/v1?payload=";

pub const ALLOWED_HOST_CALLS: &[&str] = &[
    "ios.bootstrap",
    "ios.beginPairing",
    "ios.confirmPairing",
    "ios.cancelPairing",
    "ios.connectWebSocket",
    "ios.connectHost",
    "ios.disconnectHost",
    "ios.removeHost",
    "ios.networkChange",
    "ios.renameHost",
    "ios.hostQuery",
    "ios.hostMutate",
    "ios.ackMutationProgress",
    "ios.subscribe",
    "ios.unsubscribe",
];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Begin {
    uri: String,
    relay_url: Option<String>,
    relay_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Confirm {
    pairing_id: u64,
    sas: String,
    device_label: Option<String>,
    host_name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Direct {
    endpoint: String,
    bearer: String,
    client_instance: Option<String>,
    root_id: RootId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Root {
    root_id: RootId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RenameHost {
    root_id: RootId,
    host_name: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
enum NameField {
    HostName,
    DeviceLabel,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum NameEditOutcome {
    Saved {
        snapshot: Value,
    },
    InvalidName {
        field: NameField,
        reason: PairingNameError,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ConnectHost {
    root_id: RootId,
    #[serde(default)]
    automatic: bool,
    relay_url: Option<String>,
    relay_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rpc {
    root_id: RootId,
    anchor_session: Option<String>,
    generation: Option<u64>,
    endpoint: String,
    method: String,
    input: Value,
    subscription_id: Option<String>,
    progress_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SubscriptionHandle {
    root_id: RootId,
    subscription_id: String,
    generation: u64,
}

struct Attempt {
    id: u64,
    cancel: CancellationToken,
}

enum Admission {
    Connecting(Attempt),
    Error { reason: String, can_retry: bool },
}

struct Redeeming {
    root: String,
    pause_on_save: bool,
}

struct RelayCredential {
    url: String,
    token: String,
}

impl RelayCredential {
    fn authorization(&self) -> RelayAuthorization<'_> {
        RelayAuthorization {
            relay_url: &self.url,
            bearer: &self.token,
        }
    }
}

struct Pending {
    id: u64,
    pairing: PendingPairing,
    credential: Option<Arc<RelayCredential>>,
}

struct ActiveHost {
    id: u64,
    info: Value,
    retired: CancellationToken,
    subscriptions: BTreeMap<String, (u64, AbortHandle)>,
}

impl Drop for ActiveHost {
    fn drop(&mut self) {
        self.retired.cancel();
        for (_, task) in self.subscriptions.values() {
            task.abort();
        }
    }
}

#[derive(Default)]
struct State {
    generation: u64,
    pairing: Option<Attempt>,
    pending: Option<Pending>,
    redeeming: BTreeMap<u64, Redeeming>,
    connections: BTreeMap<String, ActiveHost>,
    admissions: BTreeMap<String, Admission>,
    profiles: BTreeMap<String, HostProfile>,
    credentials: BTreeMap<String, Arc<RelayCredential>>,
}

impl State {
    fn next_generation(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    fn cancel_pairing(&mut self) {
        if let Some(pairing) = self.pairing.take() {
            pairing.cancel.cancel();
        }
        self.pending = None;
    }

    fn start_admission(&mut self, root: &str, cancel: CancellationToken) -> u64 {
        self.clear_admission(root);
        let id = self.next_generation();
        self.admissions
            .insert(root.into(), Admission::Connecting(Attempt { id, cancel }));
        id
    }

    fn clear_admission(&mut self, root: &str) {
        if let Some(Admission::Connecting(attempt)) = self.admissions.remove(root) {
            attempt.cancel.cancel();
        }
    }

    fn admitting(&self, root: &str, id: u64) -> bool {
        matches!(self.admissions.get(root), Some(Admission::Connecting(attempt)) if attempt.id == id)
    }

    fn current(&self, root: &str, id: u64) -> Option<&ActiveHost> {
        self.connections.get(root).filter(|active| active.id == id)
    }

    fn knows_root(&self, root: &str) -> bool {
        self.profiles.contains_key(root)
            || self.connections.contains_key(root)
            || self.admissions.contains_key(root)
            || self.redeeming.values().any(|redeem| redeem.root == root)
            || self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.pairing.root_id() == root)
    }
}

pub struct HostBridge {
    bridge: Arc<Bridge>,
}

struct Bridge {
    state: Mutex<State>,
    fleet: FleetRouter,
    operations: Operations,
    identity: DeviceIdentity,
    peer_id: Arc<str>,
    saved: Arc<SyncMutex<SavedHosts>>,
    profile_path: PathBuf,
    profile_edits: Mutex<()>,
    pending_uri: SyncMutex<Option<String>>,
    channel: HostChannel,
    snapshot_revision: AtomicU64,
    shutdown: CancellationToken,
    tasks: TaskTracker,
    runtime: Handle,
}

impl HostBridge {
    pub async fn attach(
        channel: HostChannel,
        support_dir: PathBuf,
        runtime: Handle,
    ) -> Result<Self, String> {
        Self::attach_with_progress_stall_timeout(
            channel,
            support_dir,
            runtime,
            operation::PROGRESS_ACK_STALL_TIMEOUT,
        )
        .await
    }

    async fn attach_with_progress_stall_timeout(
        channel: HostChannel,
        support_dir: PathBuf,
        runtime: Handle,
        progress_ack_stall_timeout: Duration,
    ) -> Result<Self, String> {
        let profile_path = support_dir.join("hosts.json");
        let (identity, saved) = tokio::task::spawn_blocking({
            let support_dir = support_dir.clone();
            let profile_path = profile_path.clone();
            move || {
                std::fs::create_dir_all(&support_dir).map_err(error)?;
                let identity = crate::identity::load(&support_dir)?;
                let saved = SavedHosts::load(&profile_path).map_err(error)?;
                Ok::<_, String>((identity, saved))
            }
        })
        .await
        .map_err(error)??;
        let journal = PendingOperationJournal::open(support_dir.join("pending-operations.sqlite3"))
            .await
            .map_err(error)?;
        let profiles = saved
            .hosts()
            .map(|host| (host.root_id().to_owned(), host.clone()))
            .collect();
        let bridge = Arc::new(Bridge {
            state: Mutex::new(State {
                profiles,
                ..State::default()
            }),
            fleet: FleetRouter::new(journal.clone()),
            operations: Operations::new(journal, progress_ack_stall_timeout),
            peer_id: identity.public_key().to_string().into(),
            identity,
            saved: Arc::new(SyncMutex::new(saved)),
            profile_path,
            profile_edits: Default::default(),
            pending_uri: Default::default(),
            runtime,
            channel: channel.clone(),
            snapshot_revision: AtomicU64::new(0),
            shutdown: CancellationToken::new(),
            tasks: TaskTracker::new(),
        });
        for &name in ALLOWED_HOST_CALLS {
            let bridge = bridge.clone();
            channel.handle(name, move |call| {
                bridge
                    .tasks
                    .spawn_on(bridge.clone().handle(name, call), &bridge.runtime);
            });
        }
        Ok(Self { bridge })
    }

    pub async fn close(self) -> Result<(), String> {
        self.stop();
        self.bridge.tasks.wait().await;
        self.bridge.operations.close().await
    }

    fn stop(&self) {
        if !self.bridge.shutdown.is_cancelled() {
            for name in ALLOWED_HOST_CALLS {
                self.bridge.channel.remove_handler(name);
            }
            self.bridge.shutdown.cancel();
            self.bridge.tasks.close();
        }
    }

    pub fn queue_pairing_uri(&self, uri: String) {
        if uri.starts_with(PAIR_SCHEME) {
            *self.bridge.pending_uri.lock().expect("pairing URI lock") = Some(uri);
        }
    }
}

impl Drop for HostBridge {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Bridge {
    async fn handle(self: Arc<Self>, name: &str, mut call: HostCall) {
        let data = call.take_data();
        if name == "ios.hostMutate" {
            if self.shutdown.is_cancelled() {
                call.reply(Err("iOS Host bridge is closing".into()));
                return;
            }
            let caller = call.sender();
            // Retiring the bridge releases progress backpressure. A caller still
            // listening can receive the terminal result of its admitted write.
            let abandoned = async {
                self.shutdown.cancelled().await;
                caller.closed().await;
            };
            tokio::select! {
                biased;
                () = abandoned => {},
                result = self.mutate(data, Some(&call)) => call.reply(result),
            }
            return;
        }

        self.shutdown
            .run_until_cancelled(async {
                if name != "ios.subscribe" {
                    call.reply(self.dispatch(name, data).await);
                    return;
                }
                let caller = call.sender();
                let opened = tokio::select! {
                    biased;
                    _ = caller.closed() => return,
                    result = tokio::time::timeout(
                        Duration::from_secs(30),
                        self.open_subscription(data, caller.clone()),
                    ) => result.unwrap_or_else(|_| Err("Host subscription setup timed out".into())),
                };
                match opened {
                    Ok((root, id, generation, start)) => {
                        call.reply(Ok(json!({
                            "rootId": root, "subscriptionId": id, "generation": generation,
                        })));
                        let _ = start.send(());
                    }
                    Err(err) => call.reply(Err(err)),
                }
            })
            .await;
    }

    fn emit(&self, event: &str, data: Value) {
        self.channel
            .send(event, data)
            .expect("valid iOS Host event name");
    }

    fn snapshot(&self, state: &State) -> Value {
        let mut connections = BTreeMap::new();
        for (root, admission) in &state.admissions {
            let info = match admission {
                Admission::Connecting(_) => json!({"status": "connecting"}),
                Admission::Error { reason, can_retry } => json!({
                    "status": "error", "error": reason,
                    "autoReconnect": *can_retry
                        && !state.profiles.get(root).is_some_and(HostProfile::reconnect_paused),
                }),
            };
            connections.insert(root.clone(), info);
        }
        for (root, active) in &state.connections {
            let mut status = json!({"status": "connected", "connection": active.info});
            status["connection"]["hostName"] = json!(
                state
                    .profiles
                    .get(root)
                    .map_or("WebSocket", HostProfile::host_name)
            );
            connections.insert(root.clone(), status);
        }
        let mut hosts: Vec<_> = state
            .profiles
            .values()
            .map(|host| {
                let root = host.root_id();
                let status = connections.entry(root.to_owned()).or_insert_with(
                    || json!({"status": "offline", "autoReconnect": !host.reconnect_paused()}),
                );
                json!({
                    "rootId": root,
                    "hostName": host.host_name(),
                    "platform": host.platform(),
                    "peerId": host.host_peer_id(),
                    "endpoints": host.direct_endpoints(),
                    "relays": host.relays().iter().map(|relay| json!({
                        "url": relay.url, "quicPort": relay.quic_port,
                    })).collect::<Vec<_>>(),
                    "status": status["status"],
                })
            })
            .collect();
        hosts.extend(
            state
                .connections
                .keys()
                .filter(|root| !state.profiles.contains_key(*root))
                .map(|root| {
                    json!({
                        "rootId": root,
                        "hostName": connections[root]["connection"]["hostName"],
                        "peerId": "",
                        "endpoints": [],
                        "ephemeral": true,
                        "status": "connected",
                    })
                }),
        );
        json!({
            "revision": self.snapshot_revision.fetch_add(1, Ordering::Relaxed) + 1,
            "devicePeerId": self.peer_id,
            "hosts": hosts,
            "connections": connections,
        })
    }

    async fn dispatch(self: &Arc<Self>, name: &str, data: Value) -> Result<Value, String> {
        match name {
            "ios.bootstrap" => {
                let mut snapshot = self.snapshot(&*self.state.lock().await);
                if let Some(uri) = self.pending_uri.lock().expect("pairing URI lock").take() {
                    snapshot["pendingPairUri"] = Value::String(uri);
                }
                Ok(snapshot)
            }
            "ios.beginPairing" => self.begin(decode(data)?).await,
            "ios.confirmPairing" => self
                .confirm(decode(data)?)
                .await
                .map(|outcome| json!(outcome)),
            "ios.cancelPairing" => {
                let mut state = self.state.lock().await;
                if let Some(root) = decode::<Option<RootId>>(data["rootId"].clone())? {
                    if matches!(
                        state.admissions.get(root.as_str()),
                        Some(Admission::Connecting(_))
                    ) {
                        state.clear_admission(root.as_str());
                        self.emit("ios.hostState", self.snapshot(&state));
                    }
                } else if state.redeeming.is_empty() {
                    state.cancel_pairing();
                }
                Ok(Value::Null)
            }
            "ios.connectHost" => self.connect(decode(data)?).await,
            "ios.connectWebSocket" => self.direct(decode(data)?).await,
            "ios.disconnectHost" => {
                let Root { root_id } = decode(data)?;
                self.disconnect(&root_id).await
            }
            "ios.removeHost" => {
                let Root { root_id } = decode(data)?;
                self.remove(&root_id).await
            }
            "ios.networkChange" => {
                let calls = {
                    let _state = self.state.lock().await;
                    self.fleet
                        .roots()
                        .iter()
                        .map(|root| self.fleet.remote_calls(root))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(error)?
                };
                for calls in calls {
                    calls.network_change().await;
                }
                Ok(Value::Null)
            }
            "ios.renameHost" => self
                .rename(decode(data)?)
                .await
                .map(|outcome| json!(outcome)),
            "ios.hostQuery" => {
                let rpc = read_only_rpc(data)?;
                let (root, id, calls) = self.calls(&rpc).await?;
                let value = calls
                    .query(&rpc.endpoint, &rpc.method, rpc.input)
                    .await
                    .map_err(error)?;
                self.check_active(root.as_str(), id).await?;
                Ok(json!({"value": value}))
            }
            "ios.ackMutationProgress" => self.operations.acknowledge(data),
            "ios.unsubscribe" => {
                let SubscriptionHandle {
                    root_id,
                    subscription_id,
                    generation,
                } = decode(data)?;
                let mut state = self.state.lock().await;
                let task = state
                    .connections
                    .get_mut(root_id.as_str())
                    .and_then(|host| {
                        if host
                            .subscriptions
                            .get(&subscription_id)
                            .is_some_and(|(id, _)| *id == generation)
                        {
                            host.subscriptions.remove(&subscription_id)
                        } else {
                            None
                        }
                    });
                if let Some((_, task)) = &task {
                    task.abort();
                }
                Ok(json!({"cancelled": task.is_some()}))
            }
            _ => unreachable!("registered iOS Host call"),
        }
    }

    async fn new_pairing(&self) -> (u64, CancellationToken) {
        let mut state = self.state.lock().await;
        state.cancel_pairing();
        let id = state.next_generation();
        let cancel = CancellationToken::new();
        state.pairing = Some(Attempt {
            id,
            cancel: cancel.clone(),
        });
        (id, cancel)
    }

    async fn finish_pairing(&self, id: u64) {
        let mut state = self.state.lock().await;
        if state
            .pairing
            .as_ref()
            .is_some_and(|attempt| attempt.id == id)
        {
            state.cancel_pairing();
        }
    }

    async fn begin(&self, begin: Begin) -> Result<Value, String> {
        let credential = match (begin.relay_url, begin.relay_token) {
            (None, None) => None,
            (Some(url), Some(token)) => Some(Arc::new(RelayCredential { url, token })),
            _ => return Err("relay authorization requires both URL and Bearer token".into()),
        };
        let (id, cancel) = self.new_pairing().await;
        let result = self.begin_pairing(begin.uri, credential, id, cancel).await;
        if result.is_err() {
            self.finish_pairing(id).await;
        }
        result
    }

    async fn begin_pairing(
        &self,
        uri: String,
        credential: Option<Arc<RelayCredential>>,
        id: u64,
        cancel: CancellationToken,
    ) -> Result<Value, String> {
        let path = self.profile_path.clone();
        let saved = tokio::task::spawn_blocking(move || SavedHosts::load(path))
            .await
            .map_err(error)?
            .map_err(error)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(error)?
            .as_millis()
            .try_into()
            .map_err(error)?;
        let pairing = cancel
            .run_until_cancelled(PendingPairing::begin(
                &self.identity,
                uri.trim(),
                now,
                credential.as_deref().map(RelayCredential::authorization),
                &saved,
            ))
            .await
            .ok_or("connection cancelled")?
            .map_err(error)?;
        let mut state = self.state.lock().await;
        if cancel.is_cancelled() {
            return Err("pairing was superseded".into());
        }
        let info = json!({
            "pairingId": id,
            "rootId": pairing.root_id(), "hostName": pairing.host_name(), "platform": pairing.platform(),
            "peerId": pairing.host_peer_id(), "devicePeerId": self.peer_id,
            "sasCode": pairing.sas(), "pathSummary": path_summary(pairing.path_summary()),
        });
        state.pending = Some(Pending {
            id,
            pairing,
            credential,
        });
        Ok(info)
    }

    async fn confirm(
        self: &Arc<Self>,
        Confirm {
            pairing_id,
            sas,
            device_label,
            host_name,
        }: Confirm,
    ) -> Result<NameEditOutcome, String> {
        let (pending, root, id, cancel, label) = {
            let mut state = self.state.lock().await;
            let pending = state
                .pending
                .as_mut()
                .filter(|pending| pending.id == pairing_id)
                .ok_or("there is no matching pairing to confirm")?;
            // Validation errors leave the pending pairing and its invite untouched.
            let label =
                match validate_pairing_name(device_label.as_deref().unwrap_or("Maka for iOS")) {
                    Ok(label) => label,
                    Err(reason) => {
                        return Ok(NameEditOutcome::InvalidName {
                            field: NameField::DeviceLabel,
                            reason,
                        });
                    }
                };
            if let Err(reason) = pending.pairing.select_host_name(host_name.as_deref()) {
                return Ok(NameEditOutcome::InvalidName {
                    field: NameField::HostName,
                    reason,
                });
            }
            let pending = state.pending.take().expect("matched pending pairing");
            let root = pending.pairing.root_id().to_owned();
            let cancel = state
                .pairing
                .as_ref()
                .expect("pending pairing has an attempt")
                .cancel
                .child_token();
            let id = state.start_admission(&root, cancel.clone());
            state.redeeming.insert(
                id,
                Redeeming {
                    root: root.clone(),
                    pause_on_save: false,
                },
            );
            self.emit("ios.hostState", self.snapshot(&state));
            (pending, root, id, cancel, label)
        };
        let result = self
            .confirm_pairing(pending, id, &cancel, &sas, label)
            .await;
        self.state.lock().await.redeeming.remove(&id);
        self.finish_admission(&root, id, &cancel, &result, true)
            .await;
        self.finish_pairing(pairing_id).await;
        result.map(|snapshot| {
            self.emit("ios.hostState", snapshot.clone());
            NameEditOutcome::Saved { snapshot }
        })
    }

    async fn confirm_pairing(
        self: &Arc<Self>,
        pending: Pending,
        id: u64,
        cancel: &CancellationToken,
        sas: &str,
        label: &str,
    ) -> Result<Value, String> {
        let redeemed = pending
            .pairing
            .redeem(sas, Some(label.to_owned()))
            .await
            .map_err(error)?;
        self.save_redeemed(id, redeemed.profile().clone(), pending.credential)
            .await?;
        if cancel.is_cancelled() {
            return Err("pairing saved; connection cancelled".into());
        }
        let (_, connection) = cancel
            .run_until_cancelled(redeemed.admit())
            .await
            .ok_or("pairing saved; connection cancelled")?
            .map_err(error)?;
        self.install(id, connection, "quic", None).await
    }

    async fn save_redeemed(
        &self,
        id: u64,
        mut profile: HostProfile,
        credential: Option<Arc<RelayCredential>>,
    ) -> Result<(), String> {
        // Redeem spends the invite. Save even after cancellation, unless unpaired.
        let root = profile.root_id().to_owned();
        let _edit = self.profile_edits.lock().await;
        let paused = self
            .state
            .lock()
            .await
            .redeeming
            .get(&id)
            .ok_or("Host was removed during pairing")?
            .pause_on_save;
        profile.set_reconnect_paused(paused);
        self.persist_profile(&profile).await?;
        {
            let mut state = self.state.lock().await;
            state.profiles.insert(root.to_owned(), profile);
            match credential {
                Some(credential) => {
                    state.credentials.insert(root.to_owned(), credential);
                }
                None => {
                    state.credentials.remove(&root);
                }
            }
        }
        Ok(())
    }

    // Serialize saves and admission changes, but never hold State across disk I/O.
    async fn persist_profile(&self, profile: &HostProfile) -> Result<(), String> {
        let saved = self.saved.clone();
        let profile = profile.clone();
        tokio::task::spawn_blocking(move || saved.lock().expect("saved Host lock").save(profile))
            .await
            .map_err(error)?
            .map_err(error)
    }

    async fn disconnect(&self, root_id: &RootId) -> Result<Value, String> {
        let _edit = self.profile_edits.lock().await;
        let root = root_id.as_str();
        let profile = {
            let state = self.state.lock().await;
            if !state.knows_root(root) {
                return Err(error(RemoteClientError::UnknownRoot(root_id.clone())));
            }
            state
                .profiles
                .get(root)
                .filter(|profile| !profile.reconnect_paused())
                .cloned()
        };
        let profile = if let Some(mut profile) = profile {
            profile.set_reconnect_paused(true);
            self.persist_profile(&profile).await?;
            Some(profile)
        } else {
            None
        };
        let mut state = self.state.lock().await;
        if let Some(profile) = profile {
            state.profiles.insert(root.to_owned(), profile);
        }
        for redeem in state
            .redeeming
            .values_mut()
            .filter(|redeem| redeem.root == root)
        {
            redeem.pause_on_save = true;
        }
        state.clear_admission(root);
        self.remove_connection(&mut state, root_id);
        let snapshot = self.snapshot(&state);
        self.emit("ios.hostState", snapshot.clone());
        Ok(snapshot)
    }

    async fn connect(self: &Arc<Self>, request: ConnectHost) -> Result<Value, String> {
        let root = request.root_id.as_str();
        let supplied = match (request.relay_url, request.relay_token) {
            (None, None) => None,
            (Some(url), Some(token)) => Some(Arc::new(RelayCredential { url, token })),
            _ => return Err("relay authorization requires both URL and Bearer token".into()),
        };
        let cancel = CancellationToken::new();
        let (id, profile, credential) = {
            let _edit = self.profile_edits.lock().await;
            let state = self.state.lock().await;
            let mut profile = state
                .profiles
                .get(root)
                .cloned()
                .ok_or("unknown paired Host")?;
            if request.automatic
                && (profile.reconnect_paused()
                    || state.connections.contains_key(root)
                    || !matches!(
                        state.admissions.get(root),
                        None | Some(Admission::Error {
                            can_retry: true,
                            ..
                        })
                    ))
            {
                return Ok(self.snapshot(&state));
            }
            let mut state = if profile.reconnect_paused() {
                drop(state);
                profile.set_reconnect_paused(false);
                self.persist_profile(&profile).await?;
                let mut state = self.state.lock().await;
                state.profiles.insert(root.to_owned(), profile.clone());
                state
            } else {
                state
            };
            let credential = supplied.or_else(|| state.credentials.get(root).cloned());
            let id = state.start_admission(root, cancel.clone());
            self.emit("ios.hostState", self.snapshot(&state));
            (id, profile, credential)
        };
        let mut can_retry = true;
        let result = async {
            let connection = cancel
                .run_until_cancelled(profile.reconnect(
                    &self.identity,
                    credential.as_deref().map(RelayCredential::authorization),
                ))
                .await
                .ok_or("connection cancelled")?
                .map_err(|cause| {
                    can_retry = retryable(&cause);
                    error(cause)
                })?;
            self.install(id, connection, "quic", credential).await
        }
        .await;
        self.finish_admission(root, id, &cancel, &result, can_retry)
            .await;
        result
    }

    async fn direct(self: &Arc<Self>, direct: Direct) -> Result<Value, String> {
        let root = direct.root_id.as_str();
        let cancel = CancellationToken::new();
        let id = {
            let mut state = self.state.lock().await;
            let id = state.start_admission(root, cancel.clone());
            self.emit("ios.hostState", self.snapshot(&state));
            id
        };
        let result = async {
            let connection = cancel
                .run_until_cancelled(RemoteHostConnection::connect_websocket(
                    direct.endpoint.trim(),
                    TlsTrust::System,
                    direct.bearer.into(),
                    root,
                    direct
                        .client_instance
                        .map_or_else(|| self.peer_id.clone(), Into::into),
                ))
                .await
                .ok_or("connection cancelled")?
                .map_err(error)?;
            self.install(id, connection, "websocket", None).await
        }
        .await;
        self.finish_admission(root, id, &cancel, &result, true)
            .await;
        result
    }

    async fn finish_admission(
        &self,
        root: &str,
        id: u64,
        cancel: &CancellationToken,
        result: &Result<Value, String>,
        can_retry: bool,
    ) {
        let Err(reason) = result else {
            return;
        };
        let mut state = self.state.lock().await;
        if state.admitting(root, id) {
            let cancelled = cancel.is_cancelled();
            state.clear_admission(root);
            if !cancelled && !state.connections.contains_key(root) {
                state.admissions.insert(
                    root.into(),
                    Admission::Error {
                        reason: reason.clone(),
                        can_retry,
                    },
                );
            }
            self.emit("ios.hostState", self.snapshot(&state));
        }
    }

    async fn rename(
        &self,
        RenameHost { root_id, host_name }: RenameHost,
    ) -> Result<NameEditOutcome, String> {
        let _edit = self.profile_edits.lock().await;
        let mut profile = self
            .state
            .lock()
            .await
            .profiles
            .get(root_id.as_str())
            .cloned()
            .ok_or("unknown paired Host")?;
        if let Err(reason) = profile.set_host_name(&host_name) {
            return Ok(NameEditOutcome::InvalidName {
                field: NameField::HostName,
                reason,
            });
        }
        self.persist_profile(&profile).await?;
        let mut state = self.state.lock().await;
        state.profiles.insert(root_id.to_string(), profile);
        let snapshot = self.snapshot(&state);
        self.emit("ios.hostState", snapshot.clone());
        Ok(NameEditOutcome::Saved { snapshot })
    }

    async fn remove(&self, root_id: &RootId) -> Result<Value, String> {
        let _edit = self.profile_edits.lock().await;
        let saved = self.saved.clone();
        let root = root_id.as_str();
        if !self.state.lock().await.knows_root(root) {
            return Err(error(RemoteClientError::UnknownRoot(root_id.clone())));
        }
        let key = root.to_owned();
        tokio::task::spawn_blocking(move || saved.lock().expect("saved Host lock").remove(&key))
            .await
            .map_err(error)?
            .map_err(error)?;
        let mut state = self.state.lock().await;
        state.redeeming.retain(|_, redeem| redeem.root != root);
        state.profiles.remove(root);
        state.credentials.remove(root);
        if state
            .pending
            .as_ref()
            .is_some_and(|pending| pending.pairing.root_id() == root)
        {
            state.cancel_pairing();
        }
        state.clear_admission(root);
        self.remove_connection(&mut state, root_id);
        Ok(self.snapshot(&state))
    }

    async fn install(
        self: &Arc<Self>,
        id: u64,
        connection: RemoteHostConnection,
        transport: &str,
        credential: Option<Arc<RelayCredential>>,
    ) -> Result<Value, String> {
        let retired = self.shutdown.child_token();
        let calls = connection.call_handle();
        let root_id = connection.root_id().parse::<RootId>().map_err(error)?;
        let root = root_id.as_str();
        let endpoints = connection.endpoint_names();
        let can_recover = endpoints.iter().any(|endpoint| endpoint == "receipts");
        let snapshot = {
            let mut state = self.state.lock().await;
            if retired.is_cancelled()
                || !matches!(state.admissions.get(root), Some(Admission::Connecting(attempt)) if attempt.id == id && !attempt.cancel.is_cancelled())
            {
                return Err("connection was superseded".into());
            }
            self.fleet
                .register(root_id.clone(), Arc::new(calls.clone()))
                .map_err(error)?;
            state.clear_admission(root);
            if let Some(credential) = credential {
                state.credentials.insert(root.into(), credential);
            }
            let info = json!({
                "rootId": root_id, "epoch": connection.epoch(),
                "session": connection.session(), "generation": id, "endpoints": endpoints,
                "pathSummary": path_summary(connection.path_summary()), "transport": transport,
            });
            state.connections.insert(
                root.into(),
                ActiveHost {
                    id,
                    retired: retired.clone(),
                    subscriptions: BTreeMap::new(),
                    info,
                },
            );
            self.snapshot(&state)
        };
        let bridge = self.clone();
        let monitor_retired = retired.clone();
        let monitor_root = root_id.clone();
        self.tasks.spawn_on(
            async move {
                bridge
                    .monitor(monitor_root, id, connection, monitor_retired)
                    .await;
            },
            &self.runtime,
        );
        if can_recover {
            self.start_reconciliation(root_id, id, retired, calls);
        }
        Ok(snapshot)
    }

    fn remove_connection(&self, state: &mut State, root_id: &RootId) {
        self.fleet.unregister(root_id);
        state.connections.remove(root_id.as_str());
    }

    async fn monitor(
        &self,
        root_id: RootId,
        id: u64,
        mut connection: RemoteHostConnection,
        retired: CancellationToken,
    ) {
        let root = root_id.as_str();
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        {
            let calls = connection.call_handle();
            let disconnected = connection.disconnected();
            tokio::pin!(disconnected);
            loop {
                tokio::select! {
                    biased;
                    _ = retired.cancelled() => {
                        break;
                    }
                    disconnected = &mut disconnected => {
                        let mut state = self.state.lock().await;
                        if state.current(root, id).is_some() {
                            self.remove_connection(&mut state, &root_id);
                            let error = disconnected.err();
                            if let Some(cause) = &error
                                && state.profiles.contains_key(root)
                            {
                                state.admissions.entry(root.to_owned()).or_insert_with(|| Admission::Error {
                                    reason: cause.to_string(),
                                    can_retry: retryable(cause),
                                });
                            }
                            let mut snapshot = self.snapshot(&state);
                            if let Some(error) = error
                                && state.profiles.contains_key(root)
                            {
                                snapshot["disconnectedRootId"] = json!(root);
                                snapshot["disconnectReason"] = json!(error.to_string());
                            }
                            self.emit("ios.hostState", snapshot);
                        }
                        return;
                    }
                    _ = interval.tick() => {
                        let path = path_summary(calls.path_summary());
                        let mut state = self.state.lock().await;
                        if let Some(active) = state.connections.get_mut(root).filter(|active| active.id == id)
                            && active.info["pathSummary"] != path
                        {
                            active.info["pathSummary"] = path.clone();
                            self.emit("ios.hostPath", json!({ "rootId": root, "generation": id, "pathSummary": path }));
                        }
                    }
                }
            }
        }
        {
            let mut state = self.state.lock().await;
            if state.current(root, id).is_some() {
                self.remove_connection(&mut state, &root_id);
            }
        }
        match tokio::time::timeout(Duration::from_secs(3), connection.close()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => log::warn!("close remote Host: {err}"),
            Err(err) => log::warn!("close remote Host timed out: {err}"),
        }
    }

    async fn calls(&self, rpc: &Rpc) -> Result<(RootId, u64, RemoteCallHandle), String> {
        let state = self.state.lock().await;
        let active = Self::target(&state, rpc)?;
        let calls = self.fleet.remote_calls(&rpc.root_id).map_err(error)?;
        Ok((rpc.root_id.clone(), active.id, calls))
    }

    fn target<'a>(state: &'a State, rpc: &Rpc) -> Result<&'a ActiveHost, String> {
        let active = state.connections.get(rpc.root_id.as_str()).ok_or_else(|| {
            if state.knows_root(rpc.root_id.as_str()) {
                format!("remote Host '{}' is not connected", rpc.root_id)
            } else {
                error(RemoteClientError::UnknownRoot(rpc.root_id.clone()))
            }
        })?;
        if rpc
            .anchor_session
            .as_ref()
            .is_some_and(|session| active.info["session"] != *session)
            || rpc
                .generation
                .is_some_and(|generation| generation != active.id)
        {
            return Err("remote Host anchor no longer matches UI".into());
        }
        Ok(active)
    }

    async fn check_active(&self, root: &str, id: u64) -> Result<(), String> {
        if self.state.lock().await.current(root, id).is_some() {
            Ok(())
        } else {
            Err("remote Host changed during the call".into())
        }
    }

    async fn open_subscription(
        self: &Arc<Self>,
        data: Value,
        caller: HostSender,
    ) -> Result<(RootId, String, u64, oneshot::Sender<()>), String> {
        let rpc = read_only_rpc(data)?;
        let (root, active, calls) = self.calls(&rpc).await?;
        let id = rpc.subscription_id.ok_or("missing subscription ID")?;
        let mut subscription = calls
            .subscribe(&rpc.endpoint, &rpc.method, rpc.input)
            .await
            .map_err(error)?;
        let mut state = self.state.lock().await;
        if state.current(root.as_str(), active).is_none() {
            return Err("remote Host changed during subscription setup".into());
        }
        let generation = state.next_generation();
        let (start, wait) = oneshot::channel::<()>();
        let bridge = self.clone();
        let key = id.clone();
        let host_root = root.clone();
        let task = self.runtime.spawn(async move {
            let outcome = if wait.await.is_err() {
                None
            } else {
                loop {
                    let next = tokio::select! {
                        biased;
                        _ = caller.closed() => break None,
                        next = subscription.next() => next,
                    };
                    match next {
                        Ok(Some(item)) => {
                            if !caller.send(
                                "ios.subscriptionItem",
                                json!({
                                    "rootId": host_root, "subscriptionId": key, "generation": generation, "item": item,
                                }),
                            ).expect("valid subscription event name") {
                                break None;
                            }
                        }
                        Ok(None) => break Some(None),
                        Err(err) => break Some(Some(err.to_string())),
                    }
                }
            };
            let mut state = bridge.state.lock().await;
            if let Some(host) = state.connections.get_mut(host_root.as_str())
                && host.subscriptions.get(&key).is_some_and(|(current, _)| *current == generation)
            {
                host.subscriptions.remove(&key);
                if let Some(error) = outcome {
                    caller.send(
                        "ios.subscriptionEnded",
                        json!({
                            "rootId": host_root, "subscriptionId": key, "generation": generation, "error": error,
                        }),
                    ).expect("valid subscription event name");
                }
            }
        });
        let host = state
            .connections
            .get_mut(root.as_str())
            .expect("matched active Host");
        if let Some((_, replaced)) = host
            .subscriptions
            .insert(id.clone(), (generation, task.abort_handle()))
        {
            replaced.abort();
        }
        Ok((root, id, generation, start))
    }
}

fn contains_secret(value: &Value) -> bool {
    match value {
        Value::Object(fields) => {
            fields.contains_key("secret") || fields.values().any(contains_secret)
        }
        Value::Array(items) => items.iter().any(contains_secret),
        _ => false,
    }
}

fn read_only_rpc(data: Value) -> Result<Rpc, String> {
    if data.get("secret").is_some() || contains_secret(&data["input"]) {
        return Err("only credential mutations accept a secret attachment".into());
    }
    let rpc: Rpc = decode(data)?;
    if rpc.progress_id.is_some() {
        return Err("progress is only available for mutations".into());
    }
    Ok(rpc)
}

fn path_summary(path: Option<maka_remote_client::PathSummary>) -> Value {
    match path {
        Some(path) => {
            json!({"kind": if path.direct { "direct" } else { "relay" }, "rttMs": path.rtt.as_millis()})
        }
        None => Value::Null,
    }
}

fn decode<T: serde::de::DeserializeOwned>(data: Value) -> Result<T, String> {
    serde_json::from_value(data).map_err(error)
}

fn retryable(cause: &RemoteClientError) -> bool {
    !matches!(
        cause,
        RemoteClientError::RelayAuth(_) | RemoteClientError::PeerAccessRevoked
    )
}

fn error(error: impl std::fmt::Display) -> String {
    error.to_string()
}

#[cfg(all(test, not(target_os = "ios")))]
mod tests;
