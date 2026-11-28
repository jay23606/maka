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

use super::{Bridge, Rpc, contains_secret, decode, error};
use maka_remote_client::{
    Attachments, OperationState, PendingOperationJournal, ReadResource, RemoteCallHandle,
    RemoteClientError, RootId,
};
use nsh_engine::{HostCall, HostSender};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(super) const PROGRESS_WINDOW: u64 = 8;
pub(super) const PROGRESS_ACK_STALL_TIMEOUT: Duration = Duration::from_secs(30);

const MUTATION_SCOPE: &str = "ios";
const ATTACHED_SCOPE: &str = "ios:attachment";
const RECEIPTS: &str = "receipts";

pub(super) struct Operations {
    journal: PendingOperationJournal,
    inflight: Mutex<BTreeSet<Uuid>>,
    next_delivery: AtomicU64,
    progress: Mutex<BTreeMap<u64, ProgressWindow>>,
    stall_timeout: Duration,
}

impl Operations {
    pub(super) fn new(journal: PendingOperationJournal, stall_timeout: Duration) -> Self {
        Self {
            journal,
            inflight: Mutex::default(),
            next_delivery: AtomicU64::new(0),
            progress: Mutex::default(),
            stall_timeout,
        }
    }

    pub(super) async fn close(&self) -> Result<(), String> {
        self.journal.clone().close().await.map_err(error)
    }

    pub(super) fn acknowledge(&self, data: Value) -> Result<Value, String> {
        let ProgressAck {
            delivery_id,
            sequence,
        } = decode(data)?;
        if let Some(window) = self.progress.lock().unwrap().get(&delivery_id)
            && sequence <= window.sent
        {
            // JavaScript ACK tasks can arrive out of order.
            window.acknowledged.send_if_modified(|acknowledged| {
                if sequence <= *acknowledged {
                    return false;
                }
                *acknowledged = sequence;
                true
            });
        }
        Ok(Value::Null)
    }

    fn claim(&self, op_id: Uuid) -> Option<InFlight<'_>> {
        let claimed = self.inflight.lock().unwrap().insert(op_id);
        claimed.then(|| InFlight {
            operations: self,
            op_id,
        })
    }

    fn start_progress<'a>(
        &'a self,
        caller: Option<&HostCall>,
        progress_id: Option<&'a str>,
        retired: CancellationToken,
    ) -> Option<MutationProgress<'a>> {
        let (caller, progress_id) = caller.filter(|call| !call.is_post()).zip(progress_id)?;
        let delivery_id = self.next_delivery.fetch_add(1, Ordering::Relaxed) + 1;
        let (acknowledged, ack) = watch::channel(0);
        self.progress.lock().unwrap().insert(
            delivery_id,
            ProgressWindow {
                sent: 0,
                acknowledged,
            },
        );
        Some(MutationProgress {
            operations: self,
            sender: caller.sender(),
            progress_id,
            delivery_id,
            retired,
            ack,
            stalled: AtomicBool::new(false),
        })
    }
}

struct InFlight<'a> {
    operations: &'a Operations,
    op_id: Uuid,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.operations.inflight.lock().unwrap().remove(&self.op_id);
    }
}

struct ProgressWindow {
    sent: u64,
    acknowledged: watch::Sender<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProgressAck {
    delivery_id: u64,
    sequence: u64,
}

struct MutationProgress<'a> {
    operations: &'a Operations,
    sender: HostSender,
    progress_id: &'a str,
    delivery_id: u64,
    retired: CancellationToken,
    ack: watch::Receiver<u64>,
    stalled: AtomicBool,
}

impl MutationProgress<'_> {
    async fn emit(&self, root: &RootId, generation: u64, value: Value) {
        if self.stalled.load(Ordering::Relaxed) {
            return;
        }
        let mut ack = self.ack.clone();
        let mut event = json!({
            "rootId": root, "generation": generation, "progressId": self.progress_id,
            "deliveryId": self.delivery_id,
        });
        event["value"] = value;
        loop {
            {
                let mut progress = self.operations.progress.lock().unwrap();
                if self.retired.is_cancelled() {
                    return;
                }
                let window = progress
                    .get_mut(&self.delivery_id)
                    .expect("active delivery");
                if window.sent - *ack.borrow_and_update() < PROGRESS_WINDOW {
                    let sequence = window.sent + 1;
                    event["sequence"] = sequence.into();
                    if self
                        .sender
                        .send("ios.mutationProgress", event)
                        .expect("valid progress event name")
                    {
                        window.sent = sequence;
                    }
                    return;
                }
            }
            // A dead or stalled consumer must not hold up the terminal receipt.
            tokio::select! {
                biased;
                _ = self.retired.cancelled() => return,
                _ = self.sender.closed() => return,
                changed = ack.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
                _ = tokio::time::sleep(self.operations.stall_timeout) => {
                    self.stalled.store(true, Ordering::Relaxed);
                    log::warn!(
                        "iOS mutation progress ACK stalled for Host {root}, delivery {}; continuing without progress",
                        self.delivery_id,
                    );
                    return;
                }
            }
        }
    }
}

impl Drop for MutationProgress<'_> {
    fn drop(&mut self) {
        self.operations
            .progress
            .lock()
            .unwrap()
            .remove(&self.delivery_id);
    }
}

impl Bridge {
    pub(super) async fn mutate(
        self: &Arc<Self>,
        mut data: Value,
        caller: Option<&HostCall>,
    ) -> Result<Value, String> {
        // Keep credentials out of serde diagnostics and the durable JSON.
        let secret = match data.as_object_mut().and_then(|data| data.remove("secret")) {
            Some(Value::String(secret)) => Some(secret),
            None | Some(Value::Null) => None,
            Some(_) => return Err("secret must be UTF-8 text".into()),
        };
        let rpc: Rpc = decode(data)?;
        let attachments = credential_attachments(&rpc, secret)?;
        let generation = rpc
            .generation
            .ok_or("root-scoped mutations require a connection generation")?;
        let (calls, retired) = {
            let state = self.state.lock().await;
            let host = Self::target(&state, &rpc)?;
            let calls = self.fleet.remote_calls(&rpc.root_id).map_err(error)?;
            (calls, host.retired.clone())
        };
        let progress = self
            .operations
            .start_progress(caller, rpc.progress_id.as_deref(), retired);
        let op_id = Uuid::new_v4();
        let in_flight = self.operations.claim(op_id).expect("fresh operation ID");
        let scope = if attachments.is_empty() {
            MUTATION_SCOPE
        } else {
            ATTACHED_SCOPE
        };
        let root = &rpc.root_id;
        let result = self
            .fleet
            .call_remote_idempotent(
                &calls,
                op_id,
                scope,
                (&rpc.endpoint, &rpc.method, rpc.input),
                attachments,
                |value| {
                    let progress = progress.as_ref();
                    async move {
                        if let Some(progress) = progress {
                            progress.emit(root, generation, value).await;
                        }
                    }
                },
            )
            .await;
        drop(in_flight);

        if result.is_err() {
            // A replacement can skip a live operation during its initial scan.
            // Hand the journal back to that admission once the original call ends.
            let state = self.state.lock().await;
            if let Some(active) = state.connections.get(root.as_str())
                && active.id != generation
                && active.info["endpoints"]
                    .as_array()
                    .is_some_and(|endpoints| endpoints.iter().any(|endpoint| endpoint == RECEIPTS))
            {
                let calls = self.fleet.remote_calls(root).map_err(error)?;
                self.start_reconciliation(root.clone(), active.id, active.retired.clone(), calls);
            }
        }
        let value = match result {
            Err(RemoteClientError::MutationCleanup {
                diagnostic,
                reference,
                result,
            }) => {
                log::warn!(
                    "remote Host mutation {} cleanup failed: {diagnostic}",
                    reference["operation"]
                );
                result.map_err(error)?
            }
            result => result.map_err(error)?,
        };
        Ok(json!({"value": value}))
    }

    pub(super) fn start_reconciliation(
        self: &Arc<Self>,
        root_id: RootId,
        generation: u64,
        retired: CancellationToken,
        calls: RemoteCallHandle,
    ) {
        let bridge = self.clone();
        self.tasks.spawn_on(retired.run_until_cancelled_owned(async move {
            let result = bridge.reconcile(&root_id, &calls).await;
            let state = bridge.state.lock().await;
            let Some(active) = state.current(root_id.as_str(), generation) else {
                return;
            };
            match result {
                Ok(Some((settled, pending))) => bridge.emit("ios.operationRecovery", json!({
                    "rootId": root_id, "session": active.info["session"],
                    "settled": settled, "pending": pending,
                })),
                Ok(None) => {}
                Err(cause) => {
                    log::warn!("recover remote Host operations for Root {root_id}: {cause}");
                    bridge.emit("ios.operationRecovery", json!({
                        "rootId": root_id, "session": active.info["session"], "error": cause.to_string(),
                        "settled": 0, "pending": 0,
                    }));
                }
            }
        }), &self.runtime);
    }

    async fn reconcile(
        &self,
        root_id: &RootId,
        calls: &RemoteCallHandle,
    ) -> Result<Option<(usize, usize)>, RemoteClientError> {
        let journal = &self.operations.journal;
        let unresolved = journal.unresolved(root_id).await?;
        let mut attempted = false;
        let mut settled = 0;
        for operation in unresolved {
            let Some(_claim) = self.operations.claim(operation.op_id) else {
                continue;
            };
            attempted = true;
            let result = self
                .fleet
                .reconcile_remote(
                    calls,
                    operation.op_id,
                    RECEIPTS,
                    operation.scope == MUTATION_SCOPE,
                )
                .await;
            let terminal = journal
                .get(operation.op_id)
                .await?
                .is_some_and(|operation| {
                    matches!(
                        operation.state,
                        OperationState::Settled | OperationState::Failed
                    )
                });
            if terminal {
                settled += 1;
            }
            if let Err(cause) = result {
                log::warn!(
                    "recover operation {} for Root {root_id}: {cause}",
                    operation.op_id
                );
            }
        }
        if attempted {
            Ok(Some((settled, journal.unresolved(root_id).await?.len())))
        } else {
            Ok(None)
        }
    }
}

fn credential_attachments(rpc: &Rpc, secret: Option<String>) -> Result<Attachments, String> {
    if contains_secret(&rpc.input) {
        return Err("secret belongs in the request attachment, not JSON input".into());
    }
    let operation = (rpc.endpoint.as_str(), rpc.method.as_str());
    if matches!(
        operation,
        (
            "settings",
            "saveCredential" | "saveUsageCredential" | "updateNetwork"
        ) | ("web", "saveKey")
    ) && !rpc.input.is_object()
    {
        return Err("credential mutation input must be a JSON object".into());
    }
    let required = match operation {
        ("settings", "saveCredential" | "saveUsageCredential") | ("web", "saveKey") => true,
        ("settings", "updateNetwork") => {
            match rpc.input.get("credential").and_then(Value::as_str) {
                Some("replace") => true,
                Some("keep" | "delete") => false,
                _ => return Err("settings network credential action is invalid".into()),
            }
        }
        _ => false,
    };
    match (required, secret) {
        (true, Some(secret)) => Ok(Attachments::from([(
            "secret".into(),
            ReadResource::utf8(secret),
        )])),
        (false, None) => Ok(Attachments::new()),
        (true, None) => Err("this mutation requires a secret attachment".into()),
        (false, Some(_)) => Err("this mutation does not accept a secret attachment".into()),
    }
}
