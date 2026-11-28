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
    CONTROL_METHODS, Client, Result, Subscription, SubscriptionEvent, error, settings_route,
};
use maka_capabilities::call::Attachments;
use maka_host_runtime::application::host::default_host_name;
use maka_plugin_core::operation::{
    OperationCleanup, OperationOutcome, OperationReply, OperationResult, Receipt,
};
use maka_remote_client::{
    FleetRouter, PendingOperationJournal, RemoteCallHandle, RemoteClientError,
    RemoteHostConnection, RemoteSubscription, RootId, TlsTrust,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    future::Future,
    path::PathBuf,
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};
use tokio::sync::{Mutex, OnceCell};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

#[cfg(test)]
mod tests;

const WORKBENCH_SCOPE: &str = "workbench";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RootKind {
    Local,
    Remote,
}

#[derive(Clone, Debug)]
pub struct RootInfo {
    pub root_id: RootId,
    pub name: String,
    pub kind: RootKind,
    pub connected: bool,
    pub endpoints: Vec<String>,
}

pub struct WebSocketRoot {
    pub root_id: RootId,
    pub endpoint: String,
    pub bearer: String,
    pub name: Option<String>,
    pub client_instance: Option<String>,
}

/// The shell's original IPC scope and its independently admitted remote Roots.
pub struct FleetClient {
    local: Client,
    remotes: Arc<StdMutex<BTreeMap<RootId, Registration>>>,
    mutations: OnceCell<RemoteMutations>,
    shutdown: CancellationToken,
    anchors: TaskTracker,
}

struct Registration {
    name: String,
    endpoints: Vec<String>,
    connection: Option<Arc<RemoteRoot>>,
}

impl Registration {
    fn info(&self, root_id: &RootId) -> RootInfo {
        RootInfo {
            root_id: root_id.clone(),
            name: self.name.clone(),
            kind: RootKind::Remote,
            connected: self.connection.is_some(),
            endpoints: self.endpoints.clone(),
        }
    }
}

struct RemoteMutations {
    router: FleetRouter,
    journal: PendingOperationJournal,
    active: StdMutex<HashSet<Uuid>>,
}

struct ActiveMutation<'a> {
    active: &'a StdMutex<HashSet<Uuid>>,
    id: Uuid,
}

impl Drop for ActiveMutation<'_> {
    fn drop(&mut self) {
        self.active.lock().unwrap().remove(&self.id);
    }
}

pub enum RootMutation {
    Returned(Value),
    Rejected(String),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingRootMutation {
    pub root_id: RootId,
    pub operation_id: Uuid,
    pub endpoint: String,
    pub method: String,
    pub input: Value,
}

impl RemoteMutations {
    async fn open(path: PathBuf) -> Result<Self> {
        let journal = PendingOperationJournal::open(path).await.map_err(error)?;
        let router = FleetRouter::new(journal.clone());
        Ok(Self {
            router,
            journal,
            active: StdMutex::default(),
        })
    }

    async fn pending(&self, root_id: &RootId) -> Result<Vec<PendingRootMutation>> {
        let unresolved = self.journal.unresolved(root_id).await.map_err(error)?;
        tokio::task::spawn_blocking(move || {
            unresolved
                .into_iter()
                .filter(|operation| operation.scope == WORKBENCH_SCOPE)
                .map(|operation| {
                    Ok(PendingRootMutation {
                        root_id: operation.root_id,
                        operation_id: operation.op_id,
                        endpoint: operation.endpoint,
                        method: operation.method,
                        input: serde_json::from_str(&operation.payload_json).map_err(error)?,
                    })
                })
                .collect()
        })
        .await
        .map_err(error)?
    }

    async fn mutate(
        &self,
        calls: &RemoteCallHandle,
        id: Uuid,
        endpoint: &str,
        method: &str,
        input: Value,
    ) -> Result<RootMutation> {
        if !self.active.lock().unwrap().insert(id) {
            return Err(error(RemoteClientError::OperationInProgress(id)));
        }
        let _active = ActiveMutation {
            active: &self.active,
            id,
        };
        let result = self
            .router
            .call_remote_idempotent(
                calls,
                id,
                WORKBENCH_SCOPE,
                (endpoint, method, input),
                maka_remote_client::Attachments::new(),
                |_| std::future::ready(()),
            )
            .await;
        let result = match result {
            // begin() has already checked the Root, method and input against the journal.
            Err(
                RemoteClientError::OperationInProgress(_)
                | RemoteClientError::OperationNeedsReconciliation(_),
            ) => {
                self.router
                    .reconcile_remote(calls, id, "receipts", true)
                    .await
            }
            result => result,
        };
        let result = match result {
            Err(RemoteClientError::MutationCleanup {
                diagnostic, result, ..
            }) => {
                eprintln!(
                    "Remote Root '{}' operation {id} cleanup failed: {diagnostic}",
                    calls.root_id()
                );
                *result
            }
            result => result,
        };
        match result {
            Ok(value) => Ok(RootMutation::Returned(value)),
            Err(RemoteClientError::HostRejected(diagnostic)) => {
                Ok(RootMutation::Rejected(diagnostic))
            }
            Err(cause) => Err(error(cause)),
        }
    }
}

struct RemoteRoot {
    session: Uuid,
    calls: RemoteCallHandle,
    stop: CancellationToken,
}

impl RemoteRoot {
    async fn read<T>(
        &self,
        call: impl Future<Output = std::result::Result<T, RemoteClientError>>,
    ) -> Result<T> {
        self.stop
            .run_until_cancelled(call)
            .await
            .ok_or_else(|| format!("Root '{}' is disconnected", self.calls.root_id()))?
            .map_err(error)
    }
}

impl Drop for RemoteRoot {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl FleetClient {
    pub fn new(local: Client) -> Self {
        Self {
            local,
            remotes: Default::default(),
            mutations: OnceCell::new(),
            shutdown: CancellationToken::new(),
            anchors: TaskTracker::new(),
        }
    }

    pub fn local(&self) -> &Client {
        &self.local
    }

    pub async fn local_info(&self) -> Result<RootInfo> {
        let endpoints = self.local.0.host.lock().await.catalogue().epochs();
        Ok(RootInfo {
            root_id: self.local.source().state_domain.parse().map_err(error)?,
            name: default_host_name(),
            kind: RootKind::Local,
            connected: true,
            endpoints: endpoints.into_keys().collect(),
        })
    }

    pub async fn roots(&self) -> Result<Vec<RootInfo>> {
        let mut roots = vec![self.local_info().await?];
        roots.extend(
            self.remotes
                .lock()
                .unwrap()
                .iter()
                .map(|(id, root)| root.info(id)),
        );
        Ok(roots)
    }

    fn require_remote(&self, root: &RootId) -> Result<()> {
        if self.shutdown.is_cancelled() {
            return Err("client fleet is closing".into());
        }
        if root.as_str() == self.local.source().state_domain {
            return Err(format!(
                "Root '{root}' already uses the local IPC connection"
            ));
        }
        Ok(())
    }

    pub async fn connect_websocket(&self, input: WebSocketRoot) -> Result<RootInfo> {
        self.require_remote(&input.root_id)?;
        let client_instance = input
            .client_instance
            .unwrap_or_else(|| self.local.source().state_domain.clone());
        let connection = self
            .shutdown
            .run_until_cancelled(RemoteHostConnection::connect_websocket(
                input.endpoint.trim(),
                TlsTrust::System,
                input.bearer.into(),
                input.root_id.as_str(),
                client_instance.into(),
            ))
            .await
            .ok_or("client fleet is closing")?
            .map_err(error)?;
        self.register_remote(input.root_id, input.name, connection)
    }

    /// Install an authenticated session. Existing scopes retain the admission
    /// they acquired even when this Root reconnects.
    pub fn register_remote(
        &self,
        root_id: RootId,
        name: Option<String>,
        mut connection: RemoteHostConnection,
    ) -> Result<RootInfo> {
        if connection.root_id() != root_id.as_str() {
            return Err(error(RemoteClientError::RootIdMismatch {
                expected: root_id.to_string(),
                actual: connection.root_id().into(),
            }));
        }
        let session = connection.session();
        let stop = self.shutdown.child_token();
        let root = Arc::new(RemoteRoot {
            session,
            calls: connection.call_handle(),
            stop: stop.clone(),
        });
        let mut remotes = self.remotes.lock().unwrap();
        self.require_remote(&root_id)?;
        let registration = Registration {
            name: name
                .filter(|name| !name.trim().is_empty())
                .or_else(|| remotes.get(&root_id).map(|root| root.name.clone()))
                .unwrap_or_else(|| root_id.to_string()),
            endpoints: connection.endpoint_names(),
            connection: Some(root),
        };
        let info = registration.info(&root_id);
        remotes.insert(root_id.clone(), registration);
        let registry = Arc::downgrade(&self.remotes);
        self.anchors.spawn(async move {
            let disconnected = tokio::select! {
                biased;
                () = stop.cancelled() => None,
                result = connection.disconnected() => Some(result),
            };
            if let Some(registry) = registry.upgrade() {
                let mut roots = registry.lock().unwrap();
                if let Some(root) = roots.get_mut(&root_id)
                    && root
                        .connection
                        .as_ref()
                        .is_some_and(|root| root.session == session)
                {
                    root.connection = None;
                }
            }
            stop.cancel();
            let cleanup = match disconnected {
                Some(result) => result.map_err(error),
                None => tokio::time::timeout(Duration::from_secs(3), connection.close())
                    .await
                    .map_err(error)
                    .and_then(|result| result.map_err(error)),
            };
            if let Err(error) = cleanup {
                eprintln!("Remote Root {root_id} session ended: {error}");
            }
        });
        Ok(info)
    }

    pub fn root(&self, root_id: &RootId) -> Result<RootScope<'_>> {
        if root_id.as_str() == self.local.source().state_domain {
            return Ok(RootScope {
                target: Target::Local(&self.local),
            });
        }
        let remotes = self.remotes.lock().unwrap();
        let root = remotes
            .get(root_id)
            .ok_or_else(|| error(RemoteClientError::UnknownRoot(root_id.clone())))?
            .connection
            .clone()
            .ok_or_else(|| format!("Root '{root_id}' is disconnected"))?;
        Ok(RootScope {
            target: Target::Remote(self, root),
        })
    }

    /// List this admitted Root's interrupted Workbench writes from the client journal.
    pub async fn pending_mutations(&self, root_id: &RootId) -> Result<Vec<PendingRootMutation>> {
        match self.root(root_id)?.target {
            Target::Local(_) => Ok(Vec::new()),
            Target::Remote(_, _) => self.mutations().await?.pending(root_id).await,
        }
    }

    pub async fn close_remotes(&self) {
        {
            let mut remotes = self.remotes.lock().unwrap();
            self.shutdown.cancel();
            remotes.clear();
            self.anchors.close();
        }
        self.anchors.wait().await;
    }

    /// Close the journal after the shell has drained its remote mutation tasks.
    pub async fn close_remote_journal(&self) -> Result<()> {
        if let Some(mutations) = self.mutations.get() {
            mutations.journal.clone().close().await.map_err(error)?;
        }
        Ok(())
    }

    async fn mutations(&self) -> Result<&RemoteMutations> {
        self.mutations
            .get_or_try_init(|| {
                RemoteMutations::open(self.local.0.journal.path().with_extension("remote.sqlite"))
            })
            .await
    }
}

impl Drop for FleetClient {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// Calls and subscriptions stay on the Root selected by the caller.
pub struct RootScope<'a> {
    target: Target<'a>,
}

enum Target<'a> {
    Local(&'a Client),
    Remote(&'a FleetClient, Arc<RemoteRoot>),
}

impl RootScope<'_> {
    pub async fn query(&self, endpoint: &str, method: &str, input: Value) -> Result<Value> {
        match &self.target {
            Target::Local(client) => client.query(endpoint, method, input).await,
            Target::Remote(_, root) => root.read(root.calls.query(endpoint, method, input)).await,
        }
    }

    /// Reuse the same ID and input to retrieve or reconcile an interrupted remote write.
    pub async fn mutate(
        &self,
        id: Uuid,
        endpoint: &str,
        method: &str,
        input: Value,
    ) -> Result<RootMutation> {
        if id.is_nil() {
            return Err("operation ID must not be nil".into());
        }
        match &self.target {
            Target::Local(client) => {
                let mutation = if endpoint == "agent" && CONTROL_METHODS.contains(&method) {
                    client.control(id, method, input).await?
                } else if settings_route(endpoint, method) {
                    client
                        .settings_mutation(id, endpoint, method, input, Attachments::new())
                        .await?
                } else {
                    let session = input
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    client
                        .mutation(
                            id,
                            endpoint,
                            method,
                            input,
                            Attachments::new(),
                            session,
                            json!({}),
                        )
                        .await?
                };
                mutation.prepare().await?;
                mutation_output(mutation.confirm().await?).map(RootMutation::Returned)
            }
            Target::Remote(fleet, root) => {
                fleet
                    .mutations()
                    .await?
                    .mutate(&root.calls, id, endpoint, method, input)
                    .await
            }
        }
    }

    pub async fn subscribe(
        &self,
        endpoint: &str,
        method: &str,
        input: Value,
    ) -> Result<RootSubscription> {
        let subscription = match &self.target {
            Target::Local(client) => {
                Stream::Local(client.subscribe(endpoint, method, input).await?)
            }
            Target::Remote(_, root) => {
                let stream = root
                    .read(root.calls.subscribe(endpoint, method, input))
                    .await?;
                Stream::Remote {
                    stream: Mutex::new(Some(stream)),
                    stop: root.stop.child_token(),
                    _root: root.clone(),
                }
            }
        };
        Ok(RootSubscription(subscription))
    }
}

fn mutation_output(reply: OperationReply) -> Result<Value> {
    match reply.receipt {
        Receipt::Recorded {
            outcome:
                OperationOutcome::Returned {
                    result: OperationResult::Success { value },
                },
            cleanup: OperationCleanup::Confirmed,
        } => Ok(value),
        Receipt::Recorded {
            outcome:
                OperationOutcome::Returned {
                    result: OperationResult::Failure { diagnostic },
                },
            cleanup: OperationCleanup::Confirmed,
        }
        | Receipt::Unavailable { diagnostic }
        | Receipt::Recorded {
            cleanup: OperationCleanup::Failed { diagnostic },
            ..
        }
        | Receipt::Recorded {
            outcome: OperationOutcome::Unknown { diagnostic },
            ..
        } => Err(diagnostic),
        Receipt::Recorded {
            outcome: OperationOutcome::NotExecuted { .. },
            ..
        } => Err("Host prevented the operation before execution".into()),
        _ => Err("Host operation has no confirmed result".into()),
    }
}

pub struct RootSubscription(Stream);

impl From<Subscription> for RootSubscription {
    fn from(subscription: Subscription) -> Self {
        Self(Stream::Local(subscription))
    }
}

enum Stream {
    Local(Subscription),
    Remote {
        stream: Mutex<Option<RemoteSubscription>>,
        stop: CancellationToken,
        _root: Arc<RemoteRoot>,
    },
}

impl RootSubscription {
    pub async fn next(&self) -> Result<Option<Value>> {
        match &self.0 {
            Stream::Local(subscription) => {
                Ok(subscription.next().await?.map(|event| match event {
                    SubscriptionEvent::Item(value) | SubscriptionEvent::Finished(value) => value,
                }))
            }
            Stream::Remote { stream, stop, .. } => {
                let mut stream = stream.lock().await;
                let Some(stream) = stream.as_mut() else {
                    return Ok(None);
                };
                match stop.run_until_cancelled(stream.next()).await {
                    Some(result) => result.map_err(error),
                    None => Ok(None),
                }
            }
        }
    }

    pub async fn close(&self) -> Result<()> {
        match &self.0 {
            Stream::Local(subscription) => subscription.close().await,
            Stream::Remote { stream, stop, .. } => {
                stop.cancel();
                let stream = stream.lock().await.take();
                match stream {
                    Some(stream) => stream.cancel().await.map_err(error),
                    None => Ok(()),
                }
            }
        }
    }
}
