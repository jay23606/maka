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

use maka_agent_api::contract::cross_root::{DELIVER, ENDPOINT, READ};
use maka_host_runtime::application::{
    RootCallError, RootIngressGrant, RootRouter,
    host::{Client, PeerId},
    transport::wire::Reply,
};
use maka_plugin_core::operation::{OperationCleanup, OperationOutcome, OperationResult, Receipt};
use maka_remote_transport::{PeerEndpoint, maka_server::HostEntry};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, RwLock},
};
use uuid::Uuid;

#[derive(Default)]
pub(crate) struct DirectoryRouter {
    hosts: RwLock<BTreeMap<String, PeerId>>,
    dialer: RwLock<Option<Arc<PeerEndpoint>>>,
}

impl DirectoryRouter {
    pub(super) fn replace_hosts(
        &self,
        local_root: &str,
        hosts: Vec<HostEntry>,
    ) -> Result<BTreeMap<PeerId, String>, String> {
        let routes = hosts
            .into_iter()
            .filter(|host| host.root_id.as_str() != local_root)
            .map(|host| {
                Ok((
                    host.root_id.as_str().to_owned(),
                    PeerId::new(host.peer_id.into()).map_err(|e| e.to_string())?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>, String>>()?;
        let peers = routes
            .iter()
            .map(|(root, peer)| (peer.clone(), root.clone()))
            .collect();
        *self.hosts.write().unwrap() = routes;
        Ok(peers)
    }

    pub(super) fn set_dialer(&self, dialer: Option<Arc<PeerEndpoint>>) {
        *self.dialer.write().unwrap() = dialer;
    }
}

impl RootRouter for DirectoryRouter {
    fn ingress_grant(&self) -> Option<RootIngressGrant> {
        Some(RootIngressGrant {
            endpoint: ENDPOINT,
            methods: &[DELIVER, READ],
        })
    }

    fn call<'a>(
        &'a self,
        root: &'a str,
        endpoint: &'a str,
        method: &'a str,
        input: Value,
        mutation: Option<Uuid>,
    ) -> Pin<Box<dyn Future<Output = Result<Value, RootCallError>> + Send + 'a>> {
        Box::pin(async move {
            let peer = self
                .hosts
                .read()
                .unwrap()
                .get(root)
                .cloned()
                .ok_or_else(|| {
                    RootCallError::Unavailable(format!(
                        "Root {root} is absent from the enrolled directory"
                    ))
                })?;
            let dialer = self.dialer.read().unwrap().clone().ok_or_else(|| {
                RootCallError::Unavailable("enrolled Host transport is starting".into())
            })?;
            let key = maka_remote_pairing::parse_peer_id(peer.as_str())
                .map_err(|e| RootCallError::Rejected(e.to_string()))?;
            let connection = dialer
                .connect(&key)
                .await
                .map_err(|e| RootCallError::Unavailable(e.to_string()))?;
            let result = async {
                let mut client = connection
                    .connect_client()
                    .await
                    .map_err(|e| RootCallError::Unavailable(e.to_string()))?;
                let result = if client.source().state_domain == root {
                    call(&client, endpoint, method, input, mutation).await
                } else {
                    Err(RootCallError::Rejected(format!(
                        "authenticated target did not publish Root {root}"
                    )))
                };
                let cleanup = client.close().await.map_err(RootCallError::Unavailable);
                let value = result?;
                cleanup?;
                Ok(value)
            }
            .await;
            connection.close();
            result
        })
    }
}

async fn call(
    client: &Client,
    endpoint: &str,
    method: &str,
    input: Value,
    mutation: Option<Uuid>,
) -> Result<Value, RootCallError> {
    let mut call = client
        .call_with_id(
            endpoint,
            method.into(),
            input,
            Default::default(),
            mutation.unwrap_or_else(Uuid::new_v4),
        )
        .await
        .map_err(RootCallError::Unavailable)?;
    call.start().await.map_err(RootCallError::Unavailable)?;
    let first = call.receive().await.map_err(RootCallError::Unavailable)?;
    let reply = if mutation.is_some() && matches!(first, Reply::Prepared { .. }) {
        call.confirm(json!({"source":"enrolled_root"}))
            .await
            .map_err(RootCallError::Unavailable)?
    } else {
        first
    };
    match reply {
        Reply::Finished { result, cleanup } if mutation.is_none() => {
            cleanup.map_err(RootCallError::Unavailable)?;
            result.map_err(RootCallError::Rejected)
        }
        Reply::Mutation { reply, cleanup } => {
            cleanup.map_err(RootCallError::Unavailable)?;
            match reply.receipt {
                Receipt::Recorded {
                    outcome: OperationOutcome::Returned { result },
                    cleanup: OperationCleanup::Confirmed,
                } => match result {
                    OperationResult::Success { value } => Ok(value),
                    OperationResult::Failure { diagnostic } => {
                        Err(RootCallError::Rejected(diagnostic))
                    }
                },
                receipt => Err(RootCallError::Unavailable(format!(
                    "unsettled Root call: {receipt:?}"
                ))),
            }
        }
        Reply::Aborted { reason, cleanup } => {
            cleanup.map_err(RootCallError::Unavailable)?;
            Err(RootCallError::Rejected(reason))
        }
        reply => Err(RootCallError::Unavailable(format!(
            "unexpected Root reply: {reply:?}"
        ))),
    }
}
