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
use maka_agent_api::contract::cross_root::{DELIVER, DeliveryRequest, ENDPOINT};
use maka_agent_facts::artifact::content_digest;
use maka_host_runtime::application::{
    RootCallError, RootRouter,
    host::{Channel, OpenChannel, websocket},
};
use std::ops::Range;

const EVIDENCE: &[u8] = b"Cross-Root evidence survives the source Host shutdown.\n";
const TOOL_MARKER: &str = "Remote tool result from B";
const ROOM_MARKER: &str = "Please review the cross-Root evidence.";

#[derive(Default)]
struct Routes {
    peers: StdMutex<BTreeMap<String, HostClient>>,
    lost_ack: StdMutex<Option<(Value, Value)>>,
    accepted: tokio::sync::Notify,
}

impl Routes {
    async fn connect(&self, rig: &Rig) -> TestResult<String> {
        let host = rig.host.as_ref().unwrap();
        let root = host.root_id().to_owned();
        let address = rig.peer_address.unwrap();
        let pairing = host
            .prepare_access("cross-root-integration-peer".into())
            .await?;
        let tcp: OpenChannel = Arc::new(move || {
            Box::pin(async move {
                Ok(Box::new(tokio::net::TcpStream::connect(address).await?) as Channel)
            })
        });
        let client_id: Arc<str> = Uuid::new_v4().to_string().into();
        let bearer: Arc<str> = pairing.credential.into();
        HostClient::finalize_access(
            websocket::channel_opener(tcp.clone(), bearer.clone()),
            client_id.clone(),
            &root,
            None,
        )
        .await?;
        let client = HostClient::connect_websocket(tcp, bearer, client_id, None).await?;
        assert_eq!(client.source().state_domain, root);
        assert!(
            self.peers
                .lock()
                .unwrap()
                .insert(root.clone(), client)
                .is_none()
        );
        Ok(root)
    }

    async fn disconnect(&self, root: &str) -> TestResult<()> {
        let peer = self.peers.lock().unwrap().remove(root);
        if let Some(mut peer) = peer {
            peer.close().await?;
        }
        Ok(())
    }

    async fn transmit(
        &self,
        root: &str,
        endpoint: &str,
        method: &str,
        input: Value,
    ) -> Result<Value, RootCallError> {
        let wire = self
            .peers
            .lock()
            .unwrap()
            .get(root)
            .ok_or_else(|| RootCallError::Unavailable(root.into()))?
            .call(endpoint, method.into(), input, Attachments::new());
        let mut wire = wire.await.map_err(RootCallError::Unavailable)?;
        wire.start().await.map_err(RootCallError::Unavailable)?;
        let reply = wire.receive().await.map_err(RootCallError::Unavailable)?;
        let result = match reply {
            Reply::Prepared { .. } => {
                let Reply::Mutation { reply, cleanup } = wire
                    .confirm(json!({"test":"cross-root"}))
                    .await
                    .map_err(RootCallError::Unavailable)?
                else {
                    return Err(RootCallError::Rejected(
                        "peer did not return a mutation receipt".into(),
                    ));
                };
                cleanup.map_err(RootCallError::Unavailable)?;
                match reply.receipt {
                    Receipt::Recorded {
                        outcome:
                            OperationOutcome::Returned {
                                result: OperationResult::Success { value },
                            },
                        cleanup: OperationCleanup::Confirmed,
                    } => Ok(value),
                    receipt => Err(RootCallError::Rejected(format!("{receipt:?}"))),
                }
            }
            Reply::Finished { result, cleanup } => {
                cleanup.map_err(RootCallError::Unavailable)?;
                result.map_err(RootCallError::Rejected)
            }
            reply => Err(RootCallError::Rejected(format!(
                "unexpected peer reply {reply:?}"
            ))),
        };
        wire.close().await.map_err(RootCallError::Unavailable)?;
        result
    }
}

impl RootRouter for Routes {
    fn call<'a>(
        &'a self,
        root: &'a str,
        endpoint: &'a str,
        method: &'a str,
        input: Value,
        _mutation: Option<Uuid>,
    ) -> BoxFuture<'a, Result<Value, RootCallError>> {
        Box::pin(async move {
            let wake = input
                .pointer("/operation/action/kind")
                .and_then(Value::as_str)
                == Some("wake");
            let value = self.transmit(root, endpoint, method, input.clone()).await?;
            if wake {
                let mut ack = self.lost_ack.lock().unwrap();
                if ack.is_none() {
                    *ack = Some((input, value));
                    self.accepted.notify_one();
                    return Err(RootCallError::Unavailable(
                        "first wake ACK lost after Host B committed".into(),
                    ));
                }
            }
            Ok(value)
        })
    }
}

struct Evidence;
impl maka_capabilities::call::ReadResource for Evidence {
    fn resource_type(&self) -> maka_plugin_core::contract::ResourceType {
        maka_plugin_core::contract::binary_resource_type()
    }
    fn bytes(&self) -> usize {
        EVIDENCE.len()
    }
    fn metadata(&self) -> Value {
        json!({})
    }
    fn read(&self, range: Range<usize>) -> Result<Vec<u8>, String> {
        EVIDENCE
            .get(range)
            .map(<[u8]>::to_vec)
            .ok_or("invalid evidence range".into())
    }
}

async fn read_round(
    client: &HostClient,
    provider: &mut Provider,
    session: &str,
    path: String,
    marker: &str,
) -> TestResult<()> {
    let sent = call(
        client,
        "agent",
        "send",
        json!({"sessionId":session, "message":"Read this evidence."}),
    )
    .await?;
    provider
        .next()
        .await?
        .1
        .send_plan(tool_response("Read", json!({"path":path})));
    let (result, reply) = provider.next().await?;
    assert!(result.to_string().contains(marker), "{result}");
    reply.reply_text("Evidence read.");
    quiescent_message(client, session, &sent["messageId"]).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_hosts_relay_room_work_replay_and_read_published_evidence() -> TestResult<()> {
    let (mut a, mut b) = tokio::task::spawn_blocking(|| {
        Ok::<_, Box<dyn Error + Send + Sync>>((Rig::new()?, Rig::new()?))
    })
    .await??;
    let paths = [a.directory.path().to_owned(), b.directory.path().to_owned()];
    let mut model_a = Provider::start().await?;
    let mut model_b = Provider::start().await?;
    let routes = Arc::new(Routes::default());
    a.root_router = Some(routes.clone());
    b.root_router = Some(routes.clone());

    let outcome = AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(90), async {
        let read = |config: &mut Value| {
            config["tools"] = json!([{
                "name":"Read", "description":"Read a file or Session resource",
                "target":{"kind":"import","name":"files"}, "method":"read", "result":"image",
                "confirmation":"preapproved",
            }]);
        };
        let boot_a = bootstrap_with(&paths[0], model_a.server.base_url(), read).await?;
        let boot_b = bootstrap_with(&paths[1], model_b.server.base_url(), read).await?;
        tokio::fs::write(paths[1].join("workspace/result.txt"), TOOL_MARKER).await?;
        attach(&mut a, &boot_a).await?;
        attach(&mut b, &boot_b).await?;
        let root_a = routes.connect(&a).await?;
        let root_b = routes.connect(&b).await?;
        let client_a = a.client.as_ref().unwrap();
        let client_b = b.client.as_ref().unwrap();
        let selection_a = model(client_a, &model_a.server.base_url(), false).await?;
        let mut selection_b = model(client_b, &model_b.server.base_url(), false).await?;
        selection_b["kind"] = json!("model");
        let caller = create(client_a, &paths[0], &selection_a, None).await?;
        let caller = caller["id"].as_str().unwrap().to_owned();
        let room = call(client_a, "agent", "create", json!({
            "kind":"room", "title":"Cross-root review", "labels":[],
            "workspace":{"kind":"directory","path":paths[0].join("workspace")}
        })).await?;
        let room = room["session"]["id"].as_str().unwrap().to_owned();
        let worker = call(client_a, "agent", "sessionCreate", json!({
            "title":"Remote worker", "targetRoot":root_b, "sourceRevision":"a1b2c3d4",
            "patchDigest":content_digest(b"test patch"),
            "workspace":{"kind":"directory","path":paths[1].join("workspace")},
            "backend":selection_b,
        })).await?;
        assert_eq!(worker["kind"], "created", "{worker}");
        assert_eq!(worker["session"]["dataSource"]["stateDomain"], root_b);
        let worker = worker["session"]["id"].as_str().unwrap().to_owned();
        let member = call(client_a, "agent", "roomManage", json!({
            "sessionId":room, "action":{"kind":"add_remote_member","rootId":root_b,"sessionId":worker}
        })).await?;
        let worker_uri = format!("maka://root/{root_b}/session/{worker}");
        assert_eq!(member["added"], json!([worker_uri]));

        let bytes: Arc<dyn maka_capabilities::call::ReadResource> = Arc::new(Evidence);
        let uploaded = call_with_attachments(client_a, "agent", "uploadAttachment", json!({
            "sessionId":room,"name":"evidence.txt","bytes":EVIDENCE.len(),"digest":content_digest(EVIDENCE),
        }), Attachments::from([("file".into(), bytes)])).await?;
        assert_eq!(uploaded["kind"], "uploaded", "{uploaded}");
        routes.disconnect(&root_b).await?;
        let posted = call(client_a, "agent", "send", json!({
            "sessionId":room,"message":format!("{ROOM_MARKER} [@Worker]({worker_uri})"),
            "attachments":[uploaded["attachment"]["id"]],
        })).await?;
        assert_eq!(posted["kind"], "posted", "{posted}");
        assert_eq!(posted["deliveries"][0]["kind"], "remote_pending");
        let room_history = async |client: &HostClient| {
            call(client, "agent", "history", json!({"sessionId":room,"position":{"kind":"tail"}})).await
        };
        let history = room_history(client_a).await?;
        let posts = history["page"]["items"].as_array().ok_or_else(|| format!("Room items: {history}"))?;
        let first = posts.iter().find(|item| item["id"] == posted["messageId"]).ok_or("Room post missing")?;
        let evidence = &first["publishedEvidence"][0];
        assert_eq!(evidence["digest"], content_digest(EVIDENCE));
        let evidence_uri = evidence["uri"].as_str().ok_or("published evidence has no URI")?.to_owned();

        let owner_a = a.captured.lock().unwrap().clone().unwrap();
        let pending = a.store.as_ref().unwrap().data_writer()?
            .query(maka_agent_state::cross_root::NextOutgoing(owner_a.run_owner())).await?
            .ok_or("Room post has no persisted outbox request")?;
        assert_eq!(pending.0, posted["deliveries"][0]["opId"].as_str().unwrap());
        assert_eq!(pending.2.pointer("/operation/action/sourceMessageId"), Some(&posted["messageId"]));
        let _ = routes.connect(&b).await?;
        routes.accepted.notified().await;
        let (delivery, receipt) = routes.lost_ack.lock().unwrap().clone().unwrap();
        assert_eq!(delivery, pending.2);
        assert_eq!(receipt["kind"], "queued", "{receipt}");
        for _ in 0..2 {
            assert_eq!(routes.transmit(&root_b, ENDPOINT, DELIVER, delivery.clone()).await?, receipt);
        }
        let mut conflict: DeliveryRequest = serde_json::from_value(delivery)?;
        let maka_agent_api::contract::cross_root::Action::Wake { message, .. } = &mut conflict.operation.action else {
            return Err("lost ACK was not a Room wake".into());
        };
        message.push_str(" different request");
        conflict.request_digest = content_digest(&serde_json::to_vec(&conflict.operation)?);
        let rejected = routes.transmit(&root_b, ENDPOINT, DELIVER, serde_json::to_value(conflict)?).await.unwrap_err();
        assert!(rejected.to_string().contains("cross_root_operation_digest_conflict"), "{rejected}");

        let (prompt, reply) = model_b.next().await?;
        assert!(prompt.to_string().contains(ROOM_MARKER), "{prompt}");
        assert!(prompt.to_string().contains(&evidence_uri), "{prompt}");
        reply.send_plan(tool_response("Read", json!({"path":"result.txt"})));
        let (tool, reply) = model_b.next().await?;
        assert!(tool.to_string().contains(TOOL_MARKER), "{tool}");
        reply.reply_text("Review completed on B.");
        quiescent_message(client_b, &worker, &receipt["messageId"]).await?;
        let worker_transcript = call(client_b, "agent", "sessionRead", json!({"sessionId":worker})).await?;
        let items = worker_transcript["transcript"]["items"].as_array().unwrap();
        assert_eq!(items.iter().filter(|item| item["role"] == "user").count(), 1, "{worker_transcript}");
        let result_path = items.iter().find_map(|item| item["resultPath"].as_str()).ok_or("tool result URI missing")?;
        let path = result_path.replacen("maka://session/", &format!("maka://root/{root_b}/session/"), 1);
        read_round(client_a, &mut model_a, &caller, path, TOOL_MARKER).await?;

        loop {
            let history = room_history(client_a).await?;
            if history["page"]["items"].as_array().unwrap().iter().any(|post| {
                post["replyTo"] == posted["messageId"]
                    && post["author"]["rootId"] == root_b
                    && post["content"]["text"].as_str().is_some_and(|text| text.contains("completed message"))
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        routes.disconnect(&root_b).await?;
        let stopped = b.finish().await;
        assert!(stopped.is_empty(), "{stopped:?}");
        routes.disconnect(&root_a).await?;
        read_round(client_a, &mut model_a, &caller, evidence_uri, std::str::from_utf8(EVIDENCE)?.trim_end()).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    })).catch_unwind().await;

    for rig in [&mut a, &mut b] {
        if rig.serving.is_none() {
            continue;
        }
        let cleanup = rig.finish().await;
        assert!(cleanup.is_empty(), "{cleanup:?}");
    }
    model_a.server.shutdown().await;
    model_b.server.shutdown().await;
    match outcome {
        Ok(result) => result?,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
