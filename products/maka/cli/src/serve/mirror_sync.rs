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

mod project;

use crate::{application::ProductHost, server::Membership};
use maka_agent_api::{contract::HistoryPage, session::StoredSessionConfiguration};
use maka_agent_facts::{
    durable::RunOwner,
    interaction::InteractionRequest,
    room::{RoomAuthor, RoomPosition},
};
use maka_agent_ports::session::history::{HistoryField, Position as HistoryPosition};
use maka_agent_state::{
    interactions::InteractionsStore,
    room::RoomStore,
    session_catalog::{Filter, Position, Record, SessionCatalog, SideQuestions},
    session_history::SessionHistory,
};
use maka_event_log::{
    projects::ProjectRecord,
    root_store::{DataWriter, RootStore},
    sessions::{CatalogFilter, CatalogScope},
};
use maka_host_runtime::{
    HostError,
    application::{host::Client, transport::Reply},
    storage::instance_prefix,
};
use maka_remote_transport::maka_server::{
    MakaServerClient, MirrorActivity, MirrorApproval, MirrorApprovals, MirrorDelta, MirrorHistory,
    MirrorMessage, MirrorMessagePart, MirrorProject, MirrorPush, MirrorPushed, MirrorSession,
    MirrorSessionKind,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SYNC_INTERVAL: Duration = Duration::from_secs(2);
const PROJECT_REFRESH: Duration = Duration::from_secs(30);
const ENDPOINT: &str = maka_agent_api::EXPORT;
const BODY_PART_BYTES: usize = 64 * 1024;
const PUSH_PARTS: usize = 8;

#[derive(Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Settings {
    #[serde(default)]
    disabled: bool,
    #[serde(default)]
    excluded_session_ids: BTreeSet<String>,
    #[serde(default)]
    project_groups: BTreeMap<String, String>,
}

impl Settings {
    async fn read(path: &Path) -> Result<Self, HostError> {
        match tokio::fs::read(path).await {
            Ok(data) => Ok(serde_json::from_slice(&data)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.into()),
        }
    }

    fn permits(&self, id: &str, configuration: &StoredSessionConfiguration) -> bool {
        !self.disabled
            && !configuration.incognito
            && !configuration
                .labels
                .iter()
                .any(|label| label == "mirror:off")
            && !self.excluded_session_ids.contains(id)
    }
}

pub(super) async fn run(
    product: &ProductHost,
    socket: &Path,
    client: &MakaServerClient,
    membership: &Membership,
    stop: &CancellationToken,
) {
    let settings_path = product
        .host
        .root_owner()
        .canonical_path()
        .join("mirror.json");
    let mut source = None;
    let mut publisher = Publisher {
        client,
        token: &membership.host_token,
        cursor: None,
        projects: BTreeMap::new(),
        sessions: BTreeMap::new(),
        settings: None,
        project_refresh: Instant::now(),
        catalog_dirty: true,
        project_records: Vec::new(),
    };
    let mut delay = SYNC_INTERVAL;
    loop {
        let result = stop
            .run_until_cancelled(async {
                let settings = if membership.no_mirror {
                    Settings {
                        disabled: true,
                        ..Settings::default()
                    }
                } else {
                    Settings::read(&settings_path).await?
                };
                let status = publisher.reconcile().await?;
                if settings.disabled {
                    if status {
                        publisher.disable().await?;
                    }
                    source = None;
                    return Ok(());
                }
                if source.is_none() {
                    source = Some(Source::open(product, socket, &settings_path, stop).await?);
                }
                let source = source.as_mut().expect("opened mirror source");
                publisher.refresh(source, settings, status).await
            })
            .await;
        match result {
            None => return,
            Some(Ok(())) => delay = SYNC_INTERVAL,
            Some(Err(error)) => {
                log::debug!("Maka Server mirror sync deferred: {error}");
                delay = (delay * 2).min(Duration::from_secs(20));
            }
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
    }
}

struct Source<'a> {
    root: &'a RootStore,
    socket: &'a Path,
    epoch: Uuid,
    settings_path: &'a Path,
    data: DataWriter,
    owner: RunOwner,
    prefix: String,
    catalog: SessionCatalog,
    changes: watch::Receiver<()>,
}

impl<'a> Source<'a> {
    async fn open(
        product: &'a ProductHost,
        socket: &'a Path,
        settings_path: &'a Path,
        stop: &CancellationToken,
    ) -> Result<Self, HostError> {
        let epoch = product.host.epoch();
        let mut client = Client::connect(socket, Some(epoch)).await?;
        let instance = client
            .catalogue()
            .select(ENDPOINT)?
            .description()
            .provider
            .clone();
        let source = client.source();
        let prefix = instance_prefix(&source.state_domain, source.deployment, &instance);
        let owner = RunOwner {
            deployment: source.deployment,
            namespace: instance,
        };
        client.close().await?;
        let data = product.store.data_writer()?;
        let catalog = SessionCatalog::new(data.clone(), owner.clone(), prefix.clone())?
            .with_cancellation(stop.clone());
        let changes = data.subscribe_changes()?;
        Ok(Self {
            root: &product.store,
            socket,
            epoch,
            settings_path,
            data,
            owner,
            prefix,
            catalog,
            changes,
        })
    }

    async fn catalog(
        &self,
        settings: &Settings,
    ) -> Result<BTreeMap<String, CatalogSession>, HostError> {
        let scope = CatalogScope::IdPrefix(self.prefix.clone());
        let filter = Filter {
            base: CatalogFilter {
                roots_only: false,
                archived_only: false,
                include_archived: true,
            },
            needs_you_only: false,
            room: None,
            side: SideQuestions::Any,
        };
        let mut position = Position::Start;
        let mut revision = None;
        let mut sessions = BTreeMap::new();
        loop {
            let page = self
                .catalog
                .page(scope.clone(), revision, position, filter.clone(), 32)
                .await?;
            for record in page.sessions {
                let configuration = serde_json::from_value::<StoredSessionConfiguration>(
                    record.metadata.configuration.clone(),
                )?;
                if settings.permits(&record.metadata.id, &configuration) {
                    let item = CatalogSession::new(record, configuration)?;
                    sessions.insert(item.session.session_id.clone(), item);
                }
            }
            let Some(next) = page.next_cursor else {
                return Ok(sessions);
            };
            position = Position::After(next);
            revision = Some(page.revision);
        }
    }

    async fn permits(&self, id: &str) -> Result<bool, HostError> {
        let settings = Settings::read(self.settings_path).await?;
        let metadata = self
            .root
            .get_session::<StoredSessionConfiguration>(id)
            .await?;
        Ok(metadata.is_some_and(|metadata| settings.permits(id, &metadata.configuration)))
    }
}

struct CatalogSession {
    session: MirrorSession,
    revision: u64,
    tail: Option<String>,
}

impl CatalogSession {
    fn new(record: Record, configuration: StoredSessionConfiguration) -> Result<Self, HostError> {
        let metadata = record.metadata;
        let binding = metadata
            .workspace_binding
            .ok_or("Agent session has no workspace binding")?;
        let workspace =
            serde_json::from_value::<maka_agent_api::contract::Workspace>(binding.workspace)?;
        let activity = if record.status.pending_interaction_since.is_some() {
            MirrorActivity::Waiting
        } else if record.status.working {
            MirrorActivity::Working
        } else {
            MirrorActivity::Idle
        };
        let updated_at_ms = record
            .last_message
            .as_ref()
            .map_or(metadata.updated_at, |message| {
                metadata.updated_at.max(message.recorded_at)
            });
        Ok(Self {
            session: MirrorSession {
                session_id: metadata.id,
                project_id: workspace.project_id.map(|id| id.to_string()),
                title: configuration.title,
                kind: if record.is_room {
                    MirrorSessionKind::Room
                } else {
                    MirrorSessionKind::Agent
                },
                activity,
                archived: metadata.archived,
                pending_approvals_count: 0,
                updated_at_ms,
            },
            revision: metadata.revision,
            tail: record.last_message.map(|message| message.tail_message_id),
        })
    }
}

struct KnownSession {
    item: CatalogSession,
    approvals_revision: Option<u64>,
    history: Option<HistoryState>,
}

struct HistoryState {
    fence: HistoryFence,
    pages: Vec<[u8; 32]>,
    count: u64,
}

#[derive(PartialEq)]
struct HistoryFence {
    through: u64,
    room_revision: Option<u64>,
}

struct Publisher<'a> {
    client: &'a MakaServerClient,
    token: &'a str,
    cursor: Option<Uuid>,
    projects: BTreeMap<String, Option<MirrorProject>>,
    sessions: BTreeMap<String, Option<KnownSession>>,
    settings: Option<Settings>,
    project_refresh: Instant,
    catalog_dirty: bool,
    project_records: Vec<ProjectRecord>,
}

impl Publisher<'_> {
    async fn reconcile(&mut self) -> Result<bool, HostError> {
        let status = self.client.mirror_sync(self.token, self.cursor).await?;
        if let Some(inventory) = status.inventory {
            self.cursor = status.cursor;
            self.projects = inventory
                .project_ids
                .into_iter()
                .map(|id| (id, None))
                .collect();
            self.sessions = inventory
                .session_ids
                .into_iter()
                .map(|id| (id, None))
                .collect();
            self.project_refresh = Instant::now();
            self.catalog_dirty = true;
        }
        Ok(status.mirror_enabled)
    }

    async fn send(&mut self, delta: MirrorDelta) -> Result<(), HostError> {
        let cursor = Uuid::new_v4();
        let reply = self
            .client
            .mirror_push(
                self.token,
                &MirrorPush::Update {
                    previous_cursor: self.cursor,
                    cursor,
                    delta: Box::new(delta),
                },
            )
            .await?;
        match reply {
            MirrorPushed::Applied { cursor: accepted } if accepted == cursor => {
                self.cursor = Some(accepted);
                Ok(())
            }
            MirrorPushed::CursorMismatch { .. } => Err("Maka Server mirror cursor changed".into()),
            _ => Err("unexpected Maka Server mirror push response".into()),
        }
    }

    async fn disable(&mut self) -> Result<(), HostError> {
        let reply = self
            .client
            .mirror_push(
                self.token,
                &MirrorPush::Disable {
                    previous_cursor: self.cursor,
                },
            )
            .await?;
        if !matches!(reply, MirrorPushed::Disabled) {
            return Err("unexpected Maka Server mirror disable response".into());
        }
        Ok(())
    }

    async fn refresh(
        &mut self,
        source: &mut Source<'_>,
        settings: Settings,
        enabled: bool,
    ) -> Result<(), HostError> {
        let settings_changed = self.settings.as_ref() != Some(&settings);
        let previous_cursor = self.cursor;
        let data_changed = source.changes.has_changed()?;
        if data_changed {
            source.changes.borrow_and_update();
        }
        self.catalog_dirty |= data_changed || settings_changed || !enabled;
        let mut sessions = None;
        if self.catalog_dirty {
            let excluded = self
                .sessions
                .keys()
                .filter(|id| settings.excluded_session_ids.contains(*id))
                .cloned()
                .collect::<Vec<_>>();
            self.remove_sessions(&excluded).await?;
            let current = source.catalog(&settings).await?;
            let removed: Vec<_> = self
                .sessions
                .keys()
                .filter(|id| !current.contains_key(*id))
                .cloned()
                .collect();
            self.remove_sessions(&removed).await?;
            sessions = Some(current);
        }
        let refresh_projects = self.project_refresh <= Instant::now() || settings_changed;
        if refresh_projects || self.catalog_dirty {
            let records = source
                .root
                .projects_with_identity_prefix(&format!("{}project:", source.prefix))
                .await?;
            if refresh_projects || self.project_records != records {
                self.refresh_projects(&records, &source.prefix, &settings)
                    .await?;
                self.project_records = records;
                self.project_refresh = Instant::now() + PROJECT_REFRESH;
            }
        }
        if let Some(sessions) = sessions {
            for (_, item) in sessions {
                self.refresh_session(source, item).await?;
            }
            self.catalog_dirty = false;
        }
        if self.cursor.is_none() || !enabled && self.cursor == previous_cursor {
            self.send(MirrorDelta::default()).await?;
        }
        self.settings = Some(settings);
        Ok(())
    }

    async fn refresh_projects(
        &mut self,
        records: &[ProjectRecord],
        prefix: &str,
        settings: &Settings,
    ) -> Result<(), HostError> {
        let current = project::collect(records, prefix, &settings.project_groups).await?;
        let removed: Vec<_> = self
            .projects
            .keys()
            .filter(|id| !current.contains_key(*id))
            .cloned()
            .collect();
        for ids in removed.chunks(128) {
            self.send(MirrorDelta {
                removed_project_ids: ids.to_vec(),
                ..Default::default()
            })
            .await?;
            for id in ids {
                self.projects.remove(id);
            }
        }
        let changed: Vec<_> = current
            .into_values()
            .filter(|project| {
                self.projects
                    .get(&project.project_id)
                    .and_then(Option::as_ref)
                    != Some(project)
            })
            .collect();
        for projects in changed.chunks(32) {
            self.send(MirrorDelta {
                projects: projects.to_vec(),
                ..Default::default()
            })
            .await?;
            self.projects.extend(
                projects
                    .iter()
                    .map(|project| (project.project_id.clone(), Some(project.clone()))),
            );
        }
        Ok(())
    }

    async fn refresh_session(
        &mut self,
        source: &Source<'_>,
        mut item: CatalogSession,
    ) -> Result<(), HostError> {
        let id = item.session.session_id.clone();
        // Retain the old read fences if a local read or push fails.
        let old = self.sessions.get_mut(&id).and_then(Option::take);
        match self.update_session(source, &mut item, old.as_ref()).await {
            Ok(Some((history, approvals_revision))) => {
                let history = history.or_else(|| old.and_then(|known| known.history));
                self.sessions.insert(
                    id,
                    Some(KnownSession {
                        item,
                        approvals_revision,
                        history,
                    }),
                );
                Ok(())
            }
            Ok(None) => {
                self.sessions.remove(&id);
                self.catalog_dirty = true;
                Ok(())
            }
            Err(error) => {
                self.sessions.insert(id, old);
                Err(error)
            }
        }
    }

    async fn update_session(
        &mut self,
        source: &Source<'_>,
        item: &mut CatalogSession,
        old: Option<&KnownSession>,
    ) -> Result<Option<(Option<HistoryState>, Option<u64>)>, HostError> {
        let id = &item.session.session_id;
        let previous_approvals = old.and_then(|known| known.approvals_revision);
        let (approvals_revision, approvals) = if old.is_none()
            || item.session.activity == MirrorActivity::Waiting
            || old.is_some_and(|known| known.item.session.pending_approvals_count != 0)
        {
            approvals(source, id, previous_approvals).await?
        } else {
            (None, None)
        };
        item.session.pending_approvals_count = match &approvals {
            Some(snapshot) => snapshot.entries.len().try_into()?,
            None => old.map_or(0, |known| known.item.session.pending_approvals_count),
        };
        let needs_metadata = old.is_none_or(|known| known.item.session != item.session);
        let needs_history = old.is_none_or(|known| {
            known.history.is_none()
                || item.session.kind == MirrorSessionKind::Room
                || item.session.activity == MirrorActivity::Working
                || known.item.session.activity == MirrorActivity::Working
                || item.revision != known.item.revision
                || item.tail != known.item.tail
                || item.session.updated_at_ms != known.item.session.updated_at_ms
        });
        if !needs_metadata && !needs_history && approvals.is_none() {
            return Ok(Some((None, approvals_revision)));
        }
        if !source.permits(id).await? {
            self.remove_session(id).await?;
            return Ok(None);
        }
        if needs_metadata || approvals.is_some() {
            self.send(MirrorDelta {
                sessions: needs_metadata
                    .then(|| item.session.clone())
                    .into_iter()
                    .collect(),
                approvals,
                ..Default::default()
            })
            .await?;
        }
        let history = if needs_history {
            let previous = old.and_then(|known| known.history.as_ref());
            match self.history(source, &item.session, previous).await? {
                HistoryUpdate::Published(state) => Some(state),
                HistoryUpdate::Unchanged => None,
                HistoryUpdate::Excluded => {
                    self.remove_session(id).await?;
                    return Ok(None);
                }
            }
        } else {
            None
        };
        Ok(Some((history, approvals_revision)))
    }

    async fn remove_session(&mut self, id: &str) -> Result<(), HostError> {
        self.send(MirrorDelta {
            removed_session_ids: vec![id.to_owned()],
            ..Default::default()
        })
        .await
    }

    async fn remove_sessions(&mut self, removed: &[String]) -> Result<(), HostError> {
        for ids in removed.chunks(128) {
            self.send(MirrorDelta {
                removed_session_ids: ids.to_vec(),
                ..Default::default()
            })
            .await?;
            for id in ids {
                self.sessions.remove(id);
            }
        }
        Ok(())
    }

    async fn history(
        &mut self,
        source: &Source<'_>,
        session: &MirrorSession,
        old: Option<&HistoryState>,
    ) -> Result<HistoryUpdate, HostError> {
        let id = &session.session_id;
        let rooms = RoomStore::new(source.data.clone(), source.owner.clone());
        let fence = match session.kind {
            MirrorSessionKind::Agent => {
                let through =
                    SessionHistory::new(source.data.clone(), source.owner.clone(), id.clone())
                        .capture()
                        .await?
                        .through_sequence;
                HistoryFence {
                    through,
                    room_revision: None,
                }
            }
            MirrorSessionKind::Room => {
                let (through, room_revision) = rooms.watch_watermark(id).await?;
                HistoryFence {
                    through,
                    room_revision: Some(room_revision),
                }
            }
        };
        if old.is_some_and(|history| history.fence == fence) {
            return Ok(HistoryUpdate::Unchanged);
        }
        let through = fence.through;
        let mut state = HistoryState {
            fence,
            pages: Vec::new(),
            count: 0,
        };
        match session.kind {
            MirrorSessionKind::Room => {
                let mut pos = RoomPosition::Start;
                loop {
                    let page = rooms.page(id.clone(), Some(through), pos, 8).await?;
                    let rows = page
                        .items
                        .into_iter()
                        .filter(|message| message.deleted_at.is_none())
                        .map(|message| {
                            let role = match message.author {
                                RoomAuthor::Human => "user",
                                RoomAuthor::Session { .. } => "assistant",
                            };
                            let body = message.content.display_text.unwrap_or(message.content.text);
                            Ok(MirrorMessagePart {
                                message: MirrorMessage {
                                    message_id: message.id,
                                    sequence: message.sequence,
                                    role: role.to_owned(),
                                    body_text: body,
                                    created_at_ms: Some(message.at),
                                },
                                offset: 0,
                            })
                        });
                    if !self.history_page(source, id, &mut state, rows, old).await? {
                        return Ok(HistoryUpdate::Excluded);
                    }
                    let Some(after) = page.after else { break };
                    pos = RoomPosition::After { message_id: after };
                }
            }
            MirrorSessionKind::Agent => {
                let mut client = Client::connect(source.socket, Some(source.epoch)).await?;
                let history = async {
                    let mut pos = HistoryPosition::Start;
                    loop {
                        let page: HistoryPage = query(
                            &client,
                            "history",
                            json!({
                                "sessionId": id, "through": through, "position": pos,
                                "view": "text", "includeThinking": false,
                            }),
                        )
                        .await?;
                        let HistoryPage::Ready { chunks, after, .. } = page else {
                            return Err("unexpected Agent history page".into());
                        };
                        let rows = chunks
                            .into_iter()
                            .filter(|chunk| chunk.field == HistoryField::Body)
                            .map(|chunk| {
                                let message_id = match chunk.message_id {
                                    Some(id) => id,
                                    None => serde_json::to_string(&chunk.position)?,
                                };
                                Ok(MirrorMessagePart {
                                    message: MirrorMessage {
                                        message_id,
                                        sequence: 0,
                                        role: role(chunk.role).to_owned(),
                                        body_text: chunk.text,
                                        created_at_ms: chunk.timestamp,
                                    },
                                    offset: chunk.offset,
                                })
                            });
                        if !self.history_page(source, id, &mut state, rows, old).await? {
                            return Ok(false);
                        }
                        let Some(cursor) = after else { break };
                        pos = HistoryPosition::After { cursor };
                    }
                    Ok::<_, HostError>(true)
                }
                .await;
                let closed = client.close().await;
                if !history? {
                    closed?;
                    return Ok(HistoryUpdate::Excluded);
                }
                closed?;
            }
        }
        if old.is_none_or(|old| old.count > state.count) {
            if !source.permits(id).await? {
                return Ok(HistoryUpdate::Excluded);
            }
            self.send(MirrorDelta {
                history: Some(MirrorHistory {
                    session_id: id.clone(),
                    messages: Vec::new(),
                    truncate_after: Some(state.count),
                }),
                ..Default::default()
            })
            .await?;
        }
        Ok(HistoryUpdate::Published(state))
    }

    async fn history_page(
        &mut self,
        source: &Source<'_>,
        id: &str,
        state: &mut HistoryState,
        rows: impl Iterator<Item = Result<MirrorMessagePart, serde_json::Error>>,
        old: Option<&HistoryState>,
    ) -> Result<bool, HostError> {
        let mut messages = Vec::new();
        for part in rows {
            let mut part = part?;
            if part.message.body_text.len() <= BODY_PART_BYTES {
                messages.push(part);
                continue;
            }
            let body = std::mem::take(&mut part.message.body_text);
            let mut offset = 0;
            while offset < body.len() {
                let end = body.floor_char_boundary((offset + BODY_PART_BYTES).min(body.len()));
                messages.push(MirrorMessagePart {
                    message: MirrorMessage {
                        message_id: part.message.message_id.clone(),
                        sequence: 0,
                        role: part.message.role.clone(),
                        body_text: body[offset..end].to_owned(),
                        created_at_ms: part.message.created_at_ms,
                    },
                    offset: part.offset + offset as u64,
                });
                offset = end;
            }
        }
        if messages.is_empty() {
            return Ok(true);
        }
        let mut messages = messages.into_iter();
        loop {
            let mut batch: Vec<_> = messages.by_ref().take(PUSH_PARTS).collect();
            if batch.is_empty() {
                return Ok(true);
            }
            for part in &mut batch {
                state.count += 1;
                part.message.sequence = state.count;
            }
            let digest = Sha256::digest(serde_json::to_vec(&batch)?).into();
            let unchanged =
                old.and_then(|history| history.pages.get(state.pages.len())) == Some(&digest);
            if !unchanged {
                if !source.permits(id).await? {
                    return Ok(false);
                }
                self.send(MirrorDelta {
                    history: Some(MirrorHistory {
                        session_id: id.to_owned(),
                        messages: batch,
                        truncate_after: None,
                    }),
                    ..Default::default()
                })
                .await?;
            }
            state.pages.push(digest);
        }
    }
}

enum HistoryUpdate {
    Unchanged,
    Published(HistoryState),
    Excluded,
}

async fn approvals(
    source: &Source<'_>,
    id: &str,
    previous: Option<u64>,
) -> Result<(Option<u64>, Option<MirrorApprovals>), HostError> {
    let store = InteractionsStore::new(source.data.clone());
    let mut page = store.pending(id).await?;
    let revision = page.revision;
    if previous == Some(revision) {
        return Ok((previous, None));
    }
    let mut entries = Vec::new();
    loop {
        entries.extend(page.records.into_iter().filter_map(|record| {
            let summary = match record.request {
                InteractionRequest::SessionApproval { .. } => "Session approval".to_owned(),
                InteractionRequest::ServiceApproval {
                    service, method, ..
                } => format!("Approve {service}.{method}"),
                InteractionRequest::Permissions { .. } => "Workspace permissions".to_owned(),
                InteractionRequest::ClientCapability { target, .. } => {
                    format!("Approve {}", target.tool_name)
                }
                InteractionRequest::ComputerApp { display, .. } => {
                    format!("Approve access to {}", display.name)
                }
                InteractionRequest::SystemPermission { application, .. } => {
                    format!("System permissions for {application}")
                }
                InteractionRequest::Question { .. } | InteractionRequest::Form { .. } => {
                    return None;
                }
            };
            Some(MirrorApproval {
                request_id: record.request_id,
                summary,
                created_at_ms: record.created_at,
            })
        }));
        let Some(after) = page.next else { break };
        page = store.pending_page(id, Some(after), 256).await?;
        if page.revision != revision {
            return Err(format!(
                "pending approvals changed from revision {revision} to {}",
                page.revision
            )
            .into());
        }
    }
    Ok((
        Some(revision),
        Some(MirrorApprovals {
            session_id: id.to_owned(),
            entries,
        }),
    ))
}

fn role(role: maka_agent_ports::session::history::Role) -> &'static str {
    use maka_agent_ports::session::history::Role::*;
    match role {
        System => "system",
        Context => "context",
        Tool => "tool",
        Compaction => "compaction",
        Failure => "failure",
        User => "user",
        Assistant => "assistant",
        ToolCall => "tool_call",
        ToolResult => "tool_result",
    }
}

async fn query<T: DeserializeOwned>(
    client: &Client,
    method: &str,
    input: Value,
) -> Result<T, HostError> {
    let mut call = client
        .call(ENDPOINT, method.into(), input, Default::default())
        .await?;
    call.start().await?;
    match call.receive().await? {
        Reply::Finished { result, cleanup } => {
            cleanup?;
            Ok(serde_json::from_value(result?)?)
        }
        Reply::Aborted { reason, cleanup } => {
            cleanup?;
            Err(reason.into())
        }
        _ => {
            call.close().await?;
            Err(format!("unexpected reply for Agent {method}").into())
        }
    }
}
