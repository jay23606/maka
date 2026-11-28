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

use maka_agent_api::preset::{
    PresetCreate, PresetRead, PresetResult, PresetSummary, PresetThinkingChange, PresetUpdate,
};
use maka_agent_facts::{
    configuration::{
        CatalogMutationResult, ConnectionCatalogEntryDraft, CreateCatalogConnectionInput,
        ModelSelection,
        policy::{MessagePredictionSettings, RuntimePolicyMutationResult},
    },
    execution::ThinkingLevel,
    language::LanguagePreference,
};
use maka_config::ConfigurationStore;
use maka_event_log::root::RootOwner;
use maka_host_runtime::{
    HostError,
    application::host::{Client, Host},
};
use maka_plugin_core::operation::{OperationCleanup, OperationOutcome, OperationResult, Receipt};
use maka_remote_transport::maka_server::{
    MakaServerClient, SharedConfig, SharedConfigSnapshot, SharedConnection, SharedSettings,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;

use super::super::mirror_sync::query;

const DISABLED: &str = "shared-config.disabled";
const ADOPTED: &str = "shared-config.json";
const INTERVAL: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Adopted {
    server_url: String,
    adopted_revision: u64,
    config: SharedConfig,
}

pub(crate) async fn set_enabled(owner: &RootOwner, enabled: bool) -> Result<(), HostError> {
    let path = owner.canonical_path().join(DISABLED);
    if enabled {
        match tokio::fs::remove_file(path).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            result => Ok(result?),
        }
    } else {
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let file = tempfile::NamedTempFile::new_in(path.parent().expect("owned State Root"))?;
            file.as_file().sync_all()?;
            file.persist(path)?;
            Ok(())
        })
        .await??;
        Ok(())
    }
}

pub(super) async fn run(
    host: &Arc<Host>,
    socket: &Path,
    client: &MakaServerClient,
    token: &str,
    stop: &CancellationToken,
) {
    let root = host.root_owner();
    let initial = async {
        if tokio::fs::try_exists(root.canonical_path().join(DISABLED)).await? {
            return Ok(None);
        }
        let adopted: Option<Adopted> = read(&root.canonical_path().join(ADOPTED)).await?;
        Ok::<_, HostError>(Some(
            adopted
                .filter(|state| state.server_url == client.server_url())
                .map(|state| state.adopted_revision),
        ))
    }
    .await;
    let mut revision = match initial {
        Ok(Some(revision)) => revision,
        Ok(None) => return,
        Err(error) => {
            log::warn!("Could not read local shared configuration state: {error}");
            return;
        }
    };

    let mut delay = INTERVAL;
    loop {
        let Some(result) = stop
            .run_until_cancelled(client.latest_config(token, revision))
            .await
        else {
            return;
        };
        let result = match result {
            Ok(Some(snapshot)) => adopt(host, socket, client.server_url(), snapshot)
                .await
                .map(Some),
            other => other.map(|_| None),
        };
        match result {
            Ok(adopted) => {
                revision = adopted.or(revision);
                delay = INTERVAL;
            }
            Err(error) => {
                log::debug!("Maka Server shared configuration adoption deferred: {error}");
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
    }
}

async fn read<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, HostError> {
    match tokio::fs::read(path).await {
        Ok(data) => Ok(Some(serde_json::from_slice(&data)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn adopt(
    host: &Arc<Host>,
    socket: &Path,
    server_url: &str,
    snapshot: SharedConfigSnapshot,
) -> Result<u64, HostError> {
    // Decode portable values before touching any local data.
    let config = &snapshot.config;
    let preferences = Preferences::try_from(&config.settings)?;
    let templates = config
        .connection_templates
        .iter()
        .map(connection_draft)
        .collect::<Result<Vec<_>, _>>()?;
    let thinking = config
        .presets
        .iter()
        .map(|preset| decode_string::<ThinkingLevel>(&preset.thinking_level))
        .collect::<Result<Vec<_>, _>>()?;

    let owner = host.root_owner().clone();
    let store = ConfigurationStore::for_root(owner.clone()).await?;
    let result = async {
        if !templates.is_empty() || !config.presets.is_empty() {
            let mut client = Client::connect(socket, Some(host.epoch())).await?;
            let result: Result<(), HostError> = async {
                let connections = adopt_connections(&store, &client, templates).await?;
                if !config.presets.is_empty() {
                    adopt_presets(&client, config, &connections, thinking).await?;
                }
                Ok(())
            }
            .await;
            result.and(client.close().await.map_err(Into::into))?;
        }
        preferences.apply(&store).await
    }
    .await;
    let closed = store.close().await.map_err(HostError::from);
    result.and(closed)?;

    let revision = snapshot.revision;
    let adopted = Adopted {
        server_url: server_url.to_owned(),
        adopted_revision: revision,
        config: snapshot.config,
    };
    tokio::task::spawn_blocking(move || -> Result<(), HostError> {
        owner.validate_current()?;
        let dir = owner.canonical_path();
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(file.as_file_mut(), &adopted)?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist(dir.join(ADOPTED))?;
        #[cfg(unix)]
        std::fs::File::open(dir)?.sync_all()?;
        Ok(())
    })
    .await??;
    Ok(revision)
}

struct Preferences<'a> {
    language: Option<LanguagePreference>,
    predictions: Option<MessagePredictionSettings>,
    compaction_prompt: Option<&'a String>,
    display_name: Option<&'a String>,
}

fn decode_string<T: DeserializeOwned>(value: &Option<String>) -> Result<Option<T>, HostError> {
    value
        .as_ref()
        .map(|value| serde_json::from_value(Value::String(value.clone())))
        .transpose()
        .map_err(Into::into)
}

impl<'a> TryFrom<&'a SharedSettings> for Preferences<'a> {
    type Error = HostError;

    fn try_from(settings: &'a SharedSettings) -> Result<Self, HostError> {
        let predictions = settings
            .predictions
            .clone()
            .map(serde_json::from_value::<MessagePredictionSettings>)
            .transpose()?;
        if let Some(value) = &predictions {
            value.validate()?;
        }
        Ok(Self {
            language: decode_string(&settings.language)?,
            predictions,
            compaction_prompt: settings.compaction_prompt.as_ref(),
            display_name: settings.display_name.as_ref(),
        })
    }
}

impl Preferences<'_> {
    async fn apply(self, store: &ConfigurationStore) -> Result<(), HostError> {
        let mut current = store.runtime_policy().await?;
        if let Some(language) = self.language
            && current.policy.language.as_ref() != Some(&language)
        {
            current.revision = committed(store.set_language(current.revision, language).await?)?;
        }
        if let Some(predictions) = self.predictions
            && current.policy.predictions != predictions
        {
            current.revision = committed(
                store
                    .set_message_predictions(current.revision, predictions)
                    .await?,
            )?;
        }
        if let Some(prompt) = self.compaction_prompt
            && current.policy.compaction_prompt.as_ref() != Some(prompt)
        {
            current.revision = committed(
                store
                    .set_compaction_prompt(current.revision, Some(prompt.clone()))
                    .await?,
            )?;
        }
        if let Some(name) = self.display_name
            && current.policy.personalization.display_name != *name
        {
            current.policy.personalization.display_name.clone_from(name);
            committed(
                store
                    .set_personalization(current.revision, current.policy.personalization)
                    .await?,
            )?;
        }
        Ok(())
    }
}

fn committed(result: RuntimePolicyMutationResult) -> Result<u64, HostError> {
    match result {
        RuntimePolicyMutationResult::Committed { revision } => Ok(revision),
        _ => Err("local Settings changed during adoption".into()),
    }
}

fn connection_draft(template: &SharedConnection) -> Result<ConnectionCatalogEntryDraft, HostError> {
    let configuration = match &template.base_url {
        Some(base_url) => json!({"baseUrl": base_url}),
        None => json!({}),
    };
    Ok(ConnectionCatalogEntryDraft {
        slug: template.slug.clone(),
        name: template.name.clone(),
        provider: serde_json::from_value(serde_json::to_value(&template.provider)?)?,
        configuration,
        enabled: true,
        enabled_model_ids: template.enabled_model_ids.clone(),
        model_overrides: template
            .model_overrides
            .as_ref()
            .map(|overrides| serde_json::from_value(serde_json::to_value(overrides)?))
            .transpose()?,
        request_body_overlay: None,
    })
}

async fn adopt_connections(
    store: &ConfigurationStore,
    client: &Client,
    templates: Vec<ConnectionCatalogEntryDraft>,
) -> Result<BTreeMap<String, String>, HostError> {
    let catalog = store.connection_summaries().await?;
    let mut revision = catalog.revision;
    let mut connections: BTreeMap<_, _> = catalog
        .connections
        .into_iter()
        .map(|row| (row.slug, row.basis.connection_id))
        .collect();
    for template in templates {
        if connections.contains_key(&template.slug) {
            continue;
        }
        let slug = template.slug.clone();
        match mutate(
            client,
            "settings",
            "create",
            serde_json::to_value(CreateCatalogConnectionInput {
                expected_catalog_revision: revision,
                connection: template,
            })?,
        )
        .await?
        {
            CatalogMutationResult::Committed {
                catalog_revision,
                connection: Some(row),
            } => {
                revision = catalog_revision;
                connections.insert(slug, row.connection_id);
            }
            rejection => {
                return Err(format!(
                    "Settings rejected shared connection template {slug}: {rejection:?}"
                )
                .into());
            }
        }
    }
    Ok(connections)
}

async fn adopt_presets(
    client: &Client,
    config: &SharedConfig,
    connections: &BTreeMap<String, String>,
    thinking: Vec<Option<ThinkingLevel>>,
) -> Result<(), HostError> {
    let saved: Vec<PresetSummary> = query(client, "presets", json!({})).await?;
    let saved: BTreeMap<_, _> = saved
        .into_iter()
        .map(|preset| (preset.name.clone(), preset))
        .collect();
    for (preset, thinking_level) in config.presets.iter().zip(thinking) {
        let target = config
            .model_aliases
            .get(&preset.model_alias)
            .ok_or("shared preset model alias is missing")?;
        let connection_id = connections
            .get(&target.connection_slug)
            .ok_or("shared preset model alias refers to an unavailable local connection")?;
        let model = ModelSelection {
            connection_id: connection_id.clone(),
            model_id: target.model_id.clone(),
            service_tier: target.service_tier.clone(),
        };
        let result: PresetResult = if let Some(current) = saved.get(&preset.name) {
            let detail: Option<maka_agent_api::preset::PresetDetail> = query(
                client,
                "preset",
                serde_json::to_value(PresetRead {
                    id: current.id.clone(),
                })?,
            )
            .await?;
            let current = detail.ok_or("local preset changed during adoption")?.preset;
            let model = (current.model != model).then_some(model);
            let thinking_level = (current.thinking_level != thinking_level).then(|| {
                thinking_level.map_or(PresetThinkingChange::Default, |value| {
                    PresetThinkingChange::Set { value }
                })
            });
            let description =
                (current.description != preset.description).then(|| preset.description.clone());
            let instruction =
                (current.instruction != preset.instruction).then(|| preset.instruction.clone());
            let enabled = (current.enabled != preset.enabled).then_some(preset.enabled);
            if model.is_none()
                && thinking_level.is_none()
                && description.is_none()
                && instruction.is_none()
                && enabled.is_none()
            {
                continue;
            }
            mutate(
                client,
                maka_agent_api::EXPORT,
                "updatePreset",
                serde_json::to_value(PresetUpdate {
                    id: current.id,
                    expected_revision: current.revision,
                    name: None,
                    description,
                    instruction,
                    model,
                    thinking_level,
                    enabled,
                })?,
            )
            .await?
        } else {
            mutate(
                client,
                maka_agent_api::EXPORT,
                "createPreset",
                serde_json::to_value(PresetCreate {
                    name: preset.name.clone(),
                    description: preset.description.clone(),
                    instruction: preset.instruction.clone(),
                    model,
                    thinking_level,
                    enabled: preset.enabled,
                })?,
            )
            .await?
        };
        if !matches!(result, PresetResult::Saved { .. }) {
            return Err(format!("Agent rejected shared preset: {result:?}").into());
        }
    }
    Ok(())
}

async fn mutate<T: DeserializeOwned>(
    client: &Client,
    endpoint: &str,
    method: &str,
    input: Value,
) -> Result<T, HostError> {
    use maka_host_runtime::application::transport::Reply;

    let mut call = client
        .call(endpoint, method.into(), input, Default::default())
        .await?;
    call.start().await?;
    match call.receive().await? {
        Reply::Prepared { .. } => {}
        Reply::Aborted { reason, cleanup } => {
            cleanup?;
            return Err(reason.into());
        }
        _ => {
            call.close().await?;
            return Err("unexpected shared configuration mutation preparation".into());
        }
    }
    match call.confirm(Value::Null).await? {
        Reply::Mutation { reply, cleanup } => {
            cleanup?;
            match reply.receipt {
                Receipt::Recorded {
                    outcome: OperationOutcome::Returned { result },
                    cleanup: OperationCleanup::Confirmed,
                } => match result {
                    OperationResult::Success { value } => Ok(serde_json::from_value(value)?),
                    OperationResult::Failure { diagnostic } => Err(diagnostic.into()),
                },
                _ => Err("shared configuration mutation outcome is unconfirmed".into()),
            }
        }
        Reply::Aborted { reason, cleanup } => {
            cleanup?;
            Err(reason.into())
        }
        _ => {
            call.close().await?;
            Err("unexpected shared configuration mutation reply".into())
        }
    }
}
