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

use maka_event_log::root::RootOwner;
use maka_host_runtime::HostError;
use maka_remote_pairing::{DeviceIdentity, HOST_IDENTITY_FILE, RelayEndpoint};
use maka_remote_transport::{
    Relay, TlsTrust,
    maka_server::{HostJoined, MakaServer, MakaServerClient, PeerId, RootId},
};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Borrow,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

const FILE: &str = "maka-server.json";
const LEGACY_CONFIG_OPTOUT: &str = "shared-config.disabled";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Membership {
    pub(super) root_id: RootId,
    pub(super) peer_id: PeerId,
    pub(crate) server_url: String,
    pub(crate) host_token: String,
    pub(crate) relay_urls: Vec<RelayEndpoint>,
    pub(crate) relay_auth_token: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) no_mirror: bool,
    #[serde(default)]
    no_config_sync: Option<bool>,
    trust: Trust,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Trust {
    System,
    CaDer(Vec<u8>),
    LeafSha256([u8; 32]),
}

impl From<TlsTrust> for Trust {
    fn from(value: TlsTrust) -> Self {
        match value {
            TlsTrust::System => Self::System,
            TlsTrust::CaDer(cert) => Self::CaDer(cert),
            TlsTrust::LeafSha256(pin) => Self::LeafSha256(pin),
        }
    }
}

impl Membership {
    pub(crate) async fn load(root: PathBuf) -> Result<Option<Self>, HostError> {
        let data = match tokio::fs::read(root.join(FILE)).await {
            Ok(data) => data,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(Some(serde_json::from_slice(&data)?))
    }

    pub(crate) async fn config_sync_enabled(
        &mut self,
        owner: Arc<RootOwner>,
    ) -> Result<bool, HostError> {
        let legacy = owner.canonical_path().join(LEGACY_CONFIG_OPTOUT);
        let legacy_disabled = tokio::fs::try_exists(&legacy).await?;
        let disabled = self.no_config_sync.unwrap_or(legacy_disabled);
        if legacy_disabled {
            if self.no_config_sync.is_none() {
                self.no_config_sync = Some(disabled);
                self.persist(owner).await?;
            }
            tokio::fs::remove_file(legacy).await?;
        }
        Ok(!disabled)
    }

    pub(crate) fn client(&self) -> Result<MakaServerClient, HostError> {
        MakaServerClient::new(
            &self.server_url,
            match &self.trust {
                Trust::System => TlsTrust::System,
                Trust::CaDer(cert) => TlsTrust::CaDer(cert.clone()),
                Trust::LeafSha256(pin) => TlsTrust::LeafSha256(*pin),
            },
        )
    }

    pub(crate) fn relays(&self) -> Result<Vec<Relay>, HostError> {
        self.relay_urls
            .iter()
            .map(|endpoint| {
                let mut endpoint = endpoint.clone();
                let mut ca = None;
                if endpoint.cert_sha256.is_none() && endpoint.url.starts_with("https://") {
                    match &self.trust {
                        Trust::CaDer(cert) => ca = Some(cert.clone()),
                        Trust::LeafSha256(pin) => endpoint.cert_sha256 = Some(hex::encode(pin)),
                        Trust::System => {}
                    }
                }
                Relay::new(&endpoint, ca, self.relay_auth_token.clone())
            })
            .collect()
    }

    pub(crate) async fn refresh_relays(
        &mut self,
        owner: Arc<RootOwner>,
        relay_urls: Vec<RelayEndpoint>,
        relay_auth_token: Option<String>,
    ) -> Result<bool, HostError> {
        if self.relay_urls == relay_urls && self.relay_auth_token == relay_auth_token {
            return Ok(false);
        }
        let updated = Self {
            relay_urls,
            relay_auth_token,
            ..self.clone()
        };
        updated.relays()?;
        updated.persist(owner).await?;
        *self = updated;
        Ok(true)
    }

    async fn persist<T: Borrow<RootOwner> + Send + 'static>(
        &self,
        owner: T,
    ) -> Result<T, HostError> {
        let data = serde_json::to_vec(self)?;
        Ok(tokio::task::spawn_blocking(move || -> io::Result<T> {
            let root = owner.borrow();
            root.validate_current()?;
            let dir = root.canonical_path();
            let mut file = tempfile::NamedTempFile::new_in(dir)?;
            file.write_all(&data)?;
            file.as_file().sync_all()?;
            file.persist(dir.join(FILE))?;
            #[cfg(unix)]
            std::fs::File::open(dir)?.sync_all()?;
            Ok(owner)
        })
        .await??)
    }

    pub(crate) fn verify_identity(&self, root_id: &str, peer_id: &str) -> Result<(), HostError> {
        if self.root_id.as_str() != root_id || self.peer_id.as_str() != peer_id {
            return Err("Maka Server membership belongs to another Host identity".into());
        }
        Ok(())
    }
}

async fn identity(owner: &RootOwner) -> Result<(RootId, DeviceIdentity), HostError> {
    let path = owner.canonical_path().join(HOST_IDENTITY_FILE);
    let identity =
        tokio::task::spawn_blocking(move || DeviceIdentity::load_or_create(&path)).await??;
    Ok((owner.root_id().to_owned().try_into()?, identity))
}

pub(super) fn root_name(path: &Path) -> String {
    path.file_name().map_or_else(
        || "Maka Host".into(),
        |name| name.to_string_lossy().into_owned(),
    )
}

pub(super) async fn join(
    owner: RootOwner,
    client: &MakaServerClient,
    trust: TlsTrust,
    invite: &str,
    name: String,
    no_mirror: bool,
    no_config_sync: bool,
) -> Result<Membership, HostError> {
    let (root_id, identity) = identity(&owner).await?;
    let peer_id = identity.public_key().to_string();
    if let Some(existing) = Membership::load(owner.canonical_path().to_owned()).await? {
        existing.verify_identity(root_id.as_str(), &peer_id)?;
        if existing.server_url != client.server_url() {
            return Err("this State Root has already joined a different Maka Server".into());
        }
    }
    let joined = client
        .join_host(invite, &identity, root_id.clone(), name)
        .await?;
    let mut membership = membership(
        root_id,
        peer_id.try_into()?,
        client.server_url(),
        trust,
        joined,
    );
    membership.no_mirror = no_mirror;
    membership.no_config_sync = Some(no_config_sync);
    membership.persist(owner).await?;
    if no_mirror {
        let cursor = client
            .mirror_sync(&membership.host_token, None)
            .await?
            .cursor;
        let reply = client
            .mirror_push(
                &membership.host_token,
                &maka_remote_transport::maka_server::MirrorPush::Disable {
                    previous_cursor: cursor,
                },
            )
            .await?;
        if !matches!(
            reply,
            maka_remote_transport::maka_server::MirrorPushed::Disabled
        ) {
            return Err("Maka Server did not disable the Host mirror".into());
        }
    }
    Ok(membership)
}

pub(super) async fn join_local(
    owner: RootOwner,
    server: &MakaServer,
    server_url: &str,
    trust: TlsTrust,
) -> Result<RootOwner, HostError> {
    let (root_id, identity) = identity(&owner).await?;
    let peer_id = identity.public_key().to_string();
    if let Some(existing) = Membership::load(owner.canonical_path().to_owned()).await? {
        existing.verify_identity(root_id.as_str(), &peer_id)?;
        if existing.server_url != server_url {
            return Err("this State Root has already joined a different Maka Server".into());
        }
        return Ok(owner);
    }
    let joined = server
        .join_local_host(
            &identity,
            root_id.clone(),
            root_name(owner.canonical_path()),
        )
        .await?;
    membership(root_id, peer_id.try_into()?, server_url, trust, joined)
        .persist(owner)
        .await
}

fn membership(
    root_id: RootId,
    peer_id: PeerId,
    server_url: &str,
    trust: TlsTrust,
    joined: HostJoined,
) -> Membership {
    Membership {
        root_id,
        peer_id,
        server_url: server_url.to_owned(),
        host_token: joined.host_token,
        relay_urls: joined.relay_urls,
        relay_auth_token: joined.directory.relay_auth_token,
        no_mirror: false,
        no_config_sync: Some(false),
        trust: trust.into(),
    }
}
