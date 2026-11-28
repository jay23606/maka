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
    io::{self, Write},
    path::{Path, PathBuf},
};

const FILE: &str = "maka-server.json";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Membership {
    root_id: RootId,
    pub(super) peer_id: PeerId,
    pub(crate) server_url: String,
    pub(crate) host_token: String,
    pub(crate) relay_urls: Vec<RelayEndpoint>,
    pub(crate) relay_auth_token: Option<String>,
    trust: Trust,
}

#[derive(Serialize, Deserialize)]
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
    owner: &RootOwner,
    client: &MakaServerClient,
    trust: TlsTrust,
    invite: &str,
    name: String,
) -> Result<Membership, HostError> {
    let (root_id, identity) = identity(owner).await?;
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
    save(
        owner,
        root_id,
        peer_id.try_into()?,
        client.server_url(),
        trust,
        joined,
    )
    .await
}

pub(super) async fn join_local(
    owner: &RootOwner,
    server: &MakaServer,
    server_url: &str,
    trust: TlsTrust,
) -> Result<(), HostError> {
    let (root_id, identity) = identity(owner).await?;
    let peer_id = identity.public_key().to_string();
    if let Some(existing) = Membership::load(owner.canonical_path().to_owned()).await? {
        existing.verify_identity(root_id.as_str(), &peer_id)?;
        if existing.server_url != server_url {
            return Err("this State Root has already joined a different Maka Server".into());
        }
        return Ok(());
    }
    let joined = server
        .join_local_host(
            &identity,
            root_id.clone(),
            root_name(owner.canonical_path()),
        )
        .await?;
    save(
        owner,
        root_id,
        peer_id.try_into()?,
        server_url,
        trust,
        joined,
    )
    .await?;
    Ok(())
}

async fn save(
    owner: &RootOwner,
    root_id: RootId,
    peer_id: PeerId,
    server_url: &str,
    trust: TlsTrust,
    joined: HostJoined,
) -> Result<Membership, HostError> {
    owner.validate_current()?;
    let membership = Membership {
        root_id,
        peer_id,
        server_url: server_url.to_owned(),
        host_token: joined.host_token,
        relay_urls: joined.relay_urls,
        relay_auth_token: joined.directory.relay_auth_token,
        trust: trust.into(),
    };
    let root = owner.canonical_path().to_owned();
    let data = serde_json::to_vec(&membership)?;
    tokio::task::spawn_blocking(move || -> io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&root)?;
        file.write_all(&data)?;
        file.as_file().sync_all()?;
        file.persist(root.join(FILE))?;
        #[cfg(unix)]
        std::fs::File::open(root)?.sync_all()?;
        Ok(())
    })
    .await??;
    Ok(membership)
}
