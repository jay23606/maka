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

use crate::RootId;
use maka_remote_pairing::{PairingError, RelayEndpoint, parse_peer_id};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ServerPeerId(String);

impl ServerPeerId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ServerPeerId {
    type Error = PairingError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        parse_peer_id(&value)?;
        Ok(Self(value))
    }
}

impl From<ServerPeerId> for String {
    fn from(id: ServerPeerId) -> Self {
        id.0
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerHostEntry {
    pub root_id: RootId,
    pub peer_id: ServerPeerId,
    pub display_name: String,
    pub relay_urls: Vec<RelayEndpoint>,
    pub capabilities: Vec<String>,
    pub last_heartbeat_at_ms: Option<u64>,
    pub joined_at_ms: u64,
    pub revision: u64,
    pub online: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ServerDeviceRole {
    Device,
    Control,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerDeviceEntry {
    pub peer_id: ServerPeerId,
    pub display_name: String,
    pub role: ServerDeviceRole,
    pub joined_at_ms: u64,
    pub revision: u64,
}

/// The directory and heartbeat report revoked device IDs as JSON strings.
pub type RevokedPeer = ServerPeerId;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerDirectorySnapshot {
    pub directory_revision: u64,
    pub hosts: Vec<ServerHostEntry>,
    pub authorized_devices: Vec<ServerDeviceEntry>,
    pub revoked_peers: Vec<RevokedPeer>,
    pub relay_auth_token: Option<String>,
}
