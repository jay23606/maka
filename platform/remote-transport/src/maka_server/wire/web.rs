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

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{PeerId, RootId};

pub(in crate::maka_server) const WEB_HOST_CONTROL_PATH: &str = "/api/v1/web/hosts/control";
pub(in crate::maka_server) const WEB_HOST_STREAM_PATH: &str = "/api/v1/web/hosts/stream";
pub(in crate::maka_server) const WEB_HOST_UPGRADE: &str = "maka-host-stream";
pub const WEB_ADMIN_PEER: &str = "maka-server-web-admin";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WebTicketRequest {
    pub root_id: RootId,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebTicket {
    pub ticket: String,
    pub expires_in_secs: u64,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum WebPrincipal {
    Admin,
    Device { peer_id: PeerId },
}

impl WebPrincipal {
    pub fn peer_id(&self) -> &str {
        match self {
            Self::Admin => WEB_ADMIN_PEER,
            Self::Device { peer_id } => peer_id.as_str(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebStreamOffer {
    pub id: Uuid,
    pub principal: WebPrincipal,
}
