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

use super::{DbResult, Error, Principal, TokenHash, authenticate, peer_id};
use crate::maka_server::wire::{RootId, WebPrincipal};
use rusqlite::{Connection, OptionalExtension};

pub(in crate::maka_server) fn authorize(
    db: &Connection,
    token: TokenHash,
    root: &RootId,
) -> DbResult<WebPrincipal> {
    let principal = match authenticate(db, token)? {
        Principal::Admin => WebPrincipal::Admin,
        Principal::Host => return Err(Error::Forbidden),
        Principal::Device(_) => WebPrincipal::Device {
            peer_id: db.query_row(
                "SELECT peer_id FROM devices WHERE token_hash = ?1",
                [token.bytes()],
                |row| peer_id(row, 0),
            )?,
        },
    };
    db.query_row(
        "SELECT 1 FROM hosts WHERE root_id = ?1",
        [root.as_str()],
        |_| Ok(()),
    )
    .optional()?
    .ok_or(Error::Invalid("unknown Host rootId"))?;
    Ok(principal)
}
