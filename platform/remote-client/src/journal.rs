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

use crate::{RemoteClientError, RootId};
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params, types::Type};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    error::Error,
    fs::OpenOptions,
    path::Path,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum OperationState {
    Pending = 0,
    Uncertain = 1,
    Settled = 2,
    Failed = 3,
}

pub struct PendingOperation {
    pub op_id: Uuid,
    pub root_id: RootId,
    pub scope: String,
    pub endpoint: String,
    pub method: String,
    pub request_digest: String,
    pub payload_json: String,
    pub state: OperationState,
    pub reference_json: Option<String>,
    pub receipt_json: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

pub(crate) struct OperationRequest {
    pub op_id: Uuid,
    pub root_id: RootId,
    pub scope: String,
    pub endpoint: String,
    pub method: String,
    pub params: Value,
}

impl OperationRequest {
    fn digest(&self, payload_json: &str) -> Result<String, RemoteClientError> {
        let mut digest = Sha256::new();
        digest.update(serde_json::to_vec(&(
            &self.root_id,
            &self.scope,
            &self.endpoint,
            &self.method,
        ))?);
        digest.update(b"\n");
        digest.update(payload_json);
        Ok(hex::encode(digest.finalize()))
    }
}

pub(crate) enum JournalDispatch {
    Send(Value),
    Cached(OperationReceipt),
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(crate) enum OperationReceipt {
    Success(Value),
    Rejected(String),
    Cleanup {
        diagnostic: String,
        reference: Value,
        result: Result<Value, String>,
    },
}

impl OperationReceipt {
    pub(crate) fn from_result(
        result: Result<Value, RemoteClientError>,
    ) -> Result<Self, RemoteClientError> {
        match result {
            Ok(value) => Ok(Self::Success(value)),
            Err(RemoteClientError::HostRejected(diagnostic)) => Ok(Self::Rejected(diagnostic)),
            Err(RemoteClientError::MutationCleanup {
                diagnostic,
                reference,
                result,
            }) => {
                let result = match *result {
                    Ok(value) => Ok(value),
                    Err(RemoteClientError::HostRejected(error)) => Err(error),
                    Err(error) => {
                        return Err(RemoteClientError::MutationCleanup {
                            diagnostic,
                            reference,
                            result: Box::new(Err(error)),
                        });
                    }
                };
                Ok(Self::Cleanup {
                    diagnostic,
                    reference,
                    result,
                })
            }
            Err(error) => Err(error),
        }
    }

    fn state(&self) -> OperationState {
        match self {
            Self::Success(_) | Self::Cleanup { result: Ok(_), .. } => OperationState::Settled,
            Self::Rejected(_) | Self::Cleanup { result: Err(_), .. } => OperationState::Failed,
        }
    }

    pub(crate) fn into_result(self) -> Result<Value, RemoteClientError> {
        match self {
            Self::Success(value) => Ok(value),
            Self::Rejected(diagnostic) => Err(RemoteClientError::HostRejected(diagnostic)),
            Self::Cleanup {
                diagnostic,
                reference,
                result,
            } => Err(RemoteClientError::MutationCleanup {
                diagnostic,
                reference,
                result: Box::new(result.map_err(RemoteClientError::HostRejected)),
            }),
        }
    }
}

/// A client-owned SQLite file. Share a handle across routers using the same
/// journal. Database work runs on blocking threads and commits before sending.
#[derive(Clone)]
pub struct PendingOperationJournal {
    connection: Arc<Mutex<Connection>>,
}

const SCHEMA: &str = "
    CREATE TABLE pending_operations (
        op_id TEXT PRIMARY KEY NOT NULL,
        root_id TEXT NOT NULL,
        scope TEXT NOT NULL,
        endpoint TEXT NOT NULL,
        method TEXT NOT NULL,
        request_digest TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        state INTEGER NOT NULL CHECK (state IN (0, 1, 2, 3)),
        reference_json TEXT,
        receipt_json TEXT,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL,
        CHECK ((state IN (2, 3)) = (receipt_json IS NOT NULL))
    ) STRICT;
    CREATE INDEX unresolved_by_root ON pending_operations(root_id, created_at_ms, op_id)
        WHERE state IN (0, 1);
    PRAGMA user_version = 1;
";

const OPERATION_COLUMNS: &str = "op_id, root_id, scope, endpoint, method, request_digest,
    payload_json, state, reference_json, receipt_json, created_at_ms, updated_at_ms";

impl PendingOperationJournal {
    /// Open the journal at an explicit path in application-owned storage.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, RemoteClientError> {
        let path = path.as_ref().to_owned();
        tokio::task::spawn_blocking(move || {
            let mut file = OpenOptions::new();
            file.write(true).create(true).truncate(false);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                file.mode(0o600);
            }
            file.open(&path)?;
            let mut connection = Connection::open(path)?;
            let mode: String =
                connection.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
            if mode != "wal" {
                return Err(RemoteClientError::Protocol(format!(
                    "journal requires WAL, SQLite selected {mode}"
                )));
            }
            connection.pragma_update(None, "synchronous", "FULL")?;
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            match tx.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))? {
                0 => tx.execute_batch(SCHEMA)?,
                1 => {}
                version => {
                    return Err(RemoteClientError::Protocol(format!(
                        "unsupported pending operation journal schema {version}"
                    )));
                }
            }
            tx.commit()?;
            Ok(Self {
                connection: Arc::new(Mutex::new(connection)),
            })
        })
        .await?
    }

    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Mutex<Connection>) -> Result<T, RemoteClientError> + Send + 'static,
    ) -> Result<T, RemoteClientError> {
        let connection = Arc::clone(&self.connection);
        tokio::task::spawn_blocking(move || f(&connection)).await?
    }

    pub async fn get(&self, op_id: Uuid) -> Result<Option<PendingOperation>, RemoteClientError> {
        self.run(move |db| {
            let db = db.lock().unwrap();
            Ok(db
                .query_row(
                    &format!("SELECT {OPERATION_COLUMNS} FROM pending_operations WHERE op_id = ?1"),
                    [op_id.to_string()],
                    decode_operation,
                )
                .optional()?)
        })
        .await
    }

    /// Includes Pending operations left behind by an interrupted process.
    pub async fn unresolved(
        &self,
        root_id: &RootId,
    ) -> Result<Vec<PendingOperation>, RemoteClientError> {
        let root_id = root_id.clone();
        self.run(move |db| {
            let db = db.lock().unwrap();
            let mut query = db.prepare_cached(&format!(
                "SELECT {OPERATION_COLUMNS} FROM pending_operations
                 WHERE root_id = ?1 AND state IN (0, 1) ORDER BY created_at_ms, op_id"
            ))?;
            Ok(query
                .query_map([root_id.as_str()], decode_operation)?
                .collect::<Result<_, _>>()?)
        })
        .await
    }

    pub(crate) async fn begin(
        &self,
        mut request: OperationRequest,
    ) -> Result<JournalDispatch, RemoteClientError> {
        self.run(move |db| {
            // The digest must survive changes in JSON object insertion order.
            request.params.sort_all_objects();
            let payload_json = serde_json::to_string(&request.params)?;
            let digest = request.digest(&payload_json)?;
            let id = request.op_id.to_string();
            let db = db.lock().unwrap();
            db.execute(
                "INSERT INTO pending_operations
                 (op_id, root_id, scope, endpoint, method, request_digest, payload_json, state, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0,
                         CAST(unixepoch('subsec') * 1000 AS INTEGER), CAST(unixepoch('subsec') * 1000 AS INTEGER))
                 ON CONFLICT(op_id) DO NOTHING",
                params![id, request.root_id.as_str(), request.scope, request.endpoint, request.method, digest, payload_json],
            )?;
            let (stored_digest, receipt): (String, Option<String>) = db.query_row(
                "SELECT request_digest, receipt_json FROM pending_operations WHERE op_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            drop(db);
            if stored_digest != digest {
                return Err(RemoteClientError::OperationConflict(request.op_id));
            }
            Ok(match decode_receipt(receipt)? {
                Some(receipt) => JournalDispatch::Cached(receipt),
                None => JournalDispatch::Send(request.params),
            })
        }).await
    }

    pub(crate) async fn bind_reference(
        &self,
        op_id: Uuid,
        reference: &Value,
    ) -> Result<Option<OperationReceipt>, RemoteClientError> {
        let mut reference = reference.clone();
        reference.sort_all_objects();
        let reference = serde_json::to_string(&reference)?;
        self.run(move |db| {
            let id = op_id.to_string();
            let db = db.lock().unwrap();
            db.execute(
                "UPDATE pending_operations SET reference_json = ?2,
                 updated_at_ms = MAX(updated_at_ms, CAST(unixepoch('subsec') * 1000 AS INTEGER))
                 WHERE op_id = ?1 AND reference_json IS NULL AND receipt_json IS NULL",
                params![id, reference],
            )?;
            let (stored_reference, receipt): (Option<String>, Option<String>) = db.query_row(
                "SELECT reference_json, receipt_json FROM pending_operations WHERE op_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            drop(db);
            if receipt.is_none() && stored_reference.as_deref() != Some(&reference) {
                return Err(RemoteClientError::OperationReferenceChanged(op_id));
            }
            decode_receipt(receipt)
        })
        .await
    }

    pub(crate) async fn settle(
        &self,
        op_id: Uuid,
        receipt: OperationReceipt,
    ) -> Result<OperationReceipt, RemoteClientError> {
        self.run(move |db| {
            let state = receipt.state() as i64;
            let receipt_json = serde_json::to_string(&receipt)?;
            let id = op_id.to_string();
            let db = db.lock().unwrap();
            if db.execute(
                "UPDATE pending_operations SET state = ?2, receipt_json = ?3,
                 updated_at_ms = MAX(updated_at_ms, CAST(unixepoch('subsec') * 1000 AS INTEGER))
                 WHERE op_id = ?1 AND receipt_json IS NULL",
                params![id, state, receipt_json],
            )? == 1
            {
                return Ok(receipt);
            }
            let stored: String = db.query_row(
                "SELECT receipt_json FROM pending_operations WHERE op_id = ?1",
                [id],
                |row| row.get(0),
            )?;
            drop(db);
            Ok(serde_json::from_str(&stored)?)
        })
        .await
    }

    pub(crate) async fn mark_uncertain(
        &self,
        op_id: Uuid,
    ) -> Result<Option<OperationReceipt>, RemoteClientError> {
        self.run(move |db| {
            let id = op_id.to_string();
            let db = db.lock().unwrap();
            db.execute(
                "UPDATE pending_operations SET state = 1,
                 updated_at_ms = MAX(updated_at_ms, CAST(unixepoch('subsec') * 1000 AS INTEGER))
                 WHERE op_id = ?1 AND receipt_json IS NULL",
                [&id],
            )?;
            let receipt = db.query_row(
                "SELECT receipt_json FROM pending_operations WHERE op_id = ?1",
                [id],
                |row| row.get(0),
            )?;
            drop(db);
            decode_receipt(receipt)
        })
        .await
    }
}

fn decode_receipt(receipt: Option<String>) -> Result<Option<OperationReceipt>, RemoteClientError> {
    receipt
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(Into::into)
}

fn decode_operation(row: &Row<'_>) -> rusqlite::Result<PendingOperation> {
    fn identity<T: std::str::FromStr>(row: &Row<'_>, column: usize) -> rusqlite::Result<T>
    where
        T::Err: Error + Send + Sync + 'static,
    {
        row.get::<_, String>(column)?.parse().map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(column, Type::Text, Box::new(error))
        })
    }

    let state = match row.get::<_, i64>(7)? {
        0 => OperationState::Pending,
        1 => OperationState::Uncertain,
        2 => OperationState::Settled,
        3 => OperationState::Failed,
        state => return Err(rusqlite::Error::IntegralValueOutOfRange(7, state)),
    };
    Ok(PendingOperation {
        op_id: identity(row, 0)?,
        root_id: identity(row, 1)?,
        scope: row.get(2)?,
        endpoint: row.get(3)?,
        method: row.get(4)?,
        request_digest: row.get(5)?,
        payload_json: row.get(6)?,
        state,
        reference_json: row.get(8)?,
        receipt_json: row.get(9)?,
        created_at_ms: row.get(10)?,
        updated_at_ms: row.get(11)?,
    })
}
