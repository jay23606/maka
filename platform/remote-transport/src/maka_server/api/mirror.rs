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

use crate::maka_server::directory::{MirrorHost, mirror};
use axum::{
    extract::{FromRequestParts, Path, RawQuery},
    http::request::Parts,
};
use std::{collections::BTreeMap, future::Future};
use uuid::Uuid;

pub(super) fn router() -> Router<Api> {
    Router::new()
        .route(
            "/api/v1/mirror/push",
            post(push)
                .get(sync)
                .layer(DefaultBodyLimit::max(MIRROR_PUSH_BYTES)),
        )
        .route("/api/v1/mirror/projects", get(projects))
        .route("/api/v1/mirror/sessions", get(sessions))
        .route(
            "/api/v1/mirror/sessions/{root_id}/{session_id}",
            get(transcript),
        )
        .route("/api/v1/mirror/search", get(search))
}

async fn deadline<T>(operation: impl Future<Output = ApiResult<T>>) -> ApiResult<T> {
    tokio::time::timeout(Duration::from_secs(10), operation)
        .await
        .map_err(|_| Error::Unavailable("mirror operation deadline exceeded"))?
}

async fn host(api: &Api, headers: &HeaderMap) -> ApiResult<RootId> {
    let token = TokenHash::new(bearer(headers)?);
    api.store
        .transaction(move |db, _| directory::host_root(db, token))
        .await
}

async fn hosts(api: &Api, headers: &HeaderMap) -> ApiResult<Vec<MirrorHost>> {
    let token = TokenHash::new(bearer(headers)?);
    api.store
        .transaction(move |db, now| directory::mirror_hosts(db, token, now))
        .await
}

struct HostToken(TokenHash);

impl FromRequestParts<Api> for HostToken {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut Parts, api: &Api) -> ApiResult<Self> {
        let token = TokenHash::new(bearer(&parts.headers)?);
        deadline(
            api.store
                .transaction(move |db, _| directory::require_host(db, token)),
        )
        .await?;
        Ok(Self(token))
    }
}

async fn push(
    State(api): State<Api>,
    HostToken(token): HostToken,
    TimedJson(push): TimedJson<MirrorPush>,
) -> ApiResult<Json<MirrorPushed>> {
    deadline(async {
        let root = api
            .store
            .transaction(move |db, _| directory::host_root(db, token))
            .await?;
        api.store
            .mirror
            .transaction(move |db| mirror::apply_push(db, &root, push))
            .await
            .map(Json)
    })
    .await
}

async fn sync(
    State(api): State<Api>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> ApiResult<Json<MirrorSync>> {
    let cursor = parameters(query.as_deref())
        .remove("cursor")
        .map(|value| value.parse::<Uuid>())
        .transpose()
        .map_err(|_| Error::Invalid("invalid mirror sync cursor"))?;
    deadline(async {
        let root = host(&api, &headers).await?;
        api.store
            .mirror
            .transaction(move |db| mirror::sync(db, &root, cursor))
            .await
            .map(Json)
    })
    .await
}

async fn projects(State(api): State<Api>, headers: HeaderMap) -> ApiResult<Json<MirrorProjects>> {
    deadline(async {
        let hosts = hosts(&api, &headers).await?;
        api.store
            .mirror
            .transaction(move |db| mirror::logical_projects(db, hosts))
            .await
            .map(Json)
    })
    .await
}

async fn sessions(
    State(api): State<Api>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> ApiResult<Json<MirrorSessions>> {
    let mut params = parameters(query.as_deref());
    let filter = MirrorSessionFilter {
        repo_identity: params
            .remove("repo_identity")
            .map(std::borrow::Cow::into_owned),
        root_id: params
            .remove("root_id")
            .map(|root| RootId::try_from(root.into_owned()))
            .transpose()
            .map_err(Error::Invalid)?,
        cursor: params
            .remove("cursor")
            .map(|cursor| serde_json::from_str(&cursor))
            .transpose()
            .map_err(|_| Error::Invalid("invalid mirror session cursor"))?,
        limit: limit(&mut params)?,
    };
    deadline(async {
        let hosts = hosts(&api, &headers).await?;
        api.store
            .mirror
            .transaction(move |db| mirror::list_sessions(db, filter, hosts))
            .await
            .map(Json)
    })
    .await
}

async fn transcript(
    State(api): State<Api>,
    headers: HeaderMap,
    Path((root, id)): Path<(String, String)>,
) -> ApiResult<Response> {
    let root = RootId::try_from(root).map_err(Error::Invalid)?;
    let transcript = deadline(async {
        let hosts = hosts(&api, &headers).await?;
        api.store
            .mirror
            .transaction(move |db| mirror::get_session_transcript(db, root, &id, hosts))
            .await?
            .ok_or(Error::NotFound)
    })
    .await?;
    let body = tokio::task::spawn_blocking(move || serde_json::to_vec(&transcript))
        .await
        .map_err(|error| Error::Internal(error.into()))??;
    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response())
}

async fn search(
    State(api): State<Api>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> ApiResult<Json<MirrorSearch>> {
    let mut params = parameters(query.as_deref());
    let query = params
        .remove("q")
        .ok_or(Error::Invalid("missing search query"))?
        .into_owned();
    let limit = limit(&mut params)?;
    deadline(async {
        let hosts = hosts(&api, &headers).await?;
        api.store
            .mirror
            .transaction(move |db| mirror::search(db, &query, limit, hosts))
            .await
            .map(Json)
    })
    .await
}

type Parameters<'a> = BTreeMap<std::borrow::Cow<'a, str>, std::borrow::Cow<'a, str>>;

fn parameters(query: Option<&str>) -> Parameters<'_> {
    url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()).collect::<BTreeMap<_, _>>()
}

fn limit(params: &mut Parameters<'_>) -> ApiResult<Option<u32>> {
    params
        .remove("limit")
        .map(|value| value.parse())
        .transpose()
        .map_err(|_| Error::Invalid("invalid mirror limit"))
}
