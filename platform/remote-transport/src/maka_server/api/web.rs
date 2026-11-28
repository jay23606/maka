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

use super::{Api, ApiResult, Error, TimedJson, bearer};
use crate::maka_server::{
    directory::{self, TokenHash},
    wire::*,
};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{
        HeaderMap, HeaderValue, Method, StatusCode,
        header::{self, CACHE_CONTROL, CONNECTION, ORIGIN, UPGRADE},
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::{SinkExt, StreamExt};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{Semaphore, mpsc, oneshot},
    time::{Instant, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::server::create_response,
        protocol::{Role, WebSocketConfig},
    },
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use url::Url;
use uuid::Uuid;

const TICKET_TTL: Duration = Duration::from_secs(60);
const OFFER_TTL: Duration = Duration::from_secs(5);
const CLOSE_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_PENDING_HANDSHAKES: usize = 32;
const MAX_TICKETS: usize = 4096;
type Tunnel = TokioIo<Upgraded>;

struct Ticket {
    token: TokenHash,
    principal: WebPrincipal,
    root: RootId,
    expires: Instant,
}

struct Pending {
    root: RootId,
    reply: oneshot::Sender<Tunnel>,
}

struct HostControl {
    registration: Uuid,
    offers: mpsc::Sender<WebStreamOffer>,
}

pub(in crate::maka_server) struct Gateway {
    origins: HashSet<HeaderValue>,
    tickets: Mutex<HashMap<TokenHash, Ticket>>,
    hosts: Mutex<HashMap<RootId, HostControl>>,
    pending: Mutex<HashMap<Uuid, Pending>>,
    handshakes: Semaphore,
    bridges: Arc<Semaphore>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl Gateway {
    pub(in crate::maka_server) fn new(
        origins: Vec<String>,
        stop: CancellationToken,
    ) -> crate::Result<Self> {
        let origins = origins
            .into_iter()
            .map(|origin| {
                let url = Url::parse(&origin)?;
                if !matches!(url.scheme(), "https" | "http")
                    || url.origin().ascii_serialization() != origin
                {
                    return Err(
                        "Web Origin must be a serialized HTTP(S) origin, without a path".into(),
                    );
                }
                Ok(HeaderValue::from_str(&origin)?)
            })
            .collect::<crate::Result<_>>()?;
        Ok(Self {
            origins,
            tickets: Mutex::default(),
            hosts: Mutex::default(),
            pending: Mutex::default(),
            handshakes: Semaphore::new(MAX_PENDING_HANDSHAKES),
            bridges: Arc::new(Semaphore::new(128)),
            stop,
            tasks: TaskTracker::new(),
        })
    }

    pub(in crate::maka_server) async fn shutdown(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }

    fn origin<'a>(&self, headers: &'a HeaderMap) -> ApiResult<Option<&'a HeaderValue>> {
        let mut origins = headers.get_all(ORIGIN).iter();
        match origins.next() {
            None => Ok(None),
            Some(value) if origins.next().is_none() && self.origins.contains(value) => {
                Ok(Some(value))
            }
            Some(_) => Err(Error::Forbidden),
        }
    }

    fn issue(
        &self,
        token: TokenHash,
        principal: WebPrincipal,
        root: RootId,
    ) -> ApiResult<WebTicket> {
        let now = Instant::now();
        let mut tickets = self.tickets.lock().expect("ticket registry");
        if tickets.len() == MAX_TICKETS {
            tickets.retain(|_, ticket| ticket.expires > now);
            if tickets.len() == MAX_TICKETS {
                return Err(Error::Unavailable("Web ticket capacity reached"));
            }
        }
        let ticket = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        tickets.insert(
            TokenHash::new(&ticket),
            Ticket {
                token,
                principal,
                root,
                expires: now + TICKET_TTL,
            },
        );
        Ok(WebTicket {
            ticket,
            expires_in_secs: TICKET_TTL.as_secs(),
        })
    }

    fn consume(&self, query: Option<&str>) -> ApiResult<Ticket> {
        let ticket = query
            .and_then(|query| query.strip_prefix("ticket="))
            .filter(|ticket| {
                ticket.len() == 64 && ticket.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            .ok_or(Error::WebTicket)?;
        self.tickets
            .lock()
            .expect("ticket registry")
            .remove(&TokenHash::new(ticket))
            .filter(|ticket| ticket.expires > Instant::now())
            .ok_or(Error::WebTicket)
    }

    async fn open(&self, root: &RootId, principal: WebPrincipal) -> ApiResult<Tunnel> {
        let offline = || Error::HostOffline(root.clone());
        let host = self
            .hosts
            .lock()
            .expect("Host registry")
            .get(root)
            .ok_or_else(offline)?
            .offers
            .clone();
        let id = Uuid::new_v4();
        let (reply, accepted) = oneshot::channel();
        self.pending.lock().expect("stream offers").insert(
            id,
            Pending {
                root: root.clone(),
                reply,
            },
        );
        let _offer = OfferGuard {
            pending: &self.pending,
            id,
        };
        host.try_send(WebStreamOffer { id, principal })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Closed(_) => offline(),
                mpsc::error::TrySendError::Full(_) => {
                    Error::Unavailable("Host Web stream queue is full")
                }
            })?;
        self.stop
            .run_until_cancelled(timeout(OFFER_TTL, accepted))
            .await
            .and_then(|outcome| outcome.ok())
            .and_then(|outcome| outcome.ok())
            .ok_or_else(offline)
    }

    async fn control(&self, root: RootId, upgrade: OnUpgrade) -> crate::Result<()> {
        let mut tunnel = TokioIo::new(upgrade.await?);
        let (send, mut offers) = mpsc::channel(8);
        let registration = Uuid::new_v4();
        self.hosts.lock().expect("Host registry").insert(
            root.clone(),
            HostControl {
                registration,
                offers: send,
            },
        );
        let result = self.control_offers(&mut tunnel, &mut offers).await;
        let mut hosts = self.hosts.lock().expect("Host registry");
        if hosts
            .get(&root)
            .is_some_and(|host| host.registration == registration)
        {
            hosts.remove(&root);
        }
        result
    }

    async fn control_offers(
        &self,
        tunnel: &mut Tunnel,
        offers: &mut mpsc::Receiver<WebStreamOffer>,
    ) -> crate::Result<()> {
        let mut input = [0];
        loop {
            let offer = tokio::select! {
                () = self.stop.cancelled() => return Ok(()),
                read = tunnel.read(&mut input) => return match read? {
                    0 => Ok(()),
                    _ => Err("unexpected data on the Host web control stream".into()),
                },
                offer = offers.recv() => match offer {
                    Some(offer) => offer,
                    None => return Ok(()),
                },
            };
            let mut data = serde_json::to_vec(&offer)?;
            data.push(b'\n');
            match self
                .stop
                .run_until_cancelled(timeout(OFFER_TTL, tunnel.write_all(&data)))
                .await
            {
                Some(result) => result??,
                None => return Ok(()),
            }
        }
    }
}

struct OfferGuard<'a> {
    pending: &'a Mutex<HashMap<Uuid, Pending>>,
    id: Uuid,
}

impl Drop for OfferGuard<'_> {
    fn drop(&mut self) {
        self.pending.lock().expect("stream offers").remove(&self.id);
    }
}

pub(super) fn router(router: Router<Api>, gateway: Arc<Gateway>) -> Router<Api> {
    router
        .merge(
            Router::new()
                .route("/api/v1/web/ticket", post(issue))
                .layer(DefaultBodyLimit::max(4096)),
        )
        .route("/api/v1/web/ws", get(websocket))
        .route(WEB_HOST_CONTROL_PATH, get(host_control))
        .route(
            &format!("{WEB_HOST_STREAM_PATH}/{{offer}}"),
            get(host_stream),
        )
        .layer(middleware::from_fn_with_state(gateway, cors))
}

async fn cors(State(gateway): State<Arc<Gateway>>, request: Request, next: Next) -> Response {
    let path = request.uri().path();
    let eligible = path == "/api/v1/web/ticket"
        || path == "/api/v1/directory"
        || path.starts_with("/api/v1/mirror/");
    if !eligible {
        return next.run(request).await;
    }
    let origin = gateway.origin(request.headers()).ok().flatten().cloned();
    let mut response = if request.method() == Method::OPTIONS && origin.is_some() {
        (
            StatusCode::NO_CONTENT,
            [
                (header::ACCESS_CONTROL_ALLOW_METHODS, "GET, POST"),
                (
                    header::ACCESS_CONTROL_ALLOW_HEADERS,
                    "authorization, content-type",
                ),
            ],
        )
            .into_response()
    } else {
        next.run(request).await
    };
    response
        .headers_mut()
        .append(header::VARY, HeaderValue::from_static("Origin"));
    if let Some(origin) = origin {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    }
    response
}

async fn issue(
    State(api): State<Api>,
    headers: HeaderMap,
    TimedJson(request): TimedJson<WebTicketRequest>,
) -> ApiResult<impl IntoResponse> {
    let gateway = gateway(&api);
    gateway.origin(&headers)?;
    let token = TokenHash::new(bearer(&headers)?);
    let root = request.root_id;
    let authorized_root = root.clone();
    let principal = api
        .store
        .transaction(move |db, _| directory::web::authorize(db, token, &authorized_root))
        .await?;
    Ok((
        [(CACHE_CONTROL, "no-store")],
        Json(gateway.issue(token, principal, root)?),
    ))
}

async fn websocket(State(api): State<Api>, mut request: Request) -> ApiResult<Response> {
    let gateway = gateway(&api);
    gateway.origin(request.headers())?;
    let mut handshake = axum::http::Request::builder()
        .method(request.method())
        .version(request.version());
    handshake
        .headers_mut()
        .expect("valid handshake")
        .clone_from(request.headers());
    let response = create_response(&handshake.body(()).expect("valid handshake"))
        .map_err(|_| Error::Invalid("invalid WebSocket upgrade"))?;
    // Leave listener capacity for the Host's stream attach and ordinary API calls.
    let handshake_permit = gateway
        .handshakes
        .try_acquire()
        .map_err(|_| Error::Unavailable("WebSocket handshake capacity reached"))?;
    let ticket = gateway.consume(request.uri().query())?;
    let root = ticket.root.clone();
    let principal = api
        .store
        .transaction(move |db, _| directory::web::authorize(db, ticket.token, &root))
        .await?;
    if principal != ticket.principal {
        return Err(Error::WebTicket);
    }
    let permit = gateway
        .bridges
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::Unavailable("WebSocket capacity reached"))?;
    let host = gateway.open(&ticket.root, principal).await?;
    drop(handshake_permit);
    let upgrade = hyper::upgrade::on(&mut request);
    let stop = gateway.stop.clone();
    gateway.tasks.spawn(async move {
        let _permit = permit;
        let _ = stop.run_until_cancelled(bridge(upgrade, host)).await;
    });
    Ok(response.map(|_| Body::empty()).into_response())
}

async fn bridge(upgrade: OnUpgrade, host: Tunnel) -> crate::Result<()> {
    let config = WebSocketConfig::default()
        .max_message_size(Some(2 * 1024 * 1024))
        .max_frame_size(Some(2 * 1024 * 1024))
        .max_write_buffer_size(2 * 1024 * 1024);
    let browser =
        WebSocketStream::from_raw_socket(TokioIo::new(upgrade.await?), Role::Server, Some(config))
            .await;
    let (mut send, mut receive) = browser.split();
    let (mut reader, mut writer) = tokio::io::split(host);
    let to_host = async {
        while let Some(message) = receive.next().await {
            match message? {
                Message::Binary(data) => writer.write_all(&data).await?,
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Close(_) => return Ok(true),
                _ => return Err("WebSocket requires binary messages".into()),
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(false)
    };
    let to_browser = async {
        let mut buffer = [0; 16 * 1024];
        loop {
            let bytes = reader.read(&mut buffer).await?;
            if bytes == 0 {
                send.close().await?;
                return Ok(());
            }
            send.send(Message::Binary(buffer[..bytes].to_vec().into()))
                .await?;
        }
    };
    let client_closed = tokio::select! {
        result = to_host => result?,
        result = to_browser => return result,
    };
    if client_closed {
        // Tungstenite queues the reply on read. Reunite the socket to flush it
        // without sending any binary frame left in the split sink.
        let mut browser = send.reunite(receive).expect("matching WebSocket halves");
        timeout(CLOSE_FLUSH_TIMEOUT, browser.flush()).await??;
    }
    Ok(())
}

async fn host_control(State(api): State<Api>, mut request: Request) -> ApiResult<Response> {
    let (token, response) = prepare_host_upgrade(request.headers())?;
    let root = api
        .store
        .transaction(move |db, _| directory::host_root(db, token))
        .await?;
    let gateway = gateway(&api);
    let upgrade = hyper::upgrade::on(&mut request);
    let worker = gateway.clone();
    gateway.tasks.spawn(async move {
        if let Err(error) = worker.control(root, upgrade).await {
            tracing::debug!(%error, "Host web control stream closed");
        }
    });
    Ok(response)
}

async fn host_stream(
    State(api): State<Api>,
    Path(id): Path<Uuid>,
    mut request: Request,
) -> ApiResult<Response> {
    let (token, response) = prepare_host_upgrade(request.headers())?;
    let root = api
        .store
        .transaction(move |db, _| directory::host_root(db, token))
        .await?;
    let gateway = gateway(&api);
    let reply = {
        let mut pending = gateway.pending.lock().expect("stream offers");
        if pending.get(&id).is_none_or(|offer| offer.root != root) {
            return Err(Error::Forbidden);
        }
        pending.remove(&id).expect("checked stream offer").reply
    };
    let upgrade = hyper::upgrade::on(&mut request);
    let stop = gateway.stop.clone();
    gateway.tasks.spawn(async move {
        if let Some(Ok(tunnel)) = stop.run_until_cancelled(upgrade).await {
            let _ = reply.send(TokioIo::new(tunnel));
        }
    });
    Ok(response)
}

fn gateway(api: &Api) -> &Arc<Gateway> {
    api.web.as_ref().expect("installed Web Gateway routes")
}

fn prepare_host_upgrade(headers: &HeaderMap) -> ApiResult<(TokenHash, Response)> {
    let token = TokenHash::new(bearer(headers)?);
    if !headers
        .get(UPGRADE)
        .is_some_and(|value| value == WEB_HOST_UPGRADE)
        || !headers
            .get(CONNECTION)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|part| part.trim().eq_ignore_ascii_case("upgrade"))
            })
    {
        return Err(Error::Invalid("invalid Host stream upgrade"));
    }
    Ok((
        token,
        (
            StatusCode::SWITCHING_PROTOCOLS,
            [(CONNECTION, "upgrade"), (UPGRADE, WEB_HOST_UPGRADE)],
        )
            .into_response(),
    ))
}
