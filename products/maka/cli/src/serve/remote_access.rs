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

#[path = "config_sync.rs"]
mod config_sync;
#[path = "web_gateway.rs"]
mod web_gateway;

use maka_host_runtime::{
    HostError,
    application::host::{
        AuthenticatedPeerStream, Host,
        remote_access::{ApplyRemoteAccess, RemoteTransport},
    },
};
use maka_remote_transport::{Relay, host::HostPeerTransport};
use std::{
    fs::OpenOptions,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub(super) async fn supervise(
    host: &Arc<Host>,
    ingress: mpsc::Sender<AuthenticatedPeerStream>,
    mut updates: mpsc::Receiver<ApplyRemoteAccess>,
    stop: CancellationToken,
) -> Result<(), HostError> {
    let mut transport = start(host, &ingress, &stop).await;
    loop {
        let command = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            () = ingress.closed() => break,
            command = updates.recv() => command.expect("Host owns the update sender"),
        };
        let result = host.save_remote_access(command.update).await;
        if result.is_ok() {
            if let Some(running) = transport.take() {
                running.stop().await?;
            }
            transport = start(host, &ingress, &stop).await;
        }
        // The caller can disconnect while the accepted update is being applied.
        let _ = command.reply.send(result);
    }
    drop(updates);
    if let Some(running) = transport {
        running.stop().await?;
    }
    host.remote_access_reset(false, false);
    Ok(())
}

async fn start(
    host: &Arc<Host>,
    ingress: &mpsc::Sender<AuthenticatedPeerStream>,
    stop: &CancellationToken,
) -> Option<Running> {
    let config = match host.remote_transport_config().await {
        Ok(config) => config,
        Err(_) => {
            host.remote_access_error("could not read remote access configuration".into());
            return None;
        }
    };
    host.remote_access_reset(config.enabled, false);
    if !config.enabled {
        return None;
    }
    let cancel = stop.child_token();
    let task = tokio::spawn({
        let cancel = cancel.clone();
        let ingress = ingress.clone();
        let host = host.clone();
        async move {
            if let Err(error) = run(&host, config, ingress, cancel).await {
                host.remote_access_error(error.to_string());
            }
        }
    });
    Some(Running { cancel, task })
}

struct Running {
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Running {
    async fn stop(self) -> Result<(), HostError> {
        self.cancel.cancel();
        Ok(self.task.await?)
    }
}

async fn run(
    host: &Arc<Host>,
    config: RemoteTransport,
    ingress: mpsc::Sender<AuthenticatedPeerStream>,
    cancel: CancellationToken,
) -> Result<(), HostError> {
    let bind = async {
        let mut relays = Vec::with_capacity(config.relays.len());
        for relay in config.relays {
            let ca = match relay.ca_der_path {
                Some(path) => Some(read_ca(path).await?),
                None => None,
            };
            relays.push(Relay::new(&relay.endpoint, ca, relay.auth_token).map_err(
                |_| "invalid relay configuration; check the URL, TLS trust and Bearer settings",
            )?);
        }
        HostPeerTransport::bind(host, &relays, config.relay_only)
            .await
            .map_err(|_| -> HostError {
                "could not start relay transport; check relay configuration and local networking"
                    .into()
            })
    };
    let transport = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(()),
        () = ingress.closed() => return Ok(()),
        result = bind => result?,
    };
    let result = tokio::select! {
        biased;
        () = cancel.cancelled() => Ok(false),
        () = ingress.closed() => Ok(false),
        result = tokio::time::timeout(Duration::from_secs(30), transport.wait_for_relay()) => {
            match result {
                Ok(result) => result.map(|_| true),
                Err(_) => Err("timed out waiting for a relay connection".into()),
            }
        }
    };
    match result {
        Ok(true) => transport
            .serve(ingress, cancel, |_, _| {})
            .await
            .map_err(|_| "relay transport stopped unexpectedly".into()),
        result => {
            transport.close().await;
            result.map(|_| ())
        }
    }
}

pub(super) async fn supervise_joined(
    product: &crate::application::ProductHost,
    socket: &Path,
    ingress: mpsc::Sender<AuthenticatedPeerStream>,
    updates: mpsc::Receiver<ApplyRemoteAccess>,
    stop: CancellationToken,
    mut membership: crate::server::Membership,
    router: Arc<super::root_routes::DirectoryRouter>,
) {
    let host = &product.host;
    let setup = async {
        membership.verify_identity(
            host.root_id(),
            &host.device_identity().public_key().to_string(),
        )?;
        let client = membership.client()?;
        let config_sync_enabled = membership
            .config_sync_enabled(host.root_owner().clone())
            .await?;
        Ok::<_, HostError>((client, config_sync_enabled))
    }
    .await;
    match setup {
        Ok((client, config_sync_enabled)) => {
            host.remote_access_reset(true, true);
            let (web_enabled, web_status) = tokio::sync::watch::channel(false);
            tokio::join!(
                sync_directory(
                    host,
                    &client,
                    membership.clone(),
                    ingress.clone(),
                    web_enabled,
                    &stop,
                    router,
                ),
                web_gateway::run(&client, &membership.host_token, ingress, web_status, &stop),
                async {
                    if config_sync_enabled {
                        config_sync::run(host, socket, &client, &membership.host_token, &stop)
                            .await;
                    }
                },
                super::mirror_sync::run(product, socket, &client, &membership, &stop),
                reject_managed_updates(updates, &stop),
            );
        }
        Err(error) => {
            host.remote_access_error(error.to_string());
            log::warn!("could not configure Maka Server membership: {error}");
            reject_managed_updates(updates, &stop).await;
        }
    }
    host.remote_access_reset(false, false);
}

pub(super) async fn reject_managed_updates(
    mut updates: mpsc::Receiver<ApplyRemoteAccess>,
    stop: &CancellationToken,
) {
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            update = updates.recv() => {
                let Some(update) = update else { return };
                let _ = update.reply.send(Err("relay settings are managed by Maka Server enrollment".into()));
            }
        }
    }
}

async fn sync_directory(
    host: &Arc<Host>,
    client: &maka_remote_transport::maka_server::MakaServerClient,
    mut membership: crate::server::Membership,
    ingress: mpsc::Sender<AuthenticatedPeerStream>,
    web_enabled: tokio::sync::watch::Sender<bool>,
    stop: &CancellationToken,
    router: Arc<super::root_routes::DirectoryRouter>,
) {
    use maka_host_runtime::application::host::{PeerAccessSync, PeerId};
    use maka_remote_transport::maka_server::{DirectoryUpdateKind, HeartbeatRequest};

    const HEARTBEAT: Duration = Duration::from_secs(5);
    const BACKOFF_LIMIT: Duration = Duration::from_secs(30);

    let mut request = HeartbeatRequest {
        relay_urls: membership.relay_urls.clone(),
        capabilities: vec!["native-peer".into()],
        since_revision: None,
    };
    let mut scope = host.peer_access_scope();
    let mut delay = HEARTBEAT;
    let mut transport: Option<Running> = None;
    loop {
        let current_scope = host.peer_access_scope();
        if scope != current_scope {
            scope = current_scope;
            request.since_revision = None;
        }
        let update = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            update = client.heartbeat(&membership.host_token, &request) => update,
        };
        let result = async {
            let update = update?;
            let web = update.web_gateway && client.supports_web_host_streams();
            let web_changed = *web_enabled.borrow() != web;
            let revision = if web_changed
                || request.since_revision != Some(update.directory_revision)
                || matches!(update.update_kind, DirectoryUpdateKind::Snapshot)
            {
                let mut directory = tokio::select! {
                    biased;
                    () = stop.cancelled() => return Err("directory sync stopped".into()),
                    result = client.directory(&membership.host_token) => result?,
                };
                let revoked = directory
                    .revoked_peers
                    .into_iter()
                    .map(|peer| PeerId::new(peer.into()))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut devices = directory
                    .authorized_devices
                    .into_iter()
                    .map(|device| PeerId::new(device.peer_id.into()))
                    .collect::<Result<Vec<_>, _>>()?;
                if web {
                    devices.push(PeerId::new(
                        maka_remote_transport::maka_server::WEB_ADMIN_PEER.into(),
                    )?);
                }
                directory.hosts.retain(|host| {
                    !revoked
                        .iter()
                        .any(|peer| peer.as_str() == host.peer_id.as_str())
                });
                let hosts = router.replace_hosts(host.root_id(), directory.hosts)?;
                host.sync_peer_access(PeerAccessSync::Snapshot, devices, hosts, revoked)
                    .await?;
                directory.directory_revision
            } else {
                update.directory_revision
            };
            if web_changed {
                web_enabled.send_replace(web);
            }

            let changed = membership
                .refresh_relays(
                    host.root_owner().clone(),
                    update.relay_urls,
                    update.relay_auth_token,
                )
                .await?;
            if changed {
                request.relay_urls.clone_from(&membership.relay_urls);
            }
            if (changed
                || transport
                    .as_ref()
                    .is_some_and(|running| running.task.is_finished()))
                && let Some(running) = transport.take()
            {
                running.stop().await?;
            }
            if transport.is_none() {
                transport = Some(start_joined(
                    host,
                    membership.relays()?,
                    ingress.clone(),
                    stop,
                    router.clone(),
                ));
            }
            Ok::<_, HostError>(revision)
        }
        .await;
        match result {
            Ok(revision) => {
                request.since_revision = Some(revision);
                delay = HEARTBEAT;
            }
            Err(error) => {
                // A running transport continues to admit the last synchronized grants.
                request.since_revision = None;
                log::warn!("Maka Server heartbeat or directory sync failed: {error}");
                delay = (delay * 2).min(BACKOFF_LIMIT);
            }
        }
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(delay) => {}
        }
    }
    tokio::join!(
        async {
            if let Some(running) = transport
                && let Err(error) = running.stop().await
            {
                log::warn!("Maka Server peer transport cleanup failed: {error}");
            }
        },
        async {
            if let Err(error) = client.host_offline(&membership.host_token).await {
                log::debug!("could not report Host offline to Maka Server: {error}");
            }
        },
    );
}

fn start_joined(
    host: &Arc<Host>,
    relays: Vec<Relay>,
    ingress: mpsc::Sender<AuthenticatedPeerStream>,
    stop: &CancellationToken,
    router: Arc<super::root_routes::DirectoryRouter>,
) -> Running {
    let cancel = stop.child_token();
    let task = tokio::spawn({
        let host = host.clone();
        let cancel = cancel.clone();
        async move {
            let transport = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                result = HostPeerTransport::bind(&host, &relays, false) => result,
            };
            let result = match transport {
                Ok(transport) => {
                    router.set_dialer(Some(transport.dialer()));
                    let result = transport
                        .require_existing_grant()
                        .serve(ingress, cancel, |_, _| {})
                        .await;
                    router.set_dialer(None);
                    result
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                host.remote_access_error("could not run the Maka Server peer transport".into());
                log::warn!("Maka Server peer transport stopped: {error}");
            }
        }
    });
    Running { cancel, task }
}

pub(crate) async fn read_ca(path: PathBuf) -> Result<Vec<u8>, HostError> {
    tokio::task::spawn_blocking(move || read_ca_file(&path))
        .await
        .map_err(|_| "could not read relay CA certificate")?
        .map_err(Into::into)
}

const MAX_CA_BYTES: u64 = 64 * 1024;

fn read_ca_file(path: &Path) -> Result<Vec<u8>, &'static str> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let check = |metadata: std::fs::Metadata| {
        if !metadata.is_file() {
            Err("relay CA certificate must be a regular file")
        } else if metadata.len() > MAX_CA_BYTES {
            Err("relay CA certificate exceeds 64 KiB")
        } else {
            Ok(())
        }
    };
    const READ_ERROR: &str = "could not read relay CA certificate";
    check(path.metadata().map_err(|_| READ_ERROR)?)?;
    let file = options.open(path).map_err(|_| READ_ERROR)?;
    check(file.metadata().map_err(|_| READ_ERROR)?)?;
    let mut data = Vec::new();
    file.take(MAX_CA_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|_| READ_ERROR)?;
    if data.len() as u64 > MAX_CA_BYTES {
        return Err("relay CA certificate exceeds 64 KiB");
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_ca_read_accepts_regular_files_and_caps_the_size() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.der");
        std::fs::write(&path, vec![42; MAX_CA_BYTES as usize]).unwrap();
        assert_eq!(read_ca_file(&path).unwrap().len() as u64, MAX_CA_BYTES);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(MAX_CA_BYTES + 1)
            .unwrap();
        assert_eq!(
            read_ca_file(&path).unwrap_err(),
            "relay CA certificate exceeds 64 KiB"
        );
        assert_eq!(
            read_ca_file(dir.path()).unwrap_err(),
            "relay CA certificate must be a regular file"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn relay_ca_read_rejects_fifo_without_waiting_for_a_writer() {
        use std::{ffi::CString, os::unix::ffi::OsStrExt as _};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipe");
        let name = CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: name is valid NUL-terminated storage inside the test directory.
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        let error = tokio::time::timeout(Duration::from_secs(2), read_ca(path))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "relay CA certificate must be a regular file"
        );
    }
}
