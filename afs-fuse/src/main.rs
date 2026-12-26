use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::signal::unix::{signal, SignalKind};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::Request;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use afs_fuse::config::FuseServerConfig;
use afs_fuse::proto::controller_service_client::ControllerServiceClient;
use afs_fuse::proto::fuse_service_server::{FuseService, FuseServiceServer};
use afs_fuse::proto::*;
use afs_fuse::service::FuseServiceImpl;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .init();

    let config = match std::env::args().nth(1) {
        Some(path) => FuseServerConfig::from_file(&path)?,
        None => FuseServerConfig::default(),
    };

    let addr = config.server.listen.parse()?;
    info!("fuse-server listening on {}", addr);
    info!("controller at {}", config.server.controller_addr);

    let service = Arc::new(FuseServiceImpl::new(config.server.controller_addr.clone()));

    // Spawn session stream manager (heartbeat + command reader)
    let stream_service = service.clone();
    tokio::spawn(session_stream_loop(
        config.server.controller_addr,
        stream_service,
    ));

    // Boot pull: when AFS_BOOTSTRAP_URL is set, fetch the canonical list of
    // mounts for this workspace from the orchestrator and (re-)issue them.
    // Covers pod-replacement scenarios where push-from-orchestrator races or
    // misses (e.g. control-plane restart during a pod replace). Generic by
    // design — afs-fuse only knows how to GET a URL, not who served it.
    if let Ok(url) = std::env::var("AFS_BOOTSTRAP_URL") {
        if !url.is_empty() {
            let boot_service = service.clone();
            tokio::spawn(async move {
                boot_pull_until_done(&url, &boot_service).await;
            });
        }
    }

    let shutdown_service = service.clone();
    Server::builder()
        .add_service(FuseServiceServer::from_arc(service))
        .serve_with_shutdown(addr, shutdown_signal())
        .await?;

    info!("shutdown signal received, unmounting active FUSE sessions");
    shutdown_service.unmount_all().await;
    info!("fuse-server exited cleanly");

    Ok(())
}

async fn shutdown_signal() {
    let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}

/// Persistent loop: connect to Controller's SessionStream, send heartbeats, receive commands.
/// Reconnects with exponential backoff on disconnect.
async fn session_stream_loop(controller_addr: String, service: Arc<FuseServiceImpl>) {
    let mut backoff = Duration::from_secs(1);
    let max_backoff = Duration::from_secs(30);

    loop {
        info!(
            "connecting session stream to controller at {}",
            controller_addr
        );
        match connect_session_stream(&controller_addr, &service).await {
            Ok(()) => {
                info!("session stream disconnected normally");
                backoff = Duration::from_secs(1);
            }
            Err(e) => {
                warn!("session stream error: {}", e);
            }
        }

        info!("reconnecting session stream in {:?}", backoff);
        tokio::time::sleep(backoff).await;
        backoff = std::cmp::min(backoff * 2, max_backoff);
    }
}

async fn connect_session_stream(
    controller_addr: &str,
    service: &Arc<FuseServiceImpl>,
) -> Result<()> {
    let endpoint = format!("http://{}", controller_addr);
    let mut client = ControllerServiceClient::connect(endpoint).await?;

    // Create channel for sending heartbeats
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    let outbound = ReceiverStream::new(rx);

    // Send initial heartbeat before starting the stream (so Controller learns our stream_id)
    let stream_id = service.stream_id().to_string();

    // Start the bidi stream
    let response = client.session_stream(outbound).await?;
    let mut inbound = response.into_inner();

    // Send first heartbeat immediately
    let initial_mounts: Vec<MountStatus> = service
        .mount_statuses()
        .into_iter()
        .map(|(dir_id, mountpoint)| MountStatus { dir_id, mountpoint })
        .collect();
    tx.send(Heartbeat {
        stream_id: stream_id.clone(),
        mounts: initial_mounts,
    })
    .await?;

    // Spawn heartbeat sender (periodic)
    let heartbeat_stream_id = stream_id.clone();
    let heartbeat_service = service.clone();
    let heartbeat_handle = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;

            let mount_statuses: Vec<MountStatus> = heartbeat_service
                .mount_statuses()
                .into_iter()
                .map(|(dir_id, mountpoint)| MountStatus { dir_id, mountpoint })
                .collect();

            let heartbeat = Heartbeat {
                stream_id: heartbeat_stream_id.clone(),
                mounts: mount_statuses,
            };

            if tx.send(heartbeat).await.is_err() {
                break; // Channel closed
            }
        }
    });

    // Read commands from controller
    while let Some(cmd) = inbound.message().await? {
        if let Some(session_command::Command::ForceUnmount(force_unmount)) = cmd.command {
            info!("received force unmount for {}", force_unmount.mountpoint);
            if service.force_unmount(&force_unmount.mountpoint) {
                info!("force unmounted {}", force_unmount.mountpoint);
            } else {
                warn!(
                    "force unmount requested for unknown mountpoint: {}",
                    force_unmount.mountpoint
                );
            }
        }
    }

    heartbeat_handle.abort();
    Ok(())
}

#[derive(serde::Deserialize)]
struct BootMount {
    id: String,
    access_key: String,
    mountpoint: String,
    #[serde(default)]
    readonly: bool,
}

#[derive(serde::Deserialize)]
struct BootPullResponse {
    mounts: Vec<BootMount>,
}

/// Run the boot pull until it has gone through, with exponential backoff.
/// Nothing else restores a restarted pod's mounts, so an orchestrator or
/// controller that is briefly unreachable must not leave it without them.
async fn boot_pull_until_done(url: &str, service: &Arc<FuseServiceImpl>) {
    let mut backoff = Duration::from_secs(1);
    let max_backoff = Duration::from_secs(30);

    while let Err(e) = boot_pull(url, service).await {
        warn!("boot pull failed (url={}), retrying in {:?}: {}", url, backoff, e);
        tokio::time::sleep(backoff).await;
        backoff = std::cmp::min(backoff * 2, max_backoff);
    }
}

/// Fetch the bootstrap mount list and re-issue Mount for each. Idempotent:
/// the service returns ALREADY_EXISTS for mountpoints we're already serving,
/// which we swallow. Other errors are logged and skipped so one bad share
/// doesn't block the rest. Fails, so that the caller retries, when the list
/// can't be fetched or the controller couldn't be reached for a mount.
async fn boot_pull(url: &str, service: &Arc<FuseServiceImpl>) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;
    let mut req = client.get(url);
    // The list names access keys, so an orchestrator may well want the request
    // authenticated. Presenting a bearer token when one is configured keeps
    // this end generic: still just a GET to a URL, with no knowledge of who is
    // on the other side or what the token means to them. Unset — as when the
    // orchestrator serves the list unauthenticated — behaves exactly as before.
    if let Ok(token) = std::env::var("AFS_BOOTSTRAP_TOKEN") {
        if !token.is_empty() {
            req = req.bearer_auth(token);
        }
    }
    let resp = req.send().await?.error_for_status()?;
    let body: BootPullResponse = resp.json().await?;
    info!("boot pull: {} mount(s) from {}", body.mounts.len(), url);
    let mut unavailable = 0;
    for m in body.mounts {
        let req = Request::new(MountRequest {
            id: m.id.clone(),
            access_key: m.access_key,
            mountpoint: m.mountpoint.clone(),
            controller_addr: String::new(),
            readonly: m.readonly,
        });
        match service.mount(req).await {
            Ok(_) => info!("boot mount ok: id={} at {}", m.id, m.mountpoint),
            Err(s) if s.code() == tonic::Code::AlreadyExists => {
                info!("boot mount skip (already present): {}", m.mountpoint);
            }
            Err(s) => {
                warn!("boot mount failed: id={} at {}: {}", m.id, m.mountpoint, s);
                if s.code() == tonic::Code::Unavailable {
                    unavailable += 1;
                }
            }
        }
    }
    if unavailable > 0 {
        anyhow::bail!("controller unavailable for {} mount(s)", unavailable);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Answers one request per response, in order.
    async fn serve(responses: Vec<(&'static str, &'static str)>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/afs-mounts", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            for (status, body) in responses {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await.unwrap();
                let resp = format!(
                    "HTTP/1.1 {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    status,
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });
        (url, handle)
    }

    // Port 1 refuses connections, so every mount finds the controller down.
    fn service() -> Arc<FuseServiceImpl> {
        Arc::new(FuseServiceImpl::new("127.0.0.1:1".to_string()))
    }

    const ONE_MOUNT: &str = r#"{"mounts":[{"id":"d","access_key":"k","mountpoint":"/mnt/afs/x"}]}"#;

    #[tokio::test]
    async fn retries_until_the_list_is_served() {
        let (url, served) =
            serve(vec![("503 Service Unavailable", ""), ("200 OK", r#"{"mounts":[]}"#)]).await;
        tokio::time::timeout(Duration::from_secs(20), boot_pull_until_done(&url, &service()))
            .await
            .expect("boot pull should finish");
        served.await.unwrap();
    }

    #[tokio::test]
    async fn retries_when_the_controller_is_unreachable() {
        let (url, served) = serve(vec![("200 OK", ONE_MOUNT), ("200 OK", r#"{"mounts":[]}"#)]).await;
        tokio::time::timeout(Duration::from_secs(20), boot_pull_until_done(&url, &service()))
            .await
            .expect("boot pull should finish");
        served.await.unwrap();
    }
}
