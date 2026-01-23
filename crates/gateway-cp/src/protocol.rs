use std::sync::Arc;

use gateway_core::ConfigVersionId;
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, Mutex, RwLock, watch};
use tokio_stream::wrappers::WatchStream;
use tonic::{Request, Response, Status};
use tracing::error;

pub mod proto {
    tonic::include_proto!("gateway.controlplane.v1");
}

#[derive(Clone)]
pub struct SnapshotMessage {
    pub version_id: ConfigVersionId,
    pub payload: Vec<u8>,
    pub checksum: String,
}

pub fn serialize_snapshot(version_id: ConfigVersionId, payload: Vec<u8>) -> SnapshotMessage {
    let mut hasher = Sha256::new();
    hasher.update(&payload);
    let hash = hasher.finalize();
    let checksum = hex::encode(hash);
    SnapshotMessage {
        version_id,
        payload,
        checksum,
    }
}

#[derive(Clone)]
pub struct SnapshotBroadcaster {
    sender: watch::Sender<Option<SnapshotMessage>>,
}

impl SnapshotBroadcaster {
    pub fn new() -> Self {
        let (sender, _) = watch::channel(None);
        Self { sender }
    }

    pub fn publish(&self, snapshot: SnapshotMessage) {
        let _ = self.sender.send(Some(snapshot));
    }

    pub fn subscribe(&self) -> watch::Receiver<Option<SnapshotMessage>> {
        self.sender.subscribe()
    }
}

#[derive(Clone)]
pub struct ControlPlaneService {
    broadcaster: SnapshotBroadcaster,
    last_ack: Arc<RwLock<Option<String>>>,
}

impl ControlPlaneService {
    pub fn new(broadcaster: SnapshotBroadcaster) -> Self {
        Self {
            broadcaster,
            last_ack: Arc::new(RwLock::new(None)),
        }
    }

    pub async fn last_ack(&self) -> Option<String> {
        self.last_ack.read().await.clone()
    }
}

#[tonic::async_trait]
impl proto::control_plane_server::ControlPlane for ControlPlaneService {
    type StreamSnapshotsStream =
        std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<proto::Snapshot, Status>> + Send>>;

    async fn stream_snapshots(
        &self,
        request: Request<tonic::Streaming<proto::SnapshotAck>>,
    ) -> Result<Response<Self::StreamSnapshotsStream>, Status> {
        let mut ack_stream = request.into_inner();
        let last_ack = self.last_ack.clone();
        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
        let ack_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut cancel_rx => {
                        return;
                    }
                    msg_result = ack_stream.message() => {
                        match msg_result {
                            Ok(Some(ack)) => {
                                let mut guard = last_ack.write().await;
                                *guard = Some(ack.version_id);
                            }
                            Ok(None) => {
                                break;
                            }
                            Err(e) => {
                                error!("ack stream error: {}", e);
                                break;
                            }
                        }
                    }
                }
            }
        });
        let rx = self.broadcaster.subscribe();
        let cancel_tx = Arc::new(tokio::sync::Mutex::new(Some(cancel_tx)));
        let ack_handle = Arc::new(tokio::sync::Mutex::new(Some(ack_handle)));
        let stream = tokio_stream::StreamExt::filter_map(
            WatchStream::new(rx),
            |snapshot: Option<SnapshotMessage>| {
                snapshot.map(|snap| proto::Snapshot {
                    version_id: snap.version_id.0.to_string(),
                    payload: snap.payload,
                    checksum: snap.checksum,
                })
            },
        );
        let cancel_tx_clone = cancel_tx.clone();
        let ack_handle_clone = ack_handle.clone();
        let stream = tokio_stream::StreamExt::map(stream, move |snapshot| Ok(snapshot));
        let stream = tokio_stream::StreamExt::take_until(stream, async move {
            if let Some(tx) = cancel_tx_clone.lock().await.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = ack_handle_clone.lock().await.take() {
                handle.abort();
            }
        });
        Ok(Response::new(Box::pin(stream)))
    }
}
