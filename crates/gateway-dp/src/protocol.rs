use gateway_core::ConfigVersionId;
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Response;
use tonic::transport::Channel;
use tracing;

pub mod proto {
    tonic::include_proto!("gateway.controlplane.v1");
}

#[derive(Clone, Debug)]
pub struct SnapshotMessage {
    pub version_id: ConfigVersionId,
    pub payload: Vec<u8>,
    pub checksum: String,
}

pub struct SnapshotClient {
    // Kept for potential future RPC calls; currently only `ack_tx` is used.
    // See connect()/stream_snapshots() and ack() for current usage.
    #[allow(dead_code)]
    client: proto::control_plane_client::ControlPlaneClient<Channel>,
    ack_tx: mpsc::Sender<proto::SnapshotAck>,
}

impl SnapshotClient {
    pub async fn connect(endpoint: String) -> anyhow::Result<(Self, SnapshotStream)> {
        let client = proto::control_plane_client::ControlPlaneClient::connect(endpoint).await?;
        let (ack_tx, ack_rx) = mpsc::channel(32);
        let ack_stream = ReceiverStream::new(ack_rx);
        let response = client.clone().stream_snapshots(ack_stream).await?;
        let stream = SnapshotStream::new(response);
        Ok((Self { client, ack_tx }, stream))
    }

    pub async fn ack(
        &self,
        version_id: ConfigVersionId,
        applied: bool,
        error: Option<String>,
    ) -> anyhow::Result<()> {
        self.ack_tx
            .send(proto::SnapshotAck {
                version_id: version_id.0.to_string(),
                applied,
                error: error.unwrap_or_default(),
            })
            .await
            .map_err(|e| anyhow::anyhow!(e.to_string()))
    }
}

pub struct SnapshotStream {
    inner: Response<tonic::Streaming<proto::Snapshot>>,
}

impl SnapshotStream {
    fn new(response: Response<tonic::Streaming<proto::Snapshot>>) -> Self {
        Self { inner: response }
    }

    pub async fn next(&mut self) -> Option<SnapshotMessage> {
        let message = self.inner.get_mut().next().await?;
        let snapshot = match message {
            Ok(snapshot) => snapshot,
            Err(err) => {
                tracing::error!(
                    error = %err,
                    "SnapshotStream::next() received error from control plane stream"
                );
                return None;
            }
        };
        
        let version_id_str = snapshot.version_id.clone();
        let version_id = match version_id_str.parse() {
            Ok(uuid) => ConfigVersionId(uuid),
            Err(parse_err) => {
                tracing::error!(
                    version_id = %version_id_str,
                    error = %parse_err,
                    "SnapshotStream::next() failed to parse version_id as UUID in SnapshotMessage, using nil UUID"
                );
                ConfigVersionId(uuid::Uuid::nil())
            }
        };
        
        Some(SnapshotMessage {
            version_id,
            payload: snapshot.payload,
            checksum: snapshot.checksum,
        })
    }
}

pub struct SnapshotAck {
    pub version_id: ConfigVersionId,
    pub applied: bool,
    pub error: Option<String>,
}

impl SnapshotAck {
    pub fn success(version_id: ConfigVersionId) -> Self {
        Self {
            version_id,
            applied: true,
            error: None,
        }
    }

    pub fn failure(version_id: ConfigVersionId, error: String) -> Self {
        Self {
            version_id,
            applied: false,
            error: Some(error),
        }
    }
}
