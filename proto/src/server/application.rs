use prost_types::Timestamp;
use time::OffsetDateTime;

use super::*;
use proto::service::{
    // Distinguish the gRPC option bits from the BPA struct.
    app_send_request::SendOptions as WireSendOptions,
    *,
};

type AppSink = Arc<dyn hardy_bpa::services::ApplicationSink>;

fn expiry_from_timestamp(timestamp: Timestamp) -> Result<OffsetDateTime, tonic::Status> {
    let invalid = || tonic::Status::invalid_argument("Invalid expiry timestamp");
    let nanos = u32::try_from(timestamp.nanos).map_err(|_| invalid())?;
    // google.protobuf.Timestamp spans years 0001 through 9999.
    if !(-62_135_596_800..=253_402_300_799).contains(&timestamp.seconds) {
        return Err(invalid());
    }
    OffsetDateTime::from_unix_timestamp(timestamp.seconds)
        .and_then(|date_time| date_time.replace_nanosecond(nanos))
        .map_err(|_| invalid())
}

struct Application {
    sink: Mutex<Option<AppSink>>,
    proxy: Once<RpcProxy<Result<BpaToApp, tonic::Status>, AppToBpa>>,
}

impl Application {
    fn sink(&self) -> Result<AppSink, tonic::Status> {
        self.sink
            .lock()
            .clone()
            .ok_or(tonic::Status::unavailable("Unregistered"))
    }

    async fn call(&self, msg: bpa_to_app::Msg) -> hardy_bpa::services::Result<app_to_bpa::Msg> {
        let proxy = self.proxy.get().ok_or_else(|| {
            error!("call made before on_register!");
            hardy_bpa::services::Error::Disconnected
        })?;

        match proxy.call(msg).await {
            Ok(None) => Err(hardy_bpa::services::Error::Disconnected),
            Ok(Some(msg)) => Ok(msg),
            Err(e) => Err(hardy_bpa::services::Error::Internal(e.into())),
        }
    }

    async fn send(&self, request: AppSendRequest) -> Result<bpa_to_app::Msg, tonic::Status> {
        let require_expiry = WireSendOptions::RequireExpiry as u32;
        let requires_expiry = request.options.unwrap_or_default() & require_expiry != 0;
        if requires_expiry != request.expiry.is_some() {
            return Err(tonic::Status::invalid_argument("Invalid expiry option"));
        }
        let mut options = None;
        if let Some(mut bits) = request.options {
            bits &= !require_expiry;
            let mut take_bit = |option: WireSendOptions| {
                let bit = option as u32;
                let present = bits & bit != 0;
                bits &= !bit;
                present
            };
            options = Some(hardy_bpa::services::SendOptions {
                expiry: request.expiry.map(expiry_from_timestamp).transpose()?,
                do_not_fragment: take_bit(WireSendOptions::DoNotFragment),
                request_ack: take_bit(WireSendOptions::RequestAck),
                report_status_time: take_bit(WireSendOptions::ReportStatusTime),
                notify_reception: take_bit(WireSendOptions::NotifyReception),
                notify_forwarding: take_bit(WireSendOptions::NotifyForwarding),
                notify_delivery: take_bit(WireSendOptions::NotifyDelivery),
                notify_deletion: take_bit(WireSendOptions::NotifyDeletion),
            });
            if bits != 0 {
                return Err(tonic::Status::invalid_argument("Invalid SendOptions"));
            }
        }

        self.sink()?
            .send(
                request
                    .destination
                    .parse()
                    .map_err(|e: hardy_bpv7::eid::Error| {
                        tonic::Status::invalid_argument(format!("Invalid eid: {e}"))
                    })?,
                request.payload,
                std::time::Duration::from_millis(request.lifetime),
                options,
            )
            .await
            .map(|bundle_id| {
                bpa_to_app::Msg::Send(SendResponse {
                    bundle_id: bundle_id.to_key(),
                })
            })
            .map_err(|e| tonic::Status::from_error(e.into()))
    }

    async fn unregister(&self) {
        let sink = self.sink.lock().take();
        if let Some(sink) = sink {
            sink.unregister().await;
        }
    }
}

#[async_trait]
impl hardy_bpa::services::Application for Application {
    async fn on_register(
        &self,
        _source: &hardy_bpv7::eid::Eid,
        sink: Box<dyn hardy_bpa::services::ApplicationSink>,
    ) {
        *self.sink.lock() = Some(Arc::from(sink));
    }

    async fn on_unregister(&self) {
        if self.sink.lock().take().is_none() {
            return;
        }

        if let Some(proxy) = self.proxy.get() {
            proxy.shutdown().await;
        }
    }

    // INTERIM BUFFERING: the wire protocol has no segmented payload
    // messages yet — deliveries travel as one unary AppReceiveRequest — so
    // the stream is assembled in memory via `stream::buffer_stream` before
    // marshalling. This is a deliberate stepping stone toward the full
    // streaming pipeline (chunked wire messages are the blocker); see
    // bpa/docs/streaming_pipeline_design.md.
    async fn on_deliver(
        &self,
        bundle_id: &hardy_bpv7::bundle::Id,
        expiry: time::OffsetDateTime,
        ack_requested: bool,
        total_len: u64,
        stream: &mut dyn hardy_bpa::stream::Receiver<hardy_bpa::stream::Segment>,
    ) -> hardy_bpa::services::Result<()> {
        let payload = hardy_bpa::stream::buffer_stream(stream, total_len).await?;
        match self
            .call(bpa_to_app::Msg::Receive(AppReceiveRequest {
                ack_requested,
                expiry: Some(to_timestamp(expiry)),
                payload,
                bundle_id: bundle_id.to_key(),
            }))
            .await?
        {
            app_to_bpa::Msg::Receive(_) => Ok(()),
            msg => {
                warn!("Unexpected response: {msg:?}");
                Err(hardy_bpa::services::Error::Internal(
                    tonic::Status::internal(format!("Unexpected response: {msg:?}")).into(),
                ))
            }
        }
    }

    async fn on_status_notify(
        &self,
        bundle_id: &hardy_bpv7::bundle::Id,
        from: &hardy_bpv7::eid::Eid,
        kind: hardy_bpa::services::StatusNotify,
        reason: hardy_bpv7::status_report::ReasonCode,
        timestamp: Option<time::OffsetDateTime>,
    ) {
        match self
            .call(bpa_to_app::Msg::StatusNotify(StatusNotifyRequest {
                bundle_id: bundle_id.to_key(),
                from: from.to_string(),
                kind: match kind {
                    hardy_bpa::services::StatusNotify::Received => {
                        status_notify_request::StatusKind::Received
                    }
                    hardy_bpa::services::StatusNotify::Forwarded => {
                        status_notify_request::StatusKind::Forwarded
                    }
                    hardy_bpa::services::StatusNotify::Delivered => {
                        status_notify_request::StatusKind::Delivered
                    }
                    hardy_bpa::services::StatusNotify::Deleted => {
                        status_notify_request::StatusKind::Deleted
                    }
                }
                .into(),
                reason: reason.into(),
                timestamp: timestamp.map(to_timestamp),
            }))
            .await
        {
            Ok(app_to_bpa::Msg::StatusNotify(_)) => {}
            Ok(msg) => {
                warn!("Unexpected response: {msg:?}");
            }
            Err(e) => {
                warn!("Service refused notification: {e}");
            }
        }
    }
}

struct Handler {
    app: Arc<Application>,
}

#[async_trait]
impl ProxyHandler for Handler {
    type SMsg = bpa_to_app::Msg;
    type RMsg = app_to_bpa::Msg;

    async fn on_notify(&self, msg: Self::RMsg) -> Option<Self::SMsg> {
        let msg = match msg {
            app_to_bpa::Msg::Send(msg) => self.app.send(msg).await,
            _ => {
                warn!("Ignoring unsolicited response: {msg:?}");
                return None;
            }
        };

        match msg {
            Ok(msg) => Some(msg),
            Err(e) => Some(bpa_to_app::Msg::Status(e.into())),
        }
    }

    async fn on_close(&self) {
        self.app.unregister().await;
        if let Some(proxy) = self.app.proxy.get() {
            proxy.cancel();
        }
    }
}

pub struct Service {
    bpa: Arc<dyn hardy_bpa::bpa::BpaRegistration>,
    session_tasks: hardy_async::TaskPool,
    channel_size: usize,
}

#[async_trait]
impl application_server::Application for Service {
    type RegisterStream = tokio_stream::wrappers::ReceiverStream<Result<BpaToApp, tonic::Status>>;

    async fn register(
        &self,
        request: tonic::Request<tonic::Streaming<AppToBpa>>,
    ) -> Result<tonic::Response<Self::RegisterStream>, tonic::Status> {
        let (channel_sender, rx) = tokio::sync::mpsc::channel(self.channel_size);
        let channel_receiver = request.into_inner();

        // Spawn the registration handshake and proxy — we must return the
        // response stream immediately so the client can start sending messages.
        let bpa = self.bpa.clone();
        hardy_async::spawn!(self.session_tasks, "application_session", async move {
            run_application_session(channel_sender, channel_receiver, bpa).await;
        });

        Ok(tonic::Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }
}

async fn run_application_session(
    mut channel_sender: tokio::sync::mpsc::Sender<Result<BpaToApp, tonic::Status>>,
    mut channel_receiver: tonic::Streaming<AppToBpa>,
    bpa: Arc<dyn hardy_bpa::bpa::BpaRegistration>,
) {
    let app = Arc::new(Application {
        sink: Mutex::new(None),
        proxy: Once::new(),
    });

    let result = RpcProxy::recv(&mut channel_sender, &mut channel_receiver, |msg| async {
        match msg {
            app_to_bpa::Msg::Register(request) => {
                let service_id = request
                    .service_id
                    .as_ref()
                    .map(|service_id| match service_id {
                        register_request::ServiceId::Dtn(s) => {
                            hardy_bpv7::eid::Service::Dtn(s.clone().into())
                        }
                        register_request::ServiceId::Ipn(s) => hardy_bpv7::eid::Service::Ipn(*s),
                    })
                    .ok_or_else(|| tonic::Status::invalid_argument("service_id is required"))?;
                let endpoint_id = bpa
                    .register_application(service_id, app.clone())
                    .await
                    .map(|endpoint_id| endpoint_id.to_string())
                    .map_err(|e| tonic::Status::from_error(e.into()))?;

                Ok(bpa_to_app::Msg::Register(RegisterResponse { endpoint_id }))
            }
            _ => {
                warn!("Application sent incorrect message: {msg:?}");
                Err(tonic::Status::internal(format!(
                    "Unexpected response: {msg:?}"
                )))
            }
        }
    })
    .await;

    if let Err(e) = result {
        warn!("Application registration failed: {e}");
        return;
    }

    // Start the proxy for ongoing communication
    let handler = Box::new(Handler { app: app.clone() });
    app.proxy
        .call_once(|| RpcProxy::run(channel_sender, channel_receiver, handler, Side::Server));
}

/// Create a new Application gRPC service.
pub fn new_application_service(
    bpa: &Arc<dyn hardy_bpa::bpa::BpaRegistration>,
    tasks: &hardy_async::TaskPool,
) -> application_server::ApplicationServer<Service> {
    application_server::ApplicationServer::new(Service {
        bpa: bpa.clone(),
        session_tasks: tasks.clone(),
        channel_size: 16,
    })
    .max_encoding_message_size(crate::MAX_MESSAGE_SIZE)
    .max_decoding_message_size(crate::MAX_MESSAGE_SIZE)
}
