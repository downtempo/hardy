#![cfg(all(feature = "server", feature = "client"))]

use core::num::NonZeroU64;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock},
    time::Duration,
};

use hardy_async::TaskPool;
use hardy_bpa::{
    Bytes, async_trait,
    bpa::{Bpa, BpaRegistration},
    cla::{self, Acceptance, Cla, ClaAddress, ClaInit, ForwardBundleResult, Sink},
    node_ids::NodeIds,
    stream::{Receiver, Segment},
};
use hardy_bpv7::{
    builder::Builder, bundle::Id, creation_timestamp::CreationTimestamp, eid::NodeId,
};
use hardy_proto::{
    application::{
        Delivery, ReceiveMetadata, ReceiveRequest, Register, SubscribeRequest, SubscribeResponse,
        Unregister, application_service_client::ApplicationServiceClient,
        application_service_server::ApplicationServiceServer, receive_request, receive_response,
        register, subscribe_request, subscribe_response,
    },
    client::BpaClient,
    server::{ApplicationServiceImpl, Limits},
};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Semaphore, mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep_until, timeout},
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Channel, Server, server::TcpIncoming};

type Client = ApplicationServiceClient<Channel>;
const ARCHIVE_BYTES: usize = 20_000_000;
const STATUS_BYTES: usize = 4_096;
const CHUNK_BYTES: usize = 1_000_000;
const ARCHIVE_RATE: u64 = 230_000_000;
const SOURCE: &str = "ipn:220.42";
const REPETITIONS: usize = 8;

#[derive(Default)]
struct Ingress {
    sink: OnceLock<Box<dyn Sink>>,
}

#[async_trait]
impl Cla for Ingress {
    async fn on_register(
        &self,
        sink: Box<dyn Sink>,
        _nodes: &[NodeId],
        _limit: Option<NonZeroU64>,
    ) {
        assert!(self.sink.set(sink).is_ok());
    }

    async fn on_unregister(&self) {}

    async fn forward(
        &self,
        _lane: Option<u32>,
        _address: &ClaAddress,
        _id: &Id,
        _len: u64,
        _stream: &mut dyn Receiver<Segment>,
    ) -> cla::Result<ForwardBundleResult> {
        unreachable!("The fixture uses local destination endpoints");
    }
}

#[derive(Clone)]
struct Spec {
    marker: u8,
    len: usize,
    endpoint: String,
}

struct Offer {
    id: String,
    spec: Spec,
    data: Bytes,
}

impl Offer {
    fn new(endpoint: &str, marker: u8, len: usize) -> Self {
        let (bundle, bytes) = Builder::new(SOURCE.parse().unwrap(), endpoint.parse().unwrap())
            .with_lifetime(Duration::from_secs(10))
            .with_payload(Cow::Owned(vec![marker; len]))
            .build(CreationTimestamp::now())
            .unwrap();
        Self {
            id: bundle.primary.id.to_key(),
            spec: Spec {
                marker,
                len,
                endpoint: endpoint.into(),
            },
            data: Bytes::from(bytes),
        }
    }

    async fn dispatch(&self, ingress: &Ingress) -> (Instant, Instant) {
        let submitted = Instant::now();
        let mut data = self.data.clone();
        assert_eq!(
            ingress
                .sink
                .get()
                .unwrap()
                .dispatch(None, None, &mut data)
                .await
                .unwrap(),
            Acceptance::Accepted,
        );
        (submitted, Instant::now())
    }
}

struct Complete {
    id: String,
    announced: Instant,
    first_payload: Instant,
    ready: Instant,
    rpc_closed: Instant,
}

struct Archive {
    writer: Mutex<()>,
    threshold: usize,
    reached: mpsc::UnboundedSender<(usize, Instant)>,
    resume: Semaphore,
}

fn cumulative_service(bytes: usize) -> Duration {
    let bytes = u64::try_from(bytes).unwrap();
    Duration::from_nanos((bytes * 1_000_000_000).div_ceil(ARCHIVE_RATE))
}

async fn collect(
    mut client: Client,
    token: Bytes,
    delivery: Delivery,
    spec: Spec,
    announced: Instant,
    archive: Arc<Archive>,
) -> Complete {
    let bulk = spec.len == ARCHIVE_BYTES;
    // Admit one archive Receive at a time to the shared client writer.
    let writer = if bulk {
        Some(archive.writer.lock().await)
    } else {
        None
    };
    let (tx, rx) = mpsc::channel(2);
    tx.send(ReceiveRequest {
        request: Some(receive_request::Request::Metadata(ReceiveMetadata {
            session_token: token,
            bundle_id: delivery.bundle_id.clone(),
        })),
    })
    .await
    .unwrap();
    let mut stream = client
        .receive(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    let mut origin = Instant::now();
    let mut bytes = 0;
    let mut first = None;
    while let Some(message) = stream.message().await.unwrap() {
        let (chunk, last) = match message.response.unwrap() {
            receive_response::Response::Chunk(chunk) => (chunk, false),
            receive_response::Response::LastChunk(chunk) => (chunk, true),
        };
        if !chunk.is_empty() {
            first.get_or_insert_with(Instant::now);
        }
        assert!(chunk.iter().all(|byte| *byte == spec.marker));
        let before = bytes;
        bytes += chunk.len();
        assert!(bytes <= spec.len);
        if bulk {
            sleep_until(origin + cumulative_service(bytes)).await;
            if spec.marker == 17 && before < archive.threshold && bytes >= archive.threshold {
                let reached = Instant::now();
                archive.reached.send((bytes, reached)).unwrap();
                archive.resume.acquire().await.unwrap().forget();
                origin += Instant::now() - reached;
            }
        }
        if last {
            assert_eq!(bytes, spec.len);
            let ready = Instant::now();
            drop(writer);
            tx.send(ReceiveRequest {
                request: Some(receive_request::Request::Ack(())),
            })
            .await
            .unwrap();
            assert!(
                stream.message().await.unwrap().is_none(),
                "Unexpected frame after explicit ACK"
            );
            return Complete {
                id: delivery.bundle_id,
                announced,
                first_payload: first.unwrap(),
                ready,
                rpc_closed: Instant::now(),
            };
        }
    }
    panic!("Receive ended before the declared payload length was verified")
}

struct Session {
    endpoint: String,
    token: Bytes,
    control: mpsc::Sender<SubscribeRequest>,
    events: tonic::Streaming<SubscribeResponse>,
}

async fn register(mut client: Client, service: u32) -> Session {
    let (control, requests) = mpsc::channel(2);
    control
        .send(SubscribeRequest {
            request: Some(subscribe_request::Request::Register(Register {
                service_id: Some(register::ServiceId::Ipn(service)),
                max_chunk_size: Some(u64::try_from(CHUNK_BYTES).unwrap()),
            })),
        })
        .await
        .unwrap();
    let mut events = client
        .subscribe(ReceiverStream::new(requests))
        .await
        .unwrap()
        .into_inner();
    let event = events.message().await.unwrap().unwrap();
    let Some(subscribe_response::Event::Registration(registration)) = event.event else {
        panic!("First Subscribe response is not a registration")
    };
    assert_eq!(
        registration.sizes.unwrap().max_chunk_size,
        u64::try_from(CHUNK_BYTES).unwrap(),
    );
    Session {
        endpoint: registration.endpoint_id,
        token: registration.session_token,
        control,
        events,
    }
}

struct Pump {
    client: Client,
    specs: Arc<HashMap<String, Spec>>,
    archive: Arc<Archive>,
    announcements: mpsc::UnboundedSender<String>,
    completed: mpsc::UnboundedSender<Complete>,
}

async fn pump(mut session: Session, collector: Arc<Pump>) {
    let mut calls = JoinSet::new();
    loop {
        tokio::select! {
            incoming = session.events.message() => {
                let Some(event) = incoming.unwrap() else { break; };
                let Some(subscribe_response::Event::Delivery(delivery)) = event.event else {
                    panic!("Unexpected event in a subscribed receiver")
                };
                let announced = Instant::now();
                let spec = collector.specs.get(&delivery.bundle_id).unwrap().clone();
                assert_eq!(session.endpoint, spec.endpoint);
                assert_eq!(delivery.adu_size, u64::try_from(spec.len).unwrap());
                assert_eq!(delivery.source.parse::<hardy_bpv7::eid::Eid>().unwrap(), SOURCE.parse().unwrap());
                collector.announcements.send(delivery.bundle_id.clone()).unwrap();
                calls.spawn(collect(
                    collector.client.clone(), session.token.clone(), delivery, spec,
                    announced, collector.archive.clone(),
                ));
            }
            joined = calls.join_next(), if !calls.is_empty() => {
                collector.completed.send(joined.unwrap().unwrap()).unwrap();
            }
        }
    }
    assert!(
        calls.is_empty(),
        "Subscription closed while Receive calls were still open"
    );
}

struct Harness {
    bpa: Arc<Bpa>,
    client: Client,
    ingress: Arc<Ingress>,
    stop: oneshot::Sender<()>,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

async fn harness() -> Harness {
    let nodes = NodeIds::try_from(["ipn:110.0".parse::<NodeId>().unwrap()].as_slice()).unwrap();
    let bpa = Arc::new(Bpa::builder().node_ids(nodes).build().await.unwrap());
    bpa.start(false).await;
    let ingress = Arc::new(Ingress::default());
    bpa.register_cla(
        "receiver-fixture".into(),
        ingress.clone(),
        None,
        ClaInit::default(),
    )
    .await
    .unwrap();
    let service =
        ApplicationServiceImpl::with_limits(bpa.clone(), TaskPool::new(), Limits::default());
    let (stop, stopped) = oneshot::channel();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let incoming = TcpIncoming::from(listener).with_nodelay(Some(true));
    let server = tokio::spawn(
        Server::builder()
            .add_service(ApplicationServiceServer::new(service))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = stopped.await;
            }),
    );
    let channel = BpaClient::default_endpoint(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let client = Client::new(channel);
    Harness {
        bpa,
        client,
        ingress,
        stop,
        server,
    }
}

#[derive(Clone, Copy)]
struct Arm {
    label: &'static str,
    bulk_service: u32,
    status_service: u32,
    bulk_lanes: usize,
}

const ARMS: [Arm; 4] = [
    Arm {
        label: "shared_serial",
        bulk_service: 45,
        status_service: 45,
        bulk_lanes: 1,
    },
    Arm {
        label: "separate_serial",
        bulk_service: 45,
        status_service: 46,
        bulk_lanes: 1,
    },
    Arm {
        label: "shared_two_lanes",
        bulk_service: 47,
        status_service: 47,
        bulk_lanes: 2,
    },
    Arm {
        label: "separate_two_bulk_lanes",
        bulk_service: 47,
        status_service: 46,
        bulk_lanes: 2,
    },
];

fn milliseconds(start: Instant, end: Instant) -> f64 {
    (end - start).as_secs_f64() * 1_000.0
}

async fn unregister(control: mpsc::Sender<SubscribeRequest>, task: JoinHandle<()>) {
    control
        .send(SubscribeRequest {
            request: Some(subscribe_request::Request::Unregister(Unregister {})),
        })
        .await
        .unwrap();
    task.await.unwrap();
}

async fn experiment(trial: usize, ahead: usize, midway: bool, arm: Arm) {
    let Harness {
        bpa,
        client,
        ingress,
        stop,
        server,
    } = harness().await;
    let archive_session = register(client.clone(), arm.bulk_service).await;
    let status_session = if arm.status_service == arm.bulk_service {
        None
    } else {
        Some(register(client.clone(), arm.status_service).await)
    };
    let status_endpoint = status_session
        .as_ref()
        .map_or(&archive_session.endpoint, |s| &s.endpoint);
    let status = Offer::new(status_endpoint, 70, STATUS_BYTES);
    let bulk: Vec<_> = if ahead == 0 {
        Vec::new()
    } else {
        [17, 34, 51]
            .into_iter()
            .map(|marker| Offer::new(&archive_session.endpoint, marker, ARCHIVE_BYTES))
            .collect()
    };

    let (announcements, mut announced_rx) = mpsc::unbounded_channel();
    let (completed, mut completed_rx) = mpsc::unbounded_channel();
    let (reached, mut reached_rx) = mpsc::unbounded_channel();
    let archive = Arc::new(Archive {
        writer: Mutex::new(()),
        threshold: if midway {
            ARCHIVE_BYTES / 2
        } else {
            CHUNK_BYTES
        },
        reached,
        resume: Semaphore::new(0),
    });
    let specs = Arc::new(
        bulk.iter()
            .chain([&status])
            .map(|offer| (offer.id.clone(), offer.spec.clone()))
            .collect(),
    );
    let collector = Arc::new(Pump {
        client,
        specs,
        archive: archive.clone(),
        announcements,
        completed,
    });
    let archive_control = archive_session.control.clone();
    let archive_pump = tokio::spawn(pump(archive_session, collector.clone()));
    let status_pump = status_session.map(|session| {
        (
            session.control.clone(),
            tokio::spawn(pump(session, collector)),
        )
    });

    let start = Instant::now();
    let (at_gate, gate_time, announced_before_status) = if ahead > 0 {
        bulk[0].dispatch(&ingress).await;
        let (at_gate, gate_time) = reached_rx.recv().await.unwrap();
        assert!(at_gate >= archive.threshold && at_gate < ARCHIVE_BYTES);
        for offer in &bulk[1..ahead] {
            offer.dispatch(&ingress).await;
        }
        let mut announced = HashSet::new();
        // The gate proves the first Receive is active. Do not wait for a
        // second Subscribe event while the client deliberately pauses it.
        while let Ok(id) = announced_rx.try_recv() {
            assert!(bulk[..ahead].iter().any(|offer| offer.id == id));
            assert!(announced.insert(id));
        }
        assert!(announced.contains(&bulk[0].id));
        assert!(announced.len() <= ahead.min(arm.bulk_lanes));
        (at_gate, Some(gate_time), announced.len())
    } else {
        (0, None, 0)
    };

    let (submitted, accepted) = status.dispatch(&ingress).await;
    archive.resume.add_permits(1);
    for offer in &bulk[ahead..] {
        offer.dispatch(&ingress).await;
    }
    let mut completed = HashMap::new();
    for _ in 0..bulk.len() + 1 {
        let delivery = completed_rx.recv().await.unwrap();
        assert!(completed.insert(delivery.id.clone(), delivery).is_none());
    }
    let urgent = completed.remove(&status.id).unwrap();
    for offer in &bulk {
        assert!(completed.contains_key(&offer.id));
    }
    unregister(archive_control, archive_pump).await;
    if let Some((control, task)) = status_pump {
        unregister(control, task).await;
    }
    assert!(completed_rx.try_recv().is_err());
    bpa.shutdown().await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();

    let bytes = ARCHIVE_BYTES * bulk.len();
    let bulk_ready_ms = completed
        .values()
        .map(|v| milliseconds(start, v.ready))
        .reduce(f64::max)
        .unwrap_or(f64::NAN);
    let bulk_ack_ms = completed
        .values()
        .map(|v| milliseconds(start, v.rpc_closed))
        .reduce(f64::max)
        .unwrap_or(f64::NAN);
    let bulk_goodput = bytes as f64 / bulk_ready_ms / 1_000.0;
    let status_admission_ms = milliseconds(submitted, accepted);
    let status_announcement_ms = milliseconds(submitted, urgent.announced);
    let status_first_ms = milliseconds(submitted, urgent.first_payload);
    let status_ready_ms = milliseconds(submitted, urgent.ready);
    let status_ack_ms = milliseconds(submitted, urgent.rpc_closed);
    let gate_wait_ms = gate_time.map_or(f64::NAN, |gate| milliseconds(gate, submitted));
    let phase = if ahead == 0 {
        "idle"
    } else if midway {
        "midway"
    } else {
        "start"
    };
    println!(
        "{trial},{phase},{ahead},{},{at_gate},{announced_before_status},{gate_wait_ms:.3},{status_admission_ms:.3},{status_announcement_ms:.3},{status_first_ms:.3},{status_ready_ms:.3},{status_ack_ms:.3},{bytes},{bulk_ready_ms:.3},{bulk_ack_ms:.3},{bulk_goodput:.3}",
        arm.label,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_application_contention() {
    let arms = if std::env::var_os("HARDY_EXPERIMENTAL_V1_LANES").is_some() {
        &ARMS[..]
    } else {
        &ARMS[..2]
    };
    println!(
        "trial,phase,bulk_ahead,configuration,bulk_received_at_gate_bytes,bulk_announcements_at_status,gate_before_status_ms,status_admission_ms,status_announcement_ms,status_first_payload_ms,status_ready_ms,status_rpc_closed_ms,bulk_payload_bytes,bulk_ready_ms,bulk_rpc_closed_ms,bulk_goodput_mb_per_s"
    );
    for trial in 0..REPETITIONS {
        for midway in [trial % 2 == 0, trial % 2 != 0] {
            for (index, ahead) in [1, 3].into_iter().enumerate() {
                for offset in 0..arms.len() {
                    let arm = arms[(offset + trial + index) % arms.len()];
                    // The timeout only bounds a stalled callback or shutdown.
                    timeout(
                        Duration::from_secs(12),
                        experiment(trial + 1, ahead, midway, arm),
                    )
                    .await
                    .unwrap_or_else(|_| panic!("Stalled {ahead}, {}", arm.label));
                }
            }
        }
        timeout(
            Duration::from_secs(12),
            experiment(trial + 1, 0, false, arms[0]),
        )
        .await
        .unwrap();
    }
}
