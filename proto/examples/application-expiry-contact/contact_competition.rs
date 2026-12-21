use core::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};
use std::sync::{Arc, Mutex, OnceLock};

use hardy_bpa::{
    Bytes, async_trait,
    bpa::{Bpa, BpaRegistration},
    cla,
    node_ids::NodeIds,
    services::{self, ApplicationSink, SendOptions},
    storage::{BundleMemStorage, BundleStorage},
    stream::{Receiver, Segment, buffer_stream},
};
use hardy_bpv7::{
    bundle::Id,
    eid::{Eid, NodeId, Service},
    parse::parse,
    status_report::ReasonCode,
};
use time::OffsetDateTime;
use tokio::{
    sync::Mutex as AsyncMutex,
    time::{Instant, sleep_until, timeout},
};

const STALE_ADU_BYTES: usize = 20_000_000;
const LIVE_ADU_BYTES: usize = 4_096;
const RATE_BYTES_PER_SEC: u64 = 20_000_000;
const CONTACT_LENGTH: Duration = Duration::from_millis(1_800);
const LIVE_RELEASE: Duration = Duration::from_millis(250);
const STALE_REQUEST_TTL: Duration = Duration::from_secs(2);
const CLIENT_QUEUE: Duration = Duration::from_millis(1_500);

#[derive(Default)]
struct Application {
    sink: OnceLock<Box<dyn ApplicationSink>>,
    deliveries: Mutex<Vec<(Id, Instant, Bytes)>>,
}

#[async_trait]
impl services::Application for Application {
    async fn on_register(&self, _source: &Eid, sink: Box<dyn ApplicationSink>) {
        assert!(self.sink.set(sink).is_ok());
    }

    async fn on_unregister(&self) {}

    async fn on_deliver(
        &self,
        id: &Id,
        _expiry: OffsetDateTime,
        _ack_requested: bool,
        total_len: u64,
        stream: &mut dyn Receiver<Segment>,
    ) -> services::Result<()> {
        let payload = buffer_stream(stream, total_len).await?;
        self.deliveries
            .lock()
            .unwrap()
            .push((id.clone(), Instant::now(), payload));
        Ok(())
    }

    async fn on_status_notify(
        &self,
        _id: &Id,
        _source: &Eid,
        _kind: services::StatusNotify,
        _reason: ReasonCode,
        _timestamp: Option<OffsetDateTime>,
    ) {
    }
}

struct Transfer {
    id: Id,
    bytes: u64,
    start: Instant,
    finish: Instant,
    finished_at: OffsetDateTime,
}

#[derive(Default)]
struct Contact {
    sink: OnceLock<Box<dyn cla::Sink>>,
    receiver: Option<Arc<Contact>>,
    closes: OnceLock<Instant>,
    lane: AsyncMutex<()>,
    offers: Mutex<Vec<(Id, u64)>>,
    transfers: Mutex<Vec<Transfer>>,
}

#[async_trait]
impl cla::Cla for Contact {
    async fn on_register(
        &self,
        sink: Box<dyn cla::Sink>,
        _nodes: &[NodeId],
        _max_bundle_size: Option<NonZeroU64>,
    ) {
        assert!(self.sink.set(sink).is_ok());
    }

    async fn on_unregister(&self) {}

    async fn forward(
        &self,
        _lane: Option<u32>,
        _address: &cla::ClaAddress,
        id: &Id,
        total_len: u64,
        stream: &mut dyn Receiver<Segment>,
    ) -> cla::Result<cla::ForwardBundleResult> {
        self.offers.lock().unwrap().push((id.clone(), total_len));
        let _lane = self.lane.lock().await;
        let mut wire = buffer_stream(stream, total_len).await?;
        assert_eq!(u64::try_from(wire.len()).unwrap(), total_len);
        let start = Instant::now();
        let duration =
            Duration::from_nanos((total_len * 1_000_000_000).div_ceil(RATE_BYTES_PER_SEC));
        let end = start + duration;
        // The contact admits only whole bundles that fit in the remaining capacity.
        if end > *self.closes.get().unwrap() {
            return Ok(cla::ForwardBundleResult::NoNeighbour);
        }
        sleep_until(end).await;
        self.transfers.lock().unwrap().push(Transfer {
            id: id.clone(),
            bytes: total_len,
            start,
            finish: Instant::now(),
            finished_at: OffsetDateTime::now_utc(),
        });
        let receiver = self.receiver.as_ref().unwrap().sink.get().unwrap();
        assert_eq!(
            receiver.dispatch(None, None, &mut wire).await?,
            cla::Acceptance::Accepted
        );
        Ok(cla::ForwardBundleResult::Sent)
    }
}

async fn node(
    address: &str,
    contact: Arc<Contact>,
    bundles: Arc<BundleMemStorage>,
) -> (Bpa, Arc<Application>) {
    let node = address.parse::<NodeId>().unwrap();
    let node_ids = NodeIds::try_from([node].as_slice()).unwrap();
    let bpa = Bpa::builder()
        .node_ids(node_ids)
        .bundle_storage(bundles)
        .build()
        .await
        .unwrap();
    bpa.start(false).await;
    bpa.register_cla(
        "return-contact".into(),
        contact,
        None,
        cla::ClaInit {
            lane_count: Some(NonZeroU32::MIN),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let app = Arc::new(Application::default());
    bpa.register_application(Service::Ipn(42), app.clone())
        .await
        .unwrap();
    (bpa, app)
}

fn elapsed_ms(start: Instant, end: Instant) -> f64 {
    end.duration_since(start).as_secs_f64() * 1_000.0
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExpiryPolicy {
    Relative,
    Bounded,
    FreshRelative,
    FreshBounded,
}

struct QueuedReply {
    id: Id,
    expiry: OffsetDateTime,
    requested_lifetime: Duration,
    wire_lifetime: Duration,
}

async fn replay(label: &str, policy: Option<ExpiryPolicy>, live_deadline_ms: u64) {
    let rx_contact = Arc::new(Contact::default());
    let tx_contact = Arc::new(Contact {
        receiver: Some(rx_contact.clone()),
        ..Default::default()
    });
    let queued = Arc::new(BundleMemStorage::new(None, None));
    let (rx_bpa, receiver) = node(
        "ipn:110.0",
        rx_contact,
        Arc::new(BundleMemStorage::new(None, None)),
    )
    .await;
    let (tx_bpa, sender) = node("ipn:120.0", tx_contact.clone(), queued.clone()).await;
    let tx = sender.sink.get().unwrap();
    let contact_sink = tx_contact.sink.get().unwrap();
    let destination: Eid = "ipn:110.42".parse().unwrap();
    let peer = cla::ClaAddress::Private(Bytes::from_static(b"return"));
    let peer_nodes = ["ipn:110.0".parse::<NodeId>().unwrap()];
    let decision = Instant::now();
    let stale_deadline = OffsetDateTime::now_utc() + STALE_REQUEST_TTL;
    sleep_until(decision + CLIENT_QUEUE).await;
    let stale_reply = if let Some(policy) = policy {
        let cap = matches!(policy, ExpiryPolicy::Bounded | ExpiryPolicy::FreshBounded);
        let payload = Bytes::from(vec![0x87; STALE_ADU_BYTES]);
        let requested_lifetime = match policy {
            ExpiryPolicy::Relative | ExpiryPolicy::Bounded => STALE_REQUEST_TTL,
            ExpiryPolicy::FreshRelative | ExpiryPolicy::FreshBounded => {
                let remaining = stale_deadline - OffsetDateTime::now_utc();
                assert!(
                    remaining.whole_milliseconds() > 0,
                    "The stale reply must still be valid at submission"
                );
                Duration::from_millis(remaining.whole_milliseconds().try_into().unwrap())
            }
        };
        let id = tx
            .send(
                destination.clone(),
                payload,
                requested_lifetime,
                Some(SendOptions {
                    expiry: cap.then_some(stale_deadline),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert!(
            OffsetDateTime::now_utc() < stale_deadline,
            "Stale reply was accepted too late"
        );
        let (tx, rx) = hardy_async::channel::unbounded();
        queued.recover(&tx).await.unwrap();
        drop(tx);
        let (name, _) = rx.recv().await.expect("Accepted reply was never queued");
        assert!(
            rx.recv().await.is_err(),
            "Multiple bundles queued before the contact"
        );
        let wire = queued.load(&name).await.unwrap().unwrap();
        let primary = parse(wire).unwrap().bundle.primary;
        assert_eq!(primary.id, id);
        let expiry = primary.id.timestamp.as_datetime().unwrap() + primary.lifetime;
        if cap {
            assert!(expiry <= stale_deadline);
            assert!(primary.lifetime <= requested_lifetime);
            if primary.lifetime < requested_lifetime {
                assert!((stale_deadline - expiry).whole_nanoseconds() < 1_000_000);
            }
        } else {
            assert_eq!(primary.lifetime, requested_lifetime);
        }
        Some(QueuedReply {
            id,
            expiry,
            requested_lifetime,
            wire_lifetime: primary.lifetime,
        })
    } else {
        None
    };

    sleep_until(decision + STALE_REQUEST_TTL + Duration::from_millis(100)).await;
    let opens = Instant::now();
    let closes = opens + CONTACT_LENGTH;
    let live_deadline = opens + Duration::from_millis(live_deadline_ms);
    let opened_at = OffsetDateTime::now_utc();
    assert!(opened_at > stale_deadline);
    let sends_stale = policy == Some(ExpiryPolicy::Relative);
    if let Some(reply) = &stale_reply {
        assert_eq!(reply.expiry > opened_at, sends_stale);
    }
    assert!(tx_contact.closes.set(closes).is_ok());
    assert!(
        contact_sink
            .add_peer(peer.clone(), &peer_nodes)
            .await
            .unwrap()
    );
    sleep_until(opens + LIVE_RELEASE).await;
    let live_payload = Bytes::from((0..=250).cycle().take(LIVE_ADU_BYTES).collect::<Vec<_>>());
    // The live application's deadline is measured separately from its BP lifetime.
    let live_released = Instant::now();
    let live_id = tx
        .send(
            destination,
            live_payload.clone(),
            Duration::from_secs(3),
            None,
        )
        .await
        .unwrap();
    let live_accepted = Instant::now();
    assert!(
        live_accepted < live_deadline,
        "Live send was not accepted before its application deadline"
    );

    sleep_until(closes).await;
    assert!(contact_sink.remove_peer(&peer).await.unwrap());
    tx_bpa.shutdown().await;
    rx_bpa.shutdown().await;

    let transfers = tx_contact.transfers.lock().unwrap();
    let offers = tx_contact.offers.lock().unwrap();
    let deliveries = receiver.deliveries.lock().unwrap();
    assert_eq!(
        offers.len(),
        transfers.len(),
        "An offer did not cross the contact"
    );
    assert_eq!(
        deliveries.len(),
        transfers.len(),
        "A transfer did not reach the receiver"
    );
    assert_eq!(
        transfers.last().unwrap().id,
        live_id,
        "Live reply never crossed the contact"
    );
    let (_, live_received, live_bytes) = deliveries
        .iter()
        .find(|(id, _, _)| id == &live_id)
        .expect("Live reply never reached the receiving Application");
    assert_eq!(live_bytes, &live_payload);
    let on_time = *live_received <= live_deadline;
    let stale_bytes = if sends_stale {
        assert_eq!(transfers.len(), 2);
        let stale = &transfers[0];
        let QueuedReply {
            id: stale_id,
            expiry,
            ..
        } = stale_reply.as_ref().unwrap();
        assert_eq!(&stale.id, stale_id);
        assert_eq!((&offers[0].0, offers[0].1), (stale_id, stale.bytes));
        assert!(
            stale.finished_at < *expiry,
            "Legacy bundle expired on the modeled contact"
        );
        let (_, _, payload) = deliveries.iter().find(|(id, _, _)| id == stale_id).unwrap();
        assert_eq!(payload.len(), STALE_ADU_BYTES);
        assert!(payload.iter().all(|byte| *byte == 0x87));
        assert!(
            stale.start < live_released && live_released < stale.finish,
            "Stale transfer did not occupy live release: {:.3} / {:.3} / {:.3} ms",
            elapsed_ms(opens, stale.start),
            elapsed_ms(opens, live_released),
            elapsed_ms(opens, stale.finish)
        );
        assert!(stale.finish <= transfers[1].start);
        if live_deadline_ms == 650 {
            // Serialization alone misses the deadline, even with zero receiver processing.
            assert!(stale.start + Duration::from_secs(1) > live_deadline);
        }
        assert!(stale.bytes >= u64::try_from(STALE_ADU_BYTES).unwrap());
        stale.bytes
    } else {
        assert_eq!(offers.as_slice(), &[(live_id, transfers[0].bytes)]);
        0
    };
    assert_eq!(on_time, !sends_stale || live_deadline_ms > 1_000);
    assert!(*live_received < closes);
    println!(
        "{label},{stale_bytes},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{live_deadline_ms},{:.3},{on_time},{:.3},{:.3}",
        (opened_at - stale_deadline).as_seconds_f64() * 1_000.0,
        stale_reply
            .as_ref()
            .map_or(f64::NAN, |reply| (reply.expiry - stale_deadline)
                .as_seconds_f64()
                * 1_000.0),
        elapsed_ms(opens, live_released),
        elapsed_ms(opens, live_accepted),
        elapsed_ms(opens, transfers[0].start),
        elapsed_ms(opens, transfers[0].finish),
        elapsed_ms(opens, *live_received),
        stale_reply
            .as_ref()
            .map_or(f64::NAN, |reply| reply.requested_lifetime.as_secs_f64()
                * 1_000.0),
        stale_reply
            .as_ref()
            .map_or(f64::NAN, |reply| reply.wire_lifetime.as_secs_f64()
                * 1_000.0),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn contact_competition() {
    println!(
        "case,stale_bundle_bytes,open_after_stale_deadline_ms,stale_bp_expiry_minus_request_deadline_ms,live_submitted_ms,live_accepted_ms,first_transfer_start_ms,first_transfer_finish_ms,live_deadline_ms,live_application_delivery_ms,on_time,stale_requested_lifetime_ms,stale_wire_lifetime_ms"
    );
    for (label, policy, live_deadline_ms) in [
        ("relative_only", Some(ExpiryPolicy::Relative), 650),
        ("bounded", Some(ExpiryPolicy::Bounded), 650),
        ("fresh_relative", Some(ExpiryPolicy::FreshRelative), 650),
        ("fresh_bounded", Some(ExpiryPolicy::FreshBounded), 650),
        ("live_only", None, 650),
        (
            "relative_only_roomy_deadline",
            Some(ExpiryPolicy::Relative),
            1_650,
        ),
    ] {
        // This bounds a stalled native callback or shutdown.
        timeout(
            Duration::from_secs(10),
            replay(label, policy, live_deadline_ms),
        )
        .await
        .unwrap_or_else(|_| panic!("Contact replay stalled in {label}"));
    }
}
