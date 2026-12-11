//! What a producer does once a broker no longer holds its registration, against a broker on
//! loopback that the test scripts.

use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{FutureExt, SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_util::codec::Framed;

use super::Producer;
use crate::{
    connection_manager::{ConnectionRetryOptions, OperationRetryOptions},
    error::{ConnectionError, ProducerError},
    message::{
        proto::{
            base_command::Type as CommandType,
            command_lookup_topic_response::LookupType as TopicLookupType,
            command_partitioned_topic_metadata_response::LookupType as PartitionLookupType,
            BaseCommand, CommandCloseProducer, CommandConnected, CommandError,
            CommandLookupTopicResponse, CommandPartitionedTopicMetadataResponse, CommandPong,
            CommandProducerSuccess, CommandSendReceipt, CommandSuccess, MessageIdData, ServerError,
        },
        Codec, Message,
    },
    Error, Pulsar, TokioExecutor,
};

/// How long a test waits for what must happen. Nothing a test asserts on takes a part of it.
const PATIENCE: Duration = Duration::from_secs(20);

/// What reached the broker, in the order it reached it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Registered {
        topic: String,
        producer_id: u64,
        name: Option<String>,
    },
    Refused {
        topic: String,
        producer_id: u64,
        name: Option<String>,
    },
    Stored {
        producer_id: u64,
        sequence_id: u64,
        payload: Vec<u8>,
    },
    /// A message of a producer the connection does not hold a registration of.
    Unregistered { payload: Vec<u8> },
}

/// What the broker does with the handshake of a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Handshake {
    Answered,
    /// Neither answered nor ended until a test says otherwise.
    Held,
    /// The connection ends instead.
    Ended,
}

/// The part of the broker a test changes while it runs.
#[derive(Default)]
struct Script {
    /// The refusal of each next registration, in order. Every other one is taken.
    refusals: VecDeque<ServerError>,
    /// Whether the next message of a registered producer makes the broker close that producer
    /// instead, as a broker does that unloads the topic. Every other one gets its receipt.
    closes_producer: bool,
    /// Whether the broker closes each producer right after it took its registration.
    closes_registered: bool,
}

struct Broker {
    address: std::net::SocketAddr,
    events: mpsc::UnboundedReceiver<Event>,
    script: Arc<Mutex<Script>>,
    /// Every connection accepted before a change is dropped by it.
    drops: watch::Sender<u64>,
    handshakes: watch::Sender<Handshake>,
}

impl Broker {
    async fn start(partitions: u32) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (events_tx, events) = mpsc::unbounded_channel();
        let script = Arc::new(Mutex::new(Script::default()));
        let (drops, drops_rx) = watch::channel(0);
        let (handshakes, handshakes_rx) = watch::channel(Handshake::Answered);
        let served_script = script.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let mut drops = drops_rx.clone();
                drops.mark_unchanged();
                let connection = ServedConnection {
                    stream: Framed::new(stream, Codec::default()),
                    address,
                    partitions,
                    events: events_tx.clone(),
                    script: served_script.clone(),
                    registered: BTreeSet::new(),
                };
                let handshakes = handshakes_rx.clone();
                tokio::spawn(async move {
                    tokio::select! {
                        _ = drops.changed() => {}
                        _ = connection.serve(handshakes) => {}
                    }
                });
            }
        });
        Broker {
            address,
            events,
            script,
            drops,
            handshakes,
        }
    }

    fn drop_connections(&self) {
        self.drops.send_modify(|drops| *drops += 1);
    }

    fn refuse_next_registration(&self, error: ServerError) {
        self.script.lock().unwrap().refusals.push_back(error);
    }

    fn close_producer_at_its_next_message(&self) {
        self.script.lock().unwrap().closes_producer = true;
    }

    fn close_every_producer_once_registered(&self, closes: bool) {
        self.script.lock().unwrap().closes_registered = closes;
    }

    async fn event(&mut self) -> Event {
        timeout(PATIENCE, self.events.recv())
            .await
            .expect("the broker is reached in time")
            .expect("the broker runs while the test does")
    }

    /// A client that makes one attempt at a connection and at an operation, and waits longer for an
    /// answer than any test runs.
    async fn client(&self) -> Pulsar<TokioExecutor> {
        Pulsar::builder(format!("pulsar://{}", self.address), TokioExecutor)
            .with_connection_retry_options(ConnectionRetryOptions {
                max_retries: 0,
                connection_timeout: PATIENCE * 10,
                ..Default::default()
            })
            .with_operation_retry_options(OperationRetryOptions {
                operation_timeout: PATIENCE * 10,
                max_retries: Some(0),
                ..Default::default()
            })
            .build()
            .await
            .unwrap()
    }

    async fn producer(&self) -> Producer<TokioExecutor> {
        self.client()
            .await
            .producer()
            .with_topic("persistent://public/default/kept")
            .build()
            .await
            .unwrap()
    }
}

struct ServedConnection {
    stream: Framed<TcpStream, Codec>,
    address: std::net::SocketAddr,
    partitions: u32,
    events: mpsc::UnboundedSender<Event>,
    script: Arc<Mutex<Script>>,
    registered: BTreeSet<u64>,
}

impl ServedConnection {
    async fn serve(mut self, mut handshakes: watch::Receiver<Handshake>) {
        while let Some(Ok(message)) = self.stream.next().await {
            if message.command.connect.is_some() {
                let decided = handshakes
                    .wait_for(|handshake| *handshake != Handshake::Held)
                    .await
                    .map(|handshake| *handshake);
                let Ok(Handshake::Answered) = decided else {
                    return;
                };
            }
            let registers = message.command.producer.as_ref().map(|p| p.producer_id);
            let Some(command) = self.answer(message) else {
                continue;
            };
            let mut replies = vec![command];
            if let Some(producer_id) = registers {
                let closes = self.script.lock().unwrap().closes_registered;
                if closes && self.registered.remove(&producer_id) {
                    replies.push(Self::closed(producer_id));
                }
            }
            // Written together, so that the client reads them in one turn.
            for command in replies {
                let reply = Message {
                    command,
                    payload: None,
                };
                if self.stream.feed(reply).await.is_err() {
                    return;
                }
            }
            if self.stream.flush().await.is_err() {
                return;
            }
        }
    }

    fn closed(producer_id: u64) -> BaseCommand {
        BaseCommand {
            r#type: CommandType::CloseProducer as i32,
            close_producer: Some(CommandCloseProducer {
                producer_id,
                request_id: u64::MAX,
            }),
            ..Default::default()
        }
    }

    fn report(&self, event: Event) {
        let _ = self.events.send(event);
    }

    fn answer(&mut self, message: Message) -> Option<BaseCommand> {
        let command = message.command;
        if command.connect.is_some() {
            return Some(BaseCommand {
                r#type: CommandType::Connected as i32,
                connected: Some(CommandConnected {
                    server_version: "scripted".to_string(),
                    protocol_version: Some(12),
                    max_message_size: None,
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.partition_metadata {
            return Some(BaseCommand {
                r#type: CommandType::PartitionedMetadataResponse as i32,
                partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                    partitions: Some(self.partitions),
                    request_id: request.request_id,
                    response: Some(PartitionLookupType::Success as i32),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.lookup_topic {
            return Some(BaseCommand {
                r#type: CommandType::LookupResponse as i32,
                lookup_topic_response: Some(CommandLookupTopicResponse {
                    broker_service_url: Some(format!("pulsar://{}", self.address)),
                    response: Some(TopicLookupType::Connect as i32),
                    request_id: request.request_id,
                    authoritative: Some(true),
                    proxy_through_service_url: Some(false),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.producer {
            let refusal = self.script.lock().unwrap().refusals.pop_front();
            if let Some(error) = refusal {
                self.report(Event::Refused {
                    topic: request.topic,
                    producer_id: request.producer_id,
                    name: request.producer_name,
                });
                return Some(BaseCommand {
                    r#type: CommandType::Error as i32,
                    error: Some(CommandError {
                        request_id: request.request_id,
                        error: error as i32,
                        message: "not now".to_string(),
                    }),
                    ..Default::default()
                });
            }
            self.registered.insert(request.producer_id);
            self.report(Event::Registered {
                topic: request.topic,
                producer_id: request.producer_id,
                name: request.producer_name.clone(),
            });
            let name = match request.producer_name {
                Some(name) => name,
                None => "chosen-by-the-broker".to_string(),
            };
            return Some(BaseCommand {
                r#type: CommandType::ProducerSuccess as i32,
                producer_success: Some(CommandProducerSuccess {
                    request_id: request.request_id,
                    producer_name: name,
                    last_sequence_id: Some(-1),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        if let Some(send) = command.send {
            let payload = message.payload.expect("a send carries its message").data;
            if !self.registered.contains(&send.producer_id) {
                // A broker answers no message of a producer it does not hold a registration of.
                self.report(Event::Unregistered { payload });
                return None;
            }
            let closes_producer = std::mem::take(&mut self.script.lock().unwrap().closes_producer);
            if closes_producer {
                self.registered.remove(&send.producer_id);
                return Some(Self::closed(send.producer_id));
            }
            self.report(Event::Stored {
                producer_id: send.producer_id,
                sequence_id: send.sequence_id,
                payload,
            });
            return Some(BaseCommand {
                r#type: CommandType::SendReceipt as i32,
                send_receipt: Some(CommandSendReceipt {
                    producer_id: send.producer_id,
                    sequence_id: send.sequence_id,
                    message_id: Some(MessageIdData {
                        ledger_id: 1,
                        entry_id: send.sequence_id,
                        ..Default::default()
                    }),
                    highest_sequence_id: None,
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.close_producer {
            self.registered.remove(&request.producer_id);
            return Some(BaseCommand {
                r#type: CommandType::Success as i32,
                success: Some(CommandSuccess {
                    request_id: request.request_id,
                    schema: None,
                }),
                ..Default::default()
            });
        }
        if command.ping.is_some() {
            return Some(BaseCommand {
                r#type: CommandType::Pong as i32,
                pong: Some(CommandPong {}),
                ..Default::default()
            });
        }
        None
    }
}

/// Sends `payload` and waits for its receipt.
async fn send(producer: &mut Producer<TokioExecutor>, payload: &str) -> Result<(), Error> {
    let receipt = timeout(PATIENCE, producer.send_non_blocking(payload.to_string()))
        .await
        .expect("the message is handed over in time")?;
    timeout(PATIENCE, receipt)
        .await
        .expect("the message is answered in time")?;
    Ok(())
}

/// Waits until the producer knows that its broker no longer holds its registration.
async fn lost(producer: &Producer<TokioExecutor>) {
    timeout(PATIENCE, async {
        while producer.is_registered() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the producer learns that it lost its registration");
}

fn stored(event: Event) -> (u64, u64, Vec<u8>) {
    match event {
        Event::Stored {
            producer_id,
            sequence_id,
            payload,
        } => (producer_id, sequence_id, payload),
        event => panic!("the broker stores the message: {event:?}"),
    }
}

fn registered(event: Event) -> (u64, Option<String>) {
    match event {
        Event::Registered {
            producer_id, name, ..
        } => (producer_id, name),
        event => panic!("the producer registers: {event:?}"),
    }
}

#[tokio::test]
async fn a_producer_whose_connection_ended_registers_again_as_the_same_producer() {
    let mut broker = Broker::start(0).await;
    let mut producer = broker.producer().await;
    let (producer_id, name) = registered(broker.event().await);
    assert_eq!(name, None, "the broker names a producer that has no name");
    send(&mut producer, "first").await.unwrap();
    let (_, first_sequence, _) = stored(broker.event().await);

    broker.drop_connections();
    lost(&producer).await;
    timeout(PATIENCE, producer.reconnect())
        .await
        .unwrap()
        .unwrap();

    assert!(producer.is_registered());
    assert_eq!(
        registered(broker.event().await),
        (producer_id, Some("chosen-by-the-broker".to_string()))
    );
    send(&mut producer, "second").await.unwrap();
    let (sender, second_sequence, payload) = stored(broker.event().await);
    assert_eq!(sender, producer_id);
    assert_eq!(payload, b"second");
    assert!(
        second_sequence > first_sequence,
        "a broker that deduplicates takes the sequence of the producer's messages as it goes on"
    );
}

#[tokio::test]
async fn a_producer_the_broker_refuses_to_take_back_sends_nothing_until_it_is_registered() {
    let mut broker = Broker::start(0).await;
    let mut producer = broker.producer().await;
    registered(broker.event().await);

    broker.refuse_next_registration(ServerError::ProducerBusy);
    broker.refuse_next_registration(ServerError::ServiceNotReady);
    broker.drop_connections();
    lost(&producer).await;

    for expected in [ServerError::ProducerBusy, ServerError::ServiceNotReady] {
        let refused = match send(&mut producer, "held").await {
            Err(Error::Connection(ConnectionError::PulsarError(error, _))) => error,
            outcome => panic!("the refusal reaches the caller: {outcome:?}"),
        };
        assert_eq!(refused, Some(expected));
        assert!(!producer.is_registered());
        assert!(
            matches!(broker.event().await, Event::Refused { name: Some(_), .. }),
            "the producer asks for its own registration, not for another"
        );
    }

    send(&mut producer, "held").await.unwrap();
    registered(broker.event().await);
    let (_, _, payload) = stored(broker.event().await);
    assert_eq!(payload, b"held");
    assert!(
        broker.events.try_recv().is_err(),
        "no message reaches the broker while the producer is not registered"
    );
}

#[tokio::test]
async fn a_message_fails_when_the_broker_closes_its_producer_and_the_producer_registers_again() {
    let mut broker = Broker::start(0).await;
    let mut producer = broker.producer().await;
    let (producer_id, _) = registered(broker.event().await);

    broker.close_producer_at_its_next_message();
    match send(&mut producer, "first").await {
        Err(Error::Producer(ProducerError::Connection(ConnectionError::ProducerClosed))) => {}
        outcome => panic!("the message fails with the close: {outcome:?}"),
    }
    lost(&producer).await;

    send(&mut producer, "second").await.unwrap();
    assert_eq!(
        registered(broker.event().await),
        (producer_id, Some("chosen-by-the-broker".to_string()))
    );
    let (_, _, payload) = stored(broker.event().await);
    assert_eq!(payload, b"second");
}

#[tokio::test]
async fn a_message_registers_its_producer_once_however_often_the_broker_closes_it() {
    let mut broker = Broker::start(0).await;
    let mut producer = broker.producer().await;
    registered(broker.event().await);
    broker.drop_connections();
    lost(&producer).await;

    broker.close_every_producer_once_registered(true);
    for attempt in 0..20 {
        match send(&mut producer, "let go").await {
            Err(Error::Producer(ProducerError::Connection(ConnectionError::ProducerClosed))) => {}
            outcome => panic!("attempt {attempt} fails with the close: {outcome:?}"),
        }
        lost(&producer).await;
    }
    broker.close_every_producer_once_registered(false);
    send(&mut producer, "kept").await.unwrap();

    let mut registrations = 0;
    while let Some(Some(event)) = broker.events.recv().now_or_never() {
        match event {
            Event::Registered { .. } => registrations += 1,
            Event::Stored { payload, .. } => assert_eq!(payload, b"kept"),
            // A message can be on its way when its producer is closed.
            Event::Unregistered { payload } => assert_eq!(payload, b"let go"),
            Event::Refused { .. } => panic!("the broker refuses nothing here"),
        }
    }
    assert_eq!(
        registrations, 21,
        "each message registers the producer once"
    );
}

#[tokio::test]
async fn a_dropped_reconnect_leaves_a_later_one_to_register_the_producer() {
    let mut broker = Broker::start(0).await;
    let mut producer = broker.producer().await;
    let (producer_id, _) = registered(broker.event().await);

    // An attempt that ended leaves nothing of the lost connection, so the next one starts anew.
    broker.handshakes.send_replace(Handshake::Ended);
    broker.drop_connections();
    lost(&producer).await;
    assert!(timeout(PATIENCE, producer.reconnect())
        .await
        .unwrap()
        .is_err());

    broker.handshakes.send_replace(Handshake::Held);
    assert!(
        timeout(Duration::from_millis(50), producer.reconnect())
            .await
            .is_err(),
        "the broker does not answer, so the caller gives up on its attempt"
    );
    assert!(!producer.is_registered());

    broker.handshakes.send_replace(Handshake::Answered);
    timeout(PATIENCE, producer.reconnect())
        .await
        .expect("the producer registers once the broker answers")
        .unwrap();
    assert_eq!(registered(broker.event().await).0, producer_id);
    send(&mut producer, "after").await.unwrap();
}

#[tokio::test]
async fn a_partitioned_producer_is_registered_once_one_of_its_partitions_is() {
    let mut broker = Broker::start(3).await;
    let mut producer = broker.producer().await;
    let mut producer_ids = BTreeSet::new();
    for _ in 0..3 {
        producer_ids.insert(registered(broker.event().await).0);
    }
    assert_eq!(producer_ids.len(), 3, "each partition has its own producer");

    broker.drop_connections();
    lost(&producer).await;
    broker.refuse_next_registration(ServerError::ServiceNotReady);
    broker.refuse_next_registration(ServerError::ServiceNotReady);
    timeout(PATIENCE, producer.reconnect())
        .await
        .unwrap()
        .unwrap();
    assert!(producer.is_registered());

    // Every partition is reached again, the refused ones included, as messages are routed to them.
    for message in 0..6 {
        while send(&mut producer, &format!("message {message}"))
            .await
            .is_err()
        {}
    }
    let mut senders = BTreeSet::new();
    while let Some(Some(event)) = broker.events.recv().now_or_never() {
        match event {
            Event::Stored { producer_id, .. } => {
                senders.insert(producer_id);
            }
            Event::Registered { .. } | Event::Refused { .. } => {}
            Event::Unregistered { payload } => {
                panic!("a message reaches a partition that is not registered: {payload:?}")
            }
        }
    }
    assert_eq!(senders, producer_ids);
}

#[tokio::test]
async fn a_partitioned_producer_no_partition_takes_back_fails_with_a_refusal() {
    let mut broker = Broker::start(2).await;
    let mut producer = broker.producer().await;
    for _ in 0..2 {
        registered(broker.event().await);
    }
    broker.drop_connections();
    lost(&producer).await;
    for _ in 0..2 {
        broker.refuse_next_registration(ServerError::ServiceNotReady);
    }

    match timeout(PATIENCE, producer.reconnect()).await.unwrap() {
        Err(Error::Connection(ConnectionError::PulsarError(error, _))) => {
            assert_eq!(error, Some(ServerError::ServiceNotReady))
        }
        outcome => panic!("each partition was refused: {outcome:?}"),
    }
    assert!(!producer.is_registered());
}
