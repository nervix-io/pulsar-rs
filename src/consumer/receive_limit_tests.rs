//! What a consumer does when its broker raises the maximum message size it announces above the
//! client's own limit and the consumer has to connect again, against a broker on loopback that
//! the test scripts.

use std::{
    net::SocketAddr,
    num::NonZeroU32,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use futures::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_util::codec::Framed;

use super::Consumer;
use crate::{
    connection_manager::{ConnectionRetryOptions, OperationRetryOptions},
    error::ConnectionError,
    message::{
        proto::{
            base_command::Type as CommandType,
            command_lookup_topic_response::LookupType as TopicLookupType,
            command_partitioned_topic_metadata_response::LookupType as PartitionLookupType,
            BaseCommand, CommandConnected, CommandLookupTopicResponse,
            CommandPartitionedTopicMetadataResponse, CommandPong, CommandSuccess,
        },
        Codec, Message, ReceiveLimit, ReceiveLimitExceeded,
    },
    Error, Pulsar, TokioExecutor,
};

/// How long a test waits for what must happen. Nothing a test asserts on takes a part of it.
const PATIENCE: Duration = Duration::from_secs(20);

/// The client's own maximum message size.
const CLIENT_MAX_MESSAGE_SIZE: u32 = 1024;

/// What reached the broker, in the order it reached it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    /// A connection's handshake, answered with this announced maximum message size.
    Connected {
        announced: u32,
    },
    Subscribed,
}

struct Broker {
    address: SocketAddr,
    /// The maximum message size the broker announces to each new connection.
    announced: Arc<AtomicU32>,
    /// Raised to close every connection the broker serves.
    cuts: watch::Sender<u64>,
    events: mpsc::UnboundedReceiver<Event>,
}

impl Broker {
    async fn start(announced: u32) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let announced = Arc::new(AtomicU32::new(announced));
        let (cuts, _) = watch::channel(0);
        let (events_tx, events) = mpsc::unbounded_channel();
        let served_announced = announced.clone();
        let served_cuts = cuts.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let connection = ServedConnection {
                    stream: Framed::new(stream, Codec::default()),
                    address,
                    announced: served_announced.clone(),
                    events: events_tx.clone(),
                };
                tokio::spawn(connection.serve(served_cuts.subscribe()));
            }
        });
        Broker {
            address,
            announced,
            cuts,
            events,
        }
    }

    /// A client under the client's own limit, which makes one attempt at a connection and at an
    /// operation and waits longer for an answer than any test runs, and every refusal its limit's
    /// observer heard of.
    async fn client(
        &self,
    ) -> Result<(Pulsar<TokioExecutor>, Arc<Mutex<Vec<ReceiveLimitExceeded>>>), Error> {
        let heard = Arc::new(Mutex::new(Vec::new()));
        let observer = heard.clone();
        let client = Pulsar::builder(format!("pulsar://{}", self.address), TokioExecutor)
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
            .with_receive_limit(ReceiveLimit::new(
                NonZeroU32::new(CLIENT_MAX_MESSAGE_SIZE).unwrap(),
                move |exceeded| observer.lock().unwrap().push(exceeded),
            ))
            .build()
            .await?;
        Ok((client, heard))
    }

    /// Announces `announced` to every later connection and closes the ones the broker serves.
    fn reconfigure(&self, announced: u32) {
        self.announced.store(announced, Ordering::SeqCst);
        self.cuts.send_modify(|cut| *cut += 1);
    }

    /// The next event the broker reports.
    async fn next_event(&mut self) -> Event {
        timeout(PATIENCE, self.events.recv())
            .await
            .expect("the broker reports in time")
            .expect("the broker keeps running")
    }

    /// Every event the broker reported so far.
    fn reported(&mut self) -> Vec<Event> {
        let mut reported = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            reported.push(event);
        }
        reported
    }
}

struct ServedConnection {
    stream: Framed<TcpStream, Codec>,
    address: SocketAddr,
    announced: Arc<AtomicU32>,
    events: mpsc::UnboundedSender<Event>,
}

impl ServedConnection {
    async fn serve(mut self, mut cuts: watch::Receiver<u64>) {
        cuts.borrow_and_update();
        loop {
            let message = tokio::select! {
                _ = cuts.changed() => return,
                message = self.stream.next() => message,
            };
            let Some(Ok(message)) = message else {
                return;
            };
            for reply in self.answer(message) {
                if self.stream.feed(reply).await.is_err() {
                    return;
                }
            }
            if self.stream.flush().await.is_err() {
                return;
            }
        }
    }

    fn command(command: BaseCommand) -> Message {
        Message {
            command,
            payload: None,
        }
    }

    fn success(request_id: u64) -> Message {
        Self::command(BaseCommand {
            r#type: CommandType::Success as i32,
            success: Some(CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        })
    }

    fn answer(&mut self, message: Message) -> Vec<Message> {
        let command = message.command;
        if command.connect.is_some() {
            let announced = self.announced.load(Ordering::SeqCst);
            let _ = self.events.send(Event::Connected { announced });
            return vec![Self::command(BaseCommand {
                r#type: CommandType::Connected as i32,
                connected: Some(CommandConnected {
                    server_version: "scripted".to_string(),
                    protocol_version: Some(12),
                    max_message_size: Some(i32::try_from(announced).unwrap()),
                }),
                ..Default::default()
            })];
        }
        if let Some(request) = command.partition_metadata {
            return vec![Self::command(BaseCommand {
                r#type: CommandType::PartitionedMetadataResponse as i32,
                partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                    partitions: Some(0),
                    request_id: request.request_id,
                    response: Some(PartitionLookupType::Success as i32),
                    ..Default::default()
                }),
                ..Default::default()
            })];
        }
        if let Some(request) = command.lookup_topic {
            return vec![Self::command(BaseCommand {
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
            })];
        }
        if let Some(request) = command.subscribe {
            let _ = self.events.send(Event::Subscribed);
            return vec![Self::success(request.request_id)];
        }
        if let Some(request) = command.close_consumer {
            return vec![Self::success(request.request_id)];
        }
        if command.ping.is_some() {
            return vec![Self::command(BaseCommand {
                r#type: CommandType::Pong as i32,
                pong: Some(CommandPong {}),
                ..Default::default()
            })];
        }
        // A flow request asks for messages, which this broker has none of.
        Vec::new()
    }
}

#[tokio::test]
async fn a_client_whose_broker_announces_more_than_its_limit_is_not_built() {
    let mut broker = Broker::start(2048).await;
    let refused = broker.client().await.err().expect("the broker is refused");
    match refused.connection_error() {
        Some(ConnectionError::AnnouncedMaxMessageSizeTooLarge {
            announced,
            max_message_size,
        }) => assert_eq!(
            (*announced, *max_message_size),
            (2048, CLIENT_MAX_MESSAGE_SIZE)
        ),
        _ => panic!("expected the announcement's refusal, got {refused:?}"),
    }
    assert_eq!(
        broker.reported(),
        vec![Event::Connected { announced: 2048 }]
    );
}

#[tokio::test]
async fn a_consumer_ends_with_the_refusal_when_its_broker_raises_its_announced_size() {
    let mut broker = Broker::start(CLIENT_MAX_MESSAGE_SIZE).await;
    let (client, heard) = broker
        .client()
        .await
        .expect("the broker is within the limit");
    let mut consumer: Consumer<Vec<u8>, TokioExecutor> = client
        .consumer()
        .with_topic("persistent://public/default/raised")
        .with_subscription("announcements")
        .build()
        .await
        .unwrap();
    assert_eq!(
        broker.next_event().await,
        Event::Connected {
            announced: CLIENT_MAX_MESSAGE_SIZE
        }
    );
    assert_eq!(broker.next_event().await, Event::Subscribed);

    // The broker restarts with a larger maximum message size, so the consumer connects again.
    broker.reconfigure(2 * CLIENT_MAX_MESSAGE_SIZE);
    let refused = timeout(PATIENCE, consumer.next())
        .await
        .expect("the consumer answers in time");
    match refused {
        Some(Err(Error::Connection(ConnectionError::AnnouncedMaxMessageSizeTooLarge {
            announced,
            max_message_size,
        }))) => assert_eq!(
            (announced, max_message_size),
            (2 * CLIENT_MAX_MESSAGE_SIZE, CLIENT_MAX_MESSAGE_SIZE)
        ),
        Some(Ok(_)) => panic!("the consumer read a message the broker never sent"),
        Some(Err(error)) => panic!("expected the announcement's refusal, got {error:?}"),
        None => panic!("the consumer ended without saying why"),
    }
    assert_eq!(
        *heard.lock().unwrap(),
        vec![ReceiveLimitExceeded::Announced {
            announced: 2 * CLIENT_MAX_MESSAGE_SIZE,
            max_message_size: CLIENT_MAX_MESSAGE_SIZE,
        }]
    );

    // The consumer ends rather than connecting again, which the broker would refuse alike.
    let after = timeout(PATIENCE, consumer.next())
        .await
        .expect("the consumer answers in time");
    assert!(after.is_none(), "the consumer ends after its error");
    assert_eq!(
        broker.reported(),
        vec![Event::Connected {
            announced: 2 * CLIENT_MAX_MESSAGE_SIZE
        }]
    );
}
