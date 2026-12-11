//! What a consumer does when its broker sends a frame larger than the maximum message size the
//! broker announced, against a broker on loopback that the test scripts.

use std::{net::SocketAddr, time::Duration};

use futures::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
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
            BaseCommand, CommandConnected, CommandLookupTopicResponse, CommandMessage,
            CommandPartitionedTopicMetadataResponse, CommandPong, CommandSuccess, MessageIdData,
        },
        Codec, Message, Metadata, Payload, MESSAGE_SIZE_FRAME_PADDING,
    },
    Error, Pulsar, TokioExecutor,
};

/// How long a test waits for what must happen. Nothing a test asserts on takes a part of it.
const PATIENCE: Duration = Duration::from_secs(20);

/// The maximum message size the scripted broker announces.
const ANNOUNCED_MAX_MESSAGE_SIZE: u32 = 1024;

/// What reached the broker, in the order it reached it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Subscribed,
}

struct Broker {
    address: SocketAddr,
    events: mpsc::UnboundedReceiver<Event>,
}

impl Broker {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (events_tx, events) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let connection = ServedConnection {
                    stream: Framed::new(stream, Codec::default()),
                    address,
                    events: events_tx.clone(),
                };
                tokio::spawn(connection.serve());
            }
        });
        Broker { address, events }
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
    events: mpsc::UnboundedSender<Event>,
}

impl ServedConnection {
    async fn serve(mut self) {
        while let Some(Ok(message)) = self.stream.next().await {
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

    fn answer(&mut self, message: Message) -> Vec<Message> {
        let command = message.command;
        if command.connect.is_some() {
            return vec![Self::command(BaseCommand {
                r#type: CommandType::Connected as i32,
                connected: Some(CommandConnected {
                    server_version: "scripted".to_string(),
                    protocol_version: Some(12),
                    max_message_size: Some(ANNOUNCED_MAX_MESSAGE_SIZE as i32),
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
            return vec![Self::command(BaseCommand {
                r#type: CommandType::Success as i32,
                success: Some(CommandSuccess {
                    request_id: request.request_id,
                    schema: None,
                }),
                ..Default::default()
            })];
        }
        if let Some(flow) = command.flow {
            // A message larger than the maximum message size the broker announced, as a broken
            // broker or a tampered link could send.
            return vec![Message {
                command: BaseCommand {
                    r#type: CommandType::Message as i32,
                    message: Some(CommandMessage {
                        consumer_id: flow.consumer_id,
                        message_id: MessageIdData {
                            ledger_id: 1,
                            entry_id: 1,
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                payload: Some(Payload {
                    metadata: Metadata {
                        producer_name: "producer".to_string(),
                        ..Default::default()
                    },
                    data: vec![b'x'; 20 * 1024],
                }),
            }];
        }
        if let Some(request) = command.close_consumer {
            return vec![Self::command(BaseCommand {
                r#type: CommandType::Success as i32,
                success: Some(CommandSuccess {
                    request_id: request.request_id,
                    schema: None,
                }),
                ..Default::default()
            })];
        }
        if command.ping.is_some() {
            return vec![Self::command(BaseCommand {
                r#type: CommandType::Pong as i32,
                pong: Some(CommandPong {}),
                ..Default::default()
            })];
        }
        Vec::new()
    }
}

#[tokio::test]
async fn a_consumer_ends_with_the_error_when_its_broker_sends_a_frame_above_the_announced_size() {
    let mut broker = Broker::start().await;
    let mut consumer: Consumer<Vec<u8>, TokioExecutor> = broker
        .client()
        .await
        .consumer()
        .with_topic("persistent://public/default/kept")
        .with_subscription("frames")
        .build()
        .await
        .unwrap();

    let refused = timeout(PATIENCE, consumer.next())
        .await
        .expect("the consumer answers in time");
    match refused {
        Some(Err(Error::Connection(ConnectionError::FrameTooLarge {
            size,
            max_frame_size,
        }))) => {
            assert_eq!(
                max_frame_size,
                (ANNOUNCED_MAX_MESSAGE_SIZE + MESSAGE_SIZE_FRAME_PADDING) as usize
            );
            assert!(size > max_frame_size);
        }
        Some(Ok(_)) => panic!("a frame above the announced size was read"),
        Some(Err(error)) => panic!("expected FrameTooLarge, got {error:?}"),
        None => panic!("the consumer ended without saying why"),
    }

    // The consumer ends rather than connecting again, which would bring the same frame back.
    let after = timeout(PATIENCE, consumer.next())
        .await
        .expect("the consumer answers in time");
    assert!(after.is_none(), "the consumer ends after its error");
    assert_eq!(broker.reported(), vec![Event::Subscribed]);
}
