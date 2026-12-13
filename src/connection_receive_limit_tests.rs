//! What a connection does under its client's own maximum message size, against a broker on
//! loopback that the test scripts: which announcements it admits, which frames it reads, and what
//! its observer hears.

use std::{
    num::NonZeroU32,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{SinkExt, StreamExt};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_util::codec::Framed;
use uuid::Uuid;

use super::{Connection, ConnectionSender};
use crate::{
    error::ConnectionError,
    message::{
        proto::{
            base_command::Type as CommandType, BaseCommand, CommandConnected, CommandMessage,
            CommandPing, MessageIdData,
        },
        Codec, Message, Metadata, Payload, ReceiveLimit, ReceiveLimitExceeded,
        DEFAULT_MAX_MESSAGE_SIZE, MESSAGE_SIZE_FRAME_PADDING,
    },
    TokioExecutor,
};

/// How long a test waits for what must happen. Nothing a test asserts on takes a part of it.
const PATIENCE: Duration = Duration::from_secs(20);

/// A receive limit of `max_message_size` bytes, and every refusal its observer heard of.
fn observed_limit(max_message_size: u32) -> (ReceiveLimit, Arc<Mutex<Vec<ReceiveLimitExceeded>>>) {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let observer = heard.clone();
    let limit = ReceiveLimit::new(
        NonZeroU32::new(max_message_size).expect("a test limit is positive"),
        move |exceeded| observer.lock().unwrap().push(exceeded),
    );
    (limit, heard)
}

/// Connects a client under `limit` to a loopback broker that answers its handshake with
/// `connected`, and returns what the connection came to and the broker's end, once the broker
/// read the handshake.
async fn connect_under(
    limit: &ReceiveLimit,
    connected: CommandConnected,
) -> (
    Result<ConnectionSender<TokioExecutor>, ConnectionError>,
    Framed<TcpStream, Codec>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    // The decoder and the connection share one limit, as every connection the client opens does.
    let frame_limit = limit.frame_limit();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .map(|stream| Framed::new(stream, Codec::new(frame_limit.clone())))
        .unwrap();
    let mut broker = listener
        .accept()
        .await
        .map(|(stream, _)| Framed::new(stream, Codec::default()))
        .unwrap();
    broker
        .send(Message {
            command: BaseCommand {
                r#type: CommandType::Connected as i32,
                connected: Some(connected),
                ..Default::default()
            },
            payload: None,
        })
        .await
        .unwrap();
    let connection = Connection::connect(
        Uuid::new_v4(),
        stream,
        None,
        None,
        TokioExecutor.into(),
        PATIENCE,
        100,
        frame_limit,
        Some(limit.clone()),
    )
    .await;
    let connect = broker.next().await.unwrap().unwrap();
    assert!(connect.command.connect.is_some());
    (connection, broker)
}

fn announcing(max_message_size: Option<u32>) -> CommandConnected {
    CommandConnected {
        server_version: "scripted".to_string(),
        protocol_version: Some(12),
        max_message_size: max_message_size.map(|size| i32::try_from(size).unwrap()),
    }
}

/// A message frame for consumer 1 whose payload holds `len` bytes.
fn message_frame(len: usize) -> Message {
    Message {
        command: BaseCommand {
            r#type: CommandType::Message as i32,
            message: Some(CommandMessage {
                consumer_id: 1,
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
            data: vec![b'x'; len],
        }),
    }
}

fn ping() -> Message {
    Message {
        command: BaseCommand {
            r#type: CommandType::Ping as i32,
            ping: Some(CommandPing {}),
            ..Default::default()
        },
        payload: None,
    }
}

#[tokio::test]
async fn a_broker_announcing_more_than_the_client_allows_is_refused_and_reported_once() {
    let (limit, heard) = observed_limit(1024);
    let (connection, mut broker) = connect_under(&limit, announcing(Some(2048))).await;

    match connection {
        Err(ConnectionError::AnnouncedMaxMessageSizeTooLarge {
            announced,
            max_message_size,
        }) => assert_eq!((announced, max_message_size), (2048, 1024)),
        Err(error) => panic!("expected the announcement's refusal, got {error:?}"),
        Ok(_) => panic!("a broker announcing more than the client allows was admitted"),
    }
    assert_eq!(
        *heard.lock().unwrap(),
        vec![ReceiveLimitExceeded::Announced {
            announced: 2048,
            max_message_size: 1024,
        }]
    );
    // The refusal closes the connection.
    let after = timeout(PATIENCE, broker.next())
        .await
        .expect("the client closes the refused connection");
    assert!(after.as_ref().is_none_or(|read| read.is_err()), "{after:?}");
}

#[tokio::test]
async fn a_broker_announcing_what_the_client_allows_or_less_is_admitted_silently() {
    for announced in [1024, 1023] {
        let (limit, heard) = observed_limit(1024);
        let (connection, _broker) = connect_under(&limit, announcing(Some(announced))).await;
        assert!(
            connection.is_ok(),
            "announced {announced}: {:?}",
            connection.err()
        );
        assert!(heard.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_broker_announcing_no_maximum_is_held_to_the_protocol_default() {
    let (below_default, heard) = observed_limit(DEFAULT_MAX_MESSAGE_SIZE - 1);
    let (connection, _broker) = connect_under(&below_default, announcing(None)).await;
    match connection {
        Err(ConnectionError::AnnouncedMaxMessageSizeTooLarge {
            announced,
            max_message_size,
        }) => assert_eq!(
            (announced, max_message_size),
            (DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_MAX_MESSAGE_SIZE - 1)
        ),
        other => panic!("expected the default's refusal, got {:?}", other.err()),
    }
    assert_eq!(heard.lock().unwrap().len(), 1);

    let (at_default, heard) = observed_limit(DEFAULT_MAX_MESSAGE_SIZE);
    let (connection, _broker) = connect_under(&at_default, announcing(None)).await;
    assert!(connection.is_ok(), "{:?}", connection.err());
    assert!(heard.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_client_reads_frames_up_to_its_own_limit_whatever_its_broker_announced() {
    let max_message_size = 64 * 1024;
    let (limit, heard) = observed_limit(max_message_size);
    let (connection, mut broker) = connect_under(&limit, announcing(Some(1024))).await;
    let sender = connection.expect("the announcement is within the client's limit");

    // Above the broker's announced 1 KiB and its padding, within the client's 64 KiB: read, so the
    // connection still answers the ping behind it.
    broker.send(message_frame(20 * 1024)).await.unwrap();
    broker.send(ping()).await.unwrap();
    let pong = timeout(PATIENCE, broker.next())
        .await
        .expect("the connection answers in time")
        .expect("the connection stays open")
        .expect("the answer decodes");
    assert!(pong.command.pong.is_some(), "{:?}", pong.command);
    assert!(!sender.error.is_set());
    assert!(heard.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_frame_above_the_clients_limit_ends_the_connection_and_is_reported() {
    let max_message_size = 256;
    let max_frame_size = (max_message_size + MESSAGE_SIZE_FRAME_PADDING) as usize;
    let (limit, heard) = observed_limit(max_message_size);
    let (connection, mut broker) = connect_under(&limit, announcing(Some(max_message_size))).await;
    let sender = connection.expect("the announcement is within the client's limit");

    broker.send(message_frame(20 * 1024)).await.unwrap();
    let error = timeout(PATIENCE, async {
        loop {
            if let Some(error) = sender.error.remove() {
                return error;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the connection ends on the oversized frame");
    let size = match error {
        ConnectionError::FrameTooLarge {
            size,
            max_frame_size: refused_above,
        } => {
            assert_eq!(refused_above, max_frame_size);
            assert!(size > max_frame_size);
            size
        }
        other => panic!("expected FrameTooLarge, got {other:?}"),
    };
    assert_eq!(
        *heard.lock().unwrap(),
        vec![ReceiveLimitExceeded::Frame {
            size,
            max_frame_size,
        }]
    );
}
