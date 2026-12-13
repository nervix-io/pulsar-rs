use std::{
    collections::BTreeMap,
    fmt::Debug,
    net::SocketAddr,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use futures::{
    self,
    channel::{mpsc, oneshot},
    future::{select, Either},
    lock::Mutex,
    pin_mut,
    task::{Context, Poll},
    Future, FutureExt, Sink, SinkExt, Stream, StreamExt,
};
use proto::MessageIdData;
use rand::{seq::SliceRandom, thread_rng};
use url::Url;
use uuid::Uuid;

use crate::{
    connection_manager::CustomTlsConfig,
    consumer::ConsumerOptions,
    error::{AuthenticationError, ConnectionError, SharedError},
    executor::{Executor, ExecutorKind},
    message::{
        proto::{self, command_subscribe::SubType},
        BaseCommand, Codec, FrameLimit, Message, ReceiveLimit,
    },
    producer::{self, ProducerOptions},
    Certificate,
};

pub(crate) enum Register {
    Request {
        key: RequestKey,
        resolver: oneshot::Sender<Message>,
    },
    Consumer {
        consumer_id: u64,
        resolver: mpsc::UnboundedSender<Message>,
    },
    RemoveConsumer {
        consumer_id: u64,
    },
    /// The producer is about to be created on this connection, so an earlier close of it no longer
    /// holds.
    Producer {
        producer_id: u64,
        closed: ProducerClosed,
    },
    RemoveProducer {
        producer_id: u64,
    },
    Ping {
        resolver: oneshot::Sender<()>,
    },
}

/// Whether the broker closed one producer on one connection. The connection's receiver records it
/// and the producer reads it before it sends.
#[derive(Clone, Debug, Default)]
pub(crate) struct ProducerClosed(Arc<AtomicBool>);

impl ProducerClosed {
    fn record(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub(crate) fn is_recorded(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// What the broker last said of a producer created on a connection.
enum ProducerState {
    /// Nothing that ends it. The producer reads the flag.
    Open(ProducerClosed),
    /// The broker closed it and answers no message of it any more.
    Closed,
}

/// identifier for a message
#[derive(Debug, Clone, PartialEq, Ord, PartialOrd, Eq)]
pub enum RequestKey {
    RequestId(u64),
    ProducerSend { producer_id: u64, sequence_id: u64 },
    Consumer { consumer_id: u64 },
    CloseConsumer { consumer_id: u64, request_id: u64 },
    CloseProducer { producer_id: u64 },
    AuthChallenge,
}

/// Authentication parameters
#[derive(Clone)]
pub struct Authentication {
    /// Authentication kid. Use "token" for JWT
    pub name: String,
    /// Authentication data
    pub data: Vec<u8>,
}

#[async_trait]
impl crate::authentication::Authentication for Authentication {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn auth_method_name(&self) -> String {
        self.name.clone()
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn initialize(&mut self) -> Result<(), AuthenticationError> {
        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError> {
        Ok(self.data.clone())
    }
}

pub(crate) struct Receiver<S: Stream<Item = Result<Message, ConnectionError>>> {
    inbound: Pin<Box<S>>,
    control_tx: async_channel::Sender<Message>,
    error: SharedError,
    pending_requests: BTreeMap<RequestKey, oneshot::Sender<Message>>,
    consumers: BTreeMap<u64, mpsc::UnboundedSender<Message>>,
    producers: BTreeMap<u64, ProducerState>,
    received_messages: BTreeMap<RequestKey, Message>,
    registrations: Pin<Box<mpsc::UnboundedReceiver<Register>>>,
    shutdown: Pin<Box<oneshot::Receiver<()>>>,
    ping: Option<oneshot::Sender<()>>,
    auth_challenge: mpsc::UnboundedSender<()>,
    /// The client's own limit, told of a frame the decoder refuses.
    receive_limit: Option<ReceiveLimit>,
}

impl<S: Stream<Item = Result<Message, ConnectionError>>> Receiver<S> {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn new(
        inbound: S,
        control_tx: async_channel::Sender<Message>,
        error: SharedError,
        registrations: mpsc::UnboundedReceiver<Register>,
        shutdown: oneshot::Receiver<()>,
        auth_challenge: mpsc::UnboundedSender<()>,
        receive_limit: Option<ReceiveLimit>,
    ) -> Receiver<S> {
        Receiver {
            receive_limit,
            inbound: Box::pin(inbound),
            control_tx,
            error,
            pending_requests: BTreeMap::new(),
            received_messages: BTreeMap::new(),
            consumers: BTreeMap::new(),
            producers: BTreeMap::new(),
            registrations: Box::pin(registrations),
            shutdown: Box::pin(shutdown),
            ping: None,
            auth_challenge,
        }
    }

    /// Takes in every registration made so far, and is ready once no more can come.
    fn take_registrations(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            match self.registrations.as_mut().poll_next(cx) {
                Poll::Ready(Some(Register::Request { key, resolver })) => {
                    let answer = match self.received_messages.remove(&key) {
                        Some(msg) => Some(msg),
                        None => self
                            .closed_producer_of(&key)
                            .map(|producer_id| messages::close_producer(producer_id, u64::MAX)),
                    };
                    match answer {
                        Some(msg) => {
                            let _ = resolver.send(msg);
                        }
                        None => {
                            self.pending_requests.insert(key, resolver);
                        }
                    }
                }
                Poll::Ready(Some(Register::Producer {
                    producer_id,
                    closed,
                })) => {
                    self.producers
                        .insert(producer_id, ProducerState::Open(closed));
                }
                Poll::Ready(Some(Register::RemoveProducer { producer_id })) => {
                    self.producers.remove(&producer_id);
                }
                Poll::Ready(Some(Register::Consumer {
                    consumer_id,
                    resolver,
                })) => {
                    self.consumers.insert(consumer_id, resolver);
                }
                Poll::Ready(Some(Register::RemoveConsumer { consumer_id })) => {
                    self.consumers.remove(&consumer_id);
                }
                Poll::Ready(Some(Register::Ping { resolver })) => {
                    self.ping = Some(resolver);
                }
                Poll::Ready(None) => return Poll::Ready(()),
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    /// The producer whose receipt `key` waits for, when the broker closed it and so answers no
    /// message of it.
    fn closed_producer_of(&self, key: &RequestKey) -> Option<u64> {
        let RequestKey::ProducerSend { producer_id, .. } = key else {
            return None;
        };
        match self.producers.get(producer_id) {
            Some(ProducerState::Closed) => Some(*producer_id),
            Some(ProducerState::Open(_)) | None => None,
        }
    }

    /// Records that the broker closed the producer and ends every send of it that still waits for
    /// a receipt, which can no longer come.
    fn close_producer(&mut self, producer_id: u64, close: &Message) {
        let Some(state) = self.producers.get_mut(&producer_id) else {
            debug!("the broker closed producer {producer_id}, which is not created here");
            return;
        };
        if let ProducerState::Open(closed) = state {
            closed.record();
        }
        *state = ProducerState::Closed;
        let first = RequestKey::ProducerSend {
            producer_id,
            sequence_id: 0,
        };
        let last = RequestKey::ProducerSend {
            producer_id,
            sequence_id: u64::MAX,
        };
        let waiting: Vec<RequestKey> = self
            .pending_requests
            .range(first..=last)
            .map(|(key, _)| key.clone())
            .collect();
        for key in waiting {
            if let Some(resolver) = self.pending_requests.remove(&key) {
                // We don't care if the receiver has dropped their future
                let _ = resolver.send(close.clone());
            }
        }
    }
}

impl<S: Stream<Item = Result<Message, ConnectionError>>> Future for Receiver<S> {
    type Output = Result<(), ()>;

    #[allow(clippy::result_large_err)]
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.shutdown.as_mut().poll(cx) {
            Poll::Ready(Ok(())) | Poll::Ready(Err(futures::channel::oneshot::Canceled)) => {
                return Poll::Ready(Err(()));
            }
            Poll::Pending => {}
        }

        //Are we worried about starvation here?
        if self.take_registrations(cx).is_ready() {
            self.error.set(ConnectionError::Disconnected);
            return Poll::Ready(Err(()));
        }

        loop {
            match self.inbound.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(msg))) => {
                    match msg {
                        Message {
                            command: BaseCommand { ping: Some(_), .. },
                            ..
                        } => {
                            if self.control_tx.try_send(messages::pong()).is_err() {
                                error!("failed to send pong: control channel closed");
                                self.error.set(ConnectionError::Disconnected);
                            }
                        }
                        Message {
                            command: BaseCommand { pong: Some(_), .. },
                            ..
                        } => {
                            if let Some(sender) = self.ping.take() {
                                let _ = sender.send(());
                            }
                        }
                        msg => match msg.request_key() {
                            Some(key @ RequestKey::RequestId(_))
                            | Some(key @ RequestKey::ProducerSend { .. }) => {
                                trace!("received this message: {:?}", msg);
                                if let Some(resolver) = self.pending_requests.remove(&key) {
                                    // We don't care if the receiver has dropped their future
                                    let _ = resolver.send(msg);
                                } else if self.closed_producer_of(&key).is_none() {
                                    self.received_messages.insert(key, msg);
                                } else {
                                    debug!("dropping the receipt of a closed producer's message");
                                }
                            }
                            Some(RequestKey::Consumer { consumer_id }) => {
                                let _ = self
                                    .consumers
                                    .get_mut(&consumer_id)
                                    .map(move |consumer| consumer.unbounded_send(msg));
                            }
                            Some(RequestKey::CloseConsumer {
                                consumer_id,
                                request_id,
                            }) => {
                                // FIXME: could the registration still be in queue while we get the
                                // CloseConsumer message?
                                if let Some(resolver) = self
                                    .pending_requests
                                    .remove(&RequestKey::RequestId(request_id))
                                {
                                    // We don't care if the receiver has dropped their future
                                    let _ = resolver.send(msg);
                                } else {
                                    let res = self
                                        .consumers
                                        .get_mut(&consumer_id)
                                        .map(move |consumer| consumer.unbounded_send(msg));

                                    if !res.as_ref().map(|r| r.is_ok()).unwrap_or(false) {
                                        error!("ConnectionReceiver: error transmitting message to consumer: {:?}", res);
                                    }
                                }
                            }
                            Some(RequestKey::CloseProducer { producer_id }) => {
                                info!("the broker closed producer {producer_id}");
                                // The broker can close a producer right after it answered its
                                // registration, which then is still in the queue.
                                if self.take_registrations(cx).is_ready() {
                                    self.error.set(ConnectionError::Disconnected);
                                    return Poll::Ready(Err(()));
                                }
                                self.close_producer(producer_id, &msg);
                            }
                            Some(RequestKey::AuthChallenge) => {
                                debug!("Received AuthChallenge");
                                let _ = self.auth_challenge.unbounded_send(());
                            }
                            None => {
                                warn!(
                                    "Received unexpected message; dropping. Message {:?}",
                                    msg.command
                                )
                            }
                        },
                    }
                }
                Poll::Ready(None) => {
                    self.error.set(ConnectionError::Disconnected);
                    return Poll::Ready(Err(()));
                }
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Err(e))) => {
                    if let Some(receive_limit) = &self.receive_limit {
                        receive_limit.report_refused_frame(&e);
                    }
                    self.error.set(e);
                    return Poll::Ready(Err(()));
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct SerialId(Arc<AtomicUsize>);

impl Default for SerialId {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn default() -> Self {
        SerialId(Arc::new(AtomicUsize::new(0)))
    }
}

impl SerialId {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn get(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed) as u64
    }
}

/// Which outbound channel a message should travel on, and the backpressure
/// behavior to apply.
#[derive(Debug, Clone, Copy)]
enum SendChannel {
    /// Unbounded control plane. Used for every command other than producer
    /// `Send` (Ping, Pong, Ack, Flow, Lookup, AuthChallenge, Subscribe and
    /// its close, GetTopicsOfNamespace, etc.). Never blocks; only fails if
    /// the sink task has exited.
    Control,
    /// Bounded data plane: wait until there is room. Used by `Connection::send`
    /// when the caller opts into producer-side backpressure.
    DataBlocking,
    /// Bounded data plane: return `ConnectionError::SlowDown` if the channel
    /// is full. Used by `Connection::send` when the caller wants to react to
    /// backpressure rather than block.
    DataTrySend,
}

/// An owned type that can send messages like a connection
//#[derive(Clone)]
pub struct ConnectionSender<Exe: Executor> {
    connection_id: Uuid,
    data_tx: async_channel::Sender<Message>,
    control_tx: async_channel::Sender<Message>,
    registrations: mpsc::UnboundedSender<Register>,
    /// Stops the receiver. Taken once, by [`ConnectionSender::end`] or when the connection drops.
    receiver_shutdown: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    /// Stops the writer, even while the peer takes no more bytes. Taken once, by
    /// [`ConnectionSender::end`].
    writer_end: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    request_id: SerialId,
    error: SharedError,
    executor: Arc<Exe>,
    operation_timeout: Duration,
    /// The `max_message_size` the broker announced in `CommandConnected`, or `None` when it
    /// announced none.
    max_message_size: Option<u32>,
}

impl<Exe: Executor> ConnectionSender<Exe> {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) fn new(
        connection_id: Uuid,
        data_tx: async_channel::Sender<Message>,
        control_tx: async_channel::Sender<Message>,
        registrations: mpsc::UnboundedSender<Register>,
        receiver_shutdown: oneshot::Sender<()>,
        writer_end: oneshot::Sender<()>,
        request_id: SerialId,
        error: SharedError,
        executor: Arc<Exe>,
        operation_timeout: Duration,
        max_message_size: Option<u32>,
    ) -> ConnectionSender<Exe> {
        ConnectionSender {
            connection_id,
            data_tx,
            control_tx,
            registrations,
            receiver_shutdown: std::sync::Mutex::new(Some(receiver_shutdown)),
            writer_end: std::sync::Mutex::new(Some(writer_end)),
            request_id,
            error,
            executor,
            operation_timeout,
            max_message_size,
        }
    }

    /// The maximum message size the broker announced when this connection was established, or
    /// `None` when it announced none.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn max_message_size(&self) -> Option<u32> {
        self.max_message_size
    }

    /// Ends the connection at once. Its receiver and its writer stop, the writer even while the
    /// peer takes no more bytes, and the socket closes, so the broker lets go of every producer
    /// and consumer it held on it. A request still waiting for its answer fails as disconnected,
    /// and the connection is no longer valid.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn end(&self) {
        if !self.error.is_set() {
            self.error.set(ConnectionError::Disconnected);
        }
        if let Some(end) = take_signal(&self.writer_end) {
            let _ = end.send(());
        }
        if let Some(shutdown) = take_signal(&self.receiver_shutdown) {
            let _ = shutdown.send(());
        }
    }

    /// Refuses a message the broker announced it does not accept, before it is written.
    ///
    /// The broker's `maxMessageSize` bounds the serialized message metadata and the payload, which
    /// is the size the Java client checks. The broker itself closes a connection on a frame longer
    /// than that limit plus its framing padding, which would fail every other request in flight
    /// on the connection, so the message must never reach it.
    fn admit(&self, msg: &Message) -> Result<(), ConnectionError> {
        let (Some(max_message_size), Some(payload)) = (self.max_message_size, &msg.payload) else {
            return Ok(());
        };
        let size = prost::Message::encoded_len(&payload.metadata) + payload.data.len();
        if size > max_message_size as usize {
            return Err(ConnectionError::MessageTooLarge {
                size,
                max_message_size,
            });
        }
        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) async fn send(
        &self,
        producer_id: u64,
        producer_name: String,
        sequence_id: u64,
        message: producer::ProducerMessage,
        block_if_queue_full: bool,
    ) -> Result<
        impl Future<Output = Result<proto::CommandSendReceipt, ConnectionError>>,
        ConnectionError,
    > {
        let key = RequestKey::ProducerSend {
            producer_id,
            sequence_id,
        };
        let msg = messages::send(producer_id, producer_name, sequence_id, message);
        self.admit(&msg)?;
        let via = if block_if_queue_full {
            SendChannel::DataBlocking
        } else {
            SendChannel::DataTrySend
        };
        self.send_message_non_blocking(msg, key, |resp| resp.command.send_receipt, via)
            .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn send_ping(&self) -> Result<(), ConnectionError> {
        let (resolver, response) = oneshot::channel();
        trace!("sending ping to connection {}", self.connection_id);

        match (
            self.registrations
                .unbounded_send(Register::Ping { resolver }),
            self.control_tx.send(messages::ping()).await?,
        ) {
            (Ok(_), ()) => {
                debug!("set timeout to {:?} for ping-pong", self.operation_timeout);
                let delay_f = self.executor.delay(self.operation_timeout);
                pin_mut!(response);
                pin_mut!(delay_f);

                match select(response, delay_f).await {
                    Either::Left((res, _)) => res
                        .map_err(|oneshot::Canceled| {
                            error!("connection-sender: send ping, we have been canceled");
                            self.error.set(ConnectionError::Disconnected);
                            ConnectionError::Disconnected
                        })
                        .map(move |_| trace!("received pong from {}", self.connection_id)),
                    Either::Right(_) => {
                        error!("connection-sender: send ping, we did not received pong inside the timed out");
                        self.error.set(ConnectionError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "timeout when sending ping to the Pulsar server",
                        )));
                        Err(ConnectionError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "timeout when sending ping to the Pulsar server",
                        )))
                    }
                }
            }
            _ => Err(ConnectionError::Disconnected),
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn lookup_topic<S: Into<String>>(
        &self,
        topic: S,
        authoritative: bool,
    ) -> Result<proto::CommandLookupTopicResponse, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::lookup_topic(topic.into(), authoritative, request_id);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.lookup_topic_response
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn lookup_partitioned_topic<S: Into<String>>(
        &self,
        topic: S,
    ) -> Result<proto::CommandPartitionedTopicMetadataResponse, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::lookup_partitioned_topic(topic.into(), request_id);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.partition_metadata_response
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_consumer_stats(
        &self,
        consumer_id: u64,
    ) -> Result<proto::CommandConsumerStatsResponse, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::consumer_stats(request_id, consumer_id);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.consumer_stats_response
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_last_message_id(
        &self,
        consumer_id: u64,
    ) -> Result<proto::CommandGetLastMessageIdResponse, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::get_last_message_id(consumer_id, request_id);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.get_last_message_id_response
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) async fn create_producer(
        &self,
        topic: String,
        producer_id: u64,
        producer_name: Option<String>,
        options: ProducerOptions,
        closed: ProducerClosed,
    ) -> Result<proto::CommandProducerSuccess, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::create_producer(topic, producer_name, producer_id, request_id, options);
        // Recorded before the request is written, so a close that follows the broker's answer finds
        // it. A receiver that has ended fails the request below too.
        let _ = self.registrations.unbounded_send(Register::Producer {
            producer_id,
            closed,
        });
        let created = self
            .send_message(msg, RequestKey::RequestId(request_id), |resp| {
                resp.command.producer_success
            })
            .await;
        if created.is_err() {
            let _ = self
                .registrations
                .unbounded_send(Register::RemoveProducer { producer_id });
        }
        created
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn wait_for_exclusive_access(
        &self,
        request_id: u64,
    ) -> Result<proto::CommandProducerSuccess, ConnectionError> {
        self.wait_exclusive_access(RequestKey::RequestId(request_id), |resp| {
            resp.command.producer_success
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn get_topics_of_namespace(
        &self,
        namespace: String,
        mode: proto::command_get_topics_of_namespace::Mode,
    ) -> Result<proto::CommandGetTopicsOfNamespaceResponse, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::get_topics_of_namespace(request_id, namespace, mode);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.get_topics_of_namespace_response
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn close_producer(
        &self,
        producer_id: u64,
    ) -> Result<proto::CommandSuccess, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::close_producer(producer_id, request_id);
        let closed = self
            .send_message(msg, RequestKey::RequestId(request_id), |resp| {
                resp.command.success
            })
            .await;
        let _ = self
            .registrations
            .unbounded_send(Register::RemoveProducer { producer_id });
        closed
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn subscribe(
        &self,
        resolver: mpsc::UnboundedSender<Message>,
        topic: String,
        subscription: String,
        sub_type: SubType,
        consumer_id: u64,
        consumer_name: Option<String>,
        options: ConsumerOptions,
    ) -> Result<proto::CommandSuccess, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::subscribe(
            topic,
            subscription,
            sub_type,
            consumer_id,
            request_id,
            consumer_name,
            options,
        );
        match self.registrations.unbounded_send(Register::Consumer {
            consumer_id,
            resolver,
        }) {
            Ok(_) => {}
            Err(_) => {
                self.error.set(ConnectionError::Disconnected);
                return Err(ConnectionError::Disconnected);
            }
        }
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.success
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn send_flow(
        &self,
        consumer_id: u64,
        message_permits: u32,
    ) -> Result<(), ConnectionError> {
        self.control_tx
            .send(messages::flow(consumer_id, message_permits))
            .await
            .map_err(|_| self.error.disconnection())?;
        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn send_ack(
        &self,
        consumer_id: u64,
        message_ids: Vec<proto::MessageIdData>,
        cumulative: bool,
    ) -> Result<(), ConnectionError> {
        self.control_tx
            .send(messages::ack(consumer_id, message_ids, cumulative, None))
            .await
            .map_err(|_| self.error.disconnection())?;
        Ok(())
    }

    /// Sends an acknowledgement that carries a request id, and returns the receipt that resolves
    /// once the broker answered it: with `ConnectionError::PulsarError` when the broker refused
    /// it, and with an error when the broker does not answer within the operation timeout or the
    /// connection closes first. The acknowledgement is sent before this returns, so the caller can
    /// await its receipt without holding up whatever sends the next one.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn send_ack_with_receipt(
        &self,
        consumer_id: u64,
        message_ids: Vec<proto::MessageIdData>,
        cumulative: bool,
    ) -> Result<impl Future<Output = Result<(), ConnectionError>> + Send, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::ack(consumer_id, message_ids, cumulative, Some(request_id));
        let answer = self
            .send_message_non_blocking(
                msg,
                RequestKey::RequestId(request_id),
                |resp| resp.command.ack_response,
                SendChannel::Control,
            )
            .await?;
        Ok(async move {
            let response = answer.await?;
            match response.error {
                Some(error) => Err(ConnectionError::PulsarError(
                    crate::error::server_error(error),
                    response.message,
                )),
                None => Ok(()),
            }
        })
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn send_redeliver_unacknowleged_messages(
        &self,
        consumer_id: u64,
        message_ids: Vec<proto::MessageIdData>,
    ) -> Result<(), ConnectionError> {
        self.control_tx
            .send(messages::redeliver_unacknowleged_messages(
                consumer_id,
                message_ids,
            ))
            .await
            .map_err(|_| self.error.disconnection())?;
        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn close_consumer(
        &self,
        consumer_id: u64,
    ) -> Result<proto::CommandSuccess, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::close_consumer(consumer_id, request_id);
        match self
            .registrations
            .unbounded_send(Register::RemoveConsumer { consumer_id })
        {
            Ok(_) => {}
            Err(_) => {
                self.error.set(ConnectionError::Disconnected);
                return Err(ConnectionError::Disconnected);
            }
        }
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.success
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn seek(
        &self,
        consumer_id: u64,
        message_id: Option<MessageIdData>,
        timestamp: Option<u64>,
    ) -> Result<proto::CommandSuccess, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::seek(consumer_id, request_id, message_id, timestamp);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.success
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn unsubscribe(
        &self,
        consumer_id: u64,
    ) -> Result<proto::CommandSuccess, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::unsubscribe(consumer_id, request_id);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.success
        })
        .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn auth_challenge(
        &self,
        auth_data: Authentication,
    ) -> Result<proto::CommandSuccess, ConnectionError> {
        let msg = messages::auth_challenge(auth_data);
        self.send_message(msg, RequestKey::AuthChallenge, |resp| resp.command.success)
            .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn send_message<R: Debug, F>(
        &self,
        msg: Message,
        key: RequestKey,
        extract: F,
    ) -> Result<R, ConnectionError>
    where
        F: FnOnce(Message) -> Option<R> + 'static,
    {
        // RPCs other than CommandSend go through the unbounded control channel so they are
        // never throttled by producer-side backpressure on the bounded data channel.
        self.send_message_non_blocking(msg, key, extract, SendChannel::Control)
            .await?
            .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn send_message_non_blocking<R: Debug, F>(
        &self,
        msg: Message,
        key: RequestKey,
        extract: F,
        via: SendChannel,
    ) -> Result<impl Future<Output = Result<R, ConnectionError>>, ConnectionError>
    where
        F: FnOnce(Message) -> Option<R> + 'static,
    {
        let (resolver, response) = oneshot::channel();
        // An authentication response carries the client's credentials, so its content is never
        // logged.
        if matches!(key, RequestKey::AuthChallenge) {
            trace!("sending message(key = {:?})", key);
        } else {
            trace!("sending message(key = {:?}): {:?}", key, msg);
        }

        let k = key.clone();
        let error = self.error.clone();
        let response = async move {
            response
                .await
                .map_err(|oneshot::Canceled| {
                    error!(
                        "response has been canceled (key = {:?}), we are disconnected",
                        k
                    );
                    error.set(ConnectionError::Disconnected);
                    error.disconnection()
                })
                .map(move |message: Message| {
                    trace!("received message(key = {:?}): {:?}", k, message);
                    extract_message(message, extract)
                })?
        };

        self.registrations
            .unbounded_send(Register::Request { key, resolver })
            .map_err(|e| {
                warn!(
                    "connection {} disconnected when sending the Request: {}",
                    self.connection_id, e
                );
                self.error.disconnection()
            })?;
        match via {
            SendChannel::Control => {
                self.control_tx.try_send(msg).map_err(|e| {
                    warn!(
                        "connection {} disconnected when sending the message: {}",
                        self.connection_id, e
                    );
                    self.error.disconnection()
                })?;
            }
            SendChannel::DataBlocking => {
                self.data_tx.send(msg).await.map_err(|e| {
                    warn!(
                        "connection {} disconnected when sending the message: {}",
                        self.connection_id, e
                    );
                    self.error.disconnection()
                })?;
            }
            SendChannel::DataTrySend => {
                self.data_tx.try_send(msg).map_err(|e| {
                    if e.is_full() {
                        ConnectionError::SlowDown
                    } else {
                        warn!(
                            "connection {} disconnected when sending the message: {}",
                            self.connection_id, e
                        );
                        self.error.disconnection()
                    }
                })?;
            }
        };

        let connection_id = self.connection_id;
        let error = self.error.clone();
        let delay_f = self.executor.delay(self.operation_timeout);
        trace!(
            "Create timeout futures with operation timeout at {:?}",
            self.operation_timeout
        );
        let fut = async move {
            pin_mut!(response);
            pin_mut!(delay_f);
            match select(response, delay_f).await {
                Either::Left((res, _)) => {
                    debug!("Received response: {:?}", res);
                    res
                }
                Either::Right(_) => {
                    warn!(
                        "connection {} timedout sending message to the Pulsar server",
                        connection_id
                    );
                    error.set(ConnectionError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            " connection {} timedout sending message to the Pulsar server",
                            connection_id
                        ),
                    )));
                    Err(ConnectionError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        format!(
                            " connection {} timedout sending message to the Pulsar server",
                            connection_id
                        ),
                    )))
                }
            }
        };

        Ok(fut)
    }

    /// wait for desired message(commandproducersuccess with ready field true)
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn wait_exclusive_access<R: Debug, F>(
        &self,
        key: RequestKey,
        extract: F,
    ) -> Result<R, ConnectionError>
    where
        F: FnOnce(Message) -> Option<R>,
    {
        let (resolver, response) = oneshot::channel();

        let k = key.clone();
        let response = async {
            response
                .await
                .map_err(|oneshot::Canceled| {
                    self.error.set(ConnectionError::Disconnected);
                    ConnectionError::Disconnected
                })
                .map(move |message: Message| {
                    trace!("received message(key = {:?}): {:?}", k, message);
                    extract_message(message, extract)
                })?
        };

        match self
            .registrations
            .unbounded_send(Register::Request { key, resolver })
        {
            Ok(_) => {
                //there should be no timeout for this message
                pin_mut!(response);
                response.await
            }
            _ => Err(ConnectionError::Disconnected),
        }
    }

    pub(crate) async fn get_schema(
        &self,
        topic: &str,
        version: Option<Vec<u8>>,
    ) -> Result<proto::CommandGetSchemaResponse, ConnectionError> {
        let request_id = self.request_id.get();
        let msg = messages::get_schema(request_id, topic, version);
        self.send_message(msg, RequestKey::RequestId(request_id), |resp| {
            resp.command.get_schema_response
        })
        .await
    }
}

pub struct Connection<Exe: Executor> {
    id: Uuid,
    url: Url,
    sender: ConnectionSender<Exe>,
}

impl<Exe: Executor> Connection<Exe> {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub async fn new(
        url: Url,
        auth_data: Option<Arc<Mutex<Box<dyn crate::authentication::Authentication>>>>,
        proxy_to_broker_url: Option<String>,
        certificate_chain: &[Certificate],
        allow_insecure_connection: bool,
        tls_hostname_verification_enabled: bool,
        custom_tls_config: CustomTlsConfig,
        connection_timeout: Duration,
        operation_timeout: Duration,
        outbound_channel_size: usize,
        executor: Arc<Exe>,
        receive_limit: Option<ReceiveLimit>,
    ) -> Result<Connection<Exe>, ConnectionError> {
        if url.scheme() != "pulsar" && url.scheme() != "pulsar+ssl" {
            error!("invalid scheme: {}", url.scheme());
            return Err(ConnectionError::NotFound);
        }
        let hostname = url.host().map(|s| s.to_string());

        let tls = match url.scheme() {
            "pulsar" => false,
            "pulsar+ssl" => true,
            s => {
                error!("invalid scheme: {}", s);
                return Err(ConnectionError::NotFound);
            }
        };

        let u = url.clone();
        let addresses: Vec<SocketAddr> = match executor
            .spawn_blocking(move || {
                u.socket_addrs(|| match u.scheme() {
                    "pulsar" => Some(6650),
                    "pulsar+ssl" => Some(6651),
                    _ => None,
                })
                .map_err(|e| {
                    error!("could not look up address: {:?}", e);
                    e
                })
                .ok()
                .map(|mut v| {
                    v.shuffle(&mut thread_rng());
                    v
                })
            })
            .await
        {
            Some(Some(addresses)) if !addresses.is_empty() => addresses,
            _ => return Err(ConnectionError::NotFound),
        };

        let id = Uuid::new_v4();
        let mut errors = vec![];
        for address in addresses {
            let hostname = hostname.clone().unwrap_or_else(|| address.ip().to_string());
            debug!("Connecting to {}: {}, as {}", url, address, id);
            let sender_prepare = Connection::prepare_stream(
                id,
                address,
                hostname,
                tls,
                auth_data.clone(),
                proxy_to_broker_url.clone(),
                certificate_chain,
                allow_insecure_connection,
                tls_hostname_verification_enabled,
                custom_tls_config.clone(),
                executor.clone(),
                operation_timeout,
                outbound_channel_size,
                receive_limit.clone(),
            );
            let delay_f = executor.delay(connection_timeout);

            pin_mut!(sender_prepare);
            pin_mut!(delay_f);

            let sender = match select(sender_prepare, delay_f).await {
                Either::Left((Ok(res), _)) => res,
                Either::Left((Err(err), _)) => {
                    errors.push(err);
                    continue;
                }
                Either::Right(_) => {
                    errors.push(ConnectionError::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "timeout connecting to the Pulsar server",
                    )));
                    continue;
                }
            };

            return Ok(Connection { id, url, sender });
        }

        let mut fatal_errors = vec![];
        let mut retryable_errors = vec![];
        for e in errors.into_iter() {
            if e.establish_retryable() {
                retryable_errors.push(e);
            } else {
                fatal_errors.push(e);
            }
        }

        if retryable_errors.is_empty() {
            error!("connection error, not retryable: {:?}", fatal_errors);
            // The caller decides what a refusal means, such as a broker that refused the client's
            // credentials, so it gets the error itself rather than a description of it.
            Err(fatal_errors.into_iter().next().unwrap_or_else(|| {
                ConnectionError::Io(std::io::Error::other(
                    "no address to connect to the Pulsar server",
                ))
            }))
        } else {
            warn!("retry establish connection on: {:?}", retryable_errors);
            Err(retryable_errors.into_iter().next().unwrap())
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn prepare_auth_data(
        auth: Option<Arc<Mutex<Box<dyn crate::authentication::Authentication>>>>,
    ) -> Result<Option<Authentication>, ConnectionError> {
        match auth {
            Some(m_auth) => {
                let mut auth_guard = m_auth.lock().await;
                let name = auth_guard.auth_method_name();
                // wrap the future of auth_data() with Shared so that it implements Sync
                let data_fut = auth_guard.auth_data().shared();
                let data = data_fut.await?;
                Ok(Some(Authentication { name, data }))
            }
            None => Ok(None),
        }
    }

    /// The configuration a rustls connection uses: the complete one its client was given, or one
    /// that trusts the bundled roots and `certificate_chain` and presents no client certificate.
    #[cfg(all(
        any(
            feature = "tokio-rustls-runtime-aws-lc-rs",
            feature = "tokio-rustls-runtime-ring",
            feature = "async-std-rustls-runtime-aws-lc-rs",
            feature = "async-std-rustls-runtime-ring"
        ),
        not(any(feature = "tokio-runtime", feature = "async-std-runtime"))
    ))]
    fn rustls_config(
        custom: CustomTlsConfig,
        certificate_chain: &[Certificate],
    ) -> Result<Arc<rustls::ClientConfig>, ConnectionError> {
        if let Some(config) = custom {
            return Ok(config);
        }
        let mut root_store = rustls::RootCertStore::empty();

        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        for certificate in certificate_chain {
            root_store.add(certificate.clone())?;
        }

        let config = rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();
        Ok(Arc::new(config))
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    #[allow(unused_variables)] // allow_insecure_connection and tls_hostname_verification_enabled are native-tls only
    async fn prepare_stream(
        connection_id: Uuid,
        address: SocketAddr,
        hostname: String,
        tls: bool,
        auth: Option<Arc<Mutex<Box<dyn crate::authentication::Authentication>>>>,
        proxy_to_broker_url: Option<String>,
        certificate_chain: &[Certificate],
        allow_insecure_connection: bool,
        tls_hostname_verification_enabled: bool,
        custom_tls_config: CustomTlsConfig,
        executor: Arc<Exe>,
        operation_timeout: Duration,
        outbound_channel_size: usize,
        receive_limit: Option<ReceiveLimit>,
    ) -> Result<ConnectionSender<Exe>, ConnectionError> {
        // The decoder's limit: the client's own, or the one the connection sets once the broker
        // announces its maximum message size.
        let frame_limit = match &receive_limit {
            Some(receive_limit) => receive_limit.frame_limit(),
            None => FrameLimit::default(),
        };
        match executor.kind() {
            #[cfg(feature = "tokio-runtime")]
            ExecutorKind::Tokio => {
                if tls {
                    let stream = tokio::net::TcpStream::connect(&address).await?;

                    let mut builder = native_tls::TlsConnector::builder();
                    for certificate in certificate_chain {
                        builder.add_root_certificate(certificate.clone());
                    }
                    builder.danger_accept_invalid_hostnames(
                        allow_insecure_connection || !tls_hostname_verification_enabled,
                    );
                    builder.danger_accept_invalid_certs(allow_insecure_connection);
                    let cx = builder.build()?;
                    let cx = tokio_native_tls::TlsConnector::from(cx);
                    let stream = cx.connect(&hostname, stream).await.map(|stream| {
                        tokio_util::codec::Framed::new(stream, Codec::new(frame_limit.clone()))
                    })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                } else {
                    let stream = tokio::net::TcpStream::connect(&address)
                        .await
                        .map(|stream| {
                            tokio_util::codec::Framed::new(stream, Codec::new(frame_limit.clone()))
                        })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                }
            }
            #[cfg(all(
                any(
                    feature = "tokio-rustls-runtime-aws-lc-rs",
                    feature = "tokio-rustls-runtime-ring"
                ),
                not(feature = "tokio-runtime")
            ))]
            ExecutorKind::Tokio => {
                if tls {
                    let stream = tokio::net::TcpStream::connect(&address).await?;
                    let config = Self::rustls_config(custom_tls_config, certificate_chain)?;

                    let cx = tokio_rustls::TlsConnector::from(config);
                    let stream = cx
                        .connect(
                            rustls::pki_types::ServerName::try_from(hostname.as_str())?.to_owned(),
                            stream,
                        )
                        .await
                        .map(|stream| {
                            tokio_util::codec::Framed::new(stream, Codec::new(frame_limit.clone()))
                        })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                } else {
                    let stream = tokio::net::TcpStream::connect(&address)
                        .await
                        .map(|stream| {
                            tokio_util::codec::Framed::new(stream, Codec::new(frame_limit.clone()))
                        })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                }
            }
            #[cfg(all(
                not(feature = "tokio-runtime"),
                not(feature = "tokio-rustls-runtime-aws-lc-rs"),
                not(feature = "tokio-rustls-runtime-ring")
            ))]
            ExecutorKind::Tokio => {
                unimplemented!("the tokio-runtime cargo feature is not active");
            }
            #[cfg(feature = "async-std-runtime")]
            ExecutorKind::AsyncStd => {
                if tls {
                    let stream = async_std::net::TcpStream::connect(&address).await?;
                    let mut connector = async_native_tls::TlsConnector::new();
                    for certificate in certificate_chain {
                        connector = connector.add_root_certificate(certificate.clone());
                    }
                    connector = connector.danger_accept_invalid_hostnames(
                        allow_insecure_connection || !tls_hostname_verification_enabled,
                    );
                    connector = connector.danger_accept_invalid_certs(allow_insecure_connection);
                    let stream = connector.connect(&hostname, stream).await.map(|stream| {
                        asynchronous_codec::Framed::new(stream, Codec::new(frame_limit.clone()))
                    })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                } else {
                    let stream =
                        async_std::net::TcpStream::connect(&address)
                            .await
                            .map(|stream| {
                                asynchronous_codec::Framed::new(
                                    stream,
                                    Codec::new(frame_limit.clone()),
                                )
                            })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                }
            }
            #[cfg(all(
                any(
                    feature = "async-std-rustls-runtime-aws-lc-rs",
                    feature = "async-std-rustls-runtime-ring"
                ),
                not(feature = "async-std-runtime")
            ))]
            #[allow(deprecated)]
            ExecutorKind::AsyncStd => {
                if tls {
                    let stream = async_std::net::TcpStream::connect(&address).await?;
                    let config = Self::rustls_config(custom_tls_config, certificate_chain)?;

                    let connector = futures_rustls::TlsConnector::from(config);
                    let stream = connector
                        .connect(
                            rustls::pki_types::ServerName::try_from(hostname.as_str())?.to_owned(),
                            stream,
                        )
                        .await
                        .map(|stream| {
                            asynchronous_codec::Framed::new(stream, Codec::new(frame_limit.clone()))
                        })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                } else {
                    let stream =
                        async_std::net::TcpStream::connect(&address)
                            .await
                            .map(|stream| {
                                asynchronous_codec::Framed::new(
                                    stream,
                                    Codec::new(frame_limit.clone()),
                                )
                            })?;

                    Connection::connect(
                        connection_id,
                        stream,
                        auth,
                        proxy_to_broker_url,
                        executor,
                        operation_timeout,
                        outbound_channel_size,
                        frame_limit,
                        receive_limit,
                    )
                    .await
                }
            }
            #[cfg(all(
                not(feature = "async-std-runtime"),
                not(feature = "async-std-rustls-runtime-aws-lc-rs"),
                not(feature = "async-std-rustls-runtime-ring")
            ))]
            ExecutorKind::AsyncStd => {
                unimplemented!("the async-std-runtime cargo feature is not active");
            }
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    /// Connects over `stream`, whose decoder accepts frames up to `frame_limit`. Without a
    /// `receive_limit`, once the broker answers, the limit follows the maximum message size it
    /// announces, if it announces one. With one, the limit stays the client's own, and a broker
    /// announcing a larger maximum message size is refused.
    #[allow(clippy::too_many_arguments)]
    pub async fn connect<S>(
        connection_id: Uuid,
        mut stream: S,
        auth: Option<Arc<Mutex<Box<dyn crate::authentication::Authentication>>>>,
        proxy_to_broker_url: Option<String>,
        executor: Arc<Exe>,
        operation_timeout: Duration,
        outbound_channel_size: usize,
        frame_limit: FrameLimit,
        receive_limit: Option<ReceiveLimit>,
    ) -> Result<ConnectionSender<Exe>, ConnectionError>
    where
        S: Stream<Item = Result<Message, ConnectionError>>,
        S: Sink<Message, Error = ConnectionError>,
        S: Send + std::marker::Unpin + 'static,
    {
        let auth_data = Self::prepare_auth_data(auth.clone()).await?;
        stream
            .send({
                // This message carries the client's credentials, so its content is never logged.
                trace!("sending the connection message");
                messages::connect(auth_data, proxy_to_broker_url)
            })
            .await?;

        let msg = stream.next().await;
        let connected = match msg {
            Some(Ok(Message {
                command:
                    proto::BaseCommand {
                        error: Some(error), ..
                    },
                ..
            })) => Err(ConnectionError::PulsarError(
                crate::error::server_error(error.error),
                Some(error.message),
            )),
            Some(Ok(msg)) => {
                trace!("received connection response: {:?}", msg);
                let Some(c) = msg.command.connected else {
                    return Err(ConnectionError::Unexpected(format!(
                        "Unexpected message from pulsar: {:?}",
                        msg.command
                    )));
                };

                Ok(c)
            }
            Some(Err(e)) => {
                if let Some(receive_limit) = &receive_limit {
                    receive_limit.report_refused_frame(&e);
                }
                Err(e)
            }
            None => Err(ConnectionError::Disconnected),
        }?;
        // A broker leaves the field out rather than announce a negative size, so a negative one
        // is no announcement.
        let max_message_size = connected
            .max_message_size
            .and_then(|size| u32::try_from(size).ok());
        match &receive_limit {
            Some(receive_limit) => receive_limit.admit_announcement(max_message_size)?,
            None => {
                if let Some(max_message_size) = max_message_size {
                    frame_limit.set_max_message_size(max_message_size);
                }
            }
        }

        let (sink, stream) = stream.split();
        // Data plane: bounded so that producer Send commands experience natural
        // backpressure when the broker can't keep up.
        let (data_tx, data_rx) = async_channel::bounded(outbound_channel_size);
        // Control plane: unbounded so that Ping/Pong/Ack/Flow/AuthChallenge/etc.
        // can never be throttled by producer queue depth.
        let (control_tx, control_rx) = async_channel::unbounded();
        let (registrations_tx, registrations_rx) = mpsc::unbounded();
        let error = SharedError::new();
        let (receiver_shutdown_tx, receiver_shutdown_rx) = oneshot::channel();
        let (auth_challenge_tx, mut auth_challenge_rx) = mpsc::unbounded();

        if executor
            .spawn(Box::pin(
                Receiver::new(
                    stream,
                    control_tx.clone(),
                    error.clone(),
                    registrations_rx,
                    receiver_shutdown_rx,
                    auth_challenge_tx,
                    receive_limit,
                )
                .map(|_| ()),
            ))
            .is_err()
        {
            error!("the executor could not spawn the Receiver future");
            return Err(ConnectionError::Shutdown);
        }

        let (writer_end_tx, writer_end_rx) = oneshot::channel();
        let res = executor.spawn(Box::pin(write_until_ended(
            sink,
            control_rx,
            data_rx,
            writer_end_rx,
            error.clone(),
        )));
        if res.is_err() {
            error!("the executor could not spawn the Receiver future");
            return Err(ConnectionError::Shutdown);
        }

        if auth.is_some() {
            let auth_challenge_res = executor.spawn({
                let err = error.clone();
                let control_tx = control_tx.clone();
                let auth = auth.clone();
                Box::pin(async move {
                    while auth_challenge_rx.next().await.is_some() {
                        match Self::prepare_auth_data(auth.clone()).await {
                            Ok(Some(auth_data)) => {
                                let _ = control_tx.send(messages::auth_challenge(auth_data)).await;
                            }
                            Ok(None) => (),
                            Err(e) => {
                                err.set(e);
                                break;
                            }
                        }
                    }
                })
            });
            if auth_challenge_res.is_err() {
                error!("the executor could not spawn the auth_challenge future");
                return Err(ConnectionError::Shutdown);
            }
        }

        let sender = ConnectionSender::new(
            connection_id,
            data_tx,
            control_tx,
            registrations_tx,
            receiver_shutdown_tx,
            writer_end_tx,
            SerialId::new(),
            error,
            executor.clone(),
            operation_timeout,
            max_message_size,
        );

        Ok(sender)
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn id(&self) -> Uuid {
        self.id
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn error(&self) -> Option<ConnectionError> {
        self.sender.error.remove()
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn is_valid(&self) -> bool {
        !self.sender.error.is_set()
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Chain to send a message, e.g. conn.sender().send_ping()
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn sender(&self) -> &ConnectionSender<Exe> {
        &self.sender
    }
}

impl<Exe: Executor> Drop for Connection<Exe> {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn drop(&mut self) {
        debug!("dropping connection {} for {}", self.id, self.url);
        if let Some(shutdown) = take_signal(&self.sender.receiver_shutdown) {
            let _ = shutdown.send(());
        }
    }
}

/// Takes a signal that is sent at most once, also after a thread panicked while holding it.
fn take_signal(
    signal: &std::sync::Mutex<Option<oneshot::Sender<()>>>,
) -> Option<oneshot::Sender<()>> {
    signal
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

/// Writes what the control and data planes queue for the peer, the control plane first, until a
/// plane is closed with nothing left in it, a write fails, or [`ConnectionSender::end`] ends the
/// connection.
///
/// An end stops even a write the peer does not take, so the socket can close. A connection that
/// drops without being ended keeps writing what was queued before it dropped.
async fn write_until_ended<S>(
    mut sink: S,
    control_rx: async_channel::Receiver<Message>,
    data_rx: async_channel::Receiver<Message>,
    end: oneshot::Receiver<()>,
    error: SharedError,
) where
    S: Sink<Message, Error = ConnectionError> + Unpin,
{
    // A sender dropped without ending completes this as canceled, which leaves it terminated, so
    // the selections below poll it no more.
    let mut end = end.fuse();
    loop {
        // Drain the control plane ahead of the data plane so that broker
        // keepalive pongs and other RPCs are flushed promptly even when
        // producer fan-in has saturated the data channel.
        let msg = futures::select_biased! {
            ended = end => {
                if ended.is_ok() {
                    break;
                }
                continue;
            }
            msg = control_rx.recv().fuse() => match msg {
                Ok(msg) => msg,
                Err(_) => break,
            },
            msg = data_rx.recv().fuse() => match msg {
                Ok(msg) => msg,
                Err(_) => break,
            },
        };
        let mut write = sink.send(msg).fuse();
        let written = loop {
            futures::select_biased! {
                ended = end => if ended.is_ok() {
                    break None;
                },
                written = write => break Some(written),
            }
        };
        match written {
            Some(Ok(())) => {}
            Some(Err(e)) => {
                error.set(e);
                break;
            }
            None => break,
        }
    }
}

#[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
fn extract_message<T: Debug, F>(message: Message, extract: F) -> Result<T, ConnectionError>
where
    F: FnOnce(Message) -> Option<T>,
{
    if let Some(e) = message.command.error {
        Err(ConnectionError::PulsarError(
            crate::error::server_error(e.error),
            Some(e.message),
        ))
    } else if message.command.close_producer.is_some() {
        // The broker closed the producer this request is of, so it never answers the request.
        Err(ConnectionError::ProducerClosed)
    } else if let Some(e) = message.command.send_error {
        // The broker refused one message it received, such as one above a topic's
        // `maxMessageSize` policy, and keeps the connection and the producer open.
        Err(ConnectionError::PulsarError(
            crate::error::server_error(e.error),
            Some(e.message),
        ))
    } else {
        let cmd = message.command.clone();
        if let Some(extracted) = extract(message) {
            trace!("extracted message: {:?}", extracted);
            Ok(extracted)
        } else {
            Err(ConnectionError::UnexpectedResponse(format!("{cmd:?}")))
        }
    }
}

pub(crate) mod messages {
    use chrono::Utc;
    use proto::MessageIdData;

    use crate::{
        connection::Authentication,
        consumer::ConsumerOptions,
        message::{
            proto::{self, base_command::Type as CommandType, command_subscribe::SubType},
            Message, Payload,
        },
        producer::{self, ProducerOptions},
    };

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn connect(auth: Option<Authentication>, proxy_to_broker_url: Option<String>) -> Message {
        let (auth_method_name, auth_data) = match auth {
            Some(auth) => (Some(auth.name), Some(auth.data)),
            None => (None, None),
        };

        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Connect as i32,
                connect: Some(proto::CommandConnect {
                    auth_method_name,
                    auth_data,
                    proxy_to_broker_url,
                    client_version: proto::client_version(),
                    protocol_version: Some(12),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn ping() -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Ping as i32,
                ping: Some(proto::CommandPing {}),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn pong() -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Pong as i32,
                pong: Some(proto::CommandPong {}),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn create_producer(
        topic: String,
        producer_name: Option<String>,
        producer_id: u64,
        request_id: u64,
        options: ProducerOptions,
    ) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Producer as i32,
                producer: Some(proto::CommandProducer {
                    topic,
                    producer_id,
                    request_id,
                    producer_name,
                    encrypted: options.encrypted,
                    metadata: options
                        .metadata
                        .iter()
                        .map(|(k, v)| proto::KeyValue {
                            key: k.clone(),
                            value: v.clone(),
                        })
                        .collect(),
                    schema: options.schema,
                    producer_access_mode: options.access_mode,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn get_topics_of_namespace(
        request_id: u64,
        namespace: String,
        mode: proto::command_get_topics_of_namespace::Mode,
    ) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::GetTopicsOfNamespace as i32,
                get_topics_of_namespace: Some(proto::CommandGetTopicsOfNamespace {
                    request_id,
                    namespace,
                    mode: Some(mode as i32),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn get_schema(request_id: u64, topic: &str, version: Option<Vec<u8>>) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::GetSchema as i32,
                get_schema: Some(proto::CommandGetSchema {
                    request_id,
                    topic: topic.to_string(),
                    schema_version: version,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) fn send(
        producer_id: u64,
        producer_name: String,
        sequence_id: u64,
        message: producer::ProducerMessage,
    ) -> Message {
        let properties = message
            .properties
            .into_iter()
            .map(|(key, value)| proto::KeyValue { key, value })
            .collect();

        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Send as i32,
                send: Some(proto::CommandSend {
                    producer_id,
                    sequence_id,
                    num_messages: message.num_messages_in_batch,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: Some(Payload {
                metadata: proto::MessageMetadata {
                    producer_name,
                    sequence_id,
                    properties,
                    publish_time: Utc::now().timestamp_millis() as u64,
                    replicated_from: None,
                    partition_key: message.partition_key,
                    partition_key_b64_encoded: message.partition_key_b64_encoded,
                    ordering_key: message.ordering_key,
                    replicate_to: message.replicate_to,
                    compression: message.compression,
                    uncompressed_size: message.uncompressed_size,
                    num_messages_in_batch: message.num_messages_in_batch,
                    event_time: message.event_time,
                    encryption_keys: message.encryption_keys,
                    encryption_algo: message.encryption_algo,
                    encryption_param: message.encryption_param,
                    schema_version: message.schema_version,
                    deliver_at_time: message.deliver_at_time,
                    ..Default::default()
                },
                data: message.payload,
            }),
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn lookup_topic(topic: String, authoritative: bool, request_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Lookup as i32,
                lookup_topic: Some(proto::CommandLookupTopic {
                    topic,
                    request_id,
                    authoritative: Some(authoritative),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn lookup_partitioned_topic(topic: String, request_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::PartitionedMetadata as i32,
                partition_metadata: Some(proto::CommandPartitionedTopicMetadata {
                    topic,
                    request_id,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn consumer_stats(request_id: u64, consumer_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::ConsumerStats as i32,
                consumer_stats: Some(proto::CommandConsumerStats {
                    request_id,
                    consumer_id,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn get_last_message_id(consumer_id: u64, request_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::GetLastMessageId as i32,
                get_last_message_id: Some(proto::CommandGetLastMessageId {
                    consumer_id,
                    request_id,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn close_producer(producer_id: u64, request_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::CloseProducer as i32,
                close_producer: Some(proto::CommandCloseProducer {
                    producer_id,
                    request_id,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn subscribe(
        topic: String,
        subscription: String,
        sub_type: SubType,
        consumer_id: u64,
        request_id: u64,
        consumer_name: Option<String>,
        options: ConsumerOptions,
    ) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Subscribe as i32,
                subscribe: Some(proto::CommandSubscribe {
                    topic,
                    subscription,
                    sub_type: sub_type as i32,
                    consumer_id,
                    request_id,
                    consumer_name,
                    priority_level: options.priority_level,
                    durable: options.durable,
                    metadata: options
                        .metadata
                        .iter()
                        .map(|(k, v)| proto::KeyValue {
                            key: k.clone(),
                            value: v.clone(),
                        })
                        .collect(),
                    read_compacted: Some(options.read_compacted.unwrap_or(false)),
                    initial_position: Some(options.initial_position.into()),
                    schema: options.schema,
                    start_message_id: options.start_message_id,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn flow(consumer_id: u64, message_permits: u32) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Flow as i32,
                flow: Some(proto::CommandFlow {
                    consumer_id,
                    message_permits,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn ack(
        consumer_id: u64,
        message_id: Vec<proto::MessageIdData>,
        cumulative: bool,
        request_id: Option<u64>,
    ) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Ack as i32,
                ack: Some(proto::CommandAck {
                    consumer_id,
                    ack_type: if cumulative {
                        proto::command_ack::AckType::Cumulative as i32
                    } else {
                        proto::command_ack::AckType::Individual as i32
                    },
                    message_id,
                    validation_error: None,
                    properties: Vec::new(),
                    request_id,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn redeliver_unacknowleged_messages(
        consumer_id: u64,
        message_ids: Vec<proto::MessageIdData>,
    ) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::RedeliverUnacknowledgedMessages as i32,
                redeliver_unacknowledged_messages: Some(
                    proto::CommandRedeliverUnacknowledgedMessages {
                        consumer_id,
                        message_ids,
                        ..Default::default()
                    },
                ),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn close_consumer(consumer_id: u64, request_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::CloseConsumer as i32,
                close_consumer: Some(proto::CommandCloseConsumer {
                    consumer_id,
                    request_id,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn seek(
        consumer_id: u64,
        request_id: u64,
        message_id: Option<MessageIdData>,
        message_publish_time: Option<u64>,
    ) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Seek as i32,
                seek: Some(proto::CommandSeek {
                    consumer_id,
                    request_id,
                    message_id,
                    message_publish_time,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn unsubscribe(consumer_id: u64, request_id: u64) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::Unsubscribe as i32,
                unsubscribe: Some(proto::CommandUnsubscribe {
                    consumer_id,
                    request_id,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn auth_challenge(auth: Authentication) -> Message {
        Message {
            command: proto::BaseCommand {
                r#type: CommandType::AuthResponse as i32,
                auth_response: Some(proto::CommandAuthResponse {
                    response: Some(proto::AuthData {
                        auth_method_name: Some(auth.name),
                        auth_data: Some(auth.data),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use async_trait::async_trait;
    use futures::{
        channel::{mpsc, oneshot},
        lock::Mutex,
        stream::StreamExt,
        FutureExt, SinkExt,
    };
    use tokio::{net::TcpListener, sync::RwLock};
    use uuid::Uuid;

    use super::{
        messages, write_until_ended, Connection, ConnectionSender, ProducerClosed, Receiver,
        Register, RequestKey,
    };
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    use crate::TokioExecutor;
    use crate::{
        authentication::Authentication,
        error::{AuthenticationError, ConnectionError, SharedError},
        message::{
            BaseCommand, Codec, FrameLimit, Message, Metadata, Payload, MESSAGE_SIZE_FRAME_PADDING,
        },
        producer::ProducerMessage,
        proto::{
            base_command::Type as CommandType, AuthData, CommandAuthChallenge, CommandAuthResponse,
            CommandConnected, CommandError, CommandMessage, CommandPing, CommandSendError,
            MessageIdData, ServerError,
        },
    };

    /// A broker can close a producer right after it created it. The answer and the close are then
    /// read in one turn of the receiver, while what the producer registered is still queued.
    #[tokio::test]
    async fn receiver_finds_the_queued_registration_of_a_producer_the_broker_closes() {
        let producer_id = 7;
        let closed = ProducerClosed::default();
        let (registrations_tx, registrations_rx) = mpsc::unbounded();
        let (resolver, answer) = oneshot::channel();
        let mut queued = Some((closed.clone(), resolver, registrations_tx.clone()));
        let inbound = futures::stream::poll_fn(move |_| {
            let Some((closed, resolver, registrations)) = queued.take() else {
                return std::task::Poll::Pending;
            };
            registrations
                .unbounded_send(Register::Producer {
                    producer_id,
                    closed,
                })
                .unwrap();
            registrations
                .unbounded_send(Register::Request {
                    key: RequestKey::ProducerSend {
                        producer_id,
                        sequence_id: 0,
                    },
                    resolver,
                })
                .unwrap();
            std::task::Poll::Ready(Some(Ok(messages::close_producer(producer_id, u64::MAX))))
        });
        let (control_tx, _control_rx) = async_channel::unbounded();
        let (_receiver_shutdown_tx, receiver_shutdown_rx) = oneshot::channel();
        let (auth_challenge_tx, _auth_challenge_rx) = mpsc::unbounded();
        let mut receiver = Receiver::new(
            inbound,
            control_tx,
            SharedError::new(),
            registrations_rx,
            receiver_shutdown_rx,
            auth_challenge_tx,
            None,
        );

        assert!(futures::poll!(&mut receiver).is_pending());
        assert!(closed.is_recorded());
        let answered = answer.now_or_never().expect("the close answers it");
        assert!(answered.unwrap().command.close_producer.is_some());

        // A message the producer hands over later is answered too.
        let (resolver, answer) = oneshot::channel();
        registrations_tx
            .unbounded_send(Register::Request {
                key: RequestKey::ProducerSend {
                    producer_id,
                    sequence_id: 1,
                },
                resolver,
            })
            .unwrap();
        assert!(futures::poll!(&mut receiver).is_pending());
        let answered = answer.now_or_never().expect("the close answers it");
        assert!(answered.unwrap().command.close_producer.is_some());
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn receiver_auth_challenge_test() {
        let (message_tx, message_rx) = mpsc::unbounded();
        let (control_tx, _control_rx) = async_channel::unbounded();
        let (_registrations_tx, registrations_rx) = mpsc::unbounded();
        let error = SharedError::new();
        let (_receiver_shutdown_tx, receiver_shutdown_rx) = oneshot::channel();
        let (auth_challenge_tx, mut auth_challenge_rx) = mpsc::unbounded();

        let _ = message_tx.unbounded_send(Ok(Message {
            command: BaseCommand {
                r#type: 36,
                auth_challenge: Some(CommandAuthChallenge {
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: None,
        }));

        tokio::spawn(Box::pin(Receiver::new(
            message_rx,
            control_tx,
            error.clone(),
            registrations_rx,
            receiver_shutdown_rx,
            auth_challenge_tx,
            None,
        )));

        if error.is_set() {
            panic!("{:?}", error.remove())
        }

        match tokio::time::timeout(Duration::from_secs(1), auth_challenge_rx.next()).await {
            Ok(auth) => assert!(auth.is_some()),
            _ => panic!("operation timeout"),
        };
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn receiver_routes_ping_to_control_channel() {
        let (message_tx, message_rx) = mpsc::unbounded();
        let (control_tx, control_rx) = async_channel::unbounded();
        let (_registrations_tx, registrations_rx) = mpsc::unbounded();
        let error = SharedError::new();
        let (_receiver_shutdown_tx, receiver_shutdown_rx) = oneshot::channel();
        let (auth_challenge_tx, _auth_challenge_rx) = mpsc::unbounded();

        message_tx
            .unbounded_send(Ok(super::messages::ping()))
            .unwrap();

        tokio::spawn(Box::pin(Receiver::new(
            message_rx,
            control_tx,
            error.clone(),
            registrations_rx,
            receiver_shutdown_rx,
            auth_challenge_tx,
            None,
        )));

        let pong = tokio::time::timeout(Duration::from_secs(1), control_rx.recv())
            .await
            .expect("timed out waiting for pong on control channel")
            .expect("control channel closed unexpectedly");

        assert!(
            pong.command.pong.is_some(),
            "expected pong response on control channel, got {:?}",
            pong.command
        );
        assert!(!error.is_set(), "receiver should not set error on ping");
    }

    /// What refused a connection reaches the caller as it was answered: a broker that refuses the
    /// client's credentials is not an unexplained failure to connect, and never retried.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn connection_refused_by_the_broker_keeps_its_answer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let broker = tokio::spawn(async move {
            let (stream, _peer) = listener.accept().await.unwrap();
            let mut stream = tokio_util::codec::Framed::new(stream, Codec::default());
            let connect = stream.next().await.unwrap().unwrap();
            assert!(connect.command.connect.is_some());
            stream
                .send(Message {
                    command: BaseCommand {
                        r#type: CommandType::Error as i32,
                        error: Some(CommandError {
                            request_id: u64::MAX,
                            error: ServerError::AuthenticationError as i32,
                            message: "Failed to authenticate".to_string(),
                        }),
                        ..Default::default()
                    },
                    payload: None,
                })
                .await
                .unwrap();
        });

        let refusal = Connection::new(
            url::Url::parse(&format!("pulsar://{address}")).unwrap(),
            None,
            None,
            &[],
            false,
            true,
            Default::default(),
            Duration::from_secs(5),
            Duration::from_secs(5),
            1,
            Arc::new(TokioExecutor),
            None,
        )
        .await
        .err()
        .expect("the broker refused the connection");

        broker.await.unwrap();
        assert!(!refusal.establish_retryable());
        match refusal {
            ConnectionError::PulsarError(Some(ServerError::AuthenticationError), Some(reason)) => {
                assert_eq!(reason, "Failed to authenticate");
            }
            other => panic!("expected the broker's refusal, got {other:?}"),
        }
    }

    struct TestAuthentication {
        count: Arc<RwLock<usize>>,
    }

    #[async_trait]
    impl Authentication for TestAuthentication {
        fn auth_method_name(&self) -> String {
            "test_auth".to_string()
        }
        async fn initialize(&mut self) -> Result<(), AuthenticationError> {
            Ok(())
        }
        async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError> {
            *self.count.write().await += 1;
            Ok("test_auth_data".as_bytes().to_vec())
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn connection_auth_challenge_test() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let frame_limit = FrameLimit::default();

        let stream = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .map(|stream| tokio_util::codec::Framed::new(stream, Codec::new(frame_limit.clone())))
            .unwrap();

        let mut server_stream = listener
            .accept()
            .await
            .map(|(stream, _)| tokio_util::codec::Framed::new(stream, Codec::default()))
            .unwrap();

        let auth_count = Arc::new(RwLock::new(0));

        server_stream
            .send(Message {
                command: BaseCommand {
                    connected: Some(CommandConnected {
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                payload: None,
            })
            .await
            .unwrap();

        server_stream
            .send(Message {
                command: BaseCommand {
                    r#type: 36,
                    auth_challenge: Some(CommandAuthChallenge {
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                payload: None,
            })
            .await
            .unwrap();

        let connection = Connection::connect(
            Uuid::new_v4(),
            stream,
            Some(Arc::new(Mutex::new(Box::new(TestAuthentication {
                count: auth_count.clone(),
            })))),
            None,
            TokioExecutor.into(),
            Duration::from_secs(10),
            100,
            frame_limit,
            None,
        )
        .await;

        let _ = server_stream.next().await;
        let auth_challenge = server_stream.next().await.unwrap();

        assert!(connection.is_ok());
        assert_eq!(*auth_count.read().await, 2);
        match auth_challenge {
            Ok(Message {
                command:
                    BaseCommand {
                        auth_response:
                            Some(CommandAuthResponse {
                                response:
                                    Some(AuthData {
                                        auth_method_name,
                                        auth_data,
                                    }),
                                ..
                            }),
                        ..
                    },
                ..
            }) => {
                assert_eq!(auth_method_name.unwrap(), "test_auth");
                assert_eq!(
                    String::from_utf8(auth_data.unwrap()).unwrap(),
                    "test_auth_data"
                );
            }
            _ => panic!("Unexpected message"),
        };
    }
    /// Connects a client to a loopback server that answers its handshake with `connected`, and
    /// returns the client's sender and the server's end once the server has read the handshake.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn connect_to_server(
        connected: CommandConnected,
    ) -> (
        ConnectionSender<TokioExecutor>,
        tokio_util::codec::Framed<tokio::net::TcpStream, Codec>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let frame_limit = FrameLimit::default();
        let stream = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .map(|stream| tokio_util::codec::Framed::new(stream, Codec::new(frame_limit.clone())))
            .unwrap();
        let mut server_stream = listener
            .accept()
            .await
            .map(|(stream, _)| tokio_util::codec::Framed::new(stream, Codec::default()))
            .unwrap();
        server_stream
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

        let sender = Connection::connect(
            Uuid::new_v4(),
            stream,
            None,
            None,
            TokioExecutor.into(),
            Duration::from_secs(10),
            100,
            frame_limit,
            None,
        )
        .await
        .unwrap();
        let connect = server_stream.next().await.unwrap().unwrap();
        assert!(connect.command.connect.is_some());
        (sender, server_stream)
    }

    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn message_with_payload(len: usize) -> ProducerMessage {
        ProducerMessage {
            payload: vec![b'x'; len],
            properties: [("source".to_string(), "test".to_string())].into(),
            partition_key: Some("key".to_string()),
            ..Default::default()
        }
    }

    /// The size of the metadata the connection writes in front of a message with `payload_len`
    /// payload bytes.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    fn metadata_len(sequence_id: u64, payload_len: usize) -> usize {
        let message = messages::send(
            1,
            "producer".to_string(),
            sequence_id,
            message_with_payload(payload_len),
        );
        prost::Message::encoded_len(&message.payload.unwrap().metadata)
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_connection_that_refused_a_frame_answers_every_later_request_with_the_refusal() {
        let max_message_size: u32 = 256;
        let max_frame_size = max_message_size as usize + MESSAGE_SIZE_FRAME_PADDING as usize;
        let refused = |error: &ConnectionError| {
            matches!(
                error,
                ConnectionError::FrameTooLarge { max_frame_size: max, .. } if *max == max_frame_size
            )
        };
        let (sender, mut server_stream) = connect_to_server(CommandConnected {
            max_message_size: Some(max_message_size as i32),
            ..Default::default()
        })
        .await;
        server_stream
            .send(Message {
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
                    data: vec![b'x'; 20 * 1024],
                }),
            })
            .await
            .unwrap();

        // Once the connection stopped reading, a request that waits for the broker's answer fails
        // with the refusal, not a disconnection, so an acknowledgement names why it cannot be
        // confirmed.
        let error = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Err(error) = sender
                    .send_ack_with_receipt(1, vec![MessageIdData::default()], false)
                    .await
                {
                    return error;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the connection stops reading on the oversized frame");
        assert!(refused(&error), "{error:?}");

        // A failure after the refusal does not replace it, and taking it leaves it in place.
        sender.error.set(ConnectionError::Disconnected);
        for _ in 0..2 {
            let error = sender
                .error
                .remove()
                .expect("the refusal stays the connection's error");
            assert!(refused(&error), "{error:?}");
        }
        assert!(sender.error.is_set());
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn connection_refuses_a_frame_above_the_announced_max_message_size() {
        let max_message_size: u32 = 256;
        let (sender, mut server_stream) = connect_to_server(CommandConnected {
            max_message_size: Some(max_message_size as i32),
            ..Default::default()
        })
        .await;

        // A frame within the limit is read as before: the connection answers a ping.
        server_stream
            .send(Message {
                command: BaseCommand {
                    r#type: CommandType::Ping as i32,
                    ping: Some(CommandPing {}),
                    ..Default::default()
                },
                payload: None,
            })
            .await
            .unwrap();
        let pong = server_stream.next().await.unwrap().unwrap();
        assert!(pong.command.pong.is_some());

        // A message frame larger than the announced maximum message size and its room for the
        // command and the metadata.
        server_stream
            .send(Message {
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
                    data: vec![b'x'; 20 * 1024],
                }),
            })
            .await
            .unwrap();

        let error = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(error) = sender.error.remove() {
                    return error;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the connection ends on the oversized frame");
        match error {
            ConnectionError::FrameTooLarge {
                size,
                max_frame_size,
            } => {
                assert_eq!(
                    max_frame_size,
                    max_message_size as usize + MESSAGE_SIZE_FRAME_PADDING as usize
                );
                assert!(size > max_frame_size);
            }
            other => panic!("expected FrameTooLarge, got {other:?}"),
        }
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn connection_writes_only_messages_within_the_announced_max_message_size() {
        let max_message_size = 256;
        let (sender, mut server_stream) = connect_to_server(CommandConnected {
            max_message_size: Some(max_message_size as i32),
            ..Default::default()
        })
        .await;
        assert_eq!(sender.max_message_size(), Some(max_message_size));

        let fitting_payload = max_message_size as usize - metadata_len(0, 0);
        let refused = sender
            .send(
                1,
                "producer".to_string(),
                0,
                message_with_payload(fitting_payload + 1),
                false,
            )
            .await;
        match refused {
            Err(ConnectionError::MessageTooLarge {
                size,
                max_message_size: announced,
            }) => {
                assert_eq!(size, max_message_size as usize + 1);
                assert_eq!(announced, max_message_size);
            }
            Err(error) => panic!("expected MessageTooLarge, got {error:?}"),
            Ok(_) => panic!("a message above the announced maximum was accepted"),
        }

        let _receipt = sender
            .send(
                1,
                "producer".to_string(),
                1,
                message_with_payload(fitting_payload),
                false,
            )
            .await
            .unwrap();
        // The refused message never reached the broker: the first message it reads is the one
        // that fits exactly.
        let written = server_stream.next().await.unwrap().unwrap();
        assert_eq!(written.command.send.unwrap().sequence_id, 1);
        let payload = written.payload.unwrap();
        assert_eq!(
            prost::Message::encoded_len(&payload.metadata) + payload.data.len(),
            max_message_size as usize
        );
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn connection_without_an_announced_max_message_size_writes_any_message() {
        let (sender, mut server_stream) = connect_to_server(CommandConnected::default()).await;
        assert_eq!(sender.max_message_size(), None);

        let _receipt = sender
            .send(
                1,
                "producer".to_string(),
                0,
                message_with_payload(64 * 1024),
                false,
            )
            .await
            .unwrap();
        let written = server_stream.next().await.unwrap().unwrap();
        assert_eq!(written.payload.unwrap().data.len(), 64 * 1024);
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_send_error_resolves_the_send_with_the_server_error() {
        let (sender, mut server_stream) = connect_to_server(CommandConnected::default()).await;
        let receipt = sender
            .send(
                7,
                "producer".to_string(),
                3,
                message_with_payload(16),
                false,
            )
            .await
            .unwrap();
        let written = server_stream.next().await.unwrap().unwrap();
        assert!(written.command.send.is_some());

        server_stream
            .send(Message {
                command: BaseCommand {
                    r#type: CommandType::SendError as i32,
                    send_error: Some(CommandSendError {
                        producer_id: 7,
                        sequence_id: 3,
                        error: ServerError::NotAllowedError as i32,
                        message: "Exceed maximum message size".to_string(),
                    }),
                    ..Default::default()
                },
                payload: None,
            })
            .await
            .unwrap();

        match tokio::time::timeout(Duration::from_secs(10), receipt).await {
            Ok(Err(ConnectionError::PulsarError(Some(ServerError::NotAllowedError), message))) => {
                assert_eq!(message.as_deref(), Some("Exceed maximum message size"));
            }
            Ok(other) => panic!("expected the broker's NotAllowedError, got {other:?}"),
            Err(_) => panic!("the send error never resolved the send"),
        }
        assert!(
            !sender.error.is_set(),
            "a refused message leaves the connection usable"
        );
    }

    /// A peer that takes no more bytes: every write waits for it.
    struct StalledPeer;

    impl futures::Sink<Message> for StalledPeer {
        type Error = ConnectionError;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn start_send(self: std::pin::Pin<&mut Self>, _item: Message) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Pending
        }
    }

    #[test]
    fn an_ended_writer_stops_while_its_peer_takes_nothing() {
        futures::executor::block_on(async {
            let (control_tx, control_rx) = async_channel::unbounded();
            let (_data_tx, data_rx) = async_channel::bounded(1);
            let (end_tx, end_rx) = oneshot::channel();
            let writer =
                write_until_ended(StalledPeer, control_rx, data_rx, end_rx, SharedError::new());
            futures::pin_mut!(writer);
            control_tx.try_send(messages::ping()).unwrap();
            assert!(
                futures::poll!(&mut writer).is_pending(),
                "the peer takes nothing, so the write waits"
            );

            end_tx.send(()).unwrap();

            assert!(
                futures::poll!(&mut writer).is_ready(),
                "the end stops the waiting write"
            );
        });
    }

    #[test]
    fn a_writer_whose_connection_drops_without_an_end_writes_what_was_queued() {
        futures::executor::block_on(async {
            let (control_tx, control_rx) = async_channel::unbounded();
            let (_data_tx, data_rx) = async_channel::bounded(1);
            let (end_tx, end_rx) = oneshot::channel::<()>();
            let (written_tx, written_rx) = mpsc::unbounded::<Message>();
            control_tx.try_send(messages::ping()).unwrap();
            control_tx.try_send(messages::pong()).unwrap();
            drop(end_tx);
            drop(control_tx);

            write_until_ended(
                written_tx.sink_map_err(|_| ConnectionError::Disconnected),
                control_rx,
                data_rx,
                end_rx,
                SharedError::new(),
            )
            .await;

            let written: Vec<Message> = written_rx.collect().await;
            assert_eq!(written.len(), 2, "both queued messages are written");
            assert!(written[0].command.ping.is_some());
            assert!(written[1].command.pong.is_some());
        });
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn an_ended_connection_closes_its_socket_and_fails_the_request_it_holds() {
        let (sender, mut server_stream) = connect_to_server(CommandConnected::default()).await;
        let close = sender.close_producer(7);
        futures::pin_mut!(close);
        assert!(futures::poll!(&mut close).is_pending());
        let written = server_stream.next().await.unwrap().unwrap();
        assert!(written.command.close_producer.is_some());

        sender.end();

        match tokio::time::timeout(Duration::from_secs(5), close).await {
            Ok(Err(ConnectionError::Disconnected)) => {}
            Ok(other) => {
                panic!("expected the waiting close to fail as disconnected, got {other:?}")
            }
            Err(_) => panic!("the waiting close was still waiting"),
        }
        assert!(
            sender.error.is_set(),
            "an ended connection is no longer valid"
        );
        let read = tokio::time::timeout(Duration::from_secs(5), server_stream.next())
            .await
            .expect("the broker sees the socket close");
        assert!(
            read.is_none_or(|read| read.is_err()),
            "nothing follows the end of the connection"
        );
    }
}

#[cfg(all(
    test,
    any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    )
))]
#[path = "connection_receive_limit_tests.rs"]
mod receive_limit_tests;
