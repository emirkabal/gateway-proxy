use bytes::Bytes;
use flate2::{Compress, Compression, FlushCompress, Status};
use futures_util::{Sink, SinkExt, StreamExt};
use http_body_util::Full;
use hyper::{body::Incoming, service::service_fn, Method, Request, Response, StatusCode};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use itoa::Buffer;
use metrics_exporter_prometheus::PrometheusHandle;
#[cfg(not(feature = "simd-json"))]
use serde_json::{to_string, Value as OwnedValue};
#[cfg(feature = "simd-json")]
use simd_json::{to_string, OwnedValue};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    sync::{
        broadcast::error::RecvError,
        mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
        oneshot,
    },
};
use tokio_websockets::{Error, Limits, Message, ServerBuilder};
use tracing::{debug, error, info, trace, warn};

use std::{
    convert::Infallible,
    future::ready,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    config::CONFIG,
    deserializer::{GatewayEvent, SequenceInfo},
    model::{Identify, Resume},
    state::{Session, Shard, State},
    upgrade,
};

const HELLO: &str = r#"{"t":null,"s":null,"op":10,"d":{"heartbeat_interval":41250}}"#;
const HEARTBEAT_ACK: &str = r#"{"t":null,"s":null,"op":11,"d":null}"#;
const INVALID_SESSION: &str = r#"{"t":null,"s":null,"op":9,"d":false}"#;
const RESUMED: &str = r#"{"t":"RESUMED","s":null,"op":0,"d":{}}"#;

const TRAILER: [u8; 4] = [0x00, 0x00, 0xff, 0xff];

/// How long writing one message to a client may take. A client that stops reading for this
/// long is disconnected instead of being left with a sink that never writes again (it would
/// get no events and no heartbeat ACKs while its socket stays open).
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// How long after a shard's READY its unavailable guilds count as an outage rather than guilds
/// Discord has yet to send.
const UNAVAILABLE_AFTER: Duration = Duration::from_secs(60);

async fn send_message<S>(addr: SocketAddr, sink: &mut S, message: Message) -> Result<(), Error>
where
    S: Sink<Message, Error = Error> + Unpin + Send,
{
    if let Ok(result) = tokio::time::timeout(SEND_TIMEOUT, sink.send(message)).await {
        result
    } else {
        warn!("[{addr}] Writing to the client took over {SEND_TIMEOUT:?}, disconnecting");
        Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "client write timed out",
        )))
    }
}

fn compress_full(compressor: &mut Compress, output: &mut Vec<u8>, input: &[u8]) {
    let before_in = compressor.total_in() as usize;
    while (compressor.total_in() as usize) - before_in < input.len() {
        let offset = (compressor.total_in() as usize) - before_in;
        match compressor
            .compress_vec(&input[offset..], output, FlushCompress::None)
            .unwrap()
        {
            Status::Ok => {}
            Status::BufError => output.reserve(4096),
            Status::StreamEnd => break,
        }
    }

    while !output.ends_with(&TRAILER) {
        output.reserve(5);
        if compressor
            .compress_vec(&[], output, FlushCompress::Sync)
            .unwrap()
            == Status::StreamEnd
        {
            break;
        }
    }
}

async fn sink_from_queue<S>(
    addr: SocketAddr,
    mut use_zlib: bool,
    compress_rx: oneshot::Receiver<Option<bool>>,
    mut message_stream: UnboundedReceiver<Message>,
    mut sink: S,
) -> Result<(), Error>
where
    S: Sink<Message, Error = Error> + Unpin + Send,
{
    // Initialize a zlib encoder with similar settings to Discord's
    let mut compress = Compress::new(Compression::fast(), true);
    let mut compression_buffer = Vec::with_capacity(32 * 1024);

    // At first, we will have to send a HELLO
    if use_zlib {
        compress_full(&mut compress, &mut compression_buffer, HELLO.as_bytes());

        send_message(
            addr,
            &mut sink,
            Message::binary(Bytes::from(compression_buffer.clone())),
        )
        .await?;
    } else {
        send_message(addr, &mut sink, Message::text(HELLO.to_string())).await?;
    }

    // Keep writing while waiting for the compression choice of IDENTIFY/RESUME: a client whose
    // RESUME fails never sends it, and heartbeat ACKs and INVALID_SESSION queued meanwhile must
    // still reach it (Gelbpunkt/gateway-proxy#29). Nothing compressed is queued before IDENTIFY.
    let mut compress_rx = compress_rx;
    loop {
        tokio::select! {
            biased;
            choice = &mut compress_rx => {
                if choice == Ok(Some(true)) {
                    use_zlib = true;
                }
                break;
            }
            msg = message_stream.recv() => {
                let Some(msg) = msg else { return Ok(()) };
                trace!("[{addr}] Sending {msg:?}");
                send_message(addr, &mut sink, msg).await?;
            }
        }
    }

    while let Some(msg) = message_stream.recv().await {
        trace!("[{addr}] Sending {msg:?}");

        if use_zlib {
            compression_buffer.clear();
            compress_full(&mut compress, &mut compression_buffer, &msg.into_payload());

            send_message(
                addr,
                &mut sink,
                Message::binary(Bytes::from(compression_buffer.clone())),
            )
            .await?;
        } else {
            send_message(addr, &mut sink, msg).await?;
        }
    }

    Ok(())
}

async fn forward_shard(
    session_id: String,
    shard_status: Arc<Shard>,
    stream_writer: UnboundedSender<Message>,
    send_guilds: bool,
    mut seq: usize,
) {
    let shard_id = shard_status.id;

    debug!("[Shard {shard_id}] Starting to send events to client",);

    // Wait until we have a valid READY payload for this shard
    let (ready_payload, ready_for) = shard_status.ready.wait_until_ready().await;

    // Subscribe before taking the snapshot, so events dispatched while it is built and queued
    // reach this client after it instead of being lost (a guild joining in between would never
    // arrive).
    let mut event_receiver = shard_status.events.subscribe();

    if send_guilds {
        // Get a fake ready payload to send to the client
        let mut ready_payload = shard_status
            .guilds
            .get_ready_payload(ready_payload, &mut seq);

        // Overwrite the session ID in the READY
        ready_payload
            .d
            .insert(String::from("session_id"), OwnedValue::String(session_id));

        if let Ok(serialized) = to_string(&ready_payload) {
            debug!("[Shard {shard_id}] Sending newly created READY");
            let _res = stream_writer.send(Message::text(serialized));
        }

        // Send GUILD_CREATE/GUILD_DELETEs based on guild availability
        // Build one guild at a time and yield regularly: a full replay is CPU heavy and many
        // clients replay at once when a bot rolls over, which must not starve heartbeats.
        let started = Instant::now();
        let guild_ids = shard_status.guilds.guild_ids();
        for (index, guild_id) in guild_ids.iter().enumerate() {
            if let Some(payload) = shard_status.guilds.get_guild_payload(*guild_id, &mut seq) {
                trace!(
                    "[Shard {shard_id}] Sending newly created GUILD_CREATE/GUILD_DELETE payload"
                );
                if stream_writer.send(Message::text(payload)).is_err() {
                    return;
                }
            }
            if index % 16 == 15 {
                tokio::task::yield_now().await;
            }
        }
        // Right after the shard's READY, Discord is still sending its guilds and they arrive
        // live. Only guilds still unavailable once that is over get a GUILD_DELETE.
        let unavailable = if ready_for >= UNAVAILABLE_AFTER {
            shard_status.guilds.unavailable_guild_payloads(&mut seq)
        } else {
            Vec::new()
        };
        let unavailable_count = unavailable.len();
        for payload in unavailable {
            if stream_writer.send(Message::text(payload)).is_err() {
                return;
            }
        }
        info!(
            "[Shard {shard_id}] Replayed {} guilds and {unavailable_count} unavailable in {:?}",
            guild_ids.len(),
            started.elapsed()
        );
    } else {
        let _res = stream_writer.send(Message::text(RESUMED.to_string()));
    }

    // For formatting the sequence number as a string, reuse a buffer
    let mut buffer = Buffer::new();

    loop {
        let res = event_receiver.recv().await;

        if let Ok((mut payload, sequence)) = res {
            // Overwrite the sequence number
            if let Some(SequenceInfo(_, sequence_range)) = sequence {
                seq += 1;
                payload.replace_range(sequence_range, buffer.format(seq));
            }

            let _res = stream_writer.send(Message::text(payload));
        } else if let Err(RecvError::Lagged(amt)) = res {
            warn!("[Shard {shard_id}] Client is {amt} events behind!");
        }
    }
}

#[allow(clippy::too_many_lines)]
pub async fn handle_client<S: 'static + AsyncRead + AsyncWrite + Unpin + Send>(
    addr: SocketAddr,
    stream: S,
    state: State,
    use_zlib: bool,
) -> Result<(), Error> {
    // We use a oneshot channel to tell the forwarding task whether the IDENTIFY
    // contained a compression request
    let (compress_tx, compress_rx) = oneshot::channel();
    let mut compress_tx = Some(compress_tx);

    // We need to know which shard this client is connected to in order to send messages to it
    let mut shard_sender = None;

    let ws_conn = ServerBuilder::new()
        .limits(Limits::unlimited())
        .serve(stream);

    let (sink, mut stream) = ws_conn.split();

    // Write all messages from a queue to the sink
    let (stream_writer, stream_receiver) = unbounded_channel::<Message>();

    // The sink runs in this task, not a spawned one. Reading the stream also flushes queued
    // frames, and the socket keeps a single write waker: polled from two tasks, a read could take
    // the waker from a blocked write, leaving the writer asleep with the client's queue full
    // (heartbeat ACKs included) until it timed out. One task means one waker.
    let sink_task = sink_from_queue(addr, use_zlib, compress_rx, stream_receiver, sink);
    tokio::pin!(sink_task);

    let mut shard_forward_task = None;

    loop {
        // The client is served while both halves work. A read error, or a sink that stopped
        // writing, ends the connection so the client sees it close and reconnects, rather than
        // waiting on a socket that will never answer again.
        let msg = tokio::select! {
            next = stream.next() => match next {
                Some(Ok(msg)) => msg,
                Some(Err(e)) => {
                    warn!("[{addr}] Reading from the client failed, disconnecting: {e}");
                    break;
                }
                None => break,
            },
            result = &mut sink_task => {
                match result {
                    Ok(()) => warn!("[{addr}] Client sink closed, disconnecting"),
                    Err(e) => warn!("[{addr}] Writing to the client failed, disconnecting: {e}"),
                }
                break;
            }
        };

        if !msg.is_text() && !msg.is_binary() {
            continue;
        }

        #[cfg(feature = "simd-json")]
        let mut payload = unsafe { msg.as_text().unwrap_unchecked().to_owned() };
        #[cfg(not(feature = "simd-json"))]
        let payload = unsafe { msg.as_text().unwrap_unchecked() };

        let Some(deserializer) = GatewayEvent::from_json(&payload) else {
            continue;
        };

        match deserializer.op() {
            1 => {
                trace!("[{addr}] Sending heartbeat ACK");
                let _res = stream_writer.send(Message::text(HEARTBEAT_ACK.to_string()));
            }
            2 => {
                debug!("[{addr}] Client is identifying");

                #[cfg(feature = "simd-json")]
                let maybe_identify = unsafe { simd_json::from_str(&mut payload) };
                #[cfg(not(feature = "simd-json"))]
                let maybe_identify = serde_json::from_str(&payload);

                let identify: Identify = match maybe_identify {
                    Ok(identify) => identify,
                    Err(e) => {
                        warn!("[{addr}] Invalid identify payload: {e:?}");
                        continue;
                    }
                };

                let [shard_id, shard_count] = identify.d.shard;

                if shard_count != state.shard_count {
                    warn!("[{addr}] Shard count from client identify mismatched, disconnecting",);
                    break;
                }

                if shard_id >= shard_count {
                    warn!("[{addr}] Shard ID from client is out of range, disconnecting",);
                    break;
                }

                // Discord tokens may be prefixed by 'Bot ' in IDENTIFY
                if CONFIG.validate_token
                    && identify.d.token.split_whitespace().last() != Some(&CONFIG.token)
                {
                    warn!("[{addr}] Token from client mismatched, disconnecting");
                    break;
                }

                trace!("[{addr}] Shard ID is {shard_id}");

                // Create a new session for this client
                let session = Session {
                    shard_id,
                    compress: identify.d.compress,
                };
                let session_id = state.create_session(session);

                // The client is connected to this shard, so prepare for sending commands to it
                let shard = state.shards[shard_id as usize].clone();
                shard_sender = Some(shard.sender.clone());

                if let Some(sender) = compress_tx.take() {
                    shard_forward_task = Some(tokio::spawn(forward_shard(
                        session_id,
                        shard,
                        stream_writer.clone(),
                        true,
                        0,
                    )));

                    let _res = sender.send(identify.d.compress);
                }
            }
            6 => {
                debug!("[{addr}] Client is resuming");

                #[cfg(feature = "simd-json")]
                let maybe_resume = unsafe { simd_json::from_str(&mut payload) };
                #[cfg(not(feature = "simd-json"))]
                let maybe_resume = serde_json::from_str(&payload);

                let resume: Resume = match maybe_resume {
                    Ok(resume) => resume,
                    Err(e) => {
                        warn!("[{addr}] Invalid resume payload: {e:?}");
                        continue;
                    }
                };

                // Discord tokens may be prefixed by 'Bot ' in RESUME
                if CONFIG.validate_token
                    && resume.d.token.split_whitespace().last() != Some(&CONFIG.token)
                {
                    warn!("[{addr}] Token from client mismatched, disconnecting");
                    break;
                }

                // Find the shard that has the matching session ID
                if let Some(session) = state.get_session(&resume.d.session_id) {
                    let session_id = resume.d.session_id;
                    debug!("[{addr}] Successfully resuming session {session_id}",);

                    let shard = state.shards[session.shard_id as usize].clone();

                    if let Some(sender) = compress_tx.take() {
                        shard_forward_task = Some(tokio::spawn(forward_shard(
                            session_id,
                            shard,
                            stream_writer.clone(),
                            false,
                            resume.d.seq,
                        )));

                        let _res = sender.send(session.compress);
                    } else {
                        let _res = stream_writer.send(Message::text(INVALID_SESSION.to_string()));
                    }
                } else {
                    let _res = stream_writer.send(Message::text(INVALID_SESSION.to_string()));
                }
            }
            _ => {
                if let Some(sender) = &shard_sender {
                    trace!("[{addr}] Sending {payload:?} to Discord directly");
                    // A String with simd-json, a JSON value without it.
                    #[allow(clippy::implicit_clone)]
                    let _res = sender.send(payload.to_string());
                } else {
                    warn!("[{addr}] Client attempted to send payload before IDENTIFY",);
                }
            }
        }
    }

    debug!("[{addr}] Client disconnected");

    if let Some(shard_forward_task) = shard_forward_task {
        shard_forward_task.abort();
    }

    Ok(())
}

fn handler(
    addr: SocketAddr,
    request: Request<Incoming>,
    state: State,
    metrics: &PrometheusHandle,
) -> Response<Full<Bytes>> {
    match (request.method(), request.uri().path()) {
        (&Method::GET, "/metrics") => Response::builder()
            .status(StatusCode::OK)
            .body(Full::from(metrics.render()))
            .unwrap(),
        (&Method::GET, "/shard-count") => {
            let mut buffer = itoa::Buffer::new();
            let shard_count_str = buffer.format(state.shard_count);

            Response::builder()
                .status(StatusCode::OK)
                .body(Full::from(shard_count_str.to_string()))
                .unwrap()
        }
        // Usually one would return a 404 here, but we will just provide the websocket
        // upgrade for backwards compatibility.
        _ => upgrade::server(addr, request, state),
    }
}

pub async fn run(port: u16, state: State, metrics_handle: PrometheusHandle) -> Result<(), Error> {
    let addr: SocketAddr = ([0, 0, 0, 0], port).into();

    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(e) => {
            error!("Failed to bind TCP listener: {e}");
            return Ok(());
        }
    };

    info!("Listening on {addr}");

    loop {
        let (conn, addr) = match listener.accept().await {
            Ok((stream, addr)) => (stream, addr),
            Err(e) => {
                error!("Failed to accept connection: {e}");
                return Ok(());
            }
        };

        trace!("[{addr:?}] New connection");

        let state = state.clone();
        let metrics_handle = metrics_handle.clone();

        tokio::spawn(async move {
            if let Err(e) = auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(
                    TokioIo::new(conn),
                    service_fn(move |incoming: Request<Incoming>| {
                        ready(Ok::<_, Infallible>(handler(
                            addr,
                            incoming,
                            state.clone(),
                            &metrics_handle,
                        )))
                    }),
                )
                .await
            {
                error!("Error handling connection: {e}");
            }
        });
    }
}
