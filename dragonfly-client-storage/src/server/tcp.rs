/*
 *     Copyright 2025 The Dragonfly Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use crate::io::RangeReader;
use crate::Storage;
use bytes::{Bytes, BytesMut};
use dragonfly_api::common::v2::TrafficType;
use dragonfly_client_config::dfdaemon::Config;
use dragonfly_client_core::{Error as ClientError, Result as ClientResult};
use dragonfly_client_metric::{
    collect_upload_piece_failure_metrics, collect_upload_piece_finished_metrics,
    collect_upload_piece_started_metrics, collect_upload_piece_traffic_metrics,
};
use dragonfly_client_util::{id_generator::IDGenerator, shutdown};
use leaky_bucket::RateLimiter;
use socket2::{Domain, Protocol, Socket, TcpKeepalive, Type};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{copy_buf, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, WriteHalf};
use tokio::net::{tcp::OwnedWriteHalf, TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::{server::TlsStream, TlsAcceptor};
use tracing::{debug, error, info, instrument, Span};
use vortex_protocol::{
    tlv::{
        download_persistent_cache_piece::DownloadPersistentCachePiece,
        download_persistent_piece::DownloadPersistentPiece,
        download_piece::DownloadPiece,
        error::{Code, Error},
        persistent_cache_piece_content::PersistentCachePieceContent,
        persistent_piece_content::PersistentPieceContent,
        piece_content::PieceContent,
        piece_metadata::PieceMetadata,
        Tag,
    },
    Header, Message, HEADER_SIZE,
};

/// A TCP-based server for dfdaemon upload service.
pub struct TCPServer {
    /// The configuration of the dfdaemon.
    #[allow(dead_code)]
    config: Arc<Config>,

    /// The address of the TCP server.
    addr: SocketAddr,

    /// The request handler.
    handler: TCPServerHandler,

    /// The acceptor of the TLS connections, none if mutual TLS is disabled.
    tls_acceptor: Option<TlsAcceptor>,

    /// Used to shutdown the TCP server.
    shutdown: shutdown::Shutdown,

    /// Used to notify the TCP server is shutdown.
    _shutdown_complete: mpsc::UnboundedSender<()>,
}

/// Implements the TCP server.
impl TCPServer {
    /// Creates a new TCPServer. The connections are served over TLS with the
    /// server configuration if it is some.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: Arc<Config>,
        addr: SocketAddr,
        id_generator: Arc<IDGenerator>,
        storage: Arc<Storage>,
        upload_bandwidth_limiter: Arc<RateLimiter>,
        tls: Option<Arc<rustls::ServerConfig>>,
        shutdown: shutdown::Shutdown,
        shutdown_complete_tx: mpsc::UnboundedSender<()>,
    ) -> Self {
        Self {
            config,
            addr,
            handler: TCPServerHandler {
                id_generator,
                storage,
                upload_bandwidth_limiter,
            },
            tls_acceptor: tls.map(TlsAcceptor::from),
            shutdown,
            _shutdown_complete: shutdown_complete_tx,
        }
    }

    /// Starts the storage tcp server.
    pub async fn run(&mut self) -> ClientResult<()> {
        let socket = Socket::new(
            Domain::for_address(self.addr),
            Type::STREAM,
            Some(Protocol::TCP),
        )?;
        socket.set_reuse_address(true)?;
        socket.set_tcp_nodelay(true)?;
        socket.set_nonblocking(true)?;
        socket.set_tcp_keepalive(
            &TcpKeepalive::new()
                .with_interval(super::DEFAULT_KEEPALIVE_INTERVAL)
                .with_time(super::DEFAULT_KEEPALIVE_TIME)
                .with_retries(super::DEFAULT_KEEPALIVE_RETRIES),
        )?;
        #[cfg(target_os = "linux")]
        {
            use dragonfly_client_util::net::set_tcp_fastopen;
            use std::os::unix::io::AsRawFd;
            use tracing::{info, warn};

            if self.config.storage.server.tcp_fastopen {
                if let Err(err) = set_tcp_fastopen(socket.as_raw_fd()) {
                    warn!("failed to enable tcp fastopen: {}", err);
                } else {
                    info!("enabled tcp fastopen");
                }
            }
        }

        socket.bind(&self.addr.into())?;
        socket.listen(1024)?;
        let std_listener: std::net::TcpListener = socket.into();
        let listener = TcpListener::from_std(std_listener).inspect_err(|err| {
            error!("failed to bind tcp server: {}", err);
        })?;
        info!("storage tcp server listening on {}", self.addr);

        loop {
            tokio::select! {
                tcp_accepted = listener.accept() => {
                    let (tcp, remote_address) = match tcp_accepted {
                        Ok(accepted) => accepted,
                        // Accept errors are transient (e.g. ECONNABORTED,
                        // EMFILE), so keep serving.
                        Err(err) => {
                            error!("failed to accept connection: {}", err);
                            continue;
                        }
                    };
                    debug!("accepted connection from {}", remote_address);

                    let handler = self.handler.clone();
                    let tls_acceptor = self.tls_acceptor.clone();
                    tokio::spawn(async move {
                        let result = match tls_acceptor {
                            Some(tls_acceptor) => {
                                handler
                                    .handle_tls(tls_acceptor, tcp, remote_address.to_string())
                                    .await
                            }
                            None => handler.handle(tcp, remote_address.to_string()).await,
                        };

                        if let Err(err) = result {
                           error!("failed to serve connection from {}: {}", remote_address, err);
                        }
                    });
                },
                _ = self.shutdown.recv() => {
                    info!("tcp server shutting down");
                    break;
                }
            }
        }

        Ok(())
    }
}

/// Handles TCP connections and requests.
#[derive(Clone)]
pub struct TCPServerHandler {
    /// The id generator.
    id_generator: Arc<IDGenerator>,

    /// The local storage.
    storage: Arc<Storage>,

    /// The rate limiter of the upload speed in bytes per second.
    upload_bandwidth_limiter: Arc<RateLimiter>,
}

/// Implements the request handler.
impl TCPServerHandler {
    /// Handles a TCP connection for the Dragonfly P2P protocol, serving the
    /// requests on it one after another until the client closes it or leaves
    /// it idle for too long.
    #[instrument(skip_all)]
    async fn handle(&self, stream: TcpStream, remote_address: String) -> ClientResult<()> {
        let (mut reader, mut writer) = stream.into_split();
        self.serve(&mut reader, &mut writer, &remote_address).await
    }

    /// Handles a TCP connection like `handle` after the TLS handshake, which
    /// requires a client certificate issued by the CA of the server
    /// configuration.
    #[instrument(skip_all)]
    async fn handle_tls(
        &self,
        tls_acceptor: TlsAcceptor,
        stream: TcpStream,
        remote_address: String,
    ) -> ClientResult<()> {
        let stream = tokio::time::timeout(
            super::DEFAULT_TLS_HANDSHAKE_TIMEOUT,
            tls_acceptor.accept(stream),
        )
        .await?
        .inspect_err(|err| {
            error!("tls handshake with {} failed: {}", remote_address, err);
        })?;

        let (mut reader, mut writer) = tokio::io::split(stream);
        self.serve(&mut reader, &mut writer, &remote_address).await
    }

    /// Serves the requests on the connection one after another until the
    /// client closes it or leaves it idle for too long.
    async fn serve<R, W>(
        &self,
        reader: &mut R,
        writer: &mut W,
        remote_address: &str,
    ) -> ClientResult<()>
    where
        R: AsyncRead + Unpin,
        W: PieceWriter,
    {
        loop {
            let header = match tokio::time::timeout(
                super::DEFAULT_MAX_IDLE_TIMEOUT,
                self.read_header(reader),
            )
            .await
            {
                Ok(Ok(header)) => header,
                Ok(Err(ClientError::IO(err)))
                    if err.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(())
                }
                Ok(Err(err)) => return Err(err),
                Err(_) => return Ok(()),
            };

            self.handle_request(header, reader, writer, remote_address)
                .await?;
        }
    }

    /// Handles a request on the connection. It reads the request by the
    /// header and dispatches to the appropriate handler. Supports both regular
    /// piece downloads and persistent cache piece downloads with proper
    /// request/response framing.
    #[instrument(skip_all, fields(host_id, remote_address, task_id, piece_id))]
    async fn handle_request<R, W>(
        &self,
        header: Header,
        reader: &mut R,
        writer: &mut W,
        remote_address: &str,
    ) -> ClientResult<()>
    where
        R: AsyncRead + Unpin,
        W: PieceWriter,
    {
        match header.tag() {
            Tag::DownloadPiece => {
                let download_piece: DownloadPiece = self
                    .read_download_piece(reader, header.length() as usize)
                    .await?;

                // Generate the host id.
                let host_id = self.id_generator.host_id();

                // Get the task id from the request.
                let task_id = download_piece.task_id.as_str();

                // Get the interested piece number from the request.
                let piece_number = download_piece.piece_number;

                // Generate the piece id.
                let piece_id = self.storage.piece_id(task_id, piece_number);

                Span::current().record("host_id", host_id);
                Span::current().record("remote_address", remote_address);
                Span::current().record("task_id", task_id);
                Span::current().record("piece_id", piece_id.as_str());

                // Collect upload piece started metrics.
                collect_upload_piece_started_metrics();
                debug!("start upload piece content");

                match self.handle_piece(piece_id.as_str(), task_id).await {
                    Ok((piece_content, content_reader)) => {
                        let mut response =
                            BytesMut::with_capacity(HEADER_SIZE + piece_content.encoded_len());
                        piece_content.encode_packet(&mut response);
                        let piece_length = piece_content.metadata.length;

                        self.write_response(response.freeze(), writer)
                            .await
                            .inspect_err(|err| {
                                error!("failed to send piece content response: {}", err);

                                // Collect upload piece failure metrics.
                                collect_upload_piece_failure_metrics();
                            })?;

                        self.write_stream(content_reader, writer)
                            .await
                            .inspect_err(|err| {
                                error!("failed to send piece content stream: {}", err);

                                // Collect upload piece failure metrics.
                                collect_upload_piece_failure_metrics();
                            })?;

                        // Collect upload piece finished metrics.
                        collect_upload_piece_finished_metrics();

                        // Collect upload piece traffic metrics.
                        collect_upload_piece_traffic_metrics(piece_length)
                    }
                    Err(err) => {
                        // Collect upload piece failure metrics.
                        collect_upload_piece_failure_metrics();

                        let mut response = BytesMut::with_capacity(HEADER_SIZE + err.encoded_len());
                        err.encode_packet(&mut response);
                        self.write_response(response.freeze(), writer).await?;
                    }
                }

                Ok(())
            }
            Tag::DownloadPersistentPiece => {
                let download_persistent_piece: DownloadPersistentPiece = self
                    .read_download_piece(reader, header.length() as usize)
                    .await?;

                // Generate the host id.
                let host_id = self.id_generator.host_id();

                // Get the task id from the request.
                let task_id = download_persistent_piece.task_id.as_str();

                // Get the interested piece number from the request.
                let piece_number = download_persistent_piece.piece_number;

                // Generate the piece id.
                let piece_id = self.storage.piece_id(task_id, piece_number);

                Span::current().record("host_id", host_id);
                Span::current().record("remote_address", remote_address);
                Span::current().record("task_id", task_id);
                Span::current().record("piece_id", piece_id.as_str());

                // Collect upload piece started metrics.
                collect_upload_piece_started_metrics();
                debug!("start upload persistent piece content");

                match self
                    .handle_persistent_piece(piece_id.as_str(), task_id)
                    .await
                {
                    Ok((persistent_piece_content, content_reader)) => {
                        let mut response = BytesMut::with_capacity(
                            HEADER_SIZE + persistent_piece_content.encoded_len(),
                        );
                        persistent_piece_content.encode_packet(&mut response);
                        let persistent_piece_length = persistent_piece_content.metadata.length;

                        self.write_response(response.freeze(), writer)
                            .await
                            .inspect_err(|err| {
                                error!("failed to send persistent piece content response: {}", err);

                                // Collect upload piece failure metrics.
                                collect_upload_piece_failure_metrics();
                            })?;

                        self.write_stream(content_reader, writer)
                            .await
                            .inspect_err(|err| {
                                error!("failed to send persistent piece content stream: {}", err);

                                // Collect upload piece failure metrics.
                                collect_upload_piece_failure_metrics();
                            })?;

                        // Collect upload piece finished metrics.
                        collect_upload_piece_finished_metrics();

                        // Collect upload piece traffic metrics.
                        collect_upload_piece_traffic_metrics(persistent_piece_length)
                    }
                    Err(err) => {
                        // Collect upload piece failure metrics.
                        collect_upload_piece_failure_metrics();

                        let mut response = BytesMut::with_capacity(HEADER_SIZE + err.encoded_len());
                        err.encode_packet(&mut response);
                        self.write_response(response.freeze(), writer).await?;
                    }
                }

                Ok(())
            }
            Tag::DownloadPersistentCachePiece => {
                let download_persistent_cache_piece: DownloadPersistentCachePiece = self
                    .read_download_piece(reader, header.length() as usize)
                    .await?;

                // Generate the host id.
                let host_id = self.id_generator.host_id();

                // Get the task id from the request.
                let task_id = download_persistent_cache_piece.task_id.as_str();

                // Get the interested piece number from the request.
                let piece_number = download_persistent_cache_piece.piece_number;

                // Generate the piece id.
                let piece_id = self.storage.piece_id(task_id, piece_number);

                Span::current().record("host_id", host_id);
                Span::current().record("remote_address", remote_address);
                Span::current().record("task_id", task_id);
                Span::current().record("piece_id", piece_id.as_str());

                // Collect upload piece started metrics.
                collect_upload_piece_started_metrics();
                debug!("start upload persistent cache piece content");

                match self
                    .handle_persistent_cache_piece(piece_id.as_str(), task_id)
                    .await
                {
                    Ok((persistent_cache_piece_content, content_reader)) => {
                        let mut response = BytesMut::with_capacity(
                            HEADER_SIZE + persistent_cache_piece_content.encoded_len(),
                        );
                        persistent_cache_piece_content.encode_packet(&mut response);
                        let persistent_cache_piece_length =
                            persistent_cache_piece_content.metadata.length;

                        self.write_response(response.freeze(), writer)
                            .await
                            .inspect_err(|err| {
                                error!(
                                    "failed to send persistent cache piece content response: {}",
                                    err
                                );

                                // Collect upload piece failure metrics.
                                collect_upload_piece_failure_metrics();
                            })?;

                        self.write_stream(content_reader, writer)
                            .await
                            .inspect_err(|err| {
                                error!(
                                    "failed to send persistent cache piece content stream: {}",
                                    err
                                );

                                // Collect upload piece failure metrics.
                                collect_upload_piece_failure_metrics();
                            })?;

                        // Collect upload piece finished metrics.
                        collect_upload_piece_finished_metrics();

                        // Collect upload piece traffic metrics.
                        collect_upload_piece_traffic_metrics(persistent_cache_piece_length)
                    }
                    Err(err) => {
                        // Collect upload piece failure metrics.
                        collect_upload_piece_failure_metrics();

                        let mut response = BytesMut::with_capacity(HEADER_SIZE + err.encoded_len());
                        err.encode_packet(&mut response);
                        self.write_response(response.freeze(), writer).await?;
                    }
                }

                Ok(())
            }
            _ => Err(ClientError::Unsupported(format!(
                "unsupported tag: {:?}",
                header.tag()
            ))),
        }
    }

    /// Handles download piece request and retrieves piece content.
    ///
    /// This function fetches piece metadata from local storage, applies
    /// upload rate limiting, and prepares both the piece metadata and
    /// content stream for transmission. It's the core handler for regular
    /// piece download requests in the P2P network.
    #[instrument(skip_all)]
    async fn handle_piece(
        &self,
        piece_id: &str,
        task_id: &str,
    ) -> Result<(PieceContent, RangeReader), Error> {
        // Get the piece metadata from the local storage.
        let piece = match self.storage.get_piece(piece_id) {
            Ok(Some(piece)) => piece,
            Ok(None) => {
                error!("piece {} not found in local storage", piece_id);
                return Err(Error::new(
                    Code::NotFound,
                    format!("piece {piece_id} not found"),
                ));
            }
            Err(err) => {
                error!("get piece {} from local storage error: {:?}", piece_id, err);
                return Err(Error::new(
                    Code::Internal,
                    format!("failed to get piece: {err}"),
                ));
            }
        };

        // Acquire the upload bandwidth limiter.
        self.upload_bandwidth_limiter
            .acquire(piece.length as usize)
            .await;

        // Upload the piece content with the piece metadata.
        let (piece, reader) = self
            .storage
            .upload_piece(piece_id, task_id, None)
            .await
            .map_err(|err| {
                error!("failed to get piece content: {}", err);
                Error::new(
                    Code::Internal,
                    format!("failed to get piece {piece_id} content: {err}"),
                )
            })?;

        Ok((
            PieceContent {
                metadata: PieceMetadata {
                    number: piece.number,
                    offset: piece.offset,
                    length: piece.length,
                    digest: piece.digest.clone(),
                    parent_id: piece.parent_id.clone().unwrap_or_default(),
                    traffic_type: TrafficType::RemotePeer as u8,
                    cost: piece.cost().unwrap_or_default(),
                    created_at: piece.created_at,
                },
            },
            reader,
        ))
    }

    /// Handles download persistent piece request and retrieves content.
    ///
    /// Similar to handle_piece but specifically for persistent pieces
    /// which have different storage semantics and metadata structure. This
    /// enables efficient serving of frequently accessed content from the
    /// persistent layer.
    #[instrument(skip_all)]
    async fn handle_persistent_piece(
        &self,
        piece_id: &str,
        task_id: &str,
    ) -> Result<(PersistentPieceContent, RangeReader), Error> {
        // Get the piece metadata from the local storage.
        let piece = match self.storage.get_persistent_piece(piece_id) {
            Ok(Some(piece)) => piece,
            Ok(None) => {
                error!("piece {} not found in local storage", piece_id);
                return Err(Error::new(
                    Code::NotFound,
                    format!("piece {piece_id} not found"),
                ));
            }
            Err(err) => {
                error!("get piece {} from local storage error: {:?}", piece_id, err);
                return Err(Error::new(
                    Code::Internal,
                    format!("failed to get piece: {err}"),
                ));
            }
        };

        // Acquire the upload bandwidth limiter.
        self.upload_bandwidth_limiter
            .acquire(piece.length as usize)
            .await;

        // Upload the piece content with the piece metadata.
        let (piece, reader) = self
            .storage
            .upload_persistent_piece(piece_id, task_id, None)
            .await
            .map_err(|err| {
                error!("failed to get piece content: {}", err);
                Error::new(
                    Code::Internal,
                    format!("failed to get piece {piece_id} content: {err}"),
                )
            })?;

        Ok((
            PersistentPieceContent {
                metadata: PieceMetadata {
                    number: piece.number,
                    offset: piece.offset,
                    length: piece.length,
                    digest: piece.digest.clone(),
                    parent_id: piece.parent_id.clone().unwrap_or_default(),
                    traffic_type: TrafficType::RemotePeer as u8,
                    cost: piece.cost().unwrap_or_default(),
                    created_at: piece.created_at,
                },
            },
            reader,
        ))
    }

    /// Handles download persistent cache piece request and retrieves content.
    ///
    /// Similar to handle_piece but specifically for persistent cache pieces
    /// which have different storage semantics and metadata structure. This
    /// enables efficient serving of frequently accessed content from the
    /// persistent cache layer.
    #[instrument(skip_all)]
    async fn handle_persistent_cache_piece(
        &self,
        piece_id: &str,
        task_id: &str,
    ) -> Result<(PersistentCachePieceContent, RangeReader), Error> {
        // Get the piece metadata from the local storage.
        let piece = match self.storage.get_persistent_cache_piece(piece_id) {
            Ok(Some(piece)) => piece,
            Ok(None) => {
                error!("piece {} not found in local storage", piece_id);
                return Err(Error::new(
                    Code::NotFound,
                    format!("piece {piece_id} not found"),
                ));
            }
            Err(err) => {
                error!("get piece {} from local storage error: {:?}", piece_id, err);
                return Err(Error::new(
                    Code::Internal,
                    format!("failed to get piece: {err}"),
                ));
            }
        };

        // Acquire the upload bandwidth limiter.
        self.upload_bandwidth_limiter
            .acquire(piece.length as usize)
            .await;

        // Upload the piece content with the piece metadata.
        let (piece, reader) = self
            .storage
            .upload_persistent_cache_piece(piece_id, task_id, None)
            .await
            .map_err(|err| {
                error!("failed to get piece content: {}", err);
                Error::new(
                    Code::Internal,
                    format!("failed to get piece {piece_id} content: {err}"),
                )
            })?;

        Ok((
            PersistentCachePieceContent {
                metadata: PieceMetadata {
                    number: piece.number,
                    offset: piece.offset,
                    length: piece.length,
                    digest: piece.digest.clone(),
                    parent_id: piece.parent_id.clone().unwrap_or_default(),
                    traffic_type: TrafficType::RemotePeer as u8,
                    cost: piece.cost().unwrap_or_default(),
                    created_at: piece.created_at,
                },
            },
            reader,
        ))
    }

    /// Reads and parses a vortex protocol header from the TCP stream.
    ///
    /// The header contains metadata about the following message, including
    /// the message type (tag) and payload length. This is critical for
    /// proper protocol message framing.
    async fn read_header<R: AsyncRead + Unpin>(&self, reader: &mut R) -> ClientResult<Header> {
        let mut header_bytes = [0u8; HEADER_SIZE];
        reader.read_exact(&mut header_bytes).await?;
        Header::decode(&header_bytes).map_err(Into::into)
    }

    /// Reads and parses a download piece message from the TCP stream.
    ///
    /// This function reads a fixed-length payload based on the header length
    /// and attempts to parse it into the specified type T. The type T must
    /// implement Message for decoding from the raw bytes.
    pub async fn read_download_piece<T, R>(
        &self,
        reader: &mut R,
        header_length: usize,
    ) -> ClientResult<T>
    where
        T: Message,
        R: AsyncRead + Unpin,
    {
        let mut download_piece_bytes = BytesMut::with_capacity(header_length);
        download_piece_bytes.resize(header_length, 0);

        reader
            .read_exact(&mut download_piece_bytes)
            .await
            .inspect_err(|err| {
                error!("failed to receive download piece: {}", err);
            })?;

        T::decode(&download_piece_bytes).map_err(Into::into)
    }

    /// Writes a complete response message to the TCP stream.
    ///
    /// This function sends the provided bytes as a response and ensures
    /// all data is flushed to the underlying transport. This is typically
    /// used for sending headers and small payloads in a single operation.
    #[instrument(skip_all)]
    async fn write_response<W: AsyncWrite + Unpin>(
        &self,
        request: Bytes,
        writer: &mut W,
    ) -> ClientResult<()> {
        writer.write_all(&request).await.inspect_err(|err| {
            error!("failed to send request: {}", err);
        })?;

        writer.flush().await.inspect_err(|err| {
            error!("failed to flush request: {}", err);
        })?;

        Ok(())
    }

    /// Streams the remaining range of the piece file to the TCP writer, with
    /// sendfile on a plain connection where it is available.
    #[instrument(skip_all)]
    async fn write_stream<W: PieceWriter>(
        &self,
        reader: RangeReader,
        writer: &mut W,
    ) -> ClientResult<()> {
        debug!("start to write stream to tcp writer");
        let remaining = reader.remaining();
        let sent = writer.send_range(reader).await.inspect_err(|err| {
            error!("send range failed: {}", err);
        })?;

        if sent != remaining {
            return Err(ClientError::Unknown(format!(
                "expected length {remaining} but sent {sent}"
            )));
        }

        writer.flush().await.inspect_err(|err| {
            error!("flush failed: {}", err);
        })?;
        debug!("finished writing stream to tcp writer");

        Ok(())
    }
}

/// The write half of a connection of the TCP server, which sends the content
/// of the pieces.
trait PieceWriter: AsyncWrite + Unpin + Send {
    /// Sends the remaining range of the reader and returns the sent length.
    fn send_range(
        &mut self,
        reader: RangeReader,
    ) -> impl Future<Output = std::io::Result<u64>> + Send;
}

/// Implements the PieceWriter for the plain connection.
impl PieceWriter for OwnedWriteHalf {
    /// Sends the range directly to the socket with sendfile, so the piece
    /// bytes move from the page cache to the socket inside the kernel without
    /// passing through user space.
    #[cfg(target_os = "linux")]
    async fn send_range(&mut self, reader: RangeReader) -> std::io::Result<u64> {
        let (fd, offset, remaining) = reader.into_parts();
        sendfile_range(self.as_ref(), &fd, offset, remaining).await
    }

    /// Copies the range with copy_buf, which writes the internal buffer of
    /// the reader directly without an intermediate copy buffer.
    #[cfg(not(target_os = "linux"))]
    async fn send_range(&mut self, mut reader: RangeReader) -> std::io::Result<u64> {
        copy_buf(&mut reader, self).await
    }
}

/// Implements the PieceWriter for the TLS connection.
impl PieceWriter for WriteHalf<TlsStream<TcpStream>> {
    /// Copies the range with copy_buf, the content is encrypted in user space
    /// so sendfile is not possible.
    async fn send_range(&mut self, mut reader: RangeReader) -> std::io::Result<u64> {
        copy_buf(&mut reader, self).await
    }
}

/// Sends `remaining` bytes of the file starting at `offset` to the TCP stream
/// with sendfile and returns the sent length. The socket is nonblocking, so
/// each sendfile call is driven by the write readiness of the stream and
/// retried when the socket buffer is full. The file offset is passed
/// explicitly to every call, so the file cursor of the shared descriptor never
/// moves. Stops at the end of the file even if the range is longer, matching
/// the RangeReader semantics.
#[cfg(target_os = "linux")]
async fn sendfile_range(
    stream: &TcpStream,
    fd: &std::fs::File,
    mut offset: u64,
    mut remaining: u64,
) -> std::io::Result<u64> {
    let mut sent = 0;

    // The maximum number of bytes of a single sendfile call, limited by the
    // kernel to 0x7ffff000 on Linux.
    const MAX_SENDFILE_COUNT: u64 = 0x7fff_f000;

    while remaining > 0 {
        stream.writable().await?;
        match stream.try_io(tokio::io::Interest::WRITABLE, || {
            let mut off = offset;
            let count = remaining.min(MAX_SENDFILE_COUNT) as usize;

            // Hand off the worker, since sendfile waits on disk for the pages not in the page cache.
            tokio::task::block_in_place(|| rustix::fs::sendfile(stream, fd, Some(&mut off), count))
                .map(|n| n as u64)
                .map_err(std::io::Error::from)
        }) {
            Ok(0) => break,
            Ok(n) => {
                offset += n;
                remaining -= n;
                sent += n;
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }

    Ok(sent)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::client::tcp::TCPClient;
    use bytesize::ByteSize;
    use dragonfly_client_util::{buffer_pool::BufferPool, ratelimiter::new_bandwidth_limiter};
    use futures::StreamExt;
    use std::io::Seek;
    use std::path::Path;
    use std::time::Duration;

    const DATA_LENGTH: u64 = 8 * 1024 * 1024;
    const TASK_ID: &str = "d3add1f66b0d0b8083f14479d6e181ec9e2b34cf07d4a1a2ee2fcf51d3a3f14a";
    const CONTENT: &[u8] = b"piece content";
    const CONTENT_DIGEST: &str = "crc32:2533597436";

    async fn handler(dir: &Path) -> TCPServerHandler {
        let config = Arc::new(Config::default());
        TCPServerHandler {
            id_generator: Arc::new(IDGenerator::new(
                "127.0.0.1".to_string(),
                "localhost".to_string(),
                false,
            )),
            storage: Arc::new(Storage::new(config, dir, dir.to_path_buf()).await.unwrap()),
            upload_bandwidth_limiter: Arc::new(new_bandwidth_limiter(ByteSize::gb(1))),
        }
    }

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sender = TcpStream::connect(addr).await.unwrap();
        let (receiver, _) = listener.accept().await.unwrap();
        socket2::SockRef::from(&sender)
            .set_send_buffer_size(16 * 1024)
            .unwrap();
        (sender, receiver)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sendfile_range_sends_the_range_until_eof() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..DATA_LENGTH).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&path, &data).await.unwrap();

        let test_cases: Vec<(u64, u64, &[u8])> = vec![
            (0, DATA_LENGTH, &data[..]),
            (1_000, 50_000, &data[1_000..51_000]),
            (0, DATA_LENGTH + 4096, &data[..]),
            (0, 0, &[]),
            (DATA_LENGTH, 5, &[]),
        ];

        for (offset, remaining, expected) in test_cases {
            let fd = std::fs::File::open(&path).unwrap();
            let (sender, mut receiver) = tcp_pair().await;
            let sender_handle = tokio::spawn(async move {
                let sent = sendfile_range(&sender, &fd, offset, remaining)
                    .await
                    .unwrap();
                (fd, sent)
            });

            let mut received = Vec::new();
            receiver.read_to_end(&mut received).await.unwrap();
            assert_eq!(received, expected);

            let (fd, sent) = sender_handle.await.unwrap();
            assert_eq!(sent, expected.len() as u64);
            assert_eq!((&fd).stream_position().unwrap(), 0);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sendfile_range_fails_when_the_peer_closed() {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..DATA_LENGTH).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&path, &data).await.unwrap();
        let fd = std::fs::File::open(&path).unwrap();

        let (sender, receiver) = tcp_pair().await;
        drop(receiver);

        let result = sendfile_range(&sender, &fd, 0, DATA_LENGTH).await;
        assert!(result.is_err());
    }

    /// Stores the piece 0 of the task with the content in the storage of the
    /// handler.
    async fn store_piece(handler: &TCPServerHandler) {
        handler
            .storage
            .download_task_started(TASK_ID, CONTENT.len() as u64, CONTENT.len() as u64, None)
            .await
            .unwrap();
        let piece_id = handler.storage.piece_id(TASK_ID, 0);
        handler
            .storage
            .download_piece_started(&piece_id, 0, 0, CONTENT.len() as u64)
            .await
            .unwrap();
        let mut stream = futures::stream::iter([Ok(Bytes::from_static(CONTENT))]);
        handler
            .storage
            .download_piece_from_source_finished(
                &piece_id,
                TASK_ID,
                0,
                CONTENT.len() as u64,
                false,
                &mut stream,
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn handle_tls_serves_only_the_clients_with_a_certificate_issued_by_the_ca() {
        let temp_dir = tempfile::tempdir().unwrap();
        let handler = handler(temp_dir.path()).await;
        store_piece(&handler).await;

        let tls_dir = tempfile::tempdir().unwrap();
        let cluster = crate::tls::tests::cluster(tls_dir.path());
        let tls_acceptor =
            TlsAcceptor::from(crate::tls::server_config(&cluster.member).unwrap().unwrap());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, remote_address) = listener.accept().await.unwrap();
                let handler = handler.clone();
                let tls_acceptor = tls_acceptor.clone();
                tokio::spawn(async move {
                    let _ = handler
                        .handle_tls(tls_acceptor, stream, remote_address.to_string())
                        .await;
                });
            }
        });

        let test_cases = vec![
            (Some(&cluster.member), true),
            // A plain client.
            (None, false),
            // A client certificate issued by another CA.
            (Some(&cluster.outsider), false),
            // A server certificate issued by a CA the client does not trust.
            (Some(&cluster.distrusting), false),
        ];

        for (client_config, expected_ok) in test_cases {
            let mut config = Config::default();
            config.download.piece_timeout = Duration::from_secs(5);
            let tls =
                client_config.map(|config| crate::tls::client_config(config).unwrap().unwrap());
            let client = TCPClient::new(Arc::new(config), addr.to_string(), tls);

            // The connection is reused by the second download.
            for _ in 0..2 {
                let result = client.download_piece(0, TASK_ID).await;
                let Ok((mut content, offset, digest)) = result else {
                    assert!(!expected_ok);
                    break;
                };

                let mut received = Vec::new();
                while let Some(chunk) = content.next().await {
                    match chunk {
                        Ok(chunk) => received.extend_from_slice(&chunk),
                        Err(_) => break,
                    }
                }

                assert!(expected_ok);
                assert_eq!(offset, 0);
                assert_eq!(digest, CONTENT_DIGEST);
                assert_eq!(received, CONTENT);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn handle_serves_the_requests_on_the_connection_until_the_client_closes_it() {
        let temp_dir = tempfile::tempdir().unwrap();
        let handler = handler(temp_dir.path()).await;
        store_piece(&handler).await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, remote_address) = listener.accept().await.unwrap();
            handler.handle(stream, remote_address.to_string()).await
        });

        let client = TCPClient::new(Arc::new(Config::default()), addr.to_string(), None);
        for _ in 0..2 {
            let (mut content, offset, digest) = client.download_piece(0, TASK_ID).await.unwrap();
            let mut received = Vec::new();
            while let Some(chunk) = content.next().await {
                received.extend_from_slice(&chunk.unwrap());
            }

            assert_eq!(offset, 0);
            assert_eq!(digest, CONTENT_DIGEST);
            assert_eq!(received, CONTENT);
        }
        assert!(!server.is_finished());

        drop(client);
        assert!(server.await.unwrap().is_ok());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn run_binds_while_a_closed_connection_of_the_previous_server_lingers() {
        let temp_dir = tempfile::tempdir().unwrap();
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();

        for _ in 0..2 {
            let handler = handler(temp_dir.path()).await;
            let shutdown = shutdown::Shutdown::new();
            let (shutdown_complete_tx, _shutdown_complete_rx) = mpsc::unbounded_channel();
            let mut server = TCPServer::new(
                Arc::new(Config::default()),
                addr,
                handler.id_generator,
                handler.storage,
                handler.upload_bandwidth_limiter,
                shutdown.clone(),
                shutdown_complete_tx,
            );
            let server = tokio::spawn(async move { server.run().await });

            let mut stream = loop {
                match TcpStream::connect(addr).await {
                    Ok(stream) => break stream,
                    Err(_) if !server.is_finished() => {
                        tokio::time::sleep(Duration::from_millis(10)).await
                    }
                    Err(_) => panic!("{:?}", server.await.unwrap()),
                }
            };
            stream.write_all(&[0xFF; HEADER_SIZE]).await.unwrap();
            stream.read_to_end(&mut Vec::new()).await.unwrap();
            drop(stream);

            shutdown.trigger();
            assert!(server.await.unwrap().is_ok());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn write_stream_fails_on_a_short_send() {
        let temp_dir = tempfile::tempdir().unwrap();
        let handler = handler(temp_dir.path()).await;
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, CONTENT).await.unwrap();
        let fd = Arc::new(std::fs::File::open(&path).unwrap());

        let test_cases = vec![
            (CONTENT.len() as u64, true),
            (CONTENT.len() as u64 + 1, false),
        ];

        for (length, expected_ok) in test_cases {
            let (sender, _receiver) = tcp_pair().await;
            let (_, mut writer) = sender.into_split();
            let reader = RangeReader::new(fd.clone(), 0, length, 4096, BufferPool::new(1024));
            assert_eq!(
                handler.write_stream(reader, &mut writer).await.is_ok(),
                expected_ok
            );
        }
    }
}
