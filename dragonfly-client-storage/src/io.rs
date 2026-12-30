/*
 *     Copyright 2024 The Dragonfly Authors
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

use crate::piece_notifier::PieceWrite;
use bytes::{Bytes, BytesMut};
use dragonfly_client_core::{Error, Result};
use dragonfly_client_util::buffer_pool::BufferPool;
use dragonfly_client_util::fs::fd::WriteFD;
use futures::{Stream, TryStreamExt};
use std::cmp::{max, min};
use std::fs::File;
use std::future::Future;
use std::io;
use std::os::unix::fs::FileExt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt, ReadBuf};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// The response of writing a range.
pub struct WriteRangeResponse {
    /// The length of the written range.
    pub length: u64,

    /// The CRC32 hash of the written range.
    pub hash: String,
}

/// The state of the in-flight read of the RangeReader.
enum RangeReaderState {
    /// No read is in flight, the buffer may hold unread data.
    Idle,

    /// A positional read is running on the blocking thread pool, owning the
    /// buffer until it completes.
    Reading(JoinHandle<io::Result<(BytesMut, usize)>>),
}

/// RangeReader reads a fixed range of a file with positional reads on a shared
/// file descriptor. It never seeks the descriptor and fills a single reusable
/// buffer sized to the range, instead of allocating a full read buffer and
/// seeking for every piece.
pub struct RangeReader {
    /// The shared file descriptor to read from.
    fd: Arc<File>,

    /// The offset of the next positional read.
    offset: u64,

    /// The remaining length of the range.
    remaining: u64,

    /// The capacity of the read buffer.
    capacity: usize,

    /// The reusable read buffer, allocated on the first buffered read and
    /// returned to the buffer pool on drop.
    buffer: BytesMut,

    /// The consumed position of the buffer.
    pos: usize,

    /// The filled length of the buffer.
    filled: usize,

    /// The state of the in-flight read.
    state: RangeReaderState,

    /// The buffer pool the read buffers are checked out from.
    buffer_pool: BufferPool,
}

/// Implements the range reader.
impl RangeReader {
    /// Creates a new RangeReader reading `length` bytes starting at `offset`.
    pub fn new(
        fd: Arc<File>,
        offset: u64,
        length: u64,
        buffer_size: usize,
        buffer_pool: BufferPool,
    ) -> Self {
        let capacity = min(max(buffer_size, 1) as u64, length) as usize;
        Self {
            fd,
            offset,
            remaining: length,
            capacity,
            buffer: BytesMut::new(),
            pos: 0,
            filled: 0,
            state: RangeReaderState::Idle,
            buffer_pool,
        }
    }

    /// Consumes the reader and returns the shared file descriptor, the offset
    /// of the next unconsumed byte, and the number of bytes left in the range,
    /// so zero-copy senders like sendfile can transmit the rest of the range
    /// directly from the file descriptor.
    pub fn into_parts(self) -> (Arc<File>, u64, u64) {
        let buffered = (self.filled - self.pos) as u64;
        (
            self.fd.clone(),
            self.offset - buffered,
            self.remaining + buffered,
        )
    }

    /// Returns the number of bytes left in the range.
    pub fn remaining(&self) -> u64 {
        self.remaining + (self.filled - self.pos) as u64
    }

    /// Reads the next chunk of the range with a positional read on the
    /// blocking thread pool, directly into the owned buffer it returns, so
    /// callers that send the chunk downstream get the bytes without copying
    /// them out of a reusable buffer.
    pub async fn read_chunk(&mut self) -> Result<Bytes> {
        // Drain the data buffered by the buffered read interface first.
        if self.pos < self.filled {
            let chunk = Bytes::copy_from_slice(&self.buffer[self.pos..self.filled]);
            self.pos = self.filled;
            return Ok(chunk);
        }

        if self.remaining == 0 {
            return Ok(Bytes::new());
        }

        let len = min(self.capacity as u64, self.remaining) as usize;
        let mut buffer = self.buffer_pool.checkout_for_read(len);
        let fd = self.fd.clone();
        let offset = self.offset;
        let (mut buffer, n) = tokio::task::spawn_blocking(move || {
            let n = fd.read_at(&mut buffer, offset)?;
            Ok::<_, io::Error>((buffer, n))
        })
        .await
        .map_err(io::Error::other)??;

        self.offset += n as u64;
        self.remaining = if n == 0 { 0 } else { self.remaining - n as u64 };

        buffer.truncate(n);
        Ok(self.buffer_pool.freeze(buffer))
    }
}

/// Implements the drop of the range reader.
impl Drop for RangeReader {
    /// Returns the read buffer to the buffer pool. The buffer is empty
    /// when no buffered read happened or a read is still in flight, and is
    /// skipped in that case.
    fn drop(&mut self) {
        let buffer = std::mem::take(&mut self.buffer);
        if buffer.capacity() > 0 {
            self.buffer_pool.give_back(buffer);
        }
    }
}

/// Implements the buffered read for the RangeReader.
impl AsyncBufRead for RangeReader {
    /// Polls the buffer to fill it with more data, returning a slice of the filled
    /// buffer. The buffer is filled with a positional read on the blocking thread pool, and the
    /// buffer is reused for subsequent reads.
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        loop {
            match &mut this.state {
                RangeReaderState::Idle => {
                    if this.pos < this.filled || this.remaining == 0 {
                        break;
                    }

                    let len = min(this.capacity as u64, this.remaining) as usize;
                    let mut buffer = std::mem::take(&mut this.buffer);
                    if buffer.capacity() == 0 {
                        buffer = this.buffer_pool.checkout_for_read(len);
                    } else {
                        buffer.truncate(len);
                    }

                    let fd = this.fd.clone();
                    let offset = this.offset;
                    this.state =
                        RangeReaderState::Reading(tokio::task::spawn_blocking(move || {
                            let n = fd.read_at(&mut buffer, offset)?;
                            Ok((buffer, n))
                        }));
                }
                RangeReaderState::Reading(handle) => {
                    let result = ready!(Pin::new(handle).poll(cx));
                    this.state = RangeReaderState::Idle;
                    let (buffer, n) = result.map_err(io::Error::other)??;
                    this.buffer = buffer;
                    this.pos = 0;
                    this.filled = n;
                    this.offset += n as u64;

                    // Stop at the end of the file even if the range is longer.
                    this.remaining = if n == 0 { 0 } else { this.remaining - n as u64 };
                }
            }
        }

        Poll::Ready(Ok(&this.buffer[this.pos..this.filled]))
    }

    /// Consumes `amt` bytes from the buffer, advancing the position.
    fn consume(self: Pin<&mut Self>, amt: usize) {
        let this = self.get_mut();
        this.pos = min(this.pos + amt, this.filled);
    }
}

/// Implements the read for the RangeReader.
impl AsyncRead for RangeReader {
    /// Polls the read to fill the provided buffer with data from the range. It uses
    /// the buffered read to fill the buffer, and consumes the filled bytes.
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let inner = ready!(self.as_mut().poll_fill_buf(cx))?;
        let amt = min(inner.len(), buffer.remaining());
        buffer.put_slice(&inner[..amt]);
        self.consume(amt);
        Poll::Ready(Ok(()))
    }
}

/// Writes exactly `expected_length` bytes from the reader to the file with
/// positional writes starting at `offset`, and calculates the CRC32 hash of
/// the written content. The reader fills one buffer on the runtime and hashes
/// it while the data is still hot in the cache of the filling core, then
/// queues it on the file descriptor for the positional write, swapping the
/// recycled buffer of the completed write back for the next fill instead of
/// copying, so the read and the hash overlap the write.
pub async fn write_range<R: AsyncRead + Unpin + ?Sized>(
    fd: &WriteFD,
    mut offset: u64,
    expected_length: u64,
    buffer_size: usize,
    reader: &mut R,
    buffer_pool: &BufferPool,
) -> Result<WriteRangeResponse> {
    let buffer_size = max(buffer_size, 1);
    let mut reader = reader.take(expected_length);

    // The buffer being filled from the reader, swapped with the recycled
    // buffer of the completed write. Both staging buffers are checked out
    // from the buffer pool and returned to it at the end.
    let mut buffer = buffer_pool.checkout(buffer_size);

    // The in-flight write queued on the file descriptor, owning the other
    // buffer until it completes.
    let mut in_flight: Option<oneshot::Receiver<io::Result<BytesMut>>> = None;

    let mut hasher = crc32fast::Hasher::new();
    let mut length: u64 = 0;
    loop {
        // Fill the buffer until it is full or the reader reaches EOF.
        while buffer.len() < buffer_size {
            if reader.read_buf(&mut buffer).await? == 0 {
                break;
            }
        }

        if buffer.is_empty() {
            break;
        }

        // Hash the buffer while its data is still hot in the cache of the
        // core that filled it.
        hasher.update(&buffer);

        // Wait for the previous write to take back its buffer.
        let recycled = match in_flight.take() {
            Some(rx) => rx.await.map_err(io::Error::other)??,
            None => buffer_pool.checkout(buffer_size),
        };

        let filled = std::mem::replace(&mut buffer, recycled);
        length += filled.len() as u64;

        let filled_offset = offset;
        offset += filled.len() as u64;
        in_flight = Some(fd.spawn_blocking(move |fd| {
            fd.write_all_at(&filled, filled_offset)?;

            let mut recycled = filled;
            recycled.clear();
            Ok(recycled)
        })?);
    }

    // Wait for the last write to complete and return the staging buffers to
    // the pool.
    if let Some(rx) = in_flight.take() {
        buffer_pool.give_back(rx.await.map_err(io::Error::other)??);
    }
    buffer_pool.give_back(buffer);

    if length != expected_length {
        return Err(Error::Unknown(format!(
            "expected length {expected_length} but got {length}"
        )));
    }

    Ok(WriteRangeResponse {
        length,
        hash: hasher.finalize().to_string(),
    })
}

/// Writes all the chunks to the file with vectored positional writes
/// (`pwritev`) starting at `offset`, submitting up to `MAX_WRITE_IOVECS`
/// chunks per syscall instead of one write per chunk, and resuming after
/// partial writes.
fn write_all_vectored_at(fd: &File, chunks: &[Bytes], mut offset: u64) -> io::Result<()> {
    // The maximum number of chunks of a single pwritev call, matching the
    // IOV_MAX of Linux and macOS.
    const MAX_WRITE_IOVECS: usize = 1024;

    // The first chunk not fully written and the bytes of it already consumed
    // by a partial write.
    let mut index = 0;
    let mut written = 0;
    let mut buffers = Vec::with_capacity(min(chunks.len(), MAX_WRITE_IOVECS));
    while index < chunks.len() {
        buffers.clear();
        buffers.push(io::IoSlice::new(&chunks[index][written..]));
        for chunk in chunks[index + 1..].iter().take(MAX_WRITE_IOVECS - 1) {
            buffers.push(io::IoSlice::new(chunk));
        }

        let mut n = match rustix::io::pwritev(fd, &buffers, offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ))
            }
            Ok(n) => n,
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) => return Err(err.into()),
        };

        // Advance past the fully written chunks into the partially written
        // one.
        offset += n as u64;
        while index < chunks.len() {
            let remaining = chunks[index].len() - written;
            if n < remaining {
                written += n;
                break;
            }

            n -= remaining;
            written = 0;
            index += 1;
        }
    }

    Ok(())
}

/// Writes exactly `expected_length` bytes from the stream of bytes chunks to
/// the file with positional writes starting at `offset`, and calculates the
/// CRC32 hash of the written content. Each chunk is hashed on the runtime
/// while its data is still hot in the cache of the polling core and staged
/// without copying, then the staged chunks are queued on the file descriptor
/// for a vectored positional write once they reach a `buffer_size` boundary
/// of the file, swapping the emptied vector of the completed write back for
/// the next batch, so the receive and the hash overlap the write and the
/// chunks are dropped off the runtime.
pub async fn write_range_from_stream<S>(
    fd: &WriteFD,
    offset: u64,
    expected_length: u64,
    buffer_size: usize,
    stream: &mut S,
) -> Result<WriteRangeResponse>
where
    S: Stream<Item = io::Result<Bytes>> + Unpin + ?Sized,
{
    write_claimed_range_from_stream(fd, offset, expected_length, buffer_size, stream, None).await
}

pub(crate) async fn write_claimed_range_from_stream<S>(
    fd: &WriteFD,
    mut offset: u64,
    expected_length: u64,
    buffer_size: usize,
    stream: &mut S,
    claim: Option<Arc<PieceWrite>>,
) -> Result<WriteRangeResponse>
where
    S: Stream<Item = io::Result<Bytes>> + Unpin + ?Sized,
{
    let buffer_size = max(buffer_size, 1);

    // The chunks staged for the next write, swapped with the emptied vector
    // of the completed write.
    let mut batch: Vec<Bytes> = Vec::new();
    let mut batch_size: usize = 0;

    // The in-flight write queued on the file descriptor, owning the staged
    // chunks until it completes.
    let mut in_flight: Option<oneshot::Receiver<io::Result<Vec<Bytes>>>> = None;
    let mut hasher = crc32fast::Hasher::new();
    let mut length: u64 = 0;
    let mut eof = false;

    // The rest of the chunk split off the previous batch.
    let mut rest: Option<Bytes> = None;
    loop {
        // Start the batch with the rest.
        if let Some(chunk) = rest.take() {
            batch_size += chunk.len();
            batch.push(chunk);
        }

        // Stage the chunks until they reach a buffer_size boundary of the
        // file, the expected length is reached or the stream ends.
        let aligned_size = buffer_size - (offset % buffer_size as u64) as usize;
        while !eof && batch_size < aligned_size && length < expected_length {
            match stream.try_next().await {
                Ok(Some(mut chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }

                    // Cap the consumed bytes at the expected length, the rest
                    // of the stream is ignored.
                    let remaining = expected_length - length;
                    if chunk.len() as u64 > remaining {
                        chunk.truncate(remaining as usize);
                    }

                    // Hash the chunk while its data is still hot in the cache
                    // of the polling core.
                    hasher.update(&chunk);
                    length += chunk.len() as u64;
                    batch_size += chunk.len();
                    batch.push(chunk);
                }
                Ok(None) => eof = true,
                Err(err) => {
                    // Complete the previous write before a retry can overwrite the range.
                    if let Some(write) = in_flight.take() {
                        let _ = write.await;
                    }
                    return Err(err.into());
                }
            }
        }

        // Split the last chunk at the last boundary, so the write does not end
        // inside a large folio.
        let rest_size = ((offset + batch_size as u64) % buffer_size as u64) as usize;
        if batch_size > aligned_size && rest_size > 0 {
            if let Some(chunk) = batch.last_mut() {
                rest = Some(chunk.split_off(chunk.len() - rest_size));
                batch_size -= rest_size;
            }
        }

        if batch.is_empty() {
            break;
        }

        // Wait for the previous write to take back its vector.
        let recycled = match in_flight.take() {
            Some(rx) => rx.await.map_err(io::Error::other)??,
            None => Vec::new(),
        };

        let filled = std::mem::replace(&mut batch, recycled);
        let filled_offset = offset;
        offset += batch_size as u64;
        batch_size = 0;

        let claim = claim.clone();
        in_flight = Some(fd.spawn_blocking(move |fd| {
            // Keep the piece claim until the queued write is dropped or completes.
            let _claim = claim;
            let mut chunks = filled;
            write_all_vectored_at(fd, &chunks, filled_offset)?;

            // Drop the chunks on the blocking thread and hand the emptied
            // vector back for the next batch.
            chunks.clear();
            Ok(chunks)
        })?);
    }

    // Wait for the last write to complete.
    if let Some(rx) = in_flight.take() {
        rx.await.map_err(io::Error::other)??;
    }

    if length != expected_length {
        return Err(Error::Unknown(format!(
            "expected length {expected_length} but got {length}"
        )));
    }

    Ok(WriteRangeResponse {
        length,
        hash: hasher.finalize().to_string(),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::type_complexity)]

    use super::*;
    use dragonfly_client_util::fs::fd::{FDCache, DEFAULT_FD_CACHE_CAPACITY};
    use futures::StreamExt;
    use std::fs::OpenOptions;
    use std::io::Cursor;
    use std::path::Path;
    use tempfile::tempdir;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    use tokio_util::io::StreamReader;

    const DATA_LENGTH: u64 = 256 * 1024;
    const FILE_LENGTH: usize = 64;
    const MAX_WRITE_IOVECS: u64 = 1024;

    fn open_rw(path: &Path) -> Arc<File> {
        Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .unwrap(),
        )
    }

    fn open_write_only(path: &Path) -> Arc<File> {
        Arc::new(
            OpenOptions::new()
                .truncate(false)
                .write(true)
                .open(path)
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn range_reader_reads_the_range_until_eof() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..DATA_LENGTH).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&path, &data).await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let test_cases: Vec<(u64, u64, usize, &[u8])> = vec![
            (0, DATA_LENGTH, 4 * 1024, &data[..]),
            (12_345, 30_000, 4 * 1024, &data[12_345..42_345]),
            (7, 5, 2, &data[7..12]),
            (0, 13, 13, &data[..13]),
            (0, 13, 512, &data[..13]),
            (0, 13, 1, &data[..13]),
            (0, 13, 0, &data[..13]),
            (DATA_LENGTH - 6, 100, 512, &data[DATA_LENGTH as usize - 6..]),
            (0, 0, 512, &[]),
            (DATA_LENGTH, 5, 512, &[]),
            (DATA_LENGTH + 87, 5, 512, &[]),
        ];

        for (offset, length, buffer_size, expected) in test_cases {
            let mut reader = RangeReader::new(
                fd.clone(),
                offset,
                length,
                buffer_size,
                BufferPool::new(64 * 1024 * 1024),
            );
            let mut buffer = Vec::new();
            reader.read_to_end(&mut buffer).await.unwrap();
            assert_eq!(buffer, expected);

            let mut reader = RangeReader::new(
                fd.clone(),
                offset,
                length,
                buffer_size,
                BufferPool::new(64 * 1024 * 1024),
            );
            let mut buffer = Vec::new();
            loop {
                let chunk = reader.read_chunk().await.unwrap();
                if chunk.is_empty() {
                    break;
                }
                buffer.extend_from_slice(&chunk);
            }

            assert_eq!(buffer, expected);
        }
    }

    #[tokio::test]
    async fn range_reader_poll_after_read_error_does_not_panic() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"hello, world!").await.unwrap();

        let mut reader = RangeReader::new(
            open_write_only(&path),
            0,
            13,
            4,
            BufferPool::new(64 * 1024 * 1024),
        );
        let mut buffer = Vec::new();
        assert!(reader.read_to_end(&mut buffer).await.is_err());

        let mut buffer = Vec::new();
        let _ = reader.read_to_end(&mut buffer).await;
    }

    #[tokio::test]
    async fn range_reader_read_chunk_fails_on_write_only_fd() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"hello, world!").await.unwrap();

        let mut reader = RangeReader::new(
            open_write_only(&path),
            0,
            13,
            4,
            BufferPool::new(64 * 1024 * 1024),
        );
        assert!(matches!(reader.read_chunk().await, Err(Error::IO(_))));
    }

    #[tokio::test]
    async fn range_reader_into_parts_accounts_for_buffered_data() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"hello, world!").await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let test_cases = vec![
            (None, 2, 11),
            (Some(0), 2, 11),
            (Some(2), 4, 9),
            (Some(5), 7, 6),
        ];

        for (consumed, expected_offset, expected_remaining) in test_cases {
            let mut reader =
                RangeReader::new(fd.clone(), 2, 11, 5, BufferPool::new(64 * 1024 * 1024));
            if let Some(consumed) = consumed {
                assert_eq!(reader.fill_buf().await.unwrap(), b"llo, ");

                reader.consume(consumed);
            }

            assert_eq!(reader.remaining(), expected_remaining);

            let (parts_fd, offset, remaining) = reader.into_parts();
            assert!(Arc::ptr_eq(&parts_fd, &fd));
            assert_eq!(offset, expected_offset);
            assert_eq!(remaining, expected_remaining);
        }
    }

    #[tokio::test]
    async fn range_reader_read_chunk_drains_the_buffer_first() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"hello, world!").await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let mut reader = RangeReader::new(fd, 0, 13, 5, BufferPool::new(64 * 1024 * 1024));
        assert_eq!(reader.fill_buf().await.unwrap(), b"hello");

        reader.consume(2);
        assert_eq!(&reader.read_chunk().await.unwrap()[..], b"llo");
        assert_eq!(&reader.read_chunk().await.unwrap()[..], b", wor");
        assert_eq!(&reader.read_chunk().await.unwrap()[..], b"ld!");
        assert!(reader.read_chunk().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn range_reader_fill_buf_and_consume_walk_the_range() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"hello, world!").await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let mut reader = RangeReader::new(fd, 0, 13, 5, BufferPool::new(64 * 1024 * 1024));
        assert_eq!(reader.fill_buf().await.unwrap(), b"hello");

        reader.consume(2);
        assert_eq!(reader.fill_buf().await.unwrap(), b"llo");

        reader.consume(3);
        assert_eq!(reader.fill_buf().await.unwrap(), b", wor");

        reader.consume(5);
        assert_eq!(reader.fill_buf().await.unwrap(), b"ld!");

        reader.consume(100);
        assert!(reader.fill_buf().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn range_reader_copy_buf_copies_the_range() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&path, &data).await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let mut reader = RangeReader::new(
            fd,
            1_000,
            50_000,
            8 * 1024,
            BufferPool::new(64 * 1024 * 1024),
        );
        let mut writer = Cursor::new(Vec::new());
        let copied = tokio::io::copy_buf(&mut reader, &mut writer).await.unwrap();
        assert_eq!(copied, 50_000);
        assert_eq!(writer.into_inner(), &data[1_000..51_000]);
    }

    #[tokio::test]
    async fn range_reader_read_into_small_buffers_reads_the_range() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"hello, world!").await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let mut reader = RangeReader::new(fd, 0, 13, 512, BufferPool::new(64 * 1024 * 1024));
        let mut buffer = Vec::new();
        let mut chunk = [0u8; 3];
        loop {
            let n = reader.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            buffer.extend_from_slice(&chunk[..n]);
        }

        assert_eq!(buffer, b"hello, world!");
    }

    #[tokio::test]
    async fn concurrent_range_readers_read_disjoint_ranges() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&path, &data).await.unwrap();
        let fd = Arc::new(File::open(&path).unwrap());

        let range_length: u64 = 8 * 1024;
        let handles: Vec<_> = (0..8u64)
            .map(|i| {
                let fd = fd.clone();
                tokio::spawn(async move {
                    let mut reader = RangeReader::new(
                        fd,
                        i * range_length,
                        range_length,
                        1024,
                        BufferPool::new(64 * 1024 * 1024),
                    );
                    let mut buffer = Vec::new();
                    reader.read_to_end(&mut buffer).await.unwrap();
                    (i, buffer)
                })
            })
            .collect();

        for handle in handles {
            let (i, buffer) = handle.await.unwrap();
            let start = (i * range_length) as usize;
            assert_eq!(buffer, &data[start..start + range_length as usize]);
        }
    }

    #[tokio::test]
    async fn write_range_and_range_reader_share_the_fd_cache() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"").await.unwrap();

        let cache = FDCache::new(DEFAULT_FD_CACHE_CAPACITY);

        let data: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();
        write_range(
            &cache.open_write(&path).await.unwrap(),
            0,
            data.len() as u64,
            4 * 1024,
            &mut data.as_slice(),
            &BufferPool::new(64 * 1024 * 1024),
        )
        .await
        .unwrap();

        let mut reader = RangeReader::new(
            cache.open(&path).await.unwrap(),
            0,
            data.len() as u64,
            4 * 1024,
            BufferPool::new(64 * 1024 * 1024),
        );
        let mut buffer = Vec::new();
        reader.read_to_end(&mut buffer).await.unwrap();
        assert_eq!(buffer, data);
    }

    #[tokio::test]
    async fn write_range_writes_and_hashes_the_range() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..DATA_LENGTH).map(|i| (i % 251) as u8).collect();

        let test_cases = vec![
            (0, 13, 512),
            (0, DATA_LENGTH, 4 * 1024),
            (7, 5, 2),
            (0, 13, 13),
            (0, 13, 1),
            (0, 13, 0),
            (0, 0, 512),
            (0, 512, 512),
        ];

        for (offset, expected_length, buffer_size) in test_cases {
            tokio::fs::write(&path, vec![0u8; FILE_LENGTH])
                .await
                .unwrap();
            let response = write_range(
                &WriteFD::new(open_rw(&path)),
                offset,
                expected_length,
                buffer_size,
                &mut data.as_slice(),
                &BufferPool::new(64 * 1024 * 1024),
            )
            .await
            .unwrap();

            let written = &data[..expected_length as usize];
            assert_eq!(response.length, expected_length);
            assert_eq!(response.hash, crc32fast::hash(written).to_string());

            let end = offset as usize + written.len();
            let mut expected_file = vec![0u8; max(FILE_LENGTH, end)];
            expected_file[offset as usize..end].copy_from_slice(written);
            assert_eq!(tokio::fs::read(&path).await.unwrap(), expected_file);
        }
    }

    #[tokio::test]
    async fn write_range_fails_on_length_mismatch_or_io_error() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"").await.unwrap();
        let fd = WriteFD::new(open_rw(&path));
        let read_only_fd = WriteFD::new(Arc::new(File::open(&path).unwrap()));
        let data: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();

        let test_cases: Vec<(WriteFD, u64, usize, Vec<io::Result<Bytes>>, fn(Result<u64>))> = vec![
            (
                fd.clone(),
                2048,
                512,
                data[..1024]
                    .chunks(100)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect(),
                |result| {
                    assert!(matches!(result, Err(Error::Unknown(_))));
                },
            ),
            (
                fd.clone(),
                10,
                512,
                vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(io::Error::other("stream failed")),
                ],
                |result| {
                    assert!(matches!(result, Err(Error::IO(_))));
                },
            ),
            (
                fd.clone(),
                10,
                4,
                vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(io::Error::other("stream failed")),
                ],
                |result| {
                    assert!(matches!(result, Err(Error::IO(_))));
                },
            ),
            (
                read_only_fd.clone(),
                16 * 1024,
                4,
                data.chunks(512)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect(),
                |result| assert!(matches!(result, Err(Error::IO(_)))),
            ),
            (
                read_only_fd.clone(),
                13,
                512,
                b"hello, world!"
                    .chunks(5)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect(),
                |result| assert!(matches!(result, Err(Error::IO(_)))),
            ),
        ];

        for (fd, expected_length, buffer_size, chunks, expect) in test_cases {
            let mut reader = StreamReader::new(futures::stream::iter(chunks));
            let result = write_range(
                &fd,
                0,
                expected_length,
                buffer_size,
                &mut reader,
                &BufferPool::new(64 * 1024 * 1024),
            )
            .await;
            expect(result.map(|response| response.length));
        }
    }

    #[tokio::test]
    async fn write_range_from_stream_writes_and_hashes_the_range() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..DATA_LENGTH).map(|i| (i % 251) as u8).collect();

        let test_cases = vec![
            (0, 13, 512, 5),
            (0, DATA_LENGTH, 4 * 1024, 1000),
            (7, 5, 2, 2),
            (0, 13, 13, 3),
            (0, 13, 1, 3),
            (0, 13, 0, 3),
            (0, 0, 512, 5),
            (0, 512, 512, 100),
            (3, 40, 8, 40),
            (3, 30, 8, 40),
            (
                0,
                2 * MAX_WRITE_IOVECS + 500,
                (2 * MAX_WRITE_IOVECS + 500) as usize,
                1,
            ),
        ];

        for (offset, expected_length, buffer_size, chunk_size) in test_cases {
            tokio::fs::write(&path, vec![0u8; FILE_LENGTH])
                .await
                .unwrap();
            let chunks: Vec<io::Result<Bytes>> = data
                .chunks(chunk_size)
                .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                .collect();
            let mut stream = futures::stream::iter(chunks);
            let response = write_range_from_stream(
                &WriteFD::new(open_rw(&path)),
                offset,
                expected_length,
                buffer_size,
                &mut stream,
            )
            .await
            .unwrap();

            let written = &data[..expected_length as usize];
            assert_eq!(response.length, expected_length);
            assert_eq!(response.hash, crc32fast::hash(written).to_string());

            let end = offset as usize + written.len();
            let mut expected_file = vec![0u8; max(FILE_LENGTH, end)];
            expected_file[offset as usize..end].copy_from_slice(written);
            assert_eq!(tokio::fs::read(&path).await.unwrap(), expected_file);
        }
    }

    #[tokio::test]
    async fn write_range_from_stream_skips_empty_chunks() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"").await.unwrap();

        let data = b"hello, world!";
        let mut stream = futures::stream::iter(vec![
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b"hello")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b", world!")),
        ]);
        let fd = WriteFD::new(open_rw(&path));
        let response = write_range_from_stream(&fd, 0, data.len() as u64, 512, &mut stream)
            .await
            .unwrap();
        assert_eq!(response.length, data.len() as u64);
        assert_eq!(response.hash, crc32fast::hash(data).to_string());
        assert_eq!(tokio::fs::read(&path).await.unwrap(), data);
    }

    #[test]
    fn write_range_from_stream_drains_a_queued_write_before_reporting_stream_failure() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let path = dir.path().join("piece");
            File::create(&path).unwrap();
            let fd = open_rw(&path);
            let (release, blocked) = std::sync::mpsc::channel();
            let (failed, failure) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || blocked.recv().unwrap());
            let writer = tokio::spawn(async move {
                let mut chunks = futures::stream::iter([Ok(Bytes::from_static(b"old!"))])
                    .chain(futures::stream::once(async move {
                        failed.send(()).unwrap();
                        Err(io::Error::from(io::ErrorKind::ConnectionReset))
                    }))
                    .boxed();
                write_range_from_stream(&WriteFD::new(fd), 0, 8, 4, &mut chunks).await
            });
            failure.await.unwrap();
            let returned_before_write = writer.is_finished();
            release.send(()).unwrap();
            blocker.await.unwrap();
            let result = writer.await.unwrap();
            assert!(!returned_before_write);
            assert!(matches!(result, Err(Error::IO(err)) if err.kind() == io::ErrorKind::ConnectionReset));
            assert_eq!(std::fs::read(path).unwrap(), b"old!");
        });
    }

    #[test]
    fn cancelled_writer_keeps_piece_claim_until_queued_write_completes() {
        use crate::piece_notifier::{Claim, PieceNotifier};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempdir().unwrap();
            let path = dir.path().join("piece");
            File::create(&path).unwrap();
            let fd = open_rw(&path);

            let pieces = PieceNotifier::default();
            let piece_id = "piece-0";
            assert!(matches!(pieces.claim(piece_id), Claim::Owner));
            let claim = pieces.hold_write(piece_id);
            let (release, blocked) = std::sync::mpsc::channel();
            let (staged, queued) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || blocked.recv());
            let writer = tokio::spawn(async move {
                let mut chunks = futures::stream::iter([Ok(Bytes::from_static(b"old!"))])
                    .chain(futures::stream::once(async move {
                        staged.send(()).unwrap();
                        std::future::pending::<io::Result<Bytes>>().await
                    }))
                    .boxed();
                write_claimed_range_from_stream(&WriteFD::new(fd), 0, 8, 4, &mut chunks, claim)
                    .await
            });

            queued.await.unwrap();
            writer.abort();
            assert!(matches!(writer.await, Err(err) if err.is_cancelled()));
            pieces.remove_and_notify(piece_id);

            let Claim::InFlight(notifier) = pieces.claim(piece_id) else {
                panic!("a retry claimed a piece while its old write was queued");
            };
            let notified = notifier.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            release.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(5), notified)
                .await
                .unwrap();

            assert!(matches!(pieces.claim(piece_id), Claim::Owner));
            // The upstream FD queue skips writes whose receivers were cancelled.
            assert!(std::fs::read(path).unwrap().is_empty());
        });
    }

    #[tokio::test]
    async fn write_range_from_stream_fails_on_length_mismatch_or_io_error() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        tokio::fs::write(&path, b"").await.unwrap();
        let fd = WriteFD::new(open_rw(&path));
        let read_only_fd = WriteFD::new(Arc::new(File::open(&path).unwrap()));
        let data: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();

        let test_cases: Vec<(WriteFD, u64, usize, Vec<io::Result<Bytes>>, fn(Result<u64>))> = vec![
            (
                fd.clone(),
                2048,
                512,
                data[..1024]
                    .chunks(100)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect(),
                |result| {
                    assert!(matches!(result, Err(Error::Unknown(_))));
                },
            ),
            (
                fd.clone(),
                10,
                512,
                vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(io::Error::other("stream failed")),
                ],
                |result| {
                    assert!(matches!(result, Err(Error::IO(_))));
                },
            ),
            (
                fd.clone(),
                10,
                4,
                vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(io::Error::other("stream failed")),
                ],
                |result| {
                    assert!(matches!(result, Err(Error::IO(_))));
                },
            ),
            (
                fd.clone(),
                10,
                4,
                vec![Ok(Bytes::from_static(b"hello"))],
                |result| {
                    assert!(matches!(result, Err(Error::Unknown(_))));
                },
            ),
            (
                read_only_fd.clone(),
                16 * 1024,
                4,
                data.chunks(512)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect(),
                |result| assert!(matches!(result, Err(Error::IO(_)))),
            ),
            (
                read_only_fd.clone(),
                13,
                512,
                b"hello, world!"
                    .chunks(5)
                    .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                    .collect(),
                |result| assert!(matches!(result, Err(Error::IO(_)))),
            ),
        ];

        for (fd, expected_length, buffer_size, chunks, expect) in test_cases {
            let mut stream = futures::stream::iter(chunks);
            let result =
                write_range_from_stream(&fd, 0, expected_length, buffer_size, &mut stream).await;
            expect(result.map(|response| response.length));
        }
    }

    #[tokio::test]
    async fn concurrent_writers_write_disjoint_ranges() {
        let temp_dir = tempdir().unwrap();
        let path = temp_dir.path().join("task");
        let data: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
        tokio::fs::write(&path, vec![0u8; data.len()])
            .await
            .unwrap();
        let fd = WriteFD::new(open_rw(&path));

        let range_length: usize = 8 * 1024;
        let handles: Vec<_> = (0..8usize)
            .map(|i| {
                let fd = fd.clone();
                let piece = data[i * range_length..(i + 1) * range_length].to_vec();
                tokio::spawn(async move {
                    write_range(
                        &fd,
                        (i * range_length) as u64,
                        piece.len() as u64,
                        1024,
                        &mut piece.as_slice(),
                        &BufferPool::new(64 * 1024 * 1024),
                    )
                    .await
                    .unwrap();
                })
            })
            .collect();

        for handle in handles {
            handle.await.unwrap();
        }

        assert_eq!(tokio::fs::read(&path).await.unwrap(), data);
    }
}
