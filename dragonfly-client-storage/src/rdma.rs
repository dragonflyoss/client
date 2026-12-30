/*
 *     Copyright 2026 The Dragonfly Authors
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

use bytes::{Buf, BufMut, BytesMut};
use dragonfly_client_config::dfdaemon::Rdma;
pub use dragonfly_client_rdma::MAX_TRANSFER_SIZE;
use dragonfly_client_rdma::{
    ExportId, ExportedRegion, Limits, RemoteRegion, ResourceBudget, SessionError, SessionOptions,
};
use std::net::SocketAddr;
use vortex_protocol::{
    tlv::{
        download_persistent_cache_piece::DownloadPersistentCachePiece,
        download_persistent_piece::DownloadPersistentPiece, download_piece::DownloadPiece,
        error::Error, persistent_cache_piece_content::PersistentCachePieceContent,
        persistent_piece_content::PersistentPieceContent, piece_content::PieceContent,
        piece_metadata::PieceMetadata,
    },
    Message, Vortex,
};

/// The kind of piece requested from a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PieceKind {
    Regular,
    Persistent,
    PersistentCache,
}

/// Session-local piece request. Only one request per connection is in flight.
pub(crate) struct Request {
    pub kind: PieceKind,
    pub task_id: String,
    pub number: u32,
}

const READY: u8 = 1;
const FAILED: u8 = 0;
pub(crate) const BUSY: u8 = 2;
const RELEASE_SIZE: usize = 2 * size_of::<u64>();
const REGION_SIZE: usize = RELEASE_SIZE + 2 * size_of::<u64>();

pub(crate) fn budget(config: &Rdma) -> Result<ResourceBudget, SessionError> {
    let max_registered_bytes = usize::try_from(config.max_registered_bytes.as_u64())
        .map_err(|_| SessionError::InvalidOptions("registered memory budget exceeds usize"))?;
    ResourceBudget::new(Limits {
        max_sessions: usize::from(config.max_sessions),
        max_registered_bytes,
        max_cached_export_bytes: 0,
        max_cached_export_buffers: 0,
        max_read_buffers: 2,
        ..Limits::default()
    })
}

pub(crate) fn record_usage(budget: &ResourceBudget) {
    if tracing::enabled!(target: "dragonfly_rdma_perf", tracing::Level::DEBUG) {
        record_snapshot(budget.usage());
    }
}

pub(crate) fn record_snapshot(usage: dragonfly_client_rdma::ResourceUsage) {
    tracing::debug!(target: "dragonfly_rdma_perf",
        sessions = usage.sessions, reserved_bytes = usage.registered_bytes,
        reserved_regions = usage.registered_regions, cleanup_failures = usage.cleanup_failures);
}

pub(crate) fn options(config: &Rdma, addr: SocketAddr) -> SessionOptions {
    let mut options = SessionOptions::new(addr.ip().to_string(), addr.port());
    options.domain.clone_from(&config.domain);
    options.timeout = config.timeout;
    options
}

pub(crate) fn encode_request(kind: PieceKind, task_id: &str, number: u32) -> BytesMut {
    let mut frame = BytesMut::new();
    match kind {
        PieceKind::Regular => {
            DownloadPiece::new(task_id.to_owned(), number).encode_packet(&mut frame)
        }
        PieceKind::Persistent => {
            DownloadPersistentPiece::new(task_id.to_owned(), number).encode_packet(&mut frame)
        }
        PieceKind::PersistentCache => {
            DownloadPersistentCachePiece::new(task_id.to_owned(), number).encode_packet(&mut frame)
        }
    }
    frame
}

pub(crate) fn decode_request(frame: &[u8]) -> Result<Request, SessionError> {
    let (kind, task_id, number) = match decode_packet(frame)? {
        Vortex::DownloadPiece(_, value) => (PieceKind::Regular, value.task_id, value.piece_number),
        Vortex::DownloadPersistentPiece(_, value) => {
            (PieceKind::Persistent, value.task_id, value.piece_number)
        }
        Vortex::DownloadPersistentCachePiece(_, value) => (
            PieceKind::PersistentCache,
            value.task_id,
            value.piece_number,
        ),
        _ => return Err(SessionError::Protocol("expected a Vortex piece request")),
    };
    if !task_id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(SessionError::Protocol("invalid piece task ID"));
    }
    Ok(Request {
        kind,
        task_id,
        number,
    })
}

pub(crate) fn encode_ready(
    kind: PieceKind,
    metadata: PieceMetadata,
    export: ExportedRegion,
) -> BytesMut {
    let mut frame = BytesMut::new();
    frame.put_u8(READY);
    frame.put_slice(&encode_release(export.id));
    frame.put_u64(export.region.address);
    frame.put_u64(export.region.key);
    match kind {
        PieceKind::Regular => PieceContent { metadata }.encode_packet(&mut frame),
        PieceKind::Persistent => PersistentPieceContent { metadata }.encode_packet(&mut frame),
        PieceKind::PersistentCache => {
            PersistentCachePieceContent { metadata }.encode_packet(&mut frame)
        }
    }
    frame
}

#[derive(Debug, PartialEq)]
pub(crate) enum ResponseError {
    Busy,
    Application(Error),
}

pub(crate) type Response = Result<(PieceMetadata, ExportedRegion), ResponseError>;

pub(crate) fn decode_response(frame: &[u8], kind: PieceKind) -> Result<Response, SessionError> {
    match frame.split_first() {
        Some((&BUSY, [])) => Ok(Err(ResponseError::Busy)),
        Some((&FAILED, packet)) => match decode_packet(packet)? {
            Vortex::Error(_, error) => Ok(Err(ResponseError::Application(error))),
            _ => Err(SessionError::Protocol("expected a Vortex error")),
        },
        Some((&READY, body)) => {
            let (mut region, packet) = body
                .split_at_checked(REGION_SIZE)
                .ok_or(SessionError::Protocol("truncated RDMA region"))?;
            let id = ExportId {
                session: region.get_u64(),
                generation: region.get_u64(),
            };
            let address = region.get_u64();
            let key = region.get_u64();
            let metadata = match (kind, decode_packet(packet)?) {
                (PieceKind::Regular, Vortex::PieceContent(_, content)) => content.metadata,
                (PieceKind::Persistent, Vortex::PersistentPieceContent(_, content)) => {
                    content.metadata
                }
                (PieceKind::PersistentCache, Vortex::PersistentCachePieceContent(_, content)) => {
                    content.metadata
                }
                _ => return Err(SessionError::Protocol("unexpected Vortex piece response")),
            };
            let region = RemoteRegion {
                length: metadata.length,
                address,
                key,
            };
            Ok(Ok((metadata, ExportedRegion { id, region })))
        }
        _ => Err(SessionError::Protocol("unexpected RDMA response")),
    }
}

pub(crate) fn encode_error(error: Error) -> BytesMut {
    let mut frame = BytesMut::new();
    frame.put_u8(FAILED);
    error.encode_packet(&mut frame);
    frame
}

pub(crate) fn encode_release(id: ExportId) -> [u8; RELEASE_SIZE] {
    let mut bytes = [0; RELEASE_SIZE];
    let mut target = bytes.as_mut_slice();
    target.put_u64(id.session);
    target.put_u64(id.generation);
    bytes
}

pub(crate) fn encode_ack(id: ExportId, retire: bool) -> [u8; RELEASE_SIZE + 1] {
    let mut ack = [0; RELEASE_SIZE + 1];
    ack[..RELEASE_SIZE].copy_from_slice(&encode_release(id));
    ack[RELEASE_SIZE] = u8::from(retire);
    ack
}

pub(crate) fn decode_ack(frame: &[u8], id: ExportId) -> Result<bool, SessionError> {
    match frame.split_last() {
        Some((retire @ (0 | 1), release)) if release == encode_release(id) => Ok(*retire == 1),
        _ => Err(SessionError::Protocol(
            "invalid RDMA release acknowledgement",
        )),
    }
}

fn decode_packet(frame: &[u8]) -> Result<Vortex, SessionError> {
    Vortex::decode(frame).map_err(|_| SessionError::Protocol("invalid Vortex packet"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use std::time::Duration;
    use vortex_protocol::tlv::error::Code;

    #[test]
    fn piece_frames_round_trip_for_each_storage_path() {
        let task_id = "12".repeat(32);
        let kinds = [
            PieceKind::Regular,
            PieceKind::Persistent,
            PieceKind::PersistentCache,
        ];
        for kind in kinds {
            let request = decode_request(&encode_request(kind, &task_id, 5)).unwrap();
            assert_eq!(
                (request.kind, request.task_id.as_str(), request.number),
                (kind, task_id.as_str(), 5)
            );

            let metadata = PieceMetadata {
                number: 5,
                offset: 4194304,
                length: 18013,
                digest: "crc32:1234".to_owned(),
                parent_id: String::new(),
                traffic_type: 1,
                cost: Duration::from_secs(1),
                created_at: DateTime::from_timestamp(1_700_000_000, 0)
                    .unwrap()
                    .naive_utc(),
            };
            let export = ExportedRegion {
                id: ExportId {
                    session: 9,
                    generation: 10,
                },
                region: RemoteRegion {
                    length: metadata.length,
                    address: 2100,
                    key: 17,
                },
            };
            let ready = encode_ready(kind, metadata.clone(), export);
            assert_eq!(
                decode_response(&ready, kind).unwrap(),
                Ok((metadata, export))
            );
            assert!(decode_response(&ready[..ready.len() - 1], kind).is_err());
            assert!(decode_response(
                &ready,
                if kind == PieceKind::Regular {
                    PieceKind::Persistent
                } else {
                    PieceKind::Regular
                }
            )
            .is_err());
        }
    }

    #[test]
    fn acknowledgement_validates_export_and_retirement_flag() {
        let id = ExportId {
            session: 3,
            generation: 8,
        };
        assert!(!decode_ack(&encode_ack(id, false), id).unwrap());
        assert!(decode_ack(&encode_ack(id, true), id).unwrap());
        assert!(decode_ack(&encode_release(id), id).is_err());
        assert!(decode_ack(
            &encode_ack(
                ExportId {
                    generation: 7,
                    ..id
                },
                false
            ),
            id
        )
        .is_err());
        let mut invalid = encode_ack(id, false);
        invalid[RELEASE_SIZE] = BUSY;
        assert!(decode_ack(&invalid, id).is_err());
    }

    #[test]
    fn resource_pressure_has_its_own_frame() {
        assert_eq!(
            decode_response(&[BUSY], PieceKind::Regular).unwrap(),
            Err(ResponseError::Busy)
        );
        assert!(decode_response(&[BUSY, 0], PieceKind::Regular).is_err());
        let application = Error::new(Code::Internal, "file read failed".into());
        assert_eq!(
            decode_response(&encode_error(application.clone()), PieceKind::Regular).unwrap(),
            Err(ResponseError::Application(application)),
        );
    }

    #[test]
    fn wire_rejects_invalid_task_ids_and_preserves_remote_errors() {
        let frame = encode_request(PieceKind::Regular, &"/".repeat(64), 0);
        assert!(decode_request(&frame).is_err());

        let error = Error::new(Code::NotFound, "piece unavailable".into());
        assert_eq!(
            decode_response(&encode_error(error.clone()), PieceKind::Regular).unwrap(),
            Err(ResponseError::Application(error))
        );
    }
}
