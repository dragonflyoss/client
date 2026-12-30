# RDMA piece protocol v2

This wire format is under review in
[client#2193](https://github.com/dragonflyoss/client/issues/2193). The
[tagged messaging RFC](https://github.com/dragonflyoss/design/pull/21)
proposes a separate transport.

## Discovery and selection

An enabled server publishes `dragonfly-rdma-v2-address` as initial gRPC
metadata on `SyncPieces`, `SyncPersistentPieces` and
`SyncPersistentCachePieces` after the verbs listener binds. The value is a
numeric socket address, including the port and IPv6 brackets when needed. The
version in the header identifies the wire format and the verbs provider.
Scheduler and `dragonfly-api` messages keep their existing fields.

The downloader probes for a local verbs candidate at startup. It uses the
RDMA path only for a parent that advertised the v2 header. Session setup
validates the address-specific libfabric result. The v2 capability identifies
the acknowledgement and endpoint lifetime rules for this transport. Peers that
only advertise v1 use socket selection in `prefer` and report unavailability
in `require`. The existing piece-sync response fields remain valid. If RDMA cannot be selected locally
or for the parent, or the piece exceeds 64 MiB, `prefer` uses the configured
TCP/QUIC path including the existing host-address fallback. After an RDMA
transport or integrity failure it can retry once from byte zero of the
piece at the same parent's advertised TCP storage endpoint. A
temporary remote export budget failure also permits one TCP retry. Other peer
application errors, local storage errors, and cancellation do not retry. A peer using
`require` reports the RDMA failure for that attempt without TCP fallback.

## Message sequence

Each `FI_EP_MSG` connection has at most one active piece transaction. Each `fi_send`
and `fi_recv` carries one control frame. Integers in the RDMA fields use network
byte order. The downloader fetches the payload with one-sided `fi_read`.

| Direction | Frame | Contents |
| --- | --- | --- |
| Downloader → uploader | Request | One complete Vortex download request packet for a regular, persistent or persistent-cache piece. |
| Uploader → downloader | Error | Byte `0` followed by one complete Vortex Error packet. |
| Uploader → downloader | Busy | Byte `2` alone, indicating temporary export resource pressure. |
| Uploader → downloader | Ready | Byte `1`, then four unsigned 64-bit fields for export session ID, generation, remote address and remote key, followed by the matching Vortex piece-content metadata packet. The length in that packet is the advertised memory-region length. |
| Downloader → uploader | Release | Two unsigned 64-bit fields for the export session ID and generation. |
| Uploader → downloader | Acknowledgement | The release frame followed by one byte. `0` allows another request; `1` retires the endpoint. The export remains live. |

The downloader checks the response type, piece number, offset, exact length
and presence of a digest before posting a Read. Data is kept in the registered
Read buffer until a matching completion is observed. After release is
acknowledged, the downloader gives Storage the completed bytes, and Storage
checks the digest and publishes completion after the file write. A configured
native Read cap can split the logical piece into sequential Reads on the same
local MR and remote export. Both offsets advance after each matching CQ
completion. Release follows the final completion, with one deadline covering
the transaction. There are no additional control messages per segment. Ready and
Error reuse Vortex packet types inside RDMA-specific framing. Those RDMA
frames are incompatible with a TCP or QUIC Vortex connection.

## Lifetimes, failure and cancellation

The uploader reserves its memory budget before filling a buffer and registering
it. The downloader sends Release after the final Read completion. A matching
Release ends the control exchange. It does not establish remote quiescence.
A connection can serve more pieces while retaining every earlier export. The
uploader retires the connection after 16 exports or once retained payload
reaches 64 MiB. The last export can cross that threshold by at most one
logical piece, and the directional registration budget continues to apply.
The downloader closes on a retirement acknowledgement. The uploader allows
a bounded period for that acknowledgement to be received before closing.
A malformed or duplicate Release, timeout, disconnect or a terminal error
retires the connection. An extra frame on a retiring endpoint cannot start
another export.

The uploader closes the endpoint before deregistering its export. The
endpoint has a dedicated domain and queues. Pending local operations retain
their buffers and contexts until matching completion or successful endpoint
close. Close failures retain the affected resources and their budget permits;
the cleanup failure limit stops admitting new native sessions. TCP fallback
can begin while the native owner is finishing cleanup.

Missing or invalid responses, Read failures and release acknowledgement
failures reach the caller before any RDMA payload is written. If a completed
piece fails the digest check, Storage has drained its writes and the piece
claim is held while TCP overwrites that range. A stream failure drains its
queued file write before the caller can retry. Local storage errors are
returned through the normal piece failure path.

Restrict the listener to an isolated, trusted peer network with access
controlled at the network boundary. This native data plane does not
authenticate peers or provide transport encryption. gRPC TLS and QUIC
security do not extend to the RDMA listener. The Release ID is a correlation
identifier. The provider supplies or honors the remote memory key, and
provider key values can be reused.

The protocol relies on the supported provider closing the endpoint and
successfully deregistering the MR before the allocation can be freed. Validate
teardown and key isolation on the target verbs hardware before production
deployment. Authentication, provider compatibility and the versioned
framing remain subjects for community review.
