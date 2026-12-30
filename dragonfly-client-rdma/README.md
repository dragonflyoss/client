# Dragonfly Client RDMA

The Linux RDMA transport wraps libfabric discovery, sessions, memory registrations,
and segmented one-sided Reads. Each native session retains its buffers and
admission permits until matching completion or successful teardown.

## Build and probe

Default builds need no libfabric installation. Linux without the `rdma` feature
reports `FeatureDisabled`; non-Linux platforms report `UnsupportedPlatform`, even
with all features enabled. Native C is compiled only for Linux with `rdma`.

```bash
cargo run -p dragonfly-client-rdma --example check_rdma_capabilities
```

On the target Linux host, install libfabric >= 1.17 and a C compiler:

```bash
sudo apt-get install build-essential pkg-config libfabric-dev libfabric-bin
cargo run -p dragonfly-client-rdma --features rdma --example check_rdma_capabilities -- --domain mlx5_0
cargo run -p dragonfly-client-rdma --features rdma --example check_rdma_capabilities -- --open-resources
```

Use the libfabric domain name, which may differ from the interface name. A
probe result identifies a local candidate. Session setup checks compatibility
again. Set `PKG_CONFIG_PATH` for a custom libfabric installation.

Storage implements the [v2 piece transfer protocol](PROTOCOL.md) on top of
these sessions.

## Two-host diagnostic

Use two Linux hosts with working verbs interfaces, or Linux guests with RXE
for functional testing. Replace the example address and domains with the
uploader's RDMA address and each host's local libfabric domain.

On the uploader, run the server:

```bash
cargo run -p dragonfly-client-rdma --features rdma --example verify_read_export_lifecycle -- \
  server --address 192.0.2.10 --port 7471 --domain mlx5_0 --timeout-secs 60
```

On the downloader, run the client:

```bash
cargo run -p dragonfly-client-rdma --features rdma --example verify_read_export_lifecycle -- \
  client --address 192.0.2.10 --port 7471 --domain mlx5_1 \
  --size 4194304 --seed 42 --timeout-secs 60
```

Both processes should print `VERIFIED` with matching byte counts and checksums
and exit zero. The client compares every byte against deterministic data.
Try 1, 4096 and 4194304 bytes with different seeds.

To exercise rotation, add `--registered-bytes 10485760` to the server command
and `--requests 128` to the 4194304-byte client run. The default retains exports
until connection close. Record registered bytes and region counts before and
after rotation. The diagnostic exercises budget-driven rotation with retained
exports.

## Tests

```bash
cargo test --locked -p dragonfly-client-rdma --all-targets
cargo test --locked -p dragonfly-client-rdma --all-features --all-targets
cargo clippy --locked -p dragonfly-client-rdma --all-targets --all-features -- -D warnings
```

On macOS, all-feature tests exercise the portable paths. Linux feature tests
also exercise native resource ownership and sessions against libfabric's
software TCP provider. Use the target verbs deployment for hardware and
performance validation.

Native lifetime, completion and error contracts follow the libfabric 1.17 manuals
for [Endpoints](https://ofiwg.github.io/libfabric/v1.17.0/man/fi_endpoint.3.html),
[MR](https://ofiwg.github.io/libfabric/v1.17.0/man/fi_mr.3.html),
[CQ](https://ofiwg.github.io/libfabric/v1.17.0/man/fi_cq.3.html) and
[EQ](https://ofiwg.github.io/libfabric/v1.17.0/man/fi_eq.3.html).
