# Vendored protobuf provenance

These schemas retain **Apache-2.0**, not the repository's MIT license.
Both were introduced by BlockMachine commit
`4a7faab9195d2b87f7b9211ddf4c857c7b221ab5`. The licensing pass added only an
attribution/change comment to `geyser.proto`; schema declarations are unchanged.
See [third-party notices](../../../THIRD_PARTY_NOTICES.md)
and [license text](../../../licenses/Apache-2.0.txt).

## `geyser.proto`

- Upstream: <https://github.com/rpcpool/yellowstone-grpc>, path
  `yellowstone-grpc-proto/proto/geyser.proto`.
- Verified matching reference:
  `51e5a325f1be01633cdedbbae468445c1d07a78c` (proto package version 12.6.0).
- Local modification: the `option go_package =
  "github.com/rpcpool/yellowstone-grpc/examples/golang/proto";` line and its
  preceding blank line were removed. The licensing pass also prepended the
  seven-line source/license/change comment and one blank line. After removing
  that exact eight-line prefix, all remaining bytes match the reference with
  the Go option and its preceding blank line removed.
- Current local SHA-256 (including the attribution comment):
  `711274c66d55873f949925b35a41857197736f6cecb0241130ac0899f4c4d7ab`.
- SHA-256 before the attribution comment (also the normalized comparison body):
  `179303385bda9d40637c52b26e6c8225694799efb2242bb66c4a4ef01762e6da`.
- License evidence at that revision: `yellowstone-grpc-proto/Cargo.toml`
  explicitly declares `Apache-2.0`; `yellowstone-grpc-proto/LICENSE_APACHE2`
  supplies the license. Its appendix includes `Copyright 2015 Grafana Labs`,
  retained in the third-party notices without assigning new ownership.
  The repository-root AGPL license is not the proto package's license.

The introduction commit does not record the download URL or original upstream
revision. The revision above is a verified matching source, **not a claim that
it was the original download revision**. Public file-history comparison found
no byte-identical unmodified copy; the removed Go option and blank line explain
the original local adaptation. The attribution prefix is a subsequent local
change. Exact historical download provenance remains unknown.

## `solana-storage.proto`

- Upstream: <https://github.com/BlockMachineHQ/agave>, path
  `storage-proto/proto/confirmed_block.proto`.
- Source revision: `3e516432e5d4029c16ee88c59a9bda02e997cb5a`, the workspace
  Agave pin in the introduction commit. The changelog records this copy.
- Verified byte-for-byte against that revision and current workspace pin
  `81df517003e157faf79b712424ba2c58550f4fd6` using local Git objects.
- Modification: filename only; schema bytes unchanged.
- Local SHA-256:
  `3254bb22dcc2beb907084fc8bb6a8cbf1a08377eec32bfbada73dcc8cf195161`.
- License: upstream root `LICENSE`, Apache-2.0.

## Rechecking

Fetch the named public source files at their immutable revisions. For Geyser,
remove exactly the byte sequence
`\noption go_package = "github.com/rpcpool/yellowstone-grpc/examples/golang/proto";\n`
once from the reference. Remove the first eight lines from the local file
(the seven `//` attribution lines and blank line), preserving all subsequent
bytes. The two resulting byte strings must match, with SHA-256
`179303385bda9d40637c52b26e6c8225694799efb2242bb66c4a4ef01762e6da`.
Hash the complete local file separately to check the current local hash above.
Compare `solana-storage.proto` directly without normalization.

Generated Rust from these schemas carries the same third-party obligations;
generation does not convert it to MIT.
