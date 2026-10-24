# Third-party notices and release status

Original BlockMachine contributions are MIT licensed under [LICENSE](LICENSE),
using `Copyright (c) 2026 BlockMachine contributors`. That grant does not
relicense copied or adapted third-party material. Original copyright holders
retain their rights. The following Apache-2.0 material remains Apache-2.0.

Cargo packages containing both original MIT material and Apache-2.0 material
use `MIT AND Apache-2.0`, not `MIT OR Apache-2.0`: recipients must satisfy both
licenses for their respective portions. Workspace MIT inheritance is used for
packages where this review identified no copied third-party source. Dependency
licenses remain independent of these package declarations.

## Agave / Solana

Sources: <https://github.com/anza-xyz/agave>, its Solana ancestry, and the
<https://github.com/BlockMachineHQ/agave> fork. License: **Apache-2.0**.
[licenses/Apache-2.0.txt](licenses/Apache-2.0.txt) reproduces the fork's root
`LICENSE` at workspace pin `81df517003e157faf79b712424ba2c58550f4fd6`.
No `NOTICE`-named file was found in that revision's tracked tree.

Known retained copies and adaptations include:

| Local material | Source / evidence |
| --- | --- |
| `lib/parity/src/vendored/tower_selection.rs` | Adapted `core/src/consensus.rs` and `core/src/consensus/progress_map.rs`, original fork revision `3e516432e5d4029c16ee88c59a9bda02e997cb5a`; file header, `lib/parity/SOURCE_MANIFEST.txt` and `lib/parity/DEPENDENCIES.md` document source identities and changes. |
| `lib/snapshot/src/status_codec.rs` | Header explicitly identifies the Apache-2.0 Agave status-cache wire adaptation. |
| `lib/shred/src/repair_eligibility.rs`, `lib/shred/src/vote_tally.rs` | Agave repair timing and vote stake tracking; source comments identify the adaptations. |
| Portions of `lib/replay/` and `bin/bm/` | Agave-derived replay, consensus, fee/feature/migration and snapshot adapters; existing source comments and history describe cuts and adaptations. Some former copies now call shared upstream implementations. This entry does not imply every file is copied. |
| `fanout/stream/proto/solana-storage.proto` | Byte-identical renamed `storage-proto/proto/confirmed_block.proto`; [provenance](fanout/stream/proto/PROVENANCE.md). |
| `bin/bm/tests/fixtures/noop_aligned.so` | Unmodified upstream prebuilt test ELF; [provenance](bin/bm/tests/fixtures/PROVENANCE.md). |

### Solana SDK account serialization helper

`lib/replay/src/driver.rs::serialize_stake_state_in_place` retains the body of
`solana-account 4.3.1::shared_serialize_data`, under **Apache-2.0**:

- Repository: <https://github.com/anza-xyz/solana-sdk>.
- Revision: `b1bd2cd23ec518f022cc926df2e8343392f50a01`.
- Source: `account/src/lib.rs`, lines 361–369 (`shared_serialize_data`).
- Evidence: the cached published `solana-account-4.3.1/.cargo_vcs_info.json`
  records that revision and `path_in_vcs = "account"`; its normalized
  `Cargo.toml` declares `license = "Apache-2.0"` and the repository above.
  Its authors field is `Anza Maintainers <maintainers@anza.xyz>`; this is
  package authorship metadata, not an inferred copyright assignment.
- The complete cached `src/lib.rs` matches the public source at that revision
  byte-for-byte, SHA-256
  `725fd64a3e705b9d3d35c941442f37a388165ced9f19d96e3a42d3b5953d24a0`.
- Local adaptation: rename the function and specialize generic parameters
  `U: WritableAccount` and `T: serde::Serialize` to `AccountSharedData` and
  `StakeStateV2`; omit the upstream `#[cfg(feature = "bincode")]` gate.
  The size-check and serialization body is unchanged. The existing local
  documentation identifies the copied implementation and reason for adapting it.
- The SDK root `LICENSE` at that revision contains Apache-2.0 terms and the
  standard unfilled `Copyright [yyyy] [name of copyright owner]` application
  template, not a specific copyright notice. The inspected source file has
  no additional copyright notice. Apache terms are supplied in
  [licenses/Apache-2.0.txt](licenses/Apache-2.0.txt); that file is the Agave
  formatting of the terms, not a byte-for-byte copy of the SDK license file.

This helper is excluded from the MIT-only grant. Its source/license attribution
is established; this does not establish every other retained source boundary.

## Yellowstone Geyser protobuf

`fanout/stream/proto/geyser.proto` is an adaptation of
`rpcpool/yellowstone-grpc`'s `yellowstone-grpc-proto/proto/geyser.proto`.
The proto package explicitly declares **Apache-2.0** at verified matching
revision `51e5a325f1be01633cdedbbae468445c1d07a78c`; its root repository's AGPL
license is not used to override that package-specific grant.
See [provenance and the complete local delta](fanout/stream/proto/PROVENANCE.md).

The upstream package's `LICENSE_APACHE2` appendix contains the following
notice, retained verbatim (it is not a newly inferred ownership attribution):

> Copyright 2015 Grafana Labs
>
> Licensed under the Apache License, Version 2.0 (the "License");
> you may not use this file except in compliance with the License.
> You may obtain a copy of the License at
>
> http://www.apache.org/licenses/LICENSE-2.0
>
> Unless required by applicable law or agreed to in writing, software
> distributed under the License is distributed on an "AS IS" BASIS,
> WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
> See the License for the specific language governing permissions and
> limitations under the License.

The complete Apache license terms are in `licenses/Apache-2.0.txt`.

## Source-release review status

The concrete Geyser change notice is now in the schema itself, with updated
hashes and comparison instructions in its provenance document. The account
serialization helper's exact source, license and adaptation are recorded above.

**Remaining source-release blocker: complete the retained-source attribution
audit.** The inventory above identifies known material, but does not establish
an exhaustive per-file boundary across Agave/Solana adaptations. Inspect other
retained source against its historical upstream revision, retain applicable
copyright notices and ensure every modified upstream file carries the
prominent change notice required by Apache-2.0 section 4(b). This scoped
packaging review does not claim exhaustive redistribution clearance.

The precise original download revision of `geyser.proto` is not recorded in
local history. A public Apache-licensed matching source with the complete
local delta has been verified; the provenance document distinguishes that
evidence from an unproven historical download claim. The fixture's upstream
binary identity is verified; compiler reproducibility is not claimed.

## Future binary or dependency-vendoring distributions

No binary is being published by this source-release packaging change.
Distribution-specific dependency notice assembly is a requirement for a future
binary or vendored-dependency artifact, **not an outstanding task for this
source-only release**. `Cargo.lock` pins dependencies but is not a license
inventory. Before distributing those artifacts, inventory the actual resolved
build (including native/transitive components), preserve required licenses and
notices, and include them with the artifact. This file does not claim that all
dependencies are MIT or Apache-2.0.
