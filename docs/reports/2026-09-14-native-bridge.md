# Native bridge adapter — 2026-09-14

Local working-tree evidence on the native cutover branch, using production Agave
`54461e5b4249b019b07942d75a339608ce3ce740`. This assignment made no commits or
Agave edits. Concurrent working-tree changes are outside this report's scope.

## Adapter and coordination boundary

- New `lib/replay/src/native_bridge.rs` exposes
  `bank_snapshot(NativeBankProjection) -> Result<Arc<BankSnapshot>, BankError>`.
  The account reader owns `FrozenExternalAccountPin`; native load errors become
  `AccountReadError::Store`, and account metadata/data are copied without a live
  canonical fallback. Bridge account filtering preserves zero-lamport absence.
- `lib/bridge/src/bank.rs` adds `new_with_blockhash_validity`. Existing `new`
  delegates with its original exact-height window semantics, preserving callers.
- The only `native_driver.rs` edits are the projection type/construction area:
  `NativeBankRecency` wraps a private `Arc<Bank>`, and
  `NativeBankProjection::from_frozen` centralizes projection construction for
  `project_bank`. The wrapper calls native `is_blockhash_valid` and
  `get_blockhash_last_valid_block_height` directly. No native Bank handle escapes.
- Added only the `native_bridge` module line in replay's module list and the
  `bm-native-store` replay dev dependency (plus its generated lockfile edge).
- Bridge identity is slot/computed bank hash. Native BankId and protocol block ID
  remain driver identities. Genesis parent is represented as `None`; subsequent
  parents come directly from the projected Bank.

## Validation

- `cargo test -p bm-replay native_bridge --lib`: 2 passed. Real bm-native-store
  fixtures cover successful driver external-root projection, wrong identity
  refusal, serving after driver drop, exact account fields and metadata, absent
  accounts, tombstones, skipped slots, native hash expiration/unknown hashes,
  root persistence and preservation of old account/recency pins after root advance.
- `cargo test -p bm-bridge`: 29 passed (18 unit, 11 integration), including old
  constructor validity, publication/capture behavior and read-error propagation.
- `cargo test -p bm-replay native_driver --lib`: 9 passed, including existing
  no-external-pin and terminal projection refusals.
- `cargo clippy -p bm-replay -p bm-bridge --all-targets -- -D warnings`: passed.
- Scoped `rustfmt --edition 2024 --check --config skip_children=true` on the new
  adapter, projection file and bridge bank file: passed.

Initial strict Clippy rejected the callback field's complex type; a private type
alias fixed it. The initial driver-success fixture had no consensus stake and
correctly failed `ZeroTotalStake`; using the existing leader/stake genesis helper
fixed the fixture. The final commands above passed. Cargo also emitted the
existing proc-macro-error2 future-incompatibility notice.

## Limitations

The native callback retains the **whole frozen Bank**, including its native
resource references, until the serving snapshot drops. The account reader itself
uses only the read-only pin. This is exact recency without private queue access,
serialization or reconstructed ages, but it is not a lightweight detached recency
image or measured bounded-memory serving solution.

No live feed/commitment publication was wired by this assignment. Root account
write capture/fanout, clean checkpoint lifecycle integration and live/32-GB
acceptance remain separate work. Native read-error conversion is implemented;
the new external-store fixtures exercise successful reads and tombstones, not
injected native I/O failure. Existing bridge tests cover error-versus-absence
semantics. Validation was local and scoped, not a full workspace gate or soak.
