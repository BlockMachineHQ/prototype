# Test fixture provenance

## `noop_aligned.so`

This is an **Apache-2.0 Agave test ELF**, not an MIT-authored BlockMachine
program. It is retained unchanged.

- Source repository: <https://github.com/BlockMachineHQ/agave>.
- Source revision: `31086c97670a80e136342241085643028415ed89`.
- Source path: `programs/bpf_loader/test_elfs/out/noop_aligned.so`.
- Introduced here by `7dc8a76c88023f2f954fc5fc67d32cad87bb871d`.
  That commit and `bin/bm/src/boundary_test.rs` record the source as fork
  `31086c97`; local upstream Git resolves it to the full revision above.
- Size: 2,024 bytes.
- SHA-256: `1d42da5223112c262c1783d3f7cf10cb1eb4d734d452af1fa2188a5bb1b66802`.
- Verified byte-for-byte against that historical Git object and against
  workspace Agave revision `81df517003e157faf79b712424ba2c58550f4fd6`.
- License: Agave root `LICENSE`, Apache-2.0; see
  [license text](../../../../licenses/Apache-2.0.txt) and
  [third-party notices](../../../../THIRD_PARTY_NOTICES.md).

The fixture exercises loader deployment and migration tests. It was copied
as a prebuilt upstream fixture. This record does not claim that BlockMachine
rebuilt it or independently reproduced its compiler/toolchain provenance.
To recheck the copy, compare this file with `git show
31086c97670a80e136342241085643028415ed89:programs/bpf_loader/test_elfs/out/noop_aligned.so`
in the source repository and compute SHA-256 on both.
