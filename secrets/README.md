# Encrypted host secrets

Only SOPS-encrypted files belong in this directory. Never commit plaintext API
keys, identity keypairs, or rendered environment files.

`alloy.yaml` contains the Grafana Cloud write key and is encrypted to the operator
recovery key plus P1 and F1's preserved SSH host keys. Add a recipient and run `sops
updatekeys secrets/alloy.yaml` only when a host is explicitly admitted to this
repository-managed secret domain.

`solana-identity.yaml` contains the approved Jito/P1 bm Solana identity as the
`identity_json` scalar. sops-nix renders it only under `/run/secrets`,
group-readable by P1's bm user or F1's Jito user. Never render it into
the Nix store or a persistent host path.

`agave-identity-a1.yaml` contains A1's independent non-voting validator identity.
Its expected public key is
`8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv`.
It is encrypted only to the operator recovery key and A1's preserved SSH host
key, then rendered root:`agave` mode `0440`. It is never shared with P1, F1, or
D1, and A1 is not a recipient of the Grafana Cloud credential.

D1 is intentionally independent: it is not a SOPS recipient, its persistent
mode-0600 Solana identity must remain distinct from P1's, and it has no Alloy or
Grafana credential. Never synchronize this directory to D1.
