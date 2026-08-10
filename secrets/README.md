# Encrypted host secrets

Only SOPS-encrypted files belong in this directory. Never commit plaintext API
keys, identity keypairs, or rendered environment files.

`alloy.yaml` contains P1's `gcloud_rw_api_key` and is encrypted to the operator
recovery key plus P1's preserved SSH host key. Add a recipient and run `sops
updatekeys secrets/alloy.yaml` only when a host is explicitly admitted to this
repository-managed secret domain.

`solana-identity.yaml` contains P1's approved Solana identity as the
`identity_json` scalar. sops-nix renders it only under `/run/secrets`,
group-readable by P1's dedicated bm and Jito service users. Never render it into
the Nix store or a persistent host path.

D1 is intentionally independent: it is not a SOPS recipient, its persistent
mode-0600 Solana identity must remain distinct from P1's, and its manually
installed Alloy uses a separate root-only credential drop-in. Never synchronize
this directory to D1.
