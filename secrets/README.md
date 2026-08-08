# Encrypted host secrets

Only SOPS-encrypted files belong in this directory. Never commit plaintext API
keys, identity keypairs, or rendered environment files.

`alloy.yaml` contains `gcloud_rw_api_key` and is encrypted to the operator key
plus every host that runs Alloy. Add a new host recipient and run `sops
updatekeys secrets/alloy.yaml` before commissioning that host.

`bm-eu-p1.yaml` contains P1's approved Solana identity as the `identity_json`
scalar. sops-nix renders it only under `/run/secrets`, group-readable by the
dedicated bm and Jito service users. bm and Jito share this identity; never
render it into the Nix store or a persistent host path.
