# Encrypted host secrets

Only SOPS-encrypted files belong in this directory. Never commit plaintext API
keys, identity keypairs, or rendered environment files.

`alloy.yaml` contains `gcloud_rw_api_key` and is encrypted to the operator key
plus every host that runs Alloy. Add a new host recipient and run `sops
updatekeys secrets/alloy.yaml` before commissioning that host.
