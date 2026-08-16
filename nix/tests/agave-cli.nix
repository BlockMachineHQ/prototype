{
  agaveCommand,
  agaveValidator,
  pkgs,
}:
pkgs.runCommand "agave-validator-cli-policy" {
  nativeBuildInputs = [
    agaveValidator
    pkgs.openssl
  ];
} ''
  version=$(agave-validator --version)
  printf '%s\n' "$version" | grep -F 'agave-validator 4.2.1'

  SOLANA_NO_HIDDEN_CLI_ARGS=1 agave-validator --help > help.txt
  for flag in \
    --accounts-db-write-cache-limit \
    --accounts-index-limit \
    --disable-banking-trace \
    --dynamic-port-range \
    --maximum-full-snapshots-to-retain \
    --maximum-incremental-snapshots-to-retain \
    --no-port-check \
    --no-xdp \
    --public-tvu-address \
    --rpc-blocking-threads \
    --rpc-threads \
    --snapshot-interval-slots \
    --snapshot-zstd-compression-level \
    --tvu-retransmit-threads
  do
    grep -F -- "$flag" help.txt
  done

  openssl genpkey -algorithm Ed25519 -outform DER -out identity.der
  openssl pkey -in identity.der -inform DER -pubout -outform DER -out identity.pub.der
  {
    tail -c 32 identity.der
    tail -c 32 identity.pub.der
  } > identity.bin
  bytes=$(od -An -v -t u1 identity.bin | tr -s '[:space:]' ',' | sed 's/^,//; s/,$//')
  printf '[%s]\n' "$bytes" > identity.json

  set +e
  configured_output=$(timeout 20 ${builtins.replaceStrings ["/run/secrets/agave_identity"] ["$TMPDIR/identity.json"] agaveCommand} 2>&1)
  configured_status=$?
  set -e
  printf '%s\n' "$configured_output"
  test "$configured_status" -ne 0
  test "$configured_status" -ne 124
  if printf '%s\n' "$configured_output" | grep -Eiq 'unexpected argument|unknown argument|unrecognized option'; then
    exit 1
  fi

  touch "$out"
''
