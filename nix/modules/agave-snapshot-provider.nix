{
  agaveValidatorPackage,
  config,
  lib,
  pkgs,
  ...
}: let
  cfg = config.blockmachine.agaveSnapshotProvider;
  identityPath = config.sops.secrets.agave_identity.path;
  stateDir = "/var/lib/agave";
  ledgerDir = "${stateDir}/ledger";
  accountsDir = "${stateDir}/accounts";
  accountsIndexDir = "${stateDir}/accounts-index";
  snapshotsDir = "${stateDir}/snapshots";
  metricsDir = "${stateDir}/metrics";

  entrypoints = [
    "entrypoint.mainnet-beta.solana.com:8001"
    "entrypoint2.mainnet-beta.solana.com:8001"
    "entrypoint3.mainnet-beta.solana.com:8001"
    "entrypoint4.mainnet-beta.solana.com:8001"
    "entrypoint5.mainnet-beta.solana.com:8001"
  ];
  knownValidators = [
    "7Np41oeYqPefeNQEHSv1UDhYrehxin3NStELsSKCT4K2"
    "GdnSyH3YtwcxFvQrVVJMm1JhTS4QVX7MFsX56uJLUfiZ"
    "DE1bawNcRJB9rVm3buyMVfr8mBEoyyu73NBovf2oXJsJ"
    "CakcnaRDHka2gXyfbEd2d3xsvkJkqsLw2akB3zsN1D2S"
  ];
  repeatedArgs = flag: values: lib.concatMap (value: [flag value]) values;
  rpcAcceptRules =
    lib.concatMapStringsSep "\n" (source: ''
      ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p tcp -s ${source} --dport 8897 -j nixos-fw-accept
    '')
    cfg.rpcSourceIpv4s;
  rpcDeleteRules =
    lib.concatMapStringsSep "\n" (source: ''
      ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s ${source} --dport 8897 -j nixos-fw-accept 2>/dev/null || true
    '')
    cfg.rpcSourceIpv4s;
  agaveArgs =
    [
      "${cfg.package}/bin/agave-validator"
      "--identity"
      identityPath
      "--no-voting"
      "--no-xdp"
      "--no-port-check"
      "--bind-address"
      cfg.bindAddress
      "--gossip-port"
      "8001"
      "--dynamic-port-range"
      "8002-8032"
      "--public-tvu-address"
      "${cfg.bindAddress}:8002"
      "--tvu-receive-threads"
      "1"
      "--tvu-retransmit-threads"
      "1"
      "--ledger"
      ledgerDir
      "--accounts"
      accountsDir
      "--accounts-index-path"
      accountsIndexDir
      "--accounts-index-limit"
      "25GB"
      "--accounts-db-write-cache-limit"
      "2Gi"
      "--snapshots"
      snapshotsDir
      "--snapshot-interval-slots"
      "200"
      "--full-snapshot-interval-slots"
      "100000"
      "--maximum-full-snapshots-to-retain"
      "1"
      "--maximum-incremental-snapshots-to-retain"
      "2"
      "--snapshot-archive-format"
      "zstd"
      "--snapshot-zstd-compression-level"
      "1"
      "--limit-ledger-size"
      "50000000"
      "--disable-banking-trace"
      "--rpc-port"
      "8897"
      "--private-rpc"
      "--rpc-bind-address"
      cfg.bindAddress
      "--rpc-threads"
      "4"
      "--rpc-blocking-threads"
      "2"
      "--expected-genesis-hash"
      "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
      "--only-known-rpc"
      "--log"
      "-"
    ]
    ++ repeatedArgs "--entrypoint" entrypoints
    ++ repeatedArgs "--known-validator" knownValidators;
  agaveCommand = lib.escapeShellArgs agaveArgs;

  identityCheck = pkgs.writeShellApplication {
    name = "agave-identity-check";
    runtimeInputs = [pkgs.python3];
    text = ''
      python3 - ${lib.escapeShellArg identityPath} ${lib.escapeShellArg cfg.identityPubkey} <<'PY'
      import json
      import sys

      alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

      try:
          with open(sys.argv[1], encoding="utf-8") as identity_file:
              keypair = json.load(identity_file)
          if (
              not isinstance(keypair, list)
              or len(keypair) != 64
              or any(type(value) is not int or not 0 <= value <= 255 for value in keypair)
          ):
              raise ValueError("invalid keypair")
      except (OSError, ValueError, json.JSONDecodeError):
          print("Agave identity is unreadable or malformed", file=sys.stderr)
          sys.exit(1)

      public_key = bytes(keypair[32:])
      value = int.from_bytes(public_key, "big")
      encoded = ""
      while value:
          value, remainder = divmod(value, 58)
          encoded = alphabet[remainder] + encoded
      actual = alphabet[0] * (len(public_key) - len(public_key.lstrip(b"\0"))) + encoded

      if actual != sys.argv[2]:
          print(
              f"Agave identity mismatch: expected {sys.argv[2]}, decrypted {actual}",
              file=sys.stderr,
          )
          sys.exit(1)
      PY
    '';
  };

  freeSpaceCheck = pkgs.writeShellApplication {
    name = "agave-free-space-check";
    runtimeInputs = [pkgs.coreutils];
    text = ''
      available=$(df --block-size=1 --output=avail ${lib.escapeShellArg stateDir} | tail -n 1 | tr -d ' ')
      minimum=250000000000
      if (( available < minimum )); then
        printf 'agave requires at least %s bytes free; only %s available\n' "$minimum" "$available" >&2
        exit 1
      fi
    '';
  };

  metricsWriter = pkgs.writeShellApplication {
    name = "agave-textfile-metrics";
    runtimeInputs = [
      pkgs.coreutils
      pkgs.curl
      pkgs.findutils
      pkgs.gnused
      pkgs.jq
      pkgs.systemd
      pkgs.util-linux
    ];
    text = ''
            output_dir=${lib.escapeShellArg metricsDir}
            snapshots_dir=${lib.escapeShellArg snapshotsDir}
            rpc_url=${lib.escapeShellArg "http://${cfg.bindAddress}:8897"}
            output="$output_dir/agave.prom"

            exec 9>"$output_dir/.collector.lock"
            flock -n 9 || exit 0
            tmp=$(mktemp "$output_dir/.agave.prom.XXXXXX")
            trap 'rm -f -- "$tmp"' EXIT
            now=$(date +%s)

            service_up=0
            systemctl is-active --quiet agave-validator.service && service_up=1

            rpc_available=0
            rpc_health=0
            rpc_slots_behind=0
            if health_json=$(curl --fail --silent --show-error --max-time 4 \
              -H 'Content-Type: application/json' \
              --data '{"jsonrpc":"2.0","id":1,"method":"getHealth"}' "$rpc_url"); then
              rpc_available=1
              if jq -e '.result == "ok"' >/dev/null <<<"$health_json"; then
                rpc_health=1
              else
                rpc_slots_behind=$(jq -r \
                  'if (.error.data.numSlotsBehind | type) == "number" then .error.data.numSlotsBehind else 0 end' \
                  <<<"$health_json")
              fi
            fi

            rpc_slot=0
            if slot_json=$(curl --fail --silent --show-error --max-time 4 \
              -H 'Content-Type: application/json' \
              --data '{"jsonrpc":"2.0","id":1,"method":"getSlot"}' "$rpc_url"); then
              rpc_available=1
              rpc_slot=$(jq -r 'if (.result | type) == "number" then .result else 0 end' <<<"$slot_json")
            fi

            snapshot_rpc_available=0
            advertised_full_snapshot_slot=0
            advertised_incremental_snapshot_slot=0
            if snapshot_json=$(curl --fail --silent --show-error --max-time 4 \
              -H 'Content-Type: application/json' \
              --data '{"jsonrpc":"2.0","id":1,"method":"getHighestSnapshotSlot"}' "$rpc_url"); then
              if jq -e '(.result.full | type) == "number"' >/dev/null <<<"$snapshot_json"; then
                snapshot_rpc_available=1
                advertised_full_snapshot_slot=$(jq -r '.result.full' <<<"$snapshot_json")
                advertised_incremental_snapshot_slot=$(jq -r \
                  'if (.result.incremental | type) == "number" then .result.incremental else 0 end' \
                  <<<"$snapshot_json")
              fi
            fi

            snapshot_values() {
              local kind=$1
              local pattern line mtime size filename remainder slot base_slot=0
              if [[ "$kind" == full ]]; then
                pattern='snapshot-*.tar.zst'
              else
                pattern='incremental-snapshot-*.tar.zst'
              fi
              line=$(find "$snapshots_dir" -type f -name "$pattern" \
                -printf '%T@ %s %f\n' | sort -nr | sed -n '1p')
              if [[ -z "$line" ]]; then
                printf '0 0 0 0\n'
                return
              fi
              mtime=''${line%% *}
              remainder=''${line#* }
              size=''${remainder%% *}
              filename=''${remainder#* }
              mtime=''${mtime%.*}
              if [[ "$kind" == full ]]; then
                remainder=''${filename#snapshot-}
                slot=''${remainder%%-*}
              else
                remainder=''${filename#incremental-snapshot-}
                base_slot=''${remainder%%-*}
                remainder=''${remainder#*-}
                slot=''${remainder%%-*}
              fi
              printf '%s %s %s %s\n' "$slot" "$((now - mtime))" "$size" "$base_slot"
            }

            read -r full_slot full_age full_size _ < <(snapshot_values full)
            read -r incremental_slot incremental_age incremental_size incremental_base_slot \
              < <(snapshot_values incremental)

            full_count=0
            incremental_count=0
            temporary_files=0
            temporary_bytes=0
            directory_bytes=0
            while IFS= read -r -d $'\0' path; do
              if ! size=$(stat --format=%s "$path"); then
                continue
              fi
              directory_bytes=$((directory_bytes + size))
              filename=''${path##*/}
              case "$filename" in
                incremental-snapshot-*.tar.zst)
                  incremental_count=$((incremental_count + 1))
                  ;;
                snapshot-*.tar.zst)
                  full_count=$((full_count + 1))
                  ;;
                *)
                  temporary_files=$((temporary_files + 1))
                  temporary_bytes=$((temporary_bytes + size))
                  ;;
              esac
            done < <(find "$snapshots_dir" -type f -print0)

            available=$(df --block-size=1 --output=avail "$snapshots_dir" | tail -n 1 | tr -d ' ')

            cat >"$tmp" <<EOF
      # HELP bm_agave_service_up Whether agave-validator.service is active.
      # TYPE bm_agave_service_up gauge
      bm_agave_service_up $service_up
      # HELP bm_agave_rpc_available Whether A1's local JSON-RPC endpoint responds.
      # TYPE bm_agave_rpc_available gauge
      bm_agave_rpc_available $rpc_available
      # HELP bm_agave_rpc_health Whether Agave RPC health returns ok.
      # TYPE bm_agave_rpc_health gauge
      bm_agave_rpc_health $rpc_health
      # HELP bm_agave_rpc_slots_behind Slots behind reported by an unhealthy getHealth response.
      # TYPE bm_agave_rpc_slots_behind gauge
      bm_agave_rpc_slots_behind $rpc_slots_behind
      # HELP bm_agave_rpc_slot Current slot returned by Agave RPC.
      # TYPE bm_agave_rpc_slot gauge
      bm_agave_rpc_slot $rpc_slot
      # HELP bm_agave_snapshot_rpc_available Whether getHighestSnapshotSlot returns snapshot information.
      # TYPE bm_agave_snapshot_rpc_available gauge
      bm_agave_snapshot_rpc_available $snapshot_rpc_available
      # HELP bm_agave_advertised_full_snapshot_slot Highest full snapshot slot returned by getHighestSnapshotSlot.
      # TYPE bm_agave_advertised_full_snapshot_slot gauge
      bm_agave_advertised_full_snapshot_slot $advertised_full_snapshot_slot
      # HELP bm_agave_advertised_incremental_snapshot_slot Highest incremental snapshot slot returned by getHighestSnapshotSlot.
      # TYPE bm_agave_advertised_incremental_snapshot_slot gauge
      bm_agave_advertised_incremental_snapshot_slot $advertised_incremental_snapshot_slot
      # HELP bm_agave_full_snapshot_slot Latest full snapshot archive slot.
      # TYPE bm_agave_full_snapshot_slot gauge
      bm_agave_full_snapshot_slot $full_slot
      # HELP bm_agave_full_snapshot_age_seconds Latest full snapshot archive age.
      # TYPE bm_agave_full_snapshot_age_seconds gauge
      bm_agave_full_snapshot_age_seconds $full_age
      # HELP bm_agave_full_snapshot_size_bytes Latest full snapshot archive size.
      # TYPE bm_agave_full_snapshot_size_bytes gauge
      bm_agave_full_snapshot_size_bytes $full_size
      # HELP bm_agave_full_snapshot_count Number of retained full snapshot archives.
      # TYPE bm_agave_full_snapshot_count gauge
      bm_agave_full_snapshot_count $full_count
      # HELP bm_agave_incremental_snapshot_slot Latest incremental snapshot archive slot.
      # TYPE bm_agave_incremental_snapshot_slot gauge
      bm_agave_incremental_snapshot_slot $incremental_slot
      # HELP bm_agave_incremental_snapshot_base_slot Full snapshot slot referenced by the latest incremental archive.
      # TYPE bm_agave_incremental_snapshot_base_slot gauge
      bm_agave_incremental_snapshot_base_slot $incremental_base_slot
      # HELP bm_agave_incremental_snapshot_age_seconds Latest incremental snapshot archive age.
      # TYPE bm_agave_incremental_snapshot_age_seconds gauge
      bm_agave_incremental_snapshot_age_seconds $incremental_age
      # HELP bm_agave_incremental_snapshot_size_bytes Latest incremental snapshot archive size.
      # TYPE bm_agave_incremental_snapshot_size_bytes gauge
      bm_agave_incremental_snapshot_size_bytes $incremental_size
      # HELP bm_agave_incremental_snapshot_count Number of retained incremental snapshot archives.
      # TYPE bm_agave_incremental_snapshot_count gauge
      bm_agave_incremental_snapshot_count $incremental_count
      # HELP bm_agave_snapshot_temporary_files Non-final regular files under the snapshot directory, including bank snapshot work.
      # TYPE bm_agave_snapshot_temporary_files gauge
      bm_agave_snapshot_temporary_files $temporary_files
      # HELP bm_agave_snapshot_temporary_bytes Bytes in non-final regular files under the snapshot directory, including bank snapshot work.
      # TYPE bm_agave_snapshot_temporary_bytes gauge
      bm_agave_snapshot_temporary_bytes $temporary_bytes
      # HELP bm_agave_snapshot_directory_bytes Bytes in all regular files under the snapshot directory.
      # TYPE bm_agave_snapshot_directory_bytes gauge
      bm_agave_snapshot_directory_bytes $directory_bytes
      # HELP bm_agave_snapshot_filesystem_available_bytes Available bytes on the snapshot filesystem.
      # TYPE bm_agave_snapshot_filesystem_available_bytes gauge
      bm_agave_snapshot_filesystem_available_bytes $available
      # HELP bm_agave_metrics_collector_timestamp_seconds Last successful collection time.
      # TYPE bm_agave_metrics_collector_timestamp_seconds gauge
      bm_agave_metrics_collector_timestamp_seconds $now
      EOF
            chmod 0644 "$tmp"
            mv -f -- "$tmp" "$output"
            trap - EXIT
    '';
  };
in {
  options.blockmachine.agaveSnapshotProvider = {
    enable = lib.mkEnableOption "Agave snapshot provider";
    allowStart = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Authorize Agave to join the boot target and permit manual starts.";
    };
    bindAddress = lib.mkOption {type = lib.types.str;};
    identitySecretFile = lib.mkOption {type = lib.types.path;};
    identityPubkey = lib.mkOption {
      type = lib.types.str;
      description = "Expected public key of the encrypted validator identity.";
    };
    package = lib.mkOption {
      type = lib.types.package;
      default = agaveValidatorPackage;
      defaultText = lib.literalExpression "agaveValidatorPackage";
    };
    shredSourceIpv4 = lib.mkOption {type = lib.types.str;};
    rpcSourceIpv4s = lib.mkOption {type = lib.types.listOf lib.types.str;};
    metricsSourceIpv4 = lib.mkOption {type = lib.types.str;};
  };

  config = lib.mkIf cfg.enable {
    users.groups.agave = {};
    users.users.agave = {
      isSystemUser = true;
      group = "agave";
      home = stateDir;
    };

    sops.secrets.agave_identity = {
      sopsFile = cfg.identitySecretFile;
      key = "identity_json";
      owner = "root";
      group = "agave";
      mode = "0440";
      restartUnits = lib.optionals cfg.allowStart ["agave-validator.service"];
    };

    environment.systemPackages = [cfg.package];
    systemd.tmpfiles.rules = [
      "d ${stateDir} 0750 agave agave -"
      "d ${ledgerDir} 0750 agave agave -"
      "d ${accountsDir} 0750 agave agave -"
      "d ${accountsIndexDir} 0750 agave agave -"
      "d ${snapshotsDir} 0750 agave agave -"
      "d ${metricsDir} 0750 agave agave -"
    ];

    systemd.services.agave-validator = {
      description = "Agave mainnet snapshot provider";
      wantedBy = lib.optionals cfg.allowStart ["multi-user.target"];
      wants = ["network-online.target"];
      after = ["network-online.target"];
      unitConfig = {
        RefuseManualStart = !cfg.allowStart;
        StartLimitIntervalSec = "1h";
        StartLimitBurst = 3;
      };
      environment.RUST_LOG = "info";
      serviceConfig = {
        Type = "simple";
        User = "agave";
        Group = "agave";
        ExecStartPre = [
          "${identityCheck}/bin/agave-identity-check"
          "${freeSpaceCheck}/bin/agave-free-space-check"
        ];
        ExecStart = agaveCommand;
        ExecStop = "${cfg.package}/bin/agave-validator --ledger ${ledgerDir} exit --force";
        Restart = "on-failure";
        RestartSec = "30s";
        KillSignal = "SIGINT";
        TimeoutStopSec = "15min";
        LimitNOFILE = 1000000;
        LimitMEMLOCK = 2000000000;
        TasksMax = "infinity";
        UMask = "0027";
        AmbientCapabilities = "";
        CapabilityBoundingSet = "";
        LockPersonality = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectSystem = "strict";
        ReadWritePaths = [stateDir];
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictRealtime = true;
      };
    };

    services.prometheus.exporters.node = {
      enable = true;
      listenAddress = cfg.bindAddress;
      port = 9100;
      openFirewall = false;
      enabledCollectors = [
        "systemd"
        "textfile"
      ];
      extraFlags = ["--collector.textfile.directory=${metricsDir}"];
    };
    users.users.node-exporter.extraGroups = ["agave"];

    systemd.services.agave-textfile-metrics = {
      description = "Publish Agave snapshot-provider metrics";
      wants = ["network-online.target"];
      after = ["network-online.target"];
      serviceConfig = {
        Type = "oneshot";
        User = "agave";
        Group = "agave";
        ExecStart = "${metricsWriter}/bin/agave-textfile-metrics";
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectHome = true;
        ProtectSystem = "strict";
        ReadWritePaths = [metricsDir];
      };
    };
    systemd.timers.agave-textfile-metrics = {
      description = "Collect Agave snapshot-provider metrics";
      wantedBy = ["timers.target"];
      timerConfig = {
        OnBootSec = "30s";
        OnUnitActiveSec = "30s";
        AccuracySec = "1s";
        Unit = "agave-textfile-metrics.service";
      };
    };

    networking.firewall = {
      allowedUDPPorts = [8001];
      extraCommands = ''
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p udp -s ${cfg.shredSourceIpv4} --dport 8002 -j nixos-fw-accept
        ${rpcAcceptRules}
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p tcp -s ${cfg.metricsSourceIpv4} --dport 9100 -j nixos-fw-accept
      '';
      extraStopCommands = ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp -s ${cfg.shredSourceIpv4} --dport 8002 -j nixos-fw-accept 2>/dev/null || true
        ${rpcDeleteRules}
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s ${cfg.metricsSourceIpv4} --dport 9100 -j nixos-fw-accept 2>/dev/null || true
      '';
    };
  };
}
