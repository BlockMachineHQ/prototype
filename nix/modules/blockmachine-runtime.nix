{
  bmPackage,
  config,
  lib,
  pkgs,
  ...
}: let
  cfg = config.blockmachine.runtime;
  identityPath = config.sops.secrets.blockmachine_identity.path;
  bmCommand = lib.escapeShellArgs ([
      "${cfg.bmPackage}/bin/bm"
      "--identity"
      identityPath
      "--gossip-host"
      cfg.publicGossipAddress
      "--ingress"
      "jito"
      "--jito-bind"
      cfg.jitoBindAddress
      "--ledger-dir"
      "/var/lib/blockmachine/ledger"
      "--snapshot-archives-dir"
      "/var/lib/blockmachine/snapshots"
      "--shred-memory-bytes"
      "2147483648"
      "--shred-max-slots"
      "1024"
      "--shred-max-fec-sets"
      "65536"
      "--shred-max-shreds"
      "1048576"
      "--shred-max-conflicts"
      "1024"
      "--repair-channel-shreds"
      "32768"
      "--repair-port"
      "9001"
      "--read-cache-bytes"
      "4294967296"
      "--metrics-bind"
      cfg.metricsBindAddress
    ]
    ++ lib.optionals cfg.freshSnapshot ["--fresh-snapshot"]
    ++ lib.concatMap (peer: ["--snapshot-peer" peer]) cfg.snapshotPeers
    ++ lib.optionals cfg.snapshotPeerOnly ["--snapshot-peer-only"]);
in {
  options.blockmachine.runtime = {
    enable = lib.mkEnableOption "BlockMachine bm and Jito runtime";

    allowBmStart = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Authorize bm to start; false also refuses manual systemd starts.";
    };

    publicGossipAddress = lib.mkOption {
      type = lib.types.str;
      description = "Public IP:port advertised for Solana gossip.";
    };

    jitoBindAddress = lib.mkOption {
      type = lib.types.str;
      description = "Address on which bm receives Jito shreds.";
    };

    metricsBindAddress = lib.mkOption {
      type = lib.types.str;
      description = "Address on which bm exposes Prometheus metrics.";
    };

    identitySecretFile = lib.mkOption {
      type = lib.types.path;
      description = "SOPS file containing the identity_json key.";
    };

    snapshotPeers = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [];
      description = "Explicit snapshot HTTP base URLs.";
    };

    snapshotPeerOnly = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Restrict snapshot qualification to configured peers.";
    };

    freshSnapshot = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Force one fresh network snapshot acquisition.";
    };

    bmPackage = lib.mkOption {
      type = lib.types.package;
      default = bmPackage;
      defaultText = lib.literalExpression "bmPackage";
      description = "Exact bm package used by the service.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = !cfg.snapshotPeerOnly || cfg.snapshotPeers != [];
        message = "snapshotPeerOnly requires at least one snapshotPeers entry";
      }
    ];
    users = {
      groups = {
        bm-runtime = {};
      };
      users = {
        bm-runtime = {
          isSystemUser = true;
          group = "bm-runtime";
        };
      };
    };

    sops.secrets.blockmachine_identity = {
      sopsFile = cfg.identitySecretFile;
      key = "identity_json";
      owner = "root";
      group = "bm-runtime";
      mode = "0440";
      restartUnits = lib.optionals cfg.allowBmStart ["bm.service"];
    };

    environment.systemPackages = [
      cfg.bmPackage
    ];

    systemd.tmpfiles.rules = [
      "d /var/lib/blockmachine 0750 bm-runtime bm-runtime -"
      "d /var/lib/blockmachine/ledger 0750 bm-runtime bm-runtime -"
      "d /var/lib/blockmachine/snapshots 0750 bm-runtime bm-runtime -"
    ];

    systemd.services.bm = {
      description = "BlockMachine Solana replayer";
      wantedBy = lib.optionals cfg.allowBmStart ["multi-user.target"];
      wants = [
        "network-online.target"
      ];
      after = [
        "network-online.target"
      ];
      unitConfig.RefuseManualStart = !cfg.allowBmStart;
      environment.RUST_LOG = "info,solana_metrics=warn,solana_gossip::cluster_info=warn";
      serviceConfig = {
        Type = "simple";
        User = "bm-runtime";
        Group = "bm-runtime";
        ExecStart = bmCommand;
        Restart = "no";
        KillSignal = "SIGINT";
        TimeoutStopSec = "10min";
        LimitNOFILE = 1048576;
        TasksMax = "infinity";
        NoNewPrivileges = true;
        PrivateTmp = true;
        ProtectHome = true;
        ProtectSystem = "strict";
        ReadWritePaths = ["/var/lib/blockmachine"];
      };
    };

    networking.firewall = {
      allowedUDPPorts = [
        8002
        9001
      ];
      extraCommands = ''
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p udp -s 159.195.49.63 --dport 8001 -j nixos-fw-accept
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p tcp -s 159.195.49.63 --dport 9100 -j nixos-fw-accept
      '';
      extraStopCommands = ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp -s 159.195.49.63 --dport 8001 -j nixos-fw-accept 2>/dev/null || true
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s 159.195.49.63 --dport 9100 -j nixos-fw-accept 2>/dev/null || true
      '';
    };
  };
}
