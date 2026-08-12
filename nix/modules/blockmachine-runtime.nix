{
  bmPackage,
  config,
  jitoPackage,
  lib,
  pkgs,
  ...
}: let
  cfg = config.blockmachine.runtime;
  identityPath = config.sops.secrets.blockmachine_identity.path;
  jitoSourceIps = import ../lib/jito-source-ips.nix;
  bmCommand = lib.escapeShellArgs [
    "${cfg.bmPackage}/bin/bm"
    "--identity"
    identityPath
    "--gossip-host"
    cfg.publicGossipAddress
    "--ingress"
    "jito"
    "--jito-bind"
    "127.0.0.1:8001"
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
    "127.0.0.1:9100"
  ];
  jitoCommand = lib.escapeShellArgs [
    "${cfg.jitoPackage}/bin/jito-shredstream-proxy"
    "shredstream"
    "--block-engine-url"
    "https://mainnet.block-engine.jito.wtf"
    "--auth-keypair"
    identityPath
    "--desired-regions"
    "frankfurt,amsterdam"
    "--dest-ip-ports"
    (lib.concatStringsSep "," cfg.jitoDestinations)
    "--src-bind-port"
    "8000"
    "--public-ip"
    cfg.publicIp
  ];
in {
  options.blockmachine.runtime = {
    enable = lib.mkEnableOption "BlockMachine bm and Jito runtime";

    allowBmStart = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = "Authorize bm to start; false also refuses manual systemd starts.";
    };

    publicIp = lib.mkOption {
      type = lib.types.str;
      description = "Public IPv4 address advertised to Jito.";
    };

    publicGossipAddress = lib.mkOption {
      type = lib.types.str;
      description = "Public IP:port advertised for Solana gossip.";
    };

    jitoDestinations = lib.mkOption {
      type = lib.types.nonEmptyListOf lib.types.str;
      default = ["127.0.0.1:8001"];
      description = "Static IP:port destinations receiving deduplicated Jito shreds.";
    };

    identitySecretFile = lib.mkOption {
      type = lib.types.path;
      description = "SOPS file containing the identity_json key.";
    };

    bmPackage = lib.mkOption {
      type = lib.types.package;
      default = bmPackage;
      defaultText = lib.literalExpression "bmPackage";
      description = "Exact bm package used by the service.";
    };

    jitoPackage = lib.mkOption {
      type = lib.types.package;
      default = jitoPackage;
      defaultText = lib.literalExpression "jitoPackage";
      description = "Exact Jito ShredStream proxy package used by the service.";
    };
  };

  config = lib.mkIf cfg.enable {
    users = {
      groups = {
        blockmachine-identity = {};
        bm-runtime = {};
        jito-shredstream = {};
      };
      users = {
        bm-runtime = {
          isSystemUser = true;
          group = "bm-runtime";
          extraGroups = ["blockmachine-identity"];
        };
        jito-shredstream = {
          isSystemUser = true;
          group = "jito-shredstream";
          extraGroups = ["blockmachine-identity"];
        };
      };
    };

    sops.secrets.blockmachine_identity = {
      sopsFile = cfg.identitySecretFile;
      key = "identity_json";
      owner = "root";
      group = "blockmachine-identity";
      mode = "0440";
      restartUnits =
        [
          "jito-shredstream-proxy.service"
        ]
        ++ lib.optionals cfg.allowBmStart ["bm.service"];
    };

    environment.systemPackages = [
      cfg.bmPackage
      cfg.jitoPackage
    ];

    systemd.tmpfiles.rules = [
      "d /var/lib/blockmachine 0750 bm-runtime bm-runtime -"
      "d /var/lib/blockmachine/ledger 0750 bm-runtime bm-runtime -"
      "d /var/lib/blockmachine/snapshots 0750 bm-runtime bm-runtime -"
    ];

    systemd.services.jito-shredstream-proxy = {
      description = "Jito ShredStream proxy";
      wantedBy = ["multi-user.target"];
      wants = ["network-online.target"];
      after = ["network-online.target"];
      path = [pkgs.iproute2];
      environment.RUST_LOG = "info";
      serviceConfig = {
        Type = "simple";
        User = "jito-shredstream";
        Group = "jito-shredstream";
        SupplementaryGroups = ["blockmachine-identity"];
        ExecStart = jitoCommand;
        Restart = "on-failure";
        RestartSec = "5s";
        RuntimeDirectory = "jito-shredstream-proxy";
        RuntimeDirectoryMode = "0750";
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectHome = true;
        ProtectSystem = "strict";
      };
    };

    systemd.services.bm = {
      description = "BlockMachine Solana replayer";
      wantedBy = lib.optionals cfg.allowBmStart ["multi-user.target"];
      wants = [
        "network-online.target"
        "jito-shredstream-proxy.service"
      ];
      after = [
        "network-online.target"
        "jito-shredstream-proxy.service"
      ];
      unitConfig.RefuseManualStart = !cfg.allowBmStart;
      environment.RUST_LOG = "info,solana_metrics=warn,solana_gossip::cluster_info=warn";
      serviceConfig = {
        Type = "simple";
        User = "bm-runtime";
        Group = "bm-runtime";
        SupplementaryGroups = ["blockmachine-identity"];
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
      extraCommands =
        lib.concatMapStringsSep "\n" (ip: ''
          ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p udp -s ${ip} --dport 8000 -j nixos-fw-accept
        '')
        jitoSourceIps;
      extraStopCommands =
        lib.concatMapStringsSep "\n" (ip: ''
          ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp -s ${ip} --dport 8000 -j nixos-fw-accept 2>/dev/null || true
        '')
        jitoSourceIps;
    };

    blockmachine.alloy.scrapeBm = true;
  };
}
