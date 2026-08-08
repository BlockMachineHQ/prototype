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
  jitoSourceIps = [
    "74.118.140.240"
    "202.8.8.174"
    "64.130.42.228"
    "64.130.43.92"
    "64.130.55.26"
    "64.130.42.227"
    "64.130.43.19"
    "64.130.55.28"
    "63.254.166.12"
    "198.13.134.208"
    "198.13.134.231"
    "64.130.50.14"
    "198.13.137.137"
    "64.130.40.25"
    "64.130.47.93"
    "64.130.57.171"
    "64.130.40.23"
    "64.130.40.22"
    "64.130.40.21"
    "64.130.40.26"
    "64.130.40.24"
  ];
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
    "--shreds-dir"
    "/var/lib/blockmachine/shreds"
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
    "127.0.0.1:8001"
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
      "d /var/lib/blockmachine/shreds 0750 bm-runtime bm-runtime -"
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
