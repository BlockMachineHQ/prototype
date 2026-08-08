{
  config,
  jitoPackage,
  lib,
  pkgs,
  ...
}: let
  cfg = config.blockmachine.development;
  identityPath = config.sops.secrets.blockmachine_identity.path;
  jitoSourceIps = import ../lib/jito-source-ips.nix;
  bmCommand = lib.escapeShellArgs [
    cfg.bmBinary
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
    "${jitoPackage}/bin/jito-shredstream-proxy"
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
  options.blockmachine.development = {
    enable = lib.mkEnableOption "mutable BlockMachine development runtime";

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

    bmBinary = lib.mkOption {
      type = lib.types.str;
      default = "/var/cache/blockmachine/target/release/bm";
      description = "Mutable bm binary built on the development host.";
    };
  };

  config = lib.mkIf cfg.enable {
    users = {
      groups = {
        blockmachine-identity = {};
        jito-shredstream = {};
      };
      users = {
        bm.extraGroups = ["blockmachine-identity"];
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
      restartUnits = [
        "bm-dev.service"
        "jito-shredstream-proxy.service"
      ];
    };

    environment.systemPackages = [
      jitoPackage
      pkgs.rsync
    ];

    systemd.tmpfiles.rules = [
      "d /home/bm/blockmachine 0750 bm users -"
      "f /home/bm/blockmachine/.bm-s1-dev-root 0640 bm users - blockmachine-s1-development-root"
      "d /var/cache/blockmachine 0750 bm users -"
      "d /var/cache/blockmachine/cargo 0750 bm users -"
      "d /var/cache/blockmachine/target 0750 bm users -"
      "d /var/lib/blockmachine 0750 bm users -"
      "d /var/lib/blockmachine/ledger 0750 bm users -"
      "d /var/lib/blockmachine/snapshots 0750 bm users -"
      "d /var/lib/blockmachine/shreds 0750 bm users -"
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

    systemd.services.bm-dev = {
      description = "Mutable BlockMachine development replayer";
      wants = [
        "network-online.target"
        "jito-shredstream-proxy.service"
      ];
      after = [
        "network-online.target"
        "jito-shredstream-proxy.service"
      ];
      unitConfig.ConditionPathExists = cfg.bmBinary;
      environment.RUST_LOG = "info,solana_metrics=warn,solana_gossip::cluster_info=warn";
      serviceConfig = {
        Type = "simple";
        User = "bm";
        Group = "users";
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
