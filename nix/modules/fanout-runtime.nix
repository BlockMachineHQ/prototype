{
  bmPackage,
  config,
  jitoPackage,
  lib,
  pkgs,
  ...
}: let
  cfg = config.blockmachine.fanout;
  identityPath = config.sops.secrets.jito_identity.path;
  jitoSourceIps = import ../lib/jito-source-ips.nix;
  snapCommand = lib.escapeShellArgs [
    "${cfg.bmPackage}/bin/bm-snap"
    "--identity"
    "/var/lib/bm-fanout/identity.json"
    "--gossip-host"
    cfg.publicGossipAddress
    "--generation-a"
    "/var/lib/bm-fanout/snapshots/a"
    "--generation-b"
    "/var/lib/bm-fanout/snapshots/b"
    "--state-dir"
    "/var/lib/bm-fanout/state"
    "--http-bind"
    cfg.httpBindAddress
    "--metrics-bind"
    cfg.metricsBindAddress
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
    "159.195.75.212:8001,152.53.86.48:8001"
    "--src-bind-port"
    "8000"
    "--public-ip"
    "159.195.49.63"
  ];
in {
  options.blockmachine.fanout = {
    enable = lib.mkEnableOption "regional Jito and snapshot fanout";
    identitySecretFile = lib.mkOption {type = lib.types.path;};
    bmPackage = lib.mkOption {
      type = lib.types.package;
      default = bmPackage;
      defaultText = lib.literalExpression "bmPackage";
      description = "Exact package providing bm-snap.";
    };
    publicGossipAddress = lib.mkOption {
      type = lib.types.str;
      default = "159.195.49.63:8002";
    };
    httpBindAddress = lib.mkOption {
      type = lib.types.str;
      default = "159.195.49.63:8080";
    };
    metricsBindAddress = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:9101";
    };
  };

  config = lib.mkIf cfg.enable {
    users.groups = {
      jito-shredstream = {};
      bm-fanout = {};
    };
    users.users = {
      jito-shredstream = {
        isSystemUser = true;
        group = "jito-shredstream";
      };
      bm-fanout = {
        isSystemUser = true;
        group = "bm-fanout";
      };
    };

    sops.secrets.jito_identity = {
      sopsFile = cfg.identitySecretFile;
      key = "identity_json";
      owner = "root";
      group = "jito-shredstream";
      mode = "0440";
      restartUnits = ["jito-shredstream-proxy.service"];
    };

    environment.systemPackages = [jitoPackage cfg.bmPackage];
    systemd.tmpfiles.rules = [
      "d /var/lib/bm-fanout 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/snapshots 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/snapshots/a 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/snapshots/b 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/state 0750 bm-fanout bm-fanout -"
    ];

    systemd.services.jito-shredstream-proxy = {
      description = "Jito ShredStream regional fanout";
      wantedBy = ["multi-user.target"];
      wants = ["network-online.target"];
      after = ["network-online.target"];
      path = [pkgs.iproute2];
      environment.RUST_LOG = "info";
      serviceConfig = {
        Type = "simple";
        User = "jito-shredstream";
        Group = "jito-shredstream";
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

    systemd.services.bm-snap = {
      description = "BlockMachine snapshot cache";
      wantedBy = ["multi-user.target"];
      wants = ["network-online.target"];
      after = ["network-online.target"];
      unitConfig.RequiresMountsFor = [
        "/var/lib/bm-fanout/snapshots/a"
        "/var/lib/bm-fanout/snapshots/b"
      ];
      environment.BM_SNAP_QUALIFICATION_RETRY = "1800";
      serviceConfig = {
        Type = "simple";
        User = "bm-fanout";
        Group = "bm-fanout";
        ExecStart = snapCommand;
        Restart = "on-failure";
        RestartSec = "5s";
        KillSignal = "SIGINT";
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectHome = true;
        ProtectSystem = "strict";
        ReadWritePaths = ["/var/lib/bm-fanout"];
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        LimitNOFILE = 1048576;
      };
    };

    networking.firewall.extraCommands =
      lib.concatMapStringsSep "\n" (ip: ''
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p udp -s ${ip} --dport 8000 -j nixos-fw-accept
      '')
      jitoSourceIps
      + ''
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p tcp -s 159.195.75.212 --dport 8080 -j nixos-fw-accept
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p tcp -s 152.53.86.48 --dport 8080 -j nixos-fw-accept
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p udp --dport 8002 -j nixos-fw-accept
      '';
    networking.firewall.extraStopCommands =
      lib.concatMapStringsSep "\n" (ip: ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp -s ${ip} --dport 8000 -j nixos-fw-accept 2>/dev/null || true
      '')
      jitoSourceIps
      + ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s 159.195.75.212 --dport 8080 -j nixos-fw-accept 2>/dev/null || true
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s 152.53.86.48 --dport 8080 -j nixos-fw-accept 2>/dev/null || true
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp --dport 8002 -j nixos-fw-accept 2>/dev/null || true
      '';
  };
}
