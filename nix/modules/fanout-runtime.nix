{
  config,
  jitoPackage,
  lib,
  pkgs,
  ...
}: let
  cfg = config.blockmachine.fanout;
  identityPath = config.sops.secrets.jito_identity.path;
  jitoSourceIps = import ../lib/jito-source-ips.nix;
  placeholder = pkgs.writeShellApplication {
    name = "bm-fanout";
    runtimeInputs = [pkgs.coreutils pkgs.util-linux];
    text = ''
      set -eu
      a=/var/lib/bm-fanout/snapshots/a
      b=/var/lib/bm-fanout/snapshots/b
      mountpoint -q "$a"
      mountpoint -q "$b"
      test "$(findmnt -n -o SOURCE --target "$a")" != "$(findmnt -n -o SOURCE --target "$b")"
      test -w "$a" -a -w "$b"
      printf '%s\n' "bm-fanout placeholder: snapshot behavior is deferred"
      exec sleep infinity
    '';
  };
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

    environment.systemPackages = [jitoPackage placeholder];
    systemd.tmpfiles.rules = [
      "d /var/lib/bm-fanout 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/snapshots 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/snapshots/a 0750 bm-fanout bm-fanout -"
      "d /var/lib/bm-fanout/snapshots/b 0750 bm-fanout bm-fanout -"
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

    systemd.services.bm-fanout = {
      description = "BlockMachine snapshot fanout placeholder";
      wantedBy = ["multi-user.target"];
      unitConfig.RequiresMountsFor = [
        "/var/lib/bm-fanout/snapshots/a"
        "/var/lib/bm-fanout/snapshots/b"
      ];
      serviceConfig = {
        Type = "simple";
        User = "bm-fanout";
        Group = "bm-fanout";
        ExecStart = "${placeholder}/bin/bm-fanout";
        Restart = "on-failure";
        RestartSec = "5s";
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectHome = true;
        ProtectSystem = "strict";
        ReadWritePaths = ["/var/lib/bm-fanout"];
        RestrictAddressFamilies = ["AF_UNIX"];
        IPAddressDeny = "any";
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
      '';
    networking.firewall.extraStopCommands =
      lib.concatMapStringsSep "\n" (ip: ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp -s ${ip} --dport 8000 -j nixos-fw-accept 2>/dev/null || true
      '')
      jitoSourceIps
      + ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s 159.195.75.212 --dport 8080 -j nixos-fw-accept 2>/dev/null || true
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p tcp -s 152.53.86.48 --dport 8080 -j nixos-fw-accept 2>/dev/null || true
      '';
  };
}
