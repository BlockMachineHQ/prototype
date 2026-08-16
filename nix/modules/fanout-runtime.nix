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
    "159.195.75.212:8001,152.53.86.48:8001,152.53.162.73:8002"
    "--src-bind-port"
    "8000"
    "--public-ip"
    "159.195.49.63"
  ];
in {
  options.blockmachine.fanout = {
    enable = lib.mkEnableOption "regional Jito ShredStream fanout";
    identitySecretFile = lib.mkOption {type = lib.types.path;};
  };

  config = lib.mkIf cfg.enable {
    users.groups = {
      jito-shredstream = {};
    };
    users.users = {
      jito-shredstream = {
        isSystemUser = true;
        group = "jito-shredstream";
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

    environment.systemPackages = [jitoPackage];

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

    networking.firewall.extraCommands =
      lib.concatMapStringsSep "\n" (ip: ''
        ${pkgs.iptables}/bin/iptables -I nixos-fw 1 -p udp -s ${ip} --dport 8000 -j nixos-fw-accept
      '')
      jitoSourceIps;
    networking.firewall.extraStopCommands =
      lib.concatMapStringsSep "\n" (ip: ''
        ${pkgs.iptables}/bin/iptables -D nixos-fw -p udp -s ${ip} --dport 8000 -j nixos-fw-accept 2>/dev/null || true
      '')
      jitoSourceIps;
  };
}
