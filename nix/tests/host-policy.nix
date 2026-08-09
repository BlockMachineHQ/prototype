{
  lib,
  pkgs,
  p1,
  s1,
}: let
  p1Services = p1.config.systemd.services;
  s1Services = s1.config.systemd.services;
  expectedJitoSourceIps = [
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
  tests = {
    p1KeepsProductionRuntime = {
      expr = builtins.hasAttr "bm" p1Services && !(builtins.hasAttr "bm-dev" p1Services);
      expected = true;
    };
    p1KeepsProductionLabels = {
      expr = p1.config.blockmachine.alloy.environment;
      expected = "production";
    };
    p1UsesValidatedKernel = {
      expr = lib.hasPrefix "6.12." p1.config.boot.kernelPackages.kernel.version;
      expected = true;
    };
    p1KeepsUdpReceiveHeadroom = {
      expr = p1.config.boot.kernel.sysctl."net.core.rmem_max";
      expected = 134217728;
    };
    p1KeepsAuthorizedBootStart = {
      expr = p1Services.bm.wantedBy;
      expected = ["multi-user.target"];
    };
    p1KeepsRuntimeUdpPorts = {
      expr = p1.config.networking.firewall.allowedUDPPorts;
      expected = [
        8002
        9001
      ];
    };
    p1KeepsExactJitoSources = {
      expr = builtins.all (ip: lib.hasInfix "-s ${ip} --dport 8000" p1.config.networking.firewall.extraCommands) expectedJitoSourceIps;
      expected = true;
    };
    p1ForwardsJitoToLocalAndD1 = {
      expr = lib.hasInfix "--dest-ip-ports 127.0.0.1:8001,152.53.86.48:8001" p1Services.jito-shredstream-proxy.serviceConfig.ExecStart;
      expected = true;
    };
    s1HasOnlyDevelopmentRuntime = {
      expr = builtins.hasAttr "bm-dev" s1Services && !(builtins.hasAttr "bm" s1Services);
      expected = true;
    };
    s1DevelopmentRuntimeIsManual = {
      expr = s1Services.bm-dev.wantedBy or [];
      expected = [];
    };
    s1UsesMutableBinary = {
      expr = lib.hasPrefix "/var/cache/blockmachine/target/release/bm " s1Services.bm-dev.serviceConfig.ExecStart;
      expected = true;
    };
    s1HasStagingLabels = {
      expr = s1.config.blockmachine.alloy.environment;
      expected = "staging";
    };
    s1UsesValidatedKernel = {
      expr = lib.hasPrefix "6.12." s1.config.boot.kernelPackages.kernel.version;
      expected = true;
    };
    s1KeepsUdpReceiveDefault = {
      expr = s1.config.boot.kernel.sysctl."net.core.rmem_default";
      expected = 4194304;
    };
    s1UsesConfirmedDisk = {
      expr = s1.config.disko.devices.disk.system.device;
      expected = "/dev/vda";
    };
    s1HasNoSwap = {
      expr = s1.config.swapDevices;
      expected = [];
    };
    s1MatchesConfirmedMac = {
      expr = s1.config.systemd.network.networks."10-uplink".matchConfig.MACAddress;
      expected = "66:f2:1a:5c:39:d9";
    };
    s1MatchesConfirmedAddresses = {
      expr = s1.config.systemd.network.networks."10-uplink".address;
      expected = [
        "152.53.86.48/22"
        "2a0a:4cc0:c0:25ab:64f2:1aff:fe5c:39d9/64"
      ];
    };
    s1MatchesConfirmedGateways = {
      expr = map (route: route.Gateway) s1.config.systemd.network.networks."10-uplink".routes;
      expected = [
        "152.53.84.1"
        "fe80::1"
      ];
    };
    s1OpensOnlyRuntimeUdpPorts = {
      expr = s1.config.networking.firewall.allowedUDPPorts;
      expected = [
        8002
        9001
      ];
    };
    s1IdentityRestartsActiveConsumers = {
      expr = s1.config.sops.secrets.blockmachine_identity.restartUnits;
      expected = [
        "bm-dev.service"
        "jito-shredstream-proxy.service"
      ];
    };
  };
  failures = lib.runTests tests;
in
  assert lib.assertMsg (failures == []) (builtins.toJSON failures);
    pkgs.runCommand "blockmachine-host-policy" {} ''
      touch $out
    ''
