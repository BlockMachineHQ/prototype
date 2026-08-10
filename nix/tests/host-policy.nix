{
  lib,
  pkgs,
  p1,
}: let
  p1Services = p1.config.systemd.services;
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
  };
  failures = lib.runTests tests;
in
  assert lib.assertMsg (failures == []) (builtins.toJSON failures);
    pkgs.runCommand "blockmachine-host-policy" {} ''
      touch $out
    ''
