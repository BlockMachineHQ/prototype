{
  f1,
  lib,
  pkgs,
  p1,
}: let
  f1Config = f1.config;
  f1Services = f1Config.systemd.services;
  p1Config = p1.config;
  p1Services = p1Config.systemd.services;
  expectedJitoSourceIps = import ../lib/jito-source-ips.nix;
  f1Firewall = f1Config.networking.firewall.extraCommands;
  p1Firewall = p1Config.networking.firewall.extraCommands;
  tests = {
    onlyP1RunsBm = {
      expr = builtins.hasAttr "bm" p1Services && !(builtins.hasAttr "bm" f1Services);
      expected = true;
    };
    onlyF1RunsJito = {
      expr = builtins.hasAttr "jito-shredstream-proxy" f1Services && !(builtins.hasAttr "jito-shredstream-proxy" p1Services);
      expected = true;
    };
    f1DoesNotRunSnapshotCache = {
      expr = !(builtins.hasAttr "bm-snap" f1Services);
      expected = true;
    };
    f1UsesUefi = {
      expr = f1Config.boot.loader.systemd-boot.enable && f1Config.boot.loader.efi.canTouchEfiVariables;
      expected = true;
    };
    f1UsesStableSystemDisk = {
      expr = f1Config.disko.devices.disk.system.device;
      expected = "/dev/disk/by-path/virtio-pci-0000:00:10.0";
    };
    f1HasNoSwap = {
      expr = f1Config.swapDevices;
      expected = [];
    };
    f1HasNoSnapshotMounts = {
      expr =
        !(f1Config.fileSystems ? "/var/lib/bm-fanout/snapshots/a")
        && !(f1Config.fileSystems ? "/var/lib/bm-fanout/snapshots/b");
      expected = true;
    };
    f1JitoOwnsOnlyIdentitySecret = {
      expr =
        f1Config.sops.secrets.jito_identity.group
        == "jito-shredstream"
        && f1Config.sops.secrets.jito_identity.mode == "0440"
        && !(builtins.hasAttr "bm-fanout" f1Config.users.users);
      expected = true;
    };
    f1JitoForwardsToP1AndD1 = {
      expr = lib.hasInfix "--dest-ip-ports 159.195.75.212:8001,152.53.86.48:8001" f1Services.jito-shredstream-proxy.serviceConfig.ExecStart;
      expected = true;
    };
    f1AcceptsExactJitoSources = {
      expr = builtins.all (ip: lib.hasInfix "-s ${ip} --dport 8000" f1Firewall) expectedJitoSourceIps;
      expected = true;
    };
    f1ExposesNoSnapshotPorts = {
      expr =
        !(lib.hasInfix "--dport 8080" f1Firewall)
        && !(lib.hasInfix "--dport 8002" f1Firewall)
        && !(builtins.elem 8080 f1Config.networking.firewall.allowedTCPPorts);
      expected = true;
    };
    f1ScrapesP1AndD1 = {
      expr = f1Config.blockmachine.alloy.scrapeTargets;
      expected = [
        {
          address = "159.195.75.212:9100";
          instance = "bm-eu-p1";
          environment = "production";
        }
        {
          address = "152.53.86.48:9100";
          instance = "bm-eu-d1";
          environment = "development";
        }
      ];
    };
    p1DoesNotScrapeBm = {
      expr = p1Config.blockmachine.alloy.scrapeTargets;
      expected = [];
    };
    p1BindsJitoAndMetricsPublicly = {
      expr =
        lib.hasInfix "--jito-bind 159.195.75.212:8001" p1Services.bm.serviceConfig.ExecStart
        && lib.hasInfix "--metrics-bind 159.195.75.212:9100" p1Services.bm.serviceConfig.ExecStart;
      expected = true;
    };
    p1UsesGossipSnapshotDiscoveryByDefault = {
      expr = !(lib.hasInfix "--snapshot-peer" p1Services.bm.serviceConfig.ExecStart);
      expected = true;
    };
    p1TrustsOnlyF1ForJitoAndMetrics = {
      expr =
        lib.hasInfix "-s 159.195.49.63 --dport 8001" p1Firewall
        && lib.hasInfix "-s 159.195.49.63 --dport 9100" p1Firewall
        && !(builtins.elem 9100 p1Config.networking.firewall.allowedTCPPorts);
      expected = true;
    };
    bothHostsUseProductionLabels = {
      expr = f1Config.blockmachine.alloy.environment == "production" && p1Config.blockmachine.alloy.environment == "production";
      expected = true;
    };
    bothHostsUseValidatedKernel = {
      expr = lib.hasPrefix "6.12." f1Config.boot.kernelPackages.kernel.version && lib.hasPrefix "6.12." p1Config.boot.kernelPackages.kernel.version;
      expected = true;
    };
  };
  failures = lib.runTests tests;
in
  assert lib.assertMsg (failures == []) (builtins.toJSON failures);
    pkgs.runCommand "blockmachine-host-policy" {} ''
      touch $out
    ''
