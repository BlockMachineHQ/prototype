{
  a1,
  f1,
  lib,
  pkgs,
  p1,
}: let
  a1Config = a1.config;
  a1Services = a1Config.systemd.services;
  a1Agave = a1Services.agave-validator;
  a1Command = a1Agave.serviceConfig.ExecStart;
  a1Firewall = a1Config.networking.firewall.extraCommands;
  f1Config = f1.config;
  f1Services = f1Config.systemd.services;
  f1Firewall = f1Config.networking.firewall.extraCommands;
  p1Config = p1.config;
  p1Services = p1Config.systemd.services;
  p1Firewall = p1Config.networking.firewall.extraCommands;
  expectedJitoSourceIps = import ../lib/jito-source-ips.nix;
  lacks = value: !(lib.hasInfix value a1Command);
  tests = {
    onlyA1RunsAgave = {
      expr =
        builtins.hasAttr "agave-validator" a1Services
        && !(builtins.hasAttr "agave-validator" p1Services)
        && !(builtins.hasAttr "agave-validator" f1Services);
      expected = true;
    };
    a1RunsNoUnrelatedServices = {
      expr =
        !(builtins.hasAttr "bm" a1Services)
        && !(builtins.hasAttr "jito-shredstream-proxy" a1Services)
        && !(builtins.hasAttr "alloy" a1Services)
        && lacks "--geyser-plugin-config"
        && lacks "yellowstone"
        && lacks "--enable-rpc-bigtable-ledger-storage"
        && lacks "--enable-bigtable-ledger-upload"
        && lacks "--vote-account"
        && lacks "--full-rpc-api"
        && lacks "--enable-rpc-transaction-history";
      expected = true;
    };
    onlyF1RunsJito = {
      expr =
        builtins.hasAttr "jito-shredstream-proxy" f1Services
        && !(builtins.hasAttr "jito-shredstream-proxy" p1Services)
        && !(builtins.hasAttr "jito-shredstream-proxy" a1Services);
      expected = true;
    };
    f1IsSoleRemoteMetricsCollector = {
      expr =
        f1Config.blockmachine.alloy.scrapeTargets
        != []
        && f1Config.blockmachine.alloy.nodeScrapeTargets != []
        && p1Config.blockmachine.alloy.scrapeTargets == []
        && p1Config.blockmachine.alloy.nodeScrapeTargets == []
        && !a1Config.blockmachine.alloy.enable;
      expected = true;
    };
    f1DoesNotRunSnapshotCache = {
      expr = !(builtins.hasAttr "bm-snap" f1Services);
      expected = true;
    };
    f1UsesOnlyExistingSystemDisk = {
      expr = {
        disks = builtins.attrNames f1Config.disko.devices.disk;
        device = f1Config.disko.devices.disk.system.device;
      };
      expected = {
        disks = ["system"];
        device = "/dev/disk/by-path/virtio-pci-0000:00:10.0";
      };
    };
    f1HasNoSwapOrSnapshotMounts = {
      expr =
        f1Config.swapDevices
        == []
        && !(f1Config.fileSystems ? "/var/lib/bm-fanout/snapshots/a")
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
    f1JitoForwardsToP1D1AndA1 = {
      expr = lib.hasInfix "--dest-ip-ports 159.195.75.212:8001,152.53.86.48:8001,152.53.162.73:8002" f1Services.jito-shredstream-proxy.serviceConfig.ExecStart;
      expected = true;
    };
    f1AcceptsExactJitoSources = {
      expr = builtins.all (ip: lib.hasInfix "-s ${ip} --dport 8000" f1Firewall) expectedJitoSourceIps;
      expected = true;
    };
    f1ScrapesExistingBmTargetsAndA1Node = {
      expr = {
        bm = f1Config.blockmachine.alloy.scrapeTargets;
        node = f1Config.blockmachine.alloy.nodeScrapeTargets;
      };
      expected = {
        bm = [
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
        node = [
          {
            address = "152.53.162.73:9100";
            instance = "bm-eu-a1";
            environment = "production";
          }
        ];
      };
    };
    a1UsesUefiStableDiskAndSwap = {
      expr = {
        uefi = a1Config.boot.loader.systemd-boot.enable && a1Config.boot.loader.efi.canTouchEfiVariables;
        device = a1Config.disko.devices.disk.system.device;
        esp = a1Config.disko.devices.disk.system.content.partitions.esp.size;
        swap = a1Config.disko.devices.disk.system.content.partitions.swap.size;
        swapType = a1Config.disko.devices.disk.system.content.partitions.swap.content.type;
        rootFormat = a1Config.disko.devices.disk.system.content.partitions.root.content.format;
        rootOptions = a1Config.disko.devices.disk.system.content.partitions.root.content.mountOptions;
      };
      expected = {
        uefi = true;
        device = "/dev/disk/by-path/virtio-pci-0000:00:10.0";
        esp = "1G";
        swap = "32G";
        swapType = "swap";
        rootFormat = "ext4";
        rootOptions = ["noatime"];
      };
    };
    a1UsesExactAgave = {
      expr = a1Config.blockmachine.agaveSnapshotProvider.package.version;
      expected = "4.2.1";
    };
    a1SupportsNixDaemonFileLimit = {
      expr = a1Config.boot.kernel.sysctl."fs.nr_open" >= 1048576;
      expected = true;
    };
    a1UsesRequiredNetworkFlags = {
      expr =
        lib.hasInfix "--no-voting" a1Command
        && lib.hasInfix "--no-xdp" a1Command
        && lib.hasInfix "--no-port-check" a1Command
        && lib.hasInfix "--bind-address 152.53.162.73" a1Command
        && lib.hasInfix "--gossip-port 8001" a1Command
        && lib.hasInfix "--dynamic-port-range 8002-8032" a1Command
        && lib.hasInfix "--public-tvu-address 152.53.162.73:8002" a1Command
        && lib.hasInfix "--tvu-retransmit-threads 1" a1Command;
      expected = true;
    };
    a1UsesMinimumRpcAndSnapshotPolicy = {
      expr =
        lib.hasInfix "--rpc-port 8897" a1Command
        && lib.hasInfix "--rpc-bind-address 152.53.162.73" a1Command
        && lib.hasInfix "--private-rpc" a1Command
        && lib.hasInfix "--rpc-threads 4" a1Command
        && lib.hasInfix "--rpc-blocking-threads 2" a1Command
        && lib.hasInfix "--snapshot-interval-slots 200" a1Command
        && lib.hasInfix "--full-snapshot-interval-slots 100000" a1Command
        && lib.hasInfix "--maximum-full-snapshots-to-retain 1" a1Command
        && lib.hasInfix "--maximum-incremental-snapshots-to-retain 2" a1Command
        && lib.hasInfix "--accounts-index-limit 25GB" a1Command
        && lib.hasInfix "--accounts-db-write-cache-limit 2Gi" a1Command
        && lacks "--accounts-db-cache-limit-mb";
      expected = true;
    };
    a1HasNoElevatedCapabilitiesOrMemoryLimit = {
      expr =
        a1Agave.serviceConfig.AmbientCapabilities
        == ""
        && a1Agave.serviceConfig.CapabilityBoundingSet == ""
        && !(a1Agave.serviceConfig ? MemoryMax);
      expected = true;
    };
    a1IdentityOwnershipIsRestricted = {
      expr = {
        pubkey = a1Config.blockmachine.agaveSnapshotProvider.identityPubkey;
        owner = a1Config.sops.secrets.agave_identity.owner;
        group = a1Config.sops.secrets.agave_identity.group;
        mode = a1Config.sops.secrets.agave_identity.mode;
        userGroup = a1Config.users.users.agave.group;
      };
      expected = {
        pubkey = "8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv";
        owner = "root";
        group = "agave";
        mode = "0440";
        userGroup = "agave";
      };
    };
    a1IdentityIsVerifiedBeforeStart = {
      expr =
        builtins.length a1Agave.serviceConfig.ExecStartPre
        == 2
        && lib.hasInfix "agave-identity-check" (builtins.elemAt a1Agave.serviceConfig.ExecStartPre 0)
        && lib.hasInfix "agave-free-space-check" (builtins.elemAt a1Agave.serviceConfig.ExecStartPre 1);
      expected = true;
    };
    a1StartIsExplicitlyAuthorized = {
      expr =
        !a1Agave.unitConfig.RefuseManualStart
        && builtins.elem "multi-user.target" a1Agave.wantedBy;
      expected = true;
    };
    a1ShredIngressIsF1Only = {
      expr =
        lib.hasInfix "-p udp -s 159.195.49.63 --dport 8002" a1Firewall
        && !(builtins.elem 8002 a1Config.networking.firewall.allowedUDPPorts)
        && a1Config.networking.firewall.allowedUDPPorts == [8001];
      expected = true;
    };
    a1RpcAndMetricsAreSourceRestricted = {
      expr =
        lib.hasInfix "-p tcp -s 159.195.75.212 --dport 8897" a1Firewall
        && lib.hasInfix "-p tcp -s 152.53.86.48 --dport 8897" a1Firewall
        && lib.hasInfix "-p tcp -s 159.195.49.63 --dport 9100" a1Firewall
        && !(builtins.elem 8897 a1Config.networking.firewall.allowedTCPPorts)
        && !(builtins.elem 8898 a1Config.networking.firewall.allowedTCPPorts)
        && !(builtins.elem 9100 a1Config.networking.firewall.allowedTCPPorts);
      expected = true;
    };
    a1RunsNodeExporterAndAtomicMetrics = {
      expr =
        a1Config.services.prometheus.exporters.node.enable
        && builtins.elem "systemd" a1Config.services.prometheus.exporters.node.enabledCollectors
        && builtins.elem "textfile" a1Config.services.prometheus.exporters.node.enabledCollectors
        && builtins.hasAttr "agave-textfile-metrics" a1Services
        && builtins.hasAttr "agave-textfile-metrics" a1Config.systemd.timers;
      expected = true;
    };
    p1IsSafelyStoppedWithoutQualificationFlags = {
      expr =
        p1Services.bm.unitConfig.RefuseManualStart
        && !(builtins.elem "multi-user.target" p1Services.bm.wantedBy)
        && !(lib.hasInfix "--snapshot-peer" p1Services.bm.serviceConfig.ExecStart)
        && !(lib.hasInfix "--snapshot-peer-only" p1Services.bm.serviceConfig.ExecStart)
        && !(lib.hasInfix "--fresh-snapshot" p1Services.bm.serviceConfig.ExecStart);
      expected = true;
    };
    p1TrustsOnlyF1ForJitoAndMetrics = {
      expr =
        lib.hasInfix "-s 159.195.49.63 --dport 8001" p1Firewall
        && lib.hasInfix "-s 159.195.49.63 --dport 9100" p1Firewall
        && !(builtins.elem 9100 p1Config.networking.firewall.allowedTCPPorts);
      expected = true;
    };
    allDeclarativeHostsUseValidatedKernel = {
      expr = builtins.all (host: lib.hasPrefix "6.12." host.config.boot.kernelPackages.kernel.version) [
        a1
        f1
        p1
      ];
      expected = true;
    };
  };
  failures = lib.runTests tests;
in
  assert lib.assertMsg (failures == []) (builtins.toJSON failures);
    pkgs.runCommand "blockmachine-host-policy" {} ''
      touch $out
    ''
