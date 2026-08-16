{...}: {
  imports = [
    ../../modules/base.nix
    ../../modules/netcup-kvm.nix
    ../../modules/alloy.nix
    ../../modules/fanout-runtime.nix
    ../../roles/bm-production.nix
    ./networking.nix
  ];

  networking.hostName = "bm-eu-f1";

  boot.loader.systemd-boot.enable = true;
  boot.loader.efi.canTouchEfiVariables = true;

  disko.devices.disk.system = {
    type = "disk";
    device = "/dev/disk/by-path/virtio-pci-0000:00:10.0";
    content = {
      type = "gpt";
      partitions = {
        esp = {
          size = "1G";
          type = "EF00";
          content = {
            type = "filesystem";
            format = "vfat";
            mountpoint = "/boot";
            mountOptions = ["umask=0077"];
          };
        };
        root = {
          size = "100%";
          content = {
            type = "filesystem";
            format = "ext4";
            extraArgs = ["-m" "1" "-L" "bm-f1-root"];
            mountpoint = "/";
            mountOptions = ["noatime"];
          };
        };
      };
    };
  };

  blockmachine.alloy = {
    enable = true;
    secretFile = ../../../secrets/alloy.yaml;
    scrapeTargets = [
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
    nodeScrapeTargets = [
      {
        address = "152.53.162.73:9100";
        instance = "bm-eu-a1";
        environment = "production";
      }
    ];
  };

  blockmachine.fanout = {
    enable = true;
    identitySecretFile = ../../../secrets/solana-identity.yaml;
  };
}
