{...}: {
  imports = [
    ../../modules/base.nix
    ../../modules/netcup-kvm.nix
    ../../modules/agave-snapshot-provider.nix
    ./networking.nix
  ];

  networking.hostName = "bm-eu-a1";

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
        swap = {
          size = "32G";
          content = {
            type = "swap";
            resumeDevice = false;
          };
        };
        root = {
          size = "100%";
          content = {
            type = "filesystem";
            format = "ext4";
            extraArgs = [
              "-m"
              "1"
              "-L"
              "bm-a1-root"
            ];
            mountpoint = "/";
            mountOptions = ["noatime"];
          };
        };
      };
    };
  };

  boot.kernel.sysctl = {
    "fs.nr_open" = 1048576;
    "vm.max_map_count" = 1000000;
    "vm.swappiness" = 10;
    "vm.vfs_cache_pressure" = 50;
  };

  blockmachine.agaveSnapshotProvider = {
    enable = true;
    allowStart = false;
    bindAddress = "152.53.162.73";
    identitySecretFile = ../../../secrets/agave-identity-a1.yaml;
    identityPubkey = "8vBnxc1L8wezQ2vs8V2tuZ1ZhZeLSiiHMNxD8ZQdfDUv";
    shredSourceIpv4 = "159.195.49.63";
    rpcSourceIpv4s = [
      "159.195.75.212"
      "152.53.86.48"
    ];
    metricsSourceIpv4 = "159.195.49.63";
  };
}
