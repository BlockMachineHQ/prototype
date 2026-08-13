{
  config,
  lib,
  ...
}: let
  cfg = config.blockmachine.storage.twoDiskUefiExt4;
in {
  options.blockmachine.storage.twoDiskUefiExt4 = {
    enable = lib.mkEnableOption "two-disk UEFI snapshot-cache layout";
    systemDevice = lib.mkOption {type = lib.types.str;};
    generationBDevice = lib.mkOption {type = lib.types.str;};
  };

  config = lib.mkIf cfg.enable {
    boot.loader.systemd-boot.enable = true;
    boot.loader.efi.canTouchEfiVariables = true;

    disko.devices.disk = {
      system = {
        type = "disk";
        device = cfg.systemDevice;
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
              size = "32G";
              content = {
                type = "filesystem";
                format = "ext4";
                extraArgs = ["-m" "1" "-L" "bm-f1-root"];
                mountpoint = "/";
                mountOptions = ["noatime"];
              };
            };
            generation-a = {
              size = "100%";
              content = {
                type = "filesystem";
                format = "ext4";
                extraArgs = ["-m" "0" "-L" "bm-snapshot-a"];
                mountpoint = "/var/lib/bm-fanout/snapshots/a";
                mountOptions = ["noatime" "nofail"];
              };
            };
          };
        };
      };
      generation-b = {
        type = "disk";
        device = cfg.generationBDevice;
        content = {
          type = "gpt";
          partitions.generation-b = {
            size = "100%";
            content = {
              type = "filesystem";
              format = "ext4";
              extraArgs = ["-m" "0" "-L" "bm-snapshot-b"];
              mountpoint = "/var/lib/bm-fanout/snapshots/b";
              mountOptions = ["noatime" "nofail"];
            };
          };
        };
      };
    };
  };
}
