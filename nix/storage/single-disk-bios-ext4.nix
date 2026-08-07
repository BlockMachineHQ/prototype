{
  config,
  lib,
  ...
}: let
  cfg = config.blockmachine.storage.singleDiskBiosExt4;
in {
  options.blockmachine.storage.singleDiskBiosExt4 = {
    enable = lib.mkEnableOption "single-disk BIOS/GPT/ext4 layout";
    device = lib.mkOption {
      type = lib.types.str;
      description = "Whole disk to erase and provision.";
    };
  };

  config = lib.mkIf cfg.enable {
    boot.loader.grub = {
      enable = true;
      efiSupport = false;
    };

    disko.devices.disk.system = {
      type = "disk";
      device = cfg.device;
      content = {
        type = "gpt";
        partitions = {
          boot = {
            priority = 1;
            size = "2M";
            type = "EF02";
          };
          root = {
            size = "100%";
            content = {
              type = "filesystem";
              format = "ext4";
              extraArgs = [
                "-m"
                "1"
              ];
              mountpoint = "/";
              mountOptions = ["noatime"];
            };
          };
        };
      };
    };
  };
}
