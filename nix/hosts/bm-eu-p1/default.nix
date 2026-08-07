{...}: {
  imports = [
    ../../modules/base.nix
    ../../modules/netcup-kvm.nix
    ../../modules/alloy.nix
    ../../storage/single-disk-bios-ext4.nix
    ../../roles/bm-production.nix
    ./networking.nix
  ];

  networking.hostName = "bm-eu-p1";

  blockmachine.storage.singleDiskBiosExt4 = {
    enable = true;
    device = "/dev/vda";
  };

  blockmachine.alloy = {
    enable = true;
    secretFile = ../../../secrets/alloy.yaml;
  };
}
