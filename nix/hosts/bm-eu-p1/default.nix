{...}: {
  imports = [
    ../../modules/base.nix
    ../../modules/netcup-kvm.nix
    ../../modules/alloy.nix
    ../../modules/blockmachine-runtime.nix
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

  blockmachine.runtime = {
    enable = true;
    allowBmStart = false;
    publicGossipAddress = "159.195.75.212:8002";
    jitoBindAddress = "159.195.75.212:8001";
    metricsBindAddress = "159.195.75.212:9100";
    identitySecretFile = ../../../secrets/solana-identity.yaml;
  };
}
