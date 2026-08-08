{...}: {
  imports = [
    ../../modules/base.nix
    ../../modules/netcup-kvm.nix
    ../../modules/alloy.nix
    ../../modules/blockmachine-development.nix
    ../../storage/single-disk-bios-ext4.nix
    ../../roles/bm-staging.nix
    ./networking.nix
  ];

  networking.hostName = "bm-eu-s1";

  blockmachine.storage.singleDiskBiosExt4 = {
    enable = true;
    device = "/dev/vda";
  };

  blockmachine.alloy = {
    enable = true;
    secretFile = ../../../secrets/alloy.yaml;
  };

  blockmachine.development = {
    enable = true;
    publicIp = "152.53.86.48";
    publicGossipAddress = "152.53.86.48:8002";
    identitySecretFile = ../../../secrets/solana-identity.yaml;
  };
}
