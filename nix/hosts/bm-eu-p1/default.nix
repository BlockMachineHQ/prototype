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
    allowBmStart = true;
    publicIp = "159.195.75.212";
    publicGossipAddress = "159.195.75.212:8002";
    jitoDestinations = [
      "127.0.0.1:8001"
      # D1 receives direct Jito ingress from P1; it has no local proxy.
      "152.53.86.48:8001"
    ];
    identitySecretFile = ../../../secrets/solana-identity.yaml;
  };
}
