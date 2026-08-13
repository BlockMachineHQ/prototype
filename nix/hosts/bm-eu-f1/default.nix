{...}: {
  imports = [
    ../../modules/base.nix
    ../../modules/netcup-kvm.nix
    ../../modules/alloy.nix
    ../../modules/fanout-runtime.nix
    ../../storage/two-disk-uefi-ext4.nix
    ../../roles/bm-production.nix
    ./networking.nix
  ];

  networking.hostName = "bm-eu-f1";

  blockmachine.storage.twoDiskUefiExt4 = {
    enable = true;
    systemDevice = "/dev/disk/by-path/virtio-pci-0000:00:10.0";
    generationBDevice = "/dev/disk/by-path/virtio-pci-0000:00:11.0";
  };

  blockmachine.alloy = {
    enable = true;
    secretFile = ../../../secrets/alloy.yaml;
    scrapeTargets = [
      {
        address = "127.0.0.1:9101";
        instance = "bm-eu-f1-snap";
        environment = "production";
      }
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

  blockmachine.fanout = {
    enable = true;
    identitySecretFile = ../../../secrets/solana-identity.yaml;
  };
}
