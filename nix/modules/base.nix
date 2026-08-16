{lib, ...}: {
  imports = [
    ./security.nix
    ./users.nix
  ];

  boot.tmp.cleanOnBoot = true;

  documentation.enable = false;

  networking.firewall = {
    enable = true;
    allowedTCPPorts = [22];
  };

  nix = {
    settings = {
      auto-optimise-store = true;
      experimental-features = [
        "nix-command"
        "flakes"
      ];
      trusted-users = [
        "root"
        "@wheel"
      ];
    };
    gc = {
      automatic = true;
      dates = "weekly";
      options = "--delete-older-than 30d";
    };
  };

  services = {
    journald.extraConfig = ''
      Storage=persistent
      SystemMaxUse=1G
      MaxRetentionSec=30day
    '';
    qemuGuest.enable = true;
    timesyncd.enable = true;
  };

  system.stateVersion = lib.mkDefault "26.05";
  time.timeZone = "UTC";
}
