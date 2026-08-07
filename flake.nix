{
  description = "BlockMachine reproducible hosts and bm package";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";

    disko = {
      url = "github:nix-community/disko";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    nixos-anywhere = {
      url = "github:nix-community/nixos-anywhere";
      inputs.nixpkgs.follows = "nixpkgs";
      inputs.disko.follows = "disko";
    };

    sops-nix = {
      url = "github:Mic92/sops-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = inputs @ {
    self,
    nixpkgs,
    disko,
    nixos-anywhere,
    sops-nix,
    ...
  }: let
    forAllSystems = nixpkgs.lib.genAttrs [
      "aarch64-darwin"
      "x86_64-linux"
    ];
  in {
    nixosConfigurations.bm-eu-p1 = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      specialArgs = {inherit inputs;};
      modules = [
        disko.nixosModules.disko
        sops-nix.nixosModules.sops
        ./nix/hosts/bm-eu-p1
      ];
    };

    packages = forAllSystems (system: {
      nixos-anywhere = nixos-anywhere.packages.${system}.default;
    });

    apps = forAllSystems (system: {
      nixos-anywhere = {
        type = "app";
        program = "${nixos-anywhere.packages.${system}.default}/bin/nixos-anywhere";
      };
    });

    formatter = forAllSystems (system: nixpkgs.legacyPackages.${system}.alejandra);

    checks.x86_64-linux.p1-system = self.nixosConfigurations.bm-eu-p1.config.system.build.toplevel;
  };
}
