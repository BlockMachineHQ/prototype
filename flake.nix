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

    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };

    jito-shredstream-proxy = {
      url = "git+https://github.com/BlockMachineHQ/shredstream-proxy.git?ref=bm-hardening&rev=7b897c296c92052534b444f2301cfae1334d4445&submodules=1";
      flake = false;
    };
  };

  outputs = inputs @ {
    self,
    nixpkgs,
    disko,
    nixos-anywhere,
    sops-nix,
    rust-overlay,
    jito-shredstream-proxy,
    ...
  }: let
    forAllSystems = nixpkgs.lib.genAttrs [
      "aarch64-darwin"
      "x86_64-linux"
    ];
    linuxPkgs = import nixpkgs {
      system = "x86_64-linux";
      overlays = [rust-overlay.overlays.default];
    };
    bmToolchain = linuxPkgs.rust-bin.stable."1.97.1".default;
    bmRustPlatform = linuxPkgs.makeRustPlatform {
      cargo = bmToolchain;
      rustc = bmToolchain;
    };
    jitoToolchain = linuxPkgs.rust-bin.stable."1.84.1".default;
    jitoRustPlatform = linuxPkgs.makeRustPlatform {
      cargo = jitoToolchain;
      rustc = jitoToolchain;
    };
    bmPackage = linuxPkgs.callPackage ./nix/packages/bm.nix {
      rustPlatform = bmRustPlatform;
    };
    jitoPackage = linuxPkgs.callPackage ./nix/packages/jito-shredstream-proxy.nix {
      jitoSource = jito-shredstream-proxy;
      rustPlatform = jitoRustPlatform;
    };
  in {
    nixosConfigurations.bm-eu-p1 = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      specialArgs = {
        inherit inputs bmPackage jitoPackage;
      };
      modules = [
        disko.nixosModules.disko
        sops-nix.nixosModules.sops
        ./nix/hosts/bm-eu-p1
      ];
    };

    packages = forAllSystems (system:
      {
        nixos-anywhere = nixos-anywhere.packages.${system}.default;
      }
      // nixpkgs.lib.optionalAttrs (system == "x86_64-linux") {
        bm = bmPackage;
        jito-shredstream-proxy = jitoPackage;
      });

    apps = forAllSystems (system: {
      nixos-anywhere = {
        type = "app";
        program = "${nixos-anywhere.packages.${system}.default}/bin/nixos-anywhere";
      };
    });

    formatter = forAllSystems (system: nixpkgs.legacyPackages.${system}.alejandra);

    checks.x86_64-linux = {
      bm = bmPackage;
      jito-shredstream-proxy = jitoPackage;
      p1-system = self.nixosConfigurations.bm-eu-p1.config.system.build.toplevel;
    };
  };
}
