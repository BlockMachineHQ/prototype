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
    agaveToolchain = linuxPkgs.rust-bin.stable."1.96.1".default;
    agaveRustPlatform = linuxPkgs.makeRustPlatform {
      cargo = agaveToolchain;
      rustc = agaveToolchain;
    };
    agaveValidatorPackage = linuxPkgs.callPackage ./nix/packages/agave-validator.nix {
      rustPlatform = agaveRustPlatform;
    };
    bmDevShell = linuxPkgs.mkShell {
      packages = [
        bmToolchain
        linuxPkgs.clang
        linuxPkgs.cmake
        linuxPkgs.git
        linuxPkgs.perl
        linuxPkgs.pkg-config
        linuxPkgs.protobuf
      ];
      buildInputs = [
        linuxPkgs.bzip2
        linuxPkgs.libclang
        linuxPkgs.lz4
        linuxPkgs.openssl
        linuxPkgs.systemd
        linuxPkgs.zlib
        linuxPkgs.zstd
      ];
      LIBCLANG_PATH = "${nixpkgs.lib.getLib linuxPkgs.libclang}/lib";
      OPENSSL_NO_VENDOR = 1;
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

    nixosConfigurations.bm-eu-f1 = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      specialArgs = {
        inherit inputs jitoPackage;
      };
      modules = [
        disko.nixosModules.disko
        sops-nix.nixosModules.sops
        ./nix/hosts/bm-eu-f1
      ];
    };

    nixosConfigurations.bm-eu-a1 = nixpkgs.lib.nixosSystem {
      system = "x86_64-linux";
      specialArgs = {
        inherit inputs agaveValidatorPackage;
      };
      modules = [
        disko.nixosModules.disko
        sops-nix.nixosModules.sops
        ./nix/hosts/bm-eu-a1
      ];
    };

    packages = forAllSystems (system:
      {
        nixos-anywhere = nixos-anywhere.packages.${system}.default;
      }
      // nixpkgs.lib.optionalAttrs (system == "x86_64-linux") {
        agave-validator = agaveValidatorPackage;
        bm = bmPackage;
        jito-shredstream-proxy = jitoPackage;
      });

    apps = forAllSystems (system: {
      nixos-anywhere = {
        type = "app";
        program = "${nixos-anywhere.packages.${system}.default}/bin/nixos-anywhere";
      };
    });

    devShells.x86_64-linux.default = bmDevShell;

    formatter = forAllSystems (system: nixpkgs.legacyPackages.${system}.alejandra);

    checks.x86_64-linux = {
      agave-validator = agaveValidatorPackage;
      agave-cli = linuxPkgs.callPackage ./nix/tests/agave-cli.nix {
        agaveCommand = self.nixosConfigurations.bm-eu-a1.config.systemd.services.agave-validator.serviceConfig.ExecStart;
        agaveValidator = agaveValidatorPackage;
      };
      alloy-config =
        linuxPkgs.runCommand "blockmachine-alloy-config" {
          nativeBuildInputs = [self.nixosConfigurations.bm-eu-f1.config.services.alloy.package];
          configFile = self.nixosConfigurations.bm-eu-f1.config.environment.etc."alloy/config.alloy".source;
        } ''
          alloy fmt "$configFile" > formatted.alloy
          alloy validate formatted.alloy
          touch "$out"
        '';
      a1-system = self.nixosConfigurations.bm-eu-a1.config.system.build.toplevel;
      a1-agave-runner = self.nixosConfigurations.bm-eu-a1.config.systemd.services.agave-validator.runner;
      bm = bmPackage;
      jito-shredstream-proxy = jitoPackage;
      p1-system = self.nixosConfigurations.bm-eu-p1.config.system.build.toplevel;
      f1-system = self.nixosConfigurations.bm-eu-f1.config.system.build.toplevel;
      host-policy = linuxPkgs.callPackage ./nix/tests/host-policy.nix {
        a1 = self.nixosConfigurations.bm-eu-a1;
        p1 = self.nixosConfigurations.bm-eu-p1;
        f1 = self.nixosConfigurations.bm-eu-f1;
      };
    };
  };
}
