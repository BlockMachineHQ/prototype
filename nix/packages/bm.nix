{
  bzip2,
  clang,
  cmake,
  lib,
  libclang,
  lz4,
  openssl,
  perl,
  pkg-config,
  protobuf,
  rustPlatform,
  systemd,
  zlib,
  zstd,
}:
rustPlatform.buildRustPackage {
  pname = "bm";
  version = "0.1.0";

  src = lib.fileset.toSource {
    root = ../..;
    fileset = lib.fileset.unions [
      ../../Cargo.lock
      ../../Cargo.toml
      ../../bin
      ../../lib
    ];
  };
  cargoHash = "sha256-TSAness5Gk9ESvLzD1XDVDXCrtPdUld3Oji/QEurLus=";

  cargoBuildFlags = [
    "-p"
    "bm"
  ];
  doCheck = false;

  nativeBuildInputs = [
    clang
    cmake
    perl
    pkg-config
    protobuf
  ];
  buildInputs = [
    bzip2
    libclang
    lz4
    openssl
    systemd
    zlib
    zstd
  ];

  LIBCLANG_PATH = "${lib.getLib libclang}/lib";
  OPENSSL_NO_VENDOR = 1;

  meta = {
    description = "BlockMachine Solana confirmation-gated replayer";
    mainProgram = "bm";
    platforms = lib.platforms.linux;
  };
}
