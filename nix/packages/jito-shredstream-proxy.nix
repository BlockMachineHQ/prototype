{
  clang,
  cmake,
  jitoSource,
  lib,
  libclang,
  openssl,
  pkg-config,
  protobuf,
  rustPlatform,
  systemd,
  zlib,
}:
rustPlatform.buildRustPackage {
  pname = "jito-shredstream-proxy";
  version = "0.2.13-bm-hardening";

  src = jitoSource;
  cargoHash = "sha256-c5reKh2MUhHTU3ClpYlL/ye6YePAosxTbH/rqdxaueA=";

  cargoBuildFlags = [
    "-p"
    "jito-shredstream-proxy"
  ];
  doCheck = false;

  nativeBuildInputs = [
    clang
    cmake
    pkg-config
    protobuf
  ];
  buildInputs = [
    libclang
    openssl
    systemd
    zlib
  ];

  LIBCLANG_PATH = "${lib.getLib libclang}/lib";
  OPENSSL_NO_VENDOR = 1;
  CXXFLAGS = "-include cstdint";

  meta = {
    description = "Pinned BlockMachine-hardened Jito ShredStream proxy";
    mainProgram = "jito-shredstream-proxy";
    platforms = lib.platforms.linux;
  };
}
