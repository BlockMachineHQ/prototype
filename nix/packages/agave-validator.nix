{
  bzip2,
  clang,
  cmake,
  fetchFromGitHub,
  lib,
  libclang,
  lz4,
  openssl,
  perl,
  pkg-config,
  protobuf,
  rustPlatform,
  stdenv,
  systemd,
  zlib,
  zstd,
}:
rustPlatform.buildRustPackage rec {
  pname = "agave-validator";
  version = "4.2.1";

  src = fetchFromGitHub {
    owner = "anza-xyz";
    repo = "agave";
    rev = "c4b48df969a9e4f121e14a389bd7bec34c752507";
    hash = "sha256-9eFoxr5MPh1wqJ1X7GqkUtZL+h/DyhR7fweKphgwfEk=";
  };

  cargoHash = "sha256-lgWCBj/w2V481A9ef7eaMUSeRbfN+7GPH8ROFoGRo1M=";
  cargoBuildFlags = [
    "-p"
    "agave-validator"
  ];
  doCheck = false;

  postInstall = ''
    rm -f "$out/bin/solana-test-validator"
    test "$(find "$out/bin" -maxdepth 1 -type f -printf '%f\n')" = agave-validator
  '';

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
    description = "Agave validator pinned for the BlockMachine snapshot provider";
    homepage = "https://github.com/anza-xyz/agave";
    license = lib.licenses.asl20;
    mainProgram = "agave-validator";
    platforms = ["x86_64-linux"];
  };
}
