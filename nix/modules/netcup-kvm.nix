{pkgs, ...}: {
  # Linux 6.12 restores the former Debian host's fresh-allocation write
  # throughput. The 2026-08-08 S1 A/B measured 1.90 GiB/s versus 0.78 GiB/s on
  # 6.18, with equivalent CPU capacity and a modest random-read tradeoff.
  boot.kernelPackages = pkgs.linuxPackages_6_12;

  boot.initrd.availableKernelModules = [
    "ata_piix"
    "sr_mod"
    "virtio_blk"
    "virtio_pci"
    "virtio_scsi"
  ];
  boot.initrd.kernelModules = [];
  boot.kernelModules = [];
  boot.extraModulePackages = [];

  # Agave recommends 128 MiB maxima. A 4 MiB default eliminated local UDP
  # receive-buffer errors during the S1 1-Gbit/s packet-rate test.
  boot.kernel.sysctl = {
    "net.core.rmem_default" = 4194304;
    "net.core.rmem_max" = 134217728;
    "net.core.wmem_default" = 4194304;
    "net.core.wmem_max" = 134217728;
  };
}
