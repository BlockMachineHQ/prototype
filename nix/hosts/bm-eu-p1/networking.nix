{...}: {
  networking = {
    useDHCP = false;
    useNetworkd = true;
  };

  systemd.network = {
    enable = true;
    networks."10-uplink" = {
      matchConfig.MACAddress = "66:94:d9:e3:1e:94";
      address = [
        "159.195.75.212/22"
        "2a0a:4cc0:c2:3f02:6494:d9ff:fee3:1e94/64"
      ];
      routes = [
        {
          Gateway = "159.195.72.1";
          GatewayOnLink = true;
        }
        {
          Gateway = "fe80::1";
          GatewayOnLink = true;
        }
      ];
      networkConfig = {
        DHCP = "no";
        DNS = [
          "1.1.1.1"
          "1.0.0.1"
          "9.9.9.9"
          "149.112.112.112"
          "2606:4700:4700::1111"
          "2606:4700:4700::1001"
          "2620:fe::fe"
          "2620:fe::9"
        ];
        IPv6AcceptRA = false;
      };
      linkConfig.RequiredForOnline = "routable";
    };
  };
}
