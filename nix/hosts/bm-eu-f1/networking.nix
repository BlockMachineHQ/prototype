{...}: {
  networking = {
    useDHCP = false;
    useNetworkd = true;
  };

  systemd.network = {
    enable = true;
    networks."10-uplink" = {
      matchConfig.MACAddress = "8a:b6:bf:16:2b:30";
      address = [
        "159.195.49.63/22"
        "2a0a:4cc0:c1:bf1e:88b6:bfff:fe16:2b30/64"
      ];
      routes = [
        {
          Gateway = "159.195.48.1";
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
