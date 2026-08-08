{...}: {
  networking = {
    useDHCP = false;
    useNetworkd = true;
  };

  systemd.network = {
    enable = true;
    networks."10-uplink" = {
      matchConfig.MACAddress = "66:f2:1a:5c:39:d9";
      address = [
        "152.53.86.48/22"
        "2a0a:4cc0:c0:25ab:64f2:1aff:fe5c:39d9/64"
      ];
      routes = [
        {
          Gateway = "152.53.84.1";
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
