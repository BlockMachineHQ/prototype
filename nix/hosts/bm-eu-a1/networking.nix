{...}: {
  networking = {
    useDHCP = false;
    useNetworkd = true;
  };

  systemd.network = {
    enable = true;
    networks."10-uplink" = {
      matchConfig.MACAddress = "4a:9c:84:53:26:8b";
      address = [
        "152.53.162.73/22"
        "2a0a:4cc0:c0:ca09:489c:84ff:fe53:268b/64"
      ];
      routes = [
        {Gateway = "152.53.160.1";}
        {Gateway = "fe80::1";}
      ];
      networkConfig = {
        DNS = [
          "1.1.1.1"
          "1.0.0.1"
          "2606:4700:4700::1111"
          "2606:4700:4700::1001"
        ];
        DHCP = "no";
        IPv6AcceptRA = false;
      };
      linkConfig.RequiredForOnline = "routable";
    };
  };
}
