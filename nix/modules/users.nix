{...}: {
  users = {
    mutableUsers = false;
    users = {
      root.hashedPassword = "!";
      bm = {
        isNormalUser = true;
        description = "BlockMachine operator";
        extraGroups = ["wheel"];
        hashedPassword = "!";
        openssh.authorizedKeys.keys = [
          "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFL+qZLjNSkPq0lwJP4m6bRkeaoivhyUR4M592EUvp9M contact@aniketprajapati.me"
        ];
      };
    };
  };
}
