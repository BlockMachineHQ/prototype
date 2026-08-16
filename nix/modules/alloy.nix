{
  config,
  lib,
  ...
}: let
  cfg = config.blockmachine.alloy;
  renderTarget = target: ''
    {
      __address__ = "${target.address}",
      instance    = "${target.instance}",
      environment = "${target.environment}",
      region      = "${cfg.region}",
      provider    = "netcup",
    },
  '';
in {
  options.blockmachine.alloy = {
    enable = lib.mkEnableOption "BlockMachine Grafana Alloy telemetry";

    environment = lib.mkOption {
      type = lib.types.enum [
        "development"
        "production"
        "staging"
      ];
      description = "Deployment environment attached to every metric.";
    };

    instance = lib.mkOption {
      type = lib.types.str;
      default = config.networking.hostName;
      description = "Stable Grafana instance label.";
    };

    region = lib.mkOption {
      type = lib.types.str;
      default = "eu-nuremberg";
      description = "Deployment region attached to every metric.";
    };

    scrapeTargets = lib.mkOption {
      type = lib.types.listOf (lib.types.submodule {
        options = {
          address = lib.mkOption {type = lib.types.str;};
          instance = lib.mkOption {type = lib.types.str;};
          environment = lib.mkOption {
            type = lib.types.enum ["development" "production" "staging"];
          };
        };
      });
      default = [];
      description = "Explicit application Prometheus targets.";
    };

    nodeScrapeTargets = lib.mkOption {
      type = lib.types.listOf (lib.types.submodule {
        options = {
          address = lib.mkOption {type = lib.types.str;};
          instance = lib.mkOption {type = lib.types.str;};
          environment = lib.mkOption {
            type = lib.types.enum ["development" "production" "staging"];
          };
        };
      });
      default = [];
      description = "Explicit remote node-exporter targets.";
    };

    secretFile = lib.mkOption {
      type = lib.types.nullOr lib.types.path;
      default = null;
      description = "SOPS file containing gcloud_rw_api_key.";
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.secretFile != null;
        message = "blockmachine.alloy.secretFile is required when Alloy is enabled";
      }
    ];

    sops = {
      age.sshKeyPaths = ["/etc/ssh/ssh_host_ed25519_key"];
      secrets.gcloud_rw_api_key = {
        sopsFile = cfg.secretFile;
      };
      templates."alloy.env" = {
        content = ''
          GCLOUD_RW_API_KEY=${config.sops.placeholder.gcloud_rw_api_key}
        '';
        mode = "0400";
      };
    };

    environment.etc."alloy/config.alloy".text = ''
      prometheus.exporter.unix "node" {
        enable_collectors = ["processes", "systemd"]
      }

      discovery.relabel "node" {
        targets = prometheus.exporter.unix.node.targets

        rule {
          target_label = "instance"
          replacement  = "${cfg.instance}"
        }

        rule {
          target_label = "environment"
          replacement  = "${cfg.environment}"
        }

        rule {
          target_label = "region"
          replacement  = "${cfg.region}"
        }

        rule {
          target_label = "provider"
          replacement  = "netcup"
        }
      }

      prometheus.scrape "node" {
        targets         = discovery.relabel.node.output
        scrape_interval = "5s"
        scrape_timeout  = "4s"
        job_name        = "integrations/unix"
        forward_to      = [prometheus.remote_write.metrics_service.receiver]
      }

      ${lib.optionalString (cfg.scrapeTargets != []) ''
        prometheus.scrape "bm" {
          targets = [
            ${lib.concatMapStrings renderTarget cfg.scrapeTargets}
          ]
          metrics_path    = "/metrics"
          scrape_interval = "5s"
          scrape_timeout  = "4s"
          job_name        = "bm"
          forward_to      = [prometheus.remote_write.metrics_service.receiver]
        }
      ''}

      ${lib.optionalString (cfg.nodeScrapeTargets != []) ''
        prometheus.scrape "node_remote" {
          targets = [
            ${lib.concatMapStrings renderTarget cfg.nodeScrapeTargets}
          ]
          metrics_path    = "/metrics"
          scrape_interval = "5s"
          scrape_timeout  = "4s"
          job_name        = "integrations/unix"
          forward_to      = [prometheus.remote_write.metrics_service.receiver]
        }
      ''}

      prometheus.remote_write "metrics_service" {
        endpoint {
          url = "https://prometheus-prod-37-prod-ap-southeast-1.grafana.net/api/prom/push"

          basic_auth {
            username = "3322880"
            password = sys.env("GCLOUD_RW_API_KEY")
          }
        }
      }
    '';

    services.alloy = {
      enable = true;
      configPath = "/etc/alloy";
      environmentFile = config.sops.templates."alloy.env".path;
      extraFlags = [
        "--server.http.listen-addr=127.0.0.1:12345"
        "--disable-reporting"
      ];
    };
  };
}
