self:
{ config, lib, pkgs, ... }:
let
  inherit (lib) mkOption mkEnableOption mkIf types;
  cfg = config.services.sealpost;
  json = pkgs.formats.json { };

  nameRE = "[a-z0-9][a-z0-9-]{0,62}";
  matches = re: s: builtins.match re s != null;

  spool = "${cfg.dataDir}/spool";
  stateDir = "${cfg.dataDir}/state";
  bin = lib.getExe cfg.package;

  pluginType = kind: types.submodule {
    options = {
      type = mkOption {
        type = types.str;
        description = "Which ${kind} plugin to use.";
        example = if kind == "sink" then "telegram" else "status-file";
      };
      settings = mkOption {
        type = json.type;
        default = { };
        description = ''
          Plugin settings, written to the config file as is. A setting whose name ends in
          `_file` names a file to read; a bare name with no `/` is resolved inside the unit's
          credentials directory (see `credentials`).
        '';
      };
    };
  };

  jobModule = { name, config, ... }: {
    options = {
      group = mkOption {
        type = types.str;
        default = "sealpost-${name}";
        description = ''
          Group that owns the job's spool. It is created unless it is declared elsewhere.
          The `sealpost` user and all `producers` are members.
        '';
      };
      producers = mkOption {
        type = types.listOf types.str;
        default = [ ];
        example = [ "example" ];
        description = "Existing users that write runs into the job's spool (added to `group`).";
      };
      recipients = mkOption {
        type = types.nullOr (types.listOf types.str);
        default = null;
        description = "age recipients for this job. `null` uses `services.sealpost.recipients`.";
      };
      recipientsFile = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "Recipients file for this job. `null` uses `services.sealpost.recipientsFile`.";
      };
      sinks = mkOption {
        type = types.listOf types.str;
        description = "Names of sinks that must all succeed for a run to succeed.";
        example = [ "offsite" ];
      };
      optionalSinks = mkOption {
        type = types.listOf types.str;
        default = [ ];
        description = "Names of sinks whose failure is recorded but does not fail the run.";
      };
      reporters = mkOption {
        type = types.listOf types.str;
        default = [ ];
        example = [ "status" ];
        description = "Names of reporters that receive this job's events.";
      };
      source = mkOption {
        type = pluginType "source";
        default = { type = "spool"; };
        description = "The job's source plugin.";
      };
      zstdLevel = mkOption {
        type = types.ints.between 1 22;
        default = 3;
        description = "zstd compression level.";
      };
      maxPlainBytes = mkOption {
        type = types.nullOr types.ints.positive;
        default = null;
        description = "Fail runs whose plain size exceeds this many bytes. `null` for no limit.";
      };
      retry = {
        maxAttempts = mkOption {
          type = types.ints.positive;
          default = 5;
          description = "Attempts before a run fails finally.";
        };
        backoff = mkOption {
          type = types.str;
          default = "1h";
          example = "30m";
          description = "Delay between attempts, as a Go duration.";
        };
      };
      dump = mkOption {
        default = null;
        description = ''
          Optional scheduled dump: `sealpost produce <job> -- <command>` runs as `user` with
          `$SEALPOST_OUT` pointing at a fresh run directory. The dump unit gets no credentials.
        '';
        type = types.nullOr (types.submodule {
          options = {
            command = mkOption {
              type = types.str;
              example = ''example-app export --out "$SEALPOST_OUT"'';
              description = "Shell snippet that writes the artifacts into `$SEALPOST_OUT`.";
            };
            user = mkOption {
              type = types.str;
              description = "User the dump runs as; it is added to the job's group.";
            };
            startAt = mkOption {
              type = types.either types.str (types.listOf types.str);
              default = "daily";
              description = "systemd calendar expression(s) for the dump timer.";
            };
            path = mkOption {
              type = types.listOf (types.either types.package types.str);
              default = [ ];
              description = "Packages added to the dump unit's `PATH`.";
            };
            serviceConfig = mkOption {
              type = types.attrsOf types.anything;
              default = { };
              description = "Merged into the dump unit's `serviceConfig`.";
            };
          };
        });
      };
    };
  };

  jobs = cfg.jobs;
  jobNames = lib.attrNames jobs;
  recipientsOf = j: if j.recipients == null then cfg.recipients else j.recipients;
  recipientsFileOf = j: if j.recipientsFile == null then cfg.recipientsFile else j.recipientsFile;
  dumpJobs = lib.filterAttrs (_: j: j.dump != null) jobs;

  configFile = json.generate "sealpost.json" {
    version = 1;
    inherit (cfg) instance;
    state_dir = stateDir;
    spool_dir = spool;
    sinks = lib.mapAttrs (_: s: { inherit (s) type settings; }) cfg.sinks;
    reporters = lib.mapAttrs (_: r: { inherit (r) type settings; }) cfg.reporters;
    jobs = lib.mapAttrs
      (_: j: {
        source = { inherit (j.source) type settings; };
        recipients = recipientsOf j;
        inherit (j) sinks reporters;
        optional_sinks = j.optionalSinks;
        zstd_level = j.zstdLevel;
        retry = { max_attempts = j.retry.maxAttempts; backoff = j.retry.backoff; };
      } // lib.optionalAttrs (j.maxPlainBytes != null) { max_plain_bytes = j.maxPlainBytes; }
        // lib.optionalAttrs (recipientsFileOf j != null) { recipients_file = recipientsFileOf j; })
      jobs;
  };

  hasControls = lib.any (r: r.settings ? controls) (lib.attrValues cfg.reporters);

  # Units that talk to the network and read credentials.
  hardened = {
    User = "sealpost";
    Group = "sealpost";
    UMask = "0077";
    LoadCredential = lib.mapAttrsToList (n: p: "${n}:${p}") cfg.credentials;
    ReadWritePaths = [ cfg.dataDir ];
    ProtectSystem = "strict";
    ProtectHome = true;
    PrivateTmp = true;
    PrivateDevices = true;
    NoNewPrivileges = true;
    CapabilityBoundingSet = "";
    AmbientCapabilities = "";
    RestrictAddressFamilies = [ "AF_UNIX" "AF_INET" "AF_INET6" ];
    RestrictNamespaces = true;
    RestrictRealtime = true;
    LockPersonality = true;
    MemoryDenyWriteExecute = true;
    SystemCallArchitectures = "native";
    SystemCallFilter = [ "@system-service" "~@privileged" ];
    ProtectKernelTunables = true;
    ProtectKernelModules = true;
    ProtectKernelLogs = true;
    ProtectControlGroups = true;
    ProtectClock = true;
    ProtectHostname = true;
    ProtectProc = "invisible";
    ProcSubset = "pid";
    RemoveIPC = true;
  };

  env = { SEALPOST_CONFIG = configFile; };
  online = {
    wants = [ "network-online.target" ];
    after = [ "network-online.target" ];
  };

  # Settings of sinks and reporters whose name ends in `_file` and is a bare name.
  bareCredentialRefs = lib.concatMap
    (p: lib.concatMap
      (k:
        let v = p.settings.${k}; in
        lib.optional (lib.hasSuffix "_file" k && builtins.isString v && !(lib.hasInfix "/" v)) { inherit k v; })
      (lib.attrNames p.settings))
    (lib.attrValues cfg.sinks ++ lib.attrValues cfg.reporters)
  ++ lib.concatMap
    (n:
      let v = recipientsFileOf jobs.${n}; in
      lib.optional (v != null && !(lib.hasInfix "/" v)) { k = "jobs.${n} recipients_file"; inherit v; })
    jobNames;
in
{
  options.services.sealpost = {
    enable = mkEnableOption "sealpost, a shipper that seals backup artifacts and posts them offsite";

    package = mkOption {
      type = types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.sealpost;
      defaultText = lib.literalExpression "sealpost.packages.\${system}.sealpost";
      description = "The sealpost package.";
    };

    instance = mkOption {
      type = types.str;
      default = config.networking.hostName;
      defaultText = lib.literalExpression "config.networking.hostName";
      description = "Instance name shown by reporters that cover several hosts.";
    };

    dataDir = mkOption {
      type = types.pathWith { absolute = true; inStore = false; };
      default = "/var/lib/sealpost";
      description = "Holds `spool/` (shared with producers) and `state/` (private).";
    };

    recipients = mkOption {
      type = types.listOf types.str;
      default = [ ];
      example = [ "age1ql3z7hjy54pw3hyww5ayyfg7zqgvc7w3j2elw8zmrj2kg5sfn9aqmcac8p" ];
      description = "Default age recipients (public keys) for all jobs. The host never holds an identity.";
    };

    recipientsFile = mkOption {
      type = types.nullOr types.str;
      default = null;
      example = "age-recipients";
      description = ''
        Default recipients file for all jobs, used in addition to `recipients`: one age
        recipient per line, blank lines and `#` comments ignored. A bare name (no `/`) is
        an entry of `credentials`, so the keys stay out of the Nix store and the generated
        config. It is read each time a run is sealed; if it is missing or holds no
        recipient, the run fails and is not sealed.
      '';
    };

    credentials = mkOption {
      type = types.attrsOf (types.pathWith { absolute = true; inStore = false; });
      default = { };
      example = { telegram-token = "/run/secrets/telegram-token"; };
      description = ''
        Secret files handed to the ship, retry and serve units with `LoadCredential`, by
        credential name. Settings such as `bot_token_file = "telegram-token"` refer to them.
      '';
    };

    sinks = mkOption {
      type = types.attrsOf (pluginType "sink");
      default = { };
      description = "Named sink instances, shared across jobs.";
    };

    reporters = mkOption {
      type = types.attrsOf (pluginType "reporter");
      default = { };
      description = "Named reporter instances, shared across jobs.";
    };

    retryInterval = mkOption {
      type = types.str;
      default = "hourly";
      description = "How often (systemd calendar expression) due retries are picked up with `sealpost ship --all`.";
    };

    jobs = mkOption {
      type = types.attrsOf (types.submodule jobModule);
      default = { };
      description = "Backup jobs, by name.";
    };
  };

  config = mkIf cfg.enable {
    assertions =
      lib.concatMap
        (n: [
          {
            assertion = matches nameRE n;
            message = "services.sealpost.jobs.${n}: invalid job name (want ${nameRE})";
          }
          {
            assertion = recipientsOf jobs.${n} != [ ] || recipientsFileOf jobs.${n} != null;
            message = "services.sealpost.jobs.${n}: no age recipients (set recipients or recipientsFile, on the job or services.sealpost)";
          }
          {
            assertion = jobs.${n}.sinks != [ ];
            message = "services.sealpost.jobs.${n}.sinks must list at least one sink";
          }
          {
            assertion = lib.all (s: cfg.sinks ? ${s}) (jobs.${n}.sinks ++ jobs.${n}.optionalSinks);
            message = "services.sealpost.jobs.${n}: sinks/optionalSinks must name entries of services.sealpost.sinks";
          }
          {
            assertion = lib.all (r: cfg.reporters ? ${r}) jobs.${n}.reporters;
            message = "services.sealpost.jobs.${n}: reporters must name entries of services.sealpost.reporters";
          }
          {
            assertion = jobs.${n}.sinks == lib.unique jobs.${n}.sinks
              && lib.intersectLists jobs.${n}.sinks jobs.${n}.optionalSinks == [ ];
            message = "services.sealpost.jobs.${n}: a sink is listed twice";
          }
        ])
        jobNames
      ++ lib.concatMap
        (k: [{
          assertion = matches nameRE k;
          message = "services.sealpost: invalid sink/reporter name ${k} (want ${nameRE})";
        }])
        (lib.attrNames cfg.sinks ++ lib.attrNames cfg.reporters)
      ++ map
        (r: {
          assertion = cfg.credentials ? ${r.v};
          message = "services.sealpost: setting ${r.k} = \"${r.v}\" names no entry of services.sealpost.credentials";
        })
        bareCredentialRefs;

    environment.systemPackages = [ cfg.package ];
    environment.etc."sealpost/config.json".source = configFile;
    environment.variables.SEALPOST_CONFIG = "/etc/sealpost/config.json";

    users.groups = lib.mkMerge [
      { sealpost = { }; }
      (lib.listToAttrs (map (n: lib.nameValuePair jobs.${n}.group { }) jobNames))
    ];
    users.users = lib.mkMerge ([
      {
        sealpost = {
          isSystemUser = true;
          group = "sealpost";
          description = "sealpost shipper";
          extraGroups = map (n: jobs.${n}.group) jobNames;
        };
      }
    ] ++ lib.concatMap
      (n: map (u: { ${u}.extraGroups = [ jobs.${n}.group ]; })
        (jobs.${n}.producers ++ lib.optional (jobs.${n}.dump != null) jobs.${n}.dump.user))
      jobNames);

    systemd.tmpfiles.rules =
      [
        "d ${cfg.dataDir} 0711 sealpost sealpost -"
        "d ${spool} 0711 sealpost sealpost -"
        "d ${stateDir} 0700 sealpost sealpost -"
      ]
      ++ lib.concatMap
        (n:
          let j = jobs.${n}; d = "${spool}/${n}"; in [
            "d ${d} 0710 sealpost ${j.group} -"
            "d ${d}/incoming 2770 sealpost ${j.group} -"
            "d ${d}/ready 2770 sealpost ${j.group} -"
            "d ${d}/status 2750 sealpost ${j.group} -"
            "d ${d}/work 0700 sealpost sealpost -"
            "d ${d}/failed 0700 sealpost sealpost -"
            "d ${d}/done 0700 sealpost sealpost -"
          ])
        jobNames;

    systemd.services = {
      "sealpost-ship@" = online // {
        description = "Ship sealpost runs of job %i";
        environment = env;
        serviceConfig = hardened // {
          Type = "oneshot";
          ExecStart = "${bin} ship --job %i";
        };
      };

      sealpost-retry = online // {
        description = "Ship due sealpost retries";
        environment = env;
        serviceConfig = hardened // {
          Type = "oneshot";
          ExecStart = "${bin} ship --all";
        };
      };
    }
    // lib.optionalAttrs hasControls {
      sealpost-serve = online // {
        description = "sealpost status and control listener";
        wantedBy = [ "multi-user.target" ];
        environment = env;
        serviceConfig = hardened // {
          ExecStart = "${bin} serve";
          Restart = "on-failure";
          RestartSec = "30s";
        };
      };
    }
    // lib.mapAttrs'
      (n: j:
        let
          d = "${spool}/${n}";
          script = pkgs.writeShellScript "sealpost-dump-${n}" ''
            set -euo pipefail
            ${j.dump.command}
          '';
        in
        lib.nameValuePair "sealpost-dump-${n}" {
          description = "sealpost dump for job ${n}";
          environment = env;
          inherit (j.dump) path;
          serviceConfig = lib.mkMerge [
            (lib.mapAttrs (_: lib.mkDefault) {
              Type = "oneshot";
              User = j.dump.user;
              UMask = "0007";
              ProtectSystem = "strict";
              ProtectHome = true;
              PrivateTmp = true;
              PrivateDevices = true;
              NoNewPrivileges = true;
              CapabilityBoundingSet = "";
              RestrictNamespaces = true;
              RestrictRealtime = true;
              LockPersonality = true;
              ProtectKernelTunables = true;
              ProtectKernelModules = true;
              ProtectKernelLogs = true;
              ProtectControlGroups = true;
              ProtectClock = true;
              ProtectHostname = true;
              SystemCallArchitectures = "native";
              ExecStart = "${bin} produce ${n} -- ${script}";
            })
            # One mount for the whole job dir: separate mounts for incoming/ and ready/
            # would make the commit rename fail with EXDEV. File modes keep the
            # producer out of work/, failed/, done/ and status/.
            { ReadWritePaths = [ d ]; }
            j.dump.serviceConfig
          ];
        })
      dumpJobs;

    systemd.paths = lib.listToAttrs (map
      (n: lib.nameValuePair "sealpost-ship@${n}" {
        description = "Ship sealpost runs of job ${n} when they are ready";
        wantedBy = [ "multi-user.target" ];
        pathConfig.DirectoryNotEmpty = "${spool}/${n}/ready";
      })
      jobNames);

    systemd.timers = {
      sealpost-retry = {
        description = "Pick up due sealpost retries";
        wantedBy = [ "timers.target" ];
        timerConfig = {
          OnCalendar = cfg.retryInterval;
          Persistent = true;
        };
      };
    }
    // lib.mapAttrs'
      (n: j: lib.nameValuePair "sealpost-dump-${n}" {
        description = "Scheduled sealpost dump for job ${n}";
        wantedBy = [ "timers.target" ];
        timerConfig = {
          OnCalendar = j.dump.startAt;
          Persistent = true;
        };
      })
      dumpJobs;
  };
}
