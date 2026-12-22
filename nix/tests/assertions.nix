# Evaluation-time checks: bad configurations are rejected with useful messages.
{ pkgs, self }:
let
  inherit (pkgs) lib;
  failures = sealpost:
    let
      sys = pkgs.nixos {
        imports = [ self.nixosModules.default ];
        services.sealpost = { enable = true; } // sealpost;
        fileSystems."/" = { device = "none"; fsType = "tmpfs"; };
        boot.loader.grub.enable = false;
      };
    in
    map (a: a.message) (lib.filter (a: !a.assertion) sys.config.assertions);
  has = needle: msgs: lib.any (m: lib.hasInfix needle m) msgs;
  bad = failures {
    jobs.Bad_Name = { sinks = [ "missing" ]; reporters = [ "nope" ]; };
    sinks.offsite = { type = "local"; settings.dir_file = "no-such-credential"; };
  };
  good = failures {
    recipients = [ "age150qvky4cdk3zetq72m6f6ghjvh5f9ld9r4dl4t5zhw0cadtk8fuskx0u04" ];
    sinks.offsite.type = "local";
    jobs.example-app.sinks = [ "offsite" ];
  };
  # Recipients only from a credential file: valid, but the name must exist.
  fromFile = failures {
    recipientsFile = "age-recipients";
    credentials.age-recipients = "/run/secrets/age-recipients";
    sinks.offsite.type = "local";
    jobs.example-app.sinks = [ "offsite" ];
  };
  fileWithoutCredential = failures {
    sinks.offsite.type = "local";
    jobs.example-app = { sinks = [ "offsite" ]; recipientsFile = "age-recipients"; };
  };
  checks = {
    "recipients file passes" = fromFile == [ ];
    "recipients file needs its credential" = has "jobs.example-app recipients_file" fileWithoutCredential
      && !(has "no age recipients" fileWithoutCredential);
    "invalid job name" = has "invalid job name" bad;
    "missing recipients" = has "no age recipients" bad;
    "unknown sink" = has "sinks/optionalSinks must name" bad;
    "unknown reporter" = has "reporters must name" bad;
    "unknown credential" = has "names no entry of services.sealpost.credentials" bad;
    "valid config passes" = good == [ ];
  };
  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) checks);
in
pkgs.runCommand "sealpost-module-assertions" { } ''
  ${if failed == [ ] then "touch $out" else "echo 'failed: ${lib.concatStringsSep ", " failed}' >&2; exit 1"}
''
