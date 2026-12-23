# NixOS VM test: dump -> ship (telegram sink against a fake Bot API) -> status -> restore.
{ pkgs, self, fakebot }:
let
  # Throwaway key pair used only by this test.
  recipient = "age150qvky4cdk3zetq72m6f6ghjvh5f9ld9r4dl4t5zhw0cadtk8fuskx0u04";
  identity = pkgs.writeText "test-identity" "AGE-SECRET-KEY-1KKFHAYAF4WYU7U3HV3GDK6RVQWTT8XE00YTTZ98G7TCKR9LW926QKAKH0A\n";
  spool = "/var/lib/sealpost/spool/example-app";
in
pkgs.testers.runNixOSTest {
  name = "sealpost";

  nodes.machine = { pkgs, ... }: {
    imports = [ self.nixosModules.default ];

    users.users.example = { isNormalUser = true; };
    users.users.other = { isNormalUser = true; };
    environment.systemPackages = [ pkgs.jq ];

    systemd.services.fakebot = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = "${fakebot}/bin/fakebot --listen 127.0.0.1:8081";
    };

    # Secret outside the module: readable by root only.
    environment.etc."test-secrets/telegram-token" = { text = "123456:test-token\n"; mode = "0400"; };
    environment.etc."test-secrets/age-recipients" = { text = "# test key\n${recipient}\n"; mode = "0400"; };

    services.sealpost = {
      enable = true;
      # From a credential, so the key is in neither the store nor the config.
      recipientsFile = "age-recipients";
      credentials.age-recipients = "/etc/test-secrets/age-recipients";
      credentials.telegram-token = "/etc/test-secrets/telegram-token";
      sinks.offsite = {
        type = "telegram";
        settings = {
          bot_token_file = "telegram-token";
          chat_id = -1001234567890;
          api_url = "http://127.0.0.1:8081";
          part_bytes = 200000;
        };
      };
      reporters.status.type = "status-file";
      reporters.chat = {
        type = "telegram";
        settings = {
          bot_token_file = "telegram-token";
          chat_id = -1001234567890;
          api_url = "http://127.0.0.1:8081";
          controls.allowed_user_ids = [ 7 ];
        };
      };
      jobs.example-app = {
        producers = [ "example" ];
        sinks = [ "offsite" ];
        reporters = [ "status" "chat" ];
        dump = {
          user = "example";
          command = ''
            cp /srv/expected/random.bin "$SEALPOST_OUT/random.bin"
            mkdir "$SEALPOST_OUT/sub"
            echo hello > "$SEALPOST_OUT/sub/hello.txt"
          '';
        };
      };
    };
  };

  testScript = ''
    import json

    machine.wait_for_unit("multi-user.target")
    machine.wait_for_unit("fakebot.service")

    machine.succeed("mkdir -p /srv/expected && head -c 600000 /dev/urandom > /srv/expected/random.bin && chmod 644 /srv/expected/random.bin")

    # Layout and modes.
    out = machine.succeed("stat -c '%a %U:%G' ${spool}/incoming ${spool}/ready ${spool}/work ${spool}/status /var/lib/sealpost/state")
    assert out.split("\n")[:5] == ["2770 sealpost:sealpost-example-app", "2770 sealpost:sealpost-example-app", "700 sealpost:sealpost", "2750 sealpost:sealpost-example-app", "700 sealpost:sealpost"], out
    machine.succeed("id -nG sealpost | grep -qw sealpost-example-app")
    machine.succeed("id -nG example | grep -qw sealpost-example-app")
    machine.fail("grep -q ${recipient} /etc/sealpost/config.json")

    # Scheduled dump unit, then the path unit ships it.
    machine.succeed("systemctl start sealpost-dump-example-app.service || { journalctl -u sealpost-dump-example-app --no-pager >&2; exit 1; }")
    machine.wait_until_succeeds("jq -e '.state == \"succeeded\"' ${spool}/status/latest.json", timeout=120)
    # Remembered by id: runs made in the same second don't sort by age.
    first = machine.succeed("jq -r .run ${spool}/status/latest.json").strip()
    machine.succeed("ls ${spool}/ready | wc -l | grep -qx 0")
    machine.succeed("ls ${spool}/work | wc -l | grep -qx 0")  # plain run deleted after success

    # A second run produced by the producer user itself (path unit trigger).
    machine.succeed("su example -s /bin/sh -c 'SEALPOST_CONFIG=/etc/sealpost/config.json sealpost produce example-app -- sh -c \"echo second > \\$SEALPOST_OUT/two.txt\"'")
    machine.wait_until_succeeds("test $(ls ${spool}/status/runs/*.json | wc -l) -eq 2", timeout=120)

    # Producer can read the status but not change it, and cannot see private paths.
    machine.succeed("su example -s /bin/sh -c 'jq -e .state ${spool}/status/latest.json'")
    machine.succeed("su example -s /bin/sh -c 'jq -e .state ${spool}/status/runs/*.json'")
    machine.fail("su example -s /bin/sh -c 'echo x >> ${spool}/status/latest.json'")
    machine.fail("su example -s /bin/sh -c 'touch ${spool}/status/new'")
    machine.fail("su example -s /bin/sh -c 'ls ${spool}/work'")
    machine.fail("su example -s /bin/sh -c 'ls /var/lib/sealpost/state'")
    machine.fail("su example -s /bin/sh -c 'cat /etc/test-secrets/telegram-token'")
    machine.fail("su other -s /bin/sh -c 'ls ${spool}'")
    # The status file carries no recipients.
    machine.fail("grep -q age1 ${spool}/status/latest.json")

    rec = json.loads(machine.succeed("cat ${spool}/status/latest.json"))
    assert rec["sinks"][0]["state"] == "succeeded", rec

    # Restore with the test identity (token is root-only; restore as root, sink built from flags).
    machine.succeed("cp ${identity} /root/id.txt")
    machine.succeed(
        "sealpost restore --sink telegram --set bot_token_file=/etc/test-secrets/telegram-token"
        " --set api_url=http://127.0.0.1:8081 --from ${spool}/status/runs/" + first + ".json"
        " --identity /root/id.txt --out /root/restored"
    )
    machine.succeed("cmp /root/restored/random.bin /srv/expected/random.bin")
    assert machine.succeed("cat /root/restored/sub/hello.txt") == "hello\n"

    # Telegram reporter: pinned status message, and /status through `sealpost serve`.
    machine.wait_for_unit("sealpost-serve.service")
    def bot():
        return json.loads(machine.succeed("curl -sf http://127.0.0.1:8081/_test/messages"))["result"]
    machine.wait_until_succeeds("curl -sf http://127.0.0.1:8081/_test/messages | jq -e '.result.pinned | length == 1'")
    st = [m for m in bot()["messages"] if m["text"].startswith("sealpost status")]
    assert len(st) == 1 and "example-app: ok" in st[0]["text"], st
    inject = "curl -sf -G http://127.0.0.1:8081/_test/inject --data-urlencode chat=-1001234567890 --data-urlencode "
    machine.succeed(inject + "user=8 --data-urlencode text=/jobs")  # not allowed: no answer
    machine.succeed(inject + "user=7 --data-urlencode text=/jobs")
    machine.wait_until_succeeds("curl -sf http://127.0.0.1:8081/_test/messages | jq -e '[.result.messages[] | select(.text | startswith(\"example-app: source spool\"))] | length == 1'")
    machine.succeed("systemctl is-active sealpost-serve.service")

    # Hardening of the network-facing unit stays low.
    machine.succeed("systemd-analyze security --threshold=30 --no-pager sealpost-ship@example-app.service >&2")
    machine.succeed("systemd-analyze security --threshold=30 --no-pager sealpost-serve.service >&2")
    machine.succeed("systemd-analyze security --threshold=50 --no-pager sealpost-dump-example-app.service >&2")
  '';
}
