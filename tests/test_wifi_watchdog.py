"""deploy/wifi-watchdog.sh: restarts the Pi's Wi-Fi only when it is really down, step by step, and
never reboots. Every command that could touch a network is a fake, first on PATH."""
import os
import subprocess
from pathlib import Path

import pytest

DEPLOY = Path(__file__).resolve().parents[1] / "deploy"
SCRIPT = DEPLOY / "wifi-watchdog.sh"
ROUTER, OUTSIDE = "192.0.2.1", "1.1.1.1"
LOG = 'echo "$(basename "$0") $*" >> "$FAKE/calls"\n'
FAKES = {
    # The minute's sleep ends a check. After the last one, stop the watchdog (our parent).
    "sleep": '[ "$1" = 60 ] || exit 0\nn=$(($(cat "$FAKE/round") + 1)); echo $n > "$FAKE/round"\n'
             '[ $n -lt "$ROUNDS" ] || kill $PPID\n',
    "ip": f'[ -e "$FAKE/no-route" ] || echo "default via {ROUTER} proto dhcp src 192.0.2.9 metric 600"\n',
    # `up` lists, per round, who answers: r(outer), o(utside) or - (nobody).
    "ping": 'for a; do :; done\nc=$(cut -c $(($(cat "$FAKE/round") + 1)) "$FAKE/up")\n'
            f'case $c$a in r{ROUTER}|o{OUTSIDE}) exit 0 ;; esac\nexit 1\n',
    "nmcli": LOG + 'case "$*" in\n'
             '*CON-UUID*) [ -e "$FAKE/no-route" ] || echo uuid-active ;;\n'
             '"-g UUID,TYPE connection show") printf "uuid-lo:loopback\\nuuid-saved:802-11-wireless\\n" ;;\n'
             'esac\n',
    **{c: LOG for c in ("iw", "rfkill", "dmesg", "rmmod", "modprobe", "reboot", "shutdown", "systemctl")},
}


@pytest.fixture
def watchdog(tmp_path):
    fake = tmp_path / "bin"
    fake.mkdir()
    for name, body in FAKES.items():
        (fake / name).write_text("#!/bin/sh\n" + body)
        (fake / name).chmod(0o755)

    def run(up="", *args, route=True):
        (tmp_path / "round").write_text("0\n")
        (tmp_path / "up").write_text(up + "\n")
        (tmp_path / "calls").write_text("")
        if not route:
            (tmp_path / "no-route").touch()
        env = dict(os.environ, PATH=f"{fake}:{os.environ['PATH']}", FAKE=str(tmp_path), ROUNDS=str(len(up)))
        p = subprocess.run(["/bin/sh", str(SCRIPT), *args], env=env, capture_output=True, text=True, timeout=60)
        calls = (tmp_path / "calls").read_text().splitlines()
        assert not [c for c in calls if c.split()[0] in ("reboot", "shutdown", "systemctl")]
        return p, calls

    return run


def restarts(calls):
    return [c for c in calls if "connection up" in c]


def reloads(calls):
    return [c for c in calls if c == "modprobe brcmfmac"]


def test_a_healthy_network_is_left_alone_and_logs_nothing(watchdog):
    p, calls = watchdog("rrrrr")
    assert p.stdout == "watching wlan0\n" and p.stderr == ""
    assert not restarts(calls) and not reloads(calls)


def test_a_router_that_ignores_pings_is_not_an_outage(watchdog):
    p, calls = watchdog("oooooooo")
    assert p.stdout == "watching wlan0\n" and not restarts(calls)


def test_two_failed_checks_do_nothing_and_the_count_starts_again(watchdog):
    p, calls = watchdog("--r--r")
    assert not restarts(calls) and p.stdout.count("network back after 2 failed checks") == 2


def test_the_third_failed_check_logs_the_state_then_restarts_the_connection_once(watchdog):
    p, calls = watchdog("r---rr")
    assert restarts(calls) == ["nmcli --wait 45 connection up uuid uuid-active ifname wlan0"]
    assert calls.index("iw dev wlan0 link") < calls.index(restarts(calls)[0])
    assert not reloads(calls) and "network back after 3 failed checks" in p.stdout


def test_the_driver_is_reloaded_at_the_sixth_failed_check_and_every_tenth_after(watchdog):
    assert len(reloads(watchdog("-" * 5)[1])) == 0
    assert len(reloads(watchdog("-" * 15)[1])) == 1
    _, calls = watchdog("-" * 16)
    assert len(reloads(calls)) == 2 and len(restarts(calls)) == 3
    assert calls.index("rmmod brcmfmac_cyw") < calls.index("rmmod brcmfmac") < calls.index("modprobe brcmfmac")


def test_no_route_counts_as_down_and_a_saved_profile_is_used(watchdog):
    _, calls = watchdog("rrr", route=False)
    assert restarts(calls) == ["nmcli --wait 45 connection up uuid uuid-saved ifname wlan0"]


def test_each_step_can_be_run_by_hand(watchdog):
    _, calls = watchdog("", "restart")
    assert len(restarts(calls)) == 1 and not reloads(calls)
    _, calls = watchdog("", "reload")
    assert len(restarts(calls)) == 1 and len(reloads(calls)) == 1
    p, calls = watchdog("", "nonsense")
    assert p.returncode == 2 and not calls


def test_root_runs_an_installed_copy_not_the_recorders_checkout():
    unit = (DEPLOY / "wifi-watchdog.service").read_text()
    assert "\nExecStart=/usr/local/sbin/wifi-watchdog\n" in unit and "\nRestart=always\n" in unit
    assert "ProtectKernelModules" not in unit                  # it reloads the driver
    runbook = (DEPLOY / "pi-host.md").read_text()
    assert "deploy/wifi-watchdog.sh /usr/local/sbin/wifi-watchdog" in runbook
