#!/bin/sh
# Brings the Pi's Wi-Fi back when it drops and does not recover (deploy/pi-host.md section 1).
# On 2026-12-12 it stayed down for 6 h 45 min, until a reboot.
#
# Every minute it pings the router, and an outside address only if the router does not answer.
# If neither answers:
#   3 failed checks in a row:  log the Wi-Fi state, restart the connection;
#   6:                         log it again, reload the Wi-Fi driver;
#   every 10 more:             reload the driver again.
# It never reboots. It logs nothing while the network is up.
#
#   wifi-watchdog            run (as root, by wifi-watchdog.service)
#   wifi-watchdog restart    restart the connection once, now
#   wifi-watchdog reload     reload the driver once, now
#
# Each command has a time limit, then a SIGKILL 5 s later for one that ignores SIGTERM: a hung
# NetworkManager must not hang the watchdog.
set -u

IFACE=${WIFI_WATCHDOG_IFACE:-wlan0}
OUTSIDE=${WIFI_WATCHDOG_OUTSIDE:-1.1.1.1}
INTERVAL=60
RESTART_AT=3
RELOAD_AT=6
RELOAD_EVERY=10
CON=

limit() { timeout -k 5 "$@"; }

answers() { limit 15 ping -n -q -c 3 -W 2 -I "$IFACE" "$1" >/dev/null 2>&1; }

network_up() {
    router=$(limit 10 ip -4 route show default dev "$IFACE" 2>/dev/null | awk '$2 == "via" {print $3; exit}')
    [ -n "$router" ] || return 1
    answers "$router" || answers "$OUTSIDE"
}

# The profile in use, by UUID. A dropped device no longer names it, so keep the last one seen.
remember_connection() {
    uuid=$(limit 10 nmcli -g GENERAL.CON-UUID device show "$IFACE" 2>/dev/null)
    case $uuid in ''|--) ;; *) CON=$uuid ;; esac
}

show() { echo "+ $*"; limit 10 "$@" 2>&1 || echo "(exit $?)"; }

log_state() {
    show nmcli -f GENERAL.STATE,GENERAL.REASON,IP4.ADDRESS,IP4.GATEWAY device show "$IFACE"
    show iw dev "$IFACE" link
    show rfkill list
    echo "+ dmesg (Wi-Fi lines)"
    limit 10 dmesg 2>&1 | grep -iE "brcm|cfg80211|$IFACE|mmc1" | tail -n 20
}

restart_connection() {
    remember_connection
    # Started while the Wi-Fi was already down: take the first Wi-Fi profile.
    [ -n "$CON" ] || CON=$(limit 10 nmcli -g UUID,TYPE connection show | awk -F: '$2 == "802-11-wireless" {print $1; exit}')
    if [ -z "$CON" ]; then
        echo "no Wi-Fi profile found"
        return 1
    fi
    echo "restarting the connection $CON"
    limit 60 nmcli --wait 45 connection up uuid "$CON" ifname "$IFACE" 2>&1
}

reload_driver() {
    remember_connection
    echo "reloading the Wi-Fi driver"
    # rmmod, not modprobe -r: that would also unload cfg80211, which holds the Wi-Fi country.
    # The vendor modules depend on brcmfmac, so they go first; a kernel has some or none of them.
    # Reconnect whatever happens, but report a reload that did not happen: if brcmfmac stays
    # loaded, modprobe succeeds without reloading it.
    reloaded=0
    for m in brcmfmac_cyw brcmfmac_wcc brcmfmac_bca; do limit 30 rmmod "$m" 2>/dev/null; done
    limit 30 rmmod brcmfmac 2>&1 || { echo "could not unload brcmfmac"; reloaded=1; }
    sleep 2
    limit 30 modprobe brcmfmac 2>&1 || { echo "could not load brcmfmac"; reloaded=1; }
    sleep 10
    restart_connection || return
    return "$reloaded"
}

case ${1:-run} in
    restart) restart_connection; exit ;;
    reload) reload_driver; exit ;;
    run) ;;
    *) echo "usage: $0 [restart|reload]" >&2; exit 2 ;;
esac

echo "watching $IFACE"
fails=0
while :; do
    if network_up; then
        if [ "$fails" -gt 0 ]; then
            echo "network back after $fails failed checks, $(( $(date +%s) - since )) s after the first"
        fi
        fails=0
        remember_connection
    else
        [ "$fails" -gt 0 ] || since=$(date +%s)
        fails=$((fails + 1))
        echo "no answer from the router or $OUTSIDE (failed check $fails)"
        if [ "$fails" -eq "$RESTART_AT" ]; then
            log_state
            restart_connection
        elif [ "$fails" -ge "$RELOAD_AT" ] && [ $(( (fails - RELOAD_AT) % RELOAD_EVERY )) -eq 0 ]; then
            log_state
            reload_driver
        fi
    fi
    sleep "$INTERVAL"
done
