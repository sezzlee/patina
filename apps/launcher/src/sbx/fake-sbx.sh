#!/bin/sh
set -eu

verb=$1
if [ "$verb" != policy ]; then
    printf '%s\n' "$@" > "$FIXTURE/$verb.args"
fi
shift

policy_rules() {
    if [ -f "$FIXTURE/$1" ]; then
        cat "$FIXTURE/$1"
        return
    fi
    cat <<'RULES'
{
  "rules": [
    {"id":"default-fs-read-allow-all","resource_type":"filesystem:read","decision":"allow","resources":["**"]},
    {"id":"default-fs-write-allow-all","resource_type":"filesystem:write","decision":"allow","resources":["**"]},
    {"id":"default-deny-all","resource_type":"network","decision":"deny","resources":["**"]}
RULES
    if [ "$1" = effective ]; then
        if [ -f "$FIXTURE/network_allows" ]; then
            while IFS= read -r resource; do
                printf '    ,{"scope":"sandbox","resource_type":"network","decision":"allow","resources":["%s"]}\n' "$resource"
            done < "$FIXTURE/network_allows"
        else
            printf '    ,{"scope":"sandbox","resource_type":"network","decision":"deny","resources":["**"]}\n'
        fi
    fi
    printf '  ]\n}\n'
}

policy_check() {
    if [ -f "$FIXTURE/$1" ]; then
        cat "$FIXTURE/$1"
    else
        printf '{"action":"net:connect:tcp","allowed":false,"context":"%s","deny_kind":"%s","governance":{"active":false},"resource_type":"net:domain","resource_value":"%s","target":"%s","type":"network"}\n' \
            "$2" "$3" "$4" "$4"
    fi
    exit "$(cat "$FIXTURE/check_exit")"
}

case "$verb" in
    create) cp "$1/spec.yaml" "$FIXTURE/kit.yaml" ;;
    template) cat "$FIXTURE/templates" ;;
    settings)
        [ "$*" = 'get ssh.agentForwardingEnabled --json' ] || exit 9
        printf '{"default":true,"key":"%s","value":%s}\n' "$2" "$(cat "$FIXTURE/ssh_forwarding")" ;;
    daemon) printf '{"status":"running","socket":"%s/daemon.sock"}\n' "$FIXTURE" ;;
    exec)
        if [ "$#" -eq 8 ] && [ "$8" = --wait-for-lease ]; then
            if [ -f "$FIXTURE/policy-after-start" ]; then
                cp "$FIXTURE/policy-after-start" "$FIXTURE/effective"
            fi
            printf '\001'
            dd bs=1 count=1 of=/dev/null 2>/dev/null
        fi
        exec cat ;;
    ls) cat "$FIXTURE/inventory" ;;
    stop)
        printf '[{"name":"%s","status":"stopped"}]\n' "$1" > "$FIXTURE/inventory" ;;
    version) printf '{"client":{"version":"0.54.1"},"server":{"version":"0.54.1"}}\n' ;;
    policy)
        case "$1:$#" in
            ls:2) policy_rules global ;;
            ls:3) policy_rules effective ;;
            check:4) policy_check global_check global implicit "$4" ;;
            check:6)
                denial=explicit
                if [ -f "$FIXTURE/network_allows" ]; then denial=implicit; fi
                policy_check effective_check "$4" "$denial" "$6" ;;
            allow:6)
                [ "$2" = network ] && [ "$3" = --sandbox ] && [ "$6" = --no-input ] || exit 9
                printf '%s\n' "$5" >> "$FIXTURE/network_allows" ;;
            rm:7)
                [ "$2" = network ] && [ "$3" = --sandbox ] && [ "$5" = --resource ] &&
                    [ "$6" = '**' ] && [ "$7" = --no-input ] || exit 9 ;;
            *) exit 9 ;;
        esac ;;
    rm)
        case "$(cat "$FIXTURE/remove_mode")" in
            timeout) exec sleep 30 ;;
            ambiguous) echo 'ambiguous'; exit 42 ;;
            success_without_removal) exit 0 ;;
            remove)
                sed -E 's/\{"name":"'"$3"'"\},?//; s/,\]/]/' "$FIXTURE/inventory" > "$FIXTURE/next"
                mv "$FIXTURE/next" "$FIXTURE/inventory" ;;
            *) exit 9 ;;
        esac ;;
    *) exit 9 ;;
esac
