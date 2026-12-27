#!/bin/sh
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# computeMCP non-setuid sudo shim for Apptainer fakeroot sandboxes.
#
# The sandbox runtime runs without a global libfakeroot preload.  This shim
# gives privileged commands a short-lived /usr/bin/fakeroot environment so
# package managers, keyring helpers, file writers and ownership changes see a
# fake root user while background descendants of the normal login shell remain
# clean.  It grants no password authentication and never changes host state:
# the fake root only exists inside the container namespace.
set -eu

usage() {
    echo "usage: sudo [-EHn] [-u root] [NAME=VALUE]... [--] command [args...]" >&2
    exit 1
}

check_user() {
    case "$1" in
        root|0) ;;
        *)
            echo "sudo: only root (-u root or -u 0) is supported in computeMCP fakeroot containers (requested: $1)." >&2
            exit 1
            ;;
    esac
}

HOME_OVERRIDE=0
ASSIGNMENTS_ALLOWED=1

while [ "$#" -gt 0 ]; do
    case "$1" in
        --)
            ASSIGNMENTS_ALLOWED=0
            shift
            break
            ;;
        -E|-n)
            shift
            ;;
        -H)
            HOME_OVERRIDE=1
            shift
            ;;
        -i|-s|--login|--shell)
            echo "sudo: interactive login or shell options (-i/-s) are not supported in computeMCP fakeroot containers; run a non-interactive command in the existing session instead." >&2
            exit 1
            ;;
        -u)
            [ "$#" -ge 2 ] || {
                echo "sudo: -u requires a user argument." >&2
                exit 1
            }
            check_user "$2"
            shift 2
            ;;
        --user)
            [ "$#" -ge 2 ] || {
                echo "sudo: --user requires a user argument." >&2
                exit 1
            }
            check_user "$2"
            shift 2
            ;;
        -u=*|--user=*)
            check_user "${1#*=}"
            shift
            ;;
        -?*)
            CLUSTER="${1#-}"
            if [ -z "$CLUSTER" ]; then
                break
            fi
            while [ -n "$CLUSTER" ]; do
                CHAR="${CLUSTER%"${CLUSTER#?}"}"
                CLUSTER="${CLUSTER#?}"
                case "$CHAR" in
                    E|n) ;;
                    H) HOME_OVERRIDE=1 ;;
                    i|s)
                        echo "sudo: interactive login or shell options (-i/-s) are not supported in computeMCP fakeroot containers; run a non-interactive command in the existing session instead." >&2
                        exit 1
                        ;;
                    u)
                        if [ -n "$CLUSTER" ]; then
                            check_user "$CLUSTER"
                            CLUSTER=""
                        else
                            [ "$#" -ge 2 ] || {
                                echo "sudo: -u requires a user argument." >&2
                                exit 1
                            }
                            check_user "$2"
                            shift
                        fi
                        ;;
                    *)
                        echo "sudo: unsupported option: -$CHAR" >&2
                        exit 1
                        ;;
                esac
            done
            shift
            ;;
        *)
            break
            ;;
    esac
done

[ "$#" -gt 0 ] || usage

ENV_COUNT=0
if [ "$ASSIGNMENTS_ALLOWED" = 1 ]; then
    for ARG in "$@"; do
        case "$ARG" in
            *=*)
                ENV_NAME="${ARG%%=*}"
                case "$ENV_NAME" in
                    ''|[0-9]*|*[!A-Za-z0-9_]*)
                        echo "sudo: invalid environment variable assignment: $ARG" >&2
                        exit 1
                        ;;
                esac
                ENV_COUNT=$((ENV_COUNT + 1))
                ;;
            *)
                break
                ;;
        esac
    done
    if [ "$ENV_COUNT" -gt 0 ]; then
        # Drop an optional `--` after the leading assignments: GNU env stops
        # option parsing at the first assignment operand and would treat a
        # later `--` as the command name.
        ARG_INDEX=0
        HAS_SEPARATOR=0
        for ARG in "$@"; do
            if [ "$ARG_INDEX" -eq "$ENV_COUNT" ]; then
                if [ "$ARG" = "--" ]; then
                    HAS_SEPARATOR=1
                fi
                break
            fi
            ARG_INDEX=$((ARG_INDEX + 1))
        done
        if [ "$HAS_SEPARATOR" = 1 ]; then
            ROTATE=$ENV_COUNT
            while [ "$ROTATE" -gt 0 ]; do
                FIRST_ARG="$1"
                shift
                set -- "$@" "$FIRST_ARG"
                ROTATE=$((ROTATE - 1))
            done
            shift
            ROTATE=$(($# - ENV_COUNT))
            while [ "$ROTATE" -gt 0 ]; do
                FIRST_ARG="$1"
                shift
                set -- "$@" "$FIRST_ARG"
                ROTATE=$((ROTATE - 1))
            done
        fi
    fi
    [ "$ENV_COUNT" -lt "$#" ] || usage
fi

if [ "$HOME_OVERRIDE" = 1 ]; then
    HOME=/root
    export HOME
fi

# A command invoked inside an existing fakeroot environment (including a nested
# sudo from a command started by this shim) must not start a second faked
# daemon.  The shim marker alone is not proof of a live fakeroot: require
# FAKEROOTKEY plus a loaded libfakeroot (or the equivalent preload when maps is
# unreadable).  Execute inside a live fakeroot directly; otherwise strip stale
# variables below and start a fresh short-lived fakeroot instance.
FAKEROOT_LIVE=0
if [ -n "${FAKEROOTKEY:-}" ]; then
    if [ -r /proc/self/maps ]; then
        while IFS= read -r MAP_LINE; do
            case "$MAP_LINE" in
                *libfakeroot*)
                    FAKEROOT_LIVE=1
                    break
                    ;;
            esac
        done < /proc/self/maps
    else
        case "${LD_PRELOAD:-}" in
            *libfakeroot*) FAKEROOT_LIVE=1 ;;
        esac
    fi
fi
if [ "$FAKEROOT_LIVE" = 1 ]; then
    FAKEROOTDONTTRYCHOWN=1
    export FAKEROOTDONTTRYCHOWN
    if [ "$ENV_COUNT" -gt 0 ]; then
        exec env "$@"
    fi
    exec "$@"
fi

# Remove stale fakeroot state from the enclosing environment before starting a
# fresh short-lived fakeroot instance.  PATH, CUDA_VISIBLE_DEVICES and a valid
# LD_LIBRARY_PATH stay untouched.
unset LD_PRELOAD FAKEROOTKEY FAKEROOTUID FAKEROOTGID FAKEROOTEUID \
    FAKEROOTEGID FAKEROOTFUID FAKEROOTFGID FAKEROOTSUID FAKEROOTSGID \
    FAKEROOTDONTTRYCHOWN FAKEROOTNOCHOWN FAKEROOT_FD_BASE \
    FAKED_MODE COMPUTEMCP_SUDO_FAKEROOT_ACTIVE

FAKEROOTDONTTRYCHOWN=1
export FAKEROOTDONTTRYCHOWN

FAKEROOT_BIN="${COMPUTEMCP_SUDO_FAKEROOT:-/usr/bin/fakeroot}"
if [ ! -x "$FAKEROOT_BIN" ]; then
    if [ -x /usr/bin/fakeroot-sysv ]; then
        FAKEROOT_BIN=/usr/bin/fakeroot-sysv
    else
        echo "sudo: /usr/bin/fakeroot is missing; the fakeroot package must remain installed in the sandbox." >&2
        exit 1
    fi
fi

COMPUTEMCP_SUDO_FAKEROOT_ACTIVE=1
export COMPUTEMCP_SUDO_FAKEROOT_ACTIVE
if [ "$ENV_COUNT" -gt 0 ]; then
    exec "$FAKEROOT_BIN" -- env "$@"
fi
exec "$FAKEROOT_BIN" -- "$@"
