#!/bin/sh
set -eu
if [ -n "${RUN_UID:-}" ]; then
    # Hadoop resolves its local user through the system account database.
    if ! getent passwd "$RUN_UID" >/dev/null; then
        printf 'spark%s:x:%s:%s:Spark worker:/tmp:/bin/sh\n' "$RUN_UID" "$RUN_UID" "$RUN_GID" >> /etc/passwd
    fi
    exec setpriv --reuid="$RUN_UID" --regid="$RUN_GID" --clear-groups "$@"
fi
exec "$@"
