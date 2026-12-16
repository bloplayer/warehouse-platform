#!/bin/bash
set -euo pipefail

if [[ -f /scheduler-state/.initialized ]]; then
  export SPRING_SQL_INIT_MODE=never
else
  export SPRING_SQL_INIT_MODE=always
fi
cd /opt/dolphinscheduler
exec /bin/bash ./bin/start.sh
