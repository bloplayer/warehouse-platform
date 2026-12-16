#!/bin/bash
set -euo pipefail

for name in "$DORIS_DATABASE" "$DORIS_STAGE_DATABASE" "$DORIS_WRITER_USER" "$DORIS_READER_USER"; do
  if [[ ! "$name" =~ ^[a-z][a-z0-9_]{0,63}$ ]]; then
    echo 'Doris database or username has an invalid format' >&2
    exit 2
  fi
done
if [[ "$DORIS_DATABASE" == "$DORIS_STAGE_DATABASE" || "$DORIS_WRITER_USER" == "$DORIS_READER_USER" ||
      "$DORIS_WRITER_USER" == root || "$DORIS_WRITER_USER" == admin ||
      "$DORIS_READER_USER" == root || "$DORIS_READER_USER" == admin ]]; then
  echo 'Set separate Doris databases and non-administrative application users' >&2
  exit 2
fi
for secret in "$DORIS_ROOT_PASSWORD" "$DORIS_WRITER_PASSWORD" "$DORIS_READER_PASSWORD"; do
  if [[ ! "$secret" =~ ^[A-Za-z0-9_.~!@%+=^/-]{16,128}$ ]]; then
    echo 'Doris passwords must use 16–128 URL/base64-safe characters' >&2
    exit 2
  fi
done

mysql_root() {
  mysql --protocol=TCP --host=doris-fe --port=9030 --user=root --ssl-mode=DISABLED --connect-timeout=5 --batch --skip-column-names "$@"
}

export MYSQL_PWD="$DORIS_ROOT_PASSWORD"
for attempt in {1..60}; do
  if mysql_root -e 'SELECT 1' >/dev/null 2>&1; then break; fi
  if MYSQL_PWD='' mysql_root -e 'SELECT 1' >/dev/null 2>&1; then
    MYSQL_PWD='' mysql_root >/dev/null 2>&1 <<SQL || { echo 'Could not initialize Doris root credentials' >&2; exit 1; }
SET PASSWORD FOR 'root'@'%' = PASSWORD('$DORIS_ROOT_PASSWORD');
SQL
    break
  fi
  if [[ "$attempt" -eq 60 ]]; then echo 'Doris authentication unavailable' >&2; exit 1; fi
  sleep 2
done

mysql_root >/dev/null 2>&1 <<SQL || { echo 'Doris database or privilege initialization failed' >&2; exit 1; }
SET PASSWORD FOR 'admin'@'%' = PASSWORD('$DORIS_ROOT_PASSWORD');
CREATE DATABASE IF NOT EXISTS \`$DORIS_DATABASE\`;
CREATE DATABASE IF NOT EXISTS \`$DORIS_STAGE_DATABASE\`;
CREATE USER IF NOT EXISTS '$DORIS_WRITER_USER'@'%' IDENTIFIED BY '$DORIS_WRITER_PASSWORD';
CREATE USER IF NOT EXISTS '$DORIS_READER_USER'@'%' IDENTIFIED BY '$DORIS_READER_PASSWORD';
SET PASSWORD FOR '$DORIS_WRITER_USER'@'%' = PASSWORD('$DORIS_WRITER_PASSWORD');
SET PASSWORD FOR '$DORIS_READER_USER'@'%' = PASSWORD('$DORIS_READER_PASSWORD');
GRANT CREATE_PRIV, DROP_PRIV, LOAD_PRIV, SELECT_PRIV ON internal.\`$DORIS_DATABASE\`.* TO '$DORIS_WRITER_USER'@'%';
GRANT CREATE_PRIV, DROP_PRIV, LOAD_PRIV, SELECT_PRIV ON internal.\`$DORIS_STAGE_DATABASE\`.* TO '$DORIS_WRITER_USER'@'%';
GRANT SELECT_PRIV ON internal.\`$DORIS_DATABASE\`.* TO '$DORIS_READER_USER'@'%';
SQL
echo 'Doris databases and service permissions ready'
