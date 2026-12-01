#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./cache.lib
. "$CUR_DIR"/cache.lib

CACHE_NAME='local_disk_cached'

# Explicitly select `pread_threadpool`: on platforms without `RWF_NOWAIT`, the
# server otherwise defaults to `pread`. Small buffers exercise repeated refills.
READ_CACHED="enable_filesystem_cache = 1, local_filesystem_read_prefetch = 1, local_filesystem_read_method = 'pread_threadpool', max_read_buffer_size_remote_fs = 32768, use_reader_executor = 0"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_prefetch SYNC"
drop_filesystem_cache $CACHE_NAME

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_prefetch (x UInt64, a UInt64, b UInt64, c String)
    ENGINE = MergeTree ORDER BY x
    SETTINGS storage_policy = 'local_disk_cached', min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO t_prefetch
    SELECT number, number * 3, number * 7, toString(number % 1000)
    FROM numbers(500000)"

QUERY="SELECT count(), sum(a), sum(b), sum(length(c)) FROM t_prefetch"

expected=$(${CLICKHOUSE_CLIENT} --query "$QUERY SETTINGS enable_filesystem_cache = 0, local_filesystem_read_prefetch = 1")

drop_filesystem_cache $CACHE_NAME
echo 'Cold read (read-through into cache) with prefetch'
qid="cold_prefetch_${CLICKHOUSE_TEST_UNIQUE_NAME}"
got=$(${CLICKHOUSE_CLIENT} --query_id "$qid" --query "$QUERY SETTINGS $READ_CACHED, log_queries = 1, log_profile_events = 1")
[ "$got" = "$expected" ] && echo OK || echo "MISMATCH: $expected vs $got"
${CLICKHOUSE_CLIENT} --query "SELECT count() > 0 FROM system.filesystem_cache WHERE cache_name = '$CACHE_NAME'"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT ProfileEvents['ThreadpoolReaderSubmit'] > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$qid' AND type = 'QueryFinish'
    ORDER BY event_time_microseconds DESC LIMIT 1"

echo 'Warm read (cache hits) with prefetch, single and multi-threaded'
got=$(${CLICKHOUSE_CLIENT} --query "$QUERY SETTINGS $READ_CACHED")
[ "$got" = "$expected" ] && echo OK || echo "MISMATCH: $expected vs $got"
got=$(${CLICKHOUSE_CLIENT} --query "$QUERY SETTINGS $READ_CACHED, max_threads = 8")
[ "$got" = "$expected" ] && echo OK || echo "MISMATCH: $expected vs $got"

echo 'Subset (seek) read with prefetch'
got=$(${CLICKHOUSE_CLIENT} --query "$QUERY WHERE x >= 100000 AND x < 400000 SETTINGS $READ_CACHED")
expected=$(${CLICKHOUSE_CLIENT} --query "$QUERY WHERE x >= 100000 AND x < 400000 SETTINGS enable_filesystem_cache = 0, local_filesystem_read_prefetch = 1")
[ "$got" = "$expected" ] && echo OK || echo "MISMATCH: $expected vs $got"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_prefetch SYNC"
drop_filesystem_cache $CACHE_NAME
