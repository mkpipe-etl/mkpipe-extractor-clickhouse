import os
from typing import Optional

from mkpipe.models import ConnectionConfig, ExtractResult, TableConfig
from mkpipe.spark.base import BaseExtractor
from mkpipe.utils import get_logger

JAR_PACKAGES = [
    'com.clickhouse.spark:clickhouse-spark-runtime-4.0_2.13:0.10.0',
    'com.clickhouse:clickhouse-http-client:0.7.2',
    'org.apache.httpcomponents.client5:httpclient5:5.3.1',
]

logger = get_logger(__name__)


class ClickhouseExtractor(BaseExtractor, variant='clickhouse'):
    def __init__(self, connection: ConnectionConfig):
        self.connection = connection
        self.host = connection.host
        self.port = connection.port or 8123
        self.username = connection.user or 'default'
        self.password = str(connection.password or '')
        self.database = connection.database

    def _base_options(self) -> dict:
        return {
            'host': self.host,
            'port': str(self.port),
            'user': self.username,
            'password': self.password,
            'database': self.database,
        }

    def _build_reader(self, spark, table_or_query: str, is_query: bool = False):
        reader = spark.read.format('clickhouse')
        for k, v in self._base_options().items():
            reader = reader.option(k, v)
        if is_query:
            reader = reader.option('query', table_or_query)
        else:
            reader = reader.option('table', f'{self.database}.{table_or_query}')
        return reader.load()

    def _resolve_custom_query(self, table: TableConfig) -> Optional[str]:
        if table.custom_query:
            return table.custom_query
        if table.custom_query_file:
            path = os.path.abspath(
                os.path.join(os.getcwd(), 'sql', table.custom_query_file)
            )
            with open(path) as f:
                return f.read()
        return None

    def detect_tz_aware(self, table, spark):
        """ClickHouse DateTime/DateTime64 store an instant; server-local DateTime users set iterate_column_tz='naive'."""
        return table.iterate_column_type == 'datetime'


    def watermark_literal(self, value, table, spark=None):
        # ClickHouse DateTime parsing of an explicit offset is version
        # dependent; toDateTime64(..., 'UTC') is explicit and stable.
        if value.endswith('+00'):
            return f"toDateTime64('{value[:-3]}', 6, 'UTC')"
        return f"'{value}'"
    def extract(
        self, table: TableConfig, spark, last_point: Optional[str] = None
    ) -> ExtractResult:
        logger.info(
            {
                'table': table.target_name,
                'status': 'extracting',
                'replication_method': table.replication_method.value,
            }
        )

        custom_query = self._resolve_custom_query(table)

        has_static_bounds = table.filter_lower_bound is not None or table.filter_upper_bound is not None
        columns = table.iterate_columns
        is_multi = table.is_multi_iterate_column

        if table.replication_method.value == 'incremental' and table.iterate_column:
            if has_static_bounds:
                col_conditions = []
                for col in columns:
                    parts = []
                    if table.filter_lower_bound is not None:
                        if table.iterate_column_type == 'int':
                            parts.append(f'{col} >= {table.filter_lower_bound}')
                        else:
                            parts.append(f"{col} >= '{table.filter_lower_bound}'")
                    if table.filter_upper_bound is not None:
                        if table.iterate_column_type == 'int':
                            parts.append(f'{col} < {table.filter_upper_bound}')
                        else:
                            parts.append(f"{col} < '{table.filter_upper_bound}'")
                    col_conditions.append('(' + ' AND '.join(parts) + ')')
                if is_multi:
                    filter_clause = 'WHERE ' + ' OR '.join(col_conditions)
                else:
                    filter_clause = 'WHERE ' + ' AND '.join(parts)
                write_mode = 'append'
            elif last_point:
                write_mode = 'append'
                last_point = self.normalize_watermark(last_point, table, spark)
                lp_literal = self.watermark_literal(last_point, table, spark)
                if is_multi:
                    or_parts = []
                    for col in columns:
                        if table.iterate_column_type == 'int':
                            or_parts.append(f'{col} >= {last_point}')
                        else:
                            or_parts.append(f'{col} >= {lp_literal}')
                    filter_clause = 'WHERE ' + ' OR '.join(or_parts)
                else:
                    if table.iterate_column_type == 'int':
                        filter_clause = f'WHERE {columns[0]} >= {last_point}'
                    else:
                        filter_clause = f'WHERE {columns[0]} >= {lp_literal}'
            else:
                write_mode = 'overwrite'
                filter_clause = 'WHERE 1=1'

            if custom_query:
                sql = custom_query.replace('{query_filter}', filter_clause)
            else:
                sql = f'SELECT * FROM {table.name} {filter_clause}'

            df = self._build_reader(spark, sql, is_query=True)

            if not df.take(1):
                if write_mode == 'overwrite':
                    logger.info({'table': table.target_name, 'status': 'empty_source_initial_load'})
                    return ExtractResult(df=df, write_mode=write_mode)
                logger.info({'table': table.target_name, 'status': 'no_new_data'})
                return ExtractResult(df=None, write_mode=write_mode)

            from pyspark.sql import functions as F

            tz_aware = self.resolve_tz_aware(table, spark)

            def _max(col):
                expr = F.max(F.col(col))
                return F.unix_micros(expr) if tz_aware else expr

            if is_multi:
                max_expr = F.greatest(*[_max(c) for c in columns])
                row = df.select(max_expr.alias('max_val')).first()
            else:
                row = df.agg(_max(columns[0]).alias('max_val')).first()
            last_point_value = (
                self.format_watermark(row['max_val'], table, spark)
                if row and row['max_val'] is not None
                else None
            )
        else:
            write_mode = 'overwrite'
            if custom_query:
                sql = custom_query.replace('{query_filter}', 'WHERE 1=1')
                df = self._build_reader(spark, sql, is_query=True)
            else:
                df = self._build_reader(spark, table.name)
            last_point_value = None

        logger.info(
            {
                'table': table.target_name,
                'status': 'extracted',
                'write_mode': write_mode,
            }
        )
        return ExtractResult(
            df=df, write_mode=write_mode, last_point_value=last_point_value
        )
