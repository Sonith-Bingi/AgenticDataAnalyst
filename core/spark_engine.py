import os
from pyspark.sql import SparkSession
from config import Settings
import logging
from core.observability import log_event

class SparkExecutionEngine:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.spark = SparkSession.builder \
            .appName(settings.spark_app_name) \
            .master(settings.spark_master) \
            .config("spark.executor.memory", settings.spark_memory) \
            .config("spark.driver.memory", settings.spark_memory) \
            .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions)) \
            .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.ui.showConsoleProgress", "false") \
            .getOrCreate()
        self.logger = logging.getLogger(__name__)
        self._cached_views = set()

    def _read_csv(self, path):
        reader = self.spark.read.option("header", True).option("inferSchema", True)
        if self.settings.csv_schema_sample_ratio is not None:
            reader = reader.option("samplingRatio", self.settings.csv_schema_sample_ratio)
        return reader.csv(path)

    def _read_json(self, path):
        # multiLine=True handles the common "single JSON array of objects"
        # export shape, not just newline-delimited JSON (JSONL).
        return self.spark.read.option("multiLine", True).json(path)

    def _read_parquet(self, path):
        return self.spark.read.parquet(path)

    def _read_excel(self, path):
        # Spark has no native Excel reader; pandas (+ openpyxl) reads the
        # sheet, then it's handed to Spark as a regular DataFrame. Fine for
        # the sheet sizes Excel files realistically have — this path isn't
        # used for CSV/JSON/Parquet, which stay fully Spark-native.
        import pandas as pd
        pandas_df = pd.read_excel(path)
        return self.spark.createDataFrame(pandas_df)

    _READERS = {
        ".csv": _read_csv,
        ".json": _read_json,
        ".parquet": _read_parquet,
        ".xlsx": _read_excel,
        ".xls": _read_excel,
    }
    SUPPORTED_EXTENSIONS = frozenset(_READERS.keys())

    def register_file(self, file_path, table_name):
        """
        Registers `file_path` (CSV, JSON, Parquet, or Excel — dispatched by
        extension) as a Spark temp view named `table_name`.
        """
        ext = os.path.splitext(file_path)[1].lower()
        reader_method = self._READERS.get(ext)
        if reader_method is None:
            raise ValueError(f"Unsupported file type: {ext!r}")

        # Unpersist any prior cached copy of this view before replacing it
        # (e.g. on re-upload) to avoid leaking cached data across versions.
        if table_name in self._cached_views:
            try:
                self.spark.catalog.uncacheTable(table_name)
            except Exception:
                pass
            self._cached_views.discard(table_name)

        df = reader_method(self, file_path)
        df.createOrReplaceTempView(table_name)

        size_mb = os.path.getsize(file_path) / (1024 * 1024) if os.path.exists(file_path) else 0
        if size_mb <= self.settings.spark_cache_max_mb:
            # Materialize into memory once at registration time instead of
            # re-reading and re-parsing the CSV off disk on every query
            # against this view. Only worth doing for files small enough
            # that caching the whole thing is cheaper than re-reading it.
            self.spark.catalog.cacheTable(table_name)
            df.count()  # trigger the cache to actually populate
            self._cached_views.add(table_name)
            log_event(self.logger, "view_cached", table_name=table_name, file_type=ext, size_mb=round(size_mb, 2))
        else:
            # Large file: skip forcing it into memory. Still a valid,
            # queryable view — just re-scanned from disk per query instead
            # of served from cache, trading query latency for driver memory
            # safety on files above spark_cache_max_mb.
            log_event(
                self.logger, "view_registered_uncached", table_name=table_name, file_type=ext,
                size_mb=round(size_mb, 2), cache_threshold_mb=self.settings.spark_cache_max_mb,
            )
        return df

    def get_schema(self, table_map: dict) -> str:
        """
        Returns schema text for only the tables in `table_map`
        (logical_name -> physical_table_name), so a caller never sees another
        tenant's tables.
        """
        schema_info = []
        for logical_name, physical_name in table_map.items():
            df_table = self.spark.table(physical_name)
            dtypes = ", ".join([f"{f.name} ({f.dataType})" for f in df_table.schema.fields])
            schema_info.append(f"Table: {logical_name} | Columns: {dtypes}")
        return "\n".join(schema_info)

    def execute_sql(self, query):
        self.logger.info(f"Executing SQL Query: {query}")
        result_df = self.spark.sql(query)
        return result_df
