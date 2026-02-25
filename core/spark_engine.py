from pyspark.sql import SparkSession
from config import Settings
import logging

class SparkExecutionEngine:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.spark = SparkSession.builder \
            .appName(settings.spark_app_name) \
            .master(settings.spark_master) \
            .config("spark.executor.memory", settings.spark_memory) \
            .getOrCreate()
        self.logger = logging.getLogger(__name__)

    def register_csv(self, csv_path, table_name):
        df = self.spark.read.csv(csv_path, header=True, inferSchema=True)
        df.createOrReplaceTempView(table_name)
        return df

    def get_schema(self):
        schema_info = []
        for table in self.spark.catalog.listTables():
            df_table = self.spark.table(table.name)
            dtypes = ", ".join([f"{f.name} ({f.dataType})" for f in df_table.schema.fields])
            schema_info.append(f"Table: {table.name} | Columns: {dtypes}")
        return "\n".join(schema_info)

    def execute_sql(self, query):
        self.logger.info(f"Executing SQL Query: {query}")
        result_df = self.spark.sql(query)
        return result_df
