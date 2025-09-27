from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
import os


def setup_spark_session(app_name="TestSession"):
    """Настройка Spark сессии для тестов"""
    os.environ['PYSPARK_PYTHON'] = 'python'
    os.environ['PYSPARK_DRIVER_PYTHON'] = 'python'
    
    return SparkSession.builder \
        .appName(app_name) \
        .master("local[1]") \
        .getOrCreate()


def get_test_schemas():
    """Возвращает схемы для тестовых данных"""
    products_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True)
    ])
    
    categories_schema = StructType([
        StructField("category_id", IntegerType(), True),
        StructField("category_name", StringType(), True)
    ])
    
    relations_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("category_id", IntegerType(), True)
    ])
    
    result_schema = StructType([
        StructField("product_name", StringType(), True),
        StructField("category_name", StringType(), True)
    ])
    
    return {
        'products': products_schema,
        'categories': categories_schema,
        'relations': relations_schema,
        'result': result_schema
    }


def assert_dataframes_equal(df1, df2, spark):
    """Утилита для сравнения двух датафреймов"""
    count_equal = df1.count() == df2.count()
    data_equal = sorted(df1.collect()) == sorted(df2.collect())
    return count_equal and data_equal