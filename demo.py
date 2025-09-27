from pyspark.sql import SparkSession
from product_category import get_product_category_pairs
from test_utils import setup_spark_session


def run_demo():
    """Запуск демонстрации работы функции"""
    spark = setup_spark_session("ProductCategoryDemo")
    
    print("=== ДЕМОНСТРАЦИЯ РАБОТЫ ФУНКЦИИ ===")
    
    # Пример данных
    products_data = [(1, "Product A"), (2, "Product B"), (3, "Product C")]
    categories_data = [(101, "Category X"), (102, "Category Y")]
    relations_data = [(1, 101), (1, 102), (2, 101)]
    
    products_df = spark.createDataFrame(products_data, ["product_id", "product_name"])
    categories_df = spark.createDataFrame(categories_data, ["category_id", "category_name"])
    relations_df = spark.createDataFrame(relations_data, ["product_id", "category_id"])
    
    print("Входные данные - Продукты:")
    products_df.show()
    
    print("Входные данные - Категории:")
    categories_df.show()
    
    print("Входные данные - Связи:")
    relations_df.show()
    
    # Вызов функции
    result_df = get_product_category_pairs(products_df, categories_df, relations_df)
    
    print("Результат - Пары Продукт-Категория:")
    result_df.show()
    
    spark.stop()


if __name__ == "__main__":
    run_demo()