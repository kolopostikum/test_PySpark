import unittest
from pyspark.sql import SparkSession
from product_category import get_product_category_pairs
from test_utils import setup_spark_session, get_test_schemas, assert_dataframes_equal


class TestProductCategoryPairs(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        """Настройка Spark сессии перед всеми тестами"""
        cls.spark = setup_spark_session("ProductCategoryTest")
        cls.schemas = get_test_schemas()
    
    @classmethod
    def tearDownClass(cls):
        """Остановка Spark сессии после всех тестов"""
        cls.spark.stop()
    
    def test_basic_case(self):
        """Тест 1: Базовый случай (из примера)"""
        products_data = [(1, "Product A"), (2, "Product B"), (3, "Product C")]
        categories_data = [(101, "Category X"), (102, "Category Y")]
        relations_data = [(1, 101), (1, 102), (2, 101)]
        
        products_df = self.spark.createDataFrame(products_data, ["product_id", "product_name"])
        categories_df = self.spark.createDataFrame(categories_data, ["category_id", "category_name"])
        relations_df = self.spark.createDataFrame(relations_data, ["product_id", "category_id"])
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        
        expected_data = [
            ("Product A", "Category X"), 
            ("Product A", "Category Y"), 
            ("Product B", "Category X"), 
            ("Product C", None)
        ]
        expected_df = self.spark.createDataFrame(expected_data, self.schemas['result'])
        
        self.assertTrue(assert_dataframes_equal(result_df, expected_df, self.spark))
    
    def test_all_products_without_categories(self):
        """Тест 2: Все продукты без категорий"""
        products_data = [(1, "Product A"), (2, "Product B")]
        categories_data = [(101, "Category X")]
        
        products_df = self.spark.createDataFrame(products_data, ["product_id", "product_name"])
        categories_df = self.spark.createDataFrame(categories_data, ["category_id", "category_name"])
        relations_df = self.spark.createDataFrame([], self.schemas['relations'])
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        
        expected_data = [("Product A", None), ("Product B", None)]
        expected_df = self.spark.createDataFrame(expected_data, self.schemas['result'])
        
        self.assertTrue(assert_dataframes_equal(result_df, expected_df, self.spark))
    
    def test_no_products(self):
        """Тест 3: Нет продуктов вообще"""
        products_df = self.spark.createDataFrame([], self.schemas['products'])
        categories_df = self.spark.createDataFrame([(101, "Category X")], ["category_id", "category_name"])
        relations_df = self.spark.createDataFrame([], self.schemas['relations'])
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        
        expected_df = self.spark.createDataFrame([], self.schemas['result'])
        
        self.assertTrue(assert_dataframes_equal(result_df, expected_df, self.spark))
    
    def test_category_without_products(self):
        """Тест 4: Категория без продуктов (не должна появляться в результате)"""
        products_data = [(1, "Product A")]
        categories_data = [(101, "Category X"), (102, "Category Y")]
        relations_data = [(1, 101)]
        
        products_df = self.spark.createDataFrame(products_data, ["product_id", "product_name"])
        categories_df = self.spark.createDataFrame(categories_data, ["category_id", "category_name"])
        relations_df = self.spark.createDataFrame(relations_data, ["product_id", "category_id"])
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        
        expected_data = [("Product A", "Category X")]
        expected_df = self.spark.createDataFrame(expected_data, self.schemas['result'])
        
        self.assertTrue(assert_dataframes_equal(result_df, expected_df, self.spark))
    
    def test_no_categories(self):
        """Тест 5: Нет категорий вообще"""
        products_data = [(1, "Product A"), (2, "Product B")]
        categories_df = self.spark.createDataFrame([], self.schemas['categories'])
        relations_df = self.spark.createDataFrame([], self.schemas['relations'])
        
        products_df = self.spark.createDataFrame(products_data, ["product_id", "product_name"])
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        
        expected_data = [("Product A", None), ("Product B", None)]
        expected_df = self.spark.createDataFrame(expected_data, self.schemas['result'])
        
        self.assertTrue(assert_dataframes_equal(result_df, expected_df, self.spark))


if __name__ == "__main__":
    unittest.main()