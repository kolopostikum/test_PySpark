from pyspark.sql import DataFrame
from pyspark.sql.functions import col


def get_product_category_pairs(
    products: DataFrame,
    categories: DataFrame,
    relations: DataFrame
) -> DataFrame:
    """
    Возвращает все пары «Имя продукта – Имя категории» и продукты без категорий
    
    Args:
        products: Датафрейм с колонками [product_id, product_name]
        categories: Датафрейм с колонками [category_id, category_name]
        relations: Датафрейм с колонками [product_id, category_id]
    
    Returns:
        Датафрейм с колонками [product_name, category_name]
    """
    # Left join продуктов с связями, затем left join с категориями
    result = products.join(relations, "product_id", "left") \
                    .join(categories, "category_id", "left") \
                    .select(
                        col("product_name"), 
                        col("category_name")
                    )
    return result