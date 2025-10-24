from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, desc, dense_rank
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    IntegerType, DoubleType, TimestampType
)

def sales_analysis_spark(sales_file: str):
    spark = SparkSession.builder \
        .appName("Sales Analysis") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()

    try:
        schema = StructType([
            StructField("transaction_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("price", DoubleType(), True),
            StructField("seller_id", StringType(), True),
            StructField("region", StringType(), True),
            StructField("timestamp", TimestampType(), True)
        ])

        sales_df = spark.read \
            .option("header", "true") \
            .schema(schema) \
            .csv(sales_file)

        sales_df = sales_df.withColumn(
            "total_value",
            col("quantity") * col("price")
        )

        sales_df.createOrReplaceTempView("sales")

        print("\nTOP 10 PRODUTOS POR RECEITA:")
        print("-" * 80)
        product_revenue = spark.sql("""
            SELECT 
                product_id,
                product_name,
                SUM(total_value) as total_revenue,
                SUM(quantity) as total_quantity,
                COUNT(*) as num_transactions
            FROM sales
            GROUP BY product_id, product_name
            ORDER BY total_revenue DESC
            LIMIT 10
        """)
        product_revenue.show(truncate=False)

        print("\nRECEITA POR CATEGORIA:")
        print("-" * 80)
        category_revenue = spark.sql("""
            SELECT 
                category,
                SUM(total_value) as total_revenue,
                SUM(quantity) as total_quantity,
                COUNT(*) as num_transactions,
                ROUND(AVG(total_value), 2) as avg_transaction_value
            FROM sales
            GROUP BY category
            ORDER BY total_revenue DESC
        """)
        category_revenue.show()

        print("\nTOP 10 VENDEDORES:")
        print("-" * 80)
        seller_performance = spark.sql("""
            SELECT 
                seller_id,
                COUNT(*) as total_sales,
                SUM(quantity) as total_items_sold,
                ROUND(SUM(total_value), 2) as total_revenue,
                ROUND(AVG(total_value), 2) as avg_sale_value
            FROM sales
            GROUP BY seller_id
            ORDER BY total_revenue DESC
            LIMIT 10
        """)
        seller_performance.show()

        print("\nVENDAS POR REGIAO:")
        print("-" * 80)
        region_sales = spark.sql("""
            SELECT 
                region,
                SUM(total_value) as total_revenue,
                COUNT(*) as num_transactions,
                ROUND(AVG(total_value), 2) as avg_transaction_value
            FROM sales
            GROUP BY region
            ORDER BY total_revenue DESC
        """)
        region_sales.show()

        print("\nVENDAS POR MES:")
        print("-" * 80)
        monthly_sales = spark.sql("""
            SELECT 
                YEAR(timestamp) as year,
                MONTH(timestamp) as month,
                SUM(total_value) as total_revenue,
                COUNT(*) as num_transactions
            FROM sales
            GROUP BY YEAR(timestamp), MONTH(timestamp)
            ORDER BY year, month
        """)
        monthly_sales.show()

        print("\nTOP 3 PRODUTOS POR CATEGORIA:")
        print("-" * 80)
        
        window_spec = Window.partitionBy("category").orderBy(desc("total_revenue"))
        
        top_products_by_category = (sales_df
            .groupBy("category", "product_id", "product_name")
            .agg(
                spark_sum("total_value").alias("total_revenue"),
                spark_sum("quantity").alias("total_quantity")
            )
            .withColumn("rank", dense_rank().over(window_spec))
            .filter(col("rank") <= 3)
            .orderBy("category", "rank")
        )
        
        top_products_by_category.show()

        print("\nCOHORT ANALYSIS (Vendas por Hora do Dia):")
        print("-" * 80)
        hourly_sales = spark.sql("""
            SELECT 
                HOUR(timestamp) as hour_of_day,
                COUNT(*) as num_transactions,
                SUM(total_value) as total_revenue,
                ROUND(AVG(total_value), 2) as avg_transaction_value
            FROM sales
            GROUP BY HOUR(timestamp)
            ORDER BY hour_of_day
        """)
        hourly_sales.show()

    finally:
        spark.stop()


if __name__ == "__main__":
    test_sales = [
        "transaction_id,product_id,product_name,category,quantity,price,seller_id,region,timestamp",
        "T001,P001,Notebook Dell,Eletrônicos,1,3500.00,S001,Sudeste,2025-01-15 10:30:00",
        "T002,P002,Mouse Logitech,Eletrônicos,2,150.00,S002,Sul,2025-01-15 11:45:00",
        "T003,P001,Notebook Dell,Eletrônicos,1,3500.00,S001,Nordeste,2025-01-15 14:20:00",
        "T004,P003,Livro Python,Livros,3,80.00,S003,Sudeste,2025-01-15 15:30:00",
        "T005,P004,Cadeira Gamer,Móveis,1,1200.00,S002,Sul,2025-01-16 09:15:00",
        "T006,P002,Mouse Logitech,Eletrônicos,5,150.00,S001,Centro-Oeste,2025-01-16 10:30:00",
        "T007,P005,Mesa Office,Móveis,1,800.00,S004,Nordeste,2025-01-16 13:45:00",
        "T008,P001,Notebook Dell,Eletrônicos,2,3500.00,S001,Sudeste,2025-01-16 16:20:00",
        "T009,P003,Livro Python,Livros,1,80.00,S003,Norte,2025-01-17 11:30:00",
        "T010,P006,Teclado Mecânico,Eletrônicos,3,450.00,S002,Sul,2025-01-17 14:15:00",
    ]

    with open("test_sales.csv", "w") as f:
        for line in test_sales:
            f.write(line + "\n")

    print("EXERCICIO 5.3: ANALISE DE VENDAS COM PYSPARK")
    print("=" * 80)

    sales_analysis_spark("test_sales.csv")