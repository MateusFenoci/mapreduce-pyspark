from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    explode, 
    split, 
    lower, 
    regexp_replace, 
    col, 
    desc
)
import time


def wordcount_dataframe(input_file: str, output_dir: str):
    spark = SparkSession.builder \
        .appName("WordCount DataFrame") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

    try:
        start_time = time.time()

        df = spark.read.text(input_file)
        
        word_counts = (df
            .select(lower(col("value")).alias("line"))
            .select(regexp_replace("line", "[^a-z ]", "").alias("line"))
            .select(explode(split("line", " ")).alias("word"))
            .filter(col("word") != "")
            .groupBy("word")
            .count()
            .orderBy(desc("count")))

        print("\nTop 20 palavras mais frequentes:")
        word_counts.show(20, truncate=False)

        word_counts.write.mode("overwrite").parquet(output_dir)

        elapsed = time.time() - start_time
        print(f"\nTempo de execucao: {elapsed:.2f} segundos")

    finally:
        spark.stop()


def wordcount_sql(input_file: str):
    spark = SparkSession.builder.appName("WordCount SQL").getOrCreate()

    try:
        df = spark.read.text(input_file)
        df.createOrReplaceTempView("documents")

        word_counts = spark.sql("""
            SELECT 
                word,
                COUNT(*) as count
            FROM (
                SELECT 
                    explode(split(lower(regexp_replace(value, '[^a-z ]', '')), ' ')) as word
                FROM documents
            ) words
            WHERE word != ''
            GROUP BY word
            ORDER BY count DESC
        """)

        print("\nTop 20 palavras mais frequentes:")
        word_counts.show(20, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    test_text = """
    Big Data is the future of technology.
    Data Science uses Big Data analytics.
    The future is Data driven and Big.
    Big Data Analytics is important for business.
    Machine Learning needs Big Data.
    """ * 100

    with open("test_input.txt", "w") as f:
        f.write(test_text)

    print("EXERCICIO 5.1: WORDCOUNT COM PYSPARK")
    print("=" * 80)

    print("\nExecutando WordCount com DataFrame API...")
    wordcount_dataframe("test_input.txt", "output_dataframe")

    print("\nExecutando WordCount com Spark SQL...")
    wordcount_sql("test_input.txt")