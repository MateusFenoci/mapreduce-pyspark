from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    regexp_extract, 
    to_timestamp
)
from pyspark.sql.types import IntegerType


def analyze_logs_spark(log_file: str):
    spark = SparkSession.builder \
        .appName("Log Analysis") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    try:
        logs_df = spark.read.text(log_file)

        parsed_logs = logs_df.select(
            regexp_extract('value', r'^(\S+)', 1).alias('ip'),
            regexp_extract('value', r'\[(.*?)\]', 1).alias('timestamp'),
            regexp_extract('value', r'"(\S+)', 1).alias('method'),
            regexp_extract('value', r'"\S+ (\S+)', 1).alias('url'),
            regexp_extract('value', r'" (\d{3})', 1).cast(IntegerType()).alias('status'),
            regexp_extract('value', r'" \d{3} (\d+)', 1).cast(IntegerType()).alias('size')
        )

        parsed_logs = parsed_logs.withColumn(
            'timestamp_dt',
            to_timestamp('timestamp', 'dd/MMM/yyyy:HH:mm:ss Z')
        )

        parsed_logs.createOrReplaceTempView("logs")

        print("\nTOP 10 URLs MAIS ACESSADAS:")
        print("-" * 80)
        top_urls = spark.sql("""
            SELECT url, COUNT(*) as access_count
            FROM logs
            WHERE url != ''
            GROUP BY url
            ORDER BY access_count DESC
            LIMIT 10
        """)
        top_urls.show(truncate=False)

        print("\nDISTRIBUICAO DE STATUS HTTP:")
        print("-" * 80)
        status_dist = spark.sql("""
            SELECT 
                status,
                COUNT(*) as count,
                ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM logs), 2) as percentage
            FROM logs
            WHERE status IS NOT NULL
            GROUP BY status
            ORDER BY count DESC
        """)
        status_dist.show()

        print("\nTOP URLs POR BANDWIDTH (MB):")
        print("-" * 80)
        bandwidth = spark.sql("""
            SELECT 
                url,
                SUM(size) / 1024 / 1024 AS bandwidth_mb,
                COUNT(*) as requests
            FROM logs
            WHERE url != '' AND size IS NOT NULL
            GROUP BY url
            ORDER BY bandwidth_mb DESC
            LIMIT 10
        """)
        bandwidth.show(truncate=False)

        print("\nDISTRIBUICAO DE ACESSOS POR HORA:")
        print("-" * 80)
        hourly = spark.sql("""
            SELECT 
                HOUR(timestamp_dt) as hour,
                COUNT(*) as requests
            FROM logs
            WHERE timestamp_dt IS NOT NULL
            GROUP BY hour
            ORDER BY hour
        """)
        hourly.show()

        print("\nIPs UNICOS POR HORA:")
        print("-" * 80)
        unique_ips = spark.sql("""
            SELECT 
                HOUR(timestamp_dt) as hour,
                COUNT(DISTINCT ip) as unique_ips,
                COUNT(*) as total_requests
            FROM logs
            WHERE timestamp_dt IS NOT NULL AND ip != ''
            GROUP BY hour
            ORDER BY hour
        """)
        unique_ips.show()

        print("\nTAXA DE ERROS (4xx e 5xx):")
        print("-" * 80)
        error_rate = spark.sql("""
            SELECT 
                CASE 
                    WHEN status >= 400 AND status < 500 THEN '4xx Client Error'
                    WHEN status >= 500 THEN '5xx Server Error'
                    ELSE '2xx/3xx Success'
                END as status_category,
                COUNT(*) as count,
                ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM logs), 2) as percentage
            FROM logs
            WHERE status IS NOT NULL
            GROUP BY status_category
            ORDER BY count DESC
        """)
        error_rate.show()

    finally:
        spark.stop()


if __name__ == "__main__":
    test_logs = [
        '192.168.1.100 - - [01/Jan/2025:08:30:45 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.101 - - [01/Jan/2025:08:31:12 +0000] "GET /about.html HTTP/1.1" 200 2345',
        '192.168.1.100 - - [01/Jan/2025:08:32:33 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.102 - - [01/Jan/2025:09:15:21 +0000] "POST /api/data HTTP/1.1" 201 567',
        '192.168.1.100 - - [01/Jan/2025:09:20:45 +0000] "GET /contact.html HTTP/1.1" 404 0',
        '192.168.1.103 - - [01/Jan/2025:10:05:33 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.101 - - [01/Jan/2025:10:30:12 +0000] "GET /api/users HTTP/1.1" 500 0',
        '192.168.1.104 - - [01/Jan/2025:14:45:21 +0000] "GET /index.html HTTP/1.1" 200 1234',
        '192.168.1.100 - - [01/Jan/2025:14:50:33 +0000] "GET /products.html HTTP/1.1" 200 3456',
        '192.168.1.105 - - [01/Jan/2025:15:20:45 +0000] "GET /index.html HTTP/1.1" 200 1234',
    ]

    with open("test_logs.txt", "w") as f:
        for log in test_logs:
            f.write(log + "\n")

    print("EXERCICIO 5.2: ANALISE DE LOGS COM PYSPARK")
    print("=" * 80)

    analyze_logs_spark("test_logs.txt")