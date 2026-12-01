'''
=================================================
Milestone 3

Nama  : Guntur Rizkiyana Muhammad
Batch : CODA-023-RMT

This program is used for automatization process of transform (cleaning) for dataset Amazon Sales Data 2025
=================================================
'''

import glob
import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


INPUT = "/workspace/data/amazon_sales_data_2025/raw"
OUTPUT = "/workspace/data/amazon_sales_data_2025/clean"
FILE_NAME = "amazon_sales_2025_raw.csv"


def read_csv(spark, file_name):
    """
    Read raw CSV data output from extract stage
    
    parameter =
    spark : Calls spark
    file_name : name of the CSV file

    return = CSV data loaded into pyspark
    """
    file_path = os.path.join(INPUT, file_name)
    return spark.read.csv(file_path, header=True, inferSchema=True, escape='"')


def batch_cleaning(df):
    """
    Clean raw Amazon sales data into product catalog by:

    1. Drop columns 'bought_in_last_month', 'is_couponed', 'buy_box_availability', 'delivery_details','collected_at', 'is_best_seller'
    2. Removes duplicate records across all columns using `drop_duplicates()`.
    3. Cleans and standardizes numerical and text fields\
        - Strips unnecessary information based on unique value observation\
        - Applies `initcap` for uniformed row content except for columns 'price', 'image_url', and 'product_url'\
        - Trims whitespace for all
    4. Creates 'price' column using `coalesce` with priority: 
    'listed_price' > 'current_discounted_price' > 'price_on_variant' and drop them as we will use 'price' only
    5. Cast float for column with monetary value
    6. Cast as integer for column number_of_review
    7. Fill missing value for number in column "rating", "number_of_reviews" by '0' and string for column sustainability_badges", "product_url" by 'Unknown'
    8. Drop row of 'price' that have missing value 
    9. Drop duplicate by 'title'.

    parameter =
    df : Calls upon the dataset

    return = cleaned data
    """
    df_batch = (
        df.drop_duplicates().withColumns({
        "rating": F.regexp_replace(F.regexp_replace(F.col("rating"), " out of 5 stars", ""),"None","0").cast("float"),
        "number_of_reviews": F.regexp_replace(F.col("number_of_reviews"), ",","").cast("int"),
        "current_discounted_price": F.regexp_replace(F.col("current_discounted_price"), ",","").cast("float"),
        "price_on_variant": F.regexp_extract(F.col("price_on_variant"), r"(\d+(\.\d+)?)", 1).try_cast("float"),
        "listed_price": F.regexp_replace(F.regexp_replace(F.regexp_replace(F.col("listed_price"), r"\$", ""), "No Discounts",""), "No Discount","").try_cast("float"),
        'title': F.initcap(F.trim(F.col('title'))),
        'is_sponsored': F.initcap(F.trim(F.col('is_sponsored'))),
        'sustainability_badges': F.initcap(F.trim(F.col('sustainability_badges'))),
        'image_url': F.trim(F.col('image_url')),
        'product_url': F.trim(F.col('product_url'))
    })).drop('bought_in_last_month', 'is_couponed', 'buy_box_availability', 'delivery_details','collected_at','is_best_seller')

    # Fill missing value for number by '0' and string by 'Unknown
    df_batch = df_batch.fillna(0, subset=["rating", "number_of_reviews"]).fillna('Unknown', subset=["sustainability_badges", "product_url"])

    # Join all price column in one price and drop missing value based on 'price' and duolicate based on 'title'
    df_clean = (df_batch.withColumns({"price": F.coalesce(F.col("listed_price"), F.col("current_discounted_price"), F.col("price_on_variant")).cast("float")})
                ).drop('current_discounted_price','price_on_variant', "listed_price").dropna(subset=['price']).drop_duplicates(subset=['title'])
    
    return df_clean


def save(tables):
    """
    Save cleaned tables as single CSV files with clean filenames (without partition naming caused by spark)
    
    parameter =
    tables: where the data will be saved 
    
    return = cleaned data saved
    """
    os.makedirs(OUTPUT, exist_ok=True)

    for name, table in tables.items():
        temp_dir = os.path.join(OUTPUT, f"{name}_temp")
        final_file = os.path.join(OUTPUT, "amazon_sales_2025_clean.csv")

        (table.coalesce(1).write.mode("overwrite").option("header", "true").option("escape", '"').csv(temp_dir))

        part_files = glob.glob(os.path.join(temp_dir, "part-*.csv"))
        if part_files:
            if os.path.exists(final_file):
                os.remove(final_file)
            shutil.move(part_files[0], final_file)

        shutil.rmtree(temp_dir, ignore_errors=True)

        print(f"Cleaned table saved to {final_file} | Total rows: {table.count()}")


if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("amazon-sales-2025-transform") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df_raw = read_csv(spark, FILE_NAME)
    df_clean = batch_cleaning(df_raw)
    tables = {"amazon_sales": df_clean}
    save(tables)

    spark.stop()