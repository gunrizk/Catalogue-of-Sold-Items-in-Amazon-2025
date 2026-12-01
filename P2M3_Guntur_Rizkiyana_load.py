'''
=================================================
Milestone 3

Nama  : Guntur Rizkiyana Muhammad
Batch : CODA-023-RMT

This program is used for automatization process of load to MongoDB for dataset Amazon Sales Data 2025

Before running for the first time, please make sure Database name and collection name must be created first in MongoDB
=================================================
'''

import os
from pymongo import MongoClient
from pyspark.sql import SparkSession

INPUT_DIR = "/workspace/data/amazon_sales_data_2025/clean"
FILE_NAME = "amazon_sales_2025_clean.csv"

# MongoDB Connection. As the error keep persisting in reading env, i'll skip using env  for now
MONGO_URI = "mongodb+srv://gunturrizkiyana_db_user:296939@cluster0.yz5amdw.mongodb.net/"

CONNECTION_STRING = MONGO_URI
if not CONNECTION_STRING:
    raise ValueError("Problem with variable 'MONGO_URI'")


def read_csv(spark: SparkSession, file_path: str):
    """
    Read the cleaned CSV file into Pyspark

    parameter = 
    spark: Calls spark
    
    return = The data is in Pyspark
    """
    return spark.read.csv(file_path, header=True, inferSchema=True, escape='"')


def load(star):
    """
    Upload PySpark DataFrame to MongoDB in batches
    Enter database name and collection name
    Database name and collection name must be created first in MongoDB
    The data will be added to database collection via append mode

    parameter = 
    star: variable name

    return = Automatically close after uploading
    """
    client = None
    try:
        client = MongoClient(CONNECTION_STRING)
        db = client["amazon_2025"] # Database name in MongoDB, create first if you haven't
        collection = db["sales_catalogue"] # Collection name in database

        df = star["amazon_sales"]

        print("Uploading cleaned data to MongoDB...")

        batch = []
        batch_size = 5000

        for row in df.toLocalIterator():
            batch.append(row.asDict())

            if len(batch) >= batch_size:
                collection.insert_many(batch)
                batch = []

        if batch:
            collection.insert_many(batch)

        print("Successfully uploaded all data to MongoDB.")

    except Exception as e:
        print(f"An error occurred during MongoDB upload: {e}")
    finally:
        if client:
            client.close()


if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("amazon_2025_load") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    clean_file_path = os.path.join(INPUT_DIR, FILE_NAME)
    df_clean = read_csv(spark, clean_file_path)

    star = {"amazon_sales": df_clean}
    load(star)

    spark.stop()