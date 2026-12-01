'''
=================================================
Milestone 3

Nama  : Guntur Rizkiyana Muhammad
Batch : CODA-023-RMT

This program is used for automatization process of extract from kaggle for dataset Amazon Sales Data 2025
=================================================
'''

import glob
import os
import shutil
import kagglehub
from pyspark.sql import SparkSession

# Enter these variable first
OUTPUT = "/workspace/data" # Main folder where the data will be saved
SAVED_FOLDER = "amazon_sales_data_2025/raw" # Folder name where the data will be saved to
DATASET_NAME = "amazon_sales_data_uncleaned.csv" # Dataset file name(important)
FILES = {SAVED_FOLDER: DATASET_NAME} # For saving data using dictionary format, automatically entered by using variable before this

def download_dataset():
    """
    Download dataset from kaggle and save

    parameter = None

    return = directory of downloaded data from kaggle
    """
    dataset_path = kagglehub.dataset_download("srisyra02/amazon-product-sales-data-42k-items-2025")
    print(f'Data successfully downloaded from {dataset_path}')
    return dataset_path

def read_csv(spark, file_path):
    """
    Read CSV file using Spark

    parameter =
    spark: calls spark
    file_path: location of the file

    return = read data CSV in Spark 
    """
    print(f'Reading Dataset')
    return spark.read.csv(file_path, header=True, inferSchema=True, escape='"')

def extract(spark, dataset_dir):
    """
    Load the data into pyspark
    
    parameter =
    spark: calls spark
    dataset_dir: location where the data downloaded temporarily stored

    return = data loaded into pyspark
    """
    data = {}
    for name, filename in FILES.items():
        full_path = os.path.join(dataset_dir, filename)
        df = read_csv(spark, full_path)
        data[name] = df
        print(f'Dataset {name}, contains {df.count()} rows')
    return data

def to_snake_case(df):
    """
    Convert column names to snake_case

    1. Use lower case for all
    2. Replace space with underscore
    3. Replace '-' with underscore
    4. Replace '/' with underscore
    5. Remove '(' and ')'

    parameter =
    df = Call upon the dataframe already loaded

    return = Result in clean table column name with lower case and no special character

    """
    new_names = [c.strip().lower().replace(' ', '_').replace('-', '_').replace('/', '_').replace('(', '').replace(')', '') for c in df.columns]
    print(f'Converting columns to snake case')
    return df.toDF(*new_names)

def save(data):
    """
    Save DataFrame in CSV with a specific filename. 

    parameter =
    data: data already insde of pyspark
    
    return = raw data saved
    """
    for name, df in data.items():
        target_dir = os.path.join(OUTPUT, name)
        temp_dir = os.path.join(OUTPUT, f"{name}_temp")
        final_file = os.path.join(target_dir, "amazon_sales_2025_raw.csv") # Insert the name here

        os.makedirs(target_dir, exist_ok=True)

        (to_snake_case(df).coalesce(1).write.mode("overwrite").option("header", "true").option("escape", '"').csv(temp_dir))

        part_files = glob.glob(os.path.join(temp_dir, "part-*.csv"))
        if part_files:
            if os.path.exists(final_file):
                os.remove(final_file)
            shutil.move(part_files[0], final_file)

        shutil.rmtree(temp_dir, ignore_errors=True)

        print(f"Data Saved to {final_file}")

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("amazon-sales-2025") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")

    # Self note all function will run at one time when the function is tied to one another
    dataset_dir = download_dataset()
    data = extract(spark, dataset_dir)
    save(data)

    spark.stop()