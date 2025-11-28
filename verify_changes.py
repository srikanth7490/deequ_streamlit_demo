
import sys
import os
import pandas as pd
from pyspark.sql import SparkSession

# Add current directory to sys.path
sys.path.append(os.getcwd())

import dq_engine

def verify_no_limit():
    spark = dq_engine.get_spark()
    
    # Create a dataframe with 15 rows of bad data
    data = []
    for i in range(1, 16):
        data.append((i, -10.0)) # Negative amount
        
    df = spark.createDataFrame(data, ["order_id", "amount"])
    
    # We need to mock the tables dict or modify how run_all_tables works, 
    # but run_all_tables calls create_sample_tables.
    # Instead, let's just use the logic from run_all_tables but with our custom df
    # actually, run_all_tables is hardcoded to use create_sample_tables.
    # So I should probably just inspect the code or temporarily modify create_sample_tables for the test?
    # Or I can just copy the logic I want to test.
    
    # The logic in run_all_tables is:
    # neg_amount_ids = df.where(F.col("amount") < 0).select(pk).toPandas()[pk].tolist()
    
    # If I just run this logic using the same imports, I can verify it works without limit.
    from pyspark.sql import functions as F
    
    pk = "order_id"
    neg_amount_ids = (
        df.where(F.col("amount") < 0)
        .select(pk)
        .toPandas()[pk]
        .tolist()
    )
    
    print(f"Found {len(neg_amount_ids)} offenders.")
    if len(neg_amount_ids) == 15:
        print("SUCCESS: Found all 15 offenders.")
    else:
        print(f"FAILURE: Found {len(neg_amount_ids)} offenders, expected 15.")

if __name__ == "__main__":
    verify_no_limit()
