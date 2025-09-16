# In Databricks, the SparkSession is already available as 'spark'

# Let's start by creating a Spark session
from pyspark.sql import SparkSession

# But in a regular environment, you would create it like this:
spark = SparkSession.builder \
     .appName("FirstPySparkJob") \
     .getOrCreate()

print("Spark session is active and ready to use!")


# Let's load a sample dataset from our video streaming data
# This is a small sample to demonstrate basic PySpark operations
file_path = "/pyspark/video-streaming-data/module1-intro/first_job/streaming_sample_10k.csv"

# Read the CSV file into a DataFrame
df = spark.read.option("header", "true").option("inferSchema", "true").csv(file_path)

# Let's see the first few rows of our data
print("Sample data:")
display(df.limit(5))
df.show(5)

# Now, let's perform some basic operations
# Count the total number of records
total_records = df.count()
print(f"Total number of streaming events: {total_records}")

# Get a summary of the different device types
device_counts = df.groupBy("device_type").count().orderBy("count", ascending=False)
print("Streaming events by device type:")
display(device_counts)


# Create a temporary view of our DataFrame for SQL
df.createOrReplaceTempView("streaming_events")

# Execute SQL query using spark.sql()
query_result = spark.sql("""
SELECT 
  country, 
  COUNT(*) as event_count
FROM streaming_events
GROUP BY country
ORDER BY event_count DESC
""")

print("Streaming events by country:")
display(query_result)

# Save the processed data to a new location
output_path = "/pyspark/video-streaming-data/module1-intro/first_job/processed_data"

# Save as Parquet (a columnar storage format that's efficient for analytics)
df.write.mode("overwrite").parquet(output_path)

print(f"Data successfully saved to {output_path}")