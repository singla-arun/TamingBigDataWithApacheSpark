#Example of providing explicit schema to a dataframe while reading using DataFrameReader

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, FloatType, DateType

spark = SparkSession.builder.master("local[*]").appName("Myapp").getOrCreate()


csvSchmea = StructType([
            StructField("Station_Name", StringType(), True), 
            StructField("Time", DateType(), True), 
            StructField("TempType", StringType(), True),
            StructField("TempValue", FloatType(), True)
            ])

station_temps = spark.read.csv(path = "file:///SparkCourse/1800.csv",schema =csvSchmea)
min_station_temps = station_temps.filter(station_temps.TempType.contains("MIN"))

lowest_temps = min_station_temps.groupby("Station_name").agg({"TempValue": "min"})
print(lowest_temps.show(10))

