
from pyspark.sql import SparkSession
from pyspark.sql.functions import desc, asc

#Create a session
spark = SparkSession.builder.master("local[*]").appName("Myapp").getOrCreate()

#Use the dataframereader API method read to create a dataframe

#friends = spark.read.csv(path = "file:///SparkCourse/fakefriends-header.csv", header="true", inferSchema="true")

friends = spark.read.option("header", "true").option("inferSchema", "true").csv(path = "file:///SparkCourse/fakefriends-header.csv")
print(friends.show())

# #Use the SQL API with SQL like Syntax
# friends.createOrReplaceTempView("friends_table")
# sum_friends_by_age = spark.sql("SELECT age, sum(friends) from friends_table GROUP BY age ORDER BY sum(friends) desc")
# print(sum_friends_by_age.show())

#Use the SQL API with function like Syntax

friends_by_age = friends.groupby("age").agg( {"friends":"sum"}).sort(desc("sum(friends)"))
print(friends_by_age.show(10))







