from pyspark import sparkContext, SparkConfig

conf = SparkConf().setMaster("local").setAppName("WordCounter")
spark = SparkContext(conf = conf)

#read a local file using SparkContext 
book = spark.textFile('file:///SparkCourse/Section_2_ SparkRDD/book.text')

words_list = book.map( lambda x : x.split())
#Return a new RDD by first applying a function to all elements of this RDD, and then flattening the results.


