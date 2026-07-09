from pyspark.sql import SparkSession
from pyspark.sql import functions as func
from pyspark.sql.types import IntegerType
import sys

def computeCosineSimilarity(spark, data):
    # Compute xx, xy and yy columns
    pairScores = data \
      .withColumn("xx", func.col("rating1") * func.col("rating1")) \
      .withColumn("yy", func.col("rating2") * func.col("rating2")) \
      .withColumn("xy", func.col("rating1") * func.col("rating2"))

    # Compute numerator, denominator and numPairs columns
    calculateSimilarity = pairScores \
      .groupBy("movie1", "movie2") \
      .agg( \
        func.sum(func.col("xy")).alias("numerator"), \
        (func.sqrt(func.sum(func.col("xx"))) * func.sqrt(func.sum(func.col("yy")))).alias("denominator"), \
        func.count(func.col("xy")).alias("numPairs")
      )

    # Calculate score and select only needed columns (movie1, movie2, score, numPairs)
    result = calculateSimilarity \
      .withColumn("score", \
        func.when(func.col("denominator") != 0, func.col("numerator") / func.col("denominator")) \
          .otherwise(0) \
      ).select("movie1", "movie2", "score", "numPairs")

    return result

# Get movie name by given movie id
def getMovieName(movieNames, movieId):
    result = movieNames.filter(func.col("movieID") == movieId) \
        .select("movieTitle").collect()[0]

    return result[0]

# Note: no .master(...) here on purpose. Leaving it unset lets spark-submit's
# --master / --deploy-mode flags and EMR's built-in Spark-on-YARN config take
# over, so this actually runs across the cluster instead of just the master node.
spark = SparkSession.builder.appName("MovieSimilarities1M").getOrCreate()

# DataFrame API has no per-call partitionBy like the RDD version. Instead this
# config sets the number of partitions Spark uses for ALL shuffles in this job
# (the self-join below and the groupBy in computeCosineSimilarity) - same role
# as the two partitionBy(100) calls in the RDD script. Same sizing rule
# applies: >= cores in the cluster, 100 is a reasonable start.
spark.conf.set("spark.sql.shuffle.partitions", "100")

# movies.dat is "MovieID::Title::Genres", loaded locally from the master node's
# working directory (same place as this script).
movieNamesRaw = spark.read.text("movies.dat")
movieNames = movieNamesRaw.select(func.split(func.col("value"), "::").alias("fields")) \
    .select( \
        func.col("fields")[0].cast(IntegerType()).alias("movieID"), \
        func.col("fields")[1].alias("movieTitle") \
    )

# ratings.dat is "UserID::MovieID::Rating::Timestamp", loaded from S3.
ratingsRaw = spark.read.text("s3n://sundog-spark/ml-1m/ratings.dat")
ratings = ratingsRaw.select(func.split(func.col("value"), "::").alias("fields")) \
    .select( \
        func.col("fields")[0].cast(IntegerType()).alias("userID"), \
        func.col("fields")[1].cast(IntegerType()).alias("movieID"), \
        func.col("fields")[2].cast(IntegerType()).alias("rating") \
    )

# Emit every movie rated together by the same user.
# Self-join to find every combination.
# Select movie pairs and rating pairs
moviePairs = ratings.alias("ratings1") \
      .join(ratings.alias("ratings2"), (func.col("ratings1.userId") == func.col("ratings2.userId")) \
            & (func.col("ratings1.movieId") < func.col("ratings2.movieId"))) \
      .select(func.col("ratings1.movieId").alias("movie1"), \
        func.col("ratings2.movieId").alias("movie2"), \
        func.col("ratings1.rating").alias("rating1"), \
        func.col("ratings2.rating").alias("rating2"))

moviePairSimilarities = computeCosineSimilarity(spark, moviePairs).cache()

if (len(sys.argv) > 1):
    scoreThreshold = 0.97
    coOccurrenceThreshold = 50.0

    # Note: movie IDs differ from the 100K dataset. Star Wars is 260 here, not 50.
    movieID = int(sys.argv[1])

    # Filter for movies with this sim that are "good" as defined by
    # our quality thresholds above
    filteredResults = moviePairSimilarities.filter( \
        ((func.col("movie1") == movieID) | (func.col("movie2") == movieID)) & \
          (func.col("score") > scoreThreshold) & (func.col("numPairs") > coOccurrenceThreshold))

    # Sort by quality score.
    results = filteredResults.sort(func.col("score").desc()).take(10)

    print("Top 10 similar movies for " + getMovieName(movieNames, movieID))

    for result in results:
        # Display the similarity result that isn't the movie we're looking at
        similarMovieID = result.movie1
        if (similarMovieID == movieID):
          similarMovieID = result.movie2

        print(getMovieName(movieNames, similarMovieID) + "\tscore: " \
              + str(result.score) + "\tstrength: " + str(result.numPairs))
