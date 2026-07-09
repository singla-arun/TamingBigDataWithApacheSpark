# Movie Similarities on MovieLens 1M (Cluster-Ready)

Notes on `MovieSimilarities1M.py` — the cloud/cluster version of the movie
similarity script, adapted from the 100K dataset version to run on
Amazon EMR (or any Spark cluster) against the MovieLens 1M dataset.

## What changed vs. the 100K version

1. **Dataset**: MovieLens 1M (`ml-1m`) instead of 100K.
   - Download from grouplens.org → Datasets → MovieLens 1M.
   - More current (2003) but still dated; full modern dataset has 40M+
     ratings and needs a much bigger cluster — 1M is used here to keep
     cluster costs down.

2. **Movie name lookup file**: now `movies.dat` (was a different filename
   in the 100K set). Must be placed in the same local directory as the
   driver script on the cluster's master node — `loadMovieNames()` reads
   it from the local filesystem, not S3.
   - **Why local instead of S3, unlike ratings.dat**: `loadMovieNames()`
     uses plain Python `open()`, which only understands local filesystem
     paths — it has no idea what `s3://`/`s3n://` mean. Those URI schemes
     only resolve through Spark's Hadoop FileSystem layer (`sc.textFile`,
     `spark.read.*`), not vanilla Python file I/O. So the file has to
     physically sit on whichever node runs the driver.
   - This is a decision forced by *how the code reads the file*, not a
     hard rule that small files must be local. Could avoid the manual
     copy step by reading it through Spark instead —
     `sc.textFile("s3n://.../movies.dat").collect()` — and building the
     dict from the collected lines on the driver, or by fetching the S3
     object directly via `boto3`.
   - **General rule for deciding where a file needs to live**: does it
     feed a Spark distributed operation (RDD/DataFrame transformation
     that runs across executors)? Then it needs shared storage every
     executor can reach — S3/HDFS — since executors run on separate
     machines and can't see files sitting only on the master's local
     disk. `ratings.dat` fits this: fed into `sc.textFile()`, processed
     in parallel via map/join/groupBy across the cluster.
     Or is it only touched by driver-side code, never referenced inside
     a transformation lambda that executors run? Then a local file is
     fine — no distribution needed. `movies.dat` fits this: the `nameDict`
     it builds is only used in the final `print()` loop after `.take(10)`
     brings results back to the driver, never inside a distributed op.

3. **Delimiter**: both `movies.dat` and `ratings.dat` use `::` as the
   field separator (new format vs. the 100K set's format). Parsing
   updated accordingly (`line.split("::")`).

4. **Ratings data source**: loaded from S3 instead of local disk —
   `s3n://sundog-spark/ml-1m/ratings.dat`. Illustrates the general
   pattern for big data: source data usually lives on a distributed
   store (S3, HDFS, etc.), not on the machine running the driver. An
   `hdfs://` URL would work the same way if using HDFS instead of S3.
   - Note: the lecturer uploaded the 1M ratings file to a personal S3
     bucket for convenience; per the MovieLens license you're expected
     to download it yourself from grouplens.org rather than pull from
     someone else's bucket.

5. **Empty `SparkConf()`**: `conf = SparkConf()` is created with no
   `setMaster()` / `setAppName()` calls. This is deliberate — leaving it
   empty means Spark falls back to whatever is passed on the
   `spark-submit` command line plus EMR's pre-configured cluster settings
   (Spark on top of Hadoop YARN). If `master` were hardcoded to `local`,
   the job would only run on the master node and not actually use the
   cluster.

6. **Movie IDs differ** between the 100K and 1M datasets — e.g. Star Wars
   is movie ID 260 in the 1M set (not 50 as in the 100K set).

## Everything else unchanged

Core algorithm is identical to the 100K version: self-join ratings by
user to build every movie pair a user rated, compute cosine similarity
per pair, filter/sort for "good" similar movies above score and
co-occurrence thresholds.

## What it takes to run a script on a cluster (teed up for next lecture)

- Get the script + `movies.dat` onto the EMR master node.
- Put the ratings data somewhere the cluster can reach (S3/HDFS).
- Launch/configure the EMR cluster (Spark on YARN).
- Run via `spark-submit`, passing master/deploy settings on the command
  line rather than hardcoding them in the script.
