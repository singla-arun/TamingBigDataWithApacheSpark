# Partitioning & Cluster Sizing on EMR

Covers: why partitioning matters, RDD vs DataFrame partitioning API,
how to size partitions/memory for an EMR cluster, and the end-to-end
steps to actually run the job on EMR. Builds on
[movie_similarities_1m_notes.md](movie_similarities_1m_notes.md).

## Why partitioning matters

Running the movie-similarity job as-is on the 1M ratings dataset (even
on a cluster) fails or hangs. Reason: the self-join to build every
movie-pair combination blows up in size. Spark does **not**
automatically spread work optimally across a cluster — partitioning is
a manual decision, not a default behavior.

Symptom of missing/wrong partitioning: executors fail and hang with no
clear error, hard to diagnose.

## Where to partition — RDD API

Call `.partitionBy(N)` on a key-value RDD right before any shuffle
operation. Shuffle ops that benefit: `join`, `cogroup`, `groupByKey`,
`reduceByKey`, `combineByKey`, `leftOuterJoin`, `rightOuterJoin`,
`lookup`.

In [MovieSimilarities1M.py](../python/MovieSimilarities1M.py), called
twice — once before the self-join, once before `groupByKey`:

```python
ratingsPartitioned = ratings.partitionBy(100)          # before self-join
...
moviePairs = uniqueJoinedRatings.map(makePairs).partitionBy(100)  # before groupByKey
```

Once set, Spark tries to preserve that partitioning downstream. Each
`partitionBy()` call is independent — different stages *can* use
different partition counts if their data sizes differ significantly
(e.g. post-join data is much larger than pre-join).

## Where to partition — DataFrame API

No per-call `partitionBy(N)` equivalent. Instead, one config governs
partition count for **all** shuffles in the job (joins, groupBy, etc.):

```python
spark.conf.set("spark.sql.shuffle.partitions", "100")
```

Set once, right after `SparkSession` creation — see
[MovieSimilarities1MDataFrame.py](../python/MovieSimilarities1MDataFrame.py).
For finer, per-stage control, call `.repartition(N)` on a specific
DataFrame before a particular operation — otherwise every shuffle in
the job shares the same partition count.

Can also be set from the command line instead of hardcoded, to keep it
tunable per cluster without editing the script:

```
spark-submit --conf spark.sql.shuffle.partitions=200 MovieSimilarities1MDataFrame.py 260
```

## Choosing the number of partitions

- **Too few** → cluster underused, can't spread work out.
- **Too many** → shuffle/scheduling overhead, chunks too small to be
  worth an executor task.
- **Rule of thumb**: partitions ≥ cores available in the cluster (or as
  many as fit in memory).
- 100 was the lecturer's number for a ~5-10 node cluster — that's
  **not** a universal default.
- For a small cluster (e.g. 1 executor), scale partitions to that
  executor's core count instead: **2-4x executor cores**, not 100.
  Example: 4-core executor → 8-16 partitions. Excess partitions past
  that just add scheduling overhead with no parallelism gain, since
  there's only one executor to run them.

## `partitionBy`/`shuffle.partitions` vs `.master(...)` — not the same knob

These control unrelated things, so no conflict setting both:

| Setting | Controls | Set where |
|---|---|---|
| `.master(...)` | **Where** the job runs — which cluster manager/nodes (YARN via EMR, standalone, local) | Left unset in script; comes from `spark-submit --master` + EMR's Spark-on-YARN config |
| `spark.sql.shuffle.partitions` / RDD `partitionBy(N)` | **How many chunks** shuffle stages split into once running | Hardcoded in script or via `--conf` at submit time |

Leaving `.master(...)` unset in the script is what makes it a
"cluster" job at all — hardcoding `local[*]` would confine it to the
master node regardless of partition count.

## Sizing executor/master memory (EMR)

For a small cluster (e.g. 1 master node + 1 executor node):

- **Usable memory per node** ≈ 90% of node RAM (rest reserved for
  OS/YARN daemons).
- **`spark.executor.memory`** — most of that usable memory, since with
  only 1 executor there's no need to split memory across multiple
  executors per node.
- **`spark.executor.memoryOverhead`** — defaults to 10% of executor
  memory (min 384MB); leave as default unless the job spikes off-heap
  usage.
- **`spark.executor.cores`** — set to the instance's vCPU count; this
  is also what should drive the partition count above (2-4x this
  value).
- **Driver/master memory** — the master node in EMR also runs cluster
  management daemons, so don't starve it, but this job only does
  `.take(10)` (small result set), so the default driver memory (1g) is
  fine. Only bump `spark.driver.memory` if the script does large
  `.collect()` calls.

### Example

Instance type m5.xlarge (4 vCPU / 16GB RAM), 1 master + 1 executor:

```
spark-submit --executor-cores 4 --executor-memory 12g \
  --conf spark.sql.shuffle.partitions=16 \
  MovieSimilarities1MDataFrame.py 260
```

(12g executor memory leaves ~4GB headroom for OS/overhead on a 16GB
node; 16 partitions = 4x the 4 available cores.)

### Caveat

1 master + 1 executor is a minimal cluster — closer to a
distributed-mode smoke test than real horizontal scaling. Useful for
validating the EMR/spark-submit deploy path works, but the benefit of
partitioning tuning only really shows once more executors are added.

## Running the job on EMR — step by step

1. **Create an EC2 key pair.** AWS Console → EC2 → Key Pairs → Create
   key pair. Download the `.pem` file — this is how you'll SSH into
   the cluster's master node later. Keep it somewhere safe; AWS won't
   let you re-download it.

2. **Convert the key for PuTTY (Windows only).** PuTTY doesn't accept
   `.pem` directly — use **PuTTYgen** to load the `.pem` and save it
   as a `.ppk` file. (Mac/Linux can skip this and use the `.pem` with
   plain `ssh`/`scp`.)

3. **Launch the EMR cluster.** EMR Console → Create cluster:
   - Application bundle: include **Spark**.
   - Instance groups: set master + core/task node count and instance
     types (see sizing guidance above — e.g. m5.xlarge for a 1
     master + 1 executor test cluster).
   - **EC2 key pair**: select the key pair from step 1 — required for
     SSH access.
   - Security group: make sure SSH (port 22) is allowed from your IP
     (EMR's default master security group usually needs this opened
     manually).

4. **Get the master node's connection info.** Once the cluster status
   is "Waiting", EMR Console → cluster → Summary tab has the **Master
   public DNS**. Note it down.

5. **Connect to the master node.**
   - PuTTY (Windows): host = `hadoop@<master-public-dns>`, load the
     `.ppk` under Connection → SSH → Auth.
   - `ssh` (Mac/Linux): `ssh -i keypair.pem hadoop@<master-public-dns>`

6. **Get the data files and script onto the master node.** Files
   needed locally on the master (same working directory), because
   `loadMovieNames()` reads `movies.dat` off local disk rather than
   S3:
   - `movies.dat` — from the MovieLens 1M dataset (grouplens.org).
     Required locally; the script does **not** read this from S3.
   - The driver script itself:
     - [MovieSimilarities1M.py](../python/MovieSimilarities1M.py)
       (RDD version), or
     - [MovieSimilarities1MDataFrame.py](../python/MovieSimilarities1MDataFrame.py)
       (DataFrame version)
   - `ratings.dat` does **not** need to go to the master — both
     scripts read it straight from S3
     (`s3n://sundog-spark/ml-1m/ratings.dat`). Per the MovieLens
     license, you should upload your own copy to your own S3 bucket
     rather than reuse someone else's, and update the `s3n://` URL in
     the script to match.
   - Transfer method: PuTTY's `pscp` (Windows) or `scp` (Mac/Linux)
     from your local machine to the master, e.g.:
     ```
     pscp -i keypair.ppk movies.dat MovieSimilarities1M.py hadoop@<master-public-dns>:~
     ```
     Alternatively, if the files are staged in S3, `aws s3 cp
     s3://your-bucket/movies.dat .` directly on the master.

7. **Submit the job with `spark-submit`.** Run from the master node's
   shell, with no `.master(...)` baked into the script — EMR's
   Spark-on-YARN setup supplies it. Include the memory/partition flags
   from the sizing section above, and the target movie ID as the
   script argument:
   ```
   spark-submit --executor-cores 4 --executor-memory 12g \
     --conf spark.sql.shuffle.partitions=16 \
     MovieSimilarities1MDataFrame.py 260
   ```
   (`260` = Star Wars in the 1M dataset, per the ID note above.)

8. **Check results.** Console output prints the top-10 similar movies
   directly. The RDD version also writes the full pairwise similarity
   results to `movie-sims` (via `saveAsTextFile`) — check with `hadoop
   fs -ls`/`-cat` if that output went to HDFS, or the equivalent S3
   path if redirected there.

9. **Terminate the cluster when done.** EMR bills per-second while
   running — terminate from the EMR Console once finished, to avoid
   ongoing cost (echoes the earlier note about keeping dataset size
   down to control costs).
