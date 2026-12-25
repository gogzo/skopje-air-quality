# Performance experiments

The real silver table has about 300,000 rows, which is too small to show a difference. For these tests I built a larger table in a separate schema: 100 copies of the readings with changed sensor names and dates, about 31 million rows, written in random order.

All queries ran on a 2X-Small serverless SQL warehouse (Databricks Free Edition) with the result cache turned off. Each query was measured once, so the times are indicative.

## 1. Read less: clustering

**Question:** all readings of one sensor.

Delta stores the lowest and highest value of each column per file. In random order, every file could contain the sensor, so nothing can be skipped. Clustered by `sensor_id`, almost everything can.

| Table | Files read | Data read |
|---|---|---|
| Random order | 16 | 96.3 MB |
| `CLUSTER BY (sensor_id)` | **1** | **3.7 MB** |

That is about 26 times less data for the same query.

**Decision:** I did not cluster the real silver table. At its current size there is almost nothing to skip. It becomes worth it when the table grows to many files, with the columns people filter by.

## 2. Move less: broadcast join

**Question:** count readings per height zone, by joining 31 million readings with a list of 190 sensors.

| Join | Duration | Total task time |
|---|---|---|
| Shuffle (sort-merge) | 9.0 s | 38.5 s |
| Broadcast | **1.8 s** | **5.8 s** |

A shuffle join moves the rows of both tables between workers. A broadcast join copies the small table to every worker, so the large one stays where it is.

Not all of the difference comes from moving data. The broadcast query ran almost fully in Photon, Databricks' faster engine (99% of task time), and the forced sort-merge query only partly (40%). Both read the same data, nearly all of it from cache.

**Decision:** no hints in the pipeline. Spark normally picks a broadcast join by itself for tables this small. If both sides were large, a shuffle would be the right choice, because every worker would otherwise need a full copy in memory.
