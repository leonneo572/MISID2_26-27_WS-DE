# Apache HBase: Wide-Column Storage on Hadoop
Speech script, about 7 minutes (roughly 950 words)

---

## Slide 1: Title (0:00–0:30)

Good morning, everyone. Today I'll walk you through Apache HBase. We'll start with how it is built. Then we'll look at how it differs from two families of systems people often confuse it with: true column-oriented stores like Parquet and ClickHouse, and Cassandra.

## Slide 2: Agenda (0:30–0:50)

We have three parts. First, the architecture: the data model, regions, and the write path. Second, the comparisons. Third, a simple way to decide which system fits which workload.

## Slide 3: The data model (0:50–1:50)

The best way to think about HBase is as a sorted, sparse, multidimensional map. A value is found by four things: a row key, a column family, a column qualifier, and a timestamp.

Two details matter. Rows are kept sorted by row key, which is what makes range scans cheap. And the table is sparse. A missing cell costs nothing, so rows in the same table can have very different columns.

The name is misleading. HBase is called "column-oriented", but the grouping is by column family, not by single column. Hold that thought, because it comes back in the comparison.

## Slide 4: Architecture and regions (1:50–3:00)

A table is split by row-key range into regions. Each region is served by exactly one RegionServer at a time. That one-owner rule is why HBase can offer strong consistency on single-row operations.

The HMaster does not sit in the data path. It assigns regions and handles failover. ZooKeeper tracks which servers are alive. The data itself lives in HDFS, so storage is replicated by the file system rather than by HBase. When a region grows too large, it splits, and the master can move the halves to balance load.

## Slide 5: The write path (3:00–4:10)

This is the part I'd most like you to remember. HBase is a log-structured merge store.

A write goes first to the write-ahead log, so it survives a crash. Then it goes into the MemStore, an in-memory sorted buffer. The client gets its acknowledgment at that point, and that is why writes are fast.

When the MemStore fills, it is flushed to disk as an immutable HFile on HDFS. Over time, many HFiles accumulate. Compaction merges them in the background, which keeps reads fast and cleans up deleted data. The trade-off is background I/O, known as write amplification.

## Slide 6: HBase versus columnar stores (4:10–5:00)

Now to the comparison. Parquet and ClickHouse are truly columnar. They store each column contiguously, so a query that touches three columns out of a hundred reads only those three, and the compression is excellent. That's ideal for analytics across millions of rows.

HBase stores whole rows together within a column family, sorted by key. So it excels at fetching one row, or a key range, in milliseconds. It is poor at scanning everything for one column. Same word, "column", very different physical layout.

## Slide 7: HBase versus Cassandra (5:00–5:50)

Cassandra is also a wide-column LSM store, so the write path will look familiar. The difference is architectural.

HBase has a master and relies on Hadoop. Each region has a single owner, giving strong consistency. Cassandra is masterless. Data is spread by hashing the partition key, and replicas are tunable for consistency. That gives it always-on writes across data centers, but with eventual consistency unless you pay for stronger levels. And because HBase sorts by key, range scans are natural. In Cassandra they are more limited.

## Slide 8: Choosing by workload (5:50–6:20)

So the choice follows the workload. If you need strongly consistent random access and key-range scans inside the Hadoop ecosystem, choose HBase. If you need writes that stay available across data centers, choose Cassandra. If you are analyzing many rows but few columns, choose Parquet or ClickHouse.

## Slide 9: Key takeaways (6:20–6:45)

To sum up: HBase is a sorted sparse map. Regions give it scale and consistency. The LSM write path gives it write speed. And "columnar" does not mean the same thing across these systems.

## Slide 10: Thank you (6:45–7:00)

Thank you. I'm happy to take questions. And if you'd like to see this in action, we have a short lab demo: creating a table, inserting rows, and scanning a key range in the HBase shell.

---

### Delivery notes
- Pause after slide 3's "hold that thought" and slide 5's "remember" lines.
- If you run long, trim slide 4's split and rebalance detail, and shorten slide 7.
- Likely questions: How does HBase recover when a RegionServer fails (WAL replay)? What causes hotspotting (monotonic row keys)? Why not use HBase for analytics?
