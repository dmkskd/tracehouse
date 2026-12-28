/** Paragraphs of the Part flow help behind the (?), shared by the Merges tab summary and the Part flow page. */
export const PURPOSE = <div>Part flow compares, for each MergeTree table, the parts that inserts create (NewPart) with the parts that merges remove (MergeParts). The number of active parts stays constant while the two are equal. When inserts create more parts than merges remove, active parts grow, each SELECT reads more parts (SelectedParts), and ClickHouse delays inserts (DelayedInserts) and then rejects them with <code>TOO_MANY_PARTS</code>.</div>;

export const DOTS = <div style={{ marginTop: 8 }}>The dot is red when the max active parts per partition reach <code>parts_to_delay_insert</code> or a MergeParts event has an error. It is amber when they reach half of <code>parts_to_delay_insert</code> or an insert was delayed.</div>;

export const SERVERS = <div style={{ marginTop: 8 }}>All shards counts one replica per shard, because the replicas of a shard hold copies of the same parts. Choosing a server in Servers counts that replica only. Active parts and merge activity cover those replicas, and INSERT and SELECT cover every replica of their shards.</div>;
