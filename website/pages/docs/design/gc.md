# Garbage collection

Records land in object storage and stay there until something says otherwise, so every path that makes data unreachable needs a matching path that reclaims the space.

PicoMQ separates the two: making data unreachable is a metadata change, reclaiming space is background work. Nothing in the request path ever waits on a delete.

## Where garbage comes from

| Source | What becomes garbage | Reclaimed |
| --- | --- | --- |
| A trim, or Kafka `DeleteRecords` | The blocks wholly below the partition's new start | When their object is next rewritten |
| [Retention](/docs/design/streams#retention) | The blocks a topic no longer keeps | When their object is next rewritten |
| A deleted or expired topic | Every block of its partitions | When their objects are next rewritten |
| A merge | The objects that were merged | After the commit that swaps them |
| An upload that never committed | Its file and its prepared id | After the id's deadline |
| A WAL object | Its records, once a commit of data objects covers them | By its writer at once, or by the lease holder after a [failover](/docs/design/failover) |

## Compaction

Each node compacts the shards it serves, once a minute. A data object holds blocks of many streams of one shard, and compaction rewrites objects in three ways.

| Rewrite | Rule |
| --- | --- |
| Merge | A run of `4` or more neighbouring objects of like size, the largest at most `4` times the smallest, becomes one object. A merged object is at most `1 GiB` and never spans more than `24` hours of writes |
| Drop | An object is rewritten without the blocks that are no longer kept, once those are at least half of its bytes. An object with nothing left is removed |
| Drop, while the node has room | One more object a minute, with less than half to drop, while the node is under `50` % [utilization](/docs/design/memory#utilization) |

- **Which object, while there is room.** One that holds blocks of a deleted topic goes first, however few. After those, the object with the largest share to drop, from `10` % up.

<div class="pico-diagram">
<svg viewBox="0 0 690 138" width="690" role="img" aria-label="After a trim to 700, object 41 with four blocks of a stream from offset 0 to 1200 is rewritten as object 57 with only the two blocks from 600 to 1200.">
  <defs>
    <marker id="arrg" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="20" y="50" width="76" height="44" class="edge-soft"/>
  <text x="58" y="77" text-anchor="middle" class="sub">0-300</text>
  <rect x="100" y="50" width="76" height="44" class="edge-soft"/>
  <text x="138" y="77" text-anchor="middle" class="sub">300-600</text>
  <rect x="180" y="50" width="76" height="44" class="box"/>
  <text x="218" y="77" text-anchor="middle" class="label">600-900</text>
  <rect x="260" y="50" width="76" height="44" class="box"/>
  <text x="298" y="77" text-anchor="middle" class="label">900-1200</text>
  <path d="M205 30 L205 46" class="edge" marker-end="url(#arrg)"/>
  <text x="205" y="20" text-anchor="middle" class="sub">trim to 700</text>
  <text x="178" y="124" text-anchor="middle" class="sub">object 41, before</text>
  <path d="M346 72 L472 72" class="edge" marker-end="url(#arrg)"/>
  <text x="409" y="62" text-anchor="middle" class="sub">rewrite</text>
  <rect x="480" y="50" width="76" height="44" class="box"/>
  <text x="518" y="77" text-anchor="middle" class="label">600-900</text>
  <rect x="560" y="50" width="76" height="44" class="box"/>
  <text x="598" y="77" text-anchor="middle" class="label">900-1200</text>
  <text x="558" y="124" text-anchor="middle" class="sub">object 57, after</text>
</svg>
</div>

- **A block that straddles a trim is kept**, since it still holds records past the start. Reads never return the records below the start.
- **One commit.** A rewrite is committed like any other change to a shard: the new object in, the old ones out, at the shard's current [epoch](/docs/design/ownership#the-epoch-is-the-fence).
- **Trims are cleared.** The row of a trim is removed once no kept block reaches below it.

## The retention pass

Deciding what an object no longer keeps means reading its index and asking, for each stream in it, what its topic keeps. A busy shard changes with every upload, so the pass over a shard is paced.

| The pass | Effect |
| --- | --- |
| Finds where each stream's kept records begin | Reads start there at once, see [Retention](/docs/design/streams#retention) |
| Finds what each object can drop | Decides the rewrites of [Compaction](/docs/design/gc#compaction) |

| The shard | Gets its next pass |
| --- | --- |
| Changed since the last pass | `5` minutes after it |
| Did not change | `1` hour after it |
| Has a block whose age limit comes due | At that time, whatever the above |

- **By bytes.** Retention by size can run over by what is written in `5` minutes.
- **A deleted topic** in a shard that takes no writes is noticed within the hour.
- **After a move.** The node that takes a shard learns where its streams start at its first pass, within a minute.

## Two-phase deletion

Dropping an object and deleting its file are separate steps with a commit between them.

<div class="pico-diagram">
<svg viewBox="0 0 690 100" width="690" role="img" aria-label="A commit drops an object from its shard into pico_destroyed, where it waits 30 seconds before the lease holder deletes the file from storage and then the rows.">
  <defs>
    <marker id="arrd" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0 0.5 L7.5 4 L0 7.5 Z" class="arrow"/>
    </marker>
  </defs>
  <rect x="10" y="24" width="150" height="52" class="box"/>
  <text x="85" y="47" text-anchor="middle" class="label">commit</text>
  <text x="85" y="64" text-anchor="middle" class="sub">drops the object</text>
  <rect x="180" y="24" width="150" height="52" class="box-accent"/>
  <text x="255" y="47" text-anchor="middle" class="label">pico_destroyed</text>
  <text x="255" y="64" text-anchor="middle" class="sub">waits 30 s</text>
  <rect x="350" y="24" width="150" height="52" class="box"/>
  <text x="425" y="47" text-anchor="middle" class="label">delete the file</text>
  <text x="425" y="64" text-anchor="middle" class="sub">by the lease holder</text>
  <rect x="520" y="24" width="150" height="52" class="box"/>
  <text x="595" y="47" text-anchor="middle" class="label">delete the rows</text>
  <text x="595" y="64" text-anchor="middle" class="sub">DeleteObjects</text>
  <path d="M160 50 L172 50" class="edge" marker-end="url(#arrd)"/>
  <path d="M330 50 L342 50" class="edge" marker-end="url(#arrd)"/>
  <path d="M500 50 L512 50" class="edge" marker-end="url(#arrd)"/>
</svg>
</div>

1. The commit that drops an object removes it from its shard's list and adds it to `pico_destroyed`. From that moment no new read can reach it, but the bytes still exist.
2. The object waits `30` seconds, so reads in flight finish and a node that learns of the rewrite late can still read it.
3. The lease holder, described in [Leases](/docs/design/leases), deletes the files from storage, up to `2000` objects a pass, once a second.
4. It proposes `DeleteObjects`, which removes the rows.

- **The order matters.** Bytes are deleted from storage before the rows go, so a crash between the two leaves a row pointing at a deleted file, and the next pass cleans it again.
- **The reverse order** could leak bytes forever.

## Prepared ids

An object's id is prepared in SQL before its file is written, so a crashed upload leaves a row that says a file may exist.

| Step | Rule |
| --- | --- |
| Preparing | A node prepares the ids of `16` uploads in one commit and hands them out from memory |
| Lifetime | An upload asks for an id it can use for `1` hour. Ids are prepared for twice that and handed out only while a full hour is left |
| Commit | An object is added only while its id is prepared and in time, so a commit never lands on a file the sweep has deleted |
| Sweep | An id past its deadline is deleted by the same pass as dropped objects, and the file of an upload that took it with it |
| Clean stop | The node gives back the ids it did not hand out |
