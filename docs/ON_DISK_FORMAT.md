# On-disk format 1

A log is one directory of segment files. Every integer is little-endian. CRC-32 is the IEEE one,
as `crc32fast` computes it.

## Frame

One record is one frame:

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | `len`: length of the payload, `u32` |
| 4 | 4 | CRC-32 of the four `len` bytes, `u32` |
| 8 | 4 | CRC-32 of the payload, `u32` |
| 12 | `len` | the payload |

The header is 12 bytes. A payload is at most `u32::MAX` bytes and may be empty. The length has a
CRC of its own, so a damaged length is never taken for a record that a crash cut short.

### Example

The payload `abc`, 15 bytes in all:

```text
03 00 00 00  f2 70 f1 33  c2 41 24 35  61 62 63
len = 3      crc32(len)   crc32(abc)   a  b  c
```

`crc32(len)` is `0x33f170f2` and `crc32(payload)` is `0x352441c2`. The test
`frame::tests::the_format_is_pinned` holds these bytes, so the format cannot change unnoticed.

## Segment

- The file `segment-{first_seq:020}.log` holds whole frames of consecutive records, with nothing
  between them. Its first frame is record `first_seq`: `segment-00000000000000000001.log` starts
  with record 1.
- Seqs are `u64`, contiguous, and start at 1. A frame does not hold its seq: it follows from the
  file name and the frame's place in the file. A frame in the place of record `u64::MAX` is
  corrupt, since no seq follows it.
- A segment starts with the seq after the last one of the segment before it. The first segment
  need not start at 1: `prune_before` removes segments from the start.
- A writer starts a new segment once the open one has reached `segment_bytes`, so a segment may
  end past that size, by at most one frame. An empty segment is never closed: the next record
  goes into it.
- The last segment may be empty. After every record was cut, it holds the log's position in its
  name.
- A closed segment is fsynced before the next one is created. So only the last segment can hold
  bytes that no fsync made durable.

The format version is in the file name: a later format would use another suffix, so code for
format 1 never reads it by mistake.

Other files may be in the directory, and a reader ignores them. The log itself makes `wal.lock` (the
writer's lock, always empty), `wal.trim.lock` (the lock of `prune_before` and `Wal::truncate_after`,
always empty, made when a writer creates or opens the log), and `segment-{first_seq:020}.log.tmp` (a
rewrite of a segment that a crash stopped; the next rewrite of that segment starts it anew).

## Torn tail

A crash can leave a half-written end. A bad frame is a torn tail, which recovery cuts, only at
the end of the last segment, and only if it is one of these:

- a partial header;
- a valid header whose payload runs past the end of the file;
- a valid header whose payload is complete, fails its CRC, and ends exactly at the end of the
  file;
- nothing but zero bytes up to the end of the file. A zero header is never valid, because the
  CRC-32 of four zero bytes is not zero.

Any other bad frame is corruption and is refused: one in an earlier segment, one whose header
fails its CRC, and one with a bad payload and more bytes after it.

The rule has an ambiguity. If the last record was committed and its payload is damaged later, it
looks like a torn tail and is cut.

## Reserved rule

A log written with `WalOptions::preallocate` has reserved zeros behind the data of its open
segment, so a crash can leave part of a frame with zeros after it. For such a log only, two more
bad frames at the end of the last segment are a torn tail:

- a bad payload with nothing but zeros after it;
- a bad header (the 12 bytes) with nothing but zeros after it.

Everything else stays corruption, also zeros with other bytes behind them. The ambiguity is wider
here: a damaged last record that only zeros follow is cut, even if it was committed.

`scan` never uses this rule. `scan_reserved` does, and so does `Wal::open` when `preallocate` is
on. `Wal::close` cuts the reserved space off, so a closed log follows the strict rule.
