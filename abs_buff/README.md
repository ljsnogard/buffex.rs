# abs_buff

ABStraction of BUFFered IO.

This crate provides cancellation-safe traits for both buffered or unbuffered io devices.

## Stable borrowed reads

`TrBuffTryReadBorrowed<'de>` and its async companion `TrBuffReadBorrowed<'de>`
are `unsafe` extension traits for readers that can lend a `SegmRef<'de>` whose
memory stays valid for `'de` (for example `&'de [u8]`). They allow zero-copy
decoding of strings and byte arrays:

- `TrBuffTryReadBorrowed::try_read_borrowed` is the synchronous fast path;
- `TrBuffReadBorrowed::read_borrowed` is the asynchronous version.

Readers whose memory can be reused after a segment is reclaimed (for example a
ring buffer) should be wrapped in `OwnedRead`, which disables the borrowed fast
path and forces the `read_async` + owned fallback.
