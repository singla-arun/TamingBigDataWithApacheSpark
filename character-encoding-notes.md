# Character Sets & Encoding Schemes

Notes from working with `ml-100k/u.item` (MovieLens dataset), which is encoded in ISO-8859-1, not UTF-8.

## Unicode vs UTF-8

- **Unicode** — a character set/standard. Maps every character to a number (codepoint). E.g. `é` = U+00E9, `中` = U+4E2D. Says nothing about how bytes are stored on disk.
- **UTF-8** — one *encoding scheme* for Unicode. Converts codepoints into byte sequences. Variable width:
  - ASCII chars → 1 byte
  - Latin accented chars → 2 bytes
  - CJK chars → 3 bytes
  - Emoji / rare chars → 4 bytes
- Other encodings for the same Unicode set exist too: UTF-16, UTF-32.
- Legacy, non-Unicode-native schemes also exist: ISO-8859-1, Windows-1252 — each covers only a subset of characters (ISO-8859-1 = Western European, 256 chars total).
- UTF-8 can represent **every** Unicode codepoint — it's a superset of what ISO-8859-1 can hold, just with a different byte layout for non-ASCII chars.

## Why u.item needs ISO-8859-1, not UTF-8

Movie titles include accented/foreign characters (French, Spanish names etc). Dataset was authored pre-UTF-8-dominance and encoded in ISO-8859-1 (Latin-1). Reading it with the wrong decoder either throws an error or produces garbled/replacement characters.

Fix applied in [movie-similarities-dataframe.py:57](Section_4_Advanced_Spark/python/movie-similarities-dataframe.py#L57):

```python
movieNames = spark.read \
      .option("sep", "|") \
      .option("charset", "ISO-8859-1") \
      .schema(movieNamesSchema) \
      .csv("file:///SparkCourse/ml-100k/u.item")
```

## Why the file looks fine in VS Code / Notepad++ without special config

1. **Most bytes are plain ASCII** — titles, dates, delimiters, URLs. ASCII (0x00–0x7F) is byte-identical across UTF-8, ISO-8859-1, and Windows-1252. Encoding choice only matters for the non-ASCII bytes.
2. **Editors auto-detect encoding** rather than assuming UTF-8. VS Code and Notepad++ both run heuristic detection on file open; if no valid UTF-8 byte pattern is found, they fall back to system locale encoding (commonly Windows-1252 on Windows), which overlaps closely with ISO-8859-1 in the byte ranges u.item actually uses.

Note: Windows-1252 ≠ ISO-8859-1 exactly — they differ in the 0x80–0x9F range (curly quotes, em-dash, etc. vs control chars). For u.item, the accented characters live in the 0xA0+ range where both schemes agree, so it renders correctly either way.

## Read → re-save round trip (lossless vs lossy)

- **Correct case:** Decode file using its true source encoding (ISO-8859-1) → get correct Unicode codepoints in memory → save as UTF-8 → **lossless**. Every ISO-8859-1 codepoint (U+0000–U+00FF) is representable in UTF-8. Byte layout changes (single-byte accented chars become 2-byte UTF-8 sequences), but no information is lost.
- **Incorrect case:** Decode using the wrong scheme (e.g. treat ISO-8859-1 bytes as UTF-8) → produces mojibake / wrong codepoints in memory. Re-saving that as UTF-8 just preserves the corruption — not recoverable by fixing the save step after the fact. Correctness depends entirely on the **read/decode** step matching the true source encoding.

## Worked example: decoding and re-encoding `é`

Character: **é**, Unicode codepoint **U+00E9**.

**1. Raw byte on disk (ISO-8859-1 file)**

Byte `0xE9` (binary `11101001`, decimal 233). ISO-8859-1 quirk: byte value == codepoint number for the 0–255 range, so no lookup math needed — the byte *is* the codepoint.

**2. Decode byte → codepoint (correct scheme: ISO-8859-1)**

Decoder reads `0xE9`, maps directly to codepoint U+00E9. Now held in memory as an abstract Unicode codepoint, no longer tied to a specific file encoding.

**2b. What goes wrong decoding as UTF-8 instead**

UTF-8 decoder sees `0xE9` = `11101001`. Leading bits `1110` signal "start of a 3-byte sequence" — decoder expects two more bytes matching `10xxxxxx` right after. Bytes from a Latin-1 file almost never match that pattern → decode error or replacement character (�). Root cause of mojibake.

**3. Encode codepoint U+00E9 → UTF-8 bytes**

UTF-8 rule for codepoints U+0080–U+07FF, 2-byte pattern:

```
byte1: 110xxxxx
byte2: 10xxxxxx
```

Codepoint E9 in 11-bit binary: `000 1110 1001`

Split into top 5 bits / bottom 6 bits:

```
top5    = 00011
bottom6 = 101001
```

Fill template:

```
byte1 = 110 00011 = 11000011 = 0xC3
byte2 = 10 101001 = 10101001 = 0xA9
```

**Result:** é on disk — 1 byte (`0xE9`) in ISO-8859-1 vs 2 bytes (`0xC3 0xA9`) in UTF-8. Same character, same codepoint internally, different byte footprint per file.

Full chain:

```
ISO-8859-1 file byte:  E9
        ↓ decode (correct scheme)
Unicode codepoint:     U+00E9
        ↓ encode UTF-8
UTF-8 file bytes:      C3 A9
```
