use anyhow::{anyhow, bail, Result};
use quantlab_core::Bar;
use serde::Serialize;
use serde_json::{Map, Number, Value};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::path::Path;

const MAX_IPC_FRAME_BYTES: usize = 128 * 1024 * 1024;
const QLARW_MAGIC: &[u8; 8] = b"QLARW01\0";

/// Encodes any `serde::Serialize` value into standard MsgPack v5 binary bytes
/// (IEEE-754 big-endian `float64` `0xcb`, compact var-ints, and binary UTF-8 strings).
pub fn encode_msgpack<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let val = serde_json::to_value(value)?;
    let mut buf = Vec::with_capacity(512);
    encode_msgpack_value(&val, &mut buf);
    Ok(buf)
}

pub fn encode_msgpack_value(val: &Value, out: &mut Vec<u8>) {
    match val {
        Value::Null => out.push(0xc0),
        Value::Bool(false) => out.push(0xc2),
        Value::Bool(true) => out.push(0xc3),
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                encode_uint(u, out);
            } else if let Some(i) = n.as_i64() {
                encode_int(i, out);
            } else {
                let f = n.as_f64().unwrap_or(0.0);
                out.push(0xcb);
                out.extend_from_slice(&f.to_be_bytes());
            }
        }
        Value::String(s) => encode_str(s, out),
        Value::Array(arr) => {
            let len = arr.len();
            if len <= 15 {
                out.push(0x90 | (len as u8));
            } else if len <= u16::MAX as usize {
                out.push(0xdc);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            } else {
                out.push(0xdd);
                out.extend_from_slice(&(len as u32).to_be_bytes());
            }
            for item in arr {
                encode_msgpack_value(item, out);
            }
        }
        Value::Object(map) => {
            let len = map.len();
            if len <= 15 {
                out.push(0x80 | (len as u8));
            } else if len <= u16::MAX as usize {
                out.push(0xde);
                out.extend_from_slice(&(len as u16).to_be_bytes());
            } else {
                out.push(0xdf);
                out.extend_from_slice(&(len as u32).to_be_bytes());
            }
            for (k, v) in map {
                encode_str(k, out);
                encode_msgpack_value(v, out);
            }
        }
    }
}

#[inline]
fn encode_uint(u: u64, out: &mut Vec<u8>) {
    if u <= 0x7f {
        out.push(u as u8);
    } else if u <= u8::MAX as u64 {
        out.push(0xcc);
        out.push(u as u8);
    } else if u <= u16::MAX as u64 {
        out.push(0xcd);
        out.extend_from_slice(&(u as u16).to_be_bytes());
    } else if u <= u32::MAX as u64 {
        out.push(0xce);
        out.extend_from_slice(&(u as u32).to_be_bytes());
    } else {
        out.push(0xcf);
        out.extend_from_slice(&u.to_be_bytes());
    }
}

#[inline]
fn encode_int(i: i64, out: &mut Vec<u8>) {
    if i >= 0 {
        encode_uint(i as u64, out);
    } else if i >= -32 {
        out.push((i as i8) as u8);
    } else if i >= i8::MIN as i64 {
        out.push(0xd0);
        out.push((i as i8) as u8);
    } else if i >= i16::MIN as i64 {
        out.push(0xd1);
        out.extend_from_slice(&(i as i16).to_be_bytes());
    } else if i >= i32::MIN as i64 {
        out.push(0xd2);
        out.extend_from_slice(&(i as i32).to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&i.to_be_bytes());
    }
}

#[inline]
fn encode_str(s: &str, out: &mut Vec<u8>) {
    let bytes = s.as_bytes();
    let len = bytes.len();
    if len <= 31 {
        out.push(0xa0 | (len as u8));
    } else if len <= u8::MAX as usize {
        out.push(0xd9);
        out.push(len as u8);
    } else if len <= u16::MAX as usize {
        out.push(0xda);
        out.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        out.push(0xdb);
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
    out.extend_from_slice(bytes);
}

/// Decodes a MsgPack v5 binary payload into `serde_json::Value`.
pub fn decode_msgpack_value(buf: &[u8]) -> Result<Value> {
    let mut off = 0usize;
    decode_at(buf, &mut off, 0)
}

fn take<'a>(buf: &'a [u8], off: &mut usize, n: usize) -> Result<&'a [u8]> {
    let end = off
        .checked_add(n)
        .ok_or_else(|| anyhow!("MsgPack offset overflow"))?;
    if end > buf.len() {
        bail!(
            "Unexpected EOF decoding MsgPack frame (need {end}, len {})",
            buf.len()
        );
    }
    let slice = &buf[*off..end];
    *off = end;
    Ok(slice)
}

fn decode_at(buf: &[u8], off: &mut usize, depth: usize) -> Result<Value> {
    if depth > 64 {
        bail!("MsgPack nesting depth exceeded 64");
    }
    let tag = take(buf, off, 1)?[0];
    match tag {
        0x00..=0x7f => Ok(Value::Number(Number::from(tag as u64))),
        0xe0..=0xff => Ok(Value::Number(Number::from((tag as i8) as i64))),
        0x80..=0x8f => decode_map(buf, off, (tag & 0x0f) as usize, depth),
        0x90..=0x9f => decode_array(buf, off, (tag & 0x0f) as usize, depth),
        0xa0..=0xbf => decode_utf8(buf, off, (tag & 0x1f) as usize),
        0xc0 => Ok(Value::Null),
        0xc2 => Ok(Value::Bool(false)),
        0xc3 => Ok(Value::Bool(true)),
        0xc4 => {
            let n = take(buf, off, 1)?[0] as usize;
            decode_utf8(buf, off, n)
        }
        0xc5 => {
            let b = take(buf, off, 2)?;
            let n = u16::from_be_bytes([b[0], b[1]]) as usize;
            decode_utf8(buf, off, n)
        }
        0xc6 => {
            let b = take(buf, off, 4)?;
            let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
            decode_utf8(buf, off, n)
        }
        0xca => {
            let b = take(buf, off, 4)?;
            let f = f32::from_be_bytes([b[0], b[1], b[2], b[3]]) as f64;
            Ok(Number::from_f64(f).map_or(Value::Null, Value::Number))
        }
        0xcb => {
            let b = take(buf, off, 8)?;
            let f = f64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
            Ok(Number::from_f64(f).map_or(Value::Null, Value::Number))
        }
        0xcc => Ok(Value::Number(Number::from(take(buf, off, 1)?[0] as u64))),
        0xcd => {
            let b = take(buf, off, 2)?;
            Ok(Value::Number(Number::from(
                u16::from_be_bytes([b[0], b[1]]) as u64,
            )))
        }
        0xce => {
            let b = take(buf, off, 4)?;
            Ok(Value::Number(Number::from(
                u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as u64,
            )))
        }
        0xcf => {
            let b = take(buf, off, 8)?;
            Ok(Value::Number(Number::from(u64::from_be_bytes([
                b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
            ]))))
        }
        0xd0 => Ok(Value::Number(Number::from(
            (take(buf, off, 1)?[0] as i8) as i64,
        ))),
        0xd1 => {
            let b = take(buf, off, 2)?;
            Ok(Value::Number(Number::from(
                i16::from_be_bytes([b[0], b[1]]) as i64,
            )))
        }
        0xd2 => {
            let b = take(buf, off, 4)?;
            Ok(Value::Number(Number::from(
                i32::from_be_bytes([b[0], b[1], b[2], b[3]]) as i64,
            )))
        }
        0xd3 => {
            let b = take(buf, off, 8)?;
            Ok(Value::Number(Number::from(i64::from_be_bytes([
                b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
            ]))))
        }
        0xd9 => {
            let n = take(buf, off, 1)?[0] as usize;
            decode_utf8(buf, off, n)
        }
        0xda => {
            let b = take(buf, off, 2)?;
            let n = u16::from_be_bytes([b[0], b[1]]) as usize;
            decode_utf8(buf, off, n)
        }
        0xdb => {
            let b = take(buf, off, 4)?;
            let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
            decode_utf8(buf, off, n)
        }
        0xdc => {
            let b = take(buf, off, 2)?;
            let n = u16::from_be_bytes([b[0], b[1]]) as usize;
            decode_array(buf, off, n, depth)
        }
        0xdd => {
            let b = take(buf, off, 4)?;
            let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
            decode_array(buf, off, n, depth)
        }
        0xde => {
            let b = take(buf, off, 2)?;
            let n = u16::from_be_bytes([b[0], b[1]]) as usize;
            decode_map(buf, off, n, depth)
        }
        0xdf => {
            let b = take(buf, off, 4)?;
            let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
            decode_map(buf, off, n, depth)
        }
        other => bail!("Unsupported MsgPack tag 0x{other:02x}"),
    }
}

fn decode_utf8(buf: &[u8], off: &mut usize, n: usize) -> Result<Value> {
    let raw = take(buf, off, n)?;
    let s = std::str::from_utf8(raw)
        .map(str::to_string)
        .unwrap_or_else(|_| String::from_utf8_lossy(raw).into_owned());
    Ok(Value::String(s))
}

fn decode_array(buf: &[u8], off: &mut usize, n: usize, depth: usize) -> Result<Value> {
    let mut out = Vec::with_capacity(n.min(4096));
    for _ in 0..n {
        out.push(decode_at(buf, off, depth + 1)?);
    }
    Ok(Value::Array(out))
}

fn decode_map(buf: &[u8], off: &mut usize, n: usize, depth: usize) -> Result<Value> {
    let mut map = Map::with_capacity(n.min(4096));
    for _ in 0..n {
        let k_val = decode_at(buf, off, depth + 1)?;
        let key = match k_val {
            Value::String(s) => s,
            other => other.to_string(),
        };
        let val = decode_at(buf, off, depth + 1)?;
        map.insert(key, val);
    }
    Ok(Value::Object(map))
}

/// Writes `[4-byte big-endian u32 length][msgpack_payload]` and returns total bytes written.
pub fn write_length_prefixed_msgpack<W: Write, T: Serialize>(
    writer: &mut W,
    payload: &T,
) -> Result<usize> {
    let body = encode_msgpack(payload)?;
    if body.len() > MAX_IPC_FRAME_BYTES {
        bail!("MsgPack IPC frame exceeds 128 MB ceiling ({})", body.len());
    }
    let len_be = (body.len() as u32).to_be_bytes();
    writer.write_all(&len_be)?;
    writer.write_all(&body)?;
    writer.flush()?;
    Ok(4 + body.len())
}

/// Reads `[4-byte big-endian u32 length][msgpack_payload]`. Returns `Ok(None)` on clean EOF.
pub fn read_length_prefixed_frame<R: Read>(reader: &mut R) -> std::io::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    let mut read_hdr = 0usize;
    while read_hdr < 4 {
        match reader.read(&mut len_buf[read_hdr..])? {
            0 => {
                if read_hdr == 0 {
                    return Ok(None);
                }
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated 4-byte MsgPack frame header",
                ));
            }
            n => read_hdr += n,
        }
    }
    let payload_len = u32::from_be_bytes(len_buf) as usize;
    if payload_len > MAX_IPC_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("MsgPack IPC frame length {payload_len} exceeds 128 MB limit"),
        ));
    }
    let mut body = vec![0u8; payload_len];
    reader.read_exact(&mut body)?;
    Ok(Some(body))
}

/// Writes an 8-byte-aligned Arrow-style columnar shared-memory (`mmap`) snapshot of `bars`
/// (`QLARW01` layout: 32B header + UTF-8 symbol dictionary + `u16` sym_ids + 6 aligned `i64`/`f64` columns).
/// Python maps the file via `mmap.mmap` + `memoryview` / `struct.unpack_from`, avoiding float-to-UTF8
/// formatting and stdio pipe copying for large multi-symbol `self.history()` transfers.
pub fn write_columnar_bars_mmap_file(path: &Path, bars: &[Bar], seq: u64) -> Result<usize> {
    let n = bars.len();
    let mut sym_to_id: HashMap<&str, u16> = HashMap::new();
    let mut dict_raw: Vec<u8> = Vec::with_capacity(128);
    let mut sym_ids: Vec<u16> = Vec::with_capacity(n);

    for b in bars {
        let s = b.symbol.as_str();
        let id = if let Some(&existing) = sym_to_id.get(s) {
            existing
        } else {
            let next = sym_to_id.len() as u16;
            let sb = s.as_bytes();
            let slen = sb.len().min(u16::MAX as usize) as u16;
            dict_raw.extend_from_slice(&slen.to_le_bytes());
            dict_raw.extend_from_slice(&sb[..slen as usize]);
            sym_to_id.insert(s, next);
            next
        };
        sym_ids.push(id);
    }

    while !dict_raw.len().is_multiple_of(8) {
        dict_raw.push(0);
    }
    let sym_ids_bytes_padded = (n * 2 + 7) & !7;
    let total_bytes = 32 + dict_raw.len() + sym_ids_bytes_padded + (n * 8 * 6);
    let mut out = Vec::with_capacity(total_bytes);

    // 32-byte aligned header
    out.extend_from_slice(QLARW_MAGIC);
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&(n as u32).to_le_bytes());
    out.extend_from_slice(&(sym_to_id.len() as u32).to_le_bytes());
    out.extend_from_slice(&(dict_raw.len() as u32).to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());

    out.extend_from_slice(&dict_raw);

    for id in sym_ids {
        out.extend_from_slice(&id.to_le_bytes());
    }
    while !out.len().is_multiple_of(8) {
        out.push(0);
    }

    for b in bars {
        out.extend_from_slice(&b.ts_ns.to_le_bytes());
    }
    for b in bars {
        out.extend_from_slice(&b.open.to_le_bytes());
    }
    for b in bars {
        out.extend_from_slice(&b.high.to_le_bytes());
    }
    for b in bars {
        out.extend_from_slice(&b.low.to_le_bytes());
    }
    for b in bars {
        out.extend_from_slice(&b.close.to_le_bytes());
    }
    for b in bars {
        out.extend_from_slice(&b.volume.to_le_bytes());
    }
    debug_assert_eq!(out.len(), total_bytes);

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    file.write_all(&out)?;
    file.flush()?;
    Ok(total_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn msgpack_roundtrip_is_smaller_than_json_and_preserves_ieee754_floats() {
        let sample = json!({
            "op": "on_bar",
            "ts_ns": 1_760_000_123_456_789_000_i64,
            "is_warming_up": false,
            "bar": {
                "symbol": "BTCUSDT",
                "ts_ns": 1_760_000_123_456_789_000_i64,
                "open": 91_234.567_890_123,
                "high": 91_500.125,
                "low": 90_999.875,
                "close": 91_412.345_678_901,
                "volume": 142.857_142_857
            },
            "last_prices_delta": {
                "BTCUSDT": 91_412.345_678_901,
                "ETHUSDT": 3_412.987_654_321,
                "SOLUSDT": 198.765_432_109
            },
            "flags": [true, false, null, -17, -1000, 65535]
        });
        let json_bytes = serde_json::to_vec(&sample).unwrap();
        let mp_bytes = encode_msgpack(&sample).unwrap();
        assert!(
            mp_bytes.len() < json_bytes.len(),
            "MsgPack ({}) should be more compact than UTF-8 JSON ({})",
            mp_bytes.len(),
            json_bytes.len()
        );
        let decoded = decode_msgpack_value(&mp_bytes).unwrap();
        assert_eq!(decoded, sample);
    }
}
