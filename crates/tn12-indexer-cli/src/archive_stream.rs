//! Read the existing archive format one bounded evidence row at a time.
use anyhow::{ensure, Context, Result};
use blake2::{digest::consts::U32, Blake2b, Digest};
use serde::de::{DeserializeSeed, Error, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::{
    cell::Cell,
    fs::File,
    io::{BufReader, Read},
    path::Path,
    rc::Rc,
};
use tn12_indexer_crawl::{
    durable_inbox::ChainAnchor,
    preparation_spool::{StepSpool, RECORD_BYTES},
    shadow_source::ShadowPlan,
};
const ARCHIVE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
// Hash bytes when the buffered reader refills, not on each parser byte.
struct Hashed<R> {
    inner: R,
    bytes: u64,
    digest: Blake2b<U32>,
    #[cfg(test)]
    updates: usize,
}
impl<R: Read> Read for Hashed<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let n=self.inner.read(out)?;
        self.bytes+=n as u64;
        if self.bytes>ARCHIVE_BYTES {return Err(std::io::Error::other("archive exceeds disk preparation quota"));}
        if n>0 {
            self.digest.update(&out[..n]);
            #[cfg(test)] {self.updates+=1;}
        }
        Ok(n)
    }
}
struct Input<R> {
    inner: R,
    remaining: Rc<Cell<usize>>,
}
impl<R: Read> Read for Input<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {return Ok(0);}
        let allowed=out.len().min(self.remaining.get());
        if allowed==0 {return Err(std::io::Error::other("archive field or step exceeds byte budget"));}
        let n=self.inner.read(&mut out[..allowed])?;
        self.remaining.set(self.remaining.get()-n);
        Ok(n)
    }
}
struct Rows<'a> {
    remaining: Rc<Cell<usize>>,
    spool: &'a mut StepSpool,
}
impl<'de> DeserializeSeed<'de> for Rows<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}
impl<'de> Visitor<'de> for Rows<'_> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("ordered archive steps")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
        loop {
            // Legacy Python archives may escape Unicode to up to three times UTF-8 size.
            self.remaining.set(RECORD_BYTES * 3);
            let Some(step) = seq.next_element::<Value>()? else {
                return Ok(());
            };
            if step["kind"] == "current" {
                return Err(A::Error::custom("current-state import requires live node verification and cannot be replayed offline"));
            }
            if !matches!(
                step["kind"].as_str(),
                Some("apply" | "remove" | "anchor" | "funding_repair")
            ) {
                return Err(A::Error::custom("invalid archive step kind"));
            }
            if !step["evidence"].is_object() {
                return Err(A::Error::custom("invalid archive step evidence"));
            }
            self.spool.push(&step).map_err(A::Error::custom)?;
        }
    }
}
struct Header<'a> {
    remaining: Rc<Cell<usize>>,
    spool: &'a mut StepSpool,
}
impl<'de> Visitor<'de> for Header<'_> {
    type Value = Value;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("archive plan")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Value, A::Error> {
        let mut metadata = Map::new();
        let mut steps = false;
        loop {
            self.remaining.set(65536);
            let Some(key) = map.next_key::<String>()? else {
                break;
            };
            if key == "steps" {
                if steps {
                    return Err(A::Error::custom("duplicate archive steps"));
                }
                steps = true;
                map.next_value_seed(Rows {
                    remaining: self.remaining.clone(),
                    spool: self.spool,
                })?;
            } else {
                if !matches!(
                    key.as_str(),
                    "format"
                        | "network"
                        | "decoder_revision"
                        | "instance_id"
                        | "source_plan"
                        | "base_hash"
                        | "target_hash"
                        | "target_score"
                ) || metadata.contains_key(&key)
                {
                    return Err(A::Error::custom("unknown or duplicate archive header"));
                }
                metadata.insert(key, map.next_value::<Value>()?);
            }
        }
        if !steps {
            return Err(A::Error::custom("missing archive steps"));
        }
        Ok(Value::Object(metadata))
    }
}
pub fn load(path: &Path) -> Result<(Value, ShadowPlan, Vec<u8>)> {
    let file = File::open(path)?;
    ensure!(
        file.metadata()?.len() <= ARCHIVE_BYTES,
        "archive exceeds disk preparation quota"
    );
    let remaining = Rc::new(Cell::new(65536));
    let mut input = Input {
        inner: BufReader::with_capacity(65536,Hashed {
            inner:file,bytes:0,digest:Blake2b::<U32>::new(),
            #[cfg(test)] updates:0,
        }),
        remaining: remaining.clone(),
    };
    let mut spool = StepSpool::new()?;
    let metadata = {
        use serde::Deserializer;
        let mut decoder = serde_json::Deserializer::from_reader(&mut input);
        let metadata = (&mut decoder).deserialize_map(Header {
            remaining: remaining.clone(),
            spool: &mut spool,
        })?;
        remaining.set(65536);
        decoder.end()?;
        metadata
    };
    let target = ChainAnchor {
        network: metadata["network"]
            .as_str()
            .context("missing archive network")?
            .to_owned(),
        block_hash: metadata["target_hash"]
            .as_str()
            .context("missing archive target")?
            .to_owned(),
        blue_score: metadata["target_score"]
            .as_u64()
            .context("missing archive score")?,
    };
    let plan = ShadowPlan {
        target,
        steps: serde_json::json!([]),
        spooled: Some(spool),
    };
    Ok((metadata, plan, input.inner.into_inner().digest.finalize().to_vec()))
}
