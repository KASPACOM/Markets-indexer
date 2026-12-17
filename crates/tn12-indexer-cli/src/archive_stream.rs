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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn bytewise_parser_input_hashes_buffer_refills_and_counts_consumed_bytes() {
        let data=vec![b'a';131073];
        let remaining=Rc::new(Cell::new(data.len()+1));
        let mut input=Input {inner:BufReader::with_capacity(65536,Hashed {
            inner:std::io::Cursor::new(data.clone()),bytes:0,digest:Blake2b::<U32>::new(),updates:0,
        }),remaining:remaining.clone()};
        for _ in 0..data.len() {let mut byte=[0];input.read_exact(&mut byte).unwrap();assert_eq!(byte,[b'a']);}
        assert_eq!(remaining.get(),1);
        assert_eq!(input.inner.get_ref().updates,3);
        assert_eq!(input.inner.into_inner().digest.finalize().to_vec(),Blake2b::<U32>::digest(&data).to_vec());
    }

    struct Fixture(std::path::PathBuf);
    impl Fixture {
        fn new() -> Self { Self(std::env::temp_dir().join(format!("shadow-archive-{}.json",format!("{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos())))) }
    }
    impl Drop for Fixture { fn drop(&mut self) { let _=std::fs::remove_file(&self.0); } }
    fn header() -> String { format!(r#"{{"format":"tn10-shadow-plan/1","network":"testnet-10","target_hash":"{}","target_score":20,"steps":["#,"11".repeat(32)) }
    #[test]
    fn archive_stream_large_plan_preserves_order_and_receipt() {
        let fixture=Fixture::new();
        let mut f=std::io::BufWriter::new(File::create(&fixture.0).unwrap());
        let mut expected=Blake2b::<U32>::new();
        let mut write=|bytes:&[u8]| { f.write_all(bytes).unwrap();expected.update(bytes); };
        write(header().as_bytes());
        for ordinal in 0..300 {
            if ordinal>0 {write(b",");}
            let row=serde_json::to_vec(&serde_json::json!({"kind":"apply","evidence":{"ordinal":ordinal,"payload":"a".repeat(250_000)}})).unwrap();
            write(&row);
        }
        write(b"]}\n");
        drop(write);f.flush().unwrap();
        assert!(f.get_ref().metadata().unwrap().len()>64*1024*1024);
        let (metadata,plan,digest)=load(&fixture.0).unwrap();
        assert_eq!(metadata["target_score"],20);
        assert_eq!(digest,expected.finalize().to_vec());
        let mut ordinal=0;
        plan.visit_steps(|s| { assert_eq!(s,&serde_json::json!({"kind":"apply","evidence":{"ordinal":ordinal,"payload":"a".repeat(250_000)}}));ordinal+=1;Ok(()) }).unwrap();
        assert_eq!(ordinal,300);
        assert_eq!(plan.step_count(),300);
    }
    #[test]
    fn archive_stream_rejects_oversized_record_duplicate_header_and_current_import() {
        let fixture=Fixture::new();
        for tail in [
            format!(r#"{{"kind":"apply","evidence":{{"payload":"{}"}}}}]}}"#,"a".repeat(RECORD_BYTES)),
            r#"] ,"steps":[]}"#.to_owned(),
            r#"{"kind":"current","evidence":{}}]}"#.to_owned(),
        ] {
            std::fs::write(&fixture.0,header()+&tail).unwrap();
            assert!(load(&fixture.0).is_err());
        }
    }
    #[test]
    fn archive_stream_accepts_near_limit_evidence_and_legacy_unicode_escaping() {
        let fixture=Fixture::new();
        let evidence_limit=8*1024*1024;
        // PostgreSQL evidence text adds a space after the colon. This evidence
        // fits its 8 MiB limit, while the enclosing step exceeds 8 MiB.
        let payload="a".repeat(evidence_limit-15);
        let row=serde_json::to_string(&serde_json::json!({"kind":"apply","evidence":{"payload":payload}})).unwrap();
        assert!(row.len()>evidence_limit);
        std::fs::write(&fixture.0,header()+&row+"]}").unwrap();
        let (_,plan,_)=load(&fixture.0).unwrap();assert_eq!(plan.step_count(),1);
        drop(plan);
        // Python's historical ensure_ascii encoding uses six bytes per two-byte character.
        let escaped="\\u00e9".repeat((evidence_limit-15)/2);
        let row=format!(r#"{{"kind":"apply","evidence":{{"payload":"{escaped}"}}}}"#);
        assert!(row.len()>2*evidence_limit);
        std::fs::write(&fixture.0,header()+&row+"]}").unwrap();
        let (_,plan,_)=load(&fixture.0).unwrap();assert_eq!(plan.step_count(),1);
        plan.visit_steps(|s| {assert_eq!(s,&serde_json::json!({"kind":"apply","evidence":{"payload":"é".repeat((evidence_limit-15)/2)}}));Ok(())}).unwrap();
    }

}
