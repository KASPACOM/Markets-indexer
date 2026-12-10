//! Validate the pinned wRPC wire layout without allocation before SDK decoding.
//! workflow-serializer 0.18 allocates vectors directly from declared lengths.
//! Unknown versions fail closed and leave the durable entry available for repair.
use anyhow::{ensure, Context, Result};
use borsh::BorshDeserialize;
use kaspa_rpc_core::api::ops::RpcApiOps;
use kaspa_wrpc_client::prelude::Notification;
use workflow_rpc::messages::borsh::{BorshServerMessage, ServerMessageKind};
use workflow_serializer::prelude::Serializable;

const DECODE_BUDGET: usize = 32 * 1024 * 1024;
const MAX_FRAME: usize = crate::durable_inbox::NOTIFICATION_FRAME_BYTES;
// Pull replies cover a server-selected chain page, not one notification. Keep
// their wire and allocation caps separate from the durable notification inbox.
pub(crate) const SHADOW_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const SHADOW_DECODE_BUDGET: usize = 64 * 1024 * 1024;
pub(crate) const MAX_CURRENT_UTXOS: usize = 4096;

/// Preflight request responses before workflow-serializer can allocate vectors.
/// Only read operations used by the shadow follower and current import are admitted.
pub(crate) fn validate_shadow_response(op: RpcApiOps, bytes: &[u8]) -> Result<()> {
    ensure!(
        bytes.len() <= SHADOW_RESPONSE_BYTES,
        "RPC response exceeds frame limit"
    );
    let mut budget = SHADOW_DECODE_BUDGET;
    let mut w = Wire {
        bytes,
        budget: &mut budget,
    };
    ensure!(w.u8()? == 1, "node returned RPC error"); // Borsh Result::Ok
    w.payload(|w| match op {
        RpcApiOps::GetVirtualChainFromBlock => virtual_chain(w),
        RpcApiOps::GetBlock => {
            w.version16(1)?;
            w.payload(block)
        }
        RpcApiOps::GetUtxosByAddresses => {
            w.version16(1)?;
            w.items_bounded(MAX_CURRENT_UTXOS, utxo_by_address)
        }
        RpcApiOps::GetServerInfo => {
            w.version16(1)?;
            w.skip(4)?;
            w.blob()?; // server version
            ensure!(w.u8()? <= 3, "invalid network type");
            match w.u8()? {
                0 => {}
                1 => w.skip(4)?,
                _ => anyhow::bail!("invalid network suffix"),
            }
            ensure!(w.u8()? <= 1 && w.u8()? <= 1, "invalid server flags");
            w.skip(8)
        }
        _ => anyhow::bail!("unsupported shadow RPC operation"),
    })?;
    w.finish()
}

pub fn decode_notification(frame: &[u8]) -> Result<Notification> {
    ensure!(frame.len() <= MAX_FRAME, "notification exceeds frame limit");
    let message: BorshServerMessage<RpcApiOps, u64> = frame.try_into()?;
    ensure!(
        matches!(message.header.kind, ServerMessageKind::Notification)
            && message.header.id.is_none(),
        "expected notification frame"
    );
    let mut budget = DECODE_BUDGET;
    let mut wire = Wire {
        bytes: message.payload,
        budget: &mut budget,
    };
    let mut tag = None;
    wire.payload(|wire| {
        wire.version16(1)?;
        let kind = wire.u16()?;
        tag = Some(kind);
        wire.payload(|wire| match kind {
            0 => {
                wire.version16(1)?;
                wire.payload(block)
            }
            1 => virtual_chain(wire),
            _ => anyhow::bail!("unsupported notification kind"),
        })
    })?;
    wire.finish()?;
    ensure!(
        matches!(
            (message.header.op, tag),
            (Some(RpcApiOps::BlockAddedNotification), Some(0))
                | (Some(RpcApiOps::VirtualChainChangedNotification), Some(1))
        ),
        "notification operation/body mismatch"
    );
    Ok(
        Serializable::<Notification>::try_from_slice(message.payload)
            .context("decode validated notification")?
            .0,
    )
}

struct Wire<'a, 'b> {
    bytes: &'a [u8],
    budget: &'b mut usize,
}
impl Wire<'_, '_> {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        *self.budget = self
            .budget
            .checked_sub(bytes)
            .context("notification decode budget exceeded")?;
        Ok(())
    }
    fn skip(&mut self, bytes: usize) -> Result<()> {
        self.bytes = self.bytes.get(bytes..).context("truncated notification")?;
        Ok(())
    }
    fn u8(&mut self) -> Result<u8> {
        let n = *self.bytes.first().context("truncated byte")?;
        self.skip(1)?;
        Ok(n)
    }
    fn u16(&mut self) -> Result<u16> {
        let n = u16::from_le_bytes(self.bytes.get(..2).context("truncated u16")?.try_into()?);
        self.skip(2)?;
        Ok(n)
    }
    fn length(&mut self) -> Result<usize> {
        let n = u32::from_le_bytes(
            self.bytes
                .get(..4)
                .context("truncated length")?
                .try_into()?,
        );
        self.skip(4)?;
        Ok(n as usize)
    }
    fn version16(&mut self, expected: u16) -> Result<()> {
        ensure!(self.u16()? == expected, "unsupported struct version");
        Ok(())
    }
    fn version8(&mut self, max: u8) -> Result<u8> {
        let v = self.u8()?;
        ensure!((1..=max).contains(&v), "unsupported struct version");
        Ok(v)
    }
    fn finish(&self) -> Result<()> {
        ensure!(self.bytes.is_empty(), "trailing notification bytes");
        Ok(())
    }
    fn payload(&mut self, f: impl FnOnce(&mut Wire<'_, '_>) -> Result<()>) -> Result<()> {
        let len = self.length()?;
        let bytes = self.bytes.get(..len).context("truncated payload")?;
        // SDK payload wrappers copy their entire encoded body before decoding.
        self.charge(len.checked_mul(2).context("payload budget overflow")?)?;
        let mut child = Wire {
            bytes,
            budget: self.budget,
        };
        f(&mut child)?;
        child.finish()?;
        self.skip(len)
    }
    fn blob(&mut self) -> Result<()> {
        let len = self.length()?;
        // Borsh growth and conversion into ScriptPublicKey can coexist.
        self.charge(len.checked_mul(4).context("blob budget overflow")?)?;
        self.skip(len)
    }
    fn hashes(&mut self) -> Result<()> {
        let len = self
            .length()?
            .checked_mul(32)
            .context("hash vector overflow")?;
        // Borsh Vec grows geometrically; charge twice the final storage.
        self.charge(len.checked_mul(2).context("hash budget overflow")?)?;
        self.skip(len)
    }
    fn option(&mut self, f: impl FnOnce(&mut Wire<'_, '_>) -> Result<()>) -> Result<()> {
        self.payload(|wire| match wire.u8()? {
            0 => Ok(()),
            1 => wire.payload(f),
            _ => anyhow::bail!("invalid option"),
        })
    }
    fn items(&mut self, f: fn(&mut Wire<'_, '_>) -> Result<()>) -> Result<()> {
        self.items_bounded(usize::MAX, f)
    }
    fn items_bounded(&mut self, max: usize, f: fn(&mut Wire<'_, '_>) -> Result<()>) -> Result<()> {
        self.payload(|wire| {
            let count = wire.length()?;
            ensure!(count <= max, "RPC item count exceeds limit");
            ensure!(count <= wire.bytes.len() / 4, "impossible item count");
            // Every current RPC transaction/input/output object is below 1 KiB.
            wire.charge(count.checked_mul(1024).context("item budget overflow")?)?;
            for _ in 0..count {
                wire.payload(f)?;
            }
            Ok(())
        })
    }
}
// Address and UTXO covenant options use plain Borsh (store!), not the
// length-delimited workflow Option serializer (serialize!). Keep these distinct.
fn utxo_by_address(w: &mut Wire<'_, '_>) -> Result<()> {
    w.version8(1)?;
    match w.u8()? {
        0 => {}
        1 => {
            ensure!(w.u8()? <= 3, "invalid address prefix");
            let expected = match w.u8()? {
                0 | 8 => 32,
                1 => 33,
                _ => anyhow::bail!("unsupported address version"),
            };
            let len = w.length()?;
            ensure!(len == expected, "invalid address payload length");
            w.charge(4 * len)?;
            w.skip(len)?;
        }
        _ => anyhow::bail!("invalid address option"),
    }
    w.payload(|w| {
        w.version8(1)?;
        w.skip(32 + 4)
    })?;
    w.payload(|w| {
        let version = w.version8(2)?;
        w.skip(8 + 2)?; // amount + script version
        w.blob()?;
        w.skip(8)?; // DAA score
        ensure!(w.u8()? <= 1, "invalid coinbase flag");
        if version == 2 {
            match w.u8()? {
                0 => {}
                1 => w.skip(32)?,
                _ => anyhow::bail!("invalid covenant option"),
            }
        }
        Ok(())
    })
}
fn virtual_chain(w: &mut Wire<'_, '_>) -> Result<()> {
    w.version16(1)?;
    w.hashes()?;
    w.hashes()?;
    let count = w.length()?;
    ensure!(
        count <= w.bytes.len() / 36,
        "impossible acceptance group count"
    );
    w.charge(
        count
            .checked_mul(128)
            .context("acceptance budget overflow")?,
    )?;
    for _ in 0..count {
        w.skip(32)?;
        w.hashes()?;
    }
    Ok(())
}
fn block(w: &mut Wire<'_, '_>) -> Result<()> {
    w.version16(1)?;
    w.payload(|w| {
        w.version16(1)?;
        w.skip(34)?;
        let levels = w.length()?;
        ensure!(levels <= w.bytes.len() / 4, "impossible parent count");
        w.charge(levels.checked_mul(48).context("parent budget overflow")?)?;
        for _ in 0..levels {
            w.hashes()?;
        }
        w.skip(32 * 3 + 8 + 4 + 8 + 8 + 24 + 8 + 32)
    })?;
    w.items(transaction)?;
    w.option(|w| {
        w.version8(1)?;
        w.skip(32 + 8 + 32)?;
        w.hashes()?;
        w.skip(1 + 8)?;
        w.hashes()?;
        w.hashes()?;
        w.hashes()?;
        w.skip(1)
    })
}
fn transaction(w: &mut Wire<'_, '_>) -> Result<()> {
    w.version16(1)?;
    w.skip(2)?;
    w.items(input)?;
    w.items(output)?;
    w.skip(8 + 20 + 8)?;
    w.blob()?;
    w.skip(8)?;
    w.option(|w| {
        w.version8(1)?;
        w.skip(32 + 32 + 8 + 32 + 8)
    })
}
fn input(w: &mut Wire<'_, '_>) -> Result<()> {
    let version = w.version8(2)?;
    w.payload(|w| {
        w.version8(1)?;
        w.skip(32 + 4)
    })?;
    w.blob()?;
    w.skip(8 + 1)?;
    w.option(|w| {
        w.version8(1)?;
        Ok(())
    })?;
    if version == 2 {
        w.skip(2)?;
    }
    Ok(())
}
fn output(w: &mut Wire<'_, '_>) -> Result<()> {
    let version = w.version8(2)?;
    w.skip(8 + 2)?;
    w.blob()?;
    w.option(|w| {
        w.version8(1)?;
        w.skip(1 + 1)?;
        let address_version = w.u8()?;
        let expected = match address_version {
            0 | 8 => 32,
            1 => 33,
            _ => anyhow::bail!("unsupported address version"),
        };
        let len = w.length()?;
        ensure!(len == expected, "invalid address payload length");
        w.charge(4 * len)?;
        w.skip(len)
    })?;
    if version == 2 {
        w.option(|w| {
            w.version8(1)?;
            w.skip(2 + 32)
        })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaspa_wrpc_client::prelude::VirtualChainChangedNotification;
    use workflow_rpc::messages::borsh::BorshServerMessageHeader;
    fn frame(op: RpcApiOps, payload: Vec<u8>) -> Vec<u8> {
        let header = BorshServerMessageHeader {
            id: None::<u64>,
            kind: ServerMessageKind::Notification,
            op: Some(op),
        };
        let mut bytes = borsh::to_vec(&header).unwrap();
        bytes.extend(payload);
        bytes
    }
    #[test]
    fn validates_notification_kind_and_every_payload_boundary() {
        let n = Notification::VirtualChainChanged(VirtualChainChangedNotification {
            removed_chain_block_hashes: vec![Default::default()].into(),
            added_chain_block_hashes: vec![Default::default()].into(),
            accepted_transaction_ids: vec![].into(),
        });
        let payload = borsh::to_vec(&Serializable(n)).unwrap();
        let bytes = frame(RpcApiOps::VirtualChainChangedNotification, payload.clone());
        assert!(matches!(
            decode_notification(&bytes).unwrap(),
            Notification::VirtualChainChanged(_)
        ));
        for end in 0..bytes.len() {
            assert!(decode_notification(&bytes[..end]).is_err());
        }
        assert!(decode_notification(&frame(RpcApiOps::BlockAddedNotification, payload)).is_err());
        let mut extra = bytes;
        extra.push(0);
        assert!(decode_notification(&extra).is_err());
    }
    #[test]
    fn rejects_declared_allocations_before_decoding() {
        let mut budget = DECODE_BUDGET;
        let mut w = Wire {
            bytes: &[4, 0, 0, 0, 255, 255, 255, 255],
            budget: &mut budget,
        };
        assert!(w.items(transaction).is_err());
        let mut budget = 128;
        let mut w = Wire {
            bytes: &[255, 255, 255, 255],
            budget: &mut budget,
        };
        assert!(w.hashes().is_err());
    }
    #[test]
    fn current_utxo_count_is_rejected_before_sdk_allocation() {
        // Result::Ok, Serializable response, version, Serializable Vec, count.
        let mut bytes = vec![1, 10, 0, 0, 0, 1, 0, 4, 0, 0, 0];
        bytes.extend(((MAX_CURRENT_UTXOS + 1) as u32).to_le_bytes());
        assert!(
            validate_shadow_response(RpcApiOps::GetUtxosByAddresses, &bytes)
                .unwrap_err()
                .to_string()
                .contains("item count exceeds limit")
        );
        bytes[11..15].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(validate_shadow_response(RpcApiOps::GetUtxosByAddresses, &bytes).is_err());
    }
    #[test]
    fn current_utxo_plain_borsh_options_and_address_lengths_are_checked() {
        use kaspa_wrpc_client::prelude::{
            GetUtxosByAddressesResponse, RpcTransactionOutpoint, RpcUtxoEntry,
            RpcUtxosByAddressesEntry,
        };
        for present in [false, true] {
            let entry = RpcUtxosByAddressesEntry {
                address: present.then(|| {
                    kaspa_addresses::Address::new(
                        kaspa_addresses::Prefix::Testnet,
                        kaspa_addresses::Version::ScriptHash,
                        &[1; 32],
                    )
                }),
                outpoint: RpcTransactionOutpoint {
                    transaction_id: Default::default(),
                    index: 0,
                },
                utxo_entry: RpcUtxoEntry::new(
                    1,
                    kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0, vec![1]),
                    1,
                    false,
                    present.then(Default::default),
                ),
            };
            let encoded = borsh::to_vec(&Serializable(entry.clone())).unwrap();
            let response = borsh::to_vec(&Ok::<_, workflow_rpc::error::ServerError>(Serializable(
                GetUtxosByAddressesResponse::new(vec![entry]),
            )))
            .unwrap();
            validate_shadow_response(RpcApiOps::GetUtxosByAddresses, &response).unwrap();
            if present {
                let mut malformed = encoded[4..].to_vec();
                // Struct version, plain Option tag, address prefix/version, length.
                malformed[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
                let mut budget = DECODE_BUDGET;
                let mut wire = Wire {
                    bytes: &malformed,
                    budget: &mut budget,
                };
                assert!(utxo_by_address(&mut wire)
                    .unwrap_err()
                    .to_string()
                    .contains("address payload length"));
            }
        }
    }
    #[test]
    fn conservative_object_budget_covers_pinned_sdk_types() {
        use kaspa_wrpc_client::prelude::{
            RpcAcceptedTransactionIds, RpcTransaction, RpcTransactionInput, RpcTransactionOutput,
            RpcUtxosByAddressesEntry,
        };
        assert!(std::mem::size_of::<RpcTransaction>() <= 1024);
        assert!(std::mem::size_of::<RpcTransactionInput>() <= 1024);
        assert!(std::mem::size_of::<RpcTransactionOutput>() <= 1024);
        assert!(std::mem::size_of::<RpcUtxosByAddressesEntry>() <= 1024);
        assert!(2 * std::mem::size_of::<RpcAcceptedTransactionIds>() <= 128);
    }
}

#[cfg(test)]
mod shadow_response_budget_tests {
    use super::*;

    fn chain_reply(hash_count: usize) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.extend(1u16.to_le_bytes());
        payload.extend(0u32.to_le_bytes()); // removals
        payload.extend(1u32.to_le_bytes()); // additions
        payload.extend([1u8; 32]);
        payload.extend(1u32.to_le_bytes()); // acceptance groups
        payload.extend([1u8; 32]);
        payload.extend((hash_count as u32).to_le_bytes());
        payload.resize(payload.len() + hash_count * 32, 2);
        let mut bytes = vec![1]; // Result::Ok
        bytes.extend((payload.len() as u32).to_le_bytes());
        bytes.extend(payload);
        bytes
    }

    #[test]
    fn accepts_bounded_chain_reply_larger_than_one_notification() {
        let bytes = chain_reply(300_000);
        assert!(bytes.len() > MAX_FRAME);
        validate_shadow_response(RpcApiOps::GetVirtualChainFromBlock, &bytes).unwrap();
        let response = std::result::Result::<
            Serializable<kaspa_wrpc_client::prelude::GetVirtualChainFromBlockResponse>,
            workflow_rpc::error::ServerError,
        >::try_from_slice(&bytes)
        .unwrap()
        .unwrap();
        assert_eq!(
            response.0.accepted_transaction_ids[0]
                .accepted_transaction_ids
                .len(),
            300_000
        );
        assert!(decode_notification(&bytes).is_err());
    }

    #[test]
    fn rejects_reply_over_wire_budget_before_decoding() {
        let bytes = vec![0; SHADOW_RESPONSE_BYTES + 1];
        let error =
            validate_shadow_response(RpcApiOps::GetVirtualChainFromBlock, &bytes).unwrap_err();
        assert!(error.to_string().contains("frame limit"));
    }

    #[test]
    fn rejects_forged_hash_count_without_allocating_it() {
        let mut bytes = chain_reply(0);
        let end = bytes.len();
        bytes[end - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(validate_shadow_response(RpcApiOps::GetVirtualChainFromBlock, &bytes).is_err());
    }
}
