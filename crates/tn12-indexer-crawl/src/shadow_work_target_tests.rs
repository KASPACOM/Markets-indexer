use super::*;

fn configured(inputs: Option<&str>, bytes: Option<&str>) -> Result<WindowWorkTarget, String> {
    WindowWorkTarget::from_lookup(|name| Ok(match name {
        "SHADOW_WINDOW_INPUT_TARGET" => inputs.map(str::to_owned),
        "SHADOW_WINDOW_BODY_BYTES_TARGET" => bytes.map(str::to_owned),
        _ => panic!("unexpected setting"),
    }))
}

#[test]
fn defaults_preserve_existing_schedule() {
    let target = configured(None, None).unwrap();
    assert_eq!(target, WindowWorkTarget::default());
    assert!(target.allows(16, 1024, 524288));
    assert!(!target.allows(2, 1025, 1));
    assert!(!target.allows(2, 1, 524289));
}

#[test]
fn dense_window_can_be_admitted_without_changing_single_block_progress() {
    let target = configured(Some("16384"), Some("8388608")).unwrap();
    // Same 16 blocks, each with 640 inputs and 200 KiB of evidence.
    assert!(!WindowWorkTarget::default().allows(16, 10240, 3276800));
    assert!(target.allows(16, 10240, 3276800));
    assert!(!target.allows(16, 16385, 1));
    assert!(!target.allows(16, 1, 8388609));
    for policy in [WindowWorkTarget::default(), target] {
        assert!(policy.allows(1, usize::MAX, usize::MAX));
    }
}

#[test]
fn invalid_configuration_is_rejected_without_using_defaults() {
    for value in ["", "0", "-1", "abc", "1.5", " 16", "184467440737095516160"] {
        assert!(configured(Some(value), None).is_err());
        assert!(configured(None, Some(value)).is_err());
    }
    assert!(configured(Some("65537"), None).is_err());
    assert!(configured(None, Some("33554433")).is_err());
    assert!(configured(Some("65536"), Some("33554432")).is_ok());
    assert!(WindowWorkTarget::from_lookup(|_| Err("non-Unicode".into())).is_err());
}

#[test]
fn each_override_leaves_the_other_default_intact() {
    assert_eq!(configured(Some("4096"), None).unwrap().body_bytes, 524288);
    assert_eq!(configured(None, Some("4194304")).unwrap().inputs, 1024);
}
