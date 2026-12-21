use super::*;
#[test]
fn proof_exhaustion_cannot_reuse_a_live_identity() {
    let ids = AtomicU64::new(u64::MAX - 1);
    assert_eq!(next_proof_id(&ids), Some(u64::MAX - 1));
    assert_eq!(next_proof_id(&ids), Some(u64::MAX));
    assert_eq!(next_proof_id(&ids), None);
    assert_eq!(next_proof_id(&ids), None);
}
