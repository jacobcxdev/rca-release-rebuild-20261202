//! Checks admission when an owner has no writer sample.

use super::Queues;
use crate::Operation;
use futures_util::FutureExt as _;

#[test]
fn a_reader_without_a_writer_sample_leaves_the_only_write_slot_free() {
    let queues = Queues::new(1);
    assert_eq!(queues.initial_writer_version(), None);
    assert!(queues.probe_writer().is_none());

    let write = queues.submit(&queues.writer, Operation::Write, Box::new(|_, _| {}));
    assert!(matches!(write.now_or_never(), Some(Ok(()))));
}
