//! Checks that a captured reader survives rebinding without an RCA store.

use sharing::Shared;

fn main() {
    let value = Shared::new(3);
    let reader = value.reader().unwrap();
    value.update(|number| *number += 1, || {}).unwrap();
    value.rebind(&Shared::new(10)).unwrap();

    assert_eq!(reader.read(|number| *number).unwrap(), 4);
    assert_eq!(value.read(|number| *number).unwrap(), 10);
}
