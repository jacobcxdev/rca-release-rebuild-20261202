// A task cannot return a borrow of Store state from `TaskContext::read`.
// The counterpart in `owned_read.rs` returns an owned String from the same callback.
pub async fn borrowed(context: rca_core::TaskContext<String, ()>) {
    let _ = context.read(|state| state.as_str()).await;
    //~^ ERROR: lifetime may not live long enough
}

fn main() {}
