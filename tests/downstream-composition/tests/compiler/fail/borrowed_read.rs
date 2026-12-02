// TaskContext::read cannot return a &str borrowed from the Store's state.
// The companion fixture, owned_read.rs, returns an owned String instead.
pub async fn borrowed(context: architecture::TaskContext<String, ()>) {
    let _ = context.read(|state| state.as_str()).await;
    //~^ ERROR: lifetime may not live long enough
}

fn main() {}
