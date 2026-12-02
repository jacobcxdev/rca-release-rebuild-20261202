//! Keeps the latest result from a simulated asynchronous search client.
//!
//! The test holds the first reply until a second search replaces it.
//! See `examples/README.md` for run instructions, including the macOS memory guard.

use std::{pin::Pin, sync::Arc, time::Duration};

use rca::{DependencyKey, Effect, ReduceContext, Reducer, Store, TokioRuntime};

/// Owns one pending reply so the Store can drop it on cancellation.
type Reply = Pin<Box<dyn Future<Output = Vec<String>> + Send>>;

/// Lets the application and its tests supply the same asynchronous operation.
type SearchClient = Arc<dyn Fn(String) -> Reply + Send + Sync>;

/// Splits the query after a short delay, without network access.
fn live_client() -> SearchClient {
    Arc::new(|query| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            query.split_whitespace().map(str::to_owned).collect()
        })
    })
}

/// Selects the Store-owned client used when a request starts.
#[derive(DependencyKey)]
#[dependency(value = SearchClient, live = live_client())]
struct SearchClientKey;

/// Makes each newly started search retire earlier in-flight search work.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct SearchRequestId;

/// Retains the latest query and its committed owned results.
#[derive(Default)]
#[cfg_attr(test, derive(Clone, Debug, PartialEq))]
struct SearchState {
    /// The most recently admitted query, independent of task-owned input.
    query: String,
    /// The latest accepted response, copied from its borrowed action.
    results: Vec<String>,
}

/// Starts searches and delivers their asynchronous owned responses.
enum Action {
    /// Replaces in-flight work under the search cancellation key.
    Search(
        /// The input copied into state and the new task's owned capture.
        String,
    ),
    /// Commits results without changing the current query.
    Response(
        /// The result strings borrowed by the reducer and copied into state.
        Vec<String>,
    ),
}

/// Replaces keyed work and copies borrowed responses into owned state.
struct SearchFeature;

impl Reducer for SearchFeature {
    type State = SearchState;
    type Action = Action;

    fn reduce(
        &mut self,
        state: &mut Self::State,
        action: &Self::Action,
        context: &mut ReduceContext<'_>,
    ) -> Effect<Self::Action> {
        match action {
            Action::Search(query) => {
                state.query.clone_from(query);
                let client = context.dependency::<SearchClientKey>().clone();
                let query = query.clone();
                Effect::future(async move { Some(Action::Response(client(query).await)) })
                    .cancellable_in_flight(SearchRequestId)
            }
            Action::Response(results) => {
                state.results.clone_from(results);
                Effect::none()
            }
        }
    }
}

/// Exercises live task completion and observable final state.
///
/// # Errors
///
/// Returns runtime or Store failures from admission, observation, reads or shutdown.
///
/// # Panics
///
/// Panics if the observed or committed results differ from the final query.
async fn run_scenario() -> Result<(), Box<dyn std::error::Error>> {
    let store = Store::new(
        SearchState::default(),
        SearchFeature,
        TokioRuntime::current()?,
    );
    let mut result_counts = store.observe(|state| state.results.len()).await?;
    assert_eq!(result_counts.next().await, Some(0));

    let first = store.send(Action::Search("stale".to_owned())).await?;
    let second = store
        .send(Action::Search("rust architecture".to_owned()))
        .await?;
    first.finish().await;
    second.finish().await;

    assert!(first.is_finished());
    assert_eq!(result_counts.next().await, Some(2));
    assert_eq!(
        store.read(|state| state.results.clone()).await?,
        ["rust", "architecture"]
    );
    store.shutdown().await?;
    Ok(())
}

/// Runs the final-result smoke trace on Tokio's current-thread runtime.
///
/// # Errors
///
/// Returns the runtime or Store failures reported by `run_scenario`.
///
/// # Panics
///
/// Panics if the scenario's state or observation assertions fail.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    run_scenario().await
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use rca::TestStore;
    use tokio::sync::oneshot;

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn latest_search_result_is_observable() {
        run_scenario().await.expect("search scenario");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replacing_a_pending_search_rejects_its_late_reply() {
        let (requests, calls) = mpsc::channel();
        let client: SearchClient = Arc::new(move |query| {
            let (reply, response) = oneshot::channel();
            requests.send((query, reply)).unwrap();
            Box::pin(async move { response.await.expect("test supplied a reply") })
        });
        let mut store = TestStore::builder(SearchState::default(), SearchFeature)
            .with_dependency::<SearchClientKey>(client)
            .build();

        let first = store
            .send_with(Action::Search("old".into()), |state| {
                state.query = "old".into();
            })
            .await
            .unwrap();
        let (query, old_reply) = calls.try_recv().unwrap();
        assert_eq!(query, "old");
        assert!(!first.is_finished());

        let second = store
            .send_with(Action::Search("new".into()), |state| {
                state.query = "new".into();
            })
            .await
            .unwrap();
        let (query, new_reply) = calls.try_recv().unwrap();
        assert_eq!(query, "new");
        first.finish().await.expect("old search stopped");

        new_reply.send(vec!["current".into()]).unwrap();
        let _response = store
            .receive_with(
                |action| matches!(action, Action::Response(results) if results == &["current"]),
                |state| state.results = vec!["current".into()],
            )
            .await
            .unwrap();
        assert!(old_reply.send(vec!["stale".into()]).is_err());
        second.finish().await.unwrap();
        store.finish().await.unwrap();
    }
}
