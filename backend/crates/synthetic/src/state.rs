use serde::{Deserialize, Serialize};

pub trait Snapshot: Serialize + for<'de> Deserialize<'de> + Clone {}

impl<T> Snapshot for T where T: Serialize + for<'de> Deserialize<'de> + Clone {}

pub trait StatefulComponent<S: Snapshot> {
    fn snapshot(&self) -> S;
    fn restore(&mut self, snap: S);
}
