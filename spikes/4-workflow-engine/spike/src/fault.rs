use std::{sync::Arc, time::Duration};

#[derive(Clone)]
pub struct Fault(pub Arc<str>);

impl Fault {
    fn hit(&self, event: &str) -> bool {
        println!("at {event}");
        self.0.as_ref() == event
    }

    pub fn sync(&self, event: &str) {
        if self.hit(event) {
            std::thread::sleep(Duration::from_secs(30));
            panic!("fault not interrupted: {event}");
        }
    }

    pub async fn asynchronous(&self, event: &str) {
        if self.hit(event) {
            tokio::time::sleep(Duration::from_secs(30)).await;
            panic!("fault not interrupted: {event}");
        }
    }
}
