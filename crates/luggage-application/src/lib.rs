pub struct Application {
    version: &'static str,
}

impl Application {
    pub fn new(version: &'static str) -> Self {
        Self { version }
    }

    pub fn version(&self) -> &'static str {
        self.version
    }
}
