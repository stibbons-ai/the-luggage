use luggage_application::Application;
use std::{env, process::ExitCode};

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    if args.next().is_some_and(|arg| arg == "--version") && args.next().is_none() {
        let app = Application::new(env!("CARGO_PKG_VERSION"));
        println!("luggage {}", app.version());
        ExitCode::SUCCESS
    } else {
        eprintln!("Usage: luggage --version");
        ExitCode::from(2)
    }
}
