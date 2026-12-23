mod config;
mod server;
mod tools;
mod wire;

use std::{env, process::ExitCode};

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [arg] if arg == "--version" => {
            println!("luggage {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        [arg] if arg == "serve" => serve(None),
        [arg, flag, path] if arg == "serve" && flag == "--config" => serve(Some(path.into())),
        _ => {
            eprintln!("Usage: luggage --version");
            ExitCode::from(2)
        }
    }
}

fn serve(path: Option<std::path::PathBuf>) -> ExitCode {
    server::init_logging();
    match config::ServerConfig::load(path).and_then(server::serve) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            wire::log_failure(uuid::Uuid::new_v4(), &error);
            ExitCode::FAILURE
        }
    }
}
