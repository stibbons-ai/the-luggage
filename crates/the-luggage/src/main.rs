mod client;
mod config;
mod server;
mod tools;
mod wire;

use std::{env, ffi::OsString, path::PathBuf, process::ExitCode};

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [arg] if arg == "--version" => {
            println!("luggage {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        [arg] if arg == "serve" => serve(None),
        [arg, flag, path] if arg == "serve" && flag == "--config" => serve(Some(path.into())),
        [arg, id, options @ ..] if arg == "job" && id != "--json" && id != "--config" => {
            match job_options(options) {
                Some((json, path)) => client::job(id, json, path),
                None => usage(),
            }
        }
        _ => usage(),
    }
}

fn usage() -> ExitCode {
    eprintln!("Usage: luggage --version | serve [--config P] | job <id> [--json] [--config P]");
    ExitCode::from(2)
}

fn job_options(mut args: &[OsString]) -> Option<(bool, Option<PathBuf>)> {
    let (mut json, mut config) = (false, None);
    while !args.is_empty() {
        match args {
            [flag, rest @ ..] if flag == "--json" && !json => {
                json = true;
                args = rest;
            }
            [flag, path, rest @ ..] if flag == "--config" && config.is_none() => {
                config = Some(path.into());
                args = rest;
            }
            _ => return None,
        }
    }
    Some((json, config))
}

fn serve(path: Option<PathBuf>) -> ExitCode {
    let _log = server::logging::init();
    match config::ServerConfig::load(path).and_then(server::serve) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            wire::log_failure(uuid::Uuid::new_v4(), &error);
            ExitCode::FAILURE
        }
    }
}
