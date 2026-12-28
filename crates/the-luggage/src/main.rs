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
        [arg, separator, query, options @ ..] if arg == "search" && separator == "--" => {
            search(query, options)
        }
        [arg, input, options @ ..] if input != "--json" && input != "--config" => {
            match arg.to_str() {
                Some("search") if input != "--" => search(input, options),
                Some("job") => match client_options(options) {
                    Some((json, path)) => client::job(input, json, path),
                    None => usage(),
                },
                _ => usage(),
            }
        }
        _ => usage(),
    }
}

fn search(query: &OsString, options: &[OsString]) -> ExitCode {
    match client_options(options) {
        Some((json, path)) => client::search(query, json, path),
        None => usage(),
    }
}

fn usage() -> ExitCode {
    eprintln!(
        "Usage: luggage --version | serve [--config P] | job <id> [--json] [--config P] | search [--] <query> [--json] [--config P]"
    );
    ExitCode::from(2)
}

fn client_options(mut args: &[OsString]) -> Option<(bool, Option<PathBuf>)> {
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
    let abandoned = tokio_util::sync::CancellationToken::new();
    let _log = server::logging::init(abandoned.clone());
    match config::ServerConfig::load(path).and_then(|config| server::serve(config, abandoned)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            wire::log_failure(uuid::Uuid::new_v4(), &error);
            ExitCode::FAILURE
        }
    }
}
