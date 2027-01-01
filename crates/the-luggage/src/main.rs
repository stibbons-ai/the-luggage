mod client;
mod config;
mod ingest;
mod search_wire;
mod server;
mod server_path;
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
        [arg, input, options @ ..] if !input.as_encoded_bytes().starts_with(b"--") => {
            match arg.to_str() {
                Some("search") => search(input, options),
                Some("ingest") => ingest::command(input, options).unwrap_or_else(usage),
                Some("job") => match client_options(options, None) {
                    Some((json, path, retry)) => client::job(input, json, path, retry),
                    None => usage(),
                },
                _ => usage(),
            }
        }
        _ => usage(),
    }
}

fn search(query: &OsString, options: &[OsString]) -> ExitCode {
    let mut args = serde_json::Map::new();
    if let Some(query) = query.to_str() {
        args.insert("query".into(), query.into());
    }
    match client_options(options, Some(&mut args)) {
        Some((json, path, _)) => client::search(args, json, path),
        None => usage(),
    }
}

fn usage() -> ExitCode {
    eprintln!(
        "Usage: luggage --version | serve [--config P] | ingest <path> [--dry-run | --no-wait] [--json] [--config P] | job <id> [--retry-failed] [--json] [--config P] | search [--] <query> [--mode hybrid|lexical|semantic] [--limit N] [--max-tokens N] [--source KEY] [--source-type markdown|session] [--recorded-from MS] [--recorded-until MS] [--json] [--config P]"
    );
    ExitCode::from(2)
}

fn client_options(
    mut args: &[OsString],
    mut search: Option<&mut serde_json::Map<String, serde_json::Value>>,
) -> Option<(bool, Option<PathBuf>, bool)> {
    let (mut json, mut config, mut retry) = (false, None, false);
    while !args.is_empty() {
        match args {
            [flag, rest @ ..] if flag == "--json" && !json => {
                json = true;
                args = rest;
            }
            [flag, rest @ ..] if flag == "--retry-failed" && search.is_none() && !retry => {
                retry = true;
                args = rest;
            }
            [flag, path, rest @ ..] if flag == "--config" && config.is_none() => {
                config = Some(path.into());
                args = rest;
            }
            [flag, value, rest @ ..] => {
                let search = search.as_deref_mut()?;
                let value = value.to_str()?;
                let (key, value) = match flag.to_str()? {
                    "--mode" => ("mode", value.into()),
                    "--source" => ("source", value.into()),
                    "--source-type" => ("source_type", value.into()),
                    "--limit" => ("limit", value.parse::<i64>().ok()?.into()),
                    "--max-tokens" => ("max_tokens", value.parse::<i64>().ok()?.into()),
                    "--recorded-from" => {
                        ("recorded_from_unix_ms", value.parse::<i64>().ok()?.into())
                    }
                    "--recorded-until" => {
                        ("recorded_until_unix_ms", value.parse::<i64>().ok()?.into())
                    }
                    _ => return None,
                };
                if search.insert(key.into(), value).is_some() {
                    return None;
                }
                args = rest;
            }
            _ => return None,
        }
    }
    Some((json, config, retry))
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
