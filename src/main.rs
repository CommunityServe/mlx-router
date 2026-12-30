use std::process::ExitCode;

use mlx_router::agent::{run_agent, AgentArgs};
use mlx_router::config::{
    load_config, resolve_api_key, resolve_backend_api_key, resolve_cache_transfer_key,
    resolve_client_keys_store, CliArgs,
};
use mlx_router::server::run_server;

fn main() -> ExitCode {
    let raw_args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if raw_args.get(1).is_some_and(|a| a == "agent") {
        let agent_args = match AgentArgs::try_parse_from(raw_args.into_iter().skip(2)) {
            Ok(a) => a,
            Err(msg) if msg == "__HELP__" => {
                println!(
                    "mlx-router agent {}\nNative node telemetry agent (GPU, CPU, memory, watts, temperature, hardware specs, Latch)\n\n{}",
                    mlx_router::VERSION,
                    AgentArgs::USAGE
                );
                return ExitCode::SUCCESS;
            }
            Err(msg) => {
                eprintln!("error: {msg}\n{}", AgentArgs::USAGE);
                return ExitCode::from(2);
            }
        };
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                eprintln!("runtime error: {err}");
                return ExitCode::from(1);
            }
        };
        if let Err(err) = rt.block_on(run_agent(agent_args)) {
            eprintln!("agent error: {err}");
            return ExitCode::from(1);
        }
        return ExitCode::SUCCESS;
    }

    let args = CliArgs::parse();

    if args.version {
        println!("mlx-router {}", mlx_router::VERSION);
        return ExitCode::SUCCESS;
    }

    let Some(ref config_path) = args.config else {
        eprintln!("error: -c/--config is required");
        return ExitCode::from(2);
    };

    let cfg = match load_config(config_path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("config error: {err}");
            return ExitCode::from(2);
        }
    };

    if let Err(err) = resolve_api_key(&cfg) {
        eprintln!("config error: {err}");
        return ExitCode::from(2);
    }

    if let Err(err) = resolve_cache_transfer_key(&cfg) {
        eprintln!("config error: {err}");
        return ExitCode::from(2);
    }

    if let Err(err) = resolve_backend_api_key(&cfg) {
        eprintln!("config error: {err}");
        return ExitCode::from(2);
    }

    if let Err(err) = resolve_client_keys_store(&cfg) {
        eprintln!("config error: {err}");
        return ExitCode::from(2);
    }

    if args.check {
        println!("OK: {}", config_path.display());
        return ExitCode::SUCCESS;
    }

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("runtime error: {err}");
            return ExitCode::from(1);
        }
    };

    if let Err(err) = rt.block_on(run_server(cfg)) {
        eprintln!("server error: {err}");
        return ExitCode::from(1);
    }

    ExitCode::SUCCESS
}
