#![allow(deprecated)]

pub(crate) mod abstraction;
mod commands;
mod config;
mod export;
mod extension;
mod fix;
mod import;
mod isready;
mod json;
mod launcher;
#[cfg(feature = "mcp")]
pub(crate) mod mcp;
#[cfg(feature = "cli")]
mod sql;
mod start;
mod upgrade;
mod validate;
pub(crate) mod validator;
mod version;

use std::ffi::OsString;
use std::process::ExitCode;

use clap::{CommandFactory, FromArgMatches, Parser, Subcommand, ValueEnum};
pub use commands::CommandExtension;
pub use config::{Config, ConfigCheck};
use export::ExportCommandArguments;
use extension::ExtensionCommandArguments;
use fix::FixCommandArguments;
use import::ImportCommandArguments;
use isready::IsReadyCommandArguments;
#[cfg(feature = "mcp")]
use mcp::McpCommandArguments;
#[cfg(feature = "cli")]
use sql::SqlCommandArguments;
use start::StartCommandArguments;
use surrealdb_core::kvs::TransactionBuilderFactory;
use upgrade::UpgradeCommandArguments;
use validate::ValidateCommandArguments;
use validator::parser::tracing::{CustomFilter, CustomFilterParser};
use version::VersionCommandArguments;

#[cfg(debug_assertions)]
use crate::cnf::DEBUG_BUILD_WARNING;
use crate::env::RELEASE;
use crate::ntw::RouterFactory;

/// The one line at the top of `--help`. The banner and the project links belong
/// to the Surreal CLI, which runs this executable as its `db` component.
const ABOUT: &str = "Start, query, import and export SurrealDB from the command line";

#[derive(Parser, Debug)]
#[command(name = "SurrealDB command-line interface and server", bin_name = "surreal")]
#[command(version = RELEASE.as_str(), about = ABOUT)]
#[command(arg_required_else_help = true)]
struct Cli {
	//
	// Commands
	#[command(subcommand)]
	command: Commands,
	#[command(flatten)]
	logging: LogArgs,
	//
	// Accepted so that invocations passing it parse. This executable never
	// checks online for a newer version; the Surreal CLI handles upgrades.
	#[arg(env = "SURREAL_ONLINE_VERSION_CHECK", long, hide = true)]
	#[arg(default_value_t = true)]
	#[allow(dead_code, reason = "accepted for compatibility; the value is never used")]
	online_version_check: bool,
}

/// The global Logging options, which clap copies into every subcommand, extras
/// included.
#[derive(clap::Args, Debug)]
struct LogArgs {
	//
	// Logging
	#[arg(help = "The logging level for the command-line tool", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG", short = 'l', long = "log")]
	#[arg(global = true)]
	#[arg(default_value = "info")]
	#[arg(value_parser = CustomFilterParser::new())]
	log: CustomFilter,
	#[arg(help = "The format for terminal log output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FORMAT", long = "log-format")]
	#[arg(global = true)]
	#[arg(default_value = "text")]
	#[arg(value_enum)]
	log_format: LogFormat,
	#[arg(help = "Send logs to the specified host:port", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_SOCKET", long = "log-socket")]
	#[arg(global = true)]
	log_socket: Option<String>,
	//
	// Log level overrides
	#[arg(help = "Override the logging level for file output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FILE_LEVEL", long = "log-file-level")]
	#[arg(global = true)]
	#[arg(value_parser = CustomFilterParser::new())]
	log_file_level: Option<CustomFilter>,
	#[arg(help = "Override the logging level for OpenTelemetry output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_OTEL_LEVEL", long = "log-otel-level")]
	#[arg(global = true)]
	#[arg(value_parser = CustomFilterParser::new())]
	log_otel_level: Option<CustomFilter>,
	#[arg(help = "Override the logging level for unix socket output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_SOCKET_LEVEL", long = "log-socket-level")]
	#[arg(global = true)]
	#[arg(value_parser = CustomFilterParser::new())]
	log_socket_level: Option<CustomFilter>,
	//
	// Log socket options
	#[arg(help = "The format for socket output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_SOCKET_FORMAT", long = "log-socket-format")]
	#[arg(global = true)]
	#[arg(default_value = "text")]
	#[arg(value_enum)]
	log_socket_format: LogFormat,
	//
	// Log file options
	#[arg(help = "Whether to enable log file output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FILE_ENABLED", long = "log-file-enabled")]
	#[arg(global = true)]
	#[arg(default_value_t = false)]
	log_file_enabled: bool,
	#[arg(help = "The directory where log files will be stored", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FILE_PATH", long = "log-file-path")]
	#[arg(global = true)]
	#[arg(default_value = "logs")]
	log_file_path: String,
	#[arg(help = "The name of the log file", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FILE_NAME", long = "log-file-name")]
	#[arg(global = true)]
	#[arg(default_value = "surrealdb.log")]
	log_file_name: String,
	#[arg(help = "The format for log file output", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FILE_FORMAT", long = "log-file-format")]
	#[arg(global = true)]
	#[arg(default_value = "text")]
	#[arg(value_enum)]
	log_file_format: LogFormat,
	#[arg(help = "The log file rotation interval", help_heading = "Logging")]
	#[arg(env = "SURREAL_LOG_FILE_ROTATION", long = "log-file-rotation")]
	#[arg(global = true)]
	#[arg(default_value = "daily")]
	#[arg(value_enum)]
	log_file_rotation: LogFileRotation,
}

#[expect(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
enum Commands {
	#[command(about = "Start the database server")]
	Start(StartCommandArguments),
	/* Not implemented yet
	#[command(about = "Backup data to or from an existing database")]
	Backup(BackupCommandArguments),
	*/
	#[command(about = "Import a SurrealQL script into an existing database")]
	Import(ImportCommandArguments),
	#[command(about = "Export an existing database as a SurrealQL script")]
	Export(ExportCommandArguments),
	#[command(about = "Output the command-line tool and remote server version information")]
	Version(VersionCommandArguments),
	#[command(about = "Explain how to upgrade with the Surreal CLI", hide = true)]
	Upgrade(UpgradeCommandArguments),
	#[cfg(feature = "cli")]
	#[command(about = "Start an SQL REPL in your terminal with pipe support")]
	Sql(SqlCommandArguments),
	#[cfg(feature = "mcp")]
	#[command(about = "Start the MCP server over stdio for AI assistant integration")]
	Mcp(McpCommandArguments),
	// The extension tooling is the Surreal CLI's `ext` component. Each spelling
	// it has gone by is its own hidden stub, so the explanation names what was
	// typed. No help flag on any: `--help` reaches the explanation, not a help
	// page for a command that no longer does anything.
	#[command(
		about = "Explain how to build, sign and install Surrealism extensions, which the Surreal CLI now does",
		disable_help_flag = true,
		hide = true
	)]
	Extension(ExtensionCommandArguments),
	#[command(disable_help_flag = true, hide = true)]
	Ext(ExtensionCommandArguments),
	#[command(disable_help_flag = true, hide = true)]
	Module(ExtensionCommandArguments),
	#[command(name = "mod", disable_help_flag = true, hide = true)]
	Mod(ExtensionCommandArguments),
	#[command(
		about = "Check if the SurrealDB server is ready to accept connections",
		visible_alias = "isready"
	)]
	IsReady(IsReadyCommandArguments),
	#[command(about = "Validate SurrealQL query files")]
	Validate(ValidateCommandArguments),
	#[command(about = "Fix database storage issues")]
	Fix(FixCommandArguments),
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum LogFormat {
	Text,
	Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum LogFileRotation {
	Daily,
	Hourly,
	Never,
}

impl LogFileRotation {
	pub fn as_str(self) -> &'static str {
		match self {
			LogFileRotation::Daily => "daily",
			LogFileRotation::Hourly => "hourly",
			LogFileRotation::Never => "never",
		}
	}
}

/// CLI entrypoint.
///
/// Processes command-line arguments and dispatches to the appropriate subcommand handler.
///
/// # Parameters
/// - `composer`: A composer implementing the required traits for dependency injection
///
/// # Generic parameters
/// - `C`: A composer type that implements:
///   - `TransactionBuilderFactory` (builds datastore transactions, allowing embedders to pick a
///     storage backend)
///   - `RouterFactory` (constructs the HTTP router, allowing embedders to customize server routes)
///   - `ConfigCheck` (validates configuration before initialization)
///   - `CommandExtension` (adds subcommands to the command line)
pub async fn init<
	C: TransactionBuilderFactory
		+ RouterFactory
		+ ConfigCheck
		+ CommandExtension
		+ crate::observe::ObservabilityProvider,
>(
	composer: C,
) -> ExitCode {
	// Enables ANSI code support on Windows
	#[cfg(windows)]
	nu_ansi_term::enable_ansi_support().ok();
	init_with_args(composer, std::env::args_os().collect()).await
}

/// [`init`] with the command line `argv`, whose first element names the
/// executable.
async fn init_with_args<
	C: TransactionBuilderFactory
		+ RouterFactory
		+ ConfigCheck
		+ CommandExtension
		+ crate::observe::ObservabilityProvider,
>(
	composer: C,
	argv: Vec<OsString>,
) -> ExitCode {
	let bin_name = launcher::bin_name();
	let root = match root(bin_name.clone(), composer.extra_commands()) {
		Ok(root) => root,
		Err(message) => {
			eprintln!("error: {message}");
			return ExitCode::FAILURE;
		}
	};
	// Read before the parse takes the arguments
	#[cfg(debug_assertions)]
	let asks_for_json = json::asks_for_json(&argv);
	// Parse the CLI arguments
	let (run, json) = match parse_args(&bin_name, root, argv) {
		Parsed::Builtin(args, json) => {
			// Print debug mode warning, except where stdout is a JSON document
			#[cfg(debug_assertions)]
			if !asks_for_json {
				println!("{DEBUG_BUILD_WARNING}");
			}
			(Run::Builtin(args), json)
		}
		Parsed::Extra(matches) => match extra_logging(&matches) {
			Ok(logging) => (Run::Extra(matches, logging), None),
			Err(e) => e.exit(),
		},
	};
	// `upgrade` prints its explanation and nothing else, so it runs before
	// logging is set up
	let run = match run {
		Run::Builtin(Cli {
			command: Commands::Upgrade(args),
			..
		}) => return upgrade::init(args),
		Run::Builtin(Cli {
			command: Commands::Extension(args),
			..
		}) => return extension::init(args, "extension"),
		Run::Builtin(Cli {
			command: Commands::Ext(args),
			..
		}) => return extension::init(args, "ext"),
		Run::Builtin(Cli {
			command: Commands::Module(args),
			..
		}) => return extension::init(args, "module"),
		Run::Builtin(Cli {
			command: Commands::Mod(args),
			..
		}) => return extension::init(args, "mod"),
		run @ (Run::Builtin(_) | Run::Extra(..)) => run,
	};
	// Check if we are running the server
	let server = matches!(
		run,
		Run::Builtin(Cli {
			command: Commands::Start(_),
			..
		})
	);
	// Under `--json`, stdout is the command's one document, an export to
	// stdout, or a model exported to it, is the data itself, `mcp` speaks
	// JSON-RPC over stdout, and an extra command's stdout is its own, so every
	// log line goes to stderr and, for `--json`, a failure is reported as the
	// JSON envelope
	let (logging, stdout_is_data) = match &run {
		Run::Builtin(args) => (
			&args.logging,
			json.is_some()
				|| matches!(&args.command, Commands::Export(export) if export.writes_to_stdout())
				|| is_mcp(&args.command),
		),
		Run::Extra(_, logging) => (logging, true),
	};
	// Initialise telemetry: install the tracing subscriber and receive
	// the log guards plus the `ObservabilityRuntime` that carries every
	// provider observers register against.
	let crate::telemetry::TelemetryHandles {
		guards,
		runtime,
	} = telemetry(logging, !stdout_is_data).init().expect("Unable to configure logs");
	// Install the process-wide rustls crypto provider before any command can
	// open a TLS connection. Both the server and the remote client commands
	// (sql, import, export, isready, ...) rely on this; without it rustls 0.23
	// aborts the process on the first handshake.
	if let Err(e) = crate::tls::install_default_crypto_provider() {
		let code = match &json {
			Some(command) => json::report_failure(&e, command),
			None => {
				error!("{:?}", e);
				ExitCode::FAILURE
			}
		};
		runtime.shutdown();
		return code;
	}
	// After version warning we can run the respective command
	let output = match run {
		Run::Extra(matches, _) => composer.run_extra_command(&matches).await,
		Run::Builtin(args) => match args.command {
			Commands::Start(args) => start::init::<C>(composer, args, runtime.clone()).await,
			Commands::Import(args) => import::init(args).await,
			Commands::Export(args) => export::init(args).await,
			Commands::Version(args) => version::init(args).await,
			#[cfg(feature = "cli")]
			Commands::Sql(args) => sql::init(args).await,
			#[cfg(feature = "mcp")]
			Commands::Mcp(args) => mcp::init::<C>(composer, args, runtime.clone()).await,
			Commands::IsReady(args) => isready::init(args).await,
			Commands::Validate(args) => validate::init(args).await,
			Commands::Fix(args) => fix::init::<C>(composer, args).await,
			Commands::Upgrade(_)
			| Commands::Extension(_)
			| Commands::Ext(_)
			| Commands::Module(_)
			| Commands::Mod(_) => {
				unreachable!("handled before logging is set up")
			}
		}
		.map(|()| ExitCode::SUCCESS),
	};
	// Flush every provider's batch processor so audit / slow-query
	// records and metric exports are written before the runtime is
	// dropped.
	runtime.shutdown();
	// Error and exit the program
	let res = match output {
		Ok(code) => code,
		// Output any error, and return failure
		Err(e) => match &json {
			Some(command) => json::report_failure(&e, command),
			None => {
				error!("{:?}", e);
				ExitCode::FAILURE
			}
		},
	};
	// Drop the log guards
	for guard in guards {
		drop(guard);
	}
	// Final message
	if server {
		println!("Goodbye!");
	}
	res
}

/// The telemetry builder for the Logging options `logging`, with INFO, DEBUG
/// and TRACE terminal logs on stdout when `stdout_logs` is set, and on stderr
/// otherwise.
fn telemetry(logging: &LogArgs, stdout_logs: bool) -> crate::telemetry::Builder {
	crate::telemetry::builder()
		.with_log_level("info")
		.with_log_format(logging.log_format)
		.with_stdout_logs(stdout_logs)
		.with_filter(logging.log.clone())
		.with_file_filter(logging.log_file_level.clone())
		.with_otel_filter(logging.log_otel_level.clone())
		.with_socket_filter(logging.log_socket_level.clone())
		.with_socket(logging.log_socket.clone())
		.with_socket_format(logging.log_socket_format)
		.with_file_enabled(logging.log_file_enabled)
		.with_file_path(Some(logging.log_file_path.clone()))
		.with_file_name(Some(logging.log_file_name.clone()))
		.with_file_format(logging.log_file_format)
		.with_file_rotation(Some(logging.log_file_rotation.as_str().to_string()))
}

/// The Logging options of the extra command selected in `matches`, the root's
/// parsed arguments, into whose own matches clap copies the global values.
fn extra_logging(matches: &clap::ArgMatches) -> Result<LogArgs, clap::Error> {
	LogArgs::from_arg_matches(matches.subcommand().map_or(matches, |(_, sub)| sub))
}

/// What the command line selected.
#[expect(clippy::large_enum_variant)]
enum Parsed {
	/// A built-in command, with, when it was given `--json`, its usage path,
	/// such as `surreal db validate`.
	Builtin(Cli, Option<String>),
	/// An extra command: the root's parsed arguments, whose subcommand it is.
	Extra(clap::ArgMatches),
}

/// The command to run, once parsed.
#[expect(clippy::large_enum_variant)]
enum Run {
	Builtin(Cli),
	/// An extra command, with the root's parsed arguments and its Logging
	/// options.
	Extra(clap::ArgMatches, LogArgs),
}

/// Parses the command line with `command`, the root command including any
/// extras, naming the executable `bin_name` in usage and help. A built-in
/// command given `--json` carries its usage path. A subcommand the built-in
/// `Commands` does not know is an extra.
///
/// A bare invocation shows the help, whatever the environment holds. Clap's own
/// `arg_required_else_help` only does that when no argument has a value at all,
/// and an environment variable bound to one — `SURREAL_ONLINE_VERSION_CHECK`,
/// which some Surreal CLI versions set, or a user's `SURREAL_LOG` — gives it
/// one, which would make a bare `surreal db` a "requires a subcommand" error.
///
/// It runs as `--help` does, through clap, so it prints exactly what
/// `surreal help` prints, styled the same way, on stdout, and exits 0, as the
/// Surreal CLI itself does when run with nothing.
///
/// A usage error in a command that takes `--json`, with `--json` among the
/// arguments, is that command's JSON error envelope on stderr, exiting 2.
///
/// `--version` (`-v`, `-V`) prints the version and exits 0, wherever it appears
/// among the root's arguments and whether or not a command follows; with
/// `--json` (`-j`), before or after it, it prints the version document.
fn parse_args(bin_name: &str, mut command: clap::Command, argv: Vec<OsString>) -> Parsed {
	if is_bare(argv.iter().cloned()) {
		let argv0 = argv.first().cloned().unwrap_or_else(|| launcher::BIN_NAME.into());
		if let Err(help) = command.try_get_matches_from_mut([argv0, "--help".into()]) {
			help.exit();
		}
	}
	command.build();
	let root_version = command.render_version();
	let version_json = json::asks_for_json(&argv);
	let json_command = json::json_command(&argv, &command).map(|name| format!("{bin_name} {name}"));
	let exit = |err: clap::Error| -> ! {
		if version::is_flag(&err, &root_version) {
			version::exit_with_flag(version_json);
		}
		if let Some(json_command) = &json_command {
			json::exit_on_usage_error(&err, json_command);
		}
		err.exit()
	};
	let mut matches = command.try_get_matches_from_mut(argv).unwrap_or_else(|e| exit(e));
	if matches.subcommand_name().is_some_and(|name| !Commands::has_subcommand(name)) {
		return Parsed::Extra(matches);
	}
	let json = matches
		.subcommand()
		.filter(|(_, matches)| json::given(matches))
		.map(|(name, _)| format!("{bin_name} {name}"));
	let cli =
		Cli::from_arg_matches_mut(&mut matches).unwrap_or_else(|e| exit(e.format(&mut command)));
	Parsed::Builtin(cli, json)
}

/// Whether the command line names nothing beyond the executable.
fn is_bare(args: impl IntoIterator<Item = std::ffi::OsString>) -> bool {
	args.into_iter().nth(1).is_none()
}

/// The clap command, named `bin_name` in usage and help.
fn command(bin_name: String) -> clap::Command {
	hide_env_values(version::with_flag(Cli::command().bin_name(bin_name)))
}

/// [`command`] with `extras` added, each hiding its environment values as the
/// built-ins do, or why one is refused.
fn root(bin_name: String, extras: Vec<clap::Command>) -> Result<clap::Command, String> {
	commands::add_extras(command(bin_name), extras.into_iter().map(hide_env_values).collect())
}

/// `command` with no argument's environment value shown in help, in it or any
/// command under it: the variables hold credentials and keys.
fn hide_env_values(command: clap::Command) -> clap::Command {
	command.mut_args(|arg| arg.hide_env_values(true)).mut_subcommands(hide_env_values)
}

/// Whether the command is the MCP server, whose stdout is its JSON-RPC
/// transport.
#[cfg(feature = "mcp")]
fn is_mcp(command: &Commands) -> bool {
	matches!(command, Commands::Mcp(_))
}

#[cfg(not(feature = "mcp"))]
fn is_mcp(_command: &Commands) -> bool {
	false
}

#[cfg(test)]
mod tests {
	use super::*;

	fn usage(bin_name: &str, subcommand: &str) -> String {
		let mut command = command(bin_name.to_owned());
		command.build();
		let subcommand = command.find_subcommand_mut(subcommand).unwrap();
		subcommand.render_usage().to_string()
	}

	#[test]
	fn only_the_executable_alone_is_bare() {
		assert!(is_bare(["surreal".into()]));
		assert!(!is_bare(["surreal".into(), "start".into()]));
		assert!(!is_bare(["surreal".into(), "--help".into()]));
	}

	/// One line at the top of the help, and no banner.
	#[test]
	fn help_opens_with_one_line() {
		let help = command(launcher::BIN_NAME.to_owned()).render_help().to_string();
		assert!(help.starts_with(ABOUT), "{help}");
		assert!(!help.contains("d8888b"), "help shows a banner: {help}");
	}

	/// The stubs left for `upgrade` and the extension tooling run, but are not
	/// advertised.
	#[test]
	fn the_redirecting_stubs_are_hidden() {
		let help = command(launcher::BIN_NAME.to_owned()).render_help().to_string();
		assert!(!help.contains("upgrade"), "{help}");
		assert!(!help.contains("extension"), "{help}");
		assert!(!help.contains(" ext "), "{help}");
		assert!(!help.contains("module"), "{help}");
		assert!(!help.contains(" mod "), "{help}");
	}

	/// `--help` must not print the value of a credential environment variable:
	/// clap shows an env var's current value in the help unless the argument
	/// sets `hide_env_values`. Guards every subcommand, and any argument later
	/// bound to these variables.
	#[test]
	fn credential_env_values_are_hidden_in_help() {
		fn check(cmd: &clap::Command) {
			for arg in cmd.get_arguments() {
				let Some(env) = arg.get_env() else {
					continue;
				};
				let env = env.to_string_lossy();
				if matches!(env.as_ref(), "SURREAL_PASS" | "SURREAL_TOKEN") {
					assert!(
						arg.is_hide_env_values_set(),
						"`{}` argument bound to {env} must set hide_env_values so --help does not print the secret",
						cmd.get_name(),
					);
				}
			}
			for sub in cmd.get_subcommands() {
				check(sub);
			}
		}
		// Assert against the derive graph directly. The production `command()`
		// runs the blanket `hide_env_values` helper over every argument, which
		// would satisfy this check even for a credential argument that is
		// missing its own `hide_env_values = true`. `Cli::command()` carries
		// only the per-field annotations, so a missing one is caught here.
		let mut command = Cli::command();
		command.build();
		check(&command);
	}

	#[test]
	fn usage_names_the_executable() {
		assert!(usage("surreal", "start").starts_with("Usage: surreal start "));
	}

	#[test]
	fn usage_names_the_launcher_command() {
		assert!(usage("surreal db", "start").starts_with("Usage: surreal db start "));
		assert!(usage("surreal db", "export").starts_with("Usage: surreal db export "));
	}

	/// Help never shows the value of an environment variable: every argument
	/// bound to one, in every command, hides it.
	#[test]
	fn every_argument_with_an_environment_variable_hides_its_value() {
		fn walk(
			command: &clap::Command,
			path: &str,
			seen: &mut Vec<String>,
			shown: &mut Vec<String>,
		) {
			for arg in command.get_arguments() {
				let Some(env) = arg.get_env() else {
					continue;
				};
				let env = env.to_string_lossy().into_owned();
				if !arg.is_hide_env_values_set() {
					shown.push(format!("{path} --{} ({env})", arg.get_id()));
				}
				seen.push(env);
			}
			for subcommand in command.get_subcommands() {
				walk(subcommand, &format!("{path} {}", subcommand.get_name()), seen, shown);
			}
		}
		let mut command = command(launcher::BIN_NAME.to_owned());
		command.build();
		let (mut seen, mut shown) = (Vec::new(), Vec::new());
		walk(&command, launcher::BIN_NAME, &mut seen, &mut shown);
		assert!(shown.is_empty(), "these show their variable's value in help: {shown:#?}");
		for credential in ["SURREAL_USER", "SURREAL_PASS", "SURREAL_TOKEN", "SURREAL_KEY"] {
			assert!(seen.iter().any(|env| env == credential), "{credential} was not reached");
		}
	}

	/// The commands that take `--json` say so in the words every Surreal CLI
	/// component uses.
	#[test]
	fn json_flags_use_the_shared_help() {
		let mut command = command(launcher::BIN_NAME.to_owned());
		command.build();
		let mut taking = 0;
		for subcommand in command.get_subcommands().filter(|c| json::takes_json(c)) {
			let arg =
				subcommand.get_arguments().find(|arg| arg.get_long() == Some("json")).unwrap();
			assert_eq!(arg.get_help().map(ToString::to_string).as_deref(), Some(json::HELP));
			assert_eq!(arg.get_short(), Some('j'));
			taking += 1;
		}
		assert!(taking > 0);
	}

	/// Parse `args` with the root command, returning clap's error.
	fn parse_error(args: &[&str]) -> clap::Error {
		let mut command = command(launcher::BIN_NAME.to_owned());
		command.try_get_matches_from_mut(args).expect_err("the parse should stop")
	}

	fn root_version() -> String {
		let mut command = command(launcher::BIN_NAME.to_owned());
		command.build();
		command.render_version()
	}

	/// `-v`, `--version` and the hidden `-V` are the root's version flag, with
	/// or without `--json` on either side, and need no command.
	#[test]
	fn every_spelling_of_the_version_flag_is_the_root_flag() {
		let root_version = root_version();
		for args in [
			&["surreal", "-v"][..],
			&["surreal", "-V"],
			&["surreal", "--version"],
			&["surreal", "--version", "--json"],
			&["surreal", "--json", "--version"],
			&["surreal", "-v", "-j"],
			&["surreal", "-j", "-v"],
			&["surreal", "--log", "debug", "-v"],
		] {
			let err = parse_error(args);
			assert!(version::is_flag(&err, &root_version), "{args:?}: {err}");
		}
	}

	/// Help lists `-v, --version` and `-j, --json`, and not `-V`.
	#[test]
	fn help_lists_the_version_flag() {
		let help = command(launcher::BIN_NAME.to_owned()).render_help().to_string();
		assert!(help.contains("-v, --version"), "{help}");
		assert!(help.contains("-j, --json"), "{help}");
		assert!(!help.contains("-V"), "{help}");
	}

	/// The root's `--json` goes with `--version` and nothing else.
	#[test]
	fn the_root_json_flag_needs_the_version_flag() {
		let root_version = root_version();
		for args in [&["surreal", "--json"][..], &["surreal", "--json", "version"]] {
			let err = parse_error(args);
			assert!(err.use_stderr(), "{args:?} should be a usage error: {err}");
			assert!(!version::is_flag(&err, &root_version), "{args:?}");
		}
		let err = parse_error(&["surreal", "--json", "version"]);
		assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
	}

	/// `version` stays a command, and takes its own `--json`.
	#[test]
	fn version_is_a_command() {
		for args in [&["surreal", "version"][..], &["surreal", "version", "--json"]] {
			let parsed = command(launcher::BIN_NAME.to_owned()).try_get_matches_from(args);
			assert_eq!(parsed.unwrap().subcommand_name(), Some("version"), "{args:?}");
		}
	}

	#[test]
	fn command_is_well_formed() {
		command(launcher::BIN_NAME.to_owned()).debug_assert();
	}

	#[test]
	fn ignored_options_parse() {
		for args in [
			&["surreal", "upgrade"][..],
			&["surreal", "upgrade", "--nightly"],
			&["surreal", "upgrade", "--alpha"],
			&["surreal", "upgrade", "--beta"],
			&["surreal", "upgrade", "--version", "2.3.1"],
			&["surreal", "upgrade", "--dry-run"],
			&["surreal", "--online-version-check", "version"],
			&["surreal", "start", "--no-banner"],
			&["surreal", "module", "build", "--debug", "-o", "demo.surli", "surrealism/demo"],
			&["surreal", "module", "run", "--fnc", "can_drive", "--arg", "17", "demo.surli"],
			&["surreal", "module", "--version"],
			&["surreal", "mod", "info", "demo.surli"],
			&["surreal", "mod"],
			&["surreal", "extension", "install", "--trust-signer", "any", "f\"b:/x.surli\""],
			&["surreal", "ext", "sign", "--key", "release", "demo.surli"],
		] {
			let parsed = command(launcher::BIN_NAME.to_owned()).try_get_matches_from(args);
			assert!(parsed.is_ok(), "{args:?} should parse: {parsed:?}");
		}
	}

	/// `--help` under any spelling reaches the explanation instead of printing a
	/// help page for a command that no longer does anything.
	#[test]
	fn extension_help_reaches_the_explanation() {
		for args in [
			&["surreal", "extension", "--help"][..],
			&["surreal", "ext", "-h"],
			&["surreal", "module", "--help"],
			&["surreal", "module", "-h"],
			&["surreal", "mod", "build", "--help"],
		] {
			let mut command = command(launcher::BIN_NAME.to_owned());
			let mut matches = command.try_get_matches_from_mut(args).unwrap();
			let cli = Cli::from_arg_matches_mut(&mut matches).unwrap();
			assert!(
				matches!(
					cli.command,
					Commands::Extension(_)
						| Commands::Ext(_) | Commands::Module(_)
						| Commands::Mod(_)
				),
				"{args:?}"
			);
		}
	}

	/// Each spelling reaches its own stub, so the explanation names what was
	/// typed.
	#[test]
	fn each_spelling_is_told_apart() {
		let parse = |args: &[&str]| {
			let mut command = command(launcher::BIN_NAME.to_owned());
			let mut matches = command.try_get_matches_from_mut(args).unwrap();
			Cli::from_arg_matches_mut(&mut matches).unwrap().command
		};
		assert!(matches!(parse(&["surreal", "extension", "build"]), Commands::Extension(_)));
		assert!(matches!(parse(&["surreal", "ext", "build"]), Commands::Ext(_)));
		assert!(matches!(parse(&["surreal", "module", "build"]), Commands::Module(_)));
		assert!(matches!(parse(&["surreal", "mod", "build"]), Commands::Mod(_)));
	}

	/// Empty and whitespace-only root credentials are rejected at CLI parse time
	/// so `surreal start` (and `surreal mcp`) fails immediately with a non-zero
	/// exit status rather than binding the listener or retrying startup.
	#[test]
	fn start_refuses_empty_or_whitespace_credentials_at_parse_time() {
		for (user, pass) in
			[("", "secret"), (" ", "secret"), ("   ", "secret"), ("root", ""), ("root", " \t\n")]
		{
			let err = parse_error(&["surreal", "start", "--user", user, "--pass", pass, "memory"]);
			assert_eq!(
				err.kind(),
				clap::error::ErrorKind::ValueValidation,
				"start with {user:?} / {pass:?}: {err}"
			);
			#[cfg(feature = "mcp")]
			{
				let err =
					parse_error(&["surreal", "mcp", "--user", user, "--pass", pass, "memory"]);
				assert_eq!(
					err.kind(),
					clap::error::ErrorKind::ValueValidation,
					"mcp with {user:?} / {pass:?}: {err}"
				);
			}
		}
	}

	/// The extras of [`ExtraComposer::standard`]: `echo-stdin` writes what it
	/// reads on stdin to stdout, and logs a marker; `exit-with` exits with the
	/// code it is given.
	#[derive(clap::Subcommand)]
	enum Extra {
		/// Echo stdin to stdout
		EchoStdin,
		/// Exit with a code
		#[command(alias = "quit-with")]
		ExitWith {
			code: u8,
		},
	}

	/// The line `echo-stdin` logs, at INFO.
	const MARKER: &str = "echo-stdin-log-marker";

	/// A composer with community behaviour and the extras `extras`, run by
	/// [`Extra`].
	struct ExtraComposer {
		extras: Vec<clap::Command>,
	}

	impl ExtraComposer {
		fn new(extras: Vec<clap::Command>) -> Self {
			Self {
				extras,
			}
		}

		fn standard() -> Self {
			Self::new(standard_extras())
		}
	}

	fn standard_extras() -> Vec<clap::Command> {
		Extra::augment_subcommands(clap::Command::new("surreal"))
			.get_subcommands()
			.cloned()
			.collect()
	}

	impl surrealdb_core::kvs::TransactionBuilderFactory for ExtraComposer {
		type RouterState = ();

		async fn new_transaction_builder(
			&self,
			path: &str,
			canceller: tokio_util::sync::CancellationToken,
			config: surrealdb_cnf::ConfigMap,
		) -> anyhow::Result<surrealdb_core::kvs::TransactionBuilderParts<Self::RouterState>> {
			surrealdb_core::CommunityComposer()
				.new_transaction_builder(path, canceller, config)
				.await
		}

		fn path_valid(&self, v: &str) -> anyhow::Result<String> {
			surrealdb_core::CommunityComposer().path_valid(v)
		}
	}

	impl RouterFactory for ExtraComposer {
		fn configure_router(
			_router_state: Self::RouterState,
		) -> axum::Router<std::sync::Arc<crate::rpc::RpcState>> {
			crate::ntw::community_router(&[])
		}
	}

	#[async_trait::async_trait]
	impl ConfigCheck for ExtraComposer {
		async fn check_config(&mut self, _cfg: &Config) -> anyhow::Result<()> {
			Ok(())
		}
	}

	impl surrealdb_observe::ObservabilityProvider for ExtraComposer {
		fn create_observer(&self) -> std::sync::Arc<dyn surrealdb_observe::ExecutionObserver> {
			std::sync::Arc::new(surrealdb_observe::NoopObserver)
		}
	}

	impl crate::observe::ObservabilityProvider for ExtraComposer {}

	#[async_trait::async_trait]
	impl CommandExtension for ExtraComposer {
		fn extra_commands(&self) -> Vec<clap::Command> {
			self.extras.clone()
		}

		async fn run_extra_command(&self, matches: &clap::ArgMatches) -> anyhow::Result<ExitCode> {
			match Extra::from_arg_matches(matches)? {
				Extra::EchoStdin => {
					let mut input = String::new();
					std::io::Read::read_to_string(&mut std::io::stdin(), &mut input)?;
					info!("{MARKER}");
					println!("got:{input}");
					Ok(ExitCode::SUCCESS)
				}
				Extra::ExitWith {
					code,
				} => Ok(ExitCode::from(code)),
			}
		}
	}

	fn argv(args: &[&str]) -> Vec<OsString> {
		args.iter().map(OsString::from).collect()
	}

	fn debug(code: ExitCode) -> String {
		format!("{code:?}")
	}

	/// The root with `extras`, named `surreal`, built.
	fn built_root(extras: Vec<clap::Command>) -> clap::Command {
		let mut root = root("surreal".into(), extras).unwrap();
		root.build();
		root
	}

	fn help_with(extras: Vec<clap::Command>) -> String {
		root("surreal".into(), extras).unwrap().render_help().to_string()
	}

	/// The root matches of `args`, which must select an extra of the standard
	/// set.
	fn extra_matches(args: &[&str]) -> clap::ArgMatches {
		let root = root("surreal".into(), standard_extras()).unwrap();
		match parse_args("surreal", root, argv(args)) {
			Parsed::Extra(matches) => matches,
			Parsed::Builtin(..) => panic!("{args:?} parsed as a built-in"),
		}
	}

	fn is_extra(args: &[&str]) -> bool {
		let root = root("surreal".into(), standard_extras()).unwrap();
		matches!(parse_args("surreal", root, argv(args)), Parsed::Extra(_))
	}

	#[tokio::test]
	async fn an_extra_command_runs_with_its_arguments() {
		let matches = extra_matches(&["surreal", "exit-with", "7"]);
		assert_eq!(matches.subcommand_name(), Some("exit-with"));
		let code = ExtraComposer::standard().run_extra_command(&matches).await.unwrap();
		assert_eq!(debug(code), debug(ExitCode::from(7)));
	}

	#[tokio::test]
	async fn an_extra_command_is_reached_by_its_alias_under_its_name() {
		let matches = extra_matches(&["surreal", "quit-with", "3"]);
		assert_eq!(matches.subcommand_name(), Some("exit-with"));
		let code = ExtraComposer::standard().run_extra_command(&matches).await.unwrap();
		assert_eq!(debug(code), debug(ExitCode::from(3)));
	}

	/// The parser, not a scan of the raw arguments, tells an extra from a
	/// built-in: an option's value that spells a command is a value.
	#[test]
	fn only_an_extra_parses_as_an_extra() {
		assert!(is_extra(&["surreal", "echo-stdin"]));
		assert!(!is_extra(&["surreal", "version"]));
		assert!(is_extra(&["surreal", "--log-file-name", "start", "echo-stdin"]));
		assert!(!is_extra(&["surreal", "--log-file-name", "echo-stdin", "version"]));
	}

	#[tokio::test]
	async fn a_built_in_command_does_not_reach_the_handler() {
		// `upgrade` returns before logging is set up, so this runs in process
		let code = init_with_args(ExtraComposer::standard(), argv(&["surreal", "upgrade"])).await;
		assert_eq!(debug(code), debug(ExitCode::FAILURE));
	}

	#[tokio::test]
	async fn the_default_handler_fails_naming_the_command() {
		let matches = clap::Command::new("surreal")
			.subcommand(clap::Command::new("noop"))
			.get_matches_from(["surreal", "noop"]);
		let err =
			surrealdb_core::CommunityComposer().run_extra_command(&matches).await.unwrap_err();
		assert!(err.to_string().contains("`noop`"), "{err}");
		assert!(surrealdb_core::CommunityComposer().extra_commands().is_empty());
	}

	/// Every name and alias of every built-in, hidden ones and `help` included,
	/// under whichever features are enabled.
	#[test]
	fn every_built_in_name_and_alias_is_refused() {
		let mut root = command("surreal".into());
		root.build();
		let taken: Vec<String> = root
			.get_subcommands()
			.flat_map(|c| std::iter::once(c.get_name()).chain(c.get_all_aliases()))
			.map(str::to_owned)
			.chain(["help".to_owned()])
			.collect();
		assert!(taken.len() > 10, "{taken:?}");
		for name in taken {
			let result = commands::add_extras(
				command("surreal".into()),
				vec![clap::Command::new(&*name.clone().leak())],
			);
			assert!(result.as_ref().is_err_and(|m| m.contains(&name)), "{name} was accepted");
		}
	}

	#[test]
	fn an_alias_taken_by_a_built_in_is_refused() {
		let result = commands::add_extras(
			command("surreal".into()),
			vec![clap::Command::new("settle").alias("export")],
		);
		assert!(result.unwrap_err().contains("built-in `export`"));
	}

	#[test]
	fn a_name_taken_by_another_extra_is_refused() {
		let result = commands::add_extras(
			command("surreal".into()),
			vec![clap::Command::new("settle"), clap::Command::new("other").alias("settle")],
		);
		assert!(result.unwrap_err().contains("extra command `settle`"));
	}

	#[tokio::test]
	async fn a_refused_name_fails_startup() {
		let composer = ExtraComposer::new(vec![clap::Command::new("start")]);
		let code = init_with_args(composer, argv(&["surreal", "version"])).await;
		assert_eq!(debug(code), debug(ExitCode::FAILURE));
	}

	/// Clap copies the root's global options into every extra, so an extra
	/// argument spelled like one under another id is refused rather than
	/// clashing with it.
	#[test]
	fn an_argument_spelled_like_a_global_option_is_refused() {
		for (extra, spelling) in [
			(clap::Command::new("settle").arg(clap::Arg::new("limit").short('l')), "-l"),
			(
				clap::Command::new("settle").arg(clap::Arg::new("format").long("log-format")),
				"--log-format",
			),
			(
				clap::Command::new("settle")
					.arg(clap::Arg::new("format").long("fmt").alias("log-format")),
				"--log-format",
			),
			(
				clap::Command::new("settle").subcommand(
					clap::Command::new("status").arg(clap::Arg::new("limit").short('l')),
				),
				"-l",
			),
		] {
			let message = root("surreal".into(), vec![extra]).unwrap_err();
			assert!(message.contains(&format!("`{spelling}`")), "{message}");
		}
	}

	/// Clap reads a subcommand flag as an argument of the parent command, so a
	/// flag spelled like a root or global option, a generated help or version
	/// flag, or a sibling's flag is refused at every depth, while one spelled
	/// like nothing taken is accepted (`-V` under an extra with no version).
	#[test]
	fn a_subcommand_flag_spelled_like_a_taken_option_is_refused() {
		for (extra, spelling) in [
			(clap::Command::new("settle").long_flag("help"), "--help"),
			(clap::Command::new("settle").short_flag('h'), "-h"),
			(clap::Command::new("settle").long_flag("version"), "--version"),
			(clap::Command::new("settle").short_flag('V'), "-V"),
			(
				clap::Command::new("settle")
					.subcommand(clap::Command::new("status").short_flag('h')),
				"-h",
			),
			(
				clap::Command::new("settle")
					.version("1.0")
					.subcommand(clap::Command::new("status").short_flag('V')),
				"-V",
			),
			(clap::Command::new("settle").long_flag("log-format"), "--log-format"),
			(clap::Command::new("settle").short_flag('l'), "-l"),
			(
				clap::Command::new("settle").long_flag("settle").long_flag_alias("log-format"),
				"--log-format",
			),
			(clap::Command::new("settle").short_flag('x').short_flag_alias('l'), "-l"),
			(
				clap::Command::new("settle")
					.subcommand(clap::Command::new("status").long_flag("log-format")),
				"--log-format",
			),
			(
				clap::Command::new("settle")
					.arg(clap::Arg::new("limit").long("limit"))
					.subcommand(clap::Command::new("status").long_flag("limit")),
				"--limit",
			),
			(
				clap::Command::new("settle")
					.subcommand(clap::Command::new("status").long_flag("st"))
					.subcommand(clap::Command::new("start").long_flag("st")),
				"--st",
			),
		] {
			let message = root("surreal".into(), vec![extra]).unwrap_err();
			assert!(message.contains(&format!("`{spelling}`")), "{message}");
		}
		let message = root(
			"surreal".into(),
			vec![
				clap::Command::new("settle").long_flag("go"),
				clap::Command::new("other").long_flag("go"),
			],
		)
		.unwrap_err();
		assert!(message.contains("`--go`"), "{message}");
		root(
			"surreal".into(),
			vec![
				clap::Command::new("settle")
					.long_flag("settle")
					.short_flag('S')
					.subcommand(clap::Command::new("status").long_flag("status"))
					.subcommand(clap::Command::new("show").short_flag('V')),
			],
		)
		.unwrap()
		.debug_assert();
	}

	/// An argument with a global's id would replace the global in that command
	/// and leave the extra's logging unreadable, so it is refused too.
	#[test]
	fn an_argument_with_a_global_id_is_refused() {
		let extra = clap::Command::new("settle").arg(clap::Arg::new("log").long("level"));
		let message = root("surreal".into(), vec![extra]).unwrap_err();
		assert!(message.contains("`log`"), "{message}");
	}

	/// Clap refuses a group id equal to an argument id, and the globals are
	/// copied into every extra, so a group named like a global is refused at
	/// every depth.
	#[test]
	fn a_group_with_a_global_id_is_refused() {
		let group = || clap::ArgGroup::new("log").arg("foo");
		let foo = || clap::Arg::new("foo").long("foo");
		for extra in [
			clap::Command::new("settle").arg(foo()).group(group()),
			clap::Command::new("settle")
				.subcommand(clap::Command::new("status").arg(foo()).group(group())),
		] {
			let message = root("surreal".into(), vec![extra]).unwrap_err();
			assert!(message.contains("group id `log`"), "{message}");
		}
	}

	#[test]
	fn the_standard_extras_are_well_formed() {
		root("surreal".into(), standard_extras()).unwrap().debug_assert();
	}

	#[test]
	fn an_extra_hides_its_environment_values() {
		let extra = clap::Command::new("settle")
			.arg(clap::Arg::new("key").long("key").env("SURREAL_KEY"))
			.subcommand(
				clap::Command::new("status")
					.arg(clap::Arg::new("token").long("token").env("SURREAL_TOKEN")),
			);
		let root = built_root(vec![extra]);
		let settle = root.find_subcommand("settle").unwrap();
		let key = settle.get_arguments().find(|a| a.get_id() == "key").unwrap();
		assert!(key.is_hide_env_values_set());
		let status = settle.find_subcommand("status").unwrap();
		let token = status.get_arguments().find(|a| a.get_id() == "token").unwrap();
		assert!(token.is_hide_env_values_set());
	}

	/// Without extras the command is the one `command` builds, so help and every
	/// built-in's parse are untouched.
	#[test]
	fn no_extras_leave_the_command_unchanged() {
		let plain = command("surreal".into()).render_help().to_string();
		assert_eq!(help_with(Vec::new()), plain);
		let with = built_root(Vec::new());
		let mut without = command("surreal".into());
		without.build();
		assert_eq!(
			with.get_subcommands().map(|c| c.get_name()).collect::<Vec<_>>(),
			without.get_subcommands().map(|c| c.get_name()).collect::<Vec<_>>()
		);
	}

	#[test]
	fn help_lists_extras_with_their_about_text() {
		let plain = help_with(Vec::new());
		let help = help_with(standard_extras());
		assert!(!plain.contains("echo-stdin"), "{plain}");
		assert!(help.contains("echo-stdin"), "{help}");
		assert!(help.contains("Echo stdin to stdout"), "{help}");
		assert!(help.contains("exit-with"), "{help}");
		// The command column widens to fit the longest name, so lines are
		// compared by their words
		let words = |help: &str, skip_extras: bool| -> Vec<String> {
			help.lines()
				.filter(|l| !skip_extras || !(l.contains("echo-stdin") || l.contains("exit-with")))
				.map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
				.collect()
		};
		assert_eq!(words(&help, true), words(&plain, false));
	}

	/// A bare `surreal` shows the help through `--help`, extras listed.
	#[test]
	fn the_bare_help_lists_extras() {
		let mut root = root("surreal".into(), standard_extras()).unwrap();
		let help = root.try_get_matches_from_mut(["surreal", "--help"]).unwrap_err();
		assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
		assert!(help.to_string().contains("echo-stdin"), "{help}");
	}

	#[test]
	fn the_extra_commands_usage_names_the_executable() {
		let mut root = built_root(standard_extras());
		let usage = root.find_subcommand_mut("exit-with").unwrap().render_usage().to_string();
		assert!(usage.starts_with("Usage: surreal exit-with "), "{usage}");
	}

	#[test]
	fn the_extra_commands_usage_names_the_launcher_command() {
		let mut root = root("surreal db".into(), standard_extras()).unwrap();
		root.build();
		let usage = root.find_subcommand_mut("exit-with").unwrap().render_usage().to_string();
		assert!(usage.starts_with("Usage: surreal db exit-with "), "{usage}");
	}

	/// `surreal help <extra>` and `surreal <extra> --help` print the extra's
	/// help on stdout and exit 0.
	#[test]
	fn an_extras_help_is_reached_both_ways() {
		for args in [&["surreal", "help", "exit-with"][..], &["surreal", "exit-with", "--help"]] {
			let mut root = root("surreal".into(), standard_extras()).unwrap();
			let help = root.try_get_matches_from_mut(args).unwrap_err();
			assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp, "{args:?}");
			assert!(!help.use_stderr(), "{args:?}");
			assert_eq!(help.exit_code(), 0, "{args:?}");
			let help = help.to_string();
			assert!(help.contains("Exit with a code"), "{help}");
			assert!(help.contains("Usage: surreal exit-with "), "{help}");
		}
	}

	/// A usage error in an extra is clap's, exiting 2, and never the JSON
	/// envelope, which only commands that take `--json` report.
	#[test]
	fn a_usage_error_in_an_extra_is_clap_s() {
		let mut root = root("surreal".into(), standard_extras()).unwrap();
		let err = root.try_get_matches_from_mut(["surreal", "exit-with"]).unwrap_err();
		assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
		assert_eq!(err.exit_code(), 2);
		root.build();
		assert_eq!(json::json_command(&argv(&["surreal", "exit-with", "--json"]), &root), None);
	}

	/// An extra's own subcommands reach the handler, and their names are the
	/// extra's own business, so a built-in's name is fine there.
	#[test]
	fn an_extras_subcommands_reach_the_handler() {
		let settle = clap::Command::new("settle").subcommand(clap::Command::new("start"));
		let root = root("surreal".into(), vec![settle]).unwrap();
		let Parsed::Extra(matches) =
			parse_args("surreal", root, argv(&["surreal", "settle", "start"]))
		else {
			panic!("settle parsed as a built-in");
		};
		let (name, settle) = matches.subcommand().unwrap();
		assert_eq!(name, "settle");
		assert_eq!(settle.subcommand_name(), Some("start"));
	}

	/// The Logging options are listed in an extra's help, and their values,
	/// before or after the extra's name, configure its logging.
	#[test]
	fn an_extra_takes_the_logging_options() {
		let mut root = built_root(standard_extras());
		let help = root.find_subcommand_mut("echo-stdin").unwrap().render_help().to_string();
		assert!(help.contains("Logging:"), "{help}");
		assert!(help.contains("--log-format"), "{help}");
		for args in [
			&["surreal", "--log-format", "json", "--log-file-name", "x.log", "echo-stdin"][..],
			&["surreal", "echo-stdin", "--log-format", "json", "--log-file-name", "x.log"],
		] {
			let logging = extra_logging(&extra_matches(args)).unwrap();
			assert!(matches!(logging.log_format, LogFormat::Json), "{args:?}");
			assert_eq!(logging.log_file_name, "x.log", "{args:?}");
		}
		let logging = extra_logging(&extra_matches(&["surreal", "echo-stdin"])).unwrap();
		assert!(matches!(logging.log_format, LogFormat::Text));
	}

	const CHILD_ENV: &str = "SURREAL_CLI_EXTENSION_TEST_CHILD";

	/// Runs as the child of [`an_extra_command_logs_to_stderr_only`]; does
	/// nothing in an ordinary run. It goes through `init_with_args`, which
	/// installs the global tracing subscriber, so it must be alone in its
	/// process.
	#[tokio::test]
	async fn extra_command_child() {
		if std::env::var_os(CHILD_ENV).is_none() {
			return;
		}
		let code =
			init_with_args(ExtraComposer::standard(), argv(&["surreal", "echo-stdin"])).await;
		// Leave through the process exit so the harness prints nothing more
		let code = if debug(code) == debug(ExitCode::SUCCESS) {
			7
		} else {
			1
		};
		std::process::exit(code);
	}

	/// An extra command runs with logging set up, every log line on stderr: its
	/// stdout carries what it writes and no log line or debug banner, it reads
	/// the process's stdin, and its exit code is the process's.
	#[test]
	fn an_extra_command_logs_to_stderr_only() {
		use std::io::Write;
		use std::process::{Command, Stdio};
		let test = format!(
			"{}::extra_command_child",
			module_path!().split_once("::").map(|(_, rest)| rest).unwrap()
		);
		let mut child = Command::new(std::env::current_exe().unwrap())
			.args(["--exact", &test, "--nocapture", "--test-threads=1"])
			.env(CHILD_ENV, "1")
			.env_remove("SURREAL_LOG")
			.stdin(Stdio::piped())
			.stdout(Stdio::piped())
			.stderr(Stdio::piped())
			.spawn()
			.unwrap();
		child.stdin.take().unwrap().write_all(b"payload").unwrap();
		let output = child.wait_with_output().unwrap();
		let stdout = String::from_utf8(output.stdout).unwrap();
		let stderr = String::from_utf8_lossy(&output.stderr);
		assert_eq!(output.status.code(), Some(7), "{stdout}\n{stderr}");
		// libtest prints the test name on the line the handler writes to
		assert!(stdout.contains("got:payload"), "{stdout}");
		assert!(!stdout.contains(MARKER), "a log line reached stdout: {stdout}");
		assert!(stderr.contains(MARKER), "the log line is missing from stderr: {stderr}");
		#[cfg(debug_assertions)]
		assert!(!stdout.contains(DEBUG_BUILD_WARNING), "{stdout}");
	}
}
