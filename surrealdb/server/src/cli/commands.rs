//! Extension point for `surreal` subcommands that live outside this crate.

use std::collections::HashMap;
use std::process::ExitCode;

use surrealdb_core::CommunityComposer;

/// Lets the composer passed to [`crate::init`] add subcommands to the `surreal`
/// command line.
///
/// Each [`clap::Command`] returned by [`extra_commands`](Self::extra_commands)
/// becomes a subcommand of the root, listed in `--help` with its own about
/// text. When the command line selects one, [`run_extra_command`] runs with
/// the root's parsed arguments, whose subcommand is the extra. Its `Ok` exit
/// code is the process exit code; an `Err` is reported on stderr as a built-in
/// command's failure is, and exits 1.
///
/// Passing the root's matches lets an implementor describe its extras with a
/// derived [`clap::Subcommand`] enum and dispatch on it with no strings:
///
/// ```
/// use std::process::ExitCode;
///
/// use surrealdb_server::clap::{self, FromArgMatches, Subcommand};
///
/// #[derive(clap::Subcommand)]
/// enum Extra {
/// 	/// Settle the books
/// 	Settle {
/// 		#[arg(long)]
/// 		dry_run: bool,
/// 	},
/// }
///
/// struct Composer;
///
/// #[async_trait::async_trait]
/// impl surrealdb_server::CommandExtension for Composer {
/// 	fn extra_commands(&self) -> Vec<clap::Command> {
/// 		Extra::augment_subcommands(clap::Command::new("surreal"))
/// 			.get_subcommands()
/// 			.cloned()
/// 			.collect()
/// 	}
///
/// 	async fn run_extra_command(&self, matches: &clap::ArgMatches) -> anyhow::Result<ExitCode> {
/// 		match Extra::from_arg_matches(matches)? {
/// 			Extra::Settle {
/// 				dry_run,
/// 			} => Ok(if dry_run { ExitCode::SUCCESS } else { ExitCode::from(3) }),
/// 		}
/// 	}
/// }
/// ```
///
/// An extra command runs after logging and telemetry are set up from the
/// global Logging options, as a built-in command does, but with every log line
/// on stderr: stdin and stdout belong to the handler. The process-wide rustls
/// crypto provider is installed. No datastore or licence is touched: checking a
/// licence and opening a datastore are the handler's to do.
///
/// An extra is refused at startup, with an error on stderr and exit code 1,
/// when a name or alias matches a built-in subcommand, `help`, or another extra
/// command, or when an argument of the extra, or of a command under it, has
/// the id or a spelling of one of the root's global options (`-l`,
/// `--log-format`, ...), or an argument group there has the id of one. Clap
/// copies those globals into every subcommand, so such an argument would clash
/// with one, or replace it and leave the command's Logging options unreadable.
/// A subcommand flag
/// ([`clap::Command::long_flag`], [`short_flag`](clap::Command::short_flag) or
/// an alias of one) on an extra, or on a command under it, is refused when it
/// is spelled like an argument of its parent command, the parent's generated
/// `-h`/`--help` or `-V`/`--version`, a global option, or the flag of a sibling
/// command.
///
/// Both methods have defaults, so a composer with no extra commands needs only
/// an empty `impl`.
///
/// [`run_extra_command`]: Self::run_extra_command
#[async_trait::async_trait]
pub trait CommandExtension: Send + Sync + 'static {
	/// The subcommands to add. Called once per process start, before parsing.
	fn extra_commands(&self) -> Vec<clap::Command> {
		Vec::new()
	}

	/// Runs the extra command selected in `matches`, the root's parsed
	/// arguments. Reached only for a command returned by
	/// [`extra_commands`](Self::extra_commands), so the default, which fails,
	/// runs only when that method is overridden and this one is not.
	async fn run_extra_command(&self, matches: &clap::ArgMatches) -> anyhow::Result<ExitCode> {
		let name = matches.subcommand_name().unwrap_or_default();
		anyhow::bail!("no handler is implemented for the extra command `{name}`")
	}
}

impl CommandExtension for CommunityComposer {}

/// Adds `extras` to `root` as subcommands, or says why one is refused.
///
/// Every name and alias of an extra must differ from those of the existing
/// subcommands, from `help`, and from those of the other extras, and no
/// argument may share an id or a spelling with a global argument of `root`,
/// nor any argument group an id.
/// No subcommand flag may share a spelling with an argument of its parent,
/// the parent's generated help or version flag, a global argument, or a
/// sibling's flag.
pub(crate) fn add_extras(
	mut root: clap::Command,
	extras: Vec<clap::Command>,
) -> Result<clap::Command, String> {
	check_names(&root, &extras)?;
	let globals: Vec<&clap::Arg> = root.get_arguments().filter(|a| a.is_global_set()).collect();
	for extra in &extras {
		check_args(extra, &globals)?;
	}
	let built_ins: Vec<&clap::Command> = root.get_subcommands().collect();
	check_flags(&root, &built_ins, &extras.iter().collect::<Vec<_>>(), &globals, false)?;
	for extra in extras {
		root = root.subcommand(extra);
	}
	Ok(root)
}

/// Refuses an extra whose name or alias is already taken.
fn check_names(root: &clap::Command, extras: &[clap::Command]) -> Result<(), String> {
	// `None` is clap's own `help`
	let mut owners: HashMap<&str, Option<&str>> = HashMap::from([("help", None)]);
	for sub in root.get_subcommands() {
		owners.extend(names(sub).map(|n| (n, Some(sub.get_name()))));
	}
	for extra in extras {
		for name in names(extra) {
			if let Some(owner) = owners.insert(name, Some(extra.get_name())) {
				let owner = match owner {
					None => "`help`".to_owned(),
					Some(o) if root.find_subcommand(o).is_some() => {
						format!("the built-in `{o}` command")
					}
					Some(o) => format!("the extra command `{o}`"),
				};
				return Err(format!(
					"extra command `{}` cannot use the name `{name}`: it is already taken by {owner}",
					extra.get_name()
				));
			}
		}
	}
	Ok(())
}

/// Refuses an argument of `extra`, or of any command under it, with the id or a
/// spelling of one of `globals`, and an argument group there with the id of
/// one of `globals`.
fn check_args(extra: &clap::Command, globals: &[&clap::Arg]) -> Result<(), String> {
	for arg in extra.get_arguments() {
		for global in globals {
			if global.get_id() == arg.get_id() {
				return Err(format!(
					"extra command `{}` cannot use the argument id `{}`: it is already taken by a global option",
					extra.get_name(),
					arg.get_id(),
				));
			}
			if let Some(spelling) = spellings(arg).find(|s| spellings(global).any(|g| g == *s)) {
				return Err(format!(
					"extra command `{}` cannot use `{spelling}`: it is already taken by the global `{}` option",
					extra.get_name(),
					global.get_id(),
				));
			}
		}
	}
	for group in extra.get_groups() {
		if globals.iter().any(|g| g.get_id() == group.get_id()) {
			return Err(format!(
				"extra command `{}` cannot use the group id `{}`: it is already taken by a global option",
				extra.get_name(),
				group.get_id(),
			));
		}
	}
	extra.get_subcommands().try_for_each(|sub| check_args(sub, globals))
}

/// Refuses a subcommand flag ([`clap::Command::short_flag`],
/// [`long_flag`](clap::Command::long_flag) or one of their aliases) of a
/// command in `subs`, or of a command under one, that is spelled like an
/// argument of its `parent`, one clap generates for the parent (`-h`/`--help`,
/// and `-V`/`--version` when the parent has a version), a global option, or
/// the flag of a sibling command (`siblings`, or another command in `subs`).
/// Clap reads a subcommand flag as an argument of the parent, so such a flag
/// would clash with that argument or never be reached. `inherits_version` is
/// whether an ancestor propagates its version to `parent`.
fn check_flags(
	parent: &clap::Command,
	siblings: &[&clap::Command],
	subs: &[&clap::Command],
	globals: &[&clap::Arg],
	inherits_version: bool,
) -> Result<(), String> {
	let mut owners: HashMap<String, String> = HashMap::new();
	if !parent.is_disable_help_flag_set() {
		owners.extend(
			["-h", "--help"].map(|s| (s.to_owned(), "the generated `help` flag".to_owned())),
		);
	}
	let has_version = parent.get_version().is_some() || parent.get_long_version().is_some();
	if (has_version || inherits_version) && !parent.is_disable_version_flag_set() {
		owners.extend(
			["-V", "--version"].map(|s| (s.to_owned(), "the generated `version` flag".to_owned())),
		);
	}
	for arg in parent.get_arguments().chain(globals.iter().copied()) {
		owners.extend(spellings(arg).map(|s| (s, format!("the `{}` option", arg.get_id()))));
	}
	for sibling in siblings {
		owners.extend(flags(sibling).map(|s| (s, format!("the `{}` command", sibling.get_name()))));
	}
	for sub in subs {
		for flag in flags(sub) {
			if let Some(owner) =
				owners.insert(flag.clone(), format!("the `{}` command", sub.get_name()))
			{
				return Err(format!(
					"extra command `{}` cannot use the flag `{flag}`: it is already taken by {owner}",
					sub.get_name()
				));
			}
		}
	}
	let propagates = inherits_version || (has_version && parent.is_propagate_version_set());
	for sub in subs {
		let nested: Vec<&clap::Command> = sub.get_subcommands().collect();
		check_flags(sub, &[], &nested, globals, propagates)?;
	}
	Ok(())
}

/// Every spelling of `command` as a flag: its short and long flags and their
/// aliases.
fn flags(command: &clap::Command) -> impl Iterator<Item = String> + '_ {
	let shorts = command.get_short_flag().into_iter().chain(command.get_all_short_flag_aliases());
	let longs = command.get_long_flag().into_iter().chain(command.get_all_long_flag_aliases());
	shorts.map(|c| format!("-{c}")).chain(longs.map(|l| format!("--{l}")))
}

/// Every spelling of `arg`: its short, long and their aliases.
fn spellings(arg: &clap::Arg) -> impl Iterator<Item = String> + '_ {
	let shorts = arg.get_short().into_iter().chain(arg.get_all_short_aliases().unwrap_or_default());
	let longs = arg.get_long().into_iter().chain(arg.get_all_aliases().unwrap_or_default());
	shorts.map(|c| format!("-{c}")).chain(longs.map(|l| format!("--{l}")))
}

/// The name and every alias of `command`.
fn names(command: &clap::Command) -> impl Iterator<Item = &str> {
	std::iter::once(command.get_name()).chain(command.get_all_aliases())
}
