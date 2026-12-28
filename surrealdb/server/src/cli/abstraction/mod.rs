pub(crate) mod auth;

use anyhow::Result;
use auth::{CredentialsBuilder, CredentialsLevel};
use clap::Args;
use surrealdb::Surreal;
use surrealdb::engine::any::{self, Any, connect};
use surrealdb::opt::Config;

/// Run `f` against `client` and shut `client` down before returning so remote
/// transports detach their server sessions and local engines close cleanly
/// before the CLI runtime exits.
pub(crate) async fn with_client<T>(
	client: Surreal<Any>,
	f: impl AsyncFnOnce(&Surreal<Any>) -> Result<T>,
) -> Result<T> {
	let result = f(&client).await;
	let shutdown = client.shutdown().await;
	let value = result?;
	shutdown?;
	Ok(value)
}

#[derive(Args, Debug)]
pub(crate) struct AuthArguments {
	#[arg(help = "Database authentication username to use when connecting")]
	#[arg(
		env = "SURREAL_USER",
		short = 'u',
		long = "username",
		visible_alias = "user",
		requires = "password"
	)]
	pub(crate) username: Option<String>,
	#[arg(help = "Database authentication password to use when connecting")]
	#[arg(
		env = "SURREAL_PASS",
		// Keep the value out of `--help`: clap prints an env var's current value unless this is set.
		hide_env_values = true,
		short = 'p',
		long = "password",
		visible_alias = "pass",
		requires = "username"
	)]
	pub(crate) password: Option<String>,
	#[arg(help = "Authentication token in JWT format to use when connecting")]
	#[arg(
		env = "SURREAL_TOKEN",
		// Keep the value out of `--help`: clap prints an env var's current value unless this is set.
		hide_env_values = true,
		short = 't',
		long = "token",
		conflicts_with_all = ["username", "password", "auth_level"],
	)]
	pub(crate) token: Option<String>,
	#[arg(help = "Level on which the authenticating user is defined")]
	#[arg(env = "SURREAL_AUTH_LEVEL", long = "auth-level", default_value = "root", requires_all = ["username", "password"])]
	#[arg(value_parser = super::validator::parser::creds_level::CredentialsLevelParser::new())]
	pub(crate) auth_level: CredentialsLevel,
}

impl AuthArguments {
	/// Connect to `endpoint` and, when `endpoint` is remote and credentials or a
	/// token were supplied, sign in or authenticate on the connected session.
	///
	/// If signing in or authenticating fails after connecting, the connection is
	/// shut down before returning the error so any attached server session is
	/// detached.
	pub(crate) async fn connect(
		self,
		endpoint: String,
		config: Config,
		namespace: Option<String>,
		database: Option<String>,
	) -> Result<Surreal<Any>> {
		let Self {
			username,
			password,
			token,
			auth_level,
		} = self;
		let is_local = any::__into_endpoint(&endpoint)?.parse_kind()?.is_local();
		// If username and password are specified, and we are connecting to a remote
		// SurrealDB server, then we need to authenticate. If we are connecting
		// directly to a datastore (i.e. surrealkv://local.skv or tikv://...), then we
		// don't need to authenticate because we use an embedded (local) SurrealDB
		// instance with auth disabled.
		if username.is_some() && password.is_some() && !is_local {
			debug!("Connecting to the database engine with authentication");
			let creds = CredentialsBuilder::default()
				.with_username(username)
				.with_password(password)
				.with_namespace(namespace)
				.with_database(database);

			let client = connect(endpoint).await?;

			debug!("Signing in to the database engine at '{:?}' level", auth_level);
			let sign_in: Result<()> = async {
				match auth_level {
					CredentialsLevel::Root => {
						client.signin(creds.root()?).await?;
					}
					CredentialsLevel::Namespace => {
						client.signin(creds.namespace()?).await?;
					}
					CredentialsLevel::Database => {
						client.signin(creds.database()?).await?;
					}
				}
				Ok(())
			}
			.await;
			if let Err(err) = sign_in {
				let _ = client.shutdown().await;
				return Err(err);
			}

			Ok(client)
		} else if let Some(token) = token.filter(|_| !is_local) {
			let client = connect(endpoint).await?;
			if let Err(err) = client.authenticate(token).await {
				let _ = client.shutdown().await;
				return Err(err.into());
			}
			Ok(client)
		} else {
			debug!("Connecting to the database engine without authentication");
			Ok(connect((endpoint, config)).await?)
		}
	}
}

#[derive(Args, Debug)]
pub struct DatabaseSelectionArguments {
	#[arg(help = "The namespace selected for the operation")]
	#[arg(env = "SURREAL_NAMESPACE", long = "namespace", visible_alias = "ns")]
	pub(crate) namespace: String,
	#[arg(help = "The database selected for the operation")]
	#[arg(env = "SURREAL_DATABASE", long = "database", visible_alias = "db")]
	pub(crate) database: String,
}

#[derive(Args, Debug)]
pub struct LevelSelectionArguments {
	#[arg(help = "The selected namespace")]
	#[arg(env = "SURREAL_NAMESPACE", long = "namespace", visible_alias = "ns")]
	pub(crate) namespace: Option<String>,
	#[arg(help = "The selected database")]
	#[arg(
		env = "SURREAL_DATABASE",
		long = "database",
		visible_alias = "db",
		requires = "namespace"
	)]
	pub(crate) database: Option<String>,
}

#[derive(Args, Debug)]
pub struct DatabaseConnectionArguments {
	#[arg(help = "Remote database server url to connect to")]
	#[arg(short = 'e', long = "endpoint")]
	#[arg(default_value = "ws://localhost:8000")]
	#[arg(value_parser = super::validator::endpoint_valid)]
	pub(crate) endpoint: String,
}

#[derive(Args, Debug)]
pub struct OptionalDatabaseConnectionArguments {
	// Endpoint w/o default value
	#[arg(help = "Remote database server url to connect to")]
	#[arg(short = 'e', long = "endpoint")]
	#[arg(value_parser = super::validator::endpoint_valid)]
	pub(crate) endpoint: Option<String>,
}
