use anyhow::Result;
use clap::Args;
use surrealdb::opt::Config;
use surrealdb::opt::capabilities::Capabilities;

use crate::cli::abstraction::{AuthArguments, DatabaseSelectionArguments, with_client};

#[derive(Args, Debug)]
pub struct DatabaseConnectionArguments {
	#[arg(help = "Database endpoint to import to")]
	#[arg(short = 'e', long = "endpoint")]
	#[arg(default_value = "http://localhost:8000")]
	#[arg(value_parser = super::validator::endpoint_valid)]
	pub(crate) endpoint: String,
}

#[derive(Args, Debug)]
pub struct ImportCommandArguments {
	#[arg(help = "Path to the SurrealQL file to import")]
	#[arg(index = 1)]
	file: String,
	#[command(flatten)]
	conn: DatabaseConnectionArguments,
	#[command(flatten)]
	auth: AuthArguments,
	#[command(flatten)]
	sel: DatabaseSelectionArguments,
}

pub async fn init(
	ImportCommandArguments {
		file,
		conn: DatabaseConnectionArguments {
			endpoint,
		},
		auth,
		sel: DatabaseSelectionArguments {
			namespace,
			database,
		},
	}: ImportCommandArguments,
) -> Result<()> {
	// Default datastore configuration for local engines
	let config = Config::new().capabilities(Capabilities::all());
	let client =
		auth.connect(endpoint, config, Some(namespace.clone()), Some(database.clone())).await?;

	with_client(client, async |client| {
		// Use the specified namespace / database
		client.use_ns(namespace).use_db(database).await?;
		// Import the data into the database
		client.import(file).await.inspect_err(|_| {
			error!(
				"Surreal import failed, import might only be partially completed or have failed entirely."
			)
		})?;
		info!("Import executed with no errors");
		// All ok
		Ok(())
	})
	.await
}
