use std::path::{Path, PathBuf};

use url::Url;

use crate::Result;
use crate::engine::local::{Db, Mem};
use crate::opt::endpoint::into_endpoint;
use crate::opt::{Config, Endpoint, IntoEndpoint};

impl IntoEndpoint<Mem> for () {}
impl into_endpoint::Sealed<Mem> for () {
	type Client = Db;

	fn into_endpoint(self) -> Result<Endpoint> {
		let protocol = "mem://";
		let url = Url::parse(protocol)
			.unwrap_or_else(|_| unreachable!("`{protocol}` should be static and valid"));
		let mut endpoint = Endpoint::new(url);
		endpoint.path = protocol.to_string();
		endpoint.literal_path = true;
		Ok(endpoint)
	}
}

macro_rules! str_endpoints {
	($($name:ty),*) => {
		$(
			impl IntoEndpoint<Mem> for $name {}
			impl into_endpoint::Sealed<Mem> for $name {
				type Client = Db;

				fn into_endpoint(self) -> Result<Endpoint> {
					let protocol = "mem://";
					let url = Url::parse(protocol)
						.unwrap_or_else(|_| unreachable!("`{protocol}` should be static and valid"));
					let mut endpoint = Endpoint::new(url);
					endpoint.path = super::connection_str_to_string(protocol, self.as_ref());
					Ok(endpoint)
				}
			}

			impl IntoEndpoint<Mem> for ($name, Config) {}
			impl into_endpoint::Sealed<Mem> for ($name, Config) {
				type Client = Db;

				fn into_endpoint(self) -> Result<Endpoint> {
					let mut endpoint = into_endpoint::Sealed::<Mem>::into_endpoint(self.0)?;
					endpoint.config = self.1;
					Ok(endpoint)
				}
			}
		)*
	}
}

macro_rules! path_endpoints {
	($($name:ty),*) => {
		$(
			impl IntoEndpoint<Mem> for $name {}
			impl into_endpoint::Sealed<Mem> for $name {
				type Client = Db;

				fn into_endpoint(self) -> Result<Endpoint> {
					let protocol = "mem://";
					let url = Url::parse(protocol)
						.unwrap_or_else(|_| unreachable!("`{protocol}` should be static and valid"));
					let mut endpoint = Endpoint::new(url);
					endpoint.path = super::path_to_string(protocol, self);
					endpoint.literal_path = true;
					Ok(endpoint)
				}
			}

			impl IntoEndpoint<Mem> for ($name, Config) {}
			impl into_endpoint::Sealed<Mem> for ($name, Config) {
				type Client = Db;

				fn into_endpoint(self) -> Result<Endpoint> {
					let mut endpoint = into_endpoint::Sealed::<Mem>::into_endpoint(self.0)?;
					endpoint.config = self.1;
					Ok(endpoint)
				}
			}
		)*
	}
}

str_endpoints!(&str, &String, String);
path_endpoints!(&Path, &PathBuf, PathBuf);

impl IntoEndpoint<Mem> for Config {}
impl into_endpoint::Sealed<Mem> for Config {
	type Client = Db;

	fn into_endpoint(self) -> Result<Endpoint> {
		let mut endpoint = into_endpoint::Sealed::<Mem>::into_endpoint(())?;
		endpoint.config = self;
		Ok(endpoint)
	}
}
