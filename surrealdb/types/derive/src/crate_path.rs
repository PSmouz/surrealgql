use proc_macro2::TokenStream;
use quote::quote;
use syn::{Attribute, LitStr, Path};

/// Configuration for the crate path used in generated code.
///
/// This allows users to customize which crate path the derive macro uses,
/// which is useful when re-exporting the types from another crate.
#[derive(Debug, Clone)]
pub struct CratePath {
	path: TokenStream,
}

impl CratePath {
	/// Parse the crate path from attributes.
	///
	/// Looks for `#[surreal(crate = "path::to::crate")]` attribute.
	/// If not specified, defaults to `::surrealdb::types` when the
	/// `sdk-path` feature is enabled, otherwise `::surrealdb_types`.
	pub fn parse(attrs: &[Attribute]) -> Self {
		for attr in attrs {
			if attr.path().is_ident("surreal") {
				let mut crate_path = None;

				let _ = attr.parse_nested_meta(|meta| {
					if meta.path.is_ident("crate") {
						if let Ok(value) = meta.value()
							&& let Ok(lit_str) = value.parse::<LitStr>()
							&& let Ok(path) = syn::parse_str::<Path>(&lit_str.value())
						{
							crate_path = Some(quote! { #path });
						}
					} else if meta.input.peek(syn::Token![=])
						&& let Ok(value) = meta.value()
					{
						while !value.is_empty() && !value.peek(syn::Token![,]) {
							if value.parse::<proc_macro2::TokenTree>().is_err() {
								break;
							}
						}
					}
					Ok(())
				});

				if let Some(path) = crate_path {
					return Self {
						path,
					};
				}
			}
		}

		Self::default()
	}

	/// Get the token stream for SurrealValue trait
	pub fn surreal_value(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::SurrealValue }
	}

	/// Get the token stream for the crate path itself
	pub fn base(&self) -> TokenStream {
		self.path.clone()
	}

	/// Get the token stream for Value type
	pub fn value(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::Value }
	}

	/// Get the token stream for Number type
	pub fn number(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::Number }
	}

	/// Get the token stream for Kind type
	pub fn kind(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::Kind }
	}

	/// Get the token stream for KindLiteral type
	pub fn kind_literal(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::KindLiteral }
	}

	/// Get the token stream for Object type
	pub fn object(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::Object }
	}

	/// Get the token stream for the CborReader type
	pub fn reader(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::CborReader }
	}

	/// Get the token stream for Array type
	pub fn array(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::Array }
	}

	/// Get the token stream for ConversionError type
	pub fn conversion_error(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::ConversionError }
	}

	/// Get the token stream for LengthMismatchError type
	pub fn length_mismatch_error(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::LengthMismatchError }
	}

	/// Get the token stream for TypeError type
	pub fn type_error(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::TypeError }
	}

	/// Get the token stream for `Result<Self, Error>` (used as the return type of `from_value`).
	pub fn error_result(&self) -> TokenStream {
		let base = &self.path;
		quote! { std::result::Result<Self, #base::Error> }
	}

	/// Get the token stream for `Error::internal(msg)`. The passed token stream must
	/// produce a value that converts to String (e.g. `format!(...)` or `"msg".to_string()`).
	pub fn error_internal(&self, msg: TokenStream) -> TokenStream {
		let base = &self.path;
		quote! { #base::Error::internal(#msg) }
	}

	/// Get the token stream for Value::from_t function
	pub fn value_from_t(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::Value::from_t }
	}

	/// Get the path to the SerdeWrapper type
	pub fn wrapper(&self) -> TokenStream {
		let base = &self.path;
		quote! { #base::SerdeWrapper }
	}
}

impl Default for CratePath {
	fn default() -> Self {
		let path = if cfg!(feature = "sdk-path") {
			quote! { ::surrealdb::types }
		} else {
			quote! { ::surrealdb_types }
		};
		Self {
			path,
		}
	}
}

#[cfg(test)]
mod tests {
	use syn::parse_quote;

	use super::CratePath;
	use crate::{Enum, Fields};

	#[test]
	fn default_crate_path_matches_feature() {
		let cp = CratePath::parse(&[]);
		let expected = if cfg!(feature = "sdk-path") {
			":: surrealdb :: types :: Value"
		} else {
			":: surrealdb_types :: Value"
		};
		assert_eq!(cp.value().to_string(), expected);
	}

	#[test]
	fn parses_crate_after_key_value_meta_in_same_attribute() {
		let attrs: Vec<syn::Attribute> =
			vec![parse_quote!(#[surreal(tag = "kind", crate = "my::custom_types")])];
		let cp = CratePath::parse(&attrs);
		assert_eq!(cp.value().to_string(), "my :: custom_types :: Value");
		assert_eq!(cp.kind().to_string(), "my :: custom_types :: Kind");
		assert_eq!(cp.number().to_string(), "my :: custom_types :: Number");
		assert_eq!(cp.surreal_value().to_string(), "my :: custom_types :: SurrealValue");
	}

	#[test]
	fn flatten_and_unit_values_never_emit_hardcoded_or_unqualified_types() {
		let input: syn::DeriveInput = parse_quote! {
			#[surreal(crate = "custom_sdk::types", default)]
			struct Outer {
				name: String,
				#[surreal(flatten)]
				inner: Inner,
			}
		};
		let cp = CratePath::parse(&input.attrs);
		let syn::Data::Struct(data) = &input.data else {
			unreachable!();
		};
		let fields = Fields::parse(&data.fields, &input.attrs, &cp);
		let strategy = crate::Strategy::for_struct();
		let into_tokens = fields.into_value(&strategy, &cp).to_string();
		let from_tokens = match fields.from_value(
			&"Outer".to_string(),
			&strategy,
			quote::quote!(Ok(result)),
			&cp,
		) {
			crate::With::Map(t) => t.to_string(),
			crate::With::Value(_) | crate::With::String(_) | crate::With::Arr(_) => {
				panic!("expected With::Map")
			}
		};
		assert!(into_tokens.contains("custom_sdk :: types :: Value :: Object"), "{into_tokens}");
		assert!(!into_tokens.contains("surrealdb_types"), "{into_tokens}");
		assert!(from_tokens.contains("custom_sdk :: types :: Value :: Object"), "{from_tokens}");
		assert!(!from_tokens.contains("surrealdb_types"), "{from_tokens}");

		let enum_input: syn::DeriveInput = parse_quote! {
			#[surreal(crate = "custom_sdk::types", untagged)]
			enum Status {
				#[surreal(value = "ok")]
				Ok,
				#[surreal(value = 1)]
				One,
				#[surreal(value = 1.5)]
				Half,
				#[surreal(value = true)]
				Yes,
				#[surreal(value = none)]
				Missing,
				#[surreal(value = null)]
				Empty,
			}
		};
		let enum_cp = CratePath::parse(&enum_input.attrs);
		let syn::Data::Enum(enum_data) = &enum_input.data else {
			unreachable!();
		};
		let parsed_enum = Enum::parse(enum_data, &enum_input.attrs, &enum_cp);
		let enum_into = parsed_enum.into_value(&parsed_enum.attrs, &enum_cp).to_string();
		let enum_kind =
			parsed_enum.kind_of(&enum_input.ident, &parsed_enum.attrs, &enum_cp).to_string();
		assert!(!enum_into.contains("surrealdb_types"), "{enum_into}");
		assert!(!enum_kind.contains("surrealdb_types"), "{enum_kind}");
		assert!(
			enum_into.contains(
				"custom_sdk :: types :: Value :: Number (custom_sdk :: types :: Number :: Int"
			),
			"{enum_into}"
		);
		assert!(enum_kind.contains("custom_sdk :: types :: Kind :: Literal"), "{enum_kind}");
	}
}
