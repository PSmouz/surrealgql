use proc_macro2::TokenStream as TokenStream2;
use quote::{ToTokens, quote};
use syn::parse::ParseBuffer;
use syn::{Attribute, Lit, LitStr};

use crate::CratePath;

#[derive(Debug, Default)]
pub struct UnitAttributes {
	pub rename: Option<String>,
	pub value: Option<UnitValue>,
	/// When true, this variant acts as a catch-all fallback during deserialization.
	/// If no other variant matches, this variant is returned instead of an error.
	/// Only valid on unit variants. At most one variant per enum should have this.
	pub other: bool,
	/// When true, always skip the content field for this variant.
	/// Valid with `tag + content` enums. Overrides enum-level `skip_content_if`.
	pub skip_content: bool,
}

impl UnitAttributes {
	pub fn parse(attrs: &[Attribute], crate_path: &CratePath) -> Self {
		let mut variant_attrs = Self::default();

		for attr in attrs {
			if attr.path().is_ident("surreal") {
				attr.parse_nested_meta(|meta| {
					if meta.path.is_ident("crate") {
						let value = meta.value()?;
						let _: LitStr = value.parse()?;
					} else if meta.path.is_ident("rename") {
						let Ok(value) = meta.value() else {
							panic!("Failed to parse rename attribute");
						};
						let Ok(lit_str) = value.parse::<LitStr>() else {
							panic!("Failed to parse rename attribute");
						};
						variant_attrs.rename = Some(lit_str.value());
					} else if meta.path.is_ident("value") {
						let Ok(value) = meta.value() else {
							panic!("Failed to parse value attribute");
						};

						variant_attrs.value = Some(UnitValue::parse(value, crate_path));
					} else if meta.path.is_ident("other") {
						variant_attrs.other = true;
					} else if meta.path.is_ident("skip_content") {
						variant_attrs.skip_content = true;
					} else if meta.path.is_ident("skip_content_if") {
						panic!("skip_content_if is not valid on unit variants (there is no content to check); use skip_content instead");
					}

					Ok(())
				})
				.ok();
			}
		}

		if variant_attrs.rename.is_some() && variant_attrs.value.is_some() {
			panic!(
				"Cannot combine #[surreal(rename)] with #[surreal(value)] on the same unit variant; `value` replaces the serialized representation entirely, so `rename` would be unreachable"
			);
		}

		if variant_attrs.other && variant_attrs.value.is_some() {
			panic!(
				"Cannot combine #[surreal(other)] with #[surreal(value)] on the same unit variant; `other` is the deserialization fallback that matches anything, so a specific `value` would never be consulted"
			);
		}

		if variant_attrs.other && variant_attrs.rename.is_some() {
			panic!(
				"Cannot combine #[surreal(other)] with #[surreal(rename)] on the same unit variant; `other` is the deserialization fallback and does not match on a specific variant name"
			);
		}

		variant_attrs
	}
}

#[derive(Debug)]
pub struct UnitValue {
	pub inner: TokenStream2,
	pub value: TokenStream2,
	pub is_value: TokenStream2,
	pub kind_of: TokenStream2,
}

impl UnitValue {
	pub fn parse(buf: &ParseBuffer<'_>, crate_path: &CratePath) -> Self {
		let value_ty = crate_path.value();
		let number_ty = crate_path.number();
		let kind_ty = crate_path.kind();
		let kind_literal_ty = crate_path.kind_literal();

		// Check for custom tokens first (null, none)
		if buf.peek(syn::Ident) {
			let ident = buf.parse::<syn::Ident>().unwrap();
			let ident_str = ident.to_string().to_lowercase();
			let inner = ident.to_token_stream();

			let (value, is_value, kind_of) = match ident_str.as_str() {
				"none" => {
					(quote!(#value_ty::None), quote!(value.is_none()), quote!(#kind_ty::None))
				}
				"null" => {
					(quote!(#value_ty::Null), quote!(value.is_null()), quote!(#kind_ty::Null))
				}
				_ => panic!(
					"Invalid identifier: {}. Only null and none identifiers are supported.",
					ident
				),
			};

			return UnitValue {
				inner,
				value,
				is_value,
				kind_of,
			};
		}

		// Fall back to parsing as literal
		let lit = buf.parse::<Lit>().unwrap();
		let inner = lit.to_token_stream();

		let (value, is_value, kind_of) = match lit {
			// Literal true
			Lit::Bool(x) if x.value => (
				quote!(#value_ty::Bool(true)),
				quote!(value.is_true()),
				quote!(#kind_ty::Literal(#kind_literal_ty::Bool(true))),
			),
			// Literal false
			Lit::Bool(x) if !x.value => (
				quote!(#value_ty::Bool(false)),
				quote!(value.is_false()),
				quote!(#kind_ty::Literal(#kind_literal_ty::Bool(false))),
			),
			// Literal string
			Lit::Str(x) => {
				let inner = x.value();
				(
					quote!(#value_ty::String(#inner.to_string())),
					quote!(value.is_string_and(|s| s == #inner)),
					quote!(#kind_ty::Literal(#kind_literal_ty::String(#inner.to_string()))),
				)
			}
			// Literal integer
			Lit::Int(x) => {
				let inner = x.base10_digits().parse::<i64>().unwrap();
				(
					quote!(#value_ty::Number(#number_ty::Int(#inner))),
					quote!(value.is_int_and(|i| i == &#inner)),
					quote!(#kind_ty::Literal(#kind_literal_ty::Integer(#inner))),
				)
			}
			// Literal float
			Lit::Float(x) => {
				let inner = x.base10_digits().parse::<f64>().unwrap();
				(
					quote!(#value_ty::Number(#number_ty::Float(#inner))),
					quote!(value.is_float_and(|f| f == &#inner)),
					quote!(#kind_ty::Literal(#kind_literal_ty::Float(#inner))),
				)
			}
			Lit::ByteStr(_) | Lit::CStr(_) | Lit::Byte(_) | Lit::Char(_) | Lit::Verbatim(_) | _ => {
				panic!(
					"Invalid value: {}. Only literal boolean, string, integer, float, null and none are supported.",
					inner
				)
			}
		};

		UnitValue {
			inner,
			value,
			is_value,
			kind_of,
		}
	}
}
