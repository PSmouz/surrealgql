use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::{Ident, Type};

use crate::attr::FieldDefault;
use crate::{Casing, CratePath, unraw};

#[derive(Debug)]
pub struct NamedField {
	pub ident: Ident,
	pub ty: Type,
	pub rename: Option<String>,
	pub default: Option<FieldDefault>,
	/// When true, this field's serialized object is merged into the parent.
	pub flatten: bool,
	/// When true, the type will be wrapped in the SerdeWrapper type to provide interop with
	/// serde-only types
	pub wrap: bool,
}

#[derive(Debug)]
pub struct NamedFields {
	pub fields: Vec<NamedField>,
	pub rename: Option<String>,
	pub rename_all: Option<Casing>,
	pub default: bool,
	pub skip_content: Option<crate::SkipContent>,
}

impl NamedFields {
	fn object_key_for(&self, field: &NamedField) -> String {
		if let Some(rename) = &field.rename {
			return rename.clone();
		}

		let field_name = unraw(&field.ident);
		match self.rename_all {
			Some(casing) => casing.apply(&field_name),
			None => field_name,
		}
	}

	pub fn map_assignments(&self, crate_path: &CratePath) -> Vec<TokenStream2> {
		let value_ty = crate_path.value();
		let surreal_value_ty = crate_path.surreal_value();
		self.fields
			.iter()
			.map(|field| {
				let field_name = &field.ident;
				let potentially_wrapped_field = if field.wrap {
					let wrapper = crate_path.wrapper();
					quote! {
						#wrapper(#field_name)
					}
				} else {
					quote! {#field_name}
				};
				let obj_key = self.object_key_for(field);

				if field.flatten {
					quote! {
						if let #value_ty::Object(inner) = #surreal_value_ty::into_value(#potentially_wrapped_field) {
							for (k, v) in inner.into_iter() {
								map.insert(k, v);
							}
						}
					}
				} else {
					quote! {
						map.insert(#obj_key.to_string(), #surreal_value_ty::into_value(#potentially_wrapped_field));
					}
				}
			})
			.collect()
	}

	/// The statements that take each field out of `map`, an owned or mutably borrowed object,
	/// and convert it, leaving the fields bound by name (or set on `result` with `default`).
	///
	/// The fields are taken out in one pass over the object: each entry is moved to the slot of
	/// the field it names, and an entry no field names is kept for the flattened fields. The
	/// fields are then converted in declaration order, so the first field to fail is the one
	/// reported. A `default` struct with a flattened field converts that field from the entries
	/// left when it is reached, so it takes each field out with `remove` in declaration order.
	pub fn map_retrievals(&self, name: &String, crate_path: &CratePath) -> Vec<TokenStream2> {
		let has_flatten = self.fields.iter().any(|f| f.flatten);
		if self.default && has_flatten {
			return self.map_retrievals_by_removal(name, crate_path);
		}
		let object_ty = crate_path.object();
		let value_ty = crate_path.value();
		let surreal_value_ty = crate_path.surreal_value();
		// The generated locals are hygienic, so no field binding or user name can shadow them.
		let local = |name: &str| Ident::new(name, proc_macro2::Span::mixed_site());
		let (rest, key, value) =
			(local("__surreal_rest"), local("__surreal_key"), local("__surreal_value"));
		let slots: Vec<Option<Ident>> = self
			.fields
			.iter()
			.enumerate()
			.map(|(i, f)| (!f.flatten).then(|| local(&format!("__surreal_field_{i}"))))
			.collect();
		let declarations = slots.iter().flatten().map(|slot| {
			quote! { let mut #slot: ::std::option::Option<#value_ty> = ::std::option::Option::None; }
		});
		let arms = self.fields.iter().zip(&slots).filter_map(|(field, slot)| {
			let slot = slot.as_ref()?;
			let obj_key = self.object_key_for(field);
			Some(quote! { #obj_key => #slot = ::std::option::Option::Some(#value), })
		});
		let (rest_declaration, unknown) = if has_flatten {
			(
				quote! { let mut #rest = #object_ty::new(); },
				quote! { _ => { #rest.insert(#key, #value); } },
			)
		} else {
			(quote! {}, quote! { _ => {} })
		};
		let mut statements = vec![quote! {
			#(#declarations)*
			#rest_declaration
			for (#key, #value) in ::std::mem::take(&mut map) {
				match #key.as_str() {
					#(#arms)*
					#unknown
				}
			}
		}];

		let mut regular: Vec<TokenStream2> = Vec::new();
		let mut flattened: Vec<TokenStream2> = Vec::new();
		// The last flattened field takes the leftover entries; each one before it reads a copy.
		let mut flatten_left = self.fields.iter().filter(|f| f.flatten).count();
		for (field, slot) in self.fields.iter().zip(&slots) {
			let field_name = &field.ident;
			let field_name_str = unraw(&field.ident);
			let ty = &field.ty;
			let (potentially_wrapped_ty, val_access) = if field.wrap {
				let crate_path = crate_path.wrapper();
				(quote! { #crate_path::<#ty> }, quote! {.0})
			} else {
				(quote! { #ty }, quote! {})
			};
			let error_internal = crate_path.error_internal(quote! {
				format!("Failed to deserialize field '{}' on type '{}': {}", #field_name_str, #name, e)
			});
			let Some(slot) = slot else {
				flatten_left -= 1;
				let leftover = if flatten_left == 0 {
					quote! { #rest }
				} else {
					quote! { #rest.clone() }
				};
				let target = if self.default {
					quote! { result.#field_name }
				} else {
					quote! { let #field_name }
				};
				flattened.push(quote! {
					#target = <#potentially_wrapped_ty as #surreal_value_ty>::from_value(
						#value_ty::Object(#leftover)
					).map_err(|e| #error_internal)?#val_access;
				});
				continue;
			};
			let convert = quote! {
				<#potentially_wrapped_ty as #surreal_value_ty>::from_value(field_value)
					.map_err(|e| #error_internal)?#val_access
			};
			regular.push(if self.default {
				quote! {
					if let ::std::option::Option::Some(field_value) = #slot {
						result.#field_name = #convert;
					}
				}
			} else {
				match &field.default {
					Some(FieldDefault::UseDefault) => quote! {
						let #field_name = if let ::std::option::Option::Some(field_value) = #slot {
							#convert
						} else {
							<#ty>::default()
						};
					},
					Some(FieldDefault::Path(path)) => quote! {
						let #field_name = if let ::std::option::Option::Some(field_value) = #slot {
							#convert
						} else {
							#path()
						};
					},
					None => quote! {
						let field_value = #slot.unwrap_or_default();
						let #field_name = #convert;
					},
				}
			});
		}
		if self.default {
			statements.push(quote! { let mut result = Self::default(); });
		}
		statements.extend(regular);
		statements.extend(flattened);
		statements
	}

	/// [`Self::map_retrievals`] for a `default` struct with a flattened field: each field is
	/// taken out of `map` in declaration order, and a flattened field converts what is left.
	fn map_retrievals_by_removal(
		&self,
		name: &String,
		crate_path: &CratePath,
	) -> Vec<TokenStream2> {
		let value_ty = crate_path.value();
		let surreal_value_ty = crate_path.surreal_value();
		if self.default {
			// When default is set, create a default instance and overlay present fields
			let field_assignments: Vec<TokenStream2> = self
				.fields
				.iter()
				.map(|field| {
					let field_name = &field.ident;
					let field_name_str = unraw(&field.ident);
					let obj_key = self.object_key_for(field);
					let ty = &field.ty;
					let (potentially_wrapped_ty, val_access) = if field.wrap {
						let wrapper = crate_path.wrapper();
						(quote! { #wrapper::<#ty> }, quote! {.0})
					} else {
						(quote! { #ty }, quote! {})
					};
					let error_internal = crate_path.error_internal(quote! {
						format!("Failed to deserialize field '{}' on type '{}': {}", #field_name_str, #name, e)
					});

					if field.flatten {
						// Flatten: pass the remaining map to the field's from_value
						quote! {
							result.#field_name = <#potentially_wrapped_ty as #surreal_value_ty>::from_value(
								#value_ty::Object(map.clone())
							).map_err(|e| #error_internal)?#val_access;
						}
					} else {
						quote! {
							if let Some(field_value) = map.remove(#obj_key) {
								result.#field_name = <#potentially_wrapped_ty as #surreal_value_ty>::from_value(field_value)
									.map_err(|e| #error_internal)?#val_access;
							}
						}
					}
				})
				.collect();

			vec![quote! {
				let mut result = Self::default();
				#(#field_assignments)*
			}]
		} else {
			// Process regular fields first, then flatten fields with remaining map
			let mut regular: Vec<TokenStream2> = Vec::new();
			let mut flattened: Vec<TokenStream2> = Vec::new();

			for field in &self.fields {
				let field_name = &field.ident;
				let field_name_str = unraw(&field.ident);
				let obj_key = self.object_key_for(field);
				let ty = &field.ty;
				let (potentially_wrapped_ty, val_access) = if field.wrap {
					let wrapper = crate_path.wrapper();
					(quote! { #wrapper::<#ty> }, quote! {.0})
				} else {
					(quote! { #ty }, quote! {})
				};
				let error_internal = crate_path.error_internal(quote! {
					format!("Failed to deserialize field '{}' on type '{}': {}", #field_name_str, #name, e)
				});

				if field.flatten {
					// Flatten: pass the remaining map (after regular field extraction)
					flattened.push(quote! {
						let #field_name = <#potentially_wrapped_ty as #surreal_value_ty>::from_value(
							#value_ty::Object(map.clone())
						).map_err(|e| #error_internal)?#val_access;
					});
				} else {
					let retrieval = match &field.default {
						Some(FieldDefault::UseDefault) => quote! {
							let #field_name = if let Some(field_value) = map.remove(#obj_key) {
								<#potentially_wrapped_ty as #surreal_value_ty>::from_value(field_value)
									.map_err(|e| #error_internal)?#val_access
							} else {
								<#ty>::default()
							};
						},
						Some(FieldDefault::Path(path)) => quote! {
							let #field_name = if let Some(field_value) = map.remove(#obj_key) {
								<#potentially_wrapped_ty as #surreal_value_ty>::from_value(field_value)
									.map_err(|e| #error_internal)?#val_access
							} else {
								#path()
							};
						},
						None => quote! {
							let field_value = map.remove(#obj_key).unwrap_or_default();
							let #field_name = <#potentially_wrapped_ty as #surreal_value_ty>::from_value(field_value)
								.map_err(|e| #error_internal)?#val_access;
						},
					};
					regular.push(retrieval);
				}
			}

			// Regular fields first (extracting from map), then flattened fields (using remaining
			// map)
			regular.extend(flattened);
			regular
		}
	}

	/// The `from_cbor` method of a struct with these fields, which reads a map of their keys
	/// directly; `None` where a field is flattened or wrapped, whose struct keeps the method's
	/// default, decoding the item into a value and converting that.
	///
	/// The direct read answers only where the map's keys are distinct and in ascending order,
	/// as an object's are written, and every field reads directly. An entry no field names is
	/// decoded and dropped, as converting the decoded object drops it, so an entry the decode
	/// refuses is refused here too. A missing field is filled as [`Self::map_retrievals`] fills
	/// it. Anything else returns to the start of the map and decodes and converts it.
	pub fn cbor_read_method(&self, crate_path: &CratePath) -> Option<TokenStream2> {
		if self.fields.iter().any(|f| f.flatten || f.wrap) {
			return None;
		}
		let reader_ty = crate_path.reader();
		let value_ty = crate_path.value();
		let surreal_value_ty = crate_path.surreal_value();
		let error_result = crate_path.error_result();
		let local = |name: &str| Ident::new(name, proc_macro2::Span::mixed_site());
		let (reader, last, key) =
			(local("__surreal_reader"), local("__surreal_last"), local("__surreal_key"));
		let (count, result, value) =
			(local("__surreal_count"), local("__surreal_result"), local("__surreal_value"));
		let slots: Vec<Ident> =
			(0..self.fields.len()).map(|i| local(&format!("__surreal_field_{i}"))).collect();
		let declarations = self.fields.iter().zip(&slots).map(|(field, slot)| {
			let ty = &field.ty;
			quote! { let mut #slot: ::std::option::Option<#ty> = ::std::option::Option::None; }
		});
		let arms = self.fields.iter().zip(&slots).map(|(field, slot)| {
			let ty = &field.ty;
			let obj_key = self.object_key_for(field);
			quote! { #obj_key => #slot = ::std::option::Option::Some(#reader.item::<#ty>()?), }
		});
		let build = if self.default {
			let assignments = self.fields.iter().zip(&slots).map(|(field, slot)| {
				let field_name = &field.ident;
				quote! {
					if let ::std::option::Option::Some(#value) = #slot {
						#result.#field_name = #value;
					}
				}
			});
			quote! {
				let mut #result = Self::default();
				#(#assignments)*
				::std::option::Option::Some(#result)
			}
		} else {
			let bindings = self.fields.iter().zip(&slots).map(|(field, slot)| {
				let field_name = &field.ident;
				let ty = &field.ty;
				let missing = match &field.default {
					Some(FieldDefault::UseDefault) => quote! { <#ty>::default() },
					Some(FieldDefault::Path(path)) => quote! { #path() },
					None => quote! {
						<#ty as #surreal_value_ty>::from_value(#value_ty::None).ok()?
					},
				};
				quote! {
					let #field_name = match #slot {
						::std::option::Option::Some(#value) => #value,
						::std::option::Option::None => #missing,
					};
				}
			});
			let names = self.fields.iter().map(|f| &f.ident);
			quote! {
				#(#bindings)*
				::std::option::Option::Some(Self { #(#names),* })
			}
		};
		Some(quote! {
			fn from_cbor(#reader: &mut #reader_ty<'_>) -> #error_result {
				#reader.read_with(|#reader| {
					let #count = #reader.map()?;
					#(#declarations)*
					let mut #last: ::std::option::Option<&str> = ::std::option::Option::None;
					for _ in 0..#count {
						let #key = #reader.decoder().text()?;
						if #last.is_some_and(|last| #key <= last) {
							return ::std::option::Option::None;
						}
						#last = ::std::option::Option::Some(#key);
						match #key {
							#(#arms)*
							_ => #reader.skip_value()?,
						}
					}
					#reader.leave();
					#build
				})
			}
		})
	}

	/// Generates `let field_name = Default::default();` for each field.
	/// Used as a fallback when content is missing during deserialization with `skip_content`.
	pub fn default_initializers(&self) -> Vec<TokenStream2> {
		self.fields
			.iter()
			.map(|field| {
				let field_name = &field.ident;
				let ty = &field.ty;
				quote! {
					let #field_name = <#ty as Default>::default();
				}
			})
			.collect()
	}

	/// Requires a mutable variable `valid` which defaults to true
	pub fn field_checks(&self, crate_path: &CratePath) -> Vec<TokenStream2> {
		let surreal_value_ty = crate_path.surreal_value();
		self.fields
			.iter()
			.filter(|field| !field.flatten) // Flatten fields don't have a specific key to check
			.map(|field| {
				let obj_key = self.object_key_for(field);
				let ty = &field.ty;
				let potentially_wrapped_ty = if field.wrap {
					let wrapper = crate_path.wrapper();
					quote! { #wrapper::<#ty> }
				} else {
					quote! { #ty }
				};

				// Fields with container-level or per-field default are optional
				if self.default || field.default.is_some() {
					quote! {
						if valid {
							if let Some(v) = map.get(#obj_key) {
								if !<#potentially_wrapped_ty as #surreal_value_ty>::is_value(v) {
									valid = false;
								}
							}
						}
					}
				} else {
					quote! {
						if valid {
							if let Some(v) = map.get(#obj_key) {
								if !<#potentially_wrapped_ty as #surreal_value_ty>::is_value(v) {
									valid = false;
								}
							} else {
								valid = false;
							}
						}
					}
				}
			})
			.collect()
	}

	pub fn map_types(&self, type_name: &Ident, crate_path: &CratePath) -> Vec<TokenStream2> {
		let kind_ty = crate_path.kind();
		let surreal_value_ty = crate_path.surreal_value();
		self.fields
			.iter()
			.filter(|field| !field.flatten) // Flatten fields don't have a specific key
			.map(|field| {
				let ty = &field.ty;
				let obj_key = self.object_key_for(field);

				if crate::type_contains_ident(ty, type_name) {
					return quote! {
						map.insert(#obj_key.to_string(), #kind_ty::Any);
					};
				}

				let potentially_wrapped_ty = if field.wrap {
					let wrapper = crate_path.wrapper();
					quote! { #wrapper::<#ty> }
				} else {
					quote! { #ty }
				};

				quote! {
					map.insert(#obj_key.to_string(), <#potentially_wrapped_ty as #surreal_value_ty>::kind_of());
				}
			})
			.collect()
	}

	pub fn contains_key(&self, key: &str) -> bool {
		self.fields.iter().any(|field| self.object_key_for(field) == key)
	}
}

impl NamedFields {
	/// The `SurrealDecode` implementation of a struct with these fields, for `name` with
	/// `generics`: an object read field by field, each field from its key, in any order. A key
	/// the struct has no field for is skipped; a key read twice is refused; a field the object
	/// does not hold is its default where one is declared, and otherwise what reading `NONE`
	/// answers.
	pub fn decode_impl(
		&self,
		name: &Ident,
		generics: &syn::Generics,
		crate_path: &CratePath,
	) -> TokenStream2 {
		if let Some(field) = self.fields.iter().find(|f| f.flatten || f.wrap) {
			return syn::Error::new(
				field.ident.span(),
				"SurrealDecode does not support #[surreal(flatten)] or #[surreal(wrap)]",
			)
			.to_compile_error();
		}
		let base = crate_path.base();
		let reader_ty = crate_path.reader();
		let value_ty = crate_path.value();
		let kind_ty = crate_path.kind();
		let conversion_error_ty = crate_path.conversion_error();
		let error_result = crate_path.error_result();
		let local = |name: &str| Ident::new(name, proc_macro2::Span::mixed_site());
		let (reader, key, count, value, object, result, unknown) = (
			local("__surreal_reader"),
			local("__surreal_key"),
			local("__surreal_count"),
			local("__surreal_value"),
			local("__surreal_object"),
			local("__surreal_result"),
			local("__surreal_unknown"),
		);
		let de = syn::Lifetime::new("'__surreal_de", proc_macro2::Span::mixed_site());
		let slots: Vec<Ident> =
			(0..self.fields.len()).map(|i| local(&format!("__surreal_field_{i}"))).collect();
		let decode_ty = |ty: &Type| quote! { <#ty as #base::SurrealDecode<#de>> };

		let declarations = self.fields.iter().zip(&slots).map(|(field, slot)| {
			let ty = &field.ty;
			quote! { let mut #slot: ::std::option::Option<#ty> = ::std::option::Option::None; }
		});
		let arms = self.fields.iter().zip(&slots).map(|(field, slot)| {
			let decode = decode_ty(&field.ty);
			let obj_key = self.object_key_for(field);
			quote! {
				#obj_key => {
					if #slot.is_some() {
						return ::std::result::Result::Err(#base::Error::internal(
							::std::format!("The object holds the key `{}` twice", #obj_key),
						));
					}
					#slot = ::std::option::Option::Some(#decode::decode(#reader)?);
				}
			}
		});
		let missing = |field: &NamedField| {
			let ty = &field.ty;
			let decode = decode_ty(ty);
			match &field.default {
				Some(FieldDefault::UseDefault) => quote! { <#ty>::default() },
				Some(FieldDefault::Path(path)) => quote! { #path() },
				None => quote! { #decode::missing()? },
			}
		};
		let build = |found: &dyn Fn(usize, &NamedField) -> TokenStream2| {
			if self.default {
				let assignments = self.fields.iter().enumerate().map(|(i, field)| {
					let field_name = &field.ident;
					let found = found(i, field);
					quote! {
						if let ::std::option::Option::Some(#value) = #found {
							#result.#field_name = #value;
						}
					}
				});
				quote! {
					let mut #result = <Self as ::std::default::Default>::default();
					#(#assignments)*
					::std::result::Result::Ok(#result)
				}
			} else {
				let bindings = self.fields.iter().enumerate().map(|(i, field)| {
					let field_name = &field.ident;
					let found = found(i, field);
					let missing = missing(field);
					quote! {
						let #field_name = match #found {
							::std::option::Option::Some(#value) => #value,
							::std::option::Option::None => #missing,
						};
					}
				});
				let names = self.fields.iter().map(|f| &f.ident);
				quote! {
					#(#bindings)*
					::std::result::Result::Ok(Self { #(#names),* })
				}
			}
		};
		let from_slots = build(&|i, _| {
			let slot = &slots[i];
			quote! { #slot }
		});
		let from_object = build(&|_, field| {
			let decode = decode_ty(&field.ty);
			let obj_key = self.object_key_for(field);
			quote! {
				match #object.get(#obj_key) {
					::std::option::Option::Some(#value) => {
						::std::option::Option::Some(#decode::decode_value(#value)?)
					}
					::std::option::Option::None => ::std::option::Option::None,
				}
			}
		});

		let mut impl_generics = generics.clone();
		let lifetimes: Vec<syn::Lifetime> =
			generics.lifetimes().map(|param| param.lifetime.clone()).collect();
		impl_generics.params.insert(
			0,
			syn::GenericParam::Lifetime(syn::LifetimeParam {
				attrs: Vec::new(),
				lifetime: de.clone(),
				colon_token: (!lifetimes.is_empty()).then(Default::default),
				bounds: lifetimes.into_iter().collect(),
			}),
		);
		let where_clause = impl_generics.make_where_clause();
		for field in &self.fields {
			let ty = &field.ty;
			where_clause.predicates.push(syn::parse_quote! { #ty: #base::SurrealDecode<#de> });
		}
		let (impl_generics, _, where_clause) = impl_generics.split_for_impl();
		let (_, type_generics, _) = generics.split_for_impl();

		quote! {
			impl #impl_generics #base::SurrealDecode<#de> for #name #type_generics #where_clause {
				fn decode(#reader: &mut #reader_ty<#de>) -> #error_result {
					let ::std::option::Option::Some(#count) = #reader.map() else {
						let #value = #reader.value()?;
						return ::std::result::Result::Err(
							#conversion_error_ty::from_value(#kind_ty::Object, &#value).into(),
						);
					};
					#(#declarations)*
					// The keys the type does not declare, so that one held twice is refused too.
					let mut #unknown: ::std::collections::HashSet<&#de str> =
						::std::collections::HashSet::new();
					for _ in 0..#count {
						let ::std::option::Option::Some(#key) = #reader.decoder().text() else {
							return ::std::result::Result::Err(#base::Error::internal(
								"An object key is not text".to_string(),
							));
						};
						match #key {
							#(#arms)*
							_ => {
								if !#unknown.insert(#key) {
									return ::std::result::Result::Err(#base::Error::internal(
										::std::format!("The object holds the key `{}` twice", #key),
									));
								}
								// The value is decoded, not skipped, so that a value decoding
								// refuses is refused here too.
								#reader.value()?;
							}
						}
					}
					#reader.leave();
					#from_slots
				}

				fn decode_value(#value: &#de #value_ty) -> #error_result {
					let #value_ty::Object(#object) = #value else {
						return ::std::result::Result::Err(
							#conversion_error_ty::from_value(#kind_ty::Object, #value).into(),
						);
					};
					#from_object
				}
			}
		}
	}
}
