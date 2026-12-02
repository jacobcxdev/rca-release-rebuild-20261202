// Modified for Rust Composable Architecture; see UPSTREAM.md.

use proc_macro2::TokenStream;
use quote::quote;
use syn::parse::Result;
use syn::{Data, DeriveInput, GenericArgument, Type, parse_quote};

use crate::model::Model;

/// Finds the caller's driver path when generated code cannot use `diesel` directly.
pub(crate) fn renamed_diesel() -> Result<Option<TokenStream>> {
    use proc_macro_crate::{FoundCrate, crate_name};

    let (name, through_facade) = match crate_name("rca-diesel") {
        Ok(FoundCrate::Name(name)) if name != "diesel" && name != "rca_diesel" => (name, false),
        // The package's library target and its self-alias are both named diesel.
        Ok(_) => return Ok(None),
        Err(_) => match crate_name("rca-sqlite") {
            Ok(FoundCrate::Name(name)) => (name, true),
            Ok(FoundCrate::Itself) | Err(_) => return Ok(None),
        },
    };
    // Most Rust keywords are legal raw identifiers, but crate, self, super, and Self are not.
    let name = syn::parse_str::<syn::Ident>(&format!("r#{name}")).map_err(|error| {
        syn::Error::new(
            error.span(),
            format!(
                "Cargo dependency alias `{name}` cannot name a Rust crate; rename it in Cargo.toml"
            ),
        )
    })?;
    Ok(Some(if through_facade {
        quote!(::#name::diesel)
    } else {
        quote!(::#name)
    }))
}

/// Names the driver outside a generated scope.
pub(crate) fn diesel_path() -> Result<TokenStream> {
    Ok(renamed_diesel()?.unwrap_or_else(|| quote!(::diesel)))
}

/// Imports the driver inside a generated schema module.
pub(crate) fn diesel_import() -> Result<TokenStream> {
    Ok(renamed_diesel()?.map_or_else(
        || {
            quote!(
                use ::diesel;
            )
        },
        |path| quote!(use #path as diesel;),
    ))
}

/// Imports the caller's driver into a private scope for generated items.
pub fn wrap_in_dummy_mod(item: TokenStream) -> TokenStream {
    let import = match renamed_diesel() {
        Ok(None) => quote!(
            use diesel;
        ),
        Ok(Some(path)) => quote!(use #path as diesel;),
        Err(error) => return error.into_compile_error(),
    };
    quote! {
        const _: () = {
            #import

            #item
        };
    }
}

pub fn inner_of_option_ty(ty: &Type) -> &Type {
    option_ty_arg(ty).unwrap_or(ty)
}

pub fn is_option_ty(ty: &Type) -> bool {
    option_ty_arg(ty).is_some()
}

fn option_ty_arg(mut ty: &Type) -> Option<&Type> {
    use syn::PathArguments::AngleBracketed;

    // Check the inner equivalent type
    loop {
        match ty {
            Type::Group(group) => ty = &group.elem,
            Type::Paren(paren) => ty = &paren.elem,
            _ => break,
        }
    }

    match *ty {
        Type::Path(ref ty) => {
            let last_segment = ty.path.segments.iter().next_back().unwrap();
            match last_segment.arguments {
                AngleBracketed(ref args) if last_segment.ident == "Option" => {
                    match args.args.iter().next_back() {
                        Some(GenericArgument::Type(ty)) => Some(ty),
                        _ => None,
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}

pub fn ty_for_foreign_derive(item: &DeriveInput, model: &Model) -> Result<Type> {
    if model.foreign_derive {
        match item.data {
            Data::Struct(ref body) => match body.fields.iter().next() {
                Some(field) => Ok(field.ty.clone()),
                None => Err(syn::Error::new(
                    proc_macro2::Span::mixed_site(),
                    "foreign_derive requires at least one field",
                )),
            },
            _ => Err(syn::Error::new(
                proc_macro2::Span::mixed_site(),
                "foreign_derive can only be used with structs",
            )),
        }
    } else {
        let ident = &item.ident;
        let (_, ty_generics, ..) = item.generics.split_for_impl();
        Ok(parse_quote!(#ident #ty_generics))
    }
}

pub fn camel_to_snake(name: &str) -> String {
    let mut result = String::with_capacity(name.len());
    result.push_str(&name[..1].to_lowercase());
    for character in name[1..].chars() {
        if character.is_uppercase() {
            result.push('_');
            for lowercase in character.to_lowercase() {
                result.push(lowercase);
            }
        } else {
            result.push(character);
        }
    }
    result
}
