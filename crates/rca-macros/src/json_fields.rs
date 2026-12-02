//! Derives typed keys from named fields and externally tagged newtype variants.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use heck::ToShoutySnakeCase;
use proc_macro_crate::crate_name;
use proc_macro2::TokenStream;
use quote::quote;
use syn::ext::IdentExt;
use syn::{Attribute, Data, DeriveInput, Fields, Ident, LitStr, Type, Visibility};

use crate::{MacroRoot, path_is_ident, rust_ident};

/// Rejects options that could change the enclosing representation or newtype payload.
fn require_plain(attrs: &[Attribute]) -> syn::Result<()> {
    if let Some(attr) = attrs.iter().find(|a| path_is_ident(a.path(), "serde")) {
        return Err(syn::Error::new_spanned(
            attr,
            "JsonFields needs the ordinary serde representation here; use explicit `#[serde(rename = \"key\")]` on individual named fields or variants",
        ));
    }
    Ok(())
}

/// Reads a shared serialisation/deserialisation name, refusing other member codecs.
fn encoded_name(ident: &Ident, attrs: &[Attribute]) -> syn::Result<String> {
    let mut name = None;
    for attr in attrs.iter().filter(|a| path_is_ident(a.path(), "serde")) {
        attr.parse_nested_meta(|meta| {
            if !attr.path().is_ident("serde") || !meta.path.is_ident("rename") {
                return Err(meta.error("JsonFields accepts only `#[serde(rename = \"key\")]` on a named field or variant"));
            }
            if name.is_some() {
                return Err(meta.error("duplicate serde rename"));
            }
            name = Some(meta.value()?.parse::<LitStr>()?.value());
            Ok(())
        })?;
    }
    Ok(name.unwrap_or_else(|| ident.unraw().to_string()))
}

/// Keeps the caller's spelling for a name that cannot use its preferred form.
fn original_name(ident: &Ident) -> Ident {
    Ident::new(&format!("JSON_{}", ident.unraw()), ident.span())
}

/// Selects the usual spelling before checking it against the other members.
fn preferred_name(ident: &Ident) -> Ident {
    let source = ident.unraw().to_string();
    let shouted = format!("JSON_{}", source.to_shouty_snake_case());
    if source.is_ascii() {
        // The prefix also makes an empty or digit-leading ASCII suffix valid.
        return Ident::new(&shouted, ident.span());
    }

    // Rust 1.100 uses Unicode 18 for casing but Unicode 17 for identifiers. These
    // are the only four capitals produced outside its identifier alphabet. Keep
    // their fallback names stable when future compilers accept the capitals.
    let preferred = if shouted.contains(['\u{a7dd}', '\u{a7e2}', '\u{ab6c}', '\u{ab6d}']) {
        None
    } else {
        rust_ident(&shouted, ident.span()).ok()
    };
    preferred.unwrap_or_else(|| original_name(ident))
}

/// Builds the inherent constants without adding any bounds to the model.
fn members<'a>(input: &'a DeriveInput, sqlite: &TokenStream) -> syn::Result<TokenStream> {
    require_plain(&input.attrs)?;
    let mut keys = BTreeSet::new();
    let mut key_for = |ident: &Ident, attrs: &[Attribute]| {
        let key = encoded_name(ident, attrs)?;
        if !keys.insert(key.clone()) {
            return Err(syn::Error::new(ident.span(), "duplicate encoded JSON key"));
        }
        Ok(key)
    };

    let mut fields = Vec::new();
    let mut owners = BTreeMap::new();
    let mut displaced = Vec::new();
    let mut add = |ident: &'a Ident, vis: &'a Visibility, ty: &'a Type, key: String| {
        let name = preferred_name(ident);
        let index = fields.len();
        // Compare Rust identifiers after the compiler normalises their spelling.
        match owners.entry(name.to_string()) {
            Entry::Vacant(slot) => {
                slot.insert(Some(index));
            }
            Entry::Occupied(mut slot) => {
                if let Some(first) = slot.get_mut().take() {
                    displaced.push(first);
                }
                displaced.push(index);
            }
        }
        fields.push((name, ident, vis, ty, key));
    };
    match &input.data {
        Data::Struct(data) if matches!(data.fields, Fields::Named(_)) => {
            for field in &data.fields {
                let ident = field.ident.as_ref().expect("named field has an identifier");
                let key = key_for(ident, &field.attrs)?;
                add(ident, &field.vis, &field.ty, key);
            }
        }
        Data::Enum(data) => {
            for variant in &data.variants {
                let ident = &variant.ident;
                let key = key_for(ident, &variant.attrs)?;
                match &variant.fields {
                    // A unit variant serialises as a string, not a keyed object.
                    Fields::Unit => {}
                    Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                        let field = &fields.unnamed[0];
                        require_plain(&field.attrs)?;
                        add(ident, &input.vis, &field.ty, key);
                    }
                    fields => {
                        return Err(syn::Error::new_spanned(
                            fields,
                            "JsonFields supports only externally tagged newtype and unit variants",
                        ));
                    }
                }
            }
        }
        _ => {
            return Err(syn::Error::new_spanned(
                &input.ident,
                "JsonFields needs a named struct or an externally tagged enum",
            ));
        }
    }
    if fields.is_empty() {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "JsonFields needs at least one named field or newtype variant",
        ));
    }

    // A source spelling can also displace a preferred name. Each sole owner
    // leaves the map once. Distinct Rust members have distinct original names.
    while let Some(index) = displaced.pop() {
        let (name, ident, ..) = &mut fields[index];
        *name = original_name(ident);
        if let Some(Some(other)) = owners.remove(&name.to_string()) {
            displaced.push(other);
        }
    }
    let constants = fields.into_iter().map(|(name, _, vis, ty, key)| {
        quote! {
            /// Selects the member by its serialised key.
            #[allow(non_upper_case_globals)] // A fallback key keeps the caller's case.
            #vis const #name: #sqlite::json::Member<Self, #ty> = #sqlite::json::Member::new(#key);
        }
    });
    let name = &input.ident;
    let (generics, arguments, predicates) = input.generics.split_for_impl();
    Ok(quote! { impl #generics #name #arguments #predicates { #(#constants)* } })
}

/// Resolves the caller's SQLite library, including renamed Cargo dependencies.
pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    let sqlite = MacroRoot::facade("rca-sqlite", crate_name("rca-sqlite"))?;
    members(input, &sqlite)
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn refuses_ambiguous_or_nonstandard_wire_shapes() {
        for (model, error) in [
            (
                "#[serde(rename_all = \"camelCase\")] struct S { item_id: i32 }",
                "ordinary serde representation",
            ),
            (
                "struct S { #[serde(flatten)] details: Details }",
                "accepts only",
            ),
            (
                "struct S { #[serde(with = \"codec\")] score: u8 }",
                "accepts only",
            ),
            (
                "struct S { #[serde(skip_serializing)] score: u8 }",
                "accepts only",
            ),
            (
                "struct S { #[serde(rename = \"item\")] other: u8, item: String }",
                "duplicate encoded JSON key",
            ),
            (
                "struct S { #[serde(rename = \"a\", rename = \"b\")] item: u8 }",
                "duplicate serde rename",
            ),
            ("struct S { #[serde(rename)] item: u8 }", "expected `=`"),
            (
                "struct S { #[serde(rename = 3)] item: u8 }",
                "expected string literal",
            ),
            (
                "struct S { #[r#serde(rename = \"a\")] item: u8 }",
                "accepts only",
            ),
            ("struct S(u8);", "needs a named struct"),
            (
                "#[serde(tag = \"kind\")] enum E { Detail(Details) }",
                "ordinary serde representation",
            ),
            (
                "enum E { Detail(#[serde(with = \"codec\")] Data) }",
                "ordinary serde representation",
            ),
            ("enum E { Pair(u8, u8) }", "newtype and unit"),
            ("enum E { Empty }", "at least one"),
        ] {
            let input = syn::parse_str(model).unwrap();
            let actual = members(&input, &quote!(::db)).unwrap_err();
            assert!(actual.to_string().contains(error), "{model}: {actual}");
        }
    }

    #[test]
    fn uses_unescaped_rust_names_and_verbatim_wire_keys() {
        assert_eq!(encoded_name(&parse_quote!(r#type), &[]).unwrap(), "type");
        let renamed = parse_quote!(#[serde(rename = "literal.\"\\key")]);
        assert_eq!(
            encoded_name(&parse_quote!(key), &[renamed]).unwrap(),
            "literal.\"\\key"
        );
    }
}
