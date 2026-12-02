//! Expands the `DependencyKey` derive for a unit struct.

use quote::quote;
use syn::{Data, DeriveInput, Expr, Fields, Type};

use crate::{MacroRoot, path_is_ident};

/// Emits the dependency trait implementation while leaving defaults caller-owned.
///
/// Shape errors precede attribute errors. Duplicate attributes precede option
/// parsing, and duplicate options precede parsing their replacement expressions.
pub(super) fn expand(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    expand_from(input, MacroRoot::Standalone)
}

/// Implements the dependency key trait from the same crate as the derive.
pub(super) fn expand_from(
    input: &DeriveInput,
    root: MacroRoot,
) -> syn::Result<proc_macro2::TokenStream> {
    match &input.data {
        Data::Struct(data) if matches!(data.fields, Fields::Unit) => {}
        Data::Struct(data) => {
            return Err(syn::Error::new_spanned(
                &data.fields,
                "DependencyKey can only be derived for a unit struct",
            ));
        }
        Data::Enum(data) => {
            return Err(syn::Error::new_spanned(
                data.enum_token,
                "DependencyKey can only be derived for a unit struct",
            ));
        }
        Data::Union(data) => {
            return Err(syn::Error::new_spanned(
                data.union_token,
                "DependencyKey can only be derived for a unit struct",
            ));
        }
    }

    let mut dependency_attribute = None;
    for attribute in &input.attrs {
        if path_is_ident(attribute.path(), "dependency")
            && dependency_attribute.replace(attribute).is_some()
        {
            return Err(syn::Error::new_spanned(
                attribute,
                "duplicate `dependency` attribute",
            ));
        }
    }
    let attribute = dependency_attribute.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.ident,
            "missing `#[dependency(value = Type, live = expression)]` attribute",
        )
    })?;

    let mut value = None::<Type>;
    let mut live = None::<Expr>;
    let mut test = None::<Expr>;
    attribute.parse_nested_meta(|meta| {
        if path_is_ident(&meta.path, "value") {
            if value.is_some() {
                return Err(meta.error("duplicate `value` option"));
            }
            value = Some(meta.value()?.parse()?);
            return Ok(());
        }
        if path_is_ident(&meta.path, "live") {
            if live.is_some() {
                return Err(meta.error("duplicate `live` option"));
            }
            live = Some(meta.value()?.parse()?);
            return Ok(());
        }
        if path_is_ident(&meta.path, "test") {
            if test.is_some() {
                return Err(meta.error("duplicate `test` option"));
            }
            test = Some(meta.value()?.parse()?);
            return Ok(());
        }
        Err(meta.error("unknown dependency option; expected `value`, `live` or `test`"))
    })?;

    let value = value
        .ok_or_else(|| syn::Error::new_spanned(attribute, "missing `value` dependency option"))?;
    let live =
        live.ok_or_else(|| syn::Error::new_spanned(attribute, "missing `live` dependency option"))?;
    let ident = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let rca = root.path()?;

    let test_method = test.map(|test| {
        quote! {
            fn test_value() -> Self::Value {
                #test
            }
        }
    });

    Ok(quote! {
        impl #impl_generics #rca::DependencyKey for #ident #type_generics #where_clause {
            type Value = #value;

            fn live_value() -> Self::Value {
                #live
            }

            #test_method
        }
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn key_storage_shape_is_rejected_before_default_options() {
        for declaration in [
            "struct Key(u8);",
            "struct Key { value: u8 }",
            "enum Key { Value }",
            "union Key { value: u8 }",
        ] {
            let input = syn::parse_str(&format!("#[dependency(unknown)] {declaration}"))
                .expect("the declaration and attribute tokens are valid Rust syntax");
            assert_eq!(
                super::expand(&input)
                    .expect_err("a dependency key must be a unit struct")
                    .to_string(),
                "DependencyKey can only be derived for a unit struct",
                "{declaration}"
            );
        }
    }

    #[test]
    fn default_sources_are_complete_and_unambiguous_before_expansion() {
        let cases = [
            (
                "#[doc = \"a dependency key\"]",
                "missing `#[dependency(value = Type, live = expression)]` attribute",
            ),
            (
                "#[dependency(value = u8, live = 1)] #[dependency(test = 2)]",
                "duplicate `dependency` attribute",
            ),
            (
                "#[dependency(live = 1, test = 2)]",
                "missing `value` dependency option",
            ),
            (
                "#[dependency(value = u8, test = 2)]",
                "missing `live` dependency option",
            ),
            (
                "#[dependency(value = u8, live = 1, test = 2, value)]",
                "duplicate `value` option",
            ),
            (
                "#[dependency(value = u8, live = 1, test = 2, live)]",
                "duplicate `live` option",
            ),
            (
                "#[dependency(value = u8, live = 1, test = 2, test)]",
                "duplicate `test` option",
            ),
            (
                "#[dependency(value = u8, live = 1, test = 2, preview = 3)]",
                "unknown dependency option; expected `value`, `live` or `test`",
            ),
        ];
        for (attributes, expected) in cases {
            let input = syn::parse_str(&format!("{attributes} struct Key;"))
                .expect("attributes retain their unparsed option tokens");
            assert_eq!(
                super::expand(&input)
                    .expect_err("invalid defaults must not generate an implementation")
                    .to_string(),
                expected,
                "{attributes}"
            );
        }
    }

    #[test]
    fn each_default_option_requires_assignment_and_valid_value_syntax() {
        let cases = [
            ("value, live = 1", "expected `=`"),
            ("value = u8, live, test = 2", "expected `=`"),
            ("value = u8, live = 1, test", "expected `=`"),
            ("value = *u8, live = 1", "expected `const` or `mut`"),
            ("value = u8, live = @, test = 2", "expected an expression"),
            ("value = u8, live = 1, test = @", "expected an expression"),
        ];
        for (options, expected) in cases {
            let input = syn::parse_str(&format!("#[dependency({options})] struct Key;"))
                .expect("malformed option values remain valid attribute token trees");
            assert_eq!(
                super::expand(&input)
                    .expect_err("each supplied option must parse before expansion")
                    .to_string(),
                expected,
                "{options}"
            );
        }
    }

    #[test]
    fn generic_raw_key_retains_factories_and_bounds() {
        let input = syn::parse_quote! {
            #[dependency(value = [u8; N], live = [7; N], test = [3; N])]
            pub(crate) struct r#type<const N: usize> where [u8; N]: Sized;
        };
        insta::assert_snapshot!(super::expand(&input).unwrap().to_string());
    }

    #[test]
    fn unit_key_omits_unrequested_test_factory() {
        let input = syn::parse_quote! {
            #[dependency(value = String, live = String::from("live"))]
            struct Key;
        };
        insta::assert_snapshot!(super::expand(&input).unwrap().to_string());
    }
}
