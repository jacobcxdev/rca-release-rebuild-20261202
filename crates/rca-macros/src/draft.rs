//! Generates an editable row companion using Diesel's insert and update derives.

use diesel_attribute_parser::{FieldAttr, StructAttr, parse_attributes};
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::TokenStream;
use quote::quote;
use syn::{Attribute, Data, DeriveInput, Field, Fields, Ident, Type, parse_quote};

use crate::{MacroRoot, path_is_ident, state_paths};

/// Describes how a loaded value enters a draft.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldMode {
    /// Preserve the loaded type and value.
    Value,
    /// Add an independent outer option for omitting the column.
    Default,
    /// Exclude the field from both types of write.
    Skip,
}

/// Visits non-empty draft attributes with the grammar for this location.
fn options(
    attributes: &[Attribute],
    mut visit: impl FnMut(syn::meta::ParseNestedMeta<'_>) -> syn::Result<()>,
) -> syn::Result<()> {
    for attr in attributes
        .iter()
        .filter(|a| path_is_ident(a.path(), "draft"))
    {
        if attr.meta.require_list()?.tokens.is_empty() {
            return Err(syn::Error::new_spanned(attr, "expected a draft option"));
        }
        attr.parse_nested_meta(&mut visit)?;
    }
    Ok(())
}

/// Reads the explicit companion name and optional update support.
fn item_options(input: &DeriveInput) -> syn::Result<(Ident, bool)> {
    let mut name = None;
    let mut changeset = false;
    options(&input.attrs, |meta| {
        if path_is_ident(&meta.path, "name") {
            if name.is_some() {
                return Err(meta.error("duplicate draft name"));
            }
            name = Some(meta.value()?.parse::<Ident>()?);
        } else if path_is_ident(&meta.path, "changeset") {
            if changeset {
                return Err(meta.error("duplicate draft changeset"));
            }
            changeset = true;
        } else {
            return Err(meta.error("expected draft item option `name` or `changeset`"));
        }
        Ok(())
    })?;
    let name = name.ok_or_else(|| {
        syn::Error::new_spanned(&input.ident, "expected `#[draft(name = DraftName)]`")
    })?;
    if crate::canonical_ident(&name) == crate::canonical_ident(&input.ident) {
        return Err(syn::Error::new_spanned(
            name,
            "draft and row need different names",
        ));
    }
    Ok((name, changeset))
}

/// Reads at most one field policy, pointing repeat and conflict diagnostics to the second option.
fn field_mode(field: &Field) -> syn::Result<FieldMode> {
    let mut mode = FieldMode::Value;
    options(&field.attrs, |meta| {
        let next = if path_is_ident(&meta.path, "default") {
            FieldMode::Default
        } else if path_is_ident(&meta.path, "skip") {
            FieldMode::Skip
        } else {
            return Err(meta.error("expected draft field option `default` or `skip`"));
        };
        if mode == next {
            return Err(meta.error("duplicate draft field option"));
        }
        if mode != FieldMode::Value {
            return Err(meta.error("draft `default` and `skip` are mutually exclusive"));
        }
        mode = next;
        Ok(())
    })?;
    Ok(mode)
}

/// Forwards table identity and explicit NULL policies; ordinary fields copy SQL NULL.
fn table_options(input: &DeriveInput) -> syn::Result<TokenStream> {
    let mut table = None;
    let mut primary_key = None;
    let mut insert_default = false;
    let mut update_null = true;
    for attr in parse_attributes::<StructAttr>(&input.attrs)? {
        match attr.item {
            StructAttr::TableName(_, path) => {
                if table.replace(path).is_some() {
                    return Err(syn::Error::new(attr.ident_span, "expected one draft table"));
                }
            }
            StructAttr::PrimaryKey(_, names) => {
                primary_key = Some(quote!(#[diesel(primary_key(#names))]));
            }
            StructAttr::TreatNoneAsDefaultValue(_, value) => insert_default = value.value(),
            StructAttr::TreatNoneAsNull(_, value) => update_null = value.value(),
            _ => {}
        }
    }
    let table = table.ok_or_else(|| {
        syn::Error::new_spanned(
            &input.ident,
            "Draft requires an explicit `#[diesel(table_name = table)]`",
        )
    })?;
    Ok(quote! {
        #[diesel(table_name = #table, treat_none_as_default_value = #insert_default, treat_none_as_null = #update_null)]
        #primary_key
    })
}

/// Keeps only write mappings, rejecting combinations that could write a different value.
fn write_options(field: &Field, mode: FieldMode) -> syn::Result<TokenStream> {
    let mut attributes = Vec::new();
    let mut computed = false;
    let mut column_named = false;
    let mut embedded = false;
    for attr in parse_attributes::<FieldAttr>(&field.attrs)? {
        let option = match attr.item {
            FieldAttr::ColumnName(_, column) => {
                column_named = true;
                let ident = column.to_ident()?;
                quote!(column_name = #ident)
            }
            FieldAttr::Embed(key) => {
                embedded = true;
                quote!(#key)
            }
            FieldAttr::SkipInsertion(key) | FieldAttr::SkipUpdate(key) => quote!(#key),
            FieldAttr::SerializeAs(key, ty) => {
                if mode == FieldMode::Default {
                    return Err(syn::Error::new(
                        attr.ident_span,
                        "`serialize_as` cannot preserve omission for `draft(default)`; use a native Diesel codec or an explicit Insertable",
                    ));
                }
                quote!(#key = #ty)
            }
            FieldAttr::TreatNoneAsDefaultValue(key, value)
            | FieldAttr::TreatNoneAsNull(key, value) => {
                if mode == FieldMode::Default {
                    if (key == "treat_none_as_default_value") != value.value() {
                        return Err(syn::Error::new(
                            attr.ident_span,
                            "this Diesel NULL policy conflicts with `draft(default)`",
                        ));
                    }
                    continue;
                }
                quote!(#key = #value)
            }
            FieldAttr::SelectExpression(..) | FieldAttr::SelectExpressionType(..) => {
                computed = true;
                continue;
            }
            _ => continue,
        };
        attributes.push(quote!(#[diesel(#option)]));
    }
    if computed && !column_named {
        return Err(syn::Error::new_spanned(
            field,
            "a computed field requires `#[draft(skip)]` or an explicit writable `column_name`",
        ));
    }
    // Optional embedded groups delegate omission to the child's Diesel implementations.
    if mode == FieldMode::Default && !embedded {
        attributes.push(
            quote!(#[diesel(treat_none_as_default_value = true, treat_none_as_null = false)]),
        );
    }
    Ok(quote!(#(#attributes)*))
}

/// Emits the companion and an owned conversion without implementing the underlying SQL operations.
pub(crate) fn expand(input: &DeriveInput) -> syn::Result<TokenStream> {
    let Data::Struct(syn::DataStruct {
        fields: Fields::Named(fields),
        ..
    }) = &input.data
    else {
        return Err(syn::Error::new_spanned(
            &input.ident,
            "Draft requires a named-field struct",
        ));
    };
    let (name, changeset) = item_options(input)?;
    let table = table_options(input)?;
    let source = &input.ident;
    let vis = &input.vis;
    let arguments = state_paths::type_arguments(&input.generics);
    let source_type: Type = parse_quote!(#source #arguments);
    let generics = state_paths::source_generics(&input.generics, &source_type);
    let (impl_generics, _, where_clause) = generics.split_for_impl();
    let row = state_paths::fresh_binding(input, "__rca_draft_row");
    let mut declarations = Vec::new();
    let mut assignments = Vec::new();
    for field in &fields.named {
        let mode = field_mode(field)?;
        if mode == FieldMode::Skip {
            continue;
        }
        let ident = field.ident.as_ref().expect("named fields have identifiers");
        let field_vis = &field.vis;
        let mapping = write_options(field, mode)?;
        let docs = field
            .attrs
            .iter()
            .filter(|attr| path_is_ident(attr.path(), "doc"));
        let ty = state_paths::source_type(&field.ty, &source_type);
        let (ty, value) = if mode == FieldMode::Default {
            (
                quote!(::core::option::Option<#ty>),
                quote!(::core::option::Option::Some(#row.#ident)),
            )
        } else {
            (quote!(#ty), quote!(#row.#ident))
        };
        declarations.push(quote!(#(#docs)* #mapping #field_vis #ident: #ty));
        assignments.push(quote!(#ident: #value));
    }
    if declarations.is_empty() {
        return Err(syn::Error::new_spanned(
            source,
            "a draft needs a writable field; use Diesel's `default_values()` to insert only database defaults",
        ));
    }
    let diesel = if let Ok(facade) = crate_name("rca-sqlite") {
        let facade = MacroRoot::facade("rca-sqlite", Ok(facade))?;
        quote!(#facade::diesel)
    } else {
        // Standalone macro users may still supply Diesel directly.
        let fork = crate_name("rca-diesel");
        let is_fork = fork.is_ok();
        match fork.or_else(|_| crate_name("diesel")) {
            Ok(FoundCrate::Name(alias)) if !is_fork || alias != "rca_diesel" => {
                MacroRoot::external(&alias)?
            }
            Ok(_) => quote!(::diesel),
            Err(_) => {
                return Err(syn::Error::new_spanned(
                    source,
                    "Draft requires Diesel as a direct dependency when not using rca-sqlite",
                ));
            }
        }
    };
    let update = changeset.then(|| quote!(, #diesel::AsChangeset));
    let docs = format!("Editable values for [`{source}`].");
    Ok(quote! {
        #[doc = #docs]
        #[derive(#diesel::Insertable #update)]
        #table
        #vis struct #name #generics #where_clause { #(#declarations,)* }

        impl #impl_generics ::core::convert::From<#source_type> for #name #arguments #where_clause {
            fn from(#row: #source_type) -> Self {
                Self { #(#assignments,)* }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_ambiguous_or_missing_draft_settings_before_emitting_writes() {
        for (options, expected) in [
            ("#[draft(name = Editor)]", "table_name"),
            ("#[diesel(table_name = cards)]", "DraftName"),
            (
                "#[draft(name = Editor, name = Other)]",
                "duplicate draft name",
            ),
            (
                "#[draft(name = Editor, changeset, changeset)]",
                "duplicate draft changeset",
            ),
            ("#[draft(name = Card)]", "different names"),
            ("#[draft(name = Editor, skip)]", "item option"),
            (
                "#[draft(name = Editor)] #[diesel(table_name = cards)] #[diesel(table_name = lists)]",
                "expected one draft table",
            ),
        ] {
            let input =
                syn::parse_str(&format!("{options} struct Card {{ title: String }}")).unwrap();
            let error = expand(&input).unwrap_err();
            assert!(error.to_string().contains(expected), "{options}: {error}");
        }
    }

    #[test]
    fn rejects_inconsistent_null_policies_and_implicit_computed_writes() {
        for (options, expected) in [
            ("#[draft(default, skip)]", "mutually exclusive"),
            ("#[draft(default, default)]", "duplicate draft field option"),
            ("#[draft(changeset)]", "field option"),
            ("#[draft()]", "expected a draft option"),
            ("#[draft(skip)]", "default_values()"),
            (
                "#[draft(default)] #[diesel(treat_none_as_default_value = false)]",
                "NULL policy",
            ),
            (
                "#[draft(default)] #[diesel(treat_none_as_null = true)]",
                "NULL policy",
            ),
            (
                "#[draft(default)] #[diesel(serialize_as = String)]",
                "native Diesel codec",
            ),
            (
                "#[diesel(select_expression = cards::title.is_not_null())]",
                "computed field",
            ),
        ] {
            let input = syn::parse_str(&format!(
                "#[draft(name = Editor)] #[diesel(table_name = cards)] struct Card {{ {options} title: String }}"
            )).unwrap();
            let error = expand(&input).unwrap_err();
            assert!(error.to_string().contains(expected), "{options}: {error}");
        }
    }
}
