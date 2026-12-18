use std::{collections::BTreeSet, iter};

use proc_macro2::{TokenStream, TokenTree};
use quote::{ToTokens, quote};
use syn::{
    Attribute, Error, Field, Fields, Ident, Item, ItemStruct, Meta, Path, Result, Token,
    ext::IdentExt,
    parenthesized,
    parse::{Parse, ParseStream},
    punctuated::Punctuated,
};

struct SubsetSpec {
    name: Ident,
    fields: Vec<Ident>,
    derives: Option<Vec<Path>>,
    attrs: Vec<Attribute>,
}

impl Parse for SubsetSpec {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let name: Ident = input.parse()?;
        if !input.peek(syn::token::Paren) {
            return Err(input.error("expected fields in parentheses: Subset(field, ...)"));
        }
        let fields;
        parenthesized!(fields in input);
        let selected = Punctuated::<Ident, Token![,]>::parse_terminated(&fields)?;
        if selected.is_empty() {
            return Err(Error::new(
                name.span(),
                "a subset must select at least one field",
            ));
        }
        let mut spec = Self {
            name,
            fields: selected.into_iter().collect(),
            derives: None,
            attrs: Vec::new(),
        };
        while !input.is_empty() {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                break;
            }
            spec.parse_option(input)?;
        }
        Ok(spec)
    }
}

impl SubsetSpec {
    fn parse_option(&mut self, input: ParseStream<'_>) -> Result<()> {
        if input.peek(Token![#]) {
            for attr in input.call(Attribute::parse_outer)? {
                if attr.path().is_ident("derive") {
                    return Err(Error::new_spanned(
                        attr,
                        "specify subset derives with derive(...), not #[derive(...)]",
                    ));
                }
                self.attrs.push(attr);
            }
            return Ok(());
        }
        let option: Ident = input.parse()?;
        if option != "derive" {
            return Err(Error::new(
                option.span(),
                "expected derive(...) or an attribute #[...]",
            ));
        }
        if self.derives.is_some() {
            return Err(Error::new(
                option.span(),
                "subset derives are specified more than once",
            ));
        }
        let content;
        parenthesized!(content in input);
        self.derives = Some(
            Punctuated::<Path, Token![,]>::parse_terminated(&content)?
                .into_iter()
                .collect(),
        );
        Ok(())
    }
}

pub(crate) fn expand(args: TokenStream, input: TokenStream) -> TokenStream {
    expand_subset(args, input).unwrap_or_else(Error::into_compile_error)
}

fn expand_subset(args: TokenStream, input: TokenStream) -> Result<TokenStream> {
    let spec: SubsetSpec = syn::parse2(args)?;
    let item: Item = syn::parse2(input)?;
    let Item::Struct(source) = item else {
        return Err(Error::new_spanned(
            item,
            "subset requires a named-field struct",
        ));
    };
    let fields = select_fields(&source, &spec)?;
    let attrs = source_attrs(&source.attrs, spec.derives.is_none())?;
    let derives = spec
        .derives
        .filter(|paths| !paths.is_empty())
        .map(|paths| quote!(#[derive(#(#paths),*)]));
    let name = &spec.name;
    let visibility = &source.vis;
    let explicit_attrs = &spec.attrs;
    Ok(quote! {
        #source

        #(#attrs)*
        #derives
        #(#explicit_attrs)*
        #visibility struct #name {
            #(#fields),*
        }
    })
}

fn select_fields<'a>(source: &'a ItemStruct, spec: &SubsetSpec) -> Result<Vec<&'a Field>> {
    let Fields::Named(named) = &source.fields else {
        return Err(Error::new(
            source.ident.span(),
            "subset requires a named-field struct",
        ));
    };
    if !source.generics.params.is_empty() || source.generics.where_clause.is_some() {
        return Err(Error::new_spanned(
            &source.generics,
            "subset does not support generic structs",
        ));
    }
    if spec.name.unraw() == source.ident.unraw() {
        return Err(Error::new(
            spec.name.span(),
            "subset name must differ from its source struct",
        ));
    }

    let mut seen = BTreeSet::new();
    let mut selected = Vec::with_capacity(spec.fields.len());
    let mut errors: Option<Error> = None;
    for name in &spec.fields {
        let result = if seen.insert(name.unraw().to_string()) {
            find_field(source, &named.named, name)
        } else {
            Err(Error::new(
                name.span(),
                format!("field `{name}` is selected more than once"),
            ))
        };
        match result {
            Ok(field) => selected.push(field),
            Err(error) => match &mut errors {
                Some(errors) => errors.combine(error),
                None => errors = Some(error),
            },
        }
    }
    match errors {
        Some(errors) => Err(errors),
        None => Ok(selected),
    }
}

fn find_field<'a>(
    source: &ItemStruct,
    fields: &'a Punctuated<Field, Token![,]>,
    name: &Ident,
) -> Result<&'a Field> {
    let Some(field) = fields.iter().find(|field| {
        field
            .ident
            .as_ref()
            .is_some_and(|ident| ident.unraw() == name.unraw())
    }) else {
        let mut message = format!("field `{name}` does not exist in `{}`", source.ident);
        if let Some(suggestion) = suggest_field(fields, name) {
            message.push_str(&format!("; did you mean `{suggestion}`?"));
        }
        return Err(Error::new(name.span(), message));
    };
    if contains_self(field.ty.to_token_stream()) {
        return Err(Error::new_spanned(
            &field.ty,
            format!(
                "field `{name}` uses `Self`; copying it would change the type in the subset; use the source struct's name instead"
            ),
        ));
    }
    Ok(field)
}

/// Preserve cfg gates and, when requested, derives even if nested in cfg_attr.
/// Other container attributes must be declared explicitly on the new type.
fn source_attrs(attrs: &[Attribute], inherit_derives: bool) -> Result<Vec<TokenStream>> {
    let mut inherited = Vec::new();
    for attr in attrs {
        if let Some(meta) = inherit_meta(&attr.meta, inherit_derives)? {
            inherited.push(quote!(#[#meta]));
        }
    }
    Ok(inherited)
}

fn inherit_meta(meta: &Meta, inherit_derives: bool) -> Result<Option<Meta>> {
    let path = meta.path();
    if path.is_ident("cfg") || (inherit_derives && path.is_ident("derive")) {
        return Ok(Some(meta.clone()));
    }
    if !path.is_ident("cfg_attr") {
        return Ok(None);
    }
    let list = meta.require_list()?;
    let mut args = list
        .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?
        .into_iter();
    let condition = args
        .next()
        .ok_or_else(|| Error::new_spanned(list, "expected a cfg_attr condition"))?;
    let mut nested = Vec::new();
    for arg in args {
        if let Some(attr) = inherit_meta(&arg, inherit_derives)? {
            nested.push(attr);
        }
    }
    if nested.is_empty() {
        return Ok(None);
    }
    let mut list = list.clone();
    list.tokens = quote!(#condition, #(#nested),*);
    Ok(Some(Meta::List(list)))
}

fn contains_self(tokens: TokenStream) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(ident) => ident == "Self",
        TokenTree::Group(group) => contains_self(group.stream()),
        _ => false,
    })
}

/// Suggest only an unambiguous nearby spelling, including adjacent transposition.
fn suggest_field<'a>(fields: &'a Punctuated<Field, Token![,]>, name: &Ident) -> Option<&'a Ident> {
    let name = name.unraw().to_string();
    let mut candidates = fields
        .iter()
        .filter_map(|field| field.ident.as_ref())
        .filter(|ident| similar(&name, &ident.unraw().to_string()));
    let candidate = candidates.next()?;
    candidates.next().is_none().then_some(candidate)
}

fn similar(left: &str, right: &str) -> bool {
    let mut left = left.chars().peekable();
    let mut right = right.chars().peekable();
    while left.peek().is_some() && left.peek() == right.peek() {
        left.next();
        right.next();
    }
    match (left.next(), right.next()) {
        (Some(a), Some(b)) => {
            left.clone().eq(right.clone())
                || left.clone().eq(iter::once(b).chain(right.clone()))
                || right.clone().eq(iter::once(a).chain(left.clone()))
                || (left.next() == Some(b) && right.next() == Some(a) && left.eq(right))
        }
        (Some(_), None) => left.next().is_none(),
        (None, Some(_)) => right.next().is_none(),
        (None, None) => false,
    }
}

#[cfg(test)]
#[path = "tests/subset.rs"]
mod tests;
