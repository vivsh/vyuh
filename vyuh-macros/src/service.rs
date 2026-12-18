use proc_macro::TokenStream;
use quote::quote;
use syn::{
    Ident, ItemStruct, Path, Token, parenthesized, parse::ParseStream, parse_macro_input,
    punctuated::Punctuated,
};

pub(crate) fn parse_service(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as syn::ItemFn);

    let fn_name = &input.sig.ident;

    let bundle_part_fn_name =
        syn::Ident::new(&format!("__bundle_part_{}", fn_name), fn_name.span());

    quote! {
        #input

        #[allow(non_snake_case)]
        #[doc(hidden)]
        fn #bundle_part_fn_name() -> ::vyuh::bundles::BundlePart {
            ::vyuh::bundles::service(#fn_name)
        }

    }
    .into()
}

/// Parses the optional list of facade trait paths without introducing a configuration type.
fn parse_facades(input: ParseStream<'_>) -> syn::Result<Vec<Path>> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let option: Ident = input.parse()?;
    if option != "expose" {
        return Err(syn::Error::new(
            option.span(),
            "expected expose(Trait, ...)",
        ));
    }
    let content;
    parenthesized!(content in input);
    let paths = Punctuated::<Path, Token![,]>::parse_terminated(&content)?;
    if paths.is_empty() {
        return Err(content.error("expose requires at least one trait path"));
    }
    if !input.is_empty() {
        return Err(input.error("unexpected service declaration argument"));
    }
    Ok(paths.into_iter().collect())
}

/// Expands a service declaration into the ordinary public Service trait implementation.
pub(crate) fn parse_declaration(attr: TokenStream, item: TokenStream) -> TokenStream {
    use syn::parse::Parser as _;
    let facades = match parse_facades.parse(attr) {
        Ok(facades) => facades,
        Err(error) => return error.into_compile_error().into(),
    };
    let input = parse_macro_input!(item as ItemStruct);
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    let cfg = input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("cfg"));
    let expose = (!facades.is_empty()).then(|| quote! {
        fn expose(exposer: &mut ::vyuh::services::ServiceExposer<Self>) -> ::core::result::Result<(), ::vyuh::services::ServiceError> {
            #(exposer.expose(|service| service as ::std::sync::Arc<dyn #facades>)?;)*
            ::core::result::Result::Ok(())
        }
    });
    quote! {
        #input
        #(#cfg)*
        impl #impl_generics ::vyuh::services::Service for #name #ty_generics #where_clause {
            #expose
        }
    }
    .into()
}
