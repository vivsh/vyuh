use quote::quote;

use super::*;

#[test]
fn expansion_matches_handwritten() -> Result<()> {
    let source = quote! {
        #[derive(Debug, Clone)]
        #[table(name = "notes")]
        pub(crate) struct Note {
            pub id: i64,
            /// Title for display.
            #[column(name = "display_title")]
            pub(crate) title: String,
            body: String,
        }
    };
    let expanded = expand_subset(quote!(Summary(title, id)), source.clone())?;
    let expected = quote! {
        #source
        #[derive(Debug, Clone)]
        pub(crate) struct Summary {
            /// Title for display.
            #[column(name = "display_title")]
            pub(crate) title: String,
            pub id: i64
        }
    };
    assert_eq!(expanded.to_string(), expected.to_string());
    Ok(())
}

#[test]
fn overrides_and_gates() -> Result<()> {
    let source = quote! {
        #[cfg(feature = "base")]
        #[cfg_attr(all(), cfg_attr(any(), cfg(any()), derive(Clone)), derive(Debug), serde(rename_all = "camelCase"))]
        #[derive(Copy)]
        struct Note {
            #[cfg_attr(any(), serde(skip_serializing))]
            title: String,
        }
    };
    let expanded = expand_subset(
        quote!(Summary(title), derive(), #[repr(transparent)]),
        source.clone(),
    )?;
    let expected = quote! {
        #source
        #[cfg(feature = "base")]
        #[cfg_attr(all(), cfg_attr(any(), cfg(any())))]
        #[repr(transparent)]
        struct Summary {
            #[cfg_attr(any(), serde(skip_serializing))]
            title: String
        }
    };
    assert_eq!(expanded.to_string(), expected.to_string());
    let inherited = expand_subset(quote!(Summary(title)), source.clone())?;
    let expected = quote! {
        #source
        #[cfg(feature = "base")]
        #[cfg_attr(all(), cfg_attr(any(), cfg(any()), derive(Clone)), derive(Debug))]
        #[derive(Copy)]
        struct Summary {
            #[cfg_attr(any(), serde(skip_serializing))]
            title: String
        }
    };
    assert_eq!(inherited.to_string(), expected.to_string());
    Ok(())
}

#[test]
fn field_suggestions() {
    for (left, right) in [
        ("titel", "title"),
        ("tite", "title"),
        ("ttitle", "title"),
        ("títle", "title"),
    ] {
        assert!(similar(left, right));
        assert!(similar(right, left));
    }
    assert!(!similar("title", "title"));
    assert!(!similar("titel", "body"));
    let source = quote!(
        struct Source {
            cat: i64,
            bat: i64,
        }
    );
    let error = expand_subset(quote!(Summary(hat)), source).err();
    assert_eq!(
        error.map(|e| e.to_string()).as_deref(),
        Some("field `hat` does not exist in `Source`")
    );
}

#[test]
fn rejects_multiple_field_errors() {
    let source = quote!(
        struct Source {
            title: String,
            r#type: String,
        }
    );
    let result = expand(quote!(Summary(title, title, titel, body, r#type)), source);
    let output = result.to_string();
    assert!(output.contains("field `title` is selected more than once"));
    assert!(output.contains("did you mean `title`?"));
    assert!(output.contains("field `body` does not exist"));
    assert!(!output.contains("struct Summary"));
}
