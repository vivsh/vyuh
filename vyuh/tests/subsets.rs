use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use vyuh::Validate;

#[vyuh::subset(Summary(title, private_hint, created_at), #[serde(rename_all = "camelCase")])]
#[vyuh::subset(Title(title), derive(Serialize, vyuh::Validate))]
#[vyuh::subset(Plain(created_at), derive())]
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(rename_all = "camelCase")]
struct Note {
    /// Display title.
    #[validate(min_length = 3)]
    title: String,
    #[serde(skip_serializing)]
    private_hint: Option<String>,
    created_at: i64,
    body: String,
}

/// Field restrictions, schema docs, derives, and explicit container options survive expansion.
#[test]
fn annotations_and_derives() -> Result<(), serde_json::Error> {
    let note = Note {
        title: "hello".into(),
        private_hint: Some("hidden".into()),
        created_at: 1,
        body: "body".into(),
    };
    let summary = Summary {
        title: note.title.clone(),
        private_hint: note.private_hint.clone(),
        created_at: note.created_at,
    };
    let json = serde_json::to_value(summary.clone())?;
    assert_eq!(json, serde_json::json!({"title": "hello", "createdAt": 1}));
    let decoded: Summary = serde_json::from_value(json)?;
    assert!(decoded.private_hint.is_none());
    assert!(decoded.validate().is_ok());
    let schema = serde_json::to_value(schemars::schema_for!(Summary))?;
    assert_eq!(
        schema
            .pointer("/properties/title/description")
            .and_then(|v| v.as_str()),
        Some("Display title.")
    );
    assert!(schema.pointer("/properties/body").is_none());
    assert!(schema.pointer("/properties/createdAt").is_some());
    assert!(Title { title: "x".into() }.validate().is_err());
    assert_eq!(Plain { created_at: 2 }.created_at, 2);
    assert_eq!(
        serde_json::to_value(note)?
            .get("body")
            .and_then(|v| v.as_str()),
        Some("body")
    );
    Ok(())
}

mod conditional {
    #[vyuh::subset(DisabledRow(does_not_exist))]
    #[cfg(any())]
    struct Disabled {
        field: UnknownType,
    }

    #[vyuh::subset(AlsoDisabledRow(field))]
    #[cfg_attr(all(), cfg(any()))]
    struct AlsoDisabled {
        field: UnknownType,
    }

    #[vyuh::subset(Row(r#type, optional, enabled))]
    #[vyuh::subset(NoDerives(r#type), derive())]
    #[cfg_attr(all(), derive(Clone))]
    pub(super) struct Source {
        pub(super) r#type: Vec<String>,
        #[cfg(any())]
        optional: UnknownType,
        #[cfg_attr(all(), cfg(all()))]
        pub(super) enabled: bool,
    }
}

/// Disabled fields and containers cannot leave dangling generated declarations.
#[test]
fn conditional_and_visibility() {
    let source = conditional::Source {
        r#type: vec!["note".into()],
        enabled: true,
    };
    let row = conditional::Row {
        r#type: source.r#type,
        enabled: source.enabled,
    };
    let clone = row.clone();
    assert_eq!(clone.r#type, vec!["note"]);
    assert!(clone.enabled);
    let plain = conditional::NoDerives { r#type: vec![] };
    assert!(plain.r#type.is_empty());
}
