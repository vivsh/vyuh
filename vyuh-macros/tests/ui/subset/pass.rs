use serde::Serialize;

mod model {
    #[vyuh::subset(Row(id, name), derive(Debug, serde::Serialize), #[serde(rename_all = "camelCase")])]
    #[vyuh::subset(Plain(id), derive())]
    #[derive(Clone)]
    pub struct Source {
        pub id: i64,
        pub name: String,
        other: Vec<String>,
    }
}

#[vyuh::subset(Inherited(name))]
#[derive(Clone, Serialize)]
struct Source {
    #[serde(rename = "displayName")]
    name: String,
    secret: String,
}

fn main() {
    let row = model::Row {
        id: 1,
        name: "hello".into(),
    };
    let _ = format!("{row:?}");
    let plain = model::Plain { id: 1 };
    assert_eq!(plain.id, 1);
    let inherited = Inherited { name: row.name }.clone();
    assert_eq!(inherited.name, "hello");
}
