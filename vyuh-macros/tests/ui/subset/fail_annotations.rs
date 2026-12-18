#[vyuh::subset(NoSerde(name), derive(Debug))]
#[derive(serde::Serialize)]
struct WithSerde {
    #[serde(rename = "displayName")]
    name: String,
}

#[vyuh::subset(NoClone(id), derive())]
#[derive(Clone)]
struct Source {
    id: i64,
}

fn main() {
    let _ = NoClone { id: 1 }.clone();
}
