#[vyuh::subset(Missing, derive(Debug))]
struct MissingFields {
    id: i64,
}

#[vyuh::subset(Unknown(id), ignored)]
struct UnknownOption {
    id: i64,
}

#[vyuh::subset(Repeated(id), derive(Clone), derive(Debug))]
struct RepeatedDerive {
    id: i64,
}

#[vyuh::subset(Raw(id), #[derive(Debug)])]
struct RawDerive {
    id: i64,
}

#[vyuh::subset(Malformed(id, 42))]
struct MalformedField {
    id: i64,
}

fn main() {}
