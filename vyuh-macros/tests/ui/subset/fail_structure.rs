#[vyuh::subset(Unknown(titel))]
struct Note {
    title: String,
    body: String,
}

#[vyuh::subset(Repeated(id, id, other))]
struct Duplicate {
    id: i64,
}

#[vyuh::subset(Empty())]
struct NoFields {
    id: i64,
}

#[vyuh::subset(Same(id))]
struct Same {
    id: i64,
}

#[vyuh::subset(GenericSubset(value))]
struct Generic<T> {
    value: T,
}

#[vyuh::subset(TupleSubset(value))]
struct Tuple(i64);

#[vyuh::subset(UnitSubset(value))]
struct Unit;

#[vyuh::subset(EnumSubset(value))]
enum Enum {
    Value,
}

#[vyuh::subset(RecursiveSubset(next))]
struct Recursive {
    next: Option<Box<Self>>,
}

fn main() {}
