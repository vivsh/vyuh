use vyuh::{prelude::*, services::Service};

mod interfaces {
    pub trait Value<T>: Send + Sync {}
}

#[services::service(expose(interfaces::Value<T>))]
struct Generic<T>(T)
where
    T: Send + Sync + 'static;

impl<T: Send + Sync> interfaces::Value<T> for Generic<T> {}

// Both conditional forms must suppress the generated impl along with the struct.
#[services::service]
#[cfg(any())]
struct Disabled(UnknownType);

#[services::service]
#[cfg_attr(all(), cfg(any()))]
struct ConditionallyDisabled(UnknownType);

#[services::service]
#[cfg_attr(all(), derive(Default))]
struct DefaultService {
    _value: usize,
}

/// The macro preserves generic bounds, qualified facade paths and conditional attributes.
#[test]
fn declaration_api() {
    fn assert_service<T: Service>() {}
    assert_service::<Generic<u64>>();
    assert_service::<DefaultService>();
    let _ = bundles::service(|| async { Generic(8_u64) });
    let _ = bundles::service(|| async { Ok(DefaultService::default()) });
}
