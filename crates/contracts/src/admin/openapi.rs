use utoipa::{
    PartialSchema,
    openapi::{ObjectBuilder, OneOfBuilder, RefOr, Schema, schema::Type},
};

pub(super) fn response<T: PartialSchema>() -> RefOr<Schema> {
    let mut schema = T::schema();
    if let RefOr::T(Schema::Object(object)) = &mut schema {
        object.additional_properties = None;
    }
    schema
}

pub(super) fn nullable_response<T: PartialSchema>() -> RefOr<Schema> {
    OneOfBuilder::new()
        .item(response::<T>())
        .item(ObjectBuilder::new().schema_type(Type::Null))
        .into()
}
