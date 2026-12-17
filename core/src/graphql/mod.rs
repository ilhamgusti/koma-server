#[macro_use]
mod macros;

pub mod api_category;
pub mod api_jobs;
pub mod api_manga;
pub mod api_source;
pub mod api_track;
pub mod api_user;
pub mod auth;
pub mod context;
pub mod cursor;
pub mod directives;
pub mod duration;
mod errors;
pub use errors::Error;
pub mod filter;
pub mod first_row_per_partition;
pub mod http;
pub mod in_ids;
pub mod kotlin_directives;
pub mod loaders;
pub mod long_as_string;
pub mod node_list;
pub mod order_by;
pub mod query_results;
pub mod schema;
pub mod types;
pub mod upload;
pub mod ws;

#[cfg(test)]
mod foundation_tests;
#[cfg(test)]
mod introspection_parity_tests;
#[cfg(test)]
mod schema_metadata_tests;
#[cfg(test)]
mod sql_plan_tests;
#[cfg(test)]
mod transport_tests;
#[cfg(test)]
mod types_loaders_tests;

#[cfg(test)]
mod tests {
    use async_graphql::{
        Context, EmptyMutation, EmptySubscription, InputType, Object, ScalarType, Schema, Value,
    };

    use super::auth::{UserPermission, UserRole, UserType};
    use super::cursor::Cursor;
    use super::directives::{RequireAuth, RequirePermissions, RequirePermissionsDirective};
    use super::duration::Duration;
    use super::long_as_string::LongString;
    use super::node_list::PageInfo;
    use super::order_by::{SortOrder, cursor_key_value, cursor_key_value_escaped, maybe_swap};
    use super::upload::Upload;

    const EXPECTED: &str = include_str!("../../tests/fixtures/graphql/gen/expected.txt");

    fn records(kind: &str) -> impl Iterator<Item = Vec<&'static str>> {
        let kind = kind.to_owned();
        EXPECTED
            .lines()
            .map(|line| line.split('|').collect::<Vec<_>>())
            .filter(move |fields| fields.first().is_some_and(|first| *first == kind.as_str()))
    }

    fn assert_text<T: std::fmt::Display, E: std::fmt::Debug>(
        result: Result<T, E>,
        status: &str,
        expected: &str,
    ) {
        if status == "OK" {
            assert_eq!(result.map(|value| value.to_string()).unwrap(), expected);
        } else {
            assert!(result.is_err());
        }
    }

    fn sort_order(name: &str) -> SortOrder {
        match name {
            "ASC" => SortOrder::Asc,
            "DESC" => SortOrder::Desc,
            "ASC_NULLS_FIRST" => SortOrder::AscNullsFirst,
            "DESC_NULLS_FIRST" => SortOrder::DescNullsFirst,
            "ASC_NULLS_LAST" => SortOrder::AscNullsLast,
            "DESC_NULLS_LAST" => SortOrder::DescNullsLast,
            other => panic!("unknown SortOrder {other}"),
        }
    }

    fn sort_order_name(sort: SortOrder) -> &'static str {
        match sort {
            SortOrder::Asc => "ASC",
            SortOrder::Desc => "DESC",
            SortOrder::AscNullsFirst => "ASC_NULLS_FIRST",
            SortOrder::DescNullsFirst => "DESC_NULLS_FIRST",
            SortOrder::AscNullsLast => "ASC_NULLS_LAST",
            SortOrder::DescNullsLast => "DESC_NULLS_LAST",
        }
    }

    #[test]
    fn duration_parse_matches_original() {
        for fields in records("duration.parse") {
            let result = Duration::parse(fields[1]).map(Duration::to_iso_string);
            assert_text(result, fields[2], fields[3]);
        }
    }

    #[test]
    fn duration_serialize_matches_original() {
        for fields in records("duration.serialize") {
            if fields[2] == "ERR" {
                continue;
            }
            let result = Duration::parse(fields[1]).map(Duration::to_iso_string);
            assert_text(result, fields[2], fields[3]);
        }
        for fields in records("duration.iso") {
            let result = Duration::parse(fields[1]).map(Duration::to_iso_string);
            assert_text(result, fields[2], fields[3]);
        }
        assert!(<Duration as ScalarType>::parse(Value::Number(5.into())).is_err());
        assert!(<Duration as ScalarType>::parse(Value::Boolean(true)).is_err());
    }

    #[test]
    fn long_string_matches_original() {
        for fields in records("long.parse") {
            let result = <LongString as ScalarType>::parse(Value::String(fields[1].to_owned()))
                .map(|value| value.value());
            assert_text(result, fields[2], fields[3]);
        }
        for fields in records("long.serialize") {
            let Ok(value) = fields[1].parse::<i64>() else {
                continue;
            };
            let serialized = <LongString as ScalarType>::to_value(&LongString::new(value));
            assert_text(
                Ok::<_, ()>(serialized.to_string().trim_matches('"')),
                fields[2],
                fields[3],
            );
        }
        assert!(<LongString as ScalarType>::parse(Value::Number(5.into())).is_err());
    }

    #[test]
    fn cursor_matches_original() {
        for fields in records("cursor.parse") {
            let result = <Cursor as ScalarType>::parse(Value::String(fields[1].to_owned()))
                .map(|cursor| cursor.0);
            assert_text(result, fields[2], fields[3]);
        }
        for fields in records("cursor.literal") {
            let result = <Cursor as ScalarType>::parse(Value::String(fields[1].to_owned()))
                .map(|cursor| cursor.0);
            assert_text(result, fields[2], fields[3]);
        }
        for fields in records("cursor.serialize") {
            let Some(inner) = fields[1]
                .strip_prefix("Cursor(value=")
                .and_then(|rest| rest.strip_suffix(')'))
            else {
                continue;
            };
            let cursor = Cursor::new(inner);
            let serialized = <Cursor as ScalarType>::to_value(&cursor);
            assert_text(
                Ok::<_, ()>(serialized.to_string().trim_matches('"')),
                fields[2],
                fields[3],
            );
        }
        assert!(<Cursor as ScalarType>::parse(Value::Number(5.into())).is_err());
    }

    #[test]
    fn cursor_split_matches_original() {
        for fields in records("dash") {
            let cursor = Cursor::new(fields[1]);
            let (key, value) = cursor_key_value(&cursor);
            assert_eq!((key, value), (fields[3], fields[4]));
        }
        for fields in records("escaped") {
            let cursor = Cursor::new(fields[1]);
            let (key, value) = cursor_key_value_escaped(&cursor);
            assert_eq!((key, value), (fields[3], fields[4]));
        }
    }

    #[test]
    fn sort_order_matches_original() {
        for fields in records("reversed") {
            assert_eq!(sort_order_name(sort_order(fields[1]).reversed()), fields[3]);
        }
        for fields in records("maybeSwapNull") {
            let sort = (fields[1] != "null").then(|| sort_order(fields[1]));
            assert_eq!(sort_order_name(maybe_swap(sort, None::<&i32>)), fields[3]);
        }
        for fields in records("maybeSwapValue") {
            let sort = (fields[1] != "null").then(|| sort_order(fields[1]));
            assert_eq!(sort_order_name(maybe_swap(sort, Some(&1))), fields[3]);
        }
    }

    #[test]
    fn invalid_inputs_match_original() {
        for fields in records("cursor.parseValue") {
            assert!(<Cursor as ScalarType>::parse(Value::Number(5.into())).is_err());
            assert_eq!(fields[2], "ERR");
        }
        for fields in records("cursor.parseLiteral") {
            assert!(<Cursor as ScalarType>::parse(Value::Number(5.into())).is_err());
            assert_eq!(fields[2], "ERR");
        }
        for fields in records("long.parseValue") {
            assert!(<LongString as ScalarType>::parse(Value::Number(5.into())).is_err());
            assert_eq!(fields[2], "ERR");
        }
        for fields in records("long.parseLiteral") {
            assert!(<LongString as ScalarType>::parse(Value::Number(5.into())).is_err());
            assert_eq!(fields[2], "ERR");
        }
        for fields in records("duration.parseValue") {
            assert!(<Duration as ScalarType>::parse(Value::Number(5.into())).is_err());
            assert_eq!(fields[2], "ERR");
        }
        for fields in records("upload.parseValue") {
            assert!(
                <Upload as InputType>::parse(Some(Value::String(fields[1].to_owned()))).is_err()
            );
            assert_eq!(fields[2], "ERR");
        }
    }

    struct TestQuery;

    #[Object]
    impl TestQuery {
        async fn cursor(&self) -> Cursor {
            Cursor::new("1-héllo 🎉")
        }

        async fn long_string(&self) -> LongString {
            LongString::new(-42)
        }

        async fn duration(&self) -> Duration {
            Duration::parse("PT90M").unwrap()
        }

        async fn page_info(&self) -> PageInfo {
            PageInfo {
                end_cursor: None,
                has_next_page: true,
                has_previous_page: false,
                start_cursor: None,
            }
        }

        async fn sorted(&self, order: Option<SortOrder>) -> i32 {
            let _ = order;
            3
        }

        #[graphql(guard = "RequireAuth", directive = RequireAuth::apply())]
        async fn secured(&self, _context: &Context<'_>) -> i32 {
            1
        }

        #[graphql(
            guard = "RequirePermissions::new(&[UserPermission::ManageUsers])",
            directive = RequirePermissionsDirective::apply(&[UserPermission::ManageUsers])
        )]
        async fn secured_permission(&self, _context: &Context<'_>) -> i32 {
            2
        }
    }

    struct TestMutation;

    #[Object]
    impl TestMutation {
        async fn upload(&self, file: Upload) -> bool {
            let _ = file;
            true
        }
    }

    #[test]
    fn schema_names_and_descriptions_match_introspection() {
        let schema = Schema::build(TestQuery, TestMutation, EmptySubscription).finish();
        let sdl = schema.sdl();
        assert!(sdl.contains("scalar Cursor"));
        assert!(
            sdl.contains("A location in a connection that can be used for resuming pagination.")
        );
        assert!(sdl.contains("A 64-bit signed integer as a String"));
        assert!(sdl.contains("An ISO-8601 encoded duration string"));
        assert!(sdl.contains("A file part in a multipart request"));
        assert!(sdl.contains("When paginating forwards, the cursor to continue."));
        assert!(sdl.contains("When paginating backwards, are there more items?"));
        assert!(sdl.contains("directive @requireAuth on OBJECT | FIELD_DEFINITION"));
        assert!(sdl.contains("Requires user authentication"));
        assert!(sdl.contains("directive @requirePermissions(permission: [UserPermission!]!) on OBJECT | FIELD_DEFINITION"));
        assert!(sdl.contains("Requires the user to have all of the given permissions"));
        let end = sdl.find("endCursor").unwrap();
        let has_next = sdl.find("hasNextPage").unwrap();
        let has_previous = sdl.find("hasPreviousPage").unwrap();
        let start = sdl.find("startCursor").unwrap();
        assert!(end < has_next && has_next < has_previous && has_previous < start);
        assert!(sdl.contains("enum SortOrder"));
        let orders = [
            "ASC",
            "DESC",
            "ASC_NULLS_FIRST",
            "DESC_NULLS_FIRST",
            "ASC_NULLS_LAST",
            "DESC_NULLS_LAST",
        ];
        let positions: Vec<usize> = orders
            .iter()
            .map(|order| sdl.find(&format!("\t{order}")).unwrap())
            .collect();
        assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(sdl.contains("enum UserPermission"));
        assert!(sdl.find("INSTALL_EXTENSIONS").unwrap() < sdl.find("MANAGE_CACHE").unwrap());
    }

    #[tokio::test]
    async fn require_auth_matches_original() {
        let visitor = Schema::build(TestQuery, EmptyMutation, EmptySubscription)
            .data(UserType::Visitor)
            .finish();
        let response = visitor.execute("{ secured }").await;
        assert_eq!(
            response.errors[0].message,
            crate::graphql::auth::UNAUTHORIZED_MESSAGE
        );

        let admin = Schema::build(TestQuery, EmptyMutation, EmptySubscription)
            .data(UserType::Admin {
                id: 1,
                roles: vec![UserRole::Admin],
            })
            .finish();
        let response = admin.execute("{ secured }").await;
        assert_eq!(response.errors.len(), 0);

        let missing = Schema::build(TestQuery, EmptyMutation, EmptySubscription).finish();
        let response = missing.execute("{ secured }").await;
        assert_eq!(response.errors[0].message, "Missing attribute user");
    }

    #[tokio::test]
    async fn require_permissions_matches_original() {
        let schema_for = |user: UserType| {
            Schema::build(TestQuery, EmptyMutation, EmptySubscription)
                .data(user)
                .finish()
        };

        let admin = schema_for(UserType::Admin {
            id: 1,
            roles: vec![UserRole::Admin],
        });
        assert_eq!(admin.execute("{ securedPermission }").await.errors.len(), 0);

        let allowed = schema_for(UserType::User {
            id: 2,
            permissions: vec![UserPermission::ManageUsers],
            roles: vec![UserRole::User],
        });
        assert_eq!(
            allowed.execute("{ securedPermission }").await.errors.len(),
            0
        );

        let denied = schema_for(UserType::User {
            id: 3,
            permissions: vec![UserPermission::DownloadChapters],
            roles: vec![UserRole::User],
        });
        assert_eq!(
            denied.execute("{ securedPermission }").await.errors[0].message,
            "Forbidden"
        );

        let visitor = schema_for(UserType::Visitor);
        assert_eq!(
            visitor.execute("{ securedPermission }").await.errors[0].message,
            crate::graphql::auth::UNAUTHORIZED_MESSAGE
        );
    }
}
