/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for graphql_reserved_root_field_record"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE record SCHEMAFULL;
DEFINE FIELD a ON record TYPE string;
CREATE record:x SET a = 'a';
