/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for graphql_duplicate_field_alias"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE t SCHEMAFULL;
DEFINE FIELD one ON t TYPE string GRAPHQL_ALIAS 'dup';
DEFINE FIELD two ON t TYPE string GRAPHQL_ALIAS 'dup';
DEFINE FIELD three ON t TYPE string;
CREATE t:x SET one = '1', two = '2', three = '3';
