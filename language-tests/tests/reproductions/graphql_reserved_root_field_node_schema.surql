/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for graphql_reserved_root_field_node"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE node SCHEMAFULL;
DEFINE FIELD a ON node TYPE string;
CREATE node:x SET a = 'hidden';

DEFINE TABLE leaf SCHEMAFULL;
DEFINE FIELD a ON leaf TYPE string;
CREATE leaf:x SET a = 'shown';
