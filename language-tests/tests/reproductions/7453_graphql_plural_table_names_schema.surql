/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for singular/plural query field derivation"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

-- A table whose name is already plural: the single-record field must not
-- collide with the list field, and must not fall back to a `_get_` name.
DEFINE TABLE premises SCHEMAFULL;
DEFINE FIELD label ON premises TYPE string;

-- An alias that is itself plural: the same rule has to apply on the aliased
-- path, which previously skipped the guard and self-collided.
DEFINE TABLE storage_unit SCHEMAFULL GRAPHQL_ALIAS 'storageUnits';
DEFINE FIELD label ON storage_unit TYPE string;
