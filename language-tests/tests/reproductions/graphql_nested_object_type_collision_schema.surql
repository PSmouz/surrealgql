/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for graphql_nested_object_type_collision"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE house SCHEMAFULL;
DEFINE FIELD postal_address ON house TYPE object;
DEFINE FIELD postal_address.zip ON house TYPE string;

DEFINE TABLE house_postal SCHEMAFULL;
DEFINE FIELD address ON house_postal TYPE object;
DEFINE FIELD address.city ON house_postal TYPE string;
DEFINE FIELD name ON house_postal TYPE string;

CREATE house:x SET postal_address = { zip: '10115' };
CREATE house_postal:x SET address = { city: 'Berlin' }, name = 'x';
