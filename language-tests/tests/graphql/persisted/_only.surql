/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "A database that answers persisted queries only"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;
DEFINE TABLE home SCHEMAFULL PERMISSIONS FULL;
DEFINE FIELD name ON home TYPE string;
CREATE home:1 SET name = 'Barn';

DEFINE TABLE graphql_query SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD text ON graphql_query TYPE string;
CREATE graphql_query:homes SET text = "{ homes { name } }";
DEFINE PARAM $graphql_persisted_only VALUE true PERMISSIONS NONE;
