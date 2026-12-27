/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "The alias of one end of a relation is the name of another column"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE user SCHEMAFULL;
DEFINE FIELD name ON user TYPE string;
DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;

DEFINE TABLE books TYPE RELATION IN user OUT home SCHEMAFULL;
DEFINE FIELD OVERWRITE in ON books TYPE record<user> GRAPHQL_ALIAS 'guest';
DEFINE FIELD guest ON books TYPE string;

CREATE user:ben SET name = 'Ben';
CREATE home:barn SET name = 'Barn';
RELATE user:ben->books:1->home:barn SET guest = 'a column of its own';
