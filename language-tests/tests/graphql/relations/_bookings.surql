/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "A relation whose table and whose two ends have an alias"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE user SCHEMAFULL;
DEFINE FIELD name ON user TYPE string;
DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;

-- The table defines its ends itself, so their aliases overwrite what it has defined.
DEFINE TABLE books TYPE RELATION IN user OUT home SCHEMAFULL GRAPHQL_ALIAS 'booking';
DEFINE FIELD OVERWRITE in ON books TYPE record<user> GRAPHQL_ALIAS 'guest';
DEFINE FIELD OVERWRITE out ON books TYPE record<home> GRAPHQL_ALIAS 'home';
DEFINE FIELD nights ON books TYPE int;

-- The same without an alias.
DEFINE TABLE likes TYPE RELATION IN user OUT home SCHEMAFULL;
DEFINE FIELD stars ON likes TYPE int;

CREATE user:ann SET name = 'Ann';
CREATE user:ben SET name = 'Ben';
CREATE home:barn SET name = 'Barn';
CREATE home:loft SET name = 'Loft';
RELATE user:ben->books:1->home:barn SET nights = 2;
RELATE user:ann->books:2->home:loft SET nights = 5;
RELATE user:ann->likes:1->home:barn SET stars = 4;
