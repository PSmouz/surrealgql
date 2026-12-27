/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "A database with nothing but a view, so that there is nothing to write"
*/

DEFINE CONFIG GRAPHQL TABLES INCLUDE total FUNCTIONS NONE;
DEFINE TABLE sale SCHEMAFULL;
DEFINE FIELD amount ON sale TYPE int;
DEFINE TABLE total AS SELECT count() AS sales, math::sum(amount) AS amount FROM sale GROUP ALL;
DEFINE FIELD sales ON total TYPE int;
DEFINE FIELD amount ON total TYPE int;
CREATE sale:1 SET amount = 3;
CREATE sale:2 SET amount = 4;
