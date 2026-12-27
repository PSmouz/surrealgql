/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Fixture for the Relay pagination argument matrix: five records in a known id order"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE t SCHEMAFULL;
DEFINE FIELD n ON t TYPE int;

CREATE t:1 SET n = 1;
CREATE t:2 SET n = 2;
CREATE t:3 SET n = 3;
CREATE t:4 SET n = 4;
CREATE t:5 SET n = 5;
