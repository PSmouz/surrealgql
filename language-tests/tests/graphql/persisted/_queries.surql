/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Three persisted queries, loaded from what relay-compiler writes"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;
DEFINE TABLE home SCHEMAFULL PERMISSIONS FOR select WHERE published, FOR create, update, delete NONE;
DEFINE FIELD name ON home TYPE string;
DEFINE FIELD published ON home TYPE bool;
CREATE home:1 SET name = 'Barn', published = true;
CREATE home:2 SET name = 'Tent', published = false;

DEFINE TABLE graphql_query SCHEMAFULL PERMISSIONS NONE;
DEFINE FIELD text ON graphql_query TYPE string;
FOR $query IN object::entries({
	"0d3a5ba1f1b04d6aa9ee6ff3cbf1a7c5": "query Home(\n  $id: ID!\n) {\n  home(id: $id) {\n    name\n  }\n}\n",
	"5a105e8b9d40e1329780d62ea2265d8a": "query Homes { homes { name } }",
	"ad0234829205b9033196ba818f7a872b": "mutation Rename { updateHome(id: \"home:1\", data: { name: \"mine\" }) { name } }"
}) { UPSERT type::record("graphql_query", $query[0]) CONTENT { text: $query[1] } };
