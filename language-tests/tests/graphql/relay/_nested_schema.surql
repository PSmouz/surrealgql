/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Shared schema for the nested-collection connection tests: a table with an array-of-object field"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE home SCHEMAFULL;
DEFINE FIELD name ON home TYPE string;
-- An array of nested objects: exposed as a plain list today, and as a sibling
-- connection alongside it.
DEFINE FIELD information ON home TYPE array<object>;
DEFINE FIELD information.*.title ON home TYPE string;
DEFINE FIELD information.*.body ON home TYPE string;

CREATE home:one SET name = "One", information = [
	{ title: "a", body: "A" },
	{ title: "b", body: "B" },
	{ title: "c", body: "C" }
];
