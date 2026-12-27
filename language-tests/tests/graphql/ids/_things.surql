/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "One record for every kind of key, for the tests that send the ids the API returns back to it"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE thing SCHEMAFULL;
DEFINE FIELD name ON thing TYPE string;
-- Every thing links to itself, so a filter on the link finds the thing its id names.
DEFINE FIELD next ON thing TYPE option<record<thing>>;

DEFINE TABLE place SCHEMAFULL;
DEFINE FIELD name ON place TYPE string;
CREATE place:1 SET name = "a record of another table";

-- The number and the text are two records.
CREATE thing:1 SET name = "number", next = thing:1;
CREATE thing:`1` SET name = "text", next = thing:`1`;
CREATE thing:`with-dash` SET name = "dash", next = thing:`with-dash`;
CREATE thing:`with space` SET name = "space", next = thing:`with space`;
CREATE thing:`with:colon` SET name = "colon", next = thing:`with:colon`;
CREATE thing:`thing:1` SET name = "prefix", next = thing:`thing:1`;
CREATE thing:`a\`b` SET name = "tick", next = thing:`a\`b`;
CREATE thing:u'0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11' SET name = "uuid", next = thing:u'0190b9a2-7c5e-7cc0-8f3e-1f0c5e0c7a11';
CREATE thing:['Berlin', 3] SET name = "array", next = thing:['Berlin', 3];
CREATE thing:{ city: 'Berlin', n: 3 } SET name = "object", next = thing:{ city: 'Berlin', n: 3 };
