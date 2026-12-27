/**
[env]
namespace = true
database = true
auth = { level = "owner" }

[test]
run = false
reason = "Schema fixture for nested objects deeper than one level"
*/

DEFINE CONFIG GRAPHQL TABLES AUTO FUNCTIONS NONE;

DEFINE TABLE house SCHEMAFULL;
DEFINE FIELD name ON house TYPE string;
-- Two levels of plain nesting.
DEFINE FIELD postal_address ON house TYPE object;
DEFINE FIELD postal_address.city ON house TYPE string;
DEFINE FIELD postal_address.geo_point ON house TYPE object;
DEFINE FIELD postal_address.geo_point.latitude ON house TYPE float;
-- An object nested inside an array element.
DEFINE FIELD floor_plans ON house TYPE array<object>;
DEFINE FIELD floor_plans.*.file_name ON house TYPE string;
DEFINE FIELD floor_plans.*.dimensions ON house TYPE object;
DEFINE FIELD floor_plans.*.dimensions.width ON house TYPE int;

-- An object shape declared inline on the field's type, nested two deep.
DEFINE FIELD meta ON house TYPE { rating: int, survey: { surveyed_by: string } };

CREATE house:one SET
	meta = { rating: 5, survey: { surveyed_by: "Ada" } },
	name = "One",
	postal_address = { city: "Bath", geo_point: { latitude: 51.38f } },
	floor_plans = [{ file_name: "a.pdf", dimensions: { width: 300 } }];
